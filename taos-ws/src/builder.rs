use super::*;

impl TaosBuilder {
    pub(super) fn scheme(&self) -> &'static str {
        if self.https.load(Ordering::SeqCst) {
            "wss"
        } else {
            "ws"
        }
    }

    pub(super) fn set_https(&self, https: bool) {
        self.https.store(https, Ordering::SeqCst);
    }

    pub fn from_dsn<T: IntoDsn>(dsn: T) -> RawResult<Self> {
        let mut dsn = dsn.into_dsn()?;

        let is_https = match (dsn.driver.as_str(), dsn.protocol.as_deref()) {
            ("ws" | "http", _) | ("taos" | "taosws" | "tmq", Some("ws" | "http") | None) => false,
            ("wss" | "https", _) | ("taos" | "taosws" | "tmq", Some("wss" | "https")) => true,
            _ => Err(DsnError::InvalidDriver(dsn.to_string()))?,
        };

        let https = Arc::new(AtomicBool::new(is_https));

        let conn_mode = match dsn.params.get("conn_mode") {
            Some(s) => match s.parse::<u32>() {
                Ok(num) => Some(num),
                Err(_) => Err(DsnError::InvalidDriver(dsn.to_string()))?,
            },
            None => None,
        };

        let token = dsn.params.remove("token");

        let adapter_ha = dsn
            .remove("adapter_ha")
            .and_then(|s| {
                if s.trim().is_empty() {
                    Some(false)
                } else {
                    s.trim().parse::<bool>().ok()
                }
            })
            .unwrap_or(false);

        let mut addrs = Vec::with_capacity(dsn.addresses.len());
        for addr in &dsn.addresses {
            let addr = if addr.host.as_deref() == Some("localhost") && addr.port.is_none() {
                "localhost:6041".to_string()
            } else {
                addr.to_string()
            };
            addrs.push(addr);
        }

        if addrs.is_empty() {
            addrs.push("localhost:6041".to_string());
        }

        if adapter_ha {
            let registry = cluster::ClusterRegistry::global();
            addrs = registry.expand_endpoints(&addrs);
        }

        addrs.shuffle(&mut rand::rng());
        let addrs = Arc::new(RwLock::new(addrs));

        let compression = dsn
            .params
            .remove("compression")
            .and_then(|s| {
                if s.trim().is_empty() {
                    Some(true)
                } else {
                    s.trim().parse::<bool>().ok()
                }
            })
            .unwrap_or(false);

        let retries = dsn
            .remove("conn_retries")
            .and_then(|s| s.parse::<u32>().ok())
            .unwrap_or(DEFAULT_RETRY_RETRIES);

        let backoff_ms = dsn
            .remove("retry_backoff_ms")
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(DEFAULT_RETRY_BACKOFF_MS);

        let backoff_max_ms = dsn
            .remove("retry_backoff_max_ms")
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(DEFAULT_RETRY_BACKOFF_MAX_MS);

        let retry_policy = RetryPolicy {
            retries,
            backoff_ms,
            backoff_max_ms,
        };

        let tz = dsn
            .remove("timezone")
            .map(|s| {
                s.parse::<Tz>()
                    .map_err(|_| DsnError::InvalidParam("timezone".to_string(), s.clone()))
            })
            .transpose()?;

        let tcp_nodelay = dsn
            .remove("tcp_nodelay")
            .and_then(|s| {
                if s.trim().is_empty() {
                    Some(true)
                } else {
                    s.trim().parse::<bool>().ok()
                }
            })
            .unwrap_or(true);

        let read_timeout = dsn
            .remove("read_timeout")
            .and_then(|s| s.parse::<u64>().ok())
            .map_or(Duration::from_secs(300), Duration::from_secs);

        let conn_timeout = dsn
            .remove("conn_timeout")
            .and_then(|s| s.parse::<u64>().ok())
            .map_or(Duration::from_secs(10), Duration::from_secs);

        let version_prefer = match dsn.remove("version_prefer").as_deref().map(str::trim) {
            None | Some("2.x") => "2.x".to_string(),
            Some("3.x") => "3.x".to_string(),
            Some(v) => {
                return Err(
                    DsnError::InvalidParam("version_prefer".to_string(), v.to_string()).into(),
                )
            }
        };

        let user_ip = dsn.remove("user_ip").map(|s| s.trim().to_string());
        let user_app = dsn.remove("user_app").map(|s| s.trim().to_string());

        let tls_config = if is_https {
            let mode = dsn.remove("tls_mode").map(|s| s.parse()).transpose()?;

            let versions = dsn
                .remove("tls_version")
                .map(|s| s.split(',').map(|s| s.parse()).collect())
                .transpose()?;

            let certs = if mode.is_some() {
                match dsn.remove("tls_ca").as_deref().map(str::trim) {
                    None | Some("") => return Err(DsnError::RequireParam("tls_ca".into()).into()),
                    Some(tls_ca) => Some(parse_ca_to_certs(tls_ca)?),
                }
            } else {
                None
            };

            match (mode, versions, certs) {
                (None, None, None) => None,
                (mode, versions, certs) => Some(TlsConfig {
                    mode,
                    versions,
                    certs,
                }),
            }
        } else {
            None
        };

        let connector_info = dsn
            .remove("connector_info")
            .unwrap_or_else(|| CONNECTOR_INFO.to_string());

        let totp_code = dsn.remove("totp_code").map(|s| s.trim().to_string());
        let bearer_token = dsn.remove("bearer_token").map(|s| s.trim().to_string());

        let auth = if let Some(token) = token {
            WsAuth::Token(token)
        } else {
            let username = dsn.username.unwrap_or_else(|| "root".to_string());
            let password = dsn.password.unwrap_or_else(|| "taosdata".to_string());
            WsAuth::Plain(username, password)
        };

        Ok(TaosBuilder {
            https,
            addrs,
            adapter_ha,
            instances_fetched: Arc::new(AtomicBool::new(false)),
            auth,
            database: dsn.subject,
            server_version: OnceCell::new(),
            conn_mode,
            compression,
            retry_policy,
            current_addr_index: Arc::new(AtomicUsize::new(0)),
            tz,
            conn_options: DashMap::new(),
            tcp_nodelay,
            read_timeout,
            conn_timeout,
            version_prefer,
            user_ip,
            user_app,
            tls_config,
            connector_info,
            totp_code,
            bearer_token,
        })
    }

    pub(crate) async fn connect(&self) -> RawResult<(WsStream, Version)> {
        self.connect_with_cb(
            EndpointType::Ws,
            send_conn_request(self.build_conn_request(), self.conn_timeout),
        )
        .await
    }

    pub(crate) async fn connect_with_ty(&self, ty: EndpointType) -> RawResult<(WsStream, Version)> {
        self.connect_with_opt_cb::<fn(&mut WsStream) -> WsConnectCallbackFuture<'_>>(ty, None)
            .await
    }

    pub(crate) async fn connect_with_cb<F>(
        &self,
        ty: EndpointType,
        cb: F,
    ) -> RawResult<(WsStream, Version)>
    where
        F: for<'a> Fn(&'a mut WsStream) -> WsConnectCallbackFuture<'a>,
    {
        self.connect_with_opt_cb(ty, Some(cb)).await
    }

    pub(super) async fn connect_with_opt_cb<F>(
        &self,
        ty: EndpointType,
        cb: Option<F>,
    ) -> RawResult<(WsStream, Version)>
    where
        F: for<'a> Fn(&'a mut WsStream) -> WsConnectCallbackFuture<'a>,
    {
        let mut config = WebSocketConfig::default();
        config.max_frame_size = None;
        config.max_message_size = None;
        if self.compression {
            cfg_if::cfg_if! {
                if #[cfg(feature = "deflate")] {
                    tracing::trace!("WebSocket compression enabled");
                    config.compression = Some(DeflateConfig::default());
                } else {
                    tracing::warn!("WebSocket compression is not supported, missing `deflate` feature");
                }
            }
        }

        let mut last_err = None;
        let connector = self.build_tls_connector()?;

        let addrs_len = self.addrs.read().unwrap().len();
        for _ in 0..addrs_len {
            let mut url = self.to_url(ty);
            for i in 0..=self.retry_policy.retries {
                tracing::trace!("connecting to TDengine WebSocket server, url: {url}");
                match connect_async_tls_with_config(
                    &url,
                    Some(config),
                    self.tcp_nodelay,
                    connector.clone(),
                )
                .await
                {
                    Ok((mut ws_stream, _)) => {
                        if ty == EndpointType::Stmt {
                            return Ok((ws_stream, String::new()));
                        }

                        macro_rules! call {
                            ($func:expr, $ctx:expr) => {
                                match $func.await {
                                    Ok(res) => res,
                                    Err(err) => {
                                        tracing::warn!("failed to {:?}: {}", $ctx, err);
                                        let code = err.code();
                                        last_err = Some(err);
                                        if code != WS_ERROR_NO::WEBSOCKET_DISCONNECTED.as_code() {
                                            break;
                                        }
                                        continue;
                                    }
                                }
                            };
                        }

                        let version = call!(
                            self.send_version_request(&mut ws_stream),
                            "send version request"
                        );

                        if let Some(ref cb) = cb {
                            let instances = call!(cb(&mut ws_stream), "call callback");
                            if self.adapter_ha
                                && self
                                    .instances_fetched
                                    .compare_exchange(
                                        false,
                                        true,
                                        Ordering::AcqRel,
                                        Ordering::Relaxed,
                                    )
                                    .is_ok()
                            {
                                if let Some(instances) = instances {
                                    self.merge_instances(instances);
                                }
                            }
                        }

                        if !self.conn_options.is_empty() {
                            call!(
                                self.send_options_connection_request(&mut ws_stream),
                                "send options_connection request"
                            );
                        }

                        return Ok((ws_stream, version));
                    }
                    Err(err) => {
                        tracing::warn!("failed to connect to {url}, err: {err:?}");
                        if matches!(&err, WsError::Protocol(ProtocolError::WrongHttpVersion))
                            || matches!(&err, WsError::Http(resp) if resp.status() == 307)
                        {
                            self.set_https(true);
                            url = url.replace("ws://", "wss://");
                            last_err = Some(QueryError::from(err).into());
                            continue;
                        } else if matches!(&err, WsError::Http(resp) if resp.status() == 400 || resp.status() == 404)
                        {
                            url = match ty {
                                EndpointType::Ws => self.to_query_url(),
                                EndpointType::Stmt => self.to_stmt_url(),
                                EndpointType::Tmq => self.to_tmq_url(),
                            };
                            last_err = Some(QueryError::from(err).into());
                            continue;
                        } else if matches!(&err, WsError::Http(resp) if resp.status() == 401) {
                            last_err = Some(QueryError::Unauthorized(url).into());
                            break;
                        }
                        last_err = Some(QueryError::from(err).into());
                    }
                }

                tracing::warn!("failed to connect to {}, retrying...({})", url, i + 1);

                let base_delay = cmp::min(
                    self.retry_policy.backoff_max_ms,
                    self.retry_policy.backoff_ms * 2u64.saturating_pow(i),
                );

                let jitter = 1.0 + rand::rng().random_range(-0.2..=0.2);
                let delay = (base_delay as f64 * jitter) as u64;

                tokio::time::sleep(Duration::from_millis(delay)).await;
            }

            let cur_idx = self.current_addr_index.load(Ordering::Relaxed);
            let next_idx = (cur_idx + 1) % addrs_len;
            self.current_addr_index.store(next_idx, Ordering::Relaxed);
        }

        tracing::error!(
            "failed to connect to all addresses: {:?}",
            self.addrs.read().unwrap()
        );

        if let Some(err) = last_err {
            Err(err)
        } else {
            Err(RawError::from_code(WS_ERROR_NO::WEBSOCKET_ERROR.as_code())
                .context("failed to connect to all addresses"))
        }
    }

    pub(super) fn build_tls_connector(&self) -> RawResult<Option<Connector>> {
        if self.tls_config.is_none() {
            return Ok(None);
        }

        let tls_cfg = self.tls_config.as_ref().unwrap();
        let protocol_versions = match &tls_cfg.versions {
            Some(versions) => {
                let mut protocol_versions = Vec::with_capacity(versions.len());
                for version in versions {
                    match version {
                        TlsVersion::TLSv1_2 => protocol_versions.push(&rustls::version::TLS12),
                        TlsVersion::TLSv1_3 => protocol_versions.push(&rustls::version::TLS13),
                    }
                }
                protocol_versions
            }
            None => vec![&rustls::version::TLS13],
        };

        let mut root_store = rustls::RootCertStore::empty();
        if tls_cfg.mode.is_some() {
            if let Some(certs) = &tls_cfg.certs {
                let (num_added, num_ignored) =
                    root_store.add_parsable_certificates(certs.iter().cloned());
                tracing::trace!("added {num_added} valid certificates, ignored {num_ignored} invalid certificates");
                if num_ignored > 0 {
                    return Err(RawError::new(
                        WS_ERROR_NO::TLS_ERROR.as_code(),
                        format!("provided {num_ignored} CA certificates are invalid"),
                    ));
                }
            }
        }

        let root_store = Arc::new(root_store);
        let mut client_config = ClientConfig::builder_with_protocol_versions(&protocol_versions)
            .with_root_certificates(root_store.clone())
            .with_no_client_auth();

        if let Some(mode) = tls_cfg.mode {
            if mode == TlsMode::VerifyCa {
                let inner = WebPkiServerVerifier::builder(root_store)
                    .build()
                    .map_err(|e| {
                        RawError::new(
                            WS_ERROR_NO::TLS_ERROR.as_code(),
                            format!("failed to build WebPkiServerVerifier: {e}"),
                        )
                    })?;
                let verifier = Arc::new(NoServerNameVerification::new(inner));
                client_config.dangerous().set_certificate_verifier(verifier);
            }
        } else {
            let verifier = Arc::new(NoCertificateVerification {});
            client_config.dangerous().set_certificate_verifier(verifier);
        }

        Ok(Some(Connector::Rustls(Arc::new(client_config))))
    }

    pub(super) async fn send_version_request(
        &self,
        ws_stream: &mut WsStream,
    ) -> RawResult<Version> {
        send_request_with_timeout(ws_stream, WsSend::Version.to_msg(), self.conn_timeout).await?;

        let version_fut = async {
            let max_non_version_cnt = 5;
            let mut non_version_cnt = 0;
            loop {
                if let Some(res) = ws_stream.next().await {
                    let message = res.map_err(handle_disconnect_error)?;
                    tracing::trace!("send_version_request, received message: {message}");
                    match message {
                        Message::Text(text) => {
                            let resp: WsRecv = serde_json::from_str(&text).map_err(|err| {
                                RawError::any(err)
                                    .with_code(WS_ERROR_NO::DE_ERROR.as_code())
                                    .context("invalid json response")
                            })?;
                            let (_, data, ok) = resp.ok();
                            ok?;
                            match data {
                                WsRecvData::Version { version } => {
                                    return Ok(version);
                                }
                                _ => return Ok(self.version_prefer.clone()),
                            }
                        }
                        Message::Ping(bytes) => {
                            ws_stream
                                .send(Message::Pong(bytes))
                                .await
                                .map_err(handle_disconnect_error)?;

                            non_version_cnt += 1;
                            if non_version_cnt >= max_non_version_cnt {
                                return Ok(self.version_prefer.clone());
                            }
                        }
                        _ => return Ok(self.version_prefer.clone()),
                    }
                } else {
                    return Err(RawError::from_code(
                        WS_ERROR_NO::WEBSOCKET_DISCONNECTED.as_code(),
                    ));
                }
            }
        };

        let version = match time::timeout(self.conn_timeout, version_fut).await {
            Ok(Ok(ver)) => ver,
            Ok(Err(err)) => return Err(err),
            Err(_) => self.version_prefer.clone(),
        };

        tracing::trace!("send_version_request, server version: {version}");

        Ok(version)
    }

    pub(super) async fn send_options_connection_request(
        &self,
        ws_stream: &mut WsStream,
    ) -> RawResult<()> {
        let mut options = Vec::with_capacity(self.conn_options.len());
        for entry in &self.conn_options {
            options.push(ConnOption {
                option: *entry.key(),
                value: entry.value().clone(),
            });
        }

        let req = WsSend::OptionsConnection {
            req_id: generate_req_id(),
            options,
        };

        send_request_with_timeout(ws_stream, req.to_msg(), self.conn_timeout).await?;

        loop {
            let res = time::timeout(self.conn_timeout, ws_stream.next())
                .await
                .map_err(|_| {
                    RawError::from_code(WS_ERROR_NO::RECV_MESSAGE_TIMEOUT.as_code())
                        .context("timeout waiting for options_connection response")
                })?;

            let Some(res) = res else {
                return Err(RawError::from_code(
                    WS_ERROR_NO::WEBSOCKET_DISCONNECTED.as_code(),
                ));
            };

            let message = res.map_err(handle_disconnect_error)?;
            tracing::trace!("send_options_connection_request, received message: {message}");

            match message {
                Message::Text(text) => {
                    let resp: WsRecv = serde_json::from_str(&text).map_err(|err| {
                        RawError::any(err)
                            .with_code(WS_ERROR_NO::DE_ERROR.as_code())
                            .context("invalid json response")
                    })?;
                    let (_, data, ok) = resp.ok();
                    ok?;
                    match data {
                        WsRecvData::OptionsConnection { .. } => return Ok(()),
                        WsRecvData::Version { .. } => {}
                        _ => {
                            return Err(RawError::from_string(format!(
                                "unexpected options_connection response: {data:?}"
                            )))
                        }
                    }
                }
                Message::Ping(bytes) => {
                    ws_stream
                        .send(Message::Pong(bytes))
                        .await
                        .map_err(handle_disconnect_error)?;
                }
                _ => {
                    return Err(RawError::from_string(format!(
                        "unexpected message during options_connection: {message:?}"
                    )))
                }
            }
        }
    }

    pub(crate) fn merge_instances(&self, instances: Vec<String>) {
        let valid: Vec<String> = instances
            .into_iter()
            .filter(|addr| is_valid_host_port(addr))
            .collect();

        if valid.is_empty() {
            return;
        }

        cluster::ClusterRegistry::global().update_cluster(&valid);

        let mut addrs = self.addrs.write().unwrap();
        let new_instances: Vec<String> = {
            let existing: HashSet<&str> = addrs.iter().map(String::as_str).collect();
            let mut seen = HashSet::new();
            valid
                .into_iter()
                .filter(|s| !existing.contains(s.as_str()) && seen.insert(s.clone()))
                .collect()
        };

        if !new_instances.is_empty() {
            tracing::info!(
                "adapter HA: discovered {} new instances: {:?}",
                new_instances.len(),
                new_instances
            );
            addrs.extend(new_instances);
        }
    }

    pub(crate) fn build_conn_request(&self) -> WsConnReq {
        let (user, password) = match &self.auth {
            WsAuth::Token(_) => ("root", "taosdata"),
            WsAuth::Plain(user, pass) => (user.as_str(), pass.as_str()),
        };

        WsConnReq {
            user: Some(user.to_string()),
            password: Some(password.to_string()),
            db: self.database.clone(),
            mode: (self.conn_mode == Some(1)).then_some(0), // for adapter, 0 is bi mode
            tz: self.tz.map(|s| s.to_string()),
            ip: self.user_ip.clone(),
            app: self.user_app.clone(),
            connector: self.connector_info.clone(),
            totp_code: self.totp_code.clone(),
            bearer_token: self.bearer_token.clone(),
            list_instances: if self.adapter_ha {
                Some(!self.instances_fetched.load(Ordering::Acquire))
            } else {
                None
            },
        }
    }

    #[inline]
    pub(crate) fn to_url(&self, ty: EndpointType) -> String {
        match ty {
            EndpointType::Tmq => self.to_tmq_url(),
            _ => self.to_ws_url(),
        }
    }

    #[inline]
    pub(crate) fn to_ws_url(&self) -> String {
        self.format_url("ws")
    }

    #[inline]
    pub(crate) fn to_query_url(&self) -> String {
        self.format_url("rest/ws")
    }

    #[inline]
    pub(crate) fn to_stmt_url(&self) -> String {
        self.format_url("rest/stmt")
    }

    #[inline]
    pub(crate) fn to_tmq_url(&self) -> String {
        self.format_url("rest/tmq")
    }

    pub(super) fn format_url(&self, path: &str) -> String {
        let addr = self.active_addr();
        match &self.auth {
            WsAuth::Token(token) => {
                format!("{}://{}/{}?token={}", self.scheme(), addr, path, token)
            }
            WsAuth::Plain(_, _) => {
                format!("{}://{}/{}", self.scheme(), addr, path)
            }
        }
    }

    #[inline]
    pub(super) fn active_addr(&self) -> String {
        let addrs = self.addrs.read().unwrap();
        let cur_addr_idx = self.current_addr_index.load(Ordering::Relaxed) % addrs.len();
        addrs[cur_addr_idx].clone()
    }
}
