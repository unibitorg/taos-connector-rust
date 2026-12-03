use super::*;

impl TBuilder for TmqBuilder {
    type Target = Consumer;

    fn available_params() -> &'static [&'static str] {
        &[
            "token",
            "adapter_ha",
            "timeout",
            "group.id",
            "client.id",
            "auto.offset.reset",
            "enable.auto.commit",
            "auto.commit.interval.ms",
            "experimental.snapshot.enable",
            "msg.with.table.name",
            "msg.enable.batchmeta",
            "msg.consume.excluded",
            "msg.consume.rawdata",
            "bearer_token",
            "td.connect.token",
        ]
    }

    fn from_dsn<D: IntoDsn>(dsn: D) -> RawResult<Self> {
        Self::new(dsn)
    }

    fn client_version() -> &'static str {
        "0"
    }

    fn ping(&self, _: &mut Self::Target) -> RawResult<()> {
        Ok(())
    }

    fn ready(&self) -> bool {
        true
    }

    fn build(&self) -> RawResult<Self::Target> {
        taos_query::block_in_place_or_global(self.build_consumer())
    }

    fn server_version(&self) -> RawResult<&str> {
        Ok("3.0.0.0")
    }

    fn is_enterprise_edition(&self) -> RawResult<bool> {
        todo!()
    }

    fn get_edition(&self) -> RawResult<taos_query::util::Edition> {
        let addr = self.info.active_addr();
        if addr.matches(".cloud.tdengine.com").next().is_some()
            || addr.matches(".cloud.taosdata.com").next().is_some()
        {
            let edition = Edition::new("cloud", false);
            return Ok(edition);
        }

        let taos = TBuilder::build(&self.info)?;

        use taos_query::prelude::sync::Queryable;
        let grant: RawResult<Option<(String, bool)>> = Queryable::query_one(
            &taos,
            "select version, (expire_time < now) from information_schema.ins_cluster",
        );

        let edition = if let Ok(Some((edition, expired))) = grant {
            Edition::new(edition, expired)
        } else {
            let grant: RawResult<Option<(String, (), String)>> =
                Queryable::query_one(&taos, "show grants");

            if let Ok(Some((edition, _, expired))) = grant {
                Edition::new(
                    edition.trim(),
                    expired.trim() == "false" || expired.trim() == "unlimited",
                )
            } else {
                tracing::warn!("Can't check enterprise edition with either \"show cluster\" or \"show grants\"");
                Edition::new("unknown", true)
            }
        };
        Ok(edition)
    }
}

#[async_trait::async_trait]
impl taos_query::AsyncTBuilder for TmqBuilder {
    type Target = Consumer;

    fn from_dsn<D: IntoDsn>(dsn: D) -> RawResult<Self> {
        Self::new(dsn)
    }

    fn client_version() -> &'static str {
        env!("CARGO_PKG_VERSION")
    }

    async fn ping(&self, _: &mut Self::Target) -> RawResult<()> {
        Ok(())
    }

    async fn ready(&self) -> bool {
        true
    }

    async fn build(&self) -> RawResult<Self::Target> {
        self.build_consumer().await
    }

    async fn server_version(&self) -> RawResult<&str> {
        match self.server_version.get().map(String::as_str) {
            Some(v) => Ok(v),
            None => {
                use taos_query::prelude::AsyncQueryable;

                let taos = taos_query::AsyncTBuilder::build(&self.info).await?;
                // Ensure server is ready.
                let version: Option<String> = taos.query_one("select server_version()").await?;
                if let Some(version) = version {
                    let _ = self.server_version.set(version);
                }
                self.server_version
                    .get()
                    .map(String::as_str)
                    .ok_or_else(|| RawError::from_string("Server version is unknown"))
            }
        }
    }

    async fn is_enterprise_edition(&self) -> RawResult<bool> {
        taos_query::AsyncTBuilder::get_edition(self)
            .await
            .map(|edition| edition.is_enterprise_edition())
    }

    async fn get_edition(&self) -> RawResult<taos_query::util::Edition> {
        use taos_query::prelude::AsyncQueryable;

        let taos = taos_query::AsyncTBuilder::build(&self.info).await?;
        // Ensure server is ready
        taos.exec("select server_version()").await?;

        let addr = self.info.active_addr();
        if addr.matches(".cloud.tdengine.com").next().is_some()
            || addr.matches(".cloud.taosdata.com").next().is_some()
        {
            let edition = Edition::new("cloud", false);
            return Ok(edition);
        }

        let grant: RawResult<Option<(String, bool)>> = AsyncQueryable::query_one(
            &taos,
            "select version, (expire_time < now) from information_schema.ins_cluster",
        )
        .await;

        let edition = if let Ok(Some((edition, expired))) = grant {
            Edition::new(edition, expired)
        } else {
            let grant: RawResult<Option<(String, (), String)>> =
                AsyncQueryable::query_one(&taos, "show grants").await;

            if let Ok(Some((edition, _, expired))) = grant {
                Edition::new(
                    edition.trim(),
                    expired.trim() == "false" || expired.trim() == "unlimited",
                )
            } else {
                tracing::warn!("Can't check enterprise edition with either \"show cluster\" or \"show grants\"");
                Edition::new("unknown", true)
            }
        };
        Ok(edition)
    }
}
static AVAILABLE_PARAMS: Lazy<HashSet<&str>> = Lazy::new(|| {
    let mut params = HashSet::new();
    params.insert("group.id");
    params.insert("client.id");
    params.insert("auto.offset.reset");
    params.insert("experimental.snapshot.enable");
    params.insert("snapshot");
    params.insert("msg.with.table.name");
    params.insert("enable.auto.commit");
    params.insert("auto.commit.interval.ms");
    params.insert("offset");
    params.insert("msg.enable.batchmeta");
    params.insert("enable.batch.meta");
    params.insert("batchmeta");
    params.insert("msg.consume.excluded");
    params.insert("replica");
    params.insert("msg.consume.rawdata");
    params.insert("timeout");
    params.insert("max_queue_length");
    params.insert("max_errors_in_window");
    params.insert("busy_threshold");
    params.insert("compression");
    params.insert("health_check_window_in_second");
    params.insert("td.connect.websocket.scheme");
    params
});

impl TmqBuilder {
    pub fn new<D: IntoDsn>(dsn: D) -> RawResult<Self> {
        let mut dsn = dsn.into_dsn()?;

        let token = dsn
            .remove("td.connect.token")
            .or_else(|| dsn.remove("bearer_token"));
        if let Some(token) = token {
            dsn.set("td.connect.token".to_string(), token.clone());
            dsn.set("bearer_token".to_string(), token);
        }

        let info = TaosBuilder::from_dsn(&dsn)?;

        let group_id = dsn
            .params
            .get("group.id")
            .map(ToString::to_string)
            .ok_or_else(|| DsnError::RequireParam("group.id".to_string()))?;

        let client_id = dsn.params.get("client.id").map(ToString::to_string);
        let offset_reset = dsn.params.get("auto.offset.reset").map(ToString::to_string);

        let mut auto_commit = "false".to_owned();
        if let Some(s) = dsn.params.get("enable.auto.commit") {
            if !s.is_empty() {
                let s1 = s.to_lowercase();
                let _ = s1.parse::<bool>().map_err(|_| {
                    DsnError::InvalidParam("enable.auto.commit".to_owned(), s.to_owned())
                })?;
                auto_commit = s1;
            }
        }

        let mut auto_commit_interval_ms = None;
        if auto_commit == "true" {
            let mut ms = "5000";
            if let Some(s) = dsn.params.get("auto.commit.interval.ms") {
                if !s.is_empty() {
                    let _ = s.to_lowercase().parse::<u64>().map_err(|_| {
                        DsnError::InvalidParam("auto.commit.interval.ms".to_owned(), s.to_owned())
                    })?;
                    ms = s;
                }
            }
            auto_commit_interval_ms = Some(ms.to_owned());
        }

        let snapshot_enable = dsn
            .params
            .get("experimental.snapshot.enable")
            .or_else(|| dsn.params.get("snapshot"))
            .and_then(|s| {
                if s.is_empty() {
                    None
                } else {
                    Some(s.to_string())
                }
            })
            .unwrap_or("false".to_string());

        let with_table_name = dsn
            .params
            .get("msg.with.table.name")
            .and_then(|s| {
                if s.is_empty() {
                    None
                } else {
                    Some(s.to_string())
                }
            })
            .unwrap_or("true".to_string());

        let timeout = if let Some(timeout) = dsn.get("timeout") {
            Timeout::from_str(timeout).map_err(RawError::from_any)?
        } else {
            Timeout::Duration(Duration::from_secs(5))
        };

        let offset_seek = dsn.params.get("offset").and_then(|s| {
            if s.is_empty() {
                None
            } else {
                Some(s.to_string())
            }
        });

        let enable_batch_meta = dsn
            .get("msg.enable.batchmeta")
            .or_else(|| dsn.params.get("batchmeta"))
            .or_else(|| dsn.params.get("enable.batch.meta"))
            .map(|s| {
                let s = s.trim();
                if s.is_empty() {
                    "1".to_string()
                } else {
                    s.to_string()
                }
            })
            .or_else(|| Some("1".to_string()))
            .and_then(|s| {
                if matches!(
                    s.as_str(),
                    "0" | "F" | "false" | "FALSE" | "no" | "N" | "NO"
                ) {
                    None
                } else {
                    Some(s)
                }
            });

        let msg_consume_excluded = dsn
            .get("msg.consume.excluded")
            .or_else(|| dsn.params.get("replica"))
            .map(|s| {
                let s = s.trim();
                if s.is_empty() {
                    "1".to_string()
                } else {
                    s.to_string()
                }
            });

        let msg_consume_rawdata = dsn.get("msg.consume.rawdata").map(|s| {
            let s = s.trim();
            if s.is_empty() {
                "1".to_string()
            } else {
                s.to_string()
            }
        });

        let config = {
            let filtered: std::collections::HashMap<_, _> = dsn
                .params
                .iter()
                .filter(|(key, _)| !AVAILABLE_PARAMS.contains(key.as_str()) && key.contains('.'))
                .map(|(key, val)| (key.clone(), val.clone()))
                .collect();

            if filtered.is_empty() {
                None
            } else {
                Some(filtered)
            }
        };

        let conf = TmqInit {
            group_id,
            client_id,
            offset_reset,
            auto_commit,
            auto_commit_interval_ms,
            snapshot_enable,
            with_table_name,
            offset_seek,
            enable_batch_meta,
            msg_consume_excluded,
            msg_consume_rawdata,
            config,
        };

        Ok(Self {
            info,
            conf,
            timeout,
            server_version: std::sync::OnceLock::new(),
        })
    }

    pub(super) async fn build_consumer(&self) -> RawResult<Consumer> {
        let conn_id = generate_req_id();
        let span = tracing::info_span!("tmq_conn", conn_id = conn_id);

        let (ws_stream, version) = self
            .info
            .connect_with_ty(EndpointType::Tmq)
            .instrument(span.clone())
            .await?;

        let (message_tx, message_rx) = flume::bounded(100);
        let (close_tx, close_rx) = watch::channel(false);

        let (poll_cache_tx, poll_cache_rx) = mpsc::channel(8);
        let _ = poll_cache_tx.send(None).await;

        let tmq_sender = WsTmqSender {
            req_id: Arc::new(AtomicU64::new(1)),
            queries: WsTmqAgent::default(),
            sender: message_tx,
        };

        let topics: Arc<RwLock<Vec<String>>> = Arc::default();

        let support_fetch_raw = conn::is_fetch_raw_supported(&version);
        let support_fetch_raw = Arc::new(AtomicBool::new(support_fetch_raw));

        tokio::spawn(
            conn::run(
                self.info.clone(),
                ws_stream,
                tmq_sender.clone(),
                poll_cache_tx.clone(),
                message_rx,
                close_rx,
                self.conf.clone(),
                topics.clone(),
                support_fetch_raw.clone(),
            )
            .instrument(span),
        );

        let auto_commit_interval_ms = self
            .conf
            .auto_commit_interval_ms
            .as_deref()
            .and_then(|s| s.parse::<u64>().ok());

        Ok(Consumer {
            conn: self.info.build_conn_request(),
            builder: self.info.clone(),
            conn_id,
            tmq_conf: self.conf.clone(),
            sender: tmq_sender,
            close_signal: close_tx,
            timeout: self.timeout,
            topics,
            support_fetch_raw,
            auto_commit: self.conf.auto_commit == "true",
            auto_commit_interval_ms,
            auto_commit_offset: (None, Instant::now()),
            message_id: AtomicU64::new(0),
            cache_sender: poll_cache_tx,
            cache_reader: Mutex::new(poll_cache_rx),
            last_poll_time: AtomicU64::new(0),
            tz: self.info.tz,
        })
    }
}
