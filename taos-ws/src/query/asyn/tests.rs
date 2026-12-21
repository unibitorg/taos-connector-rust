use futures::TryStreamExt;

use super::*;

fn lifecycle_sender() -> (
    WsQuerySender,
    tokio::sync::mpsc::Receiver<WsMessage<bytes::Bytes>>,
) {
    let (tx, rx) = tokio::sync::mpsc::channel(8);
    (
        WsQuerySender {
            version: Version {
                version: "3.3.5.8".into(),
                is_support_binary_sql: true,
            },
            req_id: Default::default(),
            results: Arc::new(HashMap::new()),
            sender: tx,
            queries: Arc::new(HashMap::new()),
            connection_closed: Arc::new(AtomicBool::new(false)),
            live_results: Arc::new(HashMap::new()),
            close_signal: watch::channel(false).0,
        },
        rx,
    )
}

// The cached fetch future outlives ResultSet.sender during field teardown.
// Its cancellation guard must therefore own both maps independently.
async fn cached_fetch_keeps_cleanup_maps_alive(binary: bool) {
    let (mut sender, mut outbound) = lifecycle_sender();
    sender.version.is_support_binary_sql = binary;
    let queries = Arc::downgrade(&sender.queries);
    let results = Arc::downgrade(&sender.results);
    sender.live_results.insert(9, ());
    let mut rows = Box::new(ResultSet {
        sender,
        args: WsResArgs { req_id: 90, id: 9 },
        fields: None,
        fields_count: 0,
        affected_rows: 0,
        precision: Precision::Millisecond,
        summary: (0, 0),
        timing: Duration::ZERO,
        block_future: None,
        closer: None,
        completed: false,
    });
    {
        let mut cx = std::task::Context::from_waker(futures::task::noop_waker_ref());
        assert!(rows.fetch_raw_block(&mut cx).is_pending());
        outbound.try_recv().unwrap();
        if !binary {
            // Advance past legacy Fetch into FetchBlock, which also owns a
            // result -> request mapping while waiting for the binary block.
            let (_, reply) = rows.sender.queries.remove(&0).unwrap();
            reply
                .send(Ok(QueryReply::plain(WsRecvData::Fetch(
                    WsFetchResp::default(),
                ))))
                .unwrap();
            assert!(rows.fetch_raw_block(&mut cx).is_pending());
            outbound.try_recv().unwrap();
            assert_eq!(rows.sender.results.get(&9).map(|v| *v), Some(1));
        }
    }
    assert_eq!(rows.sender.queries.len(), 1);
    let owns_maps = queries.strong_count() == 2 && results.strong_count() == 2;
    if !owns_maps {
        // Fail safely on the old borrowed guard: cancel while sender is
        // still alive, rather than deliberately executing a dangling Drop.
        drop(rows.block_future.take());
    }
    assert!(
        owns_maps,
        "cached fetch cancellation must retain its cleanup maps"
    );
    // No connection, reader, writer, or external sender clone owns a map.
    // Exercise the actual ResultSet field teardown with its cached future.
    drop(rows);
    tokio::time::timeout(Duration::from_secs(2), async {
        while queries.strong_count() != 0 || results.strong_count() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cached fetch and background cleanup must release their maps");
    let free = outbound.recv().await.unwrap();
    assert!(String::from_utf8_lossy(&free.data).contains("free_result"));
}

#[tokio::test]
async fn lifecycle_cached_binary_fetch_owns_cleanup_maps() {
    cached_fetch_keeps_cleanup_maps_alive(true).await;
}

#[tokio::test]
async fn lifecycle_cached_legacy_fetch_owns_cleanup_maps() {
    cached_fetch_keeps_cleanup_maps_alive(false).await;
}

#[tokio::test]
async fn lifecycle_cancel_before_poll_does_not_send() {
    let (sender, mut outbound) = lifecycle_sender();
    drop(sender.send_recv(WsSend::Query {
        req_id: 41,
        sql: "select 1".into(),
    }));
    assert!(sender.queries.is_empty());
    assert!(outbound.try_recv().is_err());
}

#[tokio::test]
async fn lifecycle_cancel_cleans_pending_request() {
    let (sender, mut rx) = lifecycle_sender();
    let worker = sender.clone();
    let task = tokio::spawn(async move {
        worker
            .send_recv(WsSend::Query {
                req_id: 41,
                sql: "select 1".into(),
            })
            .await
    });
    rx.recv().await.unwrap();
    assert_eq!(sender.queries.len(), 1);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(sender.queries.is_empty());
}

#[tokio::test]
async fn lifecycle_cancel_cleans_legacy_fetch_mapping() {
    let (sender, mut rx) = lifecycle_sender();
    let worker = sender.clone();
    let task = tokio::spawn(async move {
        worker
            .send_recv(WsSend::FetchBlock(WsResArgs { req_id: 42, id: 9 }))
            .await
    });
    rx.recv().await.unwrap();
    assert_eq!(sender.results.len(), 1);
    task.abort();
    let _ = task.await;
    assert!(sender.queries.is_empty());
    assert!(sender.results.is_empty());
}

#[tokio::test]
async fn lifecycle_retire_fails_pending_requests() {
    let (sender, mut rx) = lifecycle_sender();
    let mut closed = sender.close_signal.subscribe();
    let client = WsTaos {
        close_signal: sender.close_signal.clone(),
        sender: sender.clone(),
    };
    let worker = sender.clone();
    let task = tokio::spawn(async move {
        worker
            .send_recv(WsSend::Query {
                req_id: 45,
                sql: "select 1".into(),
            })
            .await
    });
    rx.recv().await.unwrap();
    client.close();
    closed.changed().await.unwrap();
    assert!(*closed.borrow());
    assert_eq!(
        task.await.unwrap().unwrap_err().code(),
        WS_ERROR_NO::CONN_CLOSED.as_code()
    );
    assert!(sender.queries.is_empty());
    assert!(sender.ensure_open().is_err());
}

#[tokio::test]
async fn lifecycle_send_failure_cleans_pending_request() {
    let (sender, rx) = lifecycle_sender();
    drop(rx);
    assert!(sender
        .send_recv(WsSend::FetchBlock(WsResArgs { req_id: 43, id: 9 }))
        .await
        .is_err());
    assert!(sender.queries.is_empty());
    assert!(sender.results.is_empty());
}

#[tokio::test]
async fn lifecycle_enqueued_reply_cancel_frees_once() {
    let (sender, mut outbound) = lifecycle_sender();
    let lease = ResultLease {
        args: WsResArgs { req_id: 44, id: 10 },
        live: sender.live_results.clone(),
        sender: sender.sender.clone(),
        closed: sender.connection_closed.clone(),
        close_signal: sender.close_signal.clone(),
    };
    sender.live_results.insert(10, ());
    let (tx, rx) = query_channel::<RawResult<QueryReply>>();
    tx.send(Ok(QueryReply {
        data: Some(WsRecvData::Query(WsQueryResp {
            id: 10,
            ..Default::default()
        })),
        release: Some(lease.clone()),
    }))
    .unwrap();
    // Receiver disappears after oneshot send succeeded, before it polls.
    drop(rx);
    // A racing legacy fetch completion must not free a second time.
    lease.release();
    let free = outbound.recv().await.unwrap();
    assert!(String::from_utf8_lossy(&free.data).contains("free_result"));
    assert!(sender.live_results.is_empty());
    assert!(outbound.try_recv().is_err());
}

// Real local WebSocket transport with controlled replies; no TDengine or
// remote SQL cancellation is claimed by these protocol regression tests.
async fn lifecycle_wire() -> (
    WsTaos,
    tokio::sync::mpsc::Receiver<Message>,
    tokio::sync::mpsc::Sender<Message>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (requests, received) = tokio::sync::mpsc::channel(8);
    let (replies, mut responses) = tokio::sync::mpsc::channel(8);
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        loop {
            tokio::select! {
                response = responses.recv() => {
                    let Some(response) = response else { break };
                    socket.send(response).await.unwrap();
                }
                request = socket.next() => {
                    match request {
                        Some(Ok(Message::Text(text))) if text.contains("\"version\"") => {
                            socket.send(Message::Text(version_response("3.3.7.5").into())).await.unwrap();
                        }
                        Some(Ok(Message::Text(text))) if text.contains("\"conn\"") => {
                            socket.send(Message::Text(CONN_OK.into())).await.unwrap();
                        }
                        Some(Ok(Message::Ping(data))) => {
                            socket.send(Message::Pong(data)).await.unwrap();
                        }
                        Some(Ok(Message::Close(_))) | None => break,
                        Some(Ok(request)) => requests.send(request).await.unwrap(),
                        Some(Err(error)) => panic!("local websocket failed: {error}"),
                    }
                }
            }
        }
    });
    let client = WsTaos::from_dsn(format!("ws://{addr}")).await.unwrap();
    (client, received, replies, server)
}

async fn lifecycle_wire_recv(requests: &mut tokio::sync::mpsc::Receiver<Message>) -> Message {
    tokio::time::timeout(Duration::from_secs(2), requests.recv())
        .await
        .expect("wire request deadline")
        .expect("wire connection remains open")
}

fn lifecycle_wire_req_id(request: &Message) -> u64 {
    match request {
        Message::Binary(bytes) => u64::from_le_bytes(bytes[..8].try_into().unwrap()),
        Message::Text(text) => serde_json::from_str::<serde_json::Value>(text).unwrap()["args"]
            ["req_id"]
            .as_u64()
            .unwrap(),
        other => panic!("unexpected wire request: {other:?}"),
    }
}

fn lifecycle_wire_reply(req_id: u64, id: u64) -> Message {
    Message::Text(
        serde_json::json!({
            "code": 0, "message": "", "action": "query", "req_id": req_id, "id": id,
            "fields_count": 1, "fields_names": ["v"], "fields_types": [4],
            "fields_lengths": [4], "precision": "ms"
        })
        .to_string()
        .into(),
    )
}

#[tokio::test]
async fn lifecycle_wire_late_query_normal_result_and_error() {
    let (client, mut requests, replies, server) = lifecycle_wire().await;
    let mut query = Box::pin(client.s_query("select late"));
    assert!(futures::poll!(&mut query).is_pending());
    let request = lifecycle_wire_recv(&mut requests).await;
    drop(query);
    assert!(client.sender.queries.is_empty());
    replies
        .send(lifecycle_wire_reply(lifecycle_wire_req_id(&request), 9))
        .await
        .unwrap();
    let free = lifecycle_wire_recv(&mut requests).await;
    let free: serde_json::Value = serde_json::from_str(free.to_text().unwrap()).unwrap();
    assert_eq!(free["action"], "free_result");
    assert_eq!(free["args"]["id"], 9);

    let mut query = Box::pin(client.s_query("select normal"));
    assert!(futures::poll!(&mut query).is_pending());
    let request = lifecycle_wire_recv(&mut requests).await;
    let req_id = lifecycle_wire_req_id(&request);
    assert_eq!(&request.into_data()[30..], b"select normal");
    replies
        .send(lifecycle_wire_reply(req_id, 10))
        .await
        .unwrap();
    let rows = query.await.unwrap();
    assert_eq!(AsyncFetchable::fields(&rows)[0].name(), "v");
    drop(rows);
    let free = lifecycle_wire_recv(&mut requests).await;
    let free: serde_json::Value = serde_json::from_str(free.to_text().unwrap()).unwrap();
    assert_eq!(free["action"], "free_result");
    assert_eq!(free["args"]["id"], 10);

    let mut query = Box::pin(client.s_exec("invalid SQL"));
    assert!(futures::poll!(&mut query).is_pending());
    let request = lifecycle_wire_recv(&mut requests).await;
    let req_id = lifecycle_wire_req_id(&request);
    replies
        .send(Message::Text(
            serde_json::json!({
                "code": 0x2600, "message": "fixture SQL error", "action": "query", "req_id": req_id
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let error = query.await.unwrap_err();
    assert_eq!(error.code(), Code::new(0x2600));
    assert!(error.message().contains("fixture SQL error"));
    assert!(client.sender.live_results.is_empty());
    drop(client);
    tokio::time::timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn lifecycle_wire_cached_fetch_timeout_then_connection_teardown() {
    let (client, mut requests, replies, server) = lifecycle_wire().await;
    let mut query = Box::pin(client.s_query("select pending fetch"));
    assert!(futures::poll!(&mut query).is_pending());
    let request = lifecycle_wire_recv(&mut requests).await;
    replies
        .send(lifecycle_wire_reply(lifecycle_wire_req_id(&request), 9))
        .await
        .unwrap();
    let mut rows = Box::new(query.await.unwrap());
    let queries = Arc::downgrade(&rows.sender.queries);
    let results = Arc::downgrade(&rows.sender.results);
    assert!(tokio::time::timeout(
        Duration::from_millis(10),
        futures::future::poll_fn(|cx| rows.fetch_raw_block(cx))
    )
    .await
    .is_err());
    assert!(rows.block_future.is_some());
    let request = lifecycle_wire_recv(&mut requests).await;
    assert_eq!(
        u64::from_le_bytes(request.into_data()[16..24].try_into().unwrap()),
        7
    );
    drop(client);
    tokio::time::timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while queries.strong_count() != 2 || results.strong_count() != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("reader/writer must exit, leaving only rows and its guard");

    // A fresh generation may reuse the result id; old cleanup must stay
    // on its original connection and must not release this new result.
    let (fresh, mut fresh_requests, fresh_replies, fresh_server) = lifecycle_wire().await;
    let mut query = Box::pin(fresh.s_query("select fresh"));
    assert!(futures::poll!(&mut query).is_pending());
    let request = lifecycle_wire_recv(&mut fresh_requests).await;
    fresh_replies
        .send(lifecycle_wire_reply(lifecycle_wire_req_id(&request), 9))
        .await
        .unwrap();
    let fresh_rows = query.await.unwrap();
    drop(rows);
    tokio::time::timeout(Duration::from_secs(2), async {
        while queries.strong_count() != 0 || results.strong_count() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("last cached fetch guard must finish cleanup after connection exit");
    assert!(fresh.sender.live_results.contains_key(&9));
    drop(fresh_rows);
    let free = lifecycle_wire_recv(&mut fresh_requests).await;
    let free: serde_json::Value = serde_json::from_str(free.to_text().unwrap()).unwrap();
    assert_eq!(free["action"], "free_result");
    assert_eq!(free["args"]["id"], 9);
    drop(fresh);
    tokio::time::timeout(Duration::from_secs(2), fresh_server)
        .await
        .unwrap()
        .unwrap();
}

fn block_new_frame(req_id: u64) -> Vec<u8> {
    let mut f = Vec::new();
    f.extend_from_slice(&u64::MAX.to_le_bytes()); // marks BlockNew
    f.extend_from_slice(&0u64.to_le_bytes()); // action
    f.extend_from_slice(&1u16.to_le_bytes()); // block_version
    f.extend_from_slice(&0u64.to_le_bytes()); // timing
    f.extend_from_slice(&req_id.to_le_bytes()); // block_req_id
    f.extend_from_slice(&0u32.to_le_bytes()); // block_code
    f.extend_from_slice(&0u32.to_le_bytes()); // empty block_message
    f.extend_from_slice(&0u64.to_le_bytes()); // result_id
    f.push(1); // finished
    f
}

/// Serve one fake WebSocket connection that answers the SDK `version`
/// handshake. `responder` receives each decoded text request and returns
/// the raw text reply, or `None` to stay silent (so the caller can exercise
/// the existing 2s deadline).
async fn spawn_fake_handshake_ws<F>(responder: F) -> String
where
    F: FnMut(&str) -> Option<String> + Send + 'static,
{
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut server = tokio_tungstenite::accept_async(stream).await.unwrap();
        let mut responder = responder;
        while let Some(Ok(message)) = server.next().await {
            match message {
                Message::Text(text) => {
                    if let Some(reply) = responder(&text) {
                        server.send(Message::Text(reply.into())).await.unwrap();
                    }
                }
                Message::Ping(bytes) => {
                    let _ = server.send(Message::Pong(bytes)).await;
                }
                _ => {}
            }
        }
    });
    format!("ws://{addr}")
}

fn version_response(version: &str) -> String {
    format!(r#"{{"code":0,"message":"","action":"version","version":"{version}"}}"#)
}

const CONN_OK: &str = r#"{"code":0,"message":"","action":"conn"}"#;

#[tokio::test]
async fn version_handshake_accepts_real_wire_version() {
    let dsn = spawn_fake_handshake_ws(|request| {
        if request.contains("version") {
            Some(version_response("3.3.7.5"))
        } else {
            Some(CONN_OK.to_string())
        }
    })
    .await;

    let builder = ConnectionOptions::from_dsn(dsn).unwrap();
    let client = WsTaos::from_wsinfo(&builder)
        .await
        .expect("valid version handshake must succeed without authentication");
    assert_eq!(client.version(), "3.3.7.5");
    assert!(client.is_support_binary_sql());
}

#[tokio::test]
async fn version_handshake_rejects_invalid_numeric_version_without_panicking() {
    let dsn = spawn_fake_handshake_ws(|_| Some(version_response("2.x"))).await;
    let builder = ConnectionOptions::from_dsn(dsn).unwrap();
    let err = WsTaos::from_wsinfo(&builder)
        .await
        .expect_err("numeric-invalid version must be rejected");
    assert!(
        err.to_string().contains("invalid TDengine version `2.x`"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn version_handshake_rejects_non_version_frame_without_panicking() {
    let dsn = spawn_fake_handshake_ws(|_| Some(CONN_OK.to_string())).await;
    let builder = ConnectionOptions::from_dsn(dsn).unwrap();
    let err = WsTaos::from_wsinfo(&builder)
        .await
        .expect_err("non-version first frame must be rejected");
    assert!(
        err.to_string()
            .contains("unexpected version handshake frame"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn version_handshake_rejects_malformed_text_without_panicking() {
    let dsn = spawn_fake_handshake_ws(|_| Some("not-json".to_string())).await;
    let builder = ConnectionOptions::from_dsn(dsn).unwrap();
    let err = WsTaos::from_wsinfo(&builder)
        .await
        .expect_err("malformed handshake JSON must be rejected");
    assert!(
        err.to_string()
            .contains("decode version handshake response failed"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn version_handshake_rejects_declared_error_before_capability_selection() {
    let dsn = spawn_fake_handshake_ws(|_| {
        Some(
            r#"{"code":1,"message":"version refused","action":"version","version":"3.3.7.5"}"#
                .to_string(),
        )
    })
    .await;
    let builder = ConnectionOptions::from_dsn(dsn).unwrap();
    let err = WsTaos::from_wsinfo(&builder)
        .await
        .expect_err("declared handshake error must propagate");
    assert!(
        err.to_string().contains("version refused"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn version_handshake_times_out_with_error_without_panicking() {
    let dsn = spawn_fake_handshake_ws(|_| None).await;
    let builder = ConnectionOptions::from_dsn(dsn).unwrap();
    let err = WsTaos::from_wsinfo(&builder)
        .await
        .expect_err("missing version response must time out as an error");
    assert!(
        err.to_string().contains("version handshake timed out"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn late_response_after_requester_dropped_does_not_panic_and_loop_continues() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (go_tx, go_rx) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut server = tokio_tungstenite::accept_async(stream).await.unwrap();
        // Wait until the requester of req_id 1 has given up.
        go_rx.await.unwrap();
        server
            .send(Message::Binary(block_new_frame(1).into()))
            .await
            .unwrap();
        server
            .send(Message::Binary(block_new_frame(2).into()))
            .await
            .unwrap();
        // keep the connection open until the client goes away
        while server.next().await.is_some() {}
    });

    let codec = crate::ClientConfig::default()
        .async_connect_with(
            format!("ws://{addr}"),
            ws_tool::codec::AsyncDeflateCodec::check_fn,
        )
        .await
        .unwrap();
    let (reader, _writer) = codec.split();

    let queries: QueryAgent = Arc::new(HashMap::new());
    let fetches = Arc::new(QueryResMapper::new());
    let (ws2, _ws_rx) = tokio::sync::mpsc::channel(8);
    let (close_tx, close_rx) = watch::channel(false);

    // req 1: requester times out and drops its receiver; req 2 stays alive.
    let (tx1, rx1) = query_channel();
    let (tx2, rx2) = query_channel();
    queries.insert(1, tx1);
    queries.insert(2, tx2);
    drop(rx1);

    let reader_task = tokio::spawn(read_queries(
        reader,
        queries.clone(),
        fetches,
        Arc::new(HashMap::new()),
        ws2,
        true,
        close_tx,
        Arc::new(AtomicBool::new(false)),
        close_rx,
    ));
    go_tx.send(()).unwrap();

    let received = tokio::time::timeout(Duration::from_secs(5), rx2)
        .await
        .expect("reader loop must keep processing after a dropped receiver")
        .expect("sender must not be dropped")
        .expect("response must be Ok");
    assert!(matches!(
        received.into_data(),
        WsRecvData::BlockNew {
            block_req_id: 2,
            ..
        }
    ));
    assert!(
        !reader_task.is_finished(),
        "reader loop must still be running"
    );
}

#[tokio::test]
async fn negative_timing_response_fails_pending_query_without_panicking() {
    let payload = br#"{"code":0,"req_id":7,"action":"query","id":99,"timing":-130961449}"#;
    let decode_error = serde_json::from_slice::<WsRecv>(payload)
        .expect_err("negative timing must fail strict WsRecv decode");
    assert_eq!(extract_req_id_from_json_payload(payload), Some(7));

    let queries: QueryAgent = Arc::new(HashMap::new());
    let (tx, rx) = query_channel();
    queries.insert(7, tx);

    fail_all_queries_with_decode_error(&queries, &decode_error);

    let received = rx.await.expect("pending query must be notified");
    let error = received.expect_err("decode failure must propagate as RawError");
    assert_eq!(error.code(), WS_ERROR_NO::CONN_CLOSED.as_code());
    assert!(
        error.to_string().contains("websocket connection closed"),
        "unexpected error: {error}"
    );
    assert!(
        error.message().contains("response decode failed"),
        "unexpected error: {error}"
    );
    assert!(queries.is_empty());
}

#[tokio::test]
async fn malformed_response_without_req_id_fails_all_pending_queries_without_panicking() {
    let payload = br#"{"code":0,"action":"query","timing":-1}"#;
    let decode_error = serde_json::from_slice::<WsRecv>(payload)
        .expect_err("negative timing must fail strict WsRecv decode");

    let queries: QueryAgent = Arc::new(HashMap::new());
    let (tx1, rx1) = query_channel();
    let (tx2, rx2) = query_channel();
    queries.insert(10, tx1);
    queries.insert(11, tx2);

    fail_all_queries_with_decode_error(&queries, &decode_error);

    for rx in [rx1, rx2] {
        let received = rx.await.expect("pending query must be notified");
        let error = received.expect_err("decode failure must propagate as RawError");
        assert_eq!(error.code(), WS_ERROR_NO::CONN_CLOSED.as_code());
        assert!(
            error.to_string().contains("websocket connection closed"),
            "unexpected error: {error}"
        );
        assert!(
            error.message().contains("response decode failed"),
            "unexpected error: {error}"
        );
    }
    assert!(queries.is_empty());
}

#[tokio::test]
async fn decode_failure_terminates_connection_and_followup_send_fails_fast() {
    let queries: QueryAgent = Arc::new(HashMap::new());
    let (ws, mut msg_recv) = tokio::sync::mpsc::channel(100);
    let connection_closed = Arc::new(AtomicBool::new(false));
    let sender = WsQuerySender {
        version: Version {
            version: "3.3.1.0".to_string(),
            is_support_binary_sql: true,
        },
        req_id: Default::default(),
        results: Arc::new(HashMap::new()),
        sender: ws,
        queries: queries.clone(),
        connection_closed: connection_closed.clone(),
        live_results: Arc::new(HashMap::new()),
        close_signal: watch::channel(false).0,
    };

    let first_sender = sender.clone();
    let first = tokio::spawn(async move {
        first_sender
            .send_recv(WsSend::Query {
                req_id: 7,
                sql: "select 1".to_string(),
            })
            .await
    });
    let _sent = msg_recv
        .recv()
        .await
        .expect("first request must reach the writer channel");

    let payload = br#"{"code":0,"req_id":7,"action":"query","id":99,"timing":-130961449}"#;
    let decode_error = serde_json::from_slice::<WsRecv>(payload)
        .expect_err("negative timing must fail strict WsRecv decode");
    let (close_signal, _close_listener) = watch::channel(false);
    mark_connection_closed(&connection_closed, &close_signal);
    fail_all_queries_with_decode_error(&queries, &decode_error);

    let first_error = first
        .await
        .expect("first task must not panic")
        .expect_err("decode failure must fail the in-flight request");
    assert_eq!(first_error.code(), WS_ERROR_NO::CONN_CLOSED.as_code());
    assert!(
        first_error.message().contains("response decode failed"),
        "unexpected error: {first_error}"
    );

    let second = tokio::time::timeout(
        Duration::from_millis(50),
        sender.send_recv(WsSend::Query {
            req_id: 8,
            sql: "select 1".to_string(),
        }),
    )
    .await
    .expect("follow-up request must fail fast instead of hanging")
    .expect_err("closed connection must reject follow-up request");
    assert_eq!(second.code(), WS_ERROR_NO::CONN_CLOSED.as_code());
    assert!(
        second.message().contains("reader closed"),
        "unexpected error: {second}"
    );
    assert!(queries.is_empty());
    assert!(
        msg_recv.try_recv().is_err(),
        "closed sender must not enqueue"
    );
}

#[test]
fn test_is_support_binary_sql() -> anyhow::Result<()> {
    std::env::set_var("RUST_LOG", "debug");

    // Preserve the existing legal numeric comparison shape, including the
    // 3.3.0.8 threshold and the real TDengine wire version.
    for (version, expected) in [
        ("3.3.7.5", true),
        ("3.3.0.9", true),
        ("3.3.0.8", true),
        ("3.3.0.7", false),
        ("3.3.0.0", false),
        ("3.3.1.0", true),
        ("2.6.0", false),
    ] {
        assert_eq!(
            is_support_binary_sql(version).unwrap(),
            expected,
            "unexpected capability for version {version}"
        );
    }

    // Invalid numeric versions must surface a typed error instead of
    // panicking or silently defaulting to an ordering.
    for invalid in ["2.x", "3.3.bad.5", ""] {
        let err = is_support_binary_sql(invalid).expect_err("invalid version must not be parsed");
        assert!(
            err.to_string().contains("invalid TDengine version"),
            "unexpected error for `{invalid}`: {err}"
        );
    }

    Ok(())
}

#[tokio::test]
async fn test_client() -> anyhow::Result<()> {
    use futures::TryStreamExt;
    std::env::set_var("RUST_LOG", "debug");
    let dsn = std::env::var("TDENGINE_ClOUD_DSN").unwrap_or("http://localhost:6041".to_string());
    // pretty_env_logger::init();

    let client = WsTaos::from_dsn(dsn).await?;

    let _version = client.version();
    assert_eq!(client.exec("drop database if exists abc_a").await?, 0);
    assert_eq!(client.exec("create database abc_a").await?, 0);
    assert_eq!(
        client
            .exec("create table abc_a.tb1(ts timestamp, v int)")
            .await?,
        0
    );
    assert_eq!(
        client
            .exec("insert into abc_a.tb1 values(1655793421375, 1)")
            .await?,
        1
    );

    let mut rs = client.query("select * from abc_a.tb1").await?;

    #[derive(Debug, serde::Deserialize)]
    #[allow(dead_code)]
    struct A {
        ts: String,
        v: i32,
    }

    let values: Vec<A> = rs.deserialize().try_collect().await?;

    dbg!(values);

    assert_eq!(client.exec("drop database abc_a").await?, 0);
    Ok(())
}

#[tokio::test]
async fn test_client_cloud() -> anyhow::Result<()> {
    std::env::set_var("RUST_LOG", "debug");
    // pretty_env_logger::init();
    let dsn = std::env::var("TDENGINE_ClOUD_DSN");
    if dsn.is_err() {
        println!("Skip test when not in cloud");
        return Ok(());
    }
    let dsn = dsn.unwrap();
    let client = WsTaos::from_dsn(dsn).await?;
    let mut rs = client.query("select * from test.meters limit 10").await?;

    let values = rs.to_records().await?;
    for row in values {
        use itertools::Itertools;
        println!(
            "{}",
            row.into_iter()
                .map(|value| format!("{value:?}"))
                .join(" | ")
        );
    }
    Ok(())
}

#[tokio::test]
async fn ws_show_databases() -> anyhow::Result<()> {
    std::env::set_var("RUST_LOG", "debug");
    use futures::TryStreamExt;
    // let _ = pretty_env_logger::try_init_timed();
    let dsn = std::env::var("TDENGINE_ClOUD_DSN").unwrap_or("http://localhost:6041".to_string());
    let client = WsTaos::from_dsn(dsn).await?;
    let mut rs = client.query("show databases").await?;

    let mut blocks = rs.blocks();
    while let Some(block) = blocks.try_next().await? {
        let values = block.to_values();
        dbg!(values);
    }
    Ok(())
}

#[tokio::test]
async fn ws_write_raw_block() -> anyhow::Result<()> {
    let mut raw = RawBlock::parse_from_raw_block_v2(
        &[0, 0, 0, 0, 0, 0, 0, 0, 2][..],
        &[
            Field::new("ts", taos_query::common::Ty::Timestamp, 8),
            Field::new("v", taos_query::common::Ty::Bool, 1),
        ],
        &[8, 1],
        1,
        Precision::Millisecond,
    );
    raw.with_table_name("tb1");
    dbg!(&raw);

    use futures::TryStreamExt;
    std::env::set_var("RUST_LOG", "debug");
    let dsn = std::env::var("TDENGINE_ClOUD_DSN").unwrap_or("http://localhost:6041".to_string());
    // pretty_env_logger::init();

    let client = WsTaos::from_dsn(dsn).await?;

    let _version = client.version();

    client
        .exec_many([
            "drop database if exists write_raw_block_test",
            "create database write_raw_block_test keep 36500",
            "use write_raw_block_test",
            "create table if not exists tb1(ts timestamp, v bool)",
        ])
        .await?;

    client.write_raw_block(&raw).await?;

    let mut rs = client.query("select * from tb1").await?;

    #[derive(Debug, serde::Deserialize)]
    #[allow(dead_code)]
    struct A {
        ts: String,
        v: Option<bool>,
    }

    let values: Vec<A> = rs.deserialize().try_collect().await?;

    dbg!(values);

    assert_eq!(client.exec("drop database write_raw_block_test").await?, 0);
    Ok(())
}

#[tokio::test]
async fn ws_write_raw_block_with_req_id() -> anyhow::Result<()> {
    let mut raw = RawBlock::parse_from_raw_block_v2(
        &[0, 0, 0, 0, 0, 0, 0, 0, 2][..],
        &[
            Field::new("ts", taos_query::common::Ty::Timestamp, 8),
            Field::new("v", taos_query::common::Ty::Bool, 1),
        ],
        &[8, 1],
        1,
        Precision::Millisecond,
    );
    raw.with_table_name("tb1");
    dbg!(&raw);

    use futures::TryStreamExt;
    std::env::set_var("RUST_LOG", "debug");
    let dsn = std::env::var("TDENGINE_TEST_DSN").unwrap_or("http://localhost:6041".to_string());
    // pretty_env_logger::init();

    let client = WsTaos::from_dsn(dsn).await?;

    let _version = client.version();

    client
        .exec_many([
            "drop database if exists test_ws_write_raw_block_with_req_id",
            "create database test_ws_write_raw_block_with_req_id keep 36500",
            "use test_ws_write_raw_block_with_req_id",
            "create table if not exists tb1(ts timestamp, v bool)",
        ])
        .await?;

    let req_id = 10003;
    client.write_raw_block_with_req_id(&raw, req_id).await?;

    let mut rs = client.query("select * from tb1").await?;

    #[derive(Debug, serde::Deserialize)]
    #[allow(dead_code)]
    struct A {
        ts: String,
        v: Option<bool>,
    }

    let values: Vec<A> = rs.deserialize().try_collect().await?;

    dbg!(values);

    assert_eq!(
        client
            .exec("drop database test_ws_write_raw_block_with_req_id")
            .await?,
        0
    );
    Ok(())
}

#[tokio::test]
#[ignore]
async fn ws_persistent_connection() -> anyhow::Result<()> {
    std::env::set_var("RUST_LOG", "trace");
    pretty_env_logger::init();
    let client = WsTaos::from_dsn("taosws://localhost:6041/").await?;
    let db = "ws_persistent_connection";
    assert_eq!(
        client.exec(format!("drop database if exists {db}")).await?,
        0
    );
    assert_eq!(
        client
            .exec(format!("create database {db} keep 36500"))
            .await?,
        0
    );
    assert_eq!(
            client.exec(
                format!("create table {db}.stb1(ts timestamp,\
                    b1 bool, c8i1 tinyint, c16i1 smallint, c32i1 int, c64i1 bigint,\
                    c8u1 tinyint unsigned, c16u1 smallint unsigned, c32u1 int unsigned, c64u1 bigint unsigned,\
                    cb1 binary(100), cn1 nchar(10),

                    b2 bool, c8i2 tinyint, c16i2 smallint, c32i2 int, c64i2 bigint,\
                    c8u2 tinyint unsigned, c16u2 smallint unsigned, c32u2 int unsigned, c64u2 bigint unsigned,\
                    cb2 binary(10), cn2 nchar(16)) tags (jt json)")
            ).await?,
            0
        );

    // loop n times to test persistent connection
    // do not run in ci env
    let n = 100;
    let interval = Duration::from_secs(3);
    for _ in 0..n {
        assert_eq!(
            client
                .exec(format!(
                    r#"insert into {db}.tb1 using {db}.stb1 tags('{{"key":"数据"}}')
                   values(0,    true, -1,  -2,  -3,  -4,   1,   2,   3,   4,   'abc', '涛思',
                                false,-5,  -6,  -7,  -8,   5,   6,   7,   8,   'def', '数据')
                         (65535,NULL, NULL,NULL,NULL,NULL, NULL,NULL,NULL,NULL, NULL,  NULL,
                                NULL, NULL,NULL,NULL,NULL, NULL,NULL,NULL,NULL, NULL,  NULL)"#
                ))
                .await?,
            2
        );
        assert_eq!(
            client
                .exec(format!(
                    r#"insert into {db}.tb2 using {db}.stb1 tags(NULL)
                   values(1,    true, -1,  -2,  -3,  -4,   1,   2,   3,   4,   'abc', '涛思',
                                false,-5,  -6,  -7,  -8,   5,   6,   7,   8,   'def', '数据')
                         (65536,NULL, NULL,NULL,NULL,NULL, NULL,NULL,NULL,NULL, NULL,  NULL,
                                NULL, NULL,NULL,NULL,NULL, NULL,NULL,NULL,NULL, NULL,  NULL)"#
                ))
                .await?,
            2
        );
        // wait to test persistent connection
        tokio::time::sleep(interval).await;
    }

    client.exec(format!("drop database {db}")).await?;
    Ok(())
}

#[tokio::test]
async fn ws_async_data_flow() -> anyhow::Result<()> {
    std::env::set_var("RUST_LOG", "debug");
    // pretty_env_logger::init();
    let client = WsTaos::from_dsn("taosws://localhost:6041/").await?;
    let db = "ws_async_data_flow";
    assert_eq!(
        client.exec(format!("drop database if exists {db}")).await?,
        0
    );
    assert_eq!(
        client
            .exec(format!("create database {db} keep 36500"))
            .await?,
        0
    );
    assert_eq!(
            client.exec(
                format!("create table {db}.stb1(ts timestamp,\
                    b1 bool, c8i1 tinyint, c16i1 smallint, c32i1 int, c64i1 bigint,\
                    c8u1 tinyint unsigned, c16u1 smallint unsigned, c32u1 int unsigned, c64u1 bigint unsigned,\
                    cb1 binary(100), cn1 nchar(10),

                    b2 bool, c8i2 tinyint, c16i2 smallint, c32i2 int, c64i2 bigint,\
                    c8u2 tinyint unsigned, c16u2 smallint unsigned, c32u2 int unsigned, c64u2 bigint unsigned,\
                    cb2 binary(10), cn2 nchar(16)) tags (jt json)")
            ).await?,
            0
        );
    assert_eq!(
        client
            .exec(format!(
                r#"insert into {db}.tb1 using {db}.stb1 tags('{{"key":"数据"}}')
                   values(0,    true, -1,  -2,  -3,  -4,   1,   2,   3,   4,   'abc', '涛思',
                                false,-5,  -6,  -7,  -8,   5,   6,   7,   8,   'def', '数据')
                         (65535,NULL, NULL,NULL,NULL,NULL, NULL,NULL,NULL,NULL, NULL,  NULL,
                                NULL, NULL,NULL,NULL,NULL, NULL,NULL,NULL,NULL, NULL,  NULL)"#
            ))
            .await?,
        2
    );
    assert_eq!(
        client
            .exec(format!(
                r#"insert into {db}.tb2 using {db}.stb1 tags(NULL)
                   values(1,    true, -1,  -2,  -3,  -4,   1,   2,   3,   4,   'abc', '涛思',
                                false,-5,  -6,  -7,  -8,   5,   6,   7,   8,   'def', '数据')
                         (65536,NULL, NULL,NULL,NULL,NULL, NULL,NULL,NULL,NULL, NULL,  NULL,
                                NULL, NULL,NULL,NULL,NULL, NULL,NULL,NULL,NULL, NULL,  NULL)"#
            ))
            .await?,
        2
    );

    let mut rs = client
        .query(format!("select * from {db}.tb1 order by ts limit 1"))
        .await?;

    #[derive(Debug, serde::Deserialize, PartialEq, Eq)]
    #[allow(dead_code)]
    struct A {
        ts: String,
        b1: bool,
        c8i1: i8,
        c16i1: i16,
        c32i1: i32,
        c64i1: i64,
        c8u1: u8,
        c16u1: u16,
        c32u1: u32,
        c64u1: u64,

        c8i2: i8,
        c16i2: i16,
        c32i2: i32,
        c64i2: i64,
        c8u2: u8,
        c16u2: u16,
        c32u2: u32,
        c64u2: u64,

        cb1: String,
        cb2: String,
        cn1: String,
        cn2: String,
    }

    let values: Vec<A> = rs.deserialize().try_collect().await?;

    assert_eq!(
        values[0],
        A {
            ts: "1970-01-01T08:00:00+08:00".to_string(),
            b1: true,
            c8i1: -1,
            c16i1: -2,
            c32i1: -3,
            c64i1: -4,
            c8u1: 1,
            c16u1: 2,
            c32u1: 3,
            c64u1: 4,
            c8i2: -5,
            c16i2: -6,
            c32i2: -7,
            c64i2: -8,
            c8u2: 5,
            c16u2: 6,
            c32u2: 7,
            c64u2: 8,
            cb1: "abc".to_string(),
            cb2: "def".to_string(),
            cn1: "涛思".to_string(),
            cn2: "数据".to_string(),
        }
    );

    client.exec(format!("drop database {db}")).await?;
    Ok(())
}

async fn spawn_reader_with_server_frame(
    frame: Message,
    ws_capacity: usize,
) -> (
    AsyncDeflateRecv<ReadHalf<BufStream<AsyncStream>>>,
    tokio::sync::mpsc::Sender<WsMessage<bytes::Bytes>>,
    tokio::sync::mpsc::Receiver<WsMessage<bytes::Bytes>>,
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (go_tx, go_rx) = tokio::sync::oneshot::channel::<()>();
    let (sent_tx, sent_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        if go_rx.await.is_ok() {
            let _ = ws.send(frame).await;
            let _ = sent_tx.send(());
            while ws.next().await.is_some() {}
        }
    });

    let codec = crate::ClientConfig::default()
        .async_connect_with(
            format!("ws://{addr}"),
            ws_tool::codec::AsyncDeflateCodec::check_fn,
        )
        .await
        .unwrap();
    let (reader, _writer) = codec.split();
    let (ws2, ws_rx) = tokio::sync::mpsc::channel(ws_capacity);
    (reader, ws2, ws_rx, go_tx, sent_rx, server)
}

#[tokio::test]
async fn ping_when_writer_channel_closed_closes_cleanly_without_panicking() {
    let (reader, ws2, ws_rx, go_tx, _sent_rx, server) =
        spawn_reader_with_server_frame(Message::Ping(b"keepalive".to_vec().into()), 8).await;
    // Simulate writer task having already exited and dropped its receiver.
    drop(ws_rx);

    let queries: QueryAgent = Arc::new(HashMap::new());
    let (close_tx, close_rx) = watch::channel(false);
    let mut observed_close = close_tx.subscribe();
    let connection_closed = Arc::new(AtomicBool::new(false));
    let (tx_pending, rx_pending) = query_channel();
    queries.insert(7, tx_pending);

    let reader_task = tokio::spawn(read_queries(
        reader,
        queries.clone(),
        Arc::new(QueryResMapper::new()),
        Arc::new(HashMap::new()),
        ws2,
        true,
        close_tx,
        connection_closed.clone(),
        close_rx,
    ));
    go_tx.send(()).unwrap();

    tokio::time::timeout(Duration::from_secs(2), reader_task)
        .await
        .expect("reader task must exit promptly when pong send fails")
        .expect("reader task must not panic when writer channel is closed");
    assert!(connection_closed.load(Ordering::SeqCst));
    assert!(observed_close.changed().await.is_ok());
    let err = rx_pending
        .await
        .expect("pending query must receive connection closed error")
        .expect_err("pending query must fail on closed connection");
    assert_eq!(err.code(), WS_ERROR_NO::CONN_CLOSED.as_code());
    assert!(queries.is_empty());
    server.abort();
}

#[tokio::test]
async fn ping_when_writer_channel_full_respects_close_signal_without_panicking() {
    let (reader, ws2, _ws_rx, go_tx, sent_rx, server) =
        spawn_reader_with_server_frame(Message::Ping(b"full-queue".to_vec().into()), 1).await;
    ws2.try_send(WsMessage {
        code: OpCode::Text,
        data: b"backpressure".to_vec().into(),
        close_code: None,
    })
    .unwrap();

    let queries: QueryAgent = Arc::new(HashMap::new());
    let (close_tx, close_rx) = watch::channel(false);
    let connection_closed = Arc::new(AtomicBool::new(false));
    let (tx_pending, rx_pending) = query_channel();
    queries.insert(11, tx_pending);

    let reader_task = tokio::spawn(read_queries(
        reader,
        queries.clone(),
        Arc::new(QueryResMapper::new()),
        Arc::new(HashMap::new()),
        ws2,
        true,
        close_tx.clone(),
        connection_closed.clone(),
        close_rx,
    ));
    go_tx.send(()).unwrap();
    sent_rx.await.unwrap();
    let _ = close_tx.send(true);

    tokio::time::timeout(Duration::from_secs(2), reader_task)
        .await
        .expect("reader task must unblock on close signal even when pong channel is full")
        .expect("reader task must not panic when writer channel is full");
    assert!(connection_closed.load(Ordering::SeqCst));
    let err = rx_pending
        .await
        .expect("pending query must receive connection closed error")
        .expect_err("pending query must fail on close signal");
    assert_eq!(err.code(), WS_ERROR_NO::CONN_CLOSED.as_code());
    server.abort();
}

#[tokio::test]
async fn truncated_binary_frame_closes_cleanly_without_panicking() {
    let (reader, ws2, _ws_rx, go_tx, _sent_rx, server) =
        spawn_reader_with_server_frame(Message::Binary(vec![0xde, 0xad, 0xbe, 0xef].into()), 8)
            .await;

    let queries: QueryAgent = Arc::new(HashMap::new());
    let (close_tx, close_rx) = watch::channel(false);
    let connection_closed = Arc::new(AtomicBool::new(false));
    let (tx_pending, rx_pending) = query_channel();
    queries.insert(19, tx_pending);

    let reader_task = tokio::spawn(read_queries(
        reader,
        queries.clone(),
        Arc::new(QueryResMapper::new()),
        Arc::new(HashMap::new()),
        ws2,
        true,
        close_tx,
        connection_closed.clone(),
        close_rx,
    ));
    go_tx.send(()).unwrap();

    tokio::time::timeout(Duration::from_secs(2), reader_task)
        .await
        .expect("reader task must exit promptly on truncated binary frame")
        .expect("reader task must not panic on truncated binary frame");
    assert!(connection_closed.load(Ordering::SeqCst));
    let err = rx_pending
        .await
        .expect("pending query must receive decode failure")
        .expect_err("pending query must fail on truncated binary frame");
    assert_eq!(err.code(), WS_ERROR_NO::CONN_CLOSED.as_code());
    assert!(
        err.message().contains("binary response decode failed"),
        "unexpected error: {err}"
    );
    server.abort();
}
