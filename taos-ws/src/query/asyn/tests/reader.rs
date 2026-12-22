//! Reader task behaviour on late, malformed and control frames.

use futures::{SinkExt, StreamExt};
use tokio::io::{BufStream, ReadHalf};
use tokio_tungstenite::tungstenite::Message;
use ws_tool::{codec::AsyncDeflateRecv, stream::AsyncStream};

use crate::query::asyn::reader::read_queries;
use crate::query::asyn::*;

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
