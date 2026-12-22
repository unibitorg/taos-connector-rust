//! `version` handshake outcomes against a local WebSocket server.

use futures::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::Message;

use super::{version_response, CONN_OK};
use crate::query::asyn::*;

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
