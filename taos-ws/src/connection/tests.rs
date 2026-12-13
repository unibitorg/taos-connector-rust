use super::*;
use crate::query::asyn::{Error as QueryError, WS_ERROR_NO};
use serde_json::json;
use std::time::Duration;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

#[test]
fn connection_options_parse_auth_database_and_mode() {
    let options =
        ConnectionOptions::from_dsn("taos+https://reader:sample@localhost/db?conn_mode=1").unwrap();
    assert_eq!(options.to_query_url(), "wss://localhost:6041/rest/ws");
    assert_eq!(
        serde_json::to_value(options.to_conn_request()).unwrap(),
        json!({"user": "reader", "password": "sample", "db": "db", "mode": 0})
    );
    for dsn in ["taos:///", "ws://localhost", "tmq://localhost"] {
        let options = ConnectionOptions::from_dsn(dsn).unwrap();
        assert_eq!(options.to_ws_url(), "ws://localhost:6041/ws");
        assert_eq!(
            serde_json::to_value(options.to_conn_request()).unwrap(),
            json!({"user": "root", "password": "taosdata", "db": ""})
        );
    }
    assert!(ConnectionOptions::from_dsn("other://localhost").is_err());
    assert!(ConnectionOptions::from_dsn("ws://localhost?conn_mode=invalid").is_err());
}

#[test]
fn connection_options_route_token_and_classify_cloud() {
    let options =
        ConnectionOptions::from_dsn("wss://example.cloud.tdengine.com/source?token=test-token")
            .unwrap();
    assert!(options.is_cloud());
    for (actual, path) in [
        (options.to_ws_url(), "ws"),
        (options.to_query_url(), "rest/ws"),
        (options.to_stmt_url(), "rest/stmt"),
        (options.to_tmq_url(), "rest/tmq"),
        (options.to_schemaless_url(), "rest/schemaless"),
    ] {
        assert_eq!(
            actual,
            format!("wss://example.cloud.tdengine.com/{path}?token=test-token")
        );
    }
    assert!(
        ConnectionOptions::from_dsn("wss://example.cloud.taosdata.com")
            .unwrap()
            .is_cloud()
    );
    assert!(!ConnectionOptions::from_dsn("ws://localhost:6041")
        .unwrap()
        .is_cloud());
    assert_eq!(
        serde_json::to_value(options.to_conn_request()).unwrap(),
        json!({"user": "root", "password": "taosdata", "db": "source"})
    );
}

#[test]
fn connection_options_rebind_database_without_mutating_source() {
    let options = ConnectionOptions::from_dsn("ws://localhost/source?conn_mode=1").unwrap();
    let rebound = options.for_database(Some("selected".into()));
    assert_eq!(rebound.to_query_url(), options.to_query_url());
    assert_eq!(
        serde_json::to_value(rebound.to_conn_request()).unwrap(),
        json!({"user": "root", "password": "taosdata", "db": "selected", "mode": 0})
    );
    assert_eq!(
        serde_json::to_value(options.to_conn_request()).unwrap()["db"],
        "source"
    );
    assert_eq!(
        serde_json::to_value(options.for_database(None).to_conn_request()).unwrap()["db"],
        ""
    );
}

#[test]
fn connection_errors_preserve_query_errno_and_messages() {
    let cases = [
        (
            RawError::from(ConnectError::Unauthorized("ws://localhost/ws".into())),
            RawError::from(QueryError::Unauthorized("ws://localhost/ws".into())),
        ),
        (
            RawError::from(ConnectError::from(
                ws_tool::errors::WsError::HandShakeFailed("404 Not Found".into()),
            )),
            RawError::from(QueryError::from(ws_tool::errors::WsError::HandShakeFailed(
                "404 Not Found".into(),
            ))),
        ),
        (
            RawError::from(ConnectError::from(
                tokio_tungstenite::tungstenite::Error::ConnectionClosed,
            )),
            RawError::from(QueryError::from(
                tokio_tungstenite::tungstenite::Error::ConnectionClosed,
            )),
        ),
    ];
    for (actual, expected) in cases {
        assert_eq!(actual.code(), expected.code());
        assert_eq!(actual.to_string(), expected.to_string());
    }
    assert_eq!(WS_ERROR_NO::UNAUTHORIZED as u32, UNAUTHORIZED);
    assert_eq!(WS_ERROR_NO::WEBSOCKET_ERROR as u32, WEBSOCKET_ERROR);
}

// 本地握手服务按请求给出 HTTP 状态，返回全部路径作为完成应答；无需 TDengine 或 sleep。
async fn handshake_server(
    statuses: Vec<u16>,
) -> (ConnectionOptions, tokio::task::JoinHandle<Vec<String>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let options =
        ConnectionOptions::from_dsn(format!("ws://{}", listener.local_addr().unwrap())).unwrap();
    let task = tokio::spawn(async move {
        let mut paths = Vec::new();
        for status in statuses {
            let (stream, _) = listener.accept().await.unwrap();
            let result = tokio_tungstenite::accept_hdr_async(
                stream,
                |request: &Request, response: Response| {
                    paths.push(request.uri().path().to_owned());
                    if status == 101 {
                        Ok(response)
                    } else {
                        Err(Response::builder().status(status).body(None).unwrap())
                    }
                },
            )
            .await;
            assert_eq!(result.is_ok(), status == 101);
        }
        paths
    });
    (options, task)
}

async fn verify_endpoint_fallback(ws_tool: bool) {
    for statuses in [
        vec![101],
        vec![400, 101],
        vec![404, 101],
        vec![401],
        vec![404, 401],
        vec![500],
    ] {
        let expected_paths = if statuses.len() == 2 {
            vec!["/ws", "/rest/ws"]
        } else {
            vec!["/ws"]
        };
        let final_status = *statuses.last().unwrap();
        let (options, server) = handshake_server(statuses).await;
        let url = options.to_query_url();
        let result = if ws_tool {
            options.ws_tool_build_stream(url).await.map(|_| ())
        } else {
            options.build_stream(url).await.map(|_| ())
        };
        if final_status == 101 {
            result.unwrap();
        } else {
            let error = result.unwrap_err();
            if final_status == 401 {
                assert_eq!(error.code(), WS_ERROR_NO::UNAUTHORIZED.as_code());
                assert!(error.to_string().contains("Authentication failure"));
            } else if ws_tool {
                assert_eq!(error.code(), WS_ERROR_NO::WEBSOCKET_ERROR.as_code());
            } else {
                assert_eq!(error.code(), taos_query::prelude::Code::FAILED);
            }
        }
        assert_eq!(server.await.unwrap(), expected_paths);
    }
}

#[tokio::test]
async fn tungstenite_handshake_fallback_and_auth_errors() {
    tokio::time::timeout(Duration::from_secs(5), verify_endpoint_fallback(false))
        .await
        .unwrap();
}

#[tokio::test]
async fn ws_tool_handshake_fallback_and_auth_errors() {
    tokio::time::timeout(Duration::from_secs(5), verify_endpoint_fallback(true))
        .await
        .unwrap();
}

#[test]
fn sync_handshake_fallback_and_auth_errors() {
    taos_query::block_in_place_or_global(async {
        tokio::time::timeout(Duration::from_secs(5), verify_endpoint_fallback(true))
            .await
            .unwrap();
    });
}
