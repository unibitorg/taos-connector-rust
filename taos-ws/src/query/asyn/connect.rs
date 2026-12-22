//! Connection establishment: handshake, login and the reader/writer tasks.

use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Duration;

use anyhow::bail;
use dashmap::DashMap as HashMap;
use futures::{SinkExt, StreamExt};
use taos_query::prelude::{RawError, RawResult};
use tokio::{sync::watch, time};
use tokio_tungstenite::tungstenite::Message;
use ws_tool::{frame::OpCode, Message as WsMessage};

use super::{
    error::{Error, WS_ERROR_NO},
    mark_connection_closed,
    reader::read_queries,
    version::{is_support_binary_sql, version_from_handshake_payload},
    QueryInner, QueryResMapper, Version, WsQuerySender, WsTaos,
};
use crate::connection::ConnectionOptions;
use crate::query::infra::{ToMessage, WsRecv, WsRecvData, WsSend};

impl WsTaos {
    #[allow(dead_code)]
    pub(crate) async fn tung_from_wsinfo(info: &ConnectionOptions) -> RawResult<Self> {
        let ws = info.build_stream(info.to_query_url()).await?;

        let req_id = 0;
        let (mut sender, mut reader) = ws.split();

        let version = WsSend::Version;
        sender
            .send(version.to_tungstenite_msg())
            .await
            .map_err(|err| {
                RawError::any(err)
                    .with_code(WS_ERROR_NO::WEBSOCKET_ERROR.as_code())
                    .context("Send version request message error")
            })?;
        let duration = Duration::from_secs(8);
        let version_future = async {
            let max_non_version = 5;
            let mut count = 0;
            loop {
                count += 1;
                if let Some(message) = reader.next().await {
                    match message {
                        Ok(Message::Text(text)) => {
                            let v: WsRecv = serde_json::from_str(&text).map_err(|err| {
                                RawError::any(err)
                                    .with_code(WS_ERROR_NO::WEBSOCKET_ERROR.as_code())
                                    .context("Parser text as json error")
                            })?;
                            let (_req_id, data, ok) = v.ok();
                            match data {
                                WsRecvData::Version { version } => {
                                    ok?;
                                    return Ok(version);
                                }
                                data => bail!("unexpected version handshake frame: {data:?}"),
                            }
                        }
                        Ok(Message::Ping(bytes)) => {
                            sender.send(Message::Pong(bytes)).await.map_err(|err| {
                                RawError::any(err)
                                    .with_code(WS_ERROR_NO::WEBSOCKET_ERROR.as_code())
                                    .context("Send pong message error")
                            })?;
                            if count >= max_non_version {
                                bail!("version handshake received too many non-version frames");
                            }
                            count += 1;
                        }
                        message => bail!("unexpected version handshake message: {message:?}"),
                    }
                } else {
                    bail!("Expect version message, but got nothing");
                }
            }
        };
        let version = match tokio::time::timeout(duration, version_future).await {
            Ok(Ok(version)) => version,
            Ok(Err(err)) => {
                return Err(RawError::any(err).context("Version fetching error"));
            }
            Err(_) => {
                return Err(RawError::from_string(
                    "version handshake timed out waiting for a version response",
                ))
            }
        };
        let _is_v3 = !version.starts_with('2');
        let is_support_binary_sql = is_support_binary_sql(&version)?;

        let login = WsSend::Conn {
            req_id,
            req: info.to_conn_request(),
        };
        sender
            .send(login.to_tungstenite_msg())
            .await
            .map_err(Error::from)?;
        while let Some(Ok(message)) = reader.next().await {
            match message {
                Message::Text(text) => {
                    let v: WsRecv = serde_json::from_str(&text).unwrap();
                    let (_req_id, data, ok) = v.ok();
                    match data {
                        WsRecvData::Conn => {
                            ok?;
                            break;
                        }
                        WsRecvData::Version { .. } => {
                            continue;
                        }
                        data => {
                            return Err(RawError::from_string(format!(
                                "Unexpected login result: {data:?}"
                            )))
                        }
                    }
                }
                Message::Ping(bytes) => {
                    sender
                        .send(Message::Pong(bytes))
                        .await
                        .map_err(|err| RawError::from_any(err))?;
                }
                _ => {
                    return Err(RawError::from_string(format!(
                        "unexpected message on login: {:?}",
                        message
                    )));
                }
            }
        }

        let queries2 = Arc::new(QueryInner::new());

        let fetches_sender = Arc::new(QueryResMapper::new());
        let results = fetches_sender.clone();
        let live_results = Arc::new(HashMap::new());

        let queries2_cloned = queries2.clone();
        let queries3 = queries2.clone();
        let connection_closed = Arc::new(AtomicBool::new(false));
        let writer_connection_closed = connection_closed.clone();

        let (ws, mut msg_recv) = tokio::sync::mpsc::channel(100);
        let _ws2 = ws.clone();

        // Connection watcher
        let (tx, mut rx) = watch::channel(false);
        let _close_listener = rx.clone();

        tokio::spawn(async move {
            let mut interval = time::interval(Duration::from_millis(10));

            'ws: loop {
                tokio::select! {
                    _ = interval.tick() => {
                        //
                        // println!("10ms passed");
                    }
                    Some(msg) = msg_recv.recv() => {
                        // dbg!(&msg);
                        if let Err(err) = sender.send(msg).await {
                            log::error!("Write websocket error: {}", err);
                                writer_connection_closed.store(true, Ordering::SeqCst);
                                let mut keys = Vec::new();
                                queries3.iter().for_each(|r| keys.push(*r.key()));
                                // queries3.for_each_async(|k, _| {
                                //     keys.push(*k);
                                // }).await;
                                for k in keys {
                                    if let Some((_, sender)) = queries3.remove(&k) {
                                        let _ = sender.send(Err(RawError::new(WS_ERROR_NO::CONN_CLOSED.as_code(), err.to_string())));
                                    }
                                }
                                break 'ws;
                            }
                    }
                    _ = rx.changed() => {
                        writer_connection_closed.store(true, Ordering::SeqCst);
                        let _ = sender.close().await;
                        log::trace!("close sender task");
                        break 'ws;
                    }
                }
            }
        });

        tokio::spawn(async move {
            // read_queries(reader, queries2, fetches_sender, ws2, is_v3, close_listener).await
        });
        let (ws, mut _msg_recv) = tokio::sync::mpsc::channel(100);
        let ws_cloned: tokio::sync::mpsc::Sender<WsMessage<bytes::Bytes>> = ws.clone();

        Ok(Self {
            close_signal: tx.clone(),
            sender: WsQuerySender {
                version: Version {
                    version: version,
                    is_support_binary_sql: is_support_binary_sql,
                },
                req_id: Default::default(),
                sender: ws_cloned,
                queries: queries2_cloned,
                results,
                connection_closed,
                live_results,
                close_signal: tx.clone(),
            },
        })
    }

    pub(crate) async fn from_wsinfo(info: &ConnectionOptions) -> RawResult<Self> {
        let ws = info.ws_tool_build_stream(info.to_query_url()).await?;

        let req_id = 0;
        let (mut reader, mut sender) = ws.split();

        let version = WsSend::Version;
        sender
            .send(OpCode::Text, &serde_json::to_vec(&version).unwrap())
            .await
            .map_err(Error::from)?;

        let duration = Duration::from_secs(2);
        let version = match tokio::time::timeout(duration, reader.receive()).await {
            Ok(Ok((header, payload))) => match header.code {
                OpCode::Text => version_from_handshake_payload(payload)?,
                code => {
                    return Err(RawError::new(
                        WS_ERROR_NO::WEBSOCKET_ERROR.as_code(),
                        format!("unexpected version handshake frame opcode: {code:?}"),
                    ))
                }
            },
            Ok(Err(err)) => {
                return Err(RawError::new(
                    WS_ERROR_NO::WEBSOCKET_ERROR.as_code(),
                    format!("version handshake receive failed: {err}"),
                ))
            }
            Err(_) => {
                return Err(RawError::new(
                    WS_ERROR_NO::WEBSOCKET_ERROR.as_code(),
                    "version handshake timed out after 2s waiting for a version response",
                ))
            }
        };
        let is_support_binary_sql = is_support_binary_sql(&version)?;
        let is_v3 = !version.starts_with('2');

        let login = WsSend::Conn {
            req_id,
            req: info.to_conn_request(),
        };
        sender
            .send(OpCode::Text, &serde_json::to_vec(&login).unwrap())
            .await
            .map_err(Error::from)?;

        if let Ok(frame) = reader.receive().await {
            let (header, payload) = frame;
            let code = header.code;
            match code {
                OpCode::Text => {
                    let v: WsRecv = serde_json::from_slice(&payload).map_err(|err| {
                        RawError::new(
                            WS_ERROR_NO::WEBSOCKET_ERROR.as_code(),
                            format!("decode login response failed: {err}"),
                        )
                    })?;
                    let (_req_id, data, ok) = v.ok();
                    match data {
                        WsRecvData::Conn => ok?,
                        other => {
                            return Err(RawError::new(
                                WS_ERROR_NO::WEBSOCKET_ERROR.as_code(),
                                format!("unexpected login response payload: {other:?}"),
                            ));
                        }
                    }
                }
                _ => {
                    return Err(RawError::from_string(format!(
                        "unexpected frame on login: {:?}",
                        frame
                    )));
                }
            }
        }

        let queries2 = Arc::new(QueryInner::new());

        let fetches_sender = Arc::new(QueryResMapper::new());
        let results = fetches_sender.clone();
        let live_results = Arc::new(HashMap::new());

        let queries2_cloned = queries2.clone();
        let queries3 = queries2.clone();
        let connection_closed = Arc::new(AtomicBool::new(false));
        let writer_connection_closed = connection_closed.clone();
        let reader_connection_closed = connection_closed.clone();

        let (ws, mut msg_recv) = tokio::sync::mpsc::channel(100);
        let ws2: tokio::sync::mpsc::Sender<WsMessage<bytes::Bytes>> = ws.clone();

        // Connection watcher
        let (tx, mut rx) = watch::channel(false);
        let close_listener = rx.clone();
        let writer_close_signal = tx.clone();

        tokio::spawn(async move {
            let mut interval = time::interval(Duration::from_millis(10));

            'ws: loop {
                tokio::select! {
                    _ = interval.tick() => {
                        //
                        // println!("10ms passed");
                    }
                    Some(msg) = msg_recv.recv() => {
                        // dbg!(&msg);
                        if writer_connection_closed.load(Ordering::SeqCst) { break 'ws; }
                        let opcode = msg.code;
                        let msg = msg.data;
                        let sent = tokio::select! {
                            result = sender.send(opcode, &msg) => result,
                            _ = rx.changed() => {
                                writer_connection_closed.store(true, Ordering::SeqCst);
                                break 'ws;
                            }
                        };
                        if let Err(err) = sent {
                            log::error!("Write websocket error: {}", err);
                                mark_connection_closed(&writer_connection_closed, &writer_close_signal);
                                let mut keys = Vec::new();
                                queries3.iter().for_each(|r| keys.push(*r.key()));

                                for k in keys {
                                    if let Some((_, sender)) = queries3.remove(&k) {
                                        let _ = sender.send(Err(RawError::new(WS_ERROR_NO::CONN_CLOSED.as_code(), err.to_string())));
                                    }
                                }
                                break 'ws;
                            }
                    }
                    _ = rx.changed() => {
                        writer_connection_closed.store(true, Ordering::SeqCst);
                        let _ = sender.send(OpCode::Close, b"").await;
                        log::trace!("close sender task");
                        break 'ws;
                    }
                }
            }
        });

        let reader_close_signal = tx.clone();
        let reader_live_results = live_results.clone();
        tokio::spawn(async move {
            read_queries(
                reader,
                queries2,
                fetches_sender,
                reader_live_results,
                ws2,
                is_v3,
                reader_close_signal,
                reader_connection_closed,
                close_listener,
            )
            .await
        });
        let ws_cloned = ws.clone();

        Ok(Self {
            close_signal: tx.clone(),
            sender: WsQuerySender {
                version: Version {
                    version: version,
                    is_support_binary_sql: is_support_binary_sql,
                },
                req_id: Default::default(),
                sender: ws_cloned,
                queries: queries2_cloned,
                results,
                connection_closed,
                live_results,
                close_signal: tx.clone(),
            },
        })
    }
}
