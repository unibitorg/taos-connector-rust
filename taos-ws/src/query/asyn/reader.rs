//! Reader task: decodes inbound frames and routes them to pending requests.

use std::sync::{atomic::Ordering, Arc};
use std::time::Duration;

use dashmap::DashMap as HashMap;
use tokio::io::{BufStream, ReadHalf};
use tokio::{sync::watch, time};
use ws_tool::{codec::AsyncDeflateRecv, frame::OpCode, stream::AsyncStream, Message as WsMessage};

use super::{
    extract_req_id_from_json_payload, fail_all_queries_with_connection_closed,
    fail_all_queries_with_decode_error, mark_connection_closed,
    tdengine_ws_connection_closed_error, ConnectionClosed, QueryAgent, QueryReply, QueryResMapper,
    ResultLease, WsSender,
};
use crate::query::infra::{ReqId, ResId, WsRecv, WsRecvData, WsResArgs};

pub(super) const PONG_SEND_TIMEOUT: Duration = Duration::from_secs(1);

pub(super) enum DecodedBinaryFrame {
    BlockNew {
        block_version: u16,
        timing: Duration,
        block_req_id: ReqId,
        block_code: u32,
        block_message: String,
        result_id: ResId,
        finished: bool,
        raw: Vec<u8>,
    },
    Block {
        res_id: ResId,
        timing: Duration,
        raw: Vec<u8>,
    },
}

pub(super) fn decode_binary_frame(
    block: &[u8],
    is_v3: bool,
) -> std::io::Result<DecodedBinaryFrame> {
    use taos_query::util::InlinableRead;

    let mut slice = block;
    let offset = if is_v3 { 16 } else { 8 };
    let mut is_block_new = false;

    let timing = if is_v3 {
        let timing = slice.read_u64()?;
        if timing == u64::MAX {
            is_block_new = true;
            Duration::ZERO
        } else {
            Duration::from_nanos(timing)
        }
    } else {
        Duration::ZERO
    };

    if is_block_new {
        let _action = slice.read_u64()?;
        let block_version = slice.read_u16()?;
        let timing = Duration::from_nanos(slice.read_u64()?);
        let block_req_id = slice.read_u64()?;
        let block_code = slice.read_u32()?;
        let block_message = slice.read_inlined_str::<4>()?;
        let result_id = slice.read_u64()?;
        let finished = slice.read_u8()? == 1;
        let raw = if finished {
            Vec::new()
        } else {
            slice.read_inlined_bytes::<4>()?
        };
        return Ok(DecodedBinaryFrame::BlockNew {
            block_version,
            timing,
            block_req_id,
            block_code,
            block_message,
            result_id,
            finished,
            raw,
        });
    }

    let res_id = slice.read_u64()?;
    let raw = block
        .get(offset..)
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!(
                    "binary frame shorter than header offset {offset} (len={})",
                    block.len()
                ),
            )
        })?
        .to_vec();
    Ok(DecodedBinaryFrame::Block {
        res_id,
        timing,
        raw,
    })
}

pub(super) async fn read_queries(
    mut reader: AsyncDeflateRecv<ReadHalf<BufStream<AsyncStream>>>,
    queries_sender: QueryAgent,
    fetches_sender: Arc<QueryResMapper>,
    live_results: Arc<HashMap<ResId, ()>>,
    ws2: WsSender,
    is_v3: bool,
    close_signal: watch::Sender<bool>,
    connection_closed: ConnectionClosed,
    mut close_listener: watch::Receiver<bool>,
) {
    let ws3 = ws2.clone();
    let mut ping_close = close_listener.clone();
    tokio::spawn(async move {
        let mut interval = time::interval(Duration::from_secs(29));
        loop {
            tokio::select! { _ = interval.tick() => {}, _ = ping_close.changed() => break }
            if let Err(err) = ws3
                .send(WsMessage {
                    code: OpCode::Ping,
                    data: b"TAOS".to_vec().into(),
                    close_code: None,
                })
                .await
            {
                log::trace!("sending ping message error: {err:?}");
                break;
            }
        }
    });
    'ws: loop {
        tokio::select! {
            frame = reader.receive() => {
                let (header, payload) = match frame {
                    Ok(frame) => frame,
                    Err(error) => {
                        log::warn!("TDengine websocket reader failed: {error}");
                        mark_connection_closed(&connection_closed, &close_signal);
                        fail_all_queries_with_connection_closed(
                            &queries_sender,
                            format!("websocket receive failed: {error}"),
                        );
                        break 'ws;
                    }
                };
                let code = header.code;
                match code {
                    OpCode::Text => {

                        log::trace!("received json response: {payload}", payload = String::from_utf8_lossy(&payload));
                        let v: WsRecv = match serde_json::from_slice(&payload) {
                            Ok(v) => v,
                            Err(error) => {
                                let req_id = extract_req_id_from_json_payload(&payload);
                                log::error!(
                                    "failed to decode TDengine websocket JSON response: {error}; req_id={req_id:?}; payload_bytes={payload_len}",
                                    payload_len = payload.len()
                                );
                                mark_connection_closed(&connection_closed, &close_signal);
                                fail_all_queries_with_decode_error(&queries_sender, &error);
                                break 'ws;
                            }
                        };

                        let (req_id, data, ok) = v.ok();
                        match &data {
                            WsRecvData::Query(query) => {
                                let release = if ok.is_ok() && !query.is_update && query.id != 0 {
                                    live_results.insert(query.id, ());
                                    Some(ResultLease { args: WsResArgs { req_id, id: query.id },
                                        live: live_results.clone(), sender: ws2.clone(),
                                        closed: connection_closed.clone(), close_signal: close_signal.clone() })
                                } else { None };
                                let reply = ok.map(|_| QueryReply { data: Some(data), release });
                                if let Some((_, sender)) = queries_sender.remove(&req_id) {
                                    // On failure the returned QueryReply drops its result lease.
                                    let _ = sender.send(reply);
                                } // Missing request: reply drops its result lease here.
                            }
                            WsRecvData::Fetch(fetch) => {
                                let id = fetch.id;
                                if fetch.completed && ok.is_ok() {
                                    ResultLease { args: WsResArgs { req_id, id }, live: live_results.clone(),
                                        sender: ws2.clone(), closed: connection_closed.clone(),
                                        close_signal: close_signal.clone() }.release();
                                }
                                // dbg!(&queries_sender);
                                if let Some((_, sender)) = queries_sender.remove(&req_id)
                                {
                                    let _ = sender.send(ok.map(|_| QueryReply::plain(data)));
                                } else {
                                    log::warn!("req_id {req_id} not detected, message might be lost");
                                }
                            }
                            WsRecvData::FetchBlock => {
                                assert!(ok.is_err());
                                if let Some((_, sender)) = queries_sender.remove(&req_id)
                                {
                                    let _ = sender.send(ok.map(|_| QueryReply::plain(data)));
                                } else {
                                    log::warn!("req_id {req_id} not detected, message might be lost");
                                }
                            }
                            WsRecvData::WriteMeta => {
                                if let Some((_, sender)) = queries_sender.remove(&req_id)
                                {
                                    let _ = sender.send(ok.map(|_| QueryReply::plain(data)));
                                } else {
                                    log::warn!("req_id {req_id} not detected, message might be lost");
                                }
                            }
                            WsRecvData::WriteRaw => {
                                if let Some((_, sender)) = queries_sender.remove(&req_id)
                                {
                                    let _ = sender.send(ok.map(|_| QueryReply::plain(data)));
                                } else {
                                    log::warn!("req_id {req_id} not detected, message might be lost");
                                }
                            }
                            WsRecvData::WriteRawBlock | WsRecvData::WriteRawBlockWithFields => {
                                if let Some((_, sender)) = queries_sender.remove(&req_id)
                                {
                                    let _ = sender.send(ok.map(|_| QueryReply::plain(data)));
                                } else {
                                    log::warn!("req_id {req_id} not detected, message might be lost");
                                }
                            }

                            // Block type is for binary.
                            _ => unreachable!(),
                        }
                    }
                    OpCode::Binary => {
                        match decode_binary_frame(payload, is_v3) {
                            Ok(DecodedBinaryFrame::BlockNew {
                                block_version,
                                timing,
                                block_req_id,
                                block_code,
                                block_message,
                                result_id,
                                finished,
                                raw,
                            }) => {
                                if finished && block_code == 0 {
                                    // The binary fetch protocol frees a finished result in taosAdapter.
                                    live_results.remove(&result_id);
                                }
                                if let Some((_, sender)) = queries_sender.remove(&block_req_id) {
                                    if sender
                                        .send(Ok(QueryReply::plain(WsRecvData::BlockNew {
                                            block_version,
                                            timing,
                                            block_req_id,
                                            block_code,
                                            block_message,
                                            finished,
                                            raw,
                                        })))
                                        .is_err()
                                    {
                                        log::debug!("req_id {block_req_id}: requester gave up, discarding late BlockNew response");
                                    }
                                } else {
                                    log::warn!("req_id {block_req_id} not detected, message might be lost");
                                }
                            }
                            Ok(DecodedBinaryFrame::Block {
                                res_id,
                                timing,
                                raw,
                            }) => {
                                if let Some((_, req_id)) = fetches_sender.remove(&res_id) {
                                    let reply = if is_v3 {
                                        WsRecvData::Block { timing, raw }
                                    } else {
                                        WsRecvData::BlockV2 { timing, raw }
                                    };
                                    if let Some((_, sender)) = queries_sender.remove(&req_id) {
                                        log::trace!("send data to fetches with id {}", res_id);
                                        if sender.send(Ok(QueryReply::plain(reply))).is_err() {
                                            log::debug!("req_id {req_id} res_id {res_id}: requester gave up, discarding late block response");
                                        }
                                    } else {
                                        log::warn!("req_id {res_id} not detected, message might be lost");
                                    }
                                } else {
                                    log::warn!("result id {res_id} not found");
                                }
                            }
                            Err(error) => {
                                log::error!(
                                    "failed to decode TDengine websocket binary response: {error}; payload_bytes={}",
                                    payload.len()
                                );
                                mark_connection_closed(&connection_closed, &close_signal);
                                fail_all_queries_with_connection_closed(
                                    &queries_sender,
                                    format!(
                                        "TDengine websocket binary response decode failed: {error}"
                                    ),
                                );
                                break 'ws;
                            }
                        }
                    }
                    OpCode::Close => {
                        // taosAdapter should never send close frame to client.
                        // So all close frames should be treated as error.

                        log::warn!("websocket connection is closed normally");
                        mark_connection_closed(&connection_closed, &close_signal);
                        fail_all_queries_with_connection_closed(
                            &queries_sender,
                            "received close message",
                        );

                        break 'ws;
                    }
                    OpCode::Ping => {
                        let pong = WsMessage {
                            code: OpCode::Pong,
                            data: payload.to_vec().into(),
                            close_code: None,
                        };
                        tokio::select! {
                            res = ws2.send_timeout(pong, PONG_SEND_TIMEOUT) => {
                                if let Err(err) = res {
                                    log::warn!("failed to enqueue websocket pong frame: {err}");
                                    mark_connection_closed(&connection_closed, &close_signal);
                                    fail_all_queries_with_connection_closed(
                                        &queries_sender,
                                        format!("websocket pong send failed: {err}"),
                                    );
                                    break 'ws;
                                }
                            }
                            _ = close_listener.changed() => {
                                log::trace!("close reader task while sending pong");
                                connection_closed.store(true, Ordering::SeqCst);
                                fail_all_queries_with_connection_closed(
                                    &queries_sender,
                                    "close signal received",
                                );
                                break 'ws;
                            }
                        }
                    }
                    OpCode::Pong => {
                        // do nothing
                        log::trace!("received pong message, do nothing");
                    }
                    _ => {
                        let frame = payload;
                        // do nothing
                        log::warn!("received (unexpected) frame message, do nothing");
                        log::trace!("* frame data: {frame:?}");
                    }
                }
            }
            _ = close_listener.changed() => {
                log::trace!("close reader task");
                connection_closed.store(true, Ordering::SeqCst);
                fail_all_queries_with_connection_closed(
                    &queries_sender,
                    "close signal received",
                );
                break 'ws;
            }
        }
    }
    fetches_sender.clear();
    live_results.clear();
    if queries_sender.is_empty() {
        return;
    }

    let mut keys = Vec::new();
    for e in queries_sender.iter() {
        keys.push(*e.key());
    }
    // queries_sender
    //     .for_each_async(|k, _| {
    //         keys.push(*k);
    //     })
    //     .await;
    for k in keys {
        if let Some((_, sender)) = queries_sender.remove(&k) {
            let _ = sender.send(Err(tdengine_ws_connection_closed_error(
                "websocket reader task ended",
            )));
        }
    }
}
