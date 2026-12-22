//! Consumer connection establishment and its reader/writer tasks.

use std::sync::{atomic::AtomicU64, Arc};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::DashMap as HashMap;
use futures::{SinkExt, StreamExt};
use itertools::Itertools;
use taos_query::prelude::RawError;
use taos_query::tmq::Timeout;
use taos_query::RawResult;
use tokio::{sync::watch, time};
use tokio_tungstenite::{connect_async_with_config, tungstenite::protocol::Message};
use ws_tool::{frame::OpCode, Message as WsMessage};

use super::messages::*;
use super::{Consumer, TmqBuilder, WsTmqError, WsTmqSender};
use crate::query::asyn::WS_ERROR_NO;

impl TmqBuilder {
    #[allow(dead_code)]
    pub(super) async fn tung_build_consumer(&self) -> RawResult<Consumer> {
        let url = self.info.to_tmq_url();
        // let (ws, _) = taos_query::block_in_place_or_global(connect_async(url))?;
        let (ws, _) = connect_async_with_config(&url, None, true)
            .await
            .map_err(WsTmqError::from)?;
        let (mut sender, mut reader) = ws.split();

        let queries = Arc::new(HashMap::<ReqId, tokio::sync::oneshot::Sender<_>>::new());

        let queries_sender = queries.clone();
        let msg_handler = queries.clone();

        let (ws, mut msg_recv) = tokio::sync::mpsc::channel::<Message>(100);
        let ws2 = ws.clone();

        // Connection watcher
        let (tx, mut rx) = watch::channel(false);
        let mut close_listener = rx.clone();

        let sending_url = url.clone();
        static PING_INTERVAL: u64 = 29;
        const PING: &[u8] = b"TAOSX";

        tokio::spawn(async move {
            let mut interval = time::interval(Duration::from_secs(PING_INTERVAL));

            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        log::trace!("Check websocket message sender alive");
                        if let Err(err) = sender.send(Message::Ping(PING.to_vec().into())).await {
                            log::trace!("sending ping message to {sending_url} error: {err:?}");
                            // let mut keys = Vec::new();
                            let keys = msg_handler.iter().map(|r| *r.key()).collect_vec();

                            // msg_handler.for_each_async(|k, _| {
                            //     keys.push(*k);
                            // }).await;
                            for k in keys {
                                if let Some((_, sender)) = msg_handler.remove(&k) {
                                    let _ = sender.send(Err(RawError::new(WS_ERROR_NO::CONN_CLOSED.as_code(),
                                        format!("WebSocket internal error: {err}"))));
                                }
                            }
                        }
                    }
                    Some(msg) = msg_recv.recv() => {
                        if msg.is_close() {
                            let _ = sender.send(msg).await;
                            let _ = sender.close().await;
                            break;
                        }
                        log::trace!("send message {msg:?}");
                        if let Err(err) = sender.send(msg).await {
                            log::trace!("sending message to {sending_url} error: {err:?}");
                            let keys = msg_handler.iter().map(|r| *r.key()).collect_vec();
                            for k in keys {
                                if let Some((_, sender)) = msg_handler.remove(&k) {
                                    let _ = sender.send(Err(RawError::new(WS_ERROR_NO::CONN_CLOSED.as_code(),
                                        format!("WebSocket internal error: {err}"))));
                                }
                            }
                        }
                        log::trace!("send message done");
                    }
                    _ = rx.changed() => {
                        let _= sender.send(Message::Close(None)).await;
                        let _ = sender.close().await;
                        log::trace!("close tmq sender");
                        break;
                    }
                }
            }
        });

        tokio::spawn(async move {
            let instant = Instant::now();
            'ws: loop {
                tokio::select! {
                    Some(message) = reader.next() => {
                        match message {
                            Ok(message) => match message {
                                Message::Text(text) => {
                                    log::trace!("json response: {}", text);
                                    let v: TmqRecv = serde_json::from_str(&text).expect(&text);
                                    let (req_id, recv, ok) = v.ok();
                                    match &recv {
                                        TmqRecvData::Subscribe => {
                                            log::trace!("subscribe with: {:?}", req_id);

                                            if let Some((_, sender)) = queries_sender.remove(&req_id)
                                            {
                                                let _ = sender.send(ok.map(|_|recv));
                                            }  else {
                                                log::warn!("subscribe message received but no receiver alive");
                                            }
                                        },
                                        TmqRecvData::Unsubscribe => {
                                            log::trace!("unsubscribe with: {:?} successed", req_id);
                                            if let Some((_, sender)) = queries_sender.remove(&req_id)
                                            {
                                                let _ = sender.send(ok.map(|_|recv));
                                            }  else {
                                                log::warn!("unsubscribe message received but no receiver alive");
                                            }
                                        },
                                        TmqRecvData::Poll(_) => {
                                            if let Some((_, sender)) = queries_sender.remove(&req_id)
                                            {
                                                let _ = sender.send(ok.map(|_|recv));
                                            }  else {
                                                log::warn!("poll message received but no receiver alive");
                                            }
                                        },
                                        TmqRecvData::FetchJsonMeta { data }=> {
                                            log::trace!("fetch json meta data: {:?}", data);
                                            if let Some((_, sender)) = queries_sender.remove(&req_id)
                                            {
                                                let _ = sender.send(ok.map(|_|recv));
                                            }  else {
                                                log::warn!("poll message received but no receiver alive");
                                            }
                                        }
                                        TmqRecvData::FetchRaw { meta: _ }=> {
                                            if let Some((_, sender)) = queries_sender.remove(&req_id)
                                            {
                                                let _ = sender.send(ok.map(|_|recv));
                                            }  else {
                                                log::warn!("poll message received but no receiver alive");
                                            }
                                        }
                                        TmqRecvData::Commit=> {
                                            log::trace!("commit done: {:?}", recv);
                                            if let Some((_, sender)) = queries_sender.remove(&req_id)
                                            {
                                                let _ = sender.send(ok.map(|_|recv));
                                            }  else {
                                                log::warn!("poll message received but no receiver alive");
                                            }
                                        }
                                        TmqRecvData::Fetch(fetch)=> {
                                            log::trace!("fetch done: {:?}", fetch);
                                            if let Some((_, sender)) = queries_sender.remove(&req_id)
                                            {
                                                let _ = sender.send(ok.map(|_|recv));
                                            }  else {
                                                log::warn!("poll message received but no receiver alive");
                                            }
                                        }
                                        TmqRecvData::FetchBlock{ data: _ }=> {
                                            if let Some((_, sender)) = queries_sender.remove(&req_id) {
                                                let _ = sender.send(Err(RawError::new(
                                                    WS_ERROR_NO::WEBSOCKET_ERROR.as_code(),
                                                    format!("WebSocket internal error: {:?}", &text)
                                                )));
                                            }
                                            break 'ws;
                                        }
                                        TmqRecvData::Assignment(assignment)=> {
                                            log::trace!("assignment done: {:?}", assignment);
                                            if let Some((_, sender)) = queries_sender.remove(&req_id)
                                            {
                                                let _ = sender.send(ok.map(|_|recv));
                                            }  else {
                                                log::warn!("assignment message received but no receiver alive");
                                            }
                                        }
                                        TmqRecvData::Seek { timing }=> {
                                            log::trace!("seek done: req_id {:?} timing {:?}", &req_id, timing);
                                            if let Some((_, sender)) = queries_sender.remove(&req_id)
                                            {
                                                let _ = sender.send(ok.map(|_|recv));
                                            }  else {
                                                log::warn!("seek message received but no receiver alive");
                                            }
                                        }
                                        TmqRecvData::Committed { committed }=> {
                                            log::trace!("committed done: {:?}", committed);
                                            if let Some((_, sender)) = queries_sender.remove(&req_id)
                                            {
                                                let _ = sender.send(ok.map(|_|recv));
                                            }  else {
                                                log::warn!("committed message received but no receiver alive");
                                            }
                                        }
                                        TmqRecvData::Position { position }=> {
                                            log::trace!("position done: {:?}", position);
                                            if let Some((_, sender)) = queries_sender.remove(&req_id)
                                            {
                                                let _ = sender.send(ok.map(|_|recv));
                                            }  else {
                                                log::warn!("position message received but no receiver alive");
                                            }
                                        }
                                        TmqRecvData::CommitOffset { timing }=> {
                                            log::trace!("commit offset done: {:?}", timing);
                                            if let Some((_, sender)) = queries_sender.remove(&req_id) {
                                                let _ = sender.send(ok.map(|_|recv));
                                            } else {
                                                log::warn!("commit offset message received but no receiver alive");
                                            }
                                        }

                                        _ => unreachable!("unknown tmq response"),
                                    }
                                }
                                Message::Binary(data) => {
                                    // writeUint64(message.buffer, req.ReqID)
                                    // writeUint64(message.buffer, req.MessageID)
                                    // writeUint64(message.buffer, TMQRawMetaMessage)
                                    // writeUint32(message.buffer, length)
                                    // writeUint16(message.buffer, metaType)
                                    let mut bytes = Bytes::from(data);
                                    let part = bytes.slice(24..);
                                    // dbg!(&bytes);
                                    use bytes::Buf;
                                    let timing = bytes.get_u64_le();
                                    let req_id = bytes.get_u64_le();
                                    let message_id = bytes.get_u64_le();


                                    log::trace!("[{:.2}ms] receive binary message with req_id {} message_id {}",
                                        Duration::from_nanos(timing).as_secs_f64() / 1000.,
                                        req_id, message_id);

                                    if let Some((_, sender)) = queries_sender.remove(&req_id)
                                    {
                                        if sender.send(Ok(TmqRecvData::Bytes(part))).is_err() {
                                            log::debug!("req_id {req_id}: requester gave up, discarding late tmq response");
                                        }
                                    }  else {
                                        log::warn!("poll message received but no receiver alive");
                                    }


                                }
                                Message::Close(close) => {
                                    log::warn!("websocket connection is closed (unexpected?)");

                                    let keys = queries_sender.iter().map(|r| *r.key()).collect_vec();
                                    let err = if let Some(close) = close {
                                        format!("WebSocket internal error: {}", close)
                                    } else {
                                        "WebSocket internal error, connection is reset by server".to_string()
                                    };
                                    for k in keys {
                                        if let Some((_, sender)) = queries_sender.remove(&k) {
                                            let _ = sender.send(Err(RawError::new(WS_ERROR_NO::CONN_CLOSED.as_code(), err.clone())));
                                        }
                                    }
                                    break 'ws;
                                }
                                Message::Ping(bytes) => {
                                    if let Err(err) = ws2
                                        .send_timeout(Message::Pong(bytes), Duration::from_secs(1))
                                        .await
                                    {
                                        log::warn!("failed to enqueue websocket pong frame: {err}");
                                        let keys =
                                            queries_sender.iter().map(|r| *r.key()).collect_vec();
                                        let msg = format!("websocket pong send failed: {err}");
                                        for k in keys {
                                            if let Some((_, sender)) = queries_sender.remove(&k) {
                                                let _ = sender.send(Err(RawError::new(
                                                    WS_ERROR_NO::CONN_CLOSED.as_code(),
                                                    msg.clone(),
                                                )));
                                            }
                                        }
                                        break 'ws;
                                    }
                                }
                                Message::Pong(bytes) => {
                                    if bytes == PING {
                                        log::trace!("ping/pong handshake success");
                                    } else {
                                        // do nothing
                                        log::warn!("received (unexpected) pong message, do nothing");
                                    }
                                }
                                Message::Frame(frame) => {
                                    // do no`thing
                                    log::warn!("received (unexpected) frame message, do nothing");
                                    log::trace!("* frame data: {frame:?}");
                                }
                            },
                            Err(err) => {
                                let keys = queries_sender.iter().map(|r| *r.key()).collect_vec();
                                for k in keys {
                                    if let Some((_, sender)) = queries_sender.remove(&k) {
                                        let _ = sender.send(Err(RawError::new(
                                            WS_ERROR_NO::CONN_CLOSED.as_code(),
                                            format!("WebSocket internal error: {err}")
                                        )));
                                    }
                                }
                                break 'ws;
                            }
                        }
                    }
                    _ = close_listener.changed() => {
                        log::trace!("close reader task");
                        break 'ws;
                    }
                }
            }
            log::trace!("Consuming done in {:?}", instant.elapsed());
        });
        let (ws, mut _msg_recv) = tokio::sync::mpsc::channel(100);
        let ws_cloned: tokio::sync::mpsc::Sender<WsMessage<bytes::Bytes>> = ws.clone();
        let consumer = Consumer {
            conn: self.info.to_conn_request(),
            tmq_conf: self.conf.clone(),
            sender: WsTmqSender {
                req_id: Arc::new(AtomicU64::new(1)),
                queries,
                sender: ws_cloned,
                timeout: Timeout::Duration(Duration::MAX),
            },
            // fetches,
            close_signal: tx,
            timeout: self.timeout,
            topics: vec![],
        };

        Ok(consumer)
    }

    pub(super) async fn build_consumer(&self) -> RawResult<Consumer> {
        let url = self.info.to_tmq_url();
        let sending_url = url.clone();

        let ws = self.info.build_tmq_stream(url).await?;
        let (mut reader, mut sender) = ws.split();

        let queries = Arc::new(HashMap::<ReqId, tokio::sync::oneshot::Sender<_>>::new());

        let queries_sender = queries.clone();
        let msg_handler = queries.clone();

        let (ws, mut msg_recv) = tokio::sync::mpsc::channel::<WsMessage<bytes::Bytes>>(100);
        let ws2 = ws.clone();

        // Connection watcher
        let (tx, mut rx) = watch::channel(false);
        let mut close_listener = rx.clone();

        static PING_INTERVAL: u64 = 29;
        const PING: &[u8] = b"TAOS";

        tokio::spawn(async move {
            let mut interval = time::interval(Duration::from_secs(PING_INTERVAL));

            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        log::trace!("Check websocket message sender alive");
                        if let Err(err) = sender.send(OpCode::Ping, &serde_json::to_vec(&PING).unwrap()).await {

                            log::trace!("sending ping message to {sending_url} error: {err:?}");
                            let keys = msg_handler.iter().map(|r| *r.key()).collect_vec();

                            for k in keys {
                                if let Some((_, sender)) = msg_handler.remove(&k) {
                                    let _ = sender.send(Err(RawError::new(WS_ERROR_NO::CONN_CLOSED.as_code(),
                                        format!("WebSocket internal error: {err}"))));
                                }
                            }
                        }
                    }
                    Some(msg) = msg_recv.recv() => {

                        log::trace!("send message {msg:?}");
                        let opcode = msg.code;
                        let msg = msg.data;
                        if let Err(err) = sender.send(opcode, &msg).await {
                            log::trace!("sending message to {sending_url} error: {err:?}");
                            let keys = msg_handler.iter().map(|r| *r.key()).collect_vec();
                            for k in keys {
                                if let Some((_, sender)) = msg_handler.remove(&k) {
                                    let _ = sender.send(Err(RawError::new(WS_ERROR_NO::CONN_CLOSED.as_code(),
                                        format!("WebSocket internal error: {err}"))));
                                }
                            }
                        }
                        log::trace!("send message done");
                    }
                    _ = rx.changed() => {
                        let _ = sender.send(OpCode::Close, b"").await;
                        log::trace!("close tmq sender");
                        break;
                    }
                }
            }
        });

        tokio::spawn(async move {
            let instant = Instant::now();
            'ws: loop {
                tokio::select! {
                    Ok(frame) = reader.receive() => {
                        let (header, payload) = frame;
                        let code = header.code;
                        match code {
                            OpCode::Text => {
                                log::trace!("received json response: {payload}", payload = String::from_utf8_lossy(&payload));
                                let v: TmqRecv = serde_json::from_slice(&payload).unwrap();
                                let (req_id, recv, ok) = v.ok();
                                match &recv {
                                    TmqRecvData::Subscribe => {
                                        log::trace!("subscribe with: {:?}", req_id);

                                        if let Some((_, sender)) = queries_sender.remove(&req_id)
                                        {
                                            let _ = sender.send(ok.map(|_|recv));
                                        }  else {
                                            log::warn!("subscribe message received but no receiver alive");
                                        }
                                    },
                                    TmqRecvData::Unsubscribe => {
                                        log::trace!("unsubscribe with: {:?} successed", req_id);
                                        if let Some((_, sender)) = queries_sender.remove(&req_id)
                                        {
                                            let _ = sender.send(ok.map(|_|recv));
                                        }  else {
                                            log::warn!("unsubscribe message received but no receiver alive");
                                        }
                                    },
                                    TmqRecvData::Poll(_) => {
                                        if let Some((_, sender)) = queries_sender.remove(&req_id)
                                        {
                                            let _ = sender.send(ok.map(|_|recv));
                                        }  else {
                                            log::warn!("poll message received but no receiver alive");
                                        }
                                    },
                                    TmqRecvData::FetchJsonMeta { data }=> {
                                        log::trace!("fetch json meta data: {:?}", data);
                                        if let Some((_, sender)) = queries_sender.remove(&req_id)
                                        {
                                            let _ = sender.send(ok.map(|_|recv));
                                        }  else {
                                            log::warn!("poll message received but no receiver alive");
                                        }
                                    }
                                    TmqRecvData::FetchRaw { meta: _ }=> {
                                        if let Some((_, sender)) = queries_sender.remove(&req_id)
                                        {
                                            let _ = sender.send(ok.map(|_|recv));
                                        }  else {
                                            log::warn!("poll message received but no receiver alive");
                                        }
                                    }
                                    TmqRecvData::Commit=> {
                                        log::trace!("commit done: {:?}", recv);
                                        if let Some((_, sender)) = queries_sender.remove(&req_id)
                                        {
                                            let _ = sender.send(ok.map(|_|recv));
                                        }  else {
                                            log::warn!("poll message received but no receiver alive");
                                        }
                                    }
                                    TmqRecvData::Fetch(fetch)=> {
                                        log::trace!("fetch done: {:?}", fetch);
                                        if let Some((_, sender)) = queries_sender.remove(&req_id)
                                        {
                                            let _ = sender.send(ok.map(|_|recv));
                                        }  else {
                                            log::warn!("poll message received but no receiver alive");
                                        }
                                    }
                                    TmqRecvData::FetchBlock{ data: _ }=> {
                                        if let Some((_, sender)) = queries_sender.remove(&req_id) {
                                            let _ = sender.send(Err(RawError::new(
                                                WS_ERROR_NO::WEBSOCKET_ERROR.as_code(),
                                                format!("WebSocket internal error")
                                            )));
                                        }
                                        break 'ws;
                                    }
                                    TmqRecvData::Assignment(assignment)=> {
                                        log::trace!("assignment done: {:?}", assignment);
                                        if let Some((_, sender)) = queries_sender.remove(&req_id)
                                        {
                                            let _ = sender.send(ok.map(|_|recv));
                                        }  else {
                                            log::warn!("assignment message received but no receiver alive");
                                        }
                                    }
                                    TmqRecvData::Seek { timing }=> {
                                        log::trace!("seek done: req_id {:?} timing {:?}", &req_id, timing);
                                        if let Some((_, sender)) = queries_sender.remove(&req_id)
                                        {
                                            let _ = sender.send(ok.map(|_|recv));
                                        }  else {
                                            log::warn!("seek message received but no receiver alive");
                                        }
                                    }
                                    TmqRecvData::Committed { committed }=> {
                                        log::trace!("committed done: {:?}", committed);
                                        if let Some((_, sender)) = queries_sender.remove(&req_id)
                                        {
                                            let _ = sender.send(ok.map(|_|recv));
                                        }  else {
                                            log::warn!("committed message received but no receiver alive");
                                        }
                                    }
                                    TmqRecvData::Position { position }=> {
                                        log::trace!("position done: {:?}", position);
                                        if let Some((_, sender)) = queries_sender.remove(&req_id)
                                        {
                                            let _ = sender.send(ok.map(|_|recv));
                                        }  else {
                                            log::warn!("position message received but no receiver alive");
                                        }
                                    }
                                    TmqRecvData::CommitOffset { timing }=> {
                                        log::trace!("commit offset done: {:?}", timing);
                                        if let Some((_, sender)) = queries_sender.remove(&req_id) {
                                            let _ = sender.send(ok.map(|_|recv));
                                        } else {
                                            log::warn!("commit offset message received but no receiver alive");
                                        }
                                    }
                                    _ => unreachable!("unknown tmq response"),
                                }
                            }
                            OpCode::Binary => {
                                let block = payload.to_vec();
                                let mut slice = block.as_slice();
                                use taos_query::util::InlinableRead;
                                let offset = 24;
                                let part = slice[offset..].to_vec();

                                let _timing = {
                                    let timing = slice.read_u64().unwrap();
                                    Duration::from_nanos(timing as _)
                                };

                                let req_id = slice.read_u64().unwrap();

                                if let Some((_, sender)) = queries_sender.remove(&req_id) {
                                    log::trace!("send data to fetches with id {}", req_id);
                                    if sender.send(Ok(TmqRecvData::Bytes(part.into()))).is_err() {
                                        log::debug!("req_id {req_id}: requester gave up, discarding late tmq response");
                                    }
                                } else {
                                    log::warn!("req_id {req_id} not detected, message might be lost");
                                }
                            }
                            OpCode::Close => {
                                log::warn!("websocket connection is closed normally");
                                let mut keys = Vec::new();
                                for e in queries_sender.iter() {
                                    keys.push(*e.key());
                                }
                                for k in keys {
                                    if let Some((_, sender)) = queries_sender.remove(&k) {
                                        let _ = sender.send(Err(RawError::new(WS_ERROR_NO::CONN_CLOSED.as_code(), "received close message")));
                                    }
                                }
                                break 'ws;
                            }
                            OpCode::Ping => {
                                let bytes = payload.to_vec();
                                if let Err(err) = ws2
                                    .send_timeout(
                                        WsMessage {
                                            code: OpCode::Pong,
                                            data: bytes.into(),
                                            close_code: None,
                                        },
                                        Duration::from_secs(1),
                                    )
                                    .await
                                {
                                    log::warn!("failed to enqueue websocket pong frame: {err}");
                                    let keys =
                                        queries_sender.iter().map(|r| *r.key()).collect_vec();
                                    let msg = format!("websocket pong send failed: {err}");
                                    for k in keys {
                                        if let Some((_, sender)) = queries_sender.remove(&k) {
                                            let _ = sender.send(Err(RawError::new(
                                                WS_ERROR_NO::CONN_CLOSED.as_code(),
                                                msg.clone(),
                                            )));
                                        }
                                    }
                                    break 'ws;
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
                        break 'ws;
                    }
                }
            }
            log::trace!("Consuming done in {:?}", instant.elapsed());
        });
        let consumer = Consumer {
            conn: self.info.to_conn_request(),
            tmq_conf: self.conf.clone(),
            sender: WsTmqSender {
                req_id: Arc::new(AtomicU64::new(1)),
                queries,
                sender: ws,
                timeout: Timeout::Duration(Duration::MAX),
            },
            // fetches,
            close_signal: tx,
            timeout: self.timeout,
            topics: vec![],
        };

        Ok(consumer)
    }
}
