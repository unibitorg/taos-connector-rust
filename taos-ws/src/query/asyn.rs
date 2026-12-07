use anyhow::bail;
use futures::{FutureExt, SinkExt, StreamExt};
// use scc::HashMap;
use dashmap::DashMap as HashMap;
use itertools::Itertools;
use std::future::Future;
use taos_query::common::{Field, Precision, RawBlock, RawMeta, SmlData};
use taos_query::prelude::{Code, RawError, RawResult};
use taos_query::util::InlinableWrite;
use taos_query::{AsyncFetchable, AsyncQueryable, DeError, DsnError, IntoDsn};
use thiserror::Error;
use tokio_tungstenite::tungstenite::Message;

use tokio::io::BufStream;
use tokio::io::ReadHalf;
use tokio::sync::watch;

use tokio::time;

use ws_tool::{
    codec::AsyncDeflateRecv, errors::WsError as WsErrorWst, frame::OpCode, stream::AsyncStream,
    Message as WsMessage,
};

use super::{infra::*, TaosBuilder};

use std::fmt::Debug;
use std::io::Write;
use std::mem::transmute;
use std::pin::Pin;
// use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

type WsSender = tokio::sync::mpsc::Sender<WsMessage<bytes::Bytes>>;

use futures::channel::oneshot;
use oneshot::channel as query_channel;
// A successful Query response owns its result until the caller claims it.
// This also covers send-success followed by receiver cancellation before polling.
struct QueryReply {
    data: Option<WsRecvData>,
    release: Option<ResultLease>,
}

impl QueryReply {
    fn plain(data: WsRecvData) -> Self {
        Self {
            data: Some(data),
            release: None,
        }
    }

    fn into_data(mut self) -> WsRecvData {
        self.release = None;
        self.data.take().expect("query reply data is consumed once")
    }
}

impl Debug for QueryReply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("QueryReply").field(&self.data).finish()
    }
}

impl Drop for QueryReply {
    fn drop(&mut self) {
        if let Some(lease) = self.release.take() {
            lease.release();
        }
    }
}

#[derive(Debug, Clone)]
struct ResultLease {
    args: WsResArgs,
    live: Arc<HashMap<ResId, ()>>,
    sender: WsSender,
    closed: ConnectionClosed,
    close_signal: watch::Sender<bool>,
}

impl ResultLease {
    // Claim ownership synchronously, before scheduling IO. Fetch completion,
    // receiver cancellation and ResultSet Drop may race, but only one wins.
    fn release(self) {
        if self.live.remove(&self.args.id).is_none() {
            return;
        }
        if self.closed.load(Ordering::SeqCst) {
            return;
        }
        let clean = async move {
            log::debug!(
                "free result: req_id={} result_id={}",
                self.args.req_id,
                self.args.id
            );
            if self
                .sender
                .send_timeout(
                    WsSend::FreeResult(self.args).to_msg(),
                    Duration::from_secs(1),
                )
                .await
                .is_err()
            {
                mark_connection_closed(&self.closed, &self.close_signal);
            }
        };
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(clean);
        } else {
            std::thread::spawn(move || taos_query::block_in_place_or_global(clean));
        }
    }
}

type QueryChannelSender = oneshot::Sender<RawResult<QueryReply>>;
// use tokio::sync::mpsc::unbounded_channel as query_channel;
// type QueryChannelSender = tokio::sync::mpsc::UnboundedSender<Result<WsRecvData, RawError>>;
type QueryInner = HashMap<ReqId, QueryChannelSender>;
type QueryAgent = Arc<QueryInner>;
type QueryResMapper = HashMap<ResId, ReqId>;
type ConnectionClosed = Arc<AtomicBool>;

fn tdengine_ws_connection_closed_error(reason: impl Into<String>) -> RawError {
    RawError::new(
        WS_ERROR_NO::CONN_CLOSED.as_code(),
        format!("websocket connection closed: {}", reason.into()),
    )
}

fn tdengine_ws_decode_error(error: &serde_json::Error) -> RawError {
    tdengine_ws_connection_closed_error(format!(
        "TDengine websocket response decode failed: {error}"
    ))
}

fn extract_req_id_from_json_payload(payload: &[u8]) -> Option<ReqId> {
    #[derive(serde::Deserialize)]
    struct ReqIdProbe {
        req_id: Option<ReqId>,
    }

    serde_json::from_slice::<ReqIdProbe>(payload)
        .ok()
        .and_then(|probe| probe.req_id)
}

fn fail_all_queries_with_decode_error(queries_sender: &QueryAgent, error: &serde_json::Error) {
    let mut keys = Vec::new();
    for e in queries_sender.iter() {
        keys.push(*e.key());
    }
    for k in keys {
        if let Some((_, sender)) = queries_sender.remove(&k) {
            let _ = sender.send(Err(tdengine_ws_decode_error(error)));
        }
    }
}

fn fail_all_queries_with_connection_closed(queries_sender: &QueryAgent, reason: impl AsRef<str>) {
    let mut keys = Vec::new();
    for e in queries_sender.iter() {
        keys.push(*e.key());
    }
    for k in keys {
        if let Some((_, sender)) = queries_sender.remove(&k) {
            let _ = sender.send(Err(tdengine_ws_connection_closed_error(reason.as_ref())));
        }
    }
}

fn mark_connection_closed(
    connection_closed: &ConnectionClosed,
    close_signal: &watch::Sender<bool>,
) {
    connection_closed.store(true, Ordering::SeqCst);
    let _ = close_signal.send(true);
}

#[derive(Debug, Clone)]
struct Version {
    version: String,
    is_support_binary_sql: bool,
}

// impl Version {
//     pub fn is_v3(&self) -> bool {
//         !self.0.starts_with("2")
//     }
// }
#[derive(Debug, Clone)]
struct WsQuerySender {
    version: Version,
    req_id: Arc<AtomicU64>,
    results: Arc<QueryResMapper>,
    sender: WsSender,
    queries: QueryAgent,
    connection_closed: ConnectionClosed,
    live_results: Arc<HashMap<ResId, ()>>,
    close_signal: watch::Sender<bool>,
}

struct PendingRequest {
    // ResultSet caches a self-borrowing fetch future and drops sender first.
    // Cancellation must not borrow that field during future destruction.
    queries: QueryAgent,
    results: Arc<QueryResMapper>,
    req_id: ReqId,
    legacy_result: Option<ResId>,
}

impl Drop for PendingRequest {
    fn drop(&mut self) {
        self.queries.remove(&self.req_id);
        if let Some(id) = self.legacy_result {
            self.results.remove_if(&id, |_, req| *req == self.req_id);
        }
    }
}

impl WsQuerySender {
    fn ensure_open(&self) -> RawResult<()> {
        if self.connection_closed.load(Ordering::SeqCst) {
            return Err(tdengine_ws_connection_closed_error(
                "send attempted after websocket reader closed",
            ));
        }
        Ok(())
    }

    fn req_id(&self) -> ReqId {
        self.req_id
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    }

    async fn send_recv(&self, msg: WsSend) -> RawResult<WsRecvData> {
        let send_timeout = Duration::from_millis(1000);
        let req_id = msg.req_id();
        let (tx, rx) = query_channel();

        self.ensure_open()?;
        self.queries.insert(req_id, tx);
        let mut pending = PendingRequest {
            queries: self.queries.clone(),
            results: self.results.clone(),
            req_id,
            legacy_result: None,
        };
        if let Err(err) = self.ensure_open() {
            self.queries.remove(&req_id);
            return Err(err);
        }

        match msg {
            WsSend::FetchBlock(args) => {
                log::trace!("[req id: {req_id}] prepare message {msg:?}");
                if self.results.contains_key(&args.id) {
                    Err(RawError::from_string(format!(
                        "there's a result with id {}",
                        args.id
                    )))?;
                }
                self.results.insert(args.id, args.req_id);
                pending.legacy_result = Some(args.id);
                if let Err(err) = self.ensure_open() {
                    self.queries.remove(&req_id);
                    self.results.remove(&args.id);
                    return Err(err);
                }

                if let Err(err) = self
                    .sender
                    .send_timeout(msg.to_msg(), send_timeout)
                    .await
                    .map_err(Error::from)
                {
                    self.queries.remove(&req_id);
                    self.results.remove(&args.id);
                    return Err(err.into());
                }
                //
            }
            WsSend::Binary(bytes) => {
                if let Err(err) = self
                    .sender
                    .send_timeout(
                        WsMessage {
                            code: OpCode::Binary,
                            data: bytes.into(),
                            close_code: None,
                        },
                        send_timeout,
                    )
                    .await
                    .map_err(Error::from)
                {
                    self.queries.remove(&req_id);
                    return Err(err.into());
                }
            }
            _ => {
                log::trace!("[req id: {req_id}] prepare  message: {msg:?}");
                if let Err(err) = self
                    .sender
                    .send_timeout(msg.to_msg(), send_timeout)
                    .await
                    .map_err(Error::from)
                {
                    self.queries.remove(&req_id);
                    return Err(err.into());
                }
            }
        }
        // handle the error
        log::trace!("[req id: {req_id}] message sent, wait for receiving");
        let res = rx.await.map_err(|err| {
            tdengine_ws_connection_closed_error(format!("websocket response channel closed: {err}"))
        })??;
        log::trace!("[req id: {req_id}] message received: {res:?}");
        Ok(res.into_data())
    }
    async fn send_only(&self, msg: WsSend) -> RawResult<()> {
        let send_timeout = Duration::from_millis(1000);
        self.ensure_open()?;
        self.sender
            .send_timeout(msg.to_msg(), send_timeout)
            .await
            .map_err(Error::from)?;
        Ok(())
    }
}

#[derive(Debug)]
pub struct WsTaos {
    close_signal: watch::Sender<bool>,
    sender: WsQuerySender,
}
impl Drop for WsTaos {
    fn drop(&mut self) {
        log::trace!("dropping connection");
        // send close signal to reader/writer spawned tasks.
        let _ = self.close_signal.send(true);
    }
}

pub struct ResultSet {
    sender: WsQuerySender,
    args: WsResArgs,
    fields: Option<Vec<Field>>,
    fields_count: usize,
    affected_rows: usize,
    precision: Precision,
    summary: (usize, usize),
    timing: Duration,
    block_future: Option<Pin<Box<dyn Future<Output = RawResult<Option<RawBlock>>> + Send>>>,
    closer: Option<oneshot::Sender<()>>,
    completed: bool,
}

unsafe impl Sync for ResultSet {}
unsafe impl Send for ResultSet {}

impl Debug for ResultSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResultSet")
            .field("args", &self.args)
            .field("fields", &self.fields)
            .field("fields_count", &self.fields_count)
            .field("affected_rows", &self.affected_rows)
            .field("precision", &self.precision)
            .finish()
    }
}

impl Drop for ResultSet {
    fn drop(&mut self) {
        let (sender, closer, args, completed) = (
            self.sender.clone(),
            self.closer.take(),
            self.args.clone(),
            self.completed,
        );
        let clean = move || {
            if let Some((_, req_id)) = sender.results.remove(&args.id) {
                sender.queries.remove(&req_id);
            }

            if !completed {
                ResultLease {
                    args,
                    live: sender.live_results.clone(),
                    sender: sender.sender.clone(),
                    closed: sender.connection_closed.clone(),
                    close_signal: sender.close_signal.clone(),
                }
                .release();
            }

            if let Some(closer) = closer {
                let _ = closer.send(());
            }
        };
        if tokio::runtime::Handle::try_current().is_ok() {
            tokio::task::spawn_blocking(clean);
        } else {
            std::thread::spawn(clean);
        }
    }
}

#[derive(Debug, Error)]
pub enum Error {
    #[error("{0}")]
    Dsn(#[from] DsnError),
    #[error("Authentication failure: \"{0}\"")]
    Unauthorized(String),
    #[error("{0}")]
    FetchError(#[from] tokio::sync::oneshot::error::RecvError),
    #[error("{0}")]
    SendError(#[from] tokio::sync::mpsc::error::SendError<WsMessage<bytes::Bytes>>),
    #[error(transparent)]
    SendTimeoutError(#[from] tokio::sync::mpsc::error::SendTimeoutError<WsMessage<bytes::Bytes>>),
    #[error("Query timed out with sql: {0}")]
    QueryTimeout(String),
    #[error("{0}")]
    TaosError(#[from] RawError),
    #[error("{0}")]
    DeError(#[from] DeError),
    #[error("WebSocket internal[ws-tool] error: {0}")]
    WsErrorWst(#[from] WsErrorWst),
    #[error("WebSocket internal error: {0}")]
    TungsteniteError(#[from] tokio_tungstenite::tungstenite::Error),
    #[error(transparent)]
    TungsteniteSendTimeoutError(
        #[from] tokio::sync::mpsc::error::SendTimeoutError<tokio_tungstenite::tungstenite::Message>,
    ),
    #[error(transparent)]
    TungsteniteSendError(
        #[from] tokio::sync::mpsc::error::SendError<tokio_tungstenite::tungstenite::Message>,
    ),
    #[error(transparent)]
    IoError(#[from] std::io::Error),
    #[error("Websocket has been closed: {0}")]
    WsClosed(String),
    #[error("Common error: {0}")]
    CommonError(String),
}

#[derive(Debug, Clone, Copy)]
#[repr(C)]
#[allow(non_camel_case_types)]
pub enum WS_ERROR_NO {
    DSN_ERROR = 0xE000,
    WEBSOCKET_ERROR = 0xE001,
    CONN_CLOSED = 0xE002,
    SEND_MESSAGE_TIMEOUT = 0xE003,
    RECV_MESSAGE_TIMEOUT = 0xE004,
    IO_ERROR = 0xE005,
    UNAUTHORIZED = 0xE006,
}

impl WS_ERROR_NO {
    pub fn as_code(&self) -> Code {
        Code::new(*self as _)
    }
}

impl Error {
    pub const fn errno(&self) -> Code {
        match self {
            Error::TaosError(error) => error.code(),
            Error::Unauthorized(_) => Code::new(WS_ERROR_NO::UNAUTHORIZED as _),
            Error::Dsn(_) => Code::new(WS_ERROR_NO::DSN_ERROR as _),
            Error::IoError(_) => Code::new(WS_ERROR_NO::IO_ERROR as _),
            Error::WsErrorWst(_) => Code::new(WS_ERROR_NO::WEBSOCKET_ERROR as _),
            Error::SendError(_) | Error::TungsteniteSendError(_) => {
                Code::new(WS_ERROR_NO::CONN_CLOSED as _)
            }
            Error::SendTimeoutError(_) => Code::new(WS_ERROR_NO::SEND_MESSAGE_TIMEOUT as _),
            // Error::RecvTimeout(_) => Code::new(WS_ERROR_NO::RECV_MESSAGE_TIMEOUT as _),
            _ => Code::FAILED,
        }
    }
    pub fn errstr(&self) -> String {
        match self {
            Error::TaosError(error) => error.message().to_string(),
            _ => format!("{}", self),
        }
    }
}

impl From<Error> for RawError {
    fn from(value: Error) -> Self {
        match value {
            Error::TaosError(error) => error,
            error => {
                let code = error.errno();
                if code == Code::FAILED {
                    RawError::from_any(error)
                } else {
                    RawError::new(code, error.to_string())
                }
            }
        }
    }
}

async fn read_queries(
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
                        let block = payload;
                        let mut slice = block;
                        use taos_query::util::InlinableRead;
                        let offset = if is_v3 { 16 } else { 8 };

                        let mut is_block_new : bool = false;

                        let timing = if is_v3 {
                            let timing = slice.read_u64().unwrap();
                            if timing == std::u64::MAX {
                                is_block_new = true;
                                Duration::ZERO
                            } else {
                                Duration::from_nanos(timing as _)
                            }
                        } else {
                            Duration::ZERO
                        };

                        if is_block_new {
                            let _action = slice.read_u64().unwrap();
                            let block_version = slice.read_u16().unwrap();
                            let timing = Duration::from_nanos(slice.read_u64().unwrap());
                            let block_req_id = slice.read_u64().unwrap();
                            let block_code = slice.read_u32().unwrap();
                            let block_message = slice.read_inlined_str::<4>().unwrap();
                            let result_id = slice.read_u64().unwrap();
                            let finished = slice.read_u8().unwrap() == 1;
                            let result_block : Vec<u8>;
                            if finished {
                                result_block = Vec::<u8>::new();
                            } else {
                                result_block = slice.read_inlined_bytes::<4>().unwrap();
                            }

                            if finished && block_code == 0 {
                                // The binary fetch protocol frees a finished result in taosAdapter.
                                live_results.remove(&result_id);
                            }
                            if let Some((_, sender)) = queries_sender.remove(&block_req_id) {
                                if sender.send(Ok(QueryReply::plain(WsRecvData::BlockNew {
                                    block_version,
                                    timing,
                                    block_req_id,
                                    block_code,
                                    block_message,
                                    finished,
                                    raw: result_block.to_vec(),
                                }))).is_err() {
                                    log::debug!("req_id {block_req_id}: requester gave up, discarding late BlockNew response");
                                }
                            } else {
                                log::warn!("req_id {block_req_id} not detected, message might be lost");
                            }
                            continue;
                        }

                        let res_id = slice.read_u64().unwrap();
                        if let Some((_, req_id)) =  fetches_sender.remove(&res_id) {
                            if is_v3 {
                                // v3
                                if let Some((_, sender)) = queries_sender.remove(&req_id) {
                                    log::trace!("send data to fetches with id {}", res_id);
                                    if sender.send(Ok(QueryReply::plain(WsRecvData::Block { timing, raw: block[offset..].to_vec() }))).is_err() {
                                        log::debug!("req_id {req_id} res_id {res_id}: requester gave up, discarding late block response");
                                    }
                                } else {
                                    log::warn!("req_id {res_id} not detected, message might be lost");
                                }
                            } else {
                                // v2
                                if let Some((_, sender)) = queries_sender.remove(&req_id) {
                                    log::trace!("send data to fetches with id {}", res_id);
                                    if sender.send(Ok(QueryReply::plain(WsRecvData::BlockV2 { timing, raw: block[offset..].to_vec() }))).is_err() {
                                        log::debug!("req_id {req_id} res_id {res_id}: requester gave up, discarding late block response");
                                    }
                                } else {
                                    log::warn!("req_id {res_id} not detected, message might be lost");
                                }
                            }
                        } else {
                            log::warn!("result id {res_id} not found");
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
                        let bytes = payload.to_vec();
                        ws2.send(WsMessage{
                            code: OpCode::Pong,
                            data: bytes.into(),
                            close_code: None
                        }).await.unwrap();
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

/// Parse a dot-separated TDengine version into its leading numeric components.
///
/// Returns a typed [`RawError`] when a component is missing or not a valid
/// `u32`, so a malformed version can never panic the client.
fn parse_version_components(version: &str) -> RawResult<Vec<u32>> {
    version
        .split('.')
        .take(4)
        .map(|component| {
            component.parse::<u32>().map_err(|err| {
                RawError::from_string(format!(
                    "invalid TDengine version `{version}`: cannot parse component `{component}`: {err}"
                ))
            })
        })
        .collect()
}

pub fn compare_versions(v1: &str, v2: &str) -> RawResult<std::cmp::Ordering> {
    Ok(parse_version_components(v1)?.cmp(&parse_version_components(v2)?))
}

pub fn is_greater_than_or_equal_to(v1: &str, v2: &str) -> RawResult<bool> {
    Ok(!matches!(
        compare_versions(v1, v2)?,
        std::cmp::Ordering::Less
    ))
}

pub fn is_support_binary_sql(v1: &str) -> RawResult<bool> {
    is_greater_than_or_equal_to(v1, "3.3.0.8")
}

/// Interpret the payload of the first frame of the `version` handshake.
///
/// Only a well-formed `version` response carrying a numeric version is
/// accepted. Malformed JSON, a declared protocol error, an unexpected action or
/// an unparsable version are reported as explicit errors instead of
/// synthesising a `2.x` fallback or panicking.
fn version_from_handshake_payload(payload: &[u8]) -> RawResult<String> {
    let v: WsRecv = serde_json::from_slice(payload).map_err(|err| {
        RawError::new(
            WS_ERROR_NO::WEBSOCKET_ERROR.as_code(),
            format!("decode version handshake response failed: {err}"),
        )
    })?;
    let (_req_id, data, ok) = v.ok();
    match data {
        WsRecvData::Version { version } => {
            ok?;
            // Validate now so capability selection can never panic later.
            parse_version_components(&version)?;
            Ok(version)
        }
        data => Err(RawError::new(
            WS_ERROR_NO::WEBSOCKET_ERROR.as_code(),
            format!("unexpected version handshake frame: {data:?}"),
        )),
    }
}

impl WsTaos {
    /// Build TDengine websocket client from dsn.
    ///
    /// ```text
    /// ws://localhost:6041/
    /// ```
    ///
    pub async fn from_dsn(dsn: impl IntoDsn) -> RawResult<Self> {
        let dsn = dsn.into_dsn()?;
        let info = TaosBuilder::from_dsn(dsn)?;
        Self::from_wsinfo(&info).await
    }
    #[allow(dead_code)]
    pub(crate) async fn tung_from_wsinfo(info: &TaosBuilder) -> RawResult<Self> {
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

    pub(crate) async fn from_wsinfo(info: &TaosBuilder) -> RawResult<Self> {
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
                    let v: WsRecv = serde_json::from_slice(&payload).unwrap();
                    let (_req_id, data, ok) = v.ok();
                    match data {
                        WsRecvData::Conn => ok?,
                        _ => unreachable!(),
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

    pub async fn write_meta(&self, raw: &RawMeta) -> RawResult<()> {
        let req_id = self.sender.req_id();
        let message_id = req_id;
        let raw_meta_message = 3; // magic number from taosAdapter.

        let mut meta = Vec::new();
        meta.write_u64_le(req_id).map_err(Error::from)?;
        meta.write_u64_le(message_id).map_err(Error::from)?;
        meta.write_u64_le(raw_meta_message as u64)
            .map_err(Error::from)?;
        meta.write_all(&raw.as_bytes()).map_err(Error::from)?;
        let len = meta.len();

        log::trace!("write meta with req_id: {req_id}, raw data length: {len}",);

        match self.sender.send_recv(WsSend::Binary(meta)).await? {
            WsRecvData::WriteMeta => Ok(()),
            WsRecvData::WriteRaw => Ok(()),
            _ => unreachable!(),
        }
    }
    async fn s_write_raw_block(&self, raw: &RawBlock) -> RawResult<()> {
        let req_id = self.sender.req_id();
        let message_id = req_id;
        // if self.version().starts_with('2') {
        //     panic!("TDengine v2.x does not support to write_raw_block");
        // }
        if self.version().starts_with("3.0.1.") {
            let raw_block_message = 4; // action number from `taosAdapter/controller/rest/const.go:L56`.

            let mut meta = Vec::new();
            meta.write_u64_le(req_id).map_err(Error::from)?;
            meta.write_u64_le(message_id).map_err(Error::from)?;
            meta.write_u64_le(raw_block_message as u64)
                .map_err(Error::from)?;
            meta.write_u32_le(raw.nrows() as u32).map_err(Error::from)?;
            meta.write_inlined_str::<2>(raw.table_name().unwrap())
                .map_err(Error::from)?;
            meta.write_all(raw.as_raw_bytes()).map_err(Error::from)?;

            let len = meta.len();
            log::trace!("write block with req_id: {req_id}, raw data len: {len}",);

            match self.sender.send_recv(WsSend::Binary(meta)).await? {
                WsRecvData::WriteRawBlock | WsRecvData::WriteRawBlockWithFields => Ok(()),
                _ => Err(RawError::from_string("write raw block error"))?,
            }
        } else {
            let raw_block_message = 5; // action number from `taosAdapter/controller/rest/const.go:L56`.

            let mut meta = Vec::new();
            meta.write_u64_le(req_id).map_err(Error::from)?;
            meta.write_u64_le(message_id).map_err(Error::from)?;
            meta.write_u64_le(raw_block_message as u64)
                .map_err(Error::from)?;
            meta.write_u32_le(raw.nrows() as u32).map_err(Error::from)?;
            meta.write_inlined_str::<2>(raw.table_name().unwrap())
                .map_err(Error::from)?;
            meta.write_all(raw.as_raw_bytes()).map_err(Error::from)?;
            let fields = raw
                .fields()
                .into_iter()
                .map(|f| f.to_c_field())
                .collect_vec();

            let fields =
                unsafe { std::slice::from_raw_parts(fields.as_ptr() as _, fields.len() * 72) };
            meta.write_all(fields).map_err(Error::from)?;
            let len = meta.len();
            log::trace!("write block with req_id: {req_id}, raw data len: {len}",);

            match self.sender.send_recv(WsSend::Binary(meta)).await? {
                WsRecvData::WriteRawBlock | WsRecvData::WriteRawBlockWithFields => Ok(()),
                _ => Err(RawError::from_string("write raw block error"))?,
            }
        }
    }

    async fn s_write_raw_block_with_req_id(&self, raw: &RawBlock, req_id: u64) -> RawResult<()> {
        let message_id = req_id;

        if self.version().starts_with("3.0.1.") {
            let raw_block_message = 4; // action number from `taosAdapter/controller/rest/const.go:L56`.

            let mut meta = Vec::new();
            meta.write_u64_le(req_id).map_err(Error::from)?;
            meta.write_u64_le(message_id).map_err(Error::from)?;
            meta.write_u64_le(raw_block_message as u64)
                .map_err(Error::from)?;
            meta.write_u32_le(raw.nrows() as u32).map_err(Error::from)?;
            meta.write_inlined_str::<2>(raw.table_name().unwrap())
                .map_err(Error::from)?;
            meta.write_all(raw.as_raw_bytes()).map_err(Error::from)?;

            let len = meta.len();
            log::trace!("write block with req_id: {req_id}, raw data len: {len}",);

            match self.sender.send_recv(WsSend::Binary(meta)).await? {
                WsRecvData::WriteRawBlock | WsRecvData::WriteRawBlockWithFields => Ok(()),
                _ => Err(RawError::from_string("write raw block error"))?,
            }
        } else {
            let raw_block_message = 5; // action number from `taosAdapter/controller/rest/const.go:L56`.

            let mut meta = Vec::new();
            meta.write_u64_le(req_id).map_err(Error::from)?;
            meta.write_u64_le(message_id).map_err(Error::from)?;
            meta.write_u64_le(raw_block_message as u64)
                .map_err(Error::from)?;
            meta.write_u32_le(raw.nrows() as u32).map_err(Error::from)?;
            meta.write_inlined_str::<2>(raw.table_name().unwrap())
                .map_err(Error::from)?;
            meta.write_all(raw.as_raw_bytes()).map_err(Error::from)?;
            let fields = raw
                .fields()
                .into_iter()
                .map(|f| f.to_c_field())
                .collect_vec();

            let fields =
                unsafe { std::slice::from_raw_parts(fields.as_ptr() as _, fields.len() * 72) };
            meta.write_all(fields).map_err(Error::from)?;
            let len = meta.len();
            log::trace!("write block with req_id: {req_id}, raw data len: {len}",);

            match self.sender.send_recv(WsSend::Binary(meta)).await? {
                WsRecvData::WriteRawBlock | WsRecvData::WriteRawBlockWithFields => Ok(()),
                _ => Err(RawError::from_string("write raw block error"))?,
            }
        }
    }

    pub async fn s_query(&self, sql: &str) -> RawResult<ResultSet> {
        let req_id = self.sender.req_id();
        return self.s_query_with_req_id(sql, req_id).await;
    }

    pub async fn s_query_with_req_id(&self, sql: &str, req_id: u64) -> RawResult<ResultSet> {
        let req;
        if self.is_support_binary_sql() {
            let mut req_vec = Vec::with_capacity(sql.len() + 30);
            req_vec.write_u64_le(req_id).map_err(Error::from)?;
            req_vec.write_u64_le(0).map_err(Error::from)?; //ResultID, uesless here
            req_vec.write_u64_le(6).map_err(Error::from)?; //ActionID, 6 for query
            req_vec.write_u16_le(1).map_err(Error::from)?; //Version
            req_vec
                .write_u32_le(sql.len().try_into().unwrap())
                .map_err(Error::from)?; //SQL length
            req_vec.write_all(sql.as_bytes()).map_err(Error::from)?;

            req = self.sender.send_recv(WsSend::Binary(req_vec)).await?;
        } else {
            let action = WsSend::Query {
                req_id,
                sql: sql.to_string(),
            };
            req = self.sender.send_recv(action).await?;
        }

        let resp = match req {
            WsRecvData::Query(resp) => resp,
            _ => unreachable!(),
        };

        let result_id = resp.id;
        //  for drop task.
        let (closer, rx) = oneshot::channel();
        tokio::task::spawn(async move {
            let t = Instant::now();
            let _ = rx.await;
            log::trace!("result {result_id} lives {:?}", t.elapsed());
        });

        if resp.fields_count > 0 {
            let names = resp.fields_names.unwrap();
            let types = resp.fields_types.unwrap();
            let bytes = resp.fields_lengths.unwrap();
            let fields: Vec<_> = names
                .into_iter()
                .zip(types)
                .zip(bytes)
                .map(|((name, ty), bytes)| Field::new(name, ty, bytes))
                .collect();
            Ok(ResultSet {
                fields: Some(fields),
                fields_count: resp.fields_count,
                precision: resp.precision,
                affected_rows: resp.affected_rows,
                args: WsResArgs {
                    req_id,
                    id: resp.id,
                },
                summary: (0, 0),
                sender: self.sender.clone(),
                timing: resp.timing,
                block_future: None,
                closer: Some(closer),
                completed: false,
            })
        } else {
            Ok(ResultSet {
                affected_rows: resp.affected_rows,
                args: WsResArgs {
                    req_id,
                    id: resp.id,
                },
                fields: None,
                fields_count: 0,
                precision: resp.precision,
                summary: (0, 0),
                sender: self.sender.clone(),
                timing: resp.timing,
                block_future: None,
                closer: Some(closer),
                completed: false,
            })
        }
    }

    pub async fn s_exec(&self, sql: &str) -> RawResult<usize> {
        let req_id = self.sender.req_id();
        let action = WsSend::Query {
            req_id,
            sql: sql.to_string(),
        };
        match self.sender.send_recv(action).await? {
            WsRecvData::Query(query) => Ok(query.affected_rows),
            _ => unreachable!(),
        }
    }

    pub(crate) fn close(&self) {
        mark_connection_closed(&self.sender.connection_closed, &self.close_signal);
        fail_all_queries_with_connection_closed(
            &self.sender.queries,
            "query connection retired by caller",
        );
    }

    pub fn version(&self) -> &str {
        &self.sender.version.version
    }

    pub fn is_support_binary_sql(&self) -> bool {
        self.sender.version.is_support_binary_sql
    }
}

impl ResultSet {
    async fn fetch(&mut self) -> RawResult<Option<RawBlock>> {
        if self.sender.version.is_support_binary_sql {
            self.fetch_new().await
        } else {
            self.fetch_old().await
        }
    }
    async fn fetch_new(&mut self) -> RawResult<Option<RawBlock>> {
        let mut req_vec = Vec::with_capacity(26);
        req_vec
            .write_u64_le(self.sender.req_id())
            .map_err(Error::from)?;
        req_vec.write_u64_le(self.args.id).map_err(Error::from)?; //ResultID
        req_vec.write_u64_le(7).map_err(Error::from)?; //ActionID, 7 for fetch
        req_vec.write_u16_le(1).map_err(Error::from)?; //Version

        match self.sender.send_recv(WsSend::Binary(req_vec)).await? {
            WsRecvData::BlockNew {
                block_code,
                block_message,
                timing,
                finished,
                raw,
                ..
            } => {
                if block_code != 0 {
                    return Err(RawError::new(block_code, block_message));
                }

                if finished {
                    self.timing = timing;
                    self.completed = true;
                    return Ok(None);
                }
                let mut raw = RawBlock::parse_from_raw_block(raw, self.precision);
                raw.with_field_names(self.fields.as_ref().unwrap().iter().map(Field::name));
                Ok(Some(raw))
            }
            _ => unreachable!(),
        }
    }

    async fn fetch_old(&mut self) -> RawResult<Option<RawBlock>> {
        let args = WsResArgs {
            req_id: self.sender.req_id(),
            id: self.args.id,
        };
        let fetch = WsSend::Fetch(args);
        let fetch = self.sender.send_recv(fetch).await?;

        let fetch_resp = match fetch {
            WsRecvData::Fetch(fetch) => fetch,
            data => panic!("unexpected result {data:?}"),
        };

        if fetch_resp.completed {
            self.timing = fetch_resp.timing;
            self.completed = true;
            return Ok(None);
        }

        let args = WsResArgs {
            req_id: self.sender.req_id(),
            id: self.args.id,
        };

        let fetch_block = WsSend::FetchBlock(args);

        match self.sender.send_recv(fetch_block).await? {
            WsRecvData::Block { timing, raw } => {
                let mut raw = RawBlock::parse_from_raw_block(raw, self.precision);

                raw.with_field_names(self.fields.as_ref().unwrap().iter().map(Field::name));
                self.timing = timing + fetch_resp.timing;
                Ok(Some(raw))
            }
            WsRecvData::BlockV2 { timing, raw } => {
                let mut raw = RawBlock::parse_from_raw_block_v2(
                    raw,
                    self.fields.as_ref().unwrap(),
                    fetch_resp.lengths.as_ref().unwrap(),
                    fetch_resp.rows,
                    self.precision,
                );

                raw.with_field_names(self.fields.as_ref().unwrap().iter().map(Field::name));
                self.timing = timing + fetch_resp.timing;
                Ok(Some(raw))
            }
            _ => unreachable!(),
        }
    }

    pub fn take_timing(&self) -> Duration {
        self.timing
    }

    pub async fn stop(&self) {
        if let Some((_, req_id)) = self.sender.results.remove(&self.args.id) {
            self.sender.queries.remove(&req_id);
        }

        let _ = self.sender.send_only(WsSend::FreeResult(self.args)).await;
    }

    pub fn affected_rows64(&self) -> i64 {
        self.affected_rows as _
    }
}

impl AsyncFetchable for ResultSet {
    fn affected_rows(&self) -> i32 {
        self.affected_rows as i32
    }

    fn precision(&self) -> taos_query::common::Precision {
        self.precision
    }

    fn fields(&self) -> &[Field] {
        static EMPTY_FIELDS: Vec<Field> = Vec::new();
        self.fields.as_ref().unwrap_or(&EMPTY_FIELDS)
    }

    fn summary(&self) -> (usize, usize) {
        self.summary
    }

    fn update_summary(&mut self, nrows: usize) {
        self.summary.0 += 1;
        self.summary.1 += nrows;
    }

    fn fetch_raw_block(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<RawResult<Option<RawBlock>>> {
        if let Some(mut f) = self.block_future.take() {
            // let mut f = self.block_future.take().unwrap();
            let res = f.poll_unpin(cx);
            match res {
                std::task::Poll::Ready(v) => Poll::Ready(v),
                std::task::Poll::Pending => {
                    self.block_future = Some(f);
                    Poll::Pending
                }
            }
        } else {
            let mut f = self.fetch().boxed();
            let res = f.poll_unpin(cx);
            match res {
                std::task::Poll::Ready(v) => Poll::Ready(v),
                std::task::Poll::Pending => {
                    self.block_future = Some(unsafe { transmute(f) });
                    Poll::Pending
                }
            }
        }
        // let future = self.fetch().boxed();
        // // .poll_unpin(cx)
        // todo!()
    }
}

impl taos_query::Fetchable for ResultSet {
    fn affected_rows(&self) -> i32 {
        self.affected_rows as i32
    }

    fn precision(&self) -> taos_query::common::Precision {
        self.precision
    }

    fn fields(&self) -> &[Field] {
        static EMPTY: Vec<Field> = Vec::new();
        self.fields.as_deref().unwrap_or(EMPTY.as_slice())
    }

    fn summary(&self) -> (usize, usize) {
        self.summary
    }

    fn update_summary(&mut self, nrows: usize) {
        self.summary.0 += 1;
        self.summary.1 += nrows;
    }

    fn fetch_raw_block(&mut self) -> RawResult<Option<RawBlock>> {
        taos_query::block_in_place_or_global(self.fetch())
    }
}

#[async_trait::async_trait]
impl AsyncQueryable for WsTaos {
    type AsyncResultSet = ResultSet;

    async fn query<T: AsRef<str> + Send + Sync>(&self, sql: T) -> RawResult<Self::AsyncResultSet> {
        self.s_query(sql.as_ref()).await
    }

    async fn query_with_req_id<T: AsRef<str> + Send + Sync>(
        &self,
        sql: T,
        req_id: u64,
    ) -> RawResult<Self::AsyncResultSet> {
        self.s_query_with_req_id(sql.as_ref(), req_id).await
    }

    async fn write_raw_meta(&self, raw: &RawMeta) -> RawResult<()> {
        self.write_meta(raw).await
    }

    async fn write_raw_block(&self, block: &RawBlock) -> RawResult<()> {
        self.s_write_raw_block(block).await
    }

    async fn write_raw_block_with_req_id(&self, block: &RawBlock, req_id: u64) -> RawResult<()> {
        self.s_write_raw_block_with_req_id(block, req_id).await
    }

    async fn put(&self, _data: &SmlData) -> RawResult<()> {
        todo!()
    }
}

#[cfg(test)]
mod tests {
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
        replies.send(Message::Text(serde_json::json!({
            "code": 0x2600, "message": "fixture SQL error", "action": "query", "req_id": req_id
        }).to_string().into())).await.unwrap();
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

        let builder = TaosBuilder::from_dsn(dsn).unwrap();
        let client = WsTaos::from_wsinfo(&builder)
            .await
            .expect("valid version handshake must succeed without authentication");
        assert_eq!(client.version(), "3.3.7.5");
        assert!(client.is_support_binary_sql());
    }

    #[tokio::test]
    async fn version_handshake_rejects_invalid_numeric_version_without_panicking() {
        let dsn = spawn_fake_handshake_ws(|_| Some(version_response("2.x"))).await;
        let builder = TaosBuilder::from_dsn(dsn).unwrap();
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
        let builder = TaosBuilder::from_dsn(dsn).unwrap();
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
        let builder = TaosBuilder::from_dsn(dsn).unwrap();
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
        let builder = TaosBuilder::from_dsn(dsn).unwrap();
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
        let builder = TaosBuilder::from_dsn(dsn).unwrap();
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
            let err =
                is_support_binary_sql(invalid).expect_err("invalid version must not be parsed");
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
        let dsn =
            std::env::var("TDENGINE_ClOUD_DSN").unwrap_or("http://localhost:6041".to_string());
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
        let dsn =
            std::env::var("TDENGINE_ClOUD_DSN").unwrap_or("http://localhost:6041".to_string());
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
        let dsn =
            std::env::var("TDENGINE_ClOUD_DSN").unwrap_or("http://localhost:6041".to_string());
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
}
