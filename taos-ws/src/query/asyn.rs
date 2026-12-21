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

use super::infra::*;
use crate::connection::ConnectionOptions;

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
    WEBSOCKET_ERROR = crate::connection::WEBSOCKET_ERROR as isize,
    CONN_CLOSED = 0xE002,
    SEND_MESSAGE_TIMEOUT = 0xE003,
    RECV_MESSAGE_TIMEOUT = 0xE004,
    IO_ERROR = 0xE005,
    UNAUTHORIZED = crate::connection::UNAUTHORIZED as isize,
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

const PONG_SEND_TIMEOUT: Duration = Duration::from_secs(1);

enum DecodedBinaryFrame {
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

fn decode_binary_frame(block: &[u8], is_v3: bool) -> std::io::Result<DecodedBinaryFrame> {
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
        let info = ConnectionOptions::from_dsn(dsn)?;
        Self::from_wsinfo(&info).await
    }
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
mod tests;
