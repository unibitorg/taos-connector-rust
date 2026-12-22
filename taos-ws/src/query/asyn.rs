// use scc::HashMap;
use dashmap::DashMap as HashMap;
use itertools::Itertools;
use std::future::Future;
use taos_query::common::{Field, Precision, RawBlock, RawMeta, SmlData};
use taos_query::prelude::{RawError, RawResult};
use taos_query::util::InlinableWrite;
use taos_query::{AsyncQueryable, IntoDsn};

use tokio::sync::watch;

use ws_tool::{frame::OpCode, Message as WsMessage};

mod connect;
mod error;
mod fetch;
mod reader;
mod version;

pub use error::{Error, WS_ERROR_NO};
pub use version::{compare_versions, is_greater_than_or_equal_to, is_support_binary_sql};

use super::infra::*;
use crate::connection::ConnectionOptions;

use std::fmt::Debug;
use std::io::Write;
use std::pin::Pin;
// use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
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
