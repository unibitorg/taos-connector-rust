use itertools::Itertools;
// use scc::HashMap;
use dashmap::DashMap as HashMap;

use serde::Deserialize;

use taos_query::common::views::views_to_raw_block;
use taos_query::common::{ColumnView, Precision, Ty};
use taos_query::prelude::{InlinableWrite, RawResult};
use taos_query::stmt::{AsyncBindable, Bindable};
use taos_query::{block_in_place_or_global, IntoDsn, RawBlock};

use tokio::sync::{oneshot, watch};

use ws_tool::Message as WsMessage;

use crate::connection::ConnectionOptions;
use crate::query::infra::ToMessage;
use messages::*;

use std::fmt::Debug;

use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::Duration;

mod connect;
mod messages;

use crate::query::asyn::Error;
type StmtResult = RawResult<Option<usize>>;
type StmtSender = tokio::sync::mpsc::Sender<StmtResult>;
type StmtReceiver = tokio::sync::mpsc::Receiver<StmtResult>;

type StmtFieldResult = RawResult<Vec<StmtField>>;
type StmtFieldSender = tokio::sync::mpsc::Sender<StmtFieldResult>;
type StmtFieldReceiver = tokio::sync::mpsc::Receiver<StmtFieldResult>;

type StmtParamResult = RawResult<StmtParam>;
type StmtParamSender = tokio::sync::mpsc::Sender<StmtParamResult>;
type StmtParamReceiver = tokio::sync::mpsc::Receiver<StmtParamResult>;

type StmtUseResultResult = RawResult<StmtUseResult>;
type StmtUseSender = tokio::sync::mpsc::Sender<StmtUseResultResult>;
type StmtUseReceiver = tokio::sync::mpsc::Receiver<StmtUseResultResult>;

type StmtPrepareResultResult = RawResult<StmtPrepareResult>;
type StmtPrepareResultSender = tokio::sync::mpsc::Sender<StmtPrepareResultResult>;
type StmtPrepareResultReceiver = tokio::sync::mpsc::Receiver<StmtPrepareResultResult>;

type WsSender = tokio::sync::mpsc::Sender<WsMessage<bytes::Bytes>>;

impl Bindable<super::Taos> for Stmt {
    fn init(taos: &super::Taos) -> RawResult<Self> {
        let dsn = block_in_place_or_global(taos.options_for_current_database())?;
        let mut stmt = block_in_place_or_global(Self::from_wsinfo(&dsn))?;
        crate::block_in_place_or_global(stmt.stmt_init())?;
        Ok(stmt)
    }

    fn init_with_req_id(taos: &super::Taos, req_id: u64) -> RawResult<Self> {
        let dsn = block_in_place_or_global(taos.options_for_current_database())?;
        let mut stmt = block_in_place_or_global(Self::from_wsinfo(&dsn))?;
        crate::block_in_place_or_global(stmt.taos_stmt_init_with_req_id(req_id))?;
        Ok(stmt)
    }

    fn prepare<S: AsRef<str>>(&mut self, sql: S) -> RawResult<&mut Self> {
        crate::block_in_place_or_global(self.stmt_prepare(sql.as_ref()))?;
        Ok(self)
    }

    fn set_tbname<S: AsRef<str>>(&mut self, sql: S) -> RawResult<&mut Self> {
        block_in_place_or_global(self.stmt_set_tbname(sql.as_ref()))?;
        Ok(self)
    }

    fn set_tags(&mut self, tags: &[taos_query::common::Value]) -> RawResult<&mut Self> {
        let tags = tags.iter().map(|tag| tag.to_json_value()).collect_vec();
        block_in_place_or_global(self.stmt_set_tags(tags))?;
        Ok(self)
    }

    fn bind(&mut self, params: &[taos_query::common::ColumnView]) -> RawResult<&mut Self> {
        // This json method for bind

        // let columns = params
        //     .into_iter()
        //     .map(|tag| tag.to_json_value())
        //     .collect_vec();
        // crate::block_in_place_or_global(self.stmt_bind(columns))?;

        crate::block_in_place_or_global(self.stmt_bind_block(params))?;
        Ok(self)
    }

    fn add_batch(&mut self) -> RawResult<&mut Self> {
        crate::block_in_place_or_global(self.stmt_add_batch())?;
        Ok(self)
    }

    fn execute(&mut self) -> RawResult<usize> {
        block_in_place_or_global(self.stmt_exec())
    }

    fn affected_rows(&self) -> usize {
        self.affected_rows
    }
}

#[async_trait::async_trait]
impl AsyncBindable<super::Taos> for Stmt {
    async fn init(taos: &super::Taos) -> RawResult<Self> {
        let dsn = taos.options_for_current_database().await?;
        let mut stmt = Self::from_wsinfo(&dsn).await?;
        stmt.stmt_init().await?;
        Ok(stmt)
    }

    async fn init_with_req_id(taos: &super::Taos, req_id: u64) -> RawResult<Self> {
        let dsn = taos.options_for_current_database().await?;
        let mut stmt = Self::from_wsinfo(&dsn).await?;
        stmt.taos_stmt_init_with_req_id(req_id).await?;
        Ok(stmt)
    }

    async fn prepare(&mut self, sql: &str) -> RawResult<&mut Self> {
        self.stmt_prepare(sql.as_ref()).await?;
        Ok(self)
    }

    async fn set_tbname(&mut self, sql: &str) -> RawResult<&mut Self> {
        self.stmt_set_tbname(sql.as_ref()).await?;
        Ok(self)
    }

    async fn set_tags(&mut self, tags: &[taos_query::common::Value]) -> RawResult<&mut Self> {
        let tags = tags.iter().map(|tag| tag.to_json_value()).collect_vec();
        self.stmt_set_tags(tags).await?;
        Ok(self)
    }

    async fn bind(&mut self, params: &[taos_query::common::ColumnView]) -> RawResult<&mut Self> {
        // This json method for bind

        // let columns = params
        //     .into_iter()
        //     .map(|tag| tag.to_json_value())
        //     .collect_vec();
        // crate::block_in_place_or_global(self.stmt_bind(columns))?;

        self.stmt_bind_block(params).await?;
        Ok(self)
    }

    async fn add_batch(&mut self) -> RawResult<&mut Self> {
        self.stmt_add_batch().await?;
        Ok(self)
    }

    async fn execute(&mut self) -> RawResult<usize> {
        self.stmt_exec().await
    }

    async fn affected_rows(&self) -> usize {
        self.affected_rows
    }
}

pub trait WsFieldsable {
    fn get_tag_fields(&mut self) -> RawResult<Vec<StmtField>>;

    fn get_col_fields(&mut self) -> RawResult<Vec<StmtField>>;
}

impl WsFieldsable for Stmt {
    fn get_tag_fields(&mut self) -> RawResult<Vec<StmtField>> {
        block_in_place_or_global(self.stmt_get_tag_fields())
    }

    fn get_col_fields(&mut self) -> RawResult<Vec<StmtField>> {
        block_in_place_or_global(self.stmt_get_col_fields())
    }
}

pub struct Stmt {
    req_id: Arc<AtomicU64>,
    timeout: Duration,
    ws: WsSender,
    close_signal: watch::Sender<bool>,
    queries: Arc<HashMap<ReqId, oneshot::Sender<RawResult<StmtId>>>>,
    fetches: Arc<HashMap<StmtId, StmtSender>>,
    receiver: Option<StmtReceiver>,
    args: Option<StmtArgs>,
    affected_rows: usize,
    affected_rows_once: usize,
    fields_fetches: Arc<HashMap<StmtId, StmtFieldSender>>,
    fields_receiver: Option<StmtFieldReceiver>,
    param_fetches: Arc<HashMap<StmtId, StmtParamSender>>,
    param_receiver: Option<StmtParamReceiver>,
    use_result_fetches: Arc<HashMap<StmtId, StmtUseSender>>,
    use_result_receiver: Option<StmtUseReceiver>,
    prepare_result_fetches: Arc<HashMap<StmtId, StmtPrepareResultSender>>,
    prepare_result_receiver: Option<StmtPrepareResultReceiver>,
    is_insert: Option<bool>,
}

#[repr(C)]
#[derive(Debug, Deserialize, Clone)]
pub struct StmtParam {
    pub index: i64,
    pub data_type: Ty,
    pub length: i64,
}

#[repr(C)]
#[derive(Debug, Deserialize, Clone)]
pub struct StmtUseResult {
    pub result_id: u64,
    pub fields_count: i64,
    pub fields_names: Option<Vec<String>>,
    pub fields_types: Option<Vec<Ty>>,
    pub fields_lengths: Option<Vec<u32>>,
    pub precision: Precision,
}

#[derive(Debug, Deserialize, Clone)]
pub struct StmtPrepareResult {
    pub stmt_id: StmtId,
    pub is_insert: bool,
}

#[repr(C)]
#[derive(Debug, Deserialize, Clone)]
pub struct StmtField {
    pub name: String,
    pub field_type: i8,
    pub precision: u8,
    pub scale: u8,
    pub bytes: i32,
}
impl Debug for Stmt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WsClient")
            .field("req_id", &self.req_id)
            .field("...", &"...")
            .finish()
    }
}
impl Drop for Stmt {
    fn drop(&mut self) {
        // send close signal to reader/writer spawned tasks.
        let _ = self.close_signal.send(true);
    }
}

impl Stmt {
    /// Build TDengine websocket client from dsn.
    ///
    /// ```text
    /// ws://localhost:6041/
    /// ```
    ///
    pub async fn from_dsn(dsn: impl IntoDsn) -> RawResult<Self> {
        let info = ConnectionOptions::from_dsn(dsn)?;
        Self::from_wsinfo(&info).await
    }

    fn req_id(&self) -> u64 {
        self.req_id
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    }

    pub async fn stmt_init(&mut self) -> RawResult<&mut Self> {
        let req_id = self.req_id();
        self.taos_stmt_init_with_req_id(req_id).await
    }

    pub async fn taos_stmt_init_with_req_id(&mut self, req_id: u64) -> RawResult<&mut Self> {
        let action = StmtSend::Init { req_id };
        let (tx, rx) = oneshot::channel();
        {
            self.queries.insert(req_id, tx);
            self.ws.send(action.to_msg()).await.map_err(Error::from)?;
        }
        let stmt_id = rx.await.map_err(Error::from)??; // 1. RecvError, 2. TaosError
        let args = StmtArgs { req_id, stmt_id };

        let (sender, receiver) = tokio::sync::mpsc::channel(2);

        let _ = self.fetches.insert(stmt_id, sender);

        self.args = Some(args);
        self.receiver = Some(receiver);

        let (fields_sender, fields_receiver) = tokio::sync::mpsc::channel(2);
        let _ = self.fields_fetches.insert(stmt_id, fields_sender);
        self.fields_receiver = Some(fields_receiver);

        let (param_sender, param_receiver) = tokio::sync::mpsc::channel(2);
        let _ = self.param_fetches.insert(stmt_id, param_sender);
        self.param_receiver = Some(param_receiver);

        let (use_result_sender, use_result_receiver) = tokio::sync::mpsc::channel(2);
        let _ = self.use_result_fetches.insert(stmt_id, use_result_sender);
        self.use_result_receiver = Some(use_result_receiver);

        let (prepare_result_sender, prepare_result_receiver) = tokio::sync::mpsc::channel(2);
        let _ = self
            .prepare_result_fetches
            .insert(stmt_id, prepare_result_sender);
        self.prepare_result_receiver = Some(prepare_result_receiver);

        Ok(self)
    }

    pub async fn s_stmt<'a>(&'a mut self, sql: &'a str) -> RawResult<&mut Self> {
        let stmt = self.stmt_init().await?;
        stmt.stmt_prepare(sql).await?;
        Ok(self)
    }

    pub fn set_timeout(&mut self, timeout: Duration) -> &mut Self {
        self.timeout = timeout;
        self
    }
    pub async fn stmt_prepare(&mut self, sql: &str) -> RawResult<()> {
        let prepare = StmtSend::Prepare {
            args: self.args.unwrap(),
            sql: sql.to_string(),
        };
        self.ws.send(prepare.to_msg()).await.map_err(Error::from)?;
        let res = self
            .prepare_result_receiver
            .as_mut()
            .unwrap()
            .recv()
            .await
            .ok_or(taos_query::RawError::from_string(
                "Can't receive stmt prepare result response",
            ))??;
        self.is_insert = Some(res.is_insert);
        Ok(())
    }
    pub async fn stmt_add_batch(&mut self) -> RawResult<()> {
        log::trace!("add batch");
        let message = StmtSend::AddBatch(self.args.unwrap());
        self.ws.send(message.to_msg()).await.map_err(Error::from)?;
        let _ = self.receiver.as_mut().unwrap().recv().await.ok_or(
            taos_query::RawError::from_string("Can't receive stmt add batch response"),
        )??;
        Ok(())
    }
    pub async fn stmt_bind(&mut self, columns: Vec<serde_json::Value>) -> RawResult<()> {
        let message = StmtSend::Bind {
            args: self.args.unwrap(),
            columns,
        };
        {
            log::trace!("bind with: {message:?}");
            log::trace!("bind string: {}", message.to_tungstenite_msg());
            self.ws.send(message.to_msg()).await.map_err(Error::from)?;
        }
        log::trace!("begin receive");
        let _ = self.receiver.as_mut().unwrap().recv().await.ok_or(
            taos_query::RawError::from_string("Can't receive stmt bind response"),
        )??;
        Ok(())
    }

    async fn stmt_bind_block(&mut self, columns: &[ColumnView]) -> RawResult<()> {
        let args = self.args.unwrap();

        let mut bytes = Vec::new();
        // p0 uin64  req_id
        // p0+8 uint64 stmt_id
        // p0+16 uint64 (1 (set tag) 2 (bind))
        // p0+24 raw block
        bytes.write_u64_le(args.req_id).map_err(Error::from)?;
        bytes.write_u64_le(args.stmt_id).map_err(Error::from)?;
        bytes.write_u64_le(2).map_err(Error::from)?; // bind: 2

        let block = views_to_raw_block(columns);

        bytes.extend(&block);
        log::trace!("block: {:?}", block);
        // dbg!(bytes::Bytes::copy_from_slice(&block));
        log::trace!(
            "{:#?}",
            RawBlock::parse_from_raw_block(block, taos_query::prelude::Precision::Millisecond)
        );

        self.ws
            .send(ws_tool::Message {
                code: ws_tool::frame::OpCode::Binary,
                data: bytes.into(),
                close_code: None,
            })
            .await
            .map_err(Error::from)?;
        let _ = self.receiver.as_mut().unwrap().recv().await.ok_or(
            taos_query::RawError::from_string("Can't receive stmt bind block response"),
        )??;

        Ok(())
    }

    /// Call bind and add batch.
    pub async fn bind_all(&mut self, columns: Vec<serde_json::Value>) -> RawResult<()> {
        self.stmt_bind(columns).await?;
        self.stmt_add_batch().await
    }

    pub async fn stmt_set_tbname(&mut self, name: &str) -> RawResult<()> {
        let message = StmtSend::SetTableName {
            args: self.args.unwrap(),
            name: name.to_string(),
        };
        self.ws
            .send_timeout(message.to_msg(), self.timeout)
            .await
            .map_err(Error::from)?;
        let _ = self.receiver.as_mut().unwrap().recv().await.ok_or(
            taos_query::RawError::from_string("Can't receive stmt set_tbname response"),
        )??;
        Ok(())
    }

    pub async fn stmt_set_tags(&mut self, tags: Vec<serde_json::Value>) -> RawResult<()> {
        let message = StmtSend::SetTags {
            args: self.args.unwrap(),
            tags,
        };
        self.ws
            .send_timeout(message.to_msg(), self.timeout)
            .await
            .map_err(Error::from)?;
        let _ = self.receiver.as_mut().unwrap().recv().await.ok_or(
            taos_query::RawError::from_string("Can't receive stmt set_tags response"),
        )??;
        Ok(())
    }

    pub async fn stmt_exec(&mut self) -> RawResult<usize> {
        log::trace!("exec");
        let message = StmtSend::Exec(self.args.unwrap());
        self.ws
            .send_timeout(message.to_msg(), self.timeout)
            .await
            .map_err(Error::from)?;
        if let Some(affected) = self.receiver.as_mut().unwrap().recv().await.ok_or(
            taos_query::RawError::from_string("Can't receive stmt exec response"),
        )?? {
            self.affected_rows += affected;
            self.affected_rows_once = affected;
            Ok(affected)
        } else {
            panic!("")
        }
    }

    pub async fn stmt_get_tag_fields(&mut self) -> RawResult<Vec<StmtField>> {
        log::trace!("get tag fields");
        let message = StmtSend::GetTagFields(self.args.unwrap());
        self.ws
            .send_timeout(message.to_msg(), self.timeout)
            .await
            .map_err(Error::from)?;
        let fields = self.fields_receiver.as_mut().unwrap().recv().await.ok_or(
            taos_query::RawError::from_string("Can't receive stmt get_tag_fields response"),
        )??;
        Ok(fields)
    }

    pub async fn stmt_get_col_fields(&mut self) -> RawResult<Vec<StmtField>> {
        log::trace!("get col fields");
        let message = StmtSend::GetColFields(self.args.unwrap());
        self.ws
            .send_timeout(message.to_msg(), self.timeout)
            .await
            .map_err(Error::from)?;
        let fields = self.fields_receiver.as_mut().unwrap().recv().await.ok_or(
            taos_query::RawError::from_string("Can't receive stmt get_col_fields response"),
        )??;
        Ok(fields)
    }

    pub fn affected_rows_once(&self) -> usize {
        self.affected_rows_once
    }

    pub fn s_num_params(&mut self) -> RawResult<usize> {
        block_in_place_or_global(self.stmt_num_params())
    }

    pub fn s_get_param(&mut self, index: i64) -> RawResult<StmtParam> {
        block_in_place_or_global(self.stmt_get_param(index))
    }

    pub fn s_use_result(&mut self) -> RawResult<StmtUseResult> {
        block_in_place_or_global(self.use_result())
    }

    pub async fn use_result(&mut self) -> RawResult<StmtUseResult> {
        if self.is_insert.unwrap() {
            return Err(taos_query::RawError::from_string(
                "Can't use result for insert stmt",
            ));
        }
        let message = StmtSend::UseResult(self.args.unwrap());
        log::trace!("use result message: {:#?}", &message);
        self.ws
            .send_timeout(message.to_msg(), self.timeout)
            .await
            .map_err(Error::from)?;
        let use_result = self
            .use_result_receiver
            .as_mut()
            .unwrap()
            .recv()
            .await
            .ok_or(taos_query::RawError::from_string(
                "Can't receive stmt use_result response",
            ))??;
        Ok(use_result)
    }

    pub async fn stmt_num_params(&mut self) -> RawResult<usize> {
        let message = StmtSend::StmtNumParams(self.args.unwrap());
        self.ws
            .send_timeout(message.to_msg(), self.timeout)
            .await
            .map_err(Error::from)?;
        let num_params = self.receiver.as_mut().unwrap().recv().await.ok_or(
            taos_query::RawError::from_string("Can't receive stmt num_params response"),
        )??;
        match num_params {
            Some(num_params) => Ok(num_params),
            None => Err(taos_query::RawError::from_string(
                "Can't receive stmt num_params response",
            )),
        }
    }

    pub async fn stmt_get_param(&mut self, index: i64) -> RawResult<StmtParam> {
        let message = StmtSend::StmtGetParam {
            args: self.args.unwrap(),
            index,
        };
        self.ws
            .send_timeout(message.to_msg(), self.timeout)
            .await
            .map_err(Error::from)?;
        let param = self.param_receiver.as_mut().unwrap().recv().await.ok_or(
            taos_query::RawError::from_string("Can't receive stmt get_param response"),
        )??;
        Ok(param)
    }
}

#[cfg(test)]
mod tests;
