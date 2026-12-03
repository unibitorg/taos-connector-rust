use std::collections::{HashSet, VecDeque};
use std::fmt::Debug;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono_tz::Tz;
use dashmap::DashMap as HashMap;
use itertools::Itertools;
use messages::*;
use once_cell::sync::Lazy;
use taos_query::common::{Field, JsonMeta, RawMeta};
use taos_query::prelude::{Code, RawError};
use taos_query::tmq::{
    AsAsyncConsumer, AsConsumer, Assignment, IsAsyncData, IsAsyncMeta, IsData, IsOffset,
    MessageSet, SyncOnAsync, Timeout, VGroupId,
};
use taos_query::util::{generate_req_id, AsyncInlinable, CleanUp, Edition, InlinableRead};
use taos_query::{DeError, DsnError, IntoDsn, RawBlock, RawResult, TBuilder};
use thiserror::Error;
use tokio::sync::{mpsc, oneshot, watch, Mutex, RwLock};
use tokio_tungstenite::tungstenite::protocol::Message;
use tokio_tungstenite::tungstenite::Error as WsError;
use tracing::Instrument;

use crate::query::asyn::WS_ERROR_NO;
use crate::query::messages::WsConnReq;
use crate::{EndpointType, TaosBuilder};

mod conn;
mod messages;

type WsSender = flume::Sender<WsMessage>;
type WsTmqAgent = Arc<HashMap<ReqId, mpsc::Sender<RawResult<TmqRecvData>>>>;

#[derive(Debug, Clone)]
struct WsTmqSender {
    req_id: Arc<AtomicU64>,
    sender: WsSender,
    queries: WsTmqAgent,
}

impl WsTmqSender {
    fn req_id(&self) -> ReqId {
        self.req_id.fetch_add(1, Ordering::SeqCst)
    }

    async fn send_recv(&self, message: TmqSend) -> RawResult<TmqRecvData> {
        let req_id = message.req_id();
        let (data_tx, mut data_rx) = mpsc::channel(1);
        self.queries.insert(req_id, data_tx);

        let cleanup = || {
            let res = self.queries.remove(&req_id);
            tracing::trace!("tmq send_recv, clean up queries, req_id: 0x{req_id:x}, res: {res:?}");
        };
        let _cleanup = CleanUp { f: Some(cleanup) };

        tracing::trace!("tmq send_recv, req_id: 0x{req_id:x}, sending message: {message:?}");

        tokio::time::timeout(
            Duration::from_secs(5),
            self.sender.send_async(WsMessage::Command(message)),
        )
        .await
        .map_err(WsTmqError::from)?
        .map_err(WsTmqError::from)?;

        tracing::trace!("tmq send_recv, message sent, waiting for response, req_id: 0x{req_id:x}");

        let data = data_rx.recv().await.ok_or(WsTmqError::ChannelClosedError)?;

        tracing::trace!("tmq send_recv, req_id: 0x{req_id:x}, received data: {data:?}");

        data
    }
}

#[derive(Debug)]
pub struct TmqBuilder {
    info: TaosBuilder,
    conf: TmqInit,
    timeout: Timeout,
    server_version: std::sync::OnceLock<String>,
}

#[derive(Debug)]
struct WsMessageBase {
    is_support_fetch_raw: bool,
    sender: WsTmqSender,
    message_id: MessageId,
    raw_blocks: Arc<Mutex<Option<VecDeque<RawBlock>>>>,
    tz: Option<Tz>,
}

impl WsMessageBase {
    fn new(
        is_support_fetch_raw: bool,
        sender: WsTmqSender,
        message_id: MessageId,
        tz: Option<Tz>,
    ) -> Self {
        Self {
            is_support_fetch_raw,
            sender,
            message_id,
            raw_blocks: Arc::new(Mutex::new(None)),
            tz,
        }
    }

    async fn fetch_raw_block(&self) -> RawResult<Option<RawBlock>> {
        let block = if self.is_support_fetch_raw {
            self.fetch_raw_block_new().await?
        } else {
            self.fetch_raw_block_old().await?
        };

        Ok(block.map(|b| b.with_timezone(self.tz)))
    }

    async fn fetch_raw_block_new(&self) -> RawResult<Option<RawBlock>> {
        let raw_blocks_option = &mut *self.raw_blocks.lock().await;
        if let Some(raw_blocks) = raw_blocks_option {
            if !raw_blocks.is_empty() {
                return Ok(raw_blocks.pop_front());
            }
            return Ok(None);
        }

        let req_id = self.sender.req_id();
        let msg = TmqSend::FetchRawData(MessageArgs {
            req_id,
            message_id: self.message_id,
        });
        let data = self.sender.send_recv(msg).await?;

        if let TmqRecvData::Bytes(bytes) = data {
            let raw = RawBlock::parse_from_multi_raw_block(bytes)
                .map_err(|_| RawError::from_string("parse multi raw blocks error!"))?;
            if !raw.is_empty() {
                raw_blocks_option.replace(raw);
                return Ok(raw_blocks_option.as_mut().unwrap().pop_front());
            }
        }
        Ok(None)
    }

    async fn fetch_raw_block_old(&self) -> RawResult<Option<RawBlock>> {
        let req_id = self.sender.req_id();
        let msg = TmqSend::Fetch(MessageArgs {
            req_id,
            message_id: self.message_id,
        });
        let data = self.sender.send_recv(msg).await?;
        let fetch = if let TmqRecvData::Fetch(fetch) = data {
            fetch
        } else {
            unreachable!()
        };

        if fetch.completed {
            return Ok(None);
        }

        let msg = TmqSend::FetchBlock(MessageArgs {
            req_id,
            message_id: self.message_id,
        });
        let data = self.sender.send_recv(msg).await?;
        if let TmqRecvData::Bytes(bytes) = data {
            let mut raw = RawBlock::parse_from_raw_block(bytes, fetch.precision);
            raw.with_field_names(fetch.fields().iter().map(Field::name));
            if let Some(name) = fetch.table_name {
                raw.with_table_name(name);
            }
            return Ok(Some(raw));
        }
        todo!()
    }

    async fn fetch_json_meta(&self) -> RawResult<JsonMeta> {
        let req_id = self.sender.req_id();
        let msg = TmqSend::FetchJsonMeta(MessageArgs {
            req_id,
            message_id: self.message_id,
        });
        let data = self.sender.send_recv(msg).await?;
        if let TmqRecvData::FetchJsonMeta { data } = data {
            tracing::trace!(json = %data, "Received TMQ json meta");
            let json: JsonMeta = serde_json::from_value(data).map_err(WsTmqError::from)?;
            return Ok(json);
        }
        unreachable!()
    }

    async fn fetch_raw_meta(&self) -> RawResult<RawMeta> {
        let req_id = self.sender.req_id();
        let msg = TmqSend::FetchRaw(MessageArgs {
            req_id,
            message_id: self.message_id,
        });
        let data = self.sender.send_recv(msg).await?;
        if let TmqRecvData::Bytes(bytes) = data {
            let message_type = bytes.as_ref().read_u64().unwrap();
            debug_assert_eq!(message_type, 3, "should be meta message type");
            let mut slice = &bytes.iter().as_slice()[8..];
            let raw = RawMeta::read_inlined(&mut slice)
                .await
                .map_err(|err| RawError::from_string(format!("read raw meta error: {err:?}")))?;
            return Ok(raw);
        }
        unreachable!()
    }
}

#[derive(Debug)]
pub struct Meta(WsMessageBase);

#[async_trait::async_trait]
impl IsAsyncMeta for Meta {
    async fn as_raw_meta(&self) -> RawResult<RawMeta> {
        self.0.fetch_raw_meta().await
    }

    async fn as_json_meta(&self) -> RawResult<JsonMeta> {
        self.0.fetch_json_meta().await
    }
}

impl SyncOnAsync for Meta {}

#[derive(Debug)]
pub struct Data(WsMessageBase);

impl Data {
    pub async fn fetch_block(&self) -> RawResult<Option<RawBlock>> {
        self.0.fetch_raw_block().await
    }
}

impl Iterator for Data {
    type Item = RawResult<RawBlock>;

    fn next(&mut self) -> Option<Self::Item> {
        taos_query::block_in_place_or_global(self.fetch_block()).transpose()
    }
}

#[async_trait::async_trait]
impl IsAsyncData for Data {
    async fn as_raw_data(&self) -> RawResult<taos_query::common::RawData> {
        self.0.fetch_raw_meta().await
    }

    async fn fetch_raw_block(&self) -> RawResult<Option<RawBlock>> {
        self.fetch_block().await
    }
}

impl IsData for Data {
    fn as_raw_data(&self) -> RawResult<taos_query::common::RawData> {
        taos_query::block_in_place_or_global(self.0.fetch_raw_meta())
    }

    fn fetch_raw_block(&self) -> RawResult<Option<RawBlock>> {
        taos_query::block_in_place_or_global(self.fetch_block())
    }
}

pub enum WsMessageSet {
    Meta(Meta),
    Data(Data),
}

impl WsMessageSet {
    pub const fn message_type(&self) -> MessageType {
        match self {
            WsMessageSet::Meta(_) => MessageType::Meta,
            WsMessageSet::Data(_) => MessageType::Data,
        }
    }
}

impl Consumer {
    pub(crate) async fn poll_timeout(
        &self,
        timeout: Duration,
    ) -> RawResult<Option<(Offset, MessageSet<Meta, Data>)>> {
        tracing::trace!("poll_timeout: {timeout:?}");
        let sleep = tokio::time::sleep(timeout);
        tokio::pin!(sleep);
        tokio::select! {
            biased;
            message = self.poll(timeout) => {
                tracing::trace!("poll_timeout message: {message:?}");
                message
            }
            _ = &mut sleep, if !sleep.is_elapsed() => {
                tracing::trace!("poll_timeout timeout");
                Ok(None)
            }
        }
    }

    async fn poll(&self, timeout: Duration) -> RawResult<Option<(Offset, MessageSet<Meta, Data>)>> {
        #[inline(always)]
        fn now() -> u64 {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64
        }

        self.auto_commit().await;

        let permit = self
            .cache_sender
            .reserve()
            .await
            .expect("poll cache channel closed");

        let mut guard = self.cache_reader.lock().await;
        if !guard.is_empty() {
            if let Some(Some(data)) = guard.recv().await {
                tracing::trace!("poll data from cache, data: {data:?}");
                permit.send(None);
                return Ok(self.parse_data(data));
            }
        } else {
            let now = now();
            let last_poll = self.last_poll_time.load(Ordering::Relaxed);
            if now - last_poll < 60 * 1000 {
                tracing::trace!("poll data wait cache, now: {now:?}, last poll: {last_poll}");
                if let Some(Some(data)) = guard.recv().await {
                    tracing::trace!("poll data wait cache, data: {data:?}");
                    permit.send(None);
                    return Ok(self.parse_data(data));
                }
            }

            tracing::warn!("poll data lost: no data received from cache for over 60 seconds, possible data loss");
        }

        drop(guard);

        self.last_poll_time.store(now(), Ordering::Relaxed);

        let req = TmqSend::Poll {
            req_id: self.sender.req_id(),
            blocking_time: (timeout.as_millis() / 2) as _,
            message_id: self.message_id.load(Ordering::Relaxed),
        };

        let now = tokio::time::Instant::now();
        let data = self.sender.send_recv(req).await?;
        tracing::trace!(
            "poll received data: {data:?}, elapsed: {}ms",
            now.elapsed().as_millis()
        );
        Ok(self.parse_data(data))
    }

    async fn auto_commit(&self) {
        if !self.auto_commit {
            return;
        }

        if let Some(offset) = &self.auto_commit_offset.0 {
            let now = Instant::now();
            let last_commit = self.auto_commit_offset.1;
            let interval = Duration::from_millis(self.auto_commit_interval_ms.unwrap());
            if now - last_commit > interval {
                tracing::trace!("poll auto commit, commit offset: {offset:?}");
                if let Err(err) = AsAsyncConsumer::commit(self, offset.clone()).await {
                    tracing::error!("poll auto commit failed, err: {err:?}");
                } else {
                    // Safety: This code guarantees that there is no concurrent access to the `auto_commit_offset` field.
                    unsafe {
                        let ptr = self as *const Self as *mut Self;
                        let auto_commit_offset = &mut (*ptr).auto_commit_offset;
                        auto_commit_offset.0 = None;
                        auto_commit_offset.1 = now;
                    }
                }
            }
        }
    }

    fn parse_data(&self, data: TmqRecvData) -> Option<(Offset, MessageSet<Meta, Data>)> {
        if let TmqRecvData::Poll(TmqPoll {
            message_id,
            database,
            have_message,
            topic,
            vgroup_id,
            message_type,
            offset,
            timing,
        }) = data
        {
            if !have_message {
                return None;
            }

            let offset = Offset {
                message_id,
                database,
                topic,
                vgroup_id,
                offset,
                timing,
            };

            if self.auto_commit {
                tracing::trace!("poll auto commit, set offset: {offset:?}");

                // Safety: This code guarantees that there is no concurrent access to the `auto_commit_offset` field.
                unsafe {
                    let ptr = self as *const Self as *mut Self;
                    let auto_commit_offset = &mut (*ptr).auto_commit_offset;
                    auto_commit_offset.0 = Some(offset.clone());
                }
            }

            self.message_id.store(message_id, Ordering::Relaxed);

            let message = WsMessageBase::new(
                self.support_fetch_raw(),
                self.sender.clone(),
                message_id,
                self.tz,
            );

            return match message_type {
                MessageType::Meta => Some((offset, MessageSet::Meta(Meta(message)))),
                MessageType::Data => Some((offset, MessageSet::Data(Data(message)))),
                MessageType::MetaData => Some((
                    offset,
                    MessageSet::MetaData(
                        Meta(message),
                        Data(WsMessageBase::new(
                            self.support_fetch_raw(),
                            self.sender.clone(),
                            message_id,
                            self.tz,
                        )),
                    ),
                )),
                MessageType::Invalid => unreachable!(),
            };
        }

        unreachable!()
    }

    fn support_fetch_raw(&self) -> bool {
        self.support_fetch_raw.load(Ordering::Relaxed)
    }

    async fn topics(&self) -> Vec<String> {
        self.topics.read().await.clone()
    }

    async fn with_topics(&self, topics: Vec<String>) {
        *self.topics.write().await = topics;
    }
}

#[async_trait::async_trait]
impl AsAsyncConsumer for Consumer {
    type Offset = Offset;
    type Meta = Meta;
    type Data = Data;

    async fn subscribe<T: Into<String>, I: IntoIterator<Item = T> + Send>(
        &mut self,
        topics: I,
    ) -> RawResult<()> {
        let topics = topics.into_iter().map(Into::into).collect_vec();
        self.with_topics(topics.clone()).await;

        self.conn = self.builder.build_conn_request();
        let action = TmqSend::Subscribe {
            req_id: self.sender.req_id(),
            req: self.tmq_conf.clone().disable_auto_commit(),
            topics: topics.clone(),
            conn: self.conn.clone(),
        };
        let list_instances = match self.sender.send_recv(action).await {
            Ok(TmqRecvData::Subscribe { list_instances }) => list_instances,
            Ok(data) => {
                return Err(RawError::from_string(format!(
                    "unexpected subscribe response: {data:?}"
                )));
            }
            Err(err) => {
                tracing::error!("subscribe error: {err:?}");
                if self.tmq_conf.enable_batch_meta.is_none() {
                    return Err(err);
                }

                let code: i32 = err.code().into();
                if code & 0xFFFF == 0xFFFE {
                    // subscribe conf error -2.
                    let action = TmqSend::Subscribe {
                        req_id: self.sender.req_id(),
                        req: self
                            .tmq_conf
                            .clone()
                            .disable_batch_meta()
                            .disable_auto_commit(),
                        topics: topics.clone(),
                        conn: self.conn.clone(),
                    };
                    match self.sender.send_recv(action).await? {
                        TmqRecvData::Subscribe { list_instances } => list_instances,
                        data => {
                            return Err(RawError::from_string(format!(
                                "unexpected subscribe response: {data:?}"
                            )));
                        }
                    }
                } else {
                    return Err(err);
                }
            }
        };

        if self.builder.adapter_ha
            && self
                .builder
                .instances_fetched
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
        {
            if let Some(instances) = list_instances {
                self.builder.merge_instances(instances);
            }
        }

        if let Some(offset) = self.tmq_conf.offset_seek.as_deref() {
            let offsets = offset
                .split(',')
                .map(|s| {
                    s.split(':')
                        .map(|i| i.parse::<i64>().unwrap())
                        .collect_vec()
                })
                .collect_vec();

            let topic_name = &topics[0];

            for offset in offsets {
                let vgroup_id = offset[0] as i32;
                let offset = offset[1];
                tracing::trace!(
                    "topic {topic_name} seeking to offset {offset} for vgroup {vgroup_id}"
                );

                let action = TmqSend::Seek(OffsetSeekArgs {
                    req_id: self.sender.req_id(),
                    topic: topic_name.to_string(),
                    vgroup_id,
                    offset,
                });

                let _ = self
                    .sender
                    .send_recv(action)
                    .await
                    .unwrap_or(crate::consumer::messages::TmqRecvData::Seek { timing: 0 });
            }
        }

        Ok(())
    }

    async fn unsubscribe(self) {
        let req_id = self.sender.req_id();
        tracing::trace!("unsubscribe req_id:{} start", req_id);
        let action = TmqSend::Unsubscribe { req_id };
        if let Err(err) = self.sender.send_recv(action).await {
            tracing::warn!("unsubscribe error: {err:?}");
        }
        drop(self);
    }

    async fn recv_timeout(
        &self,
        timeout: taos_query::tmq::Timeout,
    ) -> RawResult<
        Option<(
            Self::Offset,
            taos_query::tmq::MessageSet<Self::Meta, Self::Data>,
        )>,
    > {
        match timeout {
            Timeout::Never | Timeout::None => self.poll_timeout(Duration::MAX).await,
            Timeout::Duration(timeout) => self.poll_timeout(timeout).await,
        }
    }

    async fn commit_all(&self) -> RawResult<()> {
        let has_data = { !self.cache_reader.lock().await.is_empty() };
        if has_data {
            return Err(RawError::from_string(
                "polling data is in queue, can't commit all",
            ));
        }

        let action = TmqSend::Commit(MessageArgs {
            req_id: self.sender.req_id(),
            message_id: 0,
        });
        let _ = self.sender.send_recv(action).await?;
        Ok(())
    }

    async fn commit(&self, offset: Self::Offset) -> RawResult<()> {
        let action = TmqSend::Commit(MessageArgs {
            req_id: self.sender.req_id(),
            message_id: offset.message_id,
        });
        let _ = self.sender.send_recv(action).await?;
        Ok(())
    }

    async fn commit_offset(
        &self,
        topic_name: &str,
        vgroup_id: VGroupId,
        offset: i64,
    ) -> RawResult<()> {
        let action = TmqSend::CommitOffset(OffsetSeekArgs {
            req_id: self.sender.req_id(),
            topic: topic_name.to_string(),
            vgroup_id,
            offset,
        });
        let _ = self.sender.send_recv(action).await?;
        Ok(())
    }

    async fn list_topics(&self) -> RawResult<Vec<String>> {
        Ok(self.topics().await)
    }

    async fn assignments(&self) -> Option<Vec<(String, Vec<Assignment>)>> {
        let topics = self.topics().await;
        tracing::trace!("topics: {topics:?}");
        let mut res = Vec::new();
        for topic in topics {
            let assignments = self.topic_assignment(&topic).await;
            res.push((topic, assignments));
        }
        Some(res)
    }

    async fn topic_assignment(&self, topic: &str) -> Vec<Assignment> {
        let action = TmqSend::Assignment(TopicAssignmentArgs {
            req_id: self.sender.req_id(),
            topic: topic.to_string(),
        });
        match self.sender.send_recv(action).await.ok() {
            Some(TmqRecvData::Assignment(TopicAssignment { assignment, timing })) => {
                tracing::trace!("assignment: {assignment:?}, timing: {timing:?}");
                assignment
            }
            _ => vec![],
        }
    }

    async fn offset_seek(
        &mut self,
        topic: &str,
        vgroup_id: VGroupId,
        offset: i64,
    ) -> RawResult<()> {
        let action = TmqSend::Seek(OffsetSeekArgs {
            req_id: self.sender.req_id(),
            topic: topic.to_string(),
            vgroup_id,
            offset,
        });
        let _ = self.sender.send_recv(action).await?;
        Ok(())
    }

    async fn committed(&self, topic: &str, vgroup_id: VGroupId) -> RawResult<i64> {
        let action = TmqSend::Committed(OffsetArgs {
            req_id: self.sender.req_id(),
            topic_vgroup_ids: vec![OffsetInnerArgs {
                topic: topic.to_string(),
                vgroup_id,
            }],
        });
        let data = self.sender.send_recv(action).await?;
        if let TmqRecvData::Committed { committed } = data {
            return Ok(committed[0]);
        }
        unreachable!()
    }

    async fn position(&self, topic: &str, vgroup_id: VGroupId) -> RawResult<i64> {
        let action = TmqSend::Position(OffsetArgs {
            req_id: self.sender.req_id(),
            topic_vgroup_ids: vec![OffsetInnerArgs {
                topic: topic.to_string(),
                vgroup_id,
            }],
        });
        let data = self.sender.send_recv(action).await?;
        if let TmqRecvData::Position { position } = data {
            return Ok(position[0]);
        }
        unreachable!()
    }

    fn default_timeout(&self) -> Timeout {
        self.timeout
    }
}

impl AsConsumer for Consumer {
    type Offset = Offset;
    type Meta = Meta;
    type Data = Data;

    fn subscribe<T: Into<String>, I: IntoIterator<Item = T> + Send>(
        &mut self,
        topics: I,
    ) -> RawResult<()> {
        taos_query::block_in_place_or_global(<Consumer as AsAsyncConsumer>::subscribe(self, topics))
    }

    fn recv_timeout(
        &self,
        timeout: Timeout,
    ) -> RawResult<Option<(Self::Offset, MessageSet<Self::Meta, Self::Data>)>> {
        taos_query::block_in_place_or_global(<Consumer as AsAsyncConsumer>::recv_timeout(
            self, timeout,
        ))
    }

    fn commit_all(&self) -> RawResult<()> {
        taos_query::block_in_place_or_global(<Consumer as AsAsyncConsumer>::commit_all(self))
    }

    fn commit(&self, offset: Self::Offset) -> RawResult<()> {
        taos_query::block_in_place_or_global(<Consumer as AsAsyncConsumer>::commit(self, offset))
    }

    fn commit_offset(&self, topic_name: &str, vgroup_id: VGroupId, offset: i64) -> RawResult<()> {
        taos_query::block_in_place_or_global(<Consumer as AsAsyncConsumer>::commit_offset(
            self, topic_name, vgroup_id, offset,
        ))
    }

    fn list_topics(&self) -> RawResult<Vec<String>> {
        taos_query::block_in_place_or_global(<Consumer as AsAsyncConsumer>::list_topics(self))
    }

    fn assignments(&self) -> Option<Vec<(String, Vec<Assignment>)>> {
        taos_query::block_in_place_or_global(<Consumer as AsAsyncConsumer>::assignments(self))
    }

    fn offset_seek(&mut self, topic: &str, vg_id: VGroupId, offset: i64) -> RawResult<()> {
        taos_query::block_in_place_or_global(<Consumer as AsAsyncConsumer>::offset_seek(
            self, topic, vg_id, offset,
        ))
    }

    fn committed(&self, topic: &str, vg_id: VGroupId) -> RawResult<i64> {
        taos_query::block_in_place_or_global(<Consumer as AsAsyncConsumer>::committed(
            self, topic, vg_id,
        ))
    }

    fn position(&self, topic: &str, vg_id: VGroupId) -> RawResult<i64> {
        taos_query::block_in_place_or_global(<Consumer as AsAsyncConsumer>::position(
            self, topic, vg_id,
        ))
    }

    fn unsubscribe(self) {
        taos_query::block_in_place_or_global(<Consumer as AsAsyncConsumer>::unsubscribe(self));
    }
}

#[derive(Debug)]
pub struct Consumer {
    conn: WsConnReq,
    builder: TaosBuilder,
    conn_id: u64,
    tmq_conf: TmqInit,
    sender: WsTmqSender,
    close_signal: watch::Sender<bool>,
    timeout: Timeout,
    topics: Arc<RwLock<Vec<String>>>,
    support_fetch_raw: Arc<AtomicBool>,
    auto_commit: bool,
    auto_commit_interval_ms: Option<u64>,
    auto_commit_offset: (Option<Offset>, Instant),
    message_id: AtomicU64,
    cache_sender: mpsc::Sender<Option<TmqRecvData>>,
    cache_reader: Mutex<mpsc::Receiver<Option<TmqRecvData>>>,
    last_poll_time: AtomicU64,
    tz: Option<Tz>,
}

impl Drop for Consumer {
    fn drop(&mut self) {
        tracing::trace!("dropping tmq connection, conn_id: {}", self.conn_id);
        let _ = self.close_signal.send(true);
    }
}

#[derive(Debug, Clone)]
pub struct Offset {
    message_id: MessageId,
    database: String,
    topic: String,
    vgroup_id: i32,
    offset: i64,
    timing: i64,
}

impl IsOffset for Offset {
    fn database(&self) -> &str {
        &self.database
    }

    fn topic(&self) -> &str {
        &self.topic
    }

    fn vgroup_id(&self) -> i32 {
        self.vgroup_id
    }

    fn offset(&self) -> i64 {
        self.offset
    }

    fn timing(&self) -> i64 {
        self.timing
    }
}

#[derive(Debug, Error)]
pub enum WsTmqError {
    #[error("{0}")]
    Dsn(#[from] DsnError),
    #[error("{0}")]
    FetchError(#[from] oneshot::error::RecvError),
    #[error("{0}")]
    Send2Error(#[from] mpsc::error::SendError<Message>),
    #[error(transparent)]
    SendTimeoutError(#[from] mpsc::error::SendTimeoutError<Message>),
    #[error("{0}")]
    DeError(#[from] DeError),
    #[error("Deserialize json error: {0}")]
    JsonError(#[from] serde_json::Error),
    #[error("{0}")]
    WsError(#[from] WsError),
    #[error("{0}")]
    TaosError(#[from] RawError),
    #[error("Receive timeout in {0}")]
    QueryTimeout(String),
    #[error("channel closed")]
    ChannelClosedError,
    #[error("{0}")]
    WsSendElapsed(#[from] tokio::time::error::Elapsed),
    #[error("{0}")]
    FlumeSendError(#[from] flume::SendError<WsMessage>),
}

unsafe impl Send for WsTmqError {}
unsafe impl Sync for WsTmqError {}

impl WsTmqError {
    pub const fn errno(&self) -> Code {
        match self {
            WsTmqError::TaosError(err) => err.code(),
            WsTmqError::WsError(_) => WS_ERROR_NO::WEBSOCKET_DISCONNECTED.as_code(),
            _ => Code::FAILED,
        }
    }

    pub fn errstr(&self) -> String {
        match self {
            WsTmqError::TaosError(error) => error.message(),
            _ => format!("{self}"),
        }
    }
}

impl From<WsTmqError> for RawError {
    fn from(value: WsTmqError) -> Self {
        match value {
            WsTmqError::TaosError(error) => error,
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

#[cfg(test)]
mod tests;

#[cfg(feature = "rustls-ring-crypto-provider")]
#[cfg(test)]
mod cloud_tests;

mod builder;
