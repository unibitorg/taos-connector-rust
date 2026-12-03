use std::fmt::Debug;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use itertools::Itertools;
use taos_query::common::RawMeta;
use taos_query::prelude::{RawError, RawResult};
use taos_query::tmq::{
    AsAsyncConsumer, AsConsumer, Assignment, AsyncOnSync, IsAsyncData, IsData, IsMeta, IsOffset,
    MessageSet, Timeout, Timing, VGroupId,
};
use taos_query::util::Edition;
use taos_query::{Dsn, IntoDsn, RawBlock};
use tokio::sync::oneshot;
use tokio::{self, time};
use tracing::instrument;

use crate::raw::{ApiEntry, RawRes};
use crate::types::tmq_res_t;
use crate::TaosBuilder;

mod raw;

use raw::RawTmq;

use self::raw::{Conf, Topics};

#[derive(Debug)]
pub struct TmqBuilder {
    dsn: Dsn,
    builder: TaosBuilder,
    lib: Arc<ApiEntry>,
    conf: Conf,
    timeout: Timeout,
}

unsafe impl Send for TmqBuilder {}
unsafe impl Sync for TmqBuilder {}

impl TmqBuilder {
    fn from_dsn_inner<D: IntoDsn>(dsn: D) -> RawResult<Self> {
        use taos_query::TBuilder;

        let mut dsn = dsn
            .into_dsn()
            .map_err(|e| RawError::from_string(format!("Parse dsn error: {e}")))?;

        let lib = if let Some(path) = dsn.params.remove("libraryPath") {
            ApiEntry::dlopen(path).map_err(taos_query::RawError::any)?
        } else {
            ApiEntry::open_default().map_err(taos_query::RawError::any)?
        };

        let token = dsn
            .remove("td.connect.token")
            .or_else(|| dsn.remove("bearerToken"))
            .or_else(|| dsn.remove("bearer_token"));
        if let Some(token) = token {
            dsn.set("td.connect.token".to_string(), token.clone());
            dsn.set("bearerToken".to_string(), token.clone());
            dsn.set("bearer_token".to_string(), token);
        }

        let conf = Conf::from_dsn(&dsn, lib.tmq.unwrap().conf_api)?;
        let timeout = if let Some(timeout) = dsn.params.remove("timeout") {
            Timeout::from_str(&timeout).map_err(RawError::from_any)?
        } else {
            Timeout::from_millis(500)
        };

        Ok(Self {
            builder: TaosBuilder::from_dsn(&dsn).map_err(RawError::from_any)?,
            dsn,
            lib: Arc::new(lib),
            conf,
            timeout,
        })
    }
}

impl taos_query::TBuilder for TmqBuilder {
    type Target = Consumer;

    fn available_params() -> &'static [&'static str] {
        &[
            "group.id",
            "client.id",
            "timeout",
            "enable.auto.commit",
            "bearerToken",
            "bearer_token",
            "td.connect.token",
        ]
    }

    fn from_dsn<D: IntoDsn>(dsn: D) -> RawResult<Self> {
        Self::from_dsn_inner(dsn)
    }

    fn client_version() -> &'static str {
        ""
    }

    fn ping(&self, _: &mut Self::Target) -> RawResult<()> {
        self.build().map(|_| ())
    }

    fn ready(&self) -> bool {
        true
    }

    fn build(&self) -> RawResult<Self::Target> {
        let ptr = self.conf.build()?;
        let tmq = RawTmq::new(
            self.lib.clone(),
            Arc::new(self.lib.tmq.unwrap()),
            ptr,
            self.timeout.as_raw_timeout(),
        );
        Ok(Consumer {
            tmq,
            timeout: self.timeout,
            dsn: self.dsn.clone(),
        })
    }

    fn server_version(&self) -> RawResult<&str> {
        self.builder.server_version().map_err(RawError::from_any)
    }

    fn get_edition(&self) -> RawResult<taos_query::util::Edition> {
        let taos = self.builder.inner_connection()?;
        use taos_query::prelude::sync::Queryable;
        let grant: RawResult<Option<(String, bool)>> = Queryable::query_one(
            taos,
            "select version, (expire_time < now) as valid from information_schema.ins_cluster",
        );

        let edition = if let Ok(Some((edition, expired))) = grant {
            Edition::new(edition, expired)
        } else {
            let grant: RawResult<Option<(String, (), String)>> =
                Queryable::query_one(taos, "show grants");

            if let Ok(Some((edition, _, expired))) = grant {
                Edition::new(
                    edition.trim(),
                    expired.trim() == "false" || expired.trim() == "unlimited",
                )
            } else {
                tracing::warn!("Can't check enterprise edition with either \"show cluster\" or \"show grants\"");
                Edition::new("unknown", true)
            }
        };
        Ok(edition)
    }
}

#[async_trait::async_trait]
impl taos_query::AsyncTBuilder for TmqBuilder {
    type Target = Consumer;

    fn from_dsn<D: IntoDsn>(dsn: D) -> RawResult<Self> {
        Self::from_dsn_inner(dsn)
    }

    fn client_version() -> &'static str {
        ""
    }

    async fn ping(&self, _: &mut Self::Target) -> RawResult<()> {
        self.build().await.map(|_| ())
    }

    async fn ready(&self) -> bool {
        true
    }

    async fn build(&self) -> RawResult<Self::Target> {
        let ptr = self.conf.build()?;
        let tmq = RawTmq::new(
            self.lib.clone(),
            Arc::new(self.lib.tmq.unwrap()),
            ptr,
            self.timeout.as_raw_timeout(),
        );
        Ok(Consumer {
            tmq,
            timeout: self.timeout,
            dsn: self.dsn.clone(),
        })
    }

    async fn server_version(&self) -> RawResult<&str> {
        self.builder
            .server_version()
            .await
            .map_err(RawError::from_any)
    }

    async fn get_edition(&self) -> RawResult<taos_query::util::Edition> {
        let taos = self.builder.inner_connection()?;
        use taos_query::prelude::AsyncQueryable;

        // the latest version of 3.x should work
        let grant: RawResult<Option<(String, bool)>> = time::timeout(
            Duration::from_secs(60),
            AsyncQueryable::query_one(
                taos,
                "select version, (expire_time < now) as valid from information_schema.ins_cluster",
            ),
        )
        .await
        .context("Check cluster edition timeout")?;

        let edition = if let Ok(Some((edition, expired))) = grant {
            Edition::new(edition, expired)
        } else {
            let grant: RawResult<Option<(String, (), String)>> = time::timeout(
                Duration::from_secs(60),
                AsyncQueryable::query_one(taos, "show grants"),
            )
            .await
            .context("Check legacy grants timeout")?;

            if let Ok(Some((edition, _, expired))) = grant {
                Edition::new(
                    edition.trim(),
                    expired.trim() == "false" || expired.trim() == "unlimited",
                )
            } else {
                tracing::warn!("Can't check enterprise edition with either \"show cluster\" or \"show grants\"");
                Edition::new("unknown", true)
            }
        };
        Ok(edition)
    }
}

/// Consumer offset.
///
/// When offset is dropped, the message is destroyed.
pub struct Offset(RawRes);

unsafe impl Send for Offset {}
unsafe impl Sync for Offset {}

impl Debug for Offset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Offset")
            .field("ptr", &self.0)
            .field("topic", &self.topic())
            .field("vgroup_id", &self.vgroup_id())
            .field("database", &self.database())
            .finish()
    }
}

impl IsOffset for Offset {
    fn database(&self) -> &str {
        self.0
            .tmq_db_name()
            .expect("a message should belong to a database")
    }

    fn topic(&self) -> &str {
        self.0
            .tmq_topic_name()
            .expect("a message should belong to a topic")
    }

    fn vgroup_id(&self) -> VGroupId {
        self.0
            .tmq_vgroup_id()
            .expect("a message should belong to a vgroup")
    }

    #[doc(hidden)]
    fn offset(&self) -> taos_query::tmq::Offset {
        todo!()
    }

    #[doc(hidden)]
    fn timing(&self) -> Timing {
        todo!()
    }
}

impl Drop for Offset {
    fn drop(&mut self) {
        self.0.free_result();
    }
}

#[derive(Debug)]
pub struct Consumer {
    tmq: RawTmq,
    timeout: Timeout,
    dsn: Dsn,
}

unsafe impl Send for Consumer {}
unsafe impl Sync for Consumer {}

pub struct Messages {
    tmq: RawTmq,
    timeout: Option<Duration>,
}

impl Iterator for Messages {
    type Item = RawResult<(Offset, MessageSet<Meta, Data>)>;

    fn next(&mut self) -> Option<Self::Item> {
        let timeout = self.timeout.map_or(-1, |t| t.as_millis() as _);
        match self.tmq.poll_timeout(timeout) {
            Ok(Some(raw)) => Some(Ok((Offset(raw.clone()), MessageSet::from(raw)))),
            Ok(None) => None,
            Err(err) => Some(Err(err)),
        }
    }
}

#[derive(Debug)]
pub struct Meta {
    res: RawRes,
}

impl AsyncOnSync for Meta {}

impl IsMeta for Meta {
    fn as_raw_meta(&self) -> RawResult<RawMeta> {
        self.res.tmq_get_raw()
    }

    fn as_json_meta(&self) -> RawResult<taos_query::common::JsonMeta> {
        self.res.tmq_get_json_meta()
    }
}

impl Meta {
    fn new(res: RawRes) -> Self {
        Self { res }
    }

    #[cfg(test)]
    pub fn to_json(&self) -> serde_json::Value {
        self.res
            .tmq_get_json_meta()
            .ok()
            .and_then(|v| serde_json::to_value(v).ok())
            .unwrap_or_else(|| serde_json::Value::Null)
    }
}

#[derive(Debug)]
pub struct Data {
    raw: RawRes,
}

impl Data {
    fn new(raw: RawRes) -> Self {
        Self { raw }
    }
}

#[async_trait::async_trait]
impl IsAsyncData for Data {
    async fn as_raw_data(&self) -> RawResult<taos_query::common::RawData> {
        self.raw.tmq_get_raw()
    }

    async fn fetch_raw_block(&self) -> RawResult<Option<RawBlock>> {
        Ok(self.raw.fetch_raw_message())
    }
}

impl IsData for Data {
    fn as_raw_data(&self) -> RawResult<taos_query::common::RawData> {
        self.raw.tmq_get_raw()
    }

    fn fetch_raw_block(&self) -> RawResult<Option<RawBlock>> {
        Ok(self.raw.fetch_raw_message())
    }
}

impl From<RawRes> for MessageSet<Meta, Data> {
    fn from(raw: RawRes) -> Self {
        match raw.tmq_message_type() {
            tmq_res_t::TMQ_RES_INVALID => unreachable!(),
            tmq_res_t::TMQ_RES_DATA => Self::Data(Data::new(raw)),
            tmq_res_t::TMQ_RES_TABLE_META => Self::Meta(Meta::new(raw)),
            // tmq_res_t::TMQ_RES_METADATA => Self::MetaData(Meta::new(raw.clone()), Data::new(raw)),
            // TODO: New variant RAWDATA since 3.3.6.0
            _ => Self::MetaData(Meta::new(raw.clone()), Data::new(raw)),
        }
    }
}

impl Iterator for Data {
    type Item = RawResult<RawBlock>;

    fn next(&mut self) -> Option<Self::Item> {
        self.raw.fetch_raw_message().map(Ok)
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
        let topics = topics.into_iter().map(|item| item.into()).collect_vec();
        let topics = Topics::from_topics(self.tmq.tmq().list_api, topics)?;
        self.tmq.subscribe(&topics)
    }

    fn recv_timeout(
        &self,
        timeout: taos_query::tmq::Timeout,
    ) -> RawResult<
        Option<(
            Self::Offset,
            taos_query::tmq::MessageSet<Self::Meta, Self::Data>,
        )>,
    > {
        Ok(self.tmq.poll_timeout(timeout.as_raw_timeout())?.map(|raw| {
            (
                Offset(raw.clone()),
                match raw.tmq_message_type() {
                    tmq_res_t::TMQ_RES_INVALID => unreachable!(),
                    tmq_res_t::TMQ_RES_DATA => taos_query::tmq::MessageSet::Data(Data::new(raw)),
                    tmq_res_t::TMQ_RES_TABLE_META => {
                        taos_query::tmq::MessageSet::Meta(Meta::new(raw))
                    }
                    // tmq_res_t::TMQ_RES_METADATA => taos_query::tmq::MessageSet::MetaData(
                    //     Meta::new(raw.clone()),
                    //     Data::new(raw),
                    // ),
                    // TODO: New variant RAWDATA since 3.3.6.0
                    _ => taos_query::tmq::MessageSet::MetaData(
                        Meta::new(raw.clone()),
                        Data::new(raw),
                    ),
                },
            )
        }))
    }

    fn commit(&self, offset: Self::Offset) -> RawResult<()> {
        self.tmq.commit_sync(offset.0.clone()).map(|_| ())
    }

    #[doc(hidden)]
    fn commit_all(&self) -> RawResult<()> {
        todo!()
    }

    fn commit_offset(&self, topic_name: &str, vgroup_id: VGroupId, offset: i64) -> RawResult<()> {
        self.tmq.commit_offset_sync(topic_name, vgroup_id, offset)
    }

    fn list_topics(&self) -> RawResult<Vec<String>> {
        let topics = self.tmq.subscription();
        let topics = topics.to_strings();
        Ok(topics)
    }

    fn assignments(&self) -> Option<Vec<(String, Vec<Assignment>)>> {
        let topics = self.tmq.subscription();
        let topics = topics.to_strings();
        let ret = topics
            .into_iter()
            .map(|topic| {
                let assignments = self.tmq.get_topic_assignment(&topic);
                (topic, assignments)
            })
            .collect();
        Some(ret)
    }

    fn offset_seek(&mut self, topic: &str, vg_id: VGroupId, offset: i64) -> RawResult<()> {
        self.tmq.offset_seek(topic, vg_id, offset)
    }

    fn committed(&self, topic: &str, vg_id: VGroupId) -> RawResult<i64> {
        self.tmq.committed(topic, vg_id)
    }

    fn position(&self, topic: &str, vg_id: VGroupId) -> RawResult<i64> {
        self.tmq.position(topic, vg_id)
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
        let topics = Topics::from_topics(
            self.tmq.tmq().list_api,
            topics.into_iter().map(|s| s.into()),
        )?;
        let r = self.tmq.subscribe(&topics);

        if let Some(offset) = self.dsn.get("offset") {
            let offsets = offset
                .split(',')
                .map(|s| {
                    s.split(':')
                        .map(|i| i.parse::<i64>().unwrap())
                        .collect_vec()
                })
                .collect_vec();
            let topic_name = &self.tmq.subscription().to_strings()[0];
            for offset in offsets {
                let vgroup_id = offset[0];
                let offset = offset[1];
                tracing::trace!(
                    "topic {} seeking to offset {} for vgroup {}",
                    &topic_name,
                    offset,
                    vgroup_id
                );
                let _ = self.tmq.offset_seek(topic_name, vgroup_id as i32, offset);
            }
        }

        self.tmq.spawn_thread();

        r
    }

    #[instrument(skip_all)]
    async fn recv_timeout(
        &self,
        timeout: taos_query::tmq::Timeout,
    ) -> RawResult<
        Option<(
            Self::Offset,
            taos_query::tmq::MessageSet<Self::Meta, Self::Data>,
        )>,
    > {
        let recv_fut = async move {
            let (tx, rx) = oneshot::channel();
            self.tmq
                .sender()
                .send_async(tx)
                .await
                .map_err(RawError::from_any)?;
            let res = rx.await;
            let raw = res.map_err(RawError::from_any)??.map(|raw| {
                (
                    Offset(raw.clone()),
                    match raw.tmq_message_type() {
                        tmq_res_t::TMQ_RES_INVALID => unreachable!(),
                        tmq_res_t::TMQ_RES_DATA => MessageSet::Data(Data::new(raw)),
                        tmq_res_t::TMQ_RES_TABLE_META => MessageSet::Meta(Meta::new(raw)),
                        // TODO: new variant RAWDATA since 3.3.6.0
                        _ => MessageSet::MetaData(Meta::new(raw.clone()), Data::new(raw)),
                    },
                )
            });
            Ok(raw)
        };

        let now = time::Instant::now();

        let duration = match timeout {
            Timeout::Duration(duration) => duration,
            _ => Duration::MAX,
        };
        let sleep = tokio::time::sleep(duration);
        tokio::pin!(sleep);

        tracing::trace!("Waiting for next message");

        let res = tokio::select! {
            _ = &mut sleep, if !sleep.is_elapsed() => {
                tracing::trace!("sleep is elapsed");
                Ok(None)
            }
            res = recv_fut => res,
        };

        let elapsed = now.elapsed();
        match res {
            Ok(res) => {
                tracing::trace!(
                    consumer.recv.elapsed.ms = elapsed.as_millis(),
                    "Got a new message"
                );
                Ok(res)
            }
            Err(err) => {
                tracing::warn!(
                    consumer.recv.elapsed.ms = elapsed.as_millis(),
                    "Polling message error: {err:?}"
                );
                Err(err)
            }
        }
    }

    async fn commit(&self, offset: Self::Offset) -> RawResult<()> {
        self.tmq.commit(offset.0.clone()).await.map(|_| ())
    }

    #[doc(hidden)]
    async fn commit_all(&self) -> RawResult<()> {
        todo!()
    }

    async fn commit_offset(
        &self,
        topic_name: &str,
        vgroup_id: VGroupId,
        offset: i64,
    ) -> RawResult<()> {
        self.tmq
            .commit_offset_async(topic_name, vgroup_id, offset)
            .await
            .map(|_| ())
    }

    fn default_timeout(&self) -> Timeout {
        self.timeout
    }

    async fn list_topics(&self) -> RawResult<Vec<String>> {
        let topics = self.tmq.subscription();
        let topics = topics.to_strings();
        Ok(topics)
    }

    async fn assignments(&self) -> Option<Vec<(String, Vec<Assignment>)>> {
        let topics = self.tmq.subscription();
        let topics = topics.to_strings();
        let ret: Vec<(String, Vec<Assignment>)> = topics
            .into_iter()
            .map(|topic| {
                let assignments = self.tmq.get_topic_assignment(&topic);
                (topic, assignments)
            })
            .collect();
        Some(ret)
    }

    async fn topic_assignment(&self, topic: &str) -> Vec<Assignment> {
        self.tmq.get_topic_assignment(topic)
    }

    async fn offset_seek(
        &mut self,
        topic: &str,
        vgroup_id: VGroupId,
        offset: i64,
    ) -> RawResult<()> {
        self.tmq.offset_seek(topic, vgroup_id, offset)
    }

    async fn committed(&self, topic: &str, vgroup_id: VGroupId) -> RawResult<i64> {
        self.tmq.committed(topic, vgroup_id)
    }

    async fn position(&self, topic: &str, vgroup_id: VGroupId) -> RawResult<i64> {
        self.tmq.position(topic, vgroup_id)
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod async_tests;
