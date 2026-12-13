use taos_query::{
    prelude::{AsAsyncConsumer, RawMeta, Timeout},
    tmq::{Assignment, VGroupId},
    RawBlock, RawResult,
};

#[derive(Debug)]
enum TmqBuilderInner {
    Native(crate::sys::TmqBuilder),
    Ws(taos_ws::consumer::TmqBuilder),
}

#[derive(Debug)]
enum ConsumerInner {
    Native(crate::sys::Consumer),
    Ws(taos_ws::consumer::Consumer),
}

#[derive(Debug)]
enum OffsetInner {
    Native(crate::sys::tmq::Offset),
    Ws(taos_ws::consumer::Offset),
}

#[derive(Debug)]
enum MetaInner {
    Native(crate::sys::tmq::Meta),
    Ws(taos_ws::consumer::Meta),
}

#[derive(Debug)]
enum DataInner {
    Native(crate::sys::tmq::Data),
    Ws(taos_ws::consumer::Data),
}

#[derive(Debug)]
pub struct Offset(OffsetInner);

#[derive(Debug)]
pub struct Meta(MetaInner);

#[derive(Debug)]
pub struct Data(DataInner);

pub type MessageSet<Meta, Data> = taos_query::tmq::MessageSet<Meta, Data>;

#[derive(Debug)]
pub struct TmqBuilder(TmqBuilderInner);

#[derive(Debug)]
pub struct Consumer(ConsumerInner);

impl taos_query::TBuilder for TmqBuilder {
    type Target = Consumer;

    fn available_params() -> &'static [&'static str] {
        &[]
    }

    fn from_dsn<D: taos_query::IntoDsn>(dsn: D) -> RawResult<Self> {
        let dsn = dsn.into_dsn()?;
        // dbg!(&dsn);
        match (dsn.driver.as_str(), dsn.protocol.as_deref()) {
            ("ws" | "wss" | "http" | "https" | "taosws", _) => Ok(Self(TmqBuilderInner::Ws(
                taos_ws::consumer::TmqBuilder::from_dsn(dsn)?,
            ))),
            ("taos" | "tmq", None) => Ok(Self(TmqBuilderInner::Native(
                crate::sys::TmqBuilder::from_dsn(dsn)?,
            ))),
            ("taos" | "tmq", Some("ws" | "wss" | "http" | "https")) => Ok(Self(
                TmqBuilderInner::Ws(taos_ws::consumer::TmqBuilder::from_dsn(dsn)?),
            )),
            (driver, _) => Err(taos_query::DsnError::InvalidDriver(driver.to_string()).into()),
        }
    }

    fn client_version() -> &'static str {
        ""
    }

    fn ping(&self, conn: &mut Self::Target) -> RawResult<()> {
        match &self.0 {
            TmqBuilderInner::Native(b) => match &mut conn.0 {
                ConsumerInner::Native(taos) => Ok(b.ping(taos)?),
                _ => unreachable!(),
            },
            TmqBuilderInner::Ws(b) => match &mut conn.0 {
                ConsumerInner::Ws(taos) => Ok(b.ping(taos)?),
                _ => unreachable!(),
            },
        }
    }

    fn ready(&self) -> bool {
        match &self.0 {
            TmqBuilderInner::Native(b) => b.ready(),
            TmqBuilderInner::Ws(b) => b.ready(),
        }
    }

    fn build(&self) -> RawResult<Self::Target> {
        match &self.0 {
            TmqBuilderInner::Native(b) => Ok(Consumer(ConsumerInner::Native(b.build()?))),
            TmqBuilderInner::Ws(b) => Ok(Consumer(ConsumerInner::Ws(b.build()?))),
        }
    }

    fn server_version(&self) -> RawResult<&str> {
        todo!()
    }

    fn is_enterprise_edition(&self) -> RawResult<bool> {
        todo!()
    }

    fn get_edition(&self) -> RawResult<taos_query::util::Edition> {
        match &self.0 {
            TmqBuilderInner::Native(b) => Ok(b.get_edition()?),
            TmqBuilderInner::Ws(b) => Ok(b.get_edition()?),
        }
    }
}

#[async_trait::async_trait]
impl taos_query::AsyncTBuilder for TmqBuilder {
    type Target = Consumer;

    fn from_dsn<D: taos_query::IntoDsn>(dsn: D) -> RawResult<Self> {
        let dsn = dsn.into_dsn()?;
        // dbg!(&dsn);
        match (dsn.driver.as_str(), dsn.protocol.as_deref()) {
            ("ws" | "wss" | "http" | "https" | "taosws", _) => Ok(Self(TmqBuilderInner::Ws(
                taos_ws::consumer::TmqBuilder::from_dsn(dsn)?,
            ))),
            ("taos" | "tmq", None) => Ok(Self(TmqBuilderInner::Native(
                crate::sys::TmqBuilder::from_dsn(dsn)?,
            ))),
            ("taos" | "tmq", Some("ws" | "wss" | "http" | "https")) => Ok(Self(
                TmqBuilderInner::Ws(taos_ws::consumer::TmqBuilder::from_dsn(dsn)?),
            )),
            (driver, _) => Err(taos_query::DsnError::InvalidDriver(driver.to_string()).into()),
        }
    }

    fn client_version() -> &'static str {
        ""
    }

    async fn ping(&self, conn: &mut Self::Target) -> RawResult<()> {
        match &self.0 {
            TmqBuilderInner::Native(b) => match &mut conn.0 {
                ConsumerInner::Native(taos) => Ok(b.ping(taos).await?),
                _ => unreachable!(),
            },
            TmqBuilderInner::Ws(b) => match &mut conn.0 {
                ConsumerInner::Ws(taos) => Ok(b.ping(taos).await?),
                _ => unreachable!(),
            },
        }
    }

    async fn ready(&self) -> bool {
        match &self.0 {
            TmqBuilderInner::Native(b) => b.ready().await,
            TmqBuilderInner::Ws(b) => b.ready().await,
        }
    }

    async fn build(&self) -> RawResult<Self::Target> {
        match &self.0 {
            TmqBuilderInner::Native(b) => Ok(Consumer(ConsumerInner::Native(b.build().await?))),
            TmqBuilderInner::Ws(b) => Ok(Consumer(ConsumerInner::Ws(b.build().await?))),
        }
    }

    async fn server_version(&self) -> RawResult<&str> {
        match &self.0 {
            TmqBuilderInner::Native(b) => Ok(b.server_version().await?),
            TmqBuilderInner::Ws(b) => Ok(b.server_version().await?),
        }
    }

    async fn is_enterprise_edition(&self) -> RawResult<bool> {
        match &self.0 {
            TmqBuilderInner::Native(b) => Ok(b.is_enterprise_edition().await?),
            TmqBuilderInner::Ws(b) => Ok(b.is_enterprise_edition().await?),
        }
    }

    async fn get_edition(&self) -> RawResult<taos_query::util::Edition> {
        match &self.0 {
            TmqBuilderInner::Native(b) => Ok(b.get_edition().await?),
            TmqBuilderInner::Ws(b) => Ok(b.get_edition().await?),
        }
    }
}

impl taos_query::tmq::IsOffset for Offset {
    fn database(&self) -> &str {
        match &self.0 {
            OffsetInner::Native(offset) => {
                <crate::sys::tmq::Offset as taos_query::tmq::IsOffset>::database(offset)
            }
            OffsetInner::Ws(offset) => {
                <taos_ws::consumer::Offset as taos_query::tmq::IsOffset>::database(offset)
            }
        }
    }

    fn topic(&self) -> &str {
        match &self.0 {
            OffsetInner::Native(offset) => {
                <crate::sys::tmq::Offset as taos_query::tmq::IsOffset>::topic(offset)
            }
            OffsetInner::Ws(offset) => {
                <taos_ws::consumer::Offset as taos_query::tmq::IsOffset>::topic(offset)
            }
        }
    }

    fn vgroup_id(&self) -> taos_query::tmq::VGroupId {
        match &self.0 {
            OffsetInner::Native(offset) => {
                <crate::sys::tmq::Offset as taos_query::tmq::IsOffset>::vgroup_id(offset)
            }
            OffsetInner::Ws(offset) => {
                <taos_ws::consumer::Offset as taos_query::tmq::IsOffset>::vgroup_id(offset)
            }
        }
    }
}

#[async_trait::async_trait]
impl taos_query::tmq::IsAsyncMeta for Meta {
    async fn as_raw_meta(&self) -> RawResult<RawMeta> {
        match &self.0 {
            MetaInner::Native(data) => {
                <crate::sys::tmq::Meta as taos_query::tmq::IsAsyncMeta>::as_raw_meta(data)
                    .await
                    .map_err(Into::into)
            }
            MetaInner::Ws(data) => {
                <taos_ws::consumer::Meta as taos_query::tmq::IsAsyncMeta>::as_raw_meta(data)
                    .await
                    .map_err(Into::into)
            }
        }
    }

    async fn as_json_meta(&self) -> RawResult<taos_query::common::JsonMeta> {
        match &self.0 {
            MetaInner::Native(data) => {
                <crate::sys::tmq::Meta as taos_query::tmq::IsAsyncMeta>::as_json_meta(data)
                    .await
                    .map_err(Into::into)
            }
            MetaInner::Ws(data) => {
                <taos_ws::consumer::Meta as taos_query::tmq::IsAsyncMeta>::as_json_meta(data)
                    .await
                    .map_err(Into::into)
            }
        }
    }
}

#[async_trait::async_trait]
impl taos_query::tmq::IsAsyncData for Data {
    async fn as_raw_data(&self) -> RawResult<taos_query::common::RawData> {
        match &self.0 {
            DataInner::Native(data) => {
                <crate::sys::tmq::Data as taos_query::tmq::IsAsyncData>::as_raw_data(data)
                    .await
                    .map_err(Into::into)
            }
            DataInner::Ws(data) => {
                <taos_ws::consumer::Data as taos_query::tmq::IsAsyncData>::as_raw_data(data)
                    .await
                    .map_err(Into::into)
            }
        }
    }

    async fn fetch_raw_block(&self) -> RawResult<Option<taos_query::RawBlock>> {
        match &self.0 {
            DataInner::Native(data) => {
                <crate::sys::tmq::Data as taos_query::tmq::IsAsyncData>::fetch_raw_block(data)
                    .await
                    .map_err(Into::into)
            }
            DataInner::Ws(data) => {
                <taos_ws::consumer::Data as taos_query::tmq::IsAsyncData>::fetch_raw_block(data)
                    .await
                    .map_err(Into::into)
            }
        }
    }
}

#[async_trait::async_trait]
impl AsAsyncConsumer for Consumer {
    type Offset = Offset;

    type Meta = Meta;

    type Data = Data;

    fn default_timeout(&self) -> Timeout {
        match &self.0 {
            ConsumerInner::Native(c) => {
                <crate::sys::Consumer as AsAsyncConsumer>::default_timeout(c)
            }
            ConsumerInner::Ws(c) => {
                <taos_ws::consumer::Consumer as AsAsyncConsumer>::default_timeout(c)
            }
        }
    }

    async fn subscribe<T: Into<String>, I: IntoIterator<Item = T> + Send>(
        &mut self,
        topics: I,
    ) -> RawResult<()> {
        match &mut self.0 {
            ConsumerInner::Native(c) => {
                <crate::sys::Consumer as AsAsyncConsumer>::subscribe(c, topics)
                    .await
                    .map_err(Into::into)
            }
            ConsumerInner::Ws(c) => {
                <taos_ws::consumer::Consumer as AsAsyncConsumer>::subscribe(c, topics)
                    .await
                    .map_err(Into::into)
            }
        }
    }

    async fn unsubscribe(self) {
        match self.0 {
            ConsumerInner::Native(c) => {
                <crate::sys::Consumer as AsAsyncConsumer>::unsubscribe(c).await
            }
            ConsumerInner::Ws(c) => {
                <taos_ws::consumer::Consumer as AsAsyncConsumer>::unsubscribe(c).await
            }
        }
    }

    async fn recv_timeout(
        &self,
        timeout: Timeout,
    ) -> RawResult<Option<(Self::Offset, MessageSet<Self::Meta, Self::Data>)>> {
        match &self.0 {
            ConsumerInner::Native(c) => {
                <crate::sys::Consumer as AsAsyncConsumer>::recv_timeout(c, timeout)
                    .await
                    .map_err(Into::into)
                    .map(|msg| {
                        msg.map(|(offset, msg)| {
                            (
                                Offset(OffsetInner::Native(offset)),
                                match msg {
                                    MessageSet::Meta(meta) => {
                                        MessageSet::Meta(Meta(MetaInner::Native(meta)))
                                    }
                                    MessageSet::Data(data) => {
                                        MessageSet::Data(Data(DataInner::Native(data)))
                                    }
                                    MessageSet::MetaData(meta, data) => MessageSet::MetaData(
                                        Meta(MetaInner::Native(meta)),
                                        Data(DataInner::Native(data)),
                                    ),
                                },
                            )
                        })
                    })
            }
            ConsumerInner::Ws(c) => {
                <taos_ws::consumer::Consumer as AsAsyncConsumer>::recv_timeout(c, timeout)
                    .await
                    .map_err(Into::into)
                    .map(|msg| {
                        msg.map(|(offset, msg)| {
                            (
                                Offset(OffsetInner::Ws(offset)),
                                match msg {
                                    taos_query::tmq::MessageSet::Meta(meta) => {
                                        MessageSet::Meta(Meta(MetaInner::Ws(meta)))
                                    }
                                    taos_query::tmq::MessageSet::Data(data) => {
                                        MessageSet::Data(Data(DataInner::Ws(data)))
                                    }
                                    taos_query::tmq::MessageSet::MetaData(meta, data) => {
                                        MessageSet::MetaData(
                                            Meta(MetaInner::Ws(meta)),
                                            Data(DataInner::Ws(data)),
                                        )
                                    }
                                },
                            )
                        })
                    })
            }
        }
    }

    async fn commit(&self, offset: Self::Offset) -> RawResult<()> {
        match &self.0 {
            ConsumerInner::Native(c) => match offset.0 {
                OffsetInner::Native(offset) => {
                    <crate::sys::Consumer as AsAsyncConsumer>::commit(c, offset)
                        .await
                        .map_err(Into::into)
                }
                OffsetInner::Ws(_) => unreachable!(),
            },
            ConsumerInner::Ws(c) => match offset.0 {
                OffsetInner::Ws(offset) => {
                    <taos_ws::consumer::Consumer as AsAsyncConsumer>::commit(c, offset)
                        .await
                        .map_err(Into::into)
                }
                _ => unreachable!(),
            },
        }
    }

    async fn commit_offset(&self, topic: &str, vgroup_id: VGroupId, offset: i64) -> RawResult<()> {
        match &self.0 {
            ConsumerInner::Native(c) => <crate::sys::Consumer as AsAsyncConsumer>::commit_offset(
                c, topic, vgroup_id, offset,
            )
            .await
            .map_err(Into::into),
            ConsumerInner::Ws(c) => {
                <taos_ws::consumer::Consumer as AsAsyncConsumer>::commit_offset(
                    c, topic, vgroup_id, offset,
                )
                .await
                .map_err(Into::into)
            }
        }
    }

    async fn list_topics(&self) -> RawResult<Vec<String>> {
        match &self.0 {
            ConsumerInner::Native(c) => <crate::sys::Consumer as AsAsyncConsumer>::list_topics(c)
                .await
                .map_err(Into::into),
            ConsumerInner::Ws(c) => {
                <taos_ws::consumer::Consumer as AsAsyncConsumer>::list_topics(c)
                    .await
                    .map_err(Into::into)
            }
        }
    }

    async fn assignments(&self) -> Option<Vec<(String, Vec<Assignment>)>> {
        match &self.0 {
            ConsumerInner::Native(c) => {
                <crate::sys::Consumer as AsAsyncConsumer>::assignments(c).await
            }
            ConsumerInner::Ws(c) => {
                <taos_ws::consumer::Consumer as AsAsyncConsumer>::assignments(c).await
            }
        }
    }

    async fn topic_assignment(&self, topic: &str) -> Vec<Assignment> {
        match &self.0 {
            ConsumerInner::Native(c) => {
                <crate::sys::Consumer as AsAsyncConsumer>::topic_assignment(c, topic).await
            }
            ConsumerInner::Ws(c) => {
                <taos_ws::consumer::Consumer as AsAsyncConsumer>::topic_assignment(c, topic).await
            }
        }
    }

    async fn offset_seek(
        &mut self,
        topic: &str,
        vgroup_id: VGroupId,
        offset: i64,
    ) -> RawResult<()> {
        match &mut self.0 {
            ConsumerInner::Native(c) => {
                <crate::sys::Consumer as AsAsyncConsumer>::offset_seek(c, topic, vgroup_id, offset)
                    .await
                    .map_err(Into::into)
            }
            ConsumerInner::Ws(c) => <taos_ws::consumer::Consumer as AsAsyncConsumer>::offset_seek(
                c, topic, vgroup_id, offset,
            )
            .await
            .map_err(Into::into),
        }
    }

    async fn committed(&self, topic: &str, vgroup_id: VGroupId) -> RawResult<i64> {
        match &self.0 {
            ConsumerInner::Native(c) => {
                <crate::sys::Consumer as AsAsyncConsumer>::committed(c, topic, vgroup_id)
                    .await
                    .map_err(Into::into)
            }
            ConsumerInner::Ws(c) => {
                <taos_ws::consumer::Consumer as AsAsyncConsumer>::committed(c, topic, vgroup_id)
                    .await
                    .map_err(Into::into)
            }
        }
    }

    async fn position(&self, topic: &str, vgroup_id: VGroupId) -> RawResult<i64> {
        match &self.0 {
            ConsumerInner::Native(c) => {
                <crate::sys::Consumer as AsAsyncConsumer>::position(c, topic, vgroup_id)
                    .await
                    .map_err(Into::into)
            }
            ConsumerInner::Ws(c) => {
                <taos_ws::consumer::Consumer as AsAsyncConsumer>::position(c, topic, vgroup_id)
                    .await
                    .map_err(Into::into)
            }
        }
    }
}

impl taos_query::tmq::SyncOnAsync for Consumer {}
impl taos_query::tmq::SyncOnAsync for Data {}
impl taos_query::tmq::SyncOnAsync for Meta {}

impl Iterator for Data {
    type Item = RawResult<RawBlock>;

    fn next(&mut self) -> Option<Self::Item> {
        match &self.0 {
            DataInner::Native(data) => {
                <crate::sys::tmq::Data as taos_query::tmq::IsData>::fetch_raw_block(data)
                    .transpose()
            }
            DataInner::Ws(data) => {
                <taos_ws::consumer::Data as taos_query::tmq::IsData>::fetch_raw_block(data)
                    .transpose()
            }
        }
    }
}
// impl taos_query::tmq::AsConsumer for Consumer {}
#[cfg(test)]
mod tests;
