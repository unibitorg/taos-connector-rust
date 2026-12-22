//! Messages received from a subscription: offset, meta and data payloads.

use std::fmt::Debug;

use taos_query::{
    common::{raw_data_t, RawData, RawMeta},
    prelude::{RawError, RawResult},
    tmq::{AsyncOnSync, IsAsyncData, IsData, IsMeta, IsOffset, MessageSet, VGroupId},
    RawBlock,
};

use crate::{raw::RawRes, types::tmq_res_t};

/// Consumer offset.
///
/// When offset is dropped, the message is destroyed.
pub struct Offset(RawRes);

impl Offset {
    /// Native message handle to commit; the offset keeps ownership of the message.
    pub(super) fn raw(&self) -> RawRes {
        self.0.clone()
    }
}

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
}

impl Drop for Offset {
    fn drop(&mut self) {
        self.0.free_result();
    }
}

#[derive(Debug)]
pub struct Meta {
    res: RawRes,
    raw: RawData,
}

impl AsyncOnSync for Meta {}

impl IsMeta for Meta {
    fn as_raw_meta(&self) -> RawResult<RawMeta> {
        Ok(unsafe { std::mem::transmute(self.raw.clone()) })
    }

    fn as_json_meta(&self) -> RawResult<taos_query::common::JsonMeta> {
        let meta = serde_json::from_slice(self.res.tmq_get_json_meta().as_bytes())
            .map_err(|err| RawError::from_string(err.to_string()))?;
        Ok(meta)
    }
}

impl Meta {
    pub(super) fn new(res: RawRes) -> Self {
        let raw = res.tmq_get_raw();
        Self { res, raw }
    }

    pub fn to_raw(&self) -> raw_data_t {
        self.raw.as_raw_data_t()
    }

    pub fn to_json(&self) -> serde_json::Value {
        serde_json::from_slice(self.res.tmq_get_json_meta().as_bytes())
            .expect("meta json should always be valid json format")
    }

    pub fn to_sql(&self) -> String {
        todo!()
    }
}

#[derive(Debug)]
pub struct Data {
    raw: RawRes,
}

impl Data {
    pub(super) fn new(raw: RawRes) -> Self {
        Self { raw }
    }
}

#[async_trait::async_trait]
impl IsAsyncData for Data {
    async fn as_raw_data(&self) -> RawResult<taos_query::common::RawData> {
        Ok(self.raw.tmq_get_raw().into())
    }

    async fn fetch_raw_block(&self) -> RawResult<Option<RawBlock>> {
        Ok(self.raw.fetch_raw_message())
    }
}

impl IsData for Data {
    fn as_raw_data(&self) -> RawResult<taos_query::common::RawData> {
        Ok(self.raw.tmq_get_raw().into())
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
            tmq_res_t::TMQ_RES_METADATA => Self::MetaData(Meta::new(raw.clone()), Data::new(raw)),
        }
    }
}

impl Iterator for Data {
    type Item = RawResult<RawBlock>;

    fn next(&mut self) -> Option<Self::Item> {
        self.raw.fetch_raw_message().map(Ok)
    }
}

/// Split a polled native message into its offset and typed payload.
pub(super) fn received(raw: RawRes) -> (Offset, MessageSet<Meta, Data>) {
    (Offset(raw.clone()), MessageSet::from(raw))
}
