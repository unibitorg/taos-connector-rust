//! TMQ consumer. The native handle and its C callbacks never leave this module.

use std::{ffi::CStr, sync::Arc, time::Duration};

use itertools::Itertools;
use taos_query::{
    prelude::{RawError, RawResult},
    tmq::{AsAsyncConsumer, AsConsumer, Assignment, MessageSet, Timeout, VGroupId},
    Dsn,
};

use super::{
    message::{received, Data, Meta, Offset},
    topics::Topics,
};
use crate::{
    into_c_str::IntoCStr,
    raw::{tmq_config::TmqConfig, ApiEntry, RawRes, TmqConsumerHandle},
    types::{tmq_resp_err_t, tmq_t},
};

#[derive(Debug)]
pub struct Consumer {
    tmq: RawTmq,
    timeout: Timeout,
    dsn: Dsn,
}

unsafe impl Send for Consumer {}

unsafe impl Sync for Consumer {}

impl Drop for Consumer {
    fn drop(&mut self) {
        self.tmq.unsubscribe();
        self.tmq.close();
    }
}

pub struct Messages {
    tmq: RawTmq,
    timeout: Option<Duration>,
}

impl Iterator for Messages {
    type Item = (Offset, MessageSet<Meta, Data>);

    fn next(&mut self) -> Option<Self::Item> {
        self.tmq
            .poll_timeout(self.timeout.map(|t| t.as_millis() as i64).unwrap_or(-1))
            .map(received)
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
        let topics = Topics::from_topics(self.tmq.consumer.api.list_api, topics)?;
        // dbg!(&topics);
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
        Ok(self
            .tmq
            .poll_timeout(timeout.as_raw_timeout())
            .map(received))
    }

    fn commit(&self, offset: Self::Offset) -> RawResult<()> {
        self.tmq.commit_sync(offset.raw()).map(|_| ())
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
            self.tmq.consumer.api.list_api,
            topics.into_iter().map(|s| s.into()),
        )?;
        let r = self.tmq.subscribe(&topics);

        if let Some(offset) = self.dsn.get("offset") {
            // dbg!(offset);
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

        r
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
        use taos_query::prelude::tokio;
        tracing::trace!("Waiting for next message");
        let res = match timeout {
            Timeout::Never | Timeout::None => {
                let timeout = Duration::MAX;
                let sleep = tokio::time::sleep(timeout);
                tokio::pin!(sleep);
                tokio::select! {
                    _ = &mut sleep, if !sleep.is_elapsed() => {
                       Ok(None)
                    }
                    raw = self.tmq.poll_async() => {
                        Ok(Some(received(raw)))
                    }
                }
            }
            Timeout::Duration(timeout) => {
                let sleep = tokio::time::sleep(timeout);
                tokio::pin!(sleep);
                tokio::select! {
                    _ = &mut sleep, if !sleep.is_elapsed() => {
                       Ok(None)
                    }
                    raw = self.tmq.poll_async() => {
                        Ok(Some(received(raw)))
                    }
                }
            }
        };
        match res {
            Ok(res) => {
                tracing::trace!("Got a new message");
                Ok(res)
            }
            Err(err) => {
                tracing::warn!("Polling message error: {err:?}");
                Err(err)
            }
        }
    }

    async fn commit(&self, offset: Self::Offset) -> RawResult<()> {
        self.tmq.commit(offset.raw()).await.map(|_| ())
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
        // tracing::info!("topics: {:?}", topics);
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

impl Consumer {
    pub(super) fn connect(
        lib: &Arc<ApiEntry>,
        conf: &TmqConfig,
        timeout: Timeout,
        dsn: &Dsn,
    ) -> RawResult<Self> {
        let tmq = RawTmq {
            c: lib.clone(),
            consumer: lib.new_tmq_consumer(conf)?,
        };
        Ok(Self {
            tmq,
            timeout,
            dsn: dsn.clone(),
        })
    }
}

/// Native consumer handle; only [Consumer] and [Messages] may call into it.
#[derive(Debug, Clone)]
struct RawTmq {
    c: Arc<ApiEntry>,
    consumer: TmqConsumerHandle,
}

unsafe impl Send for RawTmq {}
unsafe impl Sync for RawTmq {}

impl RawTmq {
    fn as_ptr(&self) -> *mut tmq_t {
        self.consumer.ptr
    }
    fn subscribe(&mut self, topics: &Topics) -> RawResult<()> {
        let rsp = unsafe { (self.consumer.api.tmq_subscribe)(self.as_ptr(), topics.as_ptr()) };
        if rsp.is_err() {
            let str =
                unsafe { CStr::from_ptr((self.consumer.api.tmq_err2str)(rsp)) }.to_string_lossy();
            return Err(taos_query::RawError::new(rsp.0, str));
        }
        Ok(())
    }

    fn err_as_str(&self, tmq_resp: tmq_resp_err_t) -> String {
        unsafe {
            CStr::from_ptr((self.consumer.api.tmq_err2str)(tmq_resp))
                .to_string_lossy()
                .to_string()
        }
    }

    fn subscription(&self) -> Topics {
        let tl = Topics::new(self.consumer.api.list_api);

        unsafe { (self.consumer.api.tmq_subscription)(self.as_ptr(), &mut tl.as_ptr()) }
            .ok_or("get topic list failed")
            .expect("get topic should always success");
        tl
    }

    fn commit_sync(&self, msg: RawRes) -> RawResult<()> {
        unsafe { (self.consumer.api.tmq_commit_sync)(self.as_ptr(), msg.as_ptr() as _) }
            .ok_or("commit failed")
    }

    fn commit_offset_sync(
        &self,
        topic_name: &str,
        vgroup_id: VGroupId,
        offset: i64,
    ) -> RawResult<()> {
        if let Some(tmq_commit_offset_sync) = self.consumer.api.tmq_commit_offset_sync {
            unsafe {
                tmq_commit_offset_sync(
                    self.as_ptr(),
                    topic_name.into_c_str().as_ptr(),
                    vgroup_id,
                    offset,
                )
                .ok_or("commit failed")
            }
        } else {
            unimplemented!("does not support tmq_commit_offset_sync");
        }
    }

    async fn commit(&self, msg: RawRes) -> RawResult<()> {
        // use tokio::sync::oneshot::{channel, Sender};
        use std::sync::mpsc::{channel, Sender};
        let (sender, rx) = channel::<RawResult<()>>();
        unsafe extern "C" fn tmq_commit_async_cb(
            _tmq: *mut tmq_t,
            resp: tmq_resp_err_t,
            param: *mut std::os::raw::c_void,
        ) {
            let offsets = resp.ok_or("commit failed").map(|_| ());
            let sender = param as *mut Sender<_>;
            let sender = Box::from_raw(sender);
            tracing::trace!("commit async callback");
            sender.send(offsets).unwrap();
        }

        unsafe {
            tracing::trace!("commit async with {:p}", msg.as_ptr());
            (self.consumer.api.tmq_commit_async)(
                self.as_ptr(),
                msg.as_ptr(),
                tmq_commit_async_cb,
                Box::into_raw(Box::new(sender)) as *mut _,
            )
        }
        rx.recv().unwrap()
    }

    async fn commit_offset_async(
        &self,
        topic_name: &str,
        vgroup_id: VGroupId,
        offset: i64,
    ) -> RawResult<()> {
        if let Some(tmq_commit_offset_async) = self.consumer.api.tmq_commit_offset_async {
            use std::sync::mpsc::{channel, Sender};
            let (sender, rx) = channel::<RawResult<()>>();
            unsafe extern "C" fn tmq_commit_offset_async_cb(
                _tmq: *mut tmq_t,
                resp: tmq_resp_err_t,
                param: *mut std::os::raw::c_void,
            ) {
                let offsets = resp.ok_or("commit offset failed").map(|_| ());
                let sender = param as *mut Sender<_>;
                let sender = Box::from_raw(sender);
                tracing::trace!("commit offset async callback");
                sender.send(offsets).unwrap();
            }

            unsafe {
                tracing::trace!("commit offset async with {:p}", self.as_ptr());
                (tmq_commit_offset_async)(
                    self.as_ptr(),
                    topic_name.into_c_str().as_ptr(),
                    vgroup_id,
                    offset,
                    tmq_commit_offset_async_cb,
                    Box::into_raw(Box::new(sender)) as *mut _,
                )
            }
            rx.recv().unwrap()
        } else {
            unimplemented!("does not support tmq_commit_offset_async");
        }
    }

    fn poll_timeout(&self, timeout: i64) -> Option<RawRes> {
        tracing::trace!("poll next message with timeout {}", timeout);
        let res = unsafe { (self.consumer.api.tmq_consumer_poll)(self.as_ptr(), timeout) };
        if res.is_null() {
            None
        } else {
            Some(unsafe { RawRes::from_ptr_unchecked(self.c.clone(), res) })
        }
    }

    async fn poll_async(&self) -> RawRes {
        let elapsed = std::time::Instant::now();
        #[cfg(not(test))]
        use taos_query::prelude::tokio;

        loop {
            // poll with 50ms timeout.
            // let ptr = UnsafeCell::new(self.0);
            // tracing::trace!("try poll next message with 200ms timeout");
            let raw = self.clone();
            let res = tokio::task::spawn_blocking(move || {
                let raw = raw;
                let res = unsafe { (raw.consumer.api.tmq_consumer_poll)(raw.as_ptr(), 200) };
                if res.is_null() {
                    None
                } else {
                    Some(unsafe { RawRes::from_ptr_unchecked(raw.c.clone(), res) })
                }
                // result
            })
            .await
            .unwrap_or_default();
            if let Some(res) = res {
                tracing::trace!("received tmq message in {:?}", elapsed.elapsed());
                break res;
            } else {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    }

    fn unsubscribe(&mut self) {
        unsafe {
            (self.consumer.api.tmq_unsubscribe)(self.as_ptr());
        }
    }

    fn get_topic_assignment(&self, topic_name: &str) -> Vec<Assignment> {
        let pt: *mut *mut Assignment = Box::into_raw(Box::new(std::ptr::null_mut()));
        if let Some(tmq_get_topic_assignment) = self.consumer.api.tmq_get_topic_assignment {
            let mut num: i32 = 0;

            let tmq_resp = unsafe {
                tmq_get_topic_assignment(
                    self.as_ptr(),
                    topic_name.into_c_str().as_ptr(),
                    pt,
                    &mut num,
                )
            };

            if tmq_resp.is_err() || num == 0 {
                return vec![];
            }
            unsafe { std::slice::from_raw_parts(*pt, num as usize).to_vec() }
        } else {
            vec![]
        }
    }

    fn offset_seek(&mut self, topic_name: &str, vgroup_id: VGroupId, offset: i64) -> RawResult<()> {
        let tmq_resp;
        if let Some(tmq_offset_seek) = self.consumer.api.tmq_offset_seek {
            tmq_resp = unsafe {
                tmq_offset_seek(
                    self.as_ptr(),
                    topic_name.into_c_str().as_ptr(),
                    vgroup_id,
                    offset,
                )
            };
        } else {
            // unimplemented!("does not support tmq_offset_seek")
            return Ok(());
        }
        tracing::trace!(
            "offset_seek tmq_resp: {:?}, topic_name: {}, vgroup_id: {}, offset: {}",
            tmq_resp,
            topic_name,
            vgroup_id,
            offset
        );

        let err_str = self.err_as_str(tmq_resp);
        tracing::trace!("offset_seek tmq_resp as str: {}", err_str);

        tmq_resp.ok_or(format!("offset seek failed: {err_str}"))
    }

    fn committed(&self, topic_name: &str, vgroup_id: VGroupId) -> RawResult<i64> {
        let tmq_resp;
        if let Some(tmq_committed) = self.consumer.api.tmq_committed {
            tmq_resp = unsafe {
                tmq_committed(self.as_ptr(), topic_name.into_c_str().as_ptr(), vgroup_id)
            };
        } else {
            unimplemented!("does not support tmq_committed");
        }
        tracing::trace!(
            "committed tmq_resp: {:?}, topic_name: {}, vgroup_id: {}",
            tmq_resp,
            topic_name,
            vgroup_id
        );

        if tmq_resp.0 as i32 > 0 {
            return Ok(tmq_resp.0 as _);
        } else {
            let err_str = self.err_as_str(tmq_resp);
            tracing::trace!("committed tmq_resp err string: {}", err_str);

            return Err(RawError::new(
                tmq_resp.0,
                format!("get committed failed: {err_str}"),
            ));
        }
    }

    fn position(&self, topic_name: &str, vgroup_id: VGroupId) -> RawResult<i64> {
        let tmq_resp;
        if let Some(tmq_position) = self.consumer.api.tmq_position {
            tmq_resp =
                unsafe { tmq_position(self.as_ptr(), topic_name.into_c_str().as_ptr(), vgroup_id) };
        } else {
            unimplemented!("does not support tmq_position");
        }
        tracing::trace!(
            "position tmq_resp: {:?}, topic_name: {}, vgroup_id: {}",
            tmq_resp,
            topic_name,
            vgroup_id
        );

        if tmq_resp.0 as i32 > 0 {
            return Ok(tmq_resp.0 as _);
        } else {
            let err_str = self.err_as_str(tmq_resp);
            tracing::trace!("position tmq_resp err string: {}", err_str);

            return Err(RawError::new(
                tmq_resp.0,
                format!("get position failed: {err_str}"),
            ));
        }
    }

    fn close(&mut self) {
        unsafe {
            (self.consumer.api.tmq_consumer_close)(self.as_ptr());
        }
    }
}
