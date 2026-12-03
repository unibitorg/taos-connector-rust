use std::fmt::Debug;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use byteorder::{ByteOrder, LittleEndian};
use taos_query::common::{Field, Precision};
use taos_query::stmt2::{Stmt2AsyncBindable, Stmt2BindParam, Stmt2Bindable};
use taos_query::util::generate_req_id;
use taos_query::{block_in_place_or_global, AsyncQueryable, Queryable, RawResult};
use tokio::sync::{mpsc, oneshot, Mutex, RwLock};
use tracing::Instrument;

use crate::query::asyn::{fetch_binary, ConnState, QueryMetrics};
use crate::query::messages::{ReqId, Stmt2Field, StmtId, WsRecvData, WsResArgs, WsSend};
use crate::query::WsTaos;
use crate::{ResultSet, Taos};

mod bind;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Stmt2Action {
    #[default]
    Init,
    Prepare,
    Bind,
    Exec,
    Result,
}

#[derive(Debug, Default)]
struct Stmt2Cache {
    req_id: ReqId,
    action: Stmt2Action,
    single_stb_insert: bool,
    single_table_bind_once: bool,
    sql: String,
    bind_bytes: Vec<Vec<u8>>,
}

impl Stmt2Cache {
    fn build_req_and_bind_bytes(&self, stmt_id: StmtId) -> (WsSend, Vec<Vec<u8>>) {
        match self.action {
            Stmt2Action::Init => (self.build_init_req(), Vec::new()),
            Stmt2Action::Prepare => (self.build_prepare_req(stmt_id), Vec::new()),
            Stmt2Action::Bind => {
                let mut bind_bytes = self.build_bind_bytes(stmt_id);
                let req = WsSend::Binary(bind_bytes.remove(bind_bytes.len() - 1));
                (req, bind_bytes)
            }
            Stmt2Action::Exec => (self.build_exec_req(stmt_id), self.build_bind_bytes(stmt_id)),
            Stmt2Action::Result => (
                self.build_result_req(stmt_id),
                self.build_bind_bytes(stmt_id),
            ),
        }
    }

    fn build_init_req(&self) -> WsSend {
        WsSend::Stmt2Init {
            req_id: self.req_id_with_action(Stmt2Action::Init),
            single_stb_insert: self.single_stb_insert,
            single_table_bind_once: self.single_table_bind_once,
        }
    }

    fn build_prepare_req(&self, stmt_id: StmtId) -> WsSend {
        WsSend::Stmt2Prepare {
            req_id: self.req_id_with_action(Stmt2Action::Prepare),
            stmt_id,
            sql: self.sql.clone(),
            get_fields: true,
        }
    }

    fn build_bind_bytes(&self, stmt_id: StmtId) -> Vec<Vec<u8>> {
        let len = self.bind_bytes.len();
        let mut res = Vec::with_capacity(len);
        for (i, bytes) in self.bind_bytes.iter().enumerate() {
            let req_id = if i == len - 1 {
                self.req_id_with_action(Stmt2Action::Bind)
            } else {
                generate_req_id()
            };
            let mut bytes = bytes.clone();
            LittleEndian::write_u64(&mut bytes[bind::REQ_ID_POS..], req_id);
            LittleEndian::write_u64(&mut bytes[bind::STMT_ID_POS..], stmt_id);
            res.push(bytes);
        }
        res
    }

    fn build_exec_req(&self, stmt_id: StmtId) -> WsSend {
        WsSend::Stmt2Exec {
            req_id: self.req_id_with_action(Stmt2Action::Exec),
            stmt_id,
        }
    }

    fn build_result_req(&self, stmt_id: StmtId) -> WsSend {
        WsSend::Stmt2Result {
            req_id: self.req_id_with_action(Stmt2Action::Result),
            stmt_id,
        }
    }

    fn req_id_with_action(&self, action: Stmt2Action) -> ReqId {
        if action == self.action {
            self.req_id
        } else {
            generate_req_id()
        }
    }
}

#[derive(Debug)]
pub(super) struct Stmt2Inner {
    id: u64,
    client: Arc<WsTaos>,
    stmt_id: Arc<AtomicU64>,
    is_insert: Arc<AtomicBool>,
    fields: Arc<RwLock<Option<Vec<Stmt2Field>>>>,
    fields_count: Arc<AtomicUsize>,
    affected_rows: Arc<AtomicUsize>,
    affected_rows_once: Arc<AtomicUsize>,
    cache: Arc<Mutex<Stmt2Cache>>,
    is_complete: Arc<AtomicBool>,
}

impl Stmt2Inner {
    fn new(client: Arc<WsTaos>) -> Self {
        Self {
            id: generate_req_id(),
            client,
            stmt_id: Arc::default(),
            is_insert: Arc::default(),
            fields: Arc::default(),
            fields_count: Arc::default(),
            affected_rows: Arc::default(),
            affected_rows_once: Arc::default(),
            is_complete: Arc::default(),
            cache: Arc::default(),
        }
    }

    async fn init(self: Arc<Self>) -> RawResult<()> {
        self.init_with_options(generate_req_id(), true, false).await
    }

    async fn init_with_options(
        self: Arc<Self>,
        req_id: u64,
        single_stb_insert: bool,
        single_table_bind_once: bool,
    ) -> RawResult<()> {
        self.client.wait_for_reconnect().await?;
        self.client.insert_stmt2(self.clone());

        let mut cache = self.cache.lock().await;
        cache.req_id = req_id;
        cache.action = Stmt2Action::Init;
        cache.single_stb_insert = single_stb_insert;
        cache.single_table_bind_once = single_table_bind_once;
        drop(cache);

        self._init_with_options(req_id, single_stb_insert, single_table_bind_once, false)
            .await
    }

    async fn _init_with_options(
        &self,
        req_id: ReqId,
        single_stb_insert: bool,
        single_table_bind_once: bool,
        recovering: bool,
    ) -> RawResult<()> {
        let req = WsSend::Stmt2Init {
            req_id,
            single_stb_insert,
            single_table_bind_once,
        };
        tracing::trace!(
            "stmt2 init, id: {}, old stmt_id: {}, req: {req:?}",
            self.id,
            self.stmt_id(),
        );

        let resp = self.send_request(req, recovering).await?;
        if let WsRecvData::Stmt2Init { stmt_id, .. } = resp {
            self.stmt_id.store(stmt_id, Ordering::Release);
            tracing::trace!(
                "stmt2 init, id: {}, new stmt_id: {}",
                self.id,
                self.stmt_id()
            );
            return Ok(());
        }
        unreachable!("unexpected stmt2 init response: {resp:?}");
    }

    async fn prepare<S: AsRef<str> + Send>(&self, sql: S) -> RawResult<()> {
        self.client.wait_for_reconnect().await?;

        let req_id = generate_req_id();
        let mut cache = self.cache.lock().await;
        cache.req_id = req_id;
        cache.action = Stmt2Action::Prepare;
        cache.sql = sql.as_ref().to_string();
        drop(cache);

        self._prepare(req_id, sql, false).await
    }

    async fn _prepare<S: AsRef<str> + Send>(
        &self,
        req_id: ReqId,
        sql: S,
        recovering: bool,
    ) -> RawResult<()> {
        let req = WsSend::Stmt2Prepare {
            req_id,
            stmt_id: self.stmt_id(),
            sql: sql.as_ref().to_string(),
            get_fields: true,
        };
        tracing::trace!("stmt2 prepare, id: {}, req: {req:?}", self.id);

        let resp = self.send_request(req, recovering).await?;
        if let WsRecvData::Stmt2Prepare {
            is_insert,
            fields,
            fields_count,
            ..
        } = resp
        {
            self.is_insert.store(is_insert, Ordering::Relaxed);
            *self.fields.write().await = fields;
            self.fields_count.store(fields_count, Ordering::Relaxed);
            return Ok(());
        }
        unreachable!("unexpected stmt2 prepare response: {resp:?}");
    }

    async fn bind(&self, params: &[Stmt2BindParam]) -> RawResult<()> {
        self.client.wait_for_reconnect().await?;

        let req_id = generate_req_id();
        let mut cache = self.cache.lock().await;
        cache.req_id = req_id;
        cache.action = Stmt2Action::Bind;

        let is_insert = self.is_insert.load(Ordering::Relaxed);
        let fields_guard = self.fields.read().await;
        let fields = fields_guard.as_ref();
        let fields_count = self.fields_count.load(Ordering::Relaxed);

        let bytes = bind::bind_params_to_bytes(
            params,
            req_id,
            self.stmt_id(),
            is_insert,
            fields,
            fields_count,
        )?;

        drop(fields_guard);

        cache.bind_bytes.push(bytes.clone());
        drop(cache);

        tracing::trace!("stmt2 bind, id: {}, req_id: 0x{req_id:x}", self.id);

        self._bind_bytes(bytes, false).await
    }

    async fn bind_bytes(&self, req_id: ReqId, mut bytes: Vec<u8>) -> RawResult<()> {
        self.client.wait_for_reconnect().await?;

        LittleEndian::write_u64(&mut bytes[bind::STMT_ID_POS..], self.stmt_id());

        let mut cache = self.cache.lock().await;
        cache.req_id = req_id;
        cache.action = Stmt2Action::Bind;
        cache.bind_bytes.push(bytes.clone());
        drop(cache);

        tracing::trace!("stmt2 bind_bytes, id: {}, req_id: 0x{req_id:x}", self.id);

        self._bind_bytes(bytes, false).await
    }

    async fn _bind_bytes(&self, bytes: Vec<u8>, recovering: bool) -> RawResult<()> {
        let req = WsSend::Binary(bytes);
        tracing::trace!("stmt2 bind, id: {}, req: {req:?}", self.id);
        let resp = self.send_request(req, recovering).await?;
        if let WsRecvData::Stmt2Bind { .. } = resp {
            return Ok(());
        }
        unreachable!("unexpected stmt2 bind response: {resp:?}");
    }

    async fn exec(&self) -> RawResult<usize> {
        self.client.wait_for_reconnect().await?;

        let req_id = generate_req_id();
        let mut cache = self.cache.lock().await;
        cache.req_id = req_id;
        cache.action = Stmt2Action::Exec;
        drop(cache);

        self._exec(req_id, false).await
    }

    async fn _exec(&self, req_id: ReqId, recovering: bool) -> RawResult<usize> {
        let req = WsSend::Stmt2Exec {
            req_id,
            stmt_id: self.stmt_id(),
        };
        tracing::trace!("stmt2 exec, id: {}, req: {req:?}", self.id);
        let resp = self.send_request(req, recovering).await?;
        if let WsRecvData::Stmt2Exec { affected, .. } = resp {
            if self.is_insert() {
                self.cache.lock().await.bind_bytes.clear();
                tracing::trace!(
                    "stmt2 exec insert, clear bind_bytes cache, id: {}, req_id: 0x{req_id:x}",
                    self.id
                );
            }
            if !recovering {
                self.affected_rows.fetch_add(affected, Ordering::Relaxed);
                self.affected_rows_once.store(affected, Ordering::Relaxed);
            }
            return Ok(affected);
        }
        unreachable!("unexpected stmt2 exec response: {resp:?}");
    }

    fn close(&self) {
        if self.client.state() != ConnState::Connected {
            tracing::warn!("cannot close Stmt2 when client is not connected");
            return;
        }

        let req = WsSend::Stmt2Close {
            req_id: generate_req_id(),
            stmt_id: self.stmt_id(),
        };
        tracing::trace!("stmt2 close, id: {}, req: {req:?}", self.id);
        let resp = block_in_place_or_global(self.client.send_request(req));
        match resp {
            Ok(WsRecvData::Stmt2Close { .. }) => tracing::trace!("close Stmt2 successfully"),
            Err(err) => tracing::error!("failed to close Stmt2: {err:?}"),
            resp => unreachable!("unexpected stmt2 close response: {resp:?}"),
        }
    }

    async fn result_set(&self) -> RawResult<ResultSet> {
        self.client.wait_for_reconnect().await?;

        let req_id = generate_req_id();
        let mut cache = self.cache.lock().await;
        cache.req_id = req_id;
        cache.action = Stmt2Action::Result;
        drop(cache);

        self._result_set(req_id).await
    }

    async fn _result_set(&self, req_id: ReqId) -> RawResult<ResultSet> {
        if self.is_insert() {
            return Err("Only query can use result".into());
        }

        let req = WsSend::Stmt2Result {
            req_id,
            stmt_id: self.stmt_id(),
        };
        tracing::trace!("stmt2 result, id: {}, req: {req:?}", self.id);
        let resp = self.send_request(req, false).await?;
        if let WsRecvData::Stmt2Result {
            id,
            precision,
            fields_count,
            fields_names,
            fields_types,
            fields_lengths,
            fields_precisions,
            fields_scales,
            timing,
            ..
        } = resp
        {
            self.cache.lock().await.bind_bytes.clear();
            tracing::trace!(
                "stmt2 result, clear bind_bytes cache, id: {}, req_id: 0x{req_id:x}",
                self.id
            );

            let (close_tx, close_rx) = oneshot::channel();
            tokio::spawn(
                async move {
                    let start = Instant::now();
                    let _ = close_rx.await;
                    tracing::trace!("stmt2 result:{id} lived {:?}", start.elapsed());
                }
                .in_current_span(),
            );

            let fields: Vec<Field> = fields_names
                .iter()
                .zip(fields_types)
                .zip(fields_lengths)
                .map(|((name, ty), len)| Field::new(name, ty, len as _))
                .collect();

            let (raw_block_tx, raw_block_rx) = mpsc::channel(64);
            let (fetch_done_tx, fetch_done_rx) = mpsc::channel(1);

            fetch_binary(
                self.client.sender(),
                id,
                raw_block_tx,
                precision,
                fields_names,
                fetch_done_tx,
            )
            .await;

            let timing = match precision {
                Precision::Millisecond => Duration::from_millis(timing),
                Precision::Microsecond => Duration::from_micros(timing),
                Precision::Nanosecond => Duration::from_nanos(timing),
            };

            return Ok(ResultSet {
                sender: self.client.sender(),
                args: WsResArgs { req_id, id },
                fields: Some(fields),
                fields_count: fields_count as _,
                affected_rows: self.affected_rows_once(),
                precision,
                summary: (0, 0),
                timing,
                block_future: None,
                closer: Some(close_tx),
                metrics: QueryMetrics::default(),
                blocks_buffer: Some(raw_block_rx),
                fields_precisions,
                fields_scales,
                fetch_done_reader: Some(fetch_done_rx),
                tz: self.client.timezone(),
            });
        }

        unreachable!("unexpected stmt2 result response: {resp:?}");
    }

    pub(super) async fn recover(&self) -> RawResult<()> {
        use Stmt2Action::*;

        let (action, single_stb_insert, single_table_bind_once, sql) = {
            let cache = self.cache.lock().await;
            (
                cache.action,
                cache.single_stb_insert,
                cache.single_table_bind_once,
                cache.sql.clone(),
            )
        };

        let is_complete = self.is_complete();

        tracing::trace!(
            "stmt2 recover, id: {}, req_id: {}, action: {action:?}, is_complete: {is_complete}, \
            single_stb_insert: {single_stb_insert}, single_table_bind_once: {single_table_bind_once}, sql: {sql}",
            self.id, self.req_id().await
        );

        if !is_complete {
            if matches!(action, Prepare | Bind | Exec | Result) {
                self._init_with_options(
                    generate_req_id(),
                    single_stb_insert,
                    single_table_bind_once,
                    true,
                )
                .await?;
            }

            if matches!(action, Bind | Exec | Result) {
                self._prepare(generate_req_id(), sql, true).await?;
            }

            let (req, bind_bytes) = {
                self.cache
                    .lock()
                    .await
                    .build_req_and_bind_bytes(self.stmt_id())
            };

            if matches!(action, Bind | Exec | Result) {
                for bytes in bind_bytes {
                    self._bind_bytes(bytes, true).await?;
                }
            }

            if matches!(action, Result) {
                self._exec(generate_req_id(), true).await?;
            }

            self.client.send_only(req).await?;
        } else {
            self._init_with_options(
                generate_req_id(),
                single_stb_insert,
                single_table_bind_once,
                true,
            )
            .await?;

            if matches!(action, Prepare | Bind | Exec | Result) {
                self._prepare(generate_req_id(), sql.clone(), true).await?;
            }

            if matches!(action, Bind | Exec | Result) {
                let bind_bytes = { self.cache.lock().await.build_bind_bytes(self.stmt_id()) };
                for bytes in bind_bytes {
                    self._bind_bytes(bytes, true).await?;
                }
            }

            if action == Exec && !self.is_insert() {
                self._exec(generate_req_id(), true).await?;
            }
        }

        Ok(())
    }

    async fn send_request(&self, req: WsSend, recovering: bool) -> RawResult<WsRecvData> {
        let req_id = req.req_id();
        tracing::trace!(
            "stmt2 send request start, id: {}, req_id: 0x{req_id:x}, recovering: {recovering}, req: {req:?}",
            self.id
        );
        if !recovering {
            self.set_complete(false);
        }
        let resp = self.client.send_request(req).await;
        if !recovering {
            self.set_complete(true);
        }
        tracing::trace!(
            "stmt2 send request end, id: {}, req_id: 0x{req_id:x}, resp: {resp:?}",
            self.id
        );
        resp
    }

    fn set_complete(&self, completed: bool) {
        self.is_complete.store(completed, Ordering::Relaxed);
    }

    fn is_complete(&self) -> bool {
        self.is_complete.load(Ordering::Relaxed)
    }

    fn stmt_id(&self) -> StmtId {
        self.stmt_id.load(Ordering::Acquire)
    }

    fn is_insert(&self) -> bool {
        self.is_insert.load(Ordering::Relaxed)
    }

    fn affected_rows_once(&self) -> usize {
        self.affected_rows_once.load(Ordering::Relaxed)
    }

    pub(super) fn id(&self) -> u64 {
        self.id
    }

    pub(super) async fn req_id(&self) -> ReqId {
        self.cache.lock().await.req_id
    }
}

impl Drop for Stmt2Inner {
    fn drop(&mut self) {
        tracing::trace!("dropping Stmt2Inner, closing Stmt2");
        self.client.remove_stmt2(self.id);
        self.close();
    }
}

#[derive(Debug, Clone)]
pub struct Stmt2 {
    inner: Arc<Stmt2Inner>,
}

impl Stmt2 {
    pub fn new(client: Arc<WsTaos>) -> Self {
        Self {
            inner: Arc::new(Stmt2Inner::new(client)),
        }
    }

    pub async fn init_with_options(
        &self,
        req_id: u64,
        single_stb_insert: bool,
        single_table_bind_once: bool,
    ) -> RawResult<()> {
        self.inner
            .clone()
            .init_with_options(req_id, single_stb_insert, single_table_bind_once)
            .await
    }

    async fn init(&self) -> RawResult<()> {
        self.inner.clone().init().await
    }

    async fn prepare<S: AsRef<str> + Send>(&self, sql: S) -> RawResult<()> {
        self.inner.prepare(sql).await
    }

    async fn bind(&self, params: &[Stmt2BindParam]) -> RawResult<()> {
        self.inner.bind(params).await
    }

    pub async fn bind_bytes(&self, req_id: ReqId, bytes: Vec<u8>) -> RawResult<()> {
        self.inner.bind_bytes(req_id, bytes).await
    }

    async fn exec(&self) -> RawResult<usize> {
        self.inner.exec().await
    }

    async fn result_set(&self) -> RawResult<ResultSet> {
        self.inner.result_set().await
    }

    pub fn is_insert(&self) -> Option<bool> {
        Some(self.inner.is_insert())
    }

    pub fn fields(&self) -> Option<Vec<Stmt2Field>> {
        block_in_place_or_global(self.inner.fields.read()).clone()
    }

    pub fn fields_count(&self) -> Option<usize> {
        Some(self.inner.fields_count.load(Ordering::Relaxed))
    }

    pub fn affected_rows(&self) -> usize {
        self.inner.affected_rows.load(Ordering::Relaxed)
    }

    pub fn affected_rows_once(&self) -> usize {
        self.inner.affected_rows_once()
    }

    pub fn stmt_id(&self) -> StmtId {
        self.inner.stmt_id()
    }
}

impl Stmt2Bindable<super::Taos> for Stmt2 {
    fn init(taos: &super::Taos) -> RawResult<Self> {
        let stmt2 = Self::new(taos.client_cloned());
        block_in_place_or_global(stmt2.init())?;
        Ok(stmt2)
    }

    fn prepare(&mut self, sql: &str) -> RawResult<&mut Self> {
        block_in_place_or_global(Stmt2::prepare(self, sql))?;
        Ok(self)
    }

    fn bind(&mut self, params: &[Stmt2BindParam]) -> RawResult<&mut Self> {
        block_in_place_or_global(Stmt2::bind(self, params))?;
        Ok(self)
    }

    fn exec(&mut self) -> RawResult<usize> {
        block_in_place_or_global(Stmt2::exec(self))
    }

    fn affected_rows(&self) -> usize {
        self.affected_rows()
    }

    fn result_set(&self) -> RawResult<<Taos as Queryable>::ResultSet> {
        block_in_place_or_global(self.result_set())
    }
}

#[async_trait::async_trait]
impl Stmt2AsyncBindable<super::Taos> for Stmt2 {
    async fn init(taos: &super::Taos) -> RawResult<Self> {
        let stmt2 = Self::new(taos.client_cloned());
        stmt2.init().await?;
        Ok(stmt2)
    }

    async fn prepare(&mut self, sql: &str) -> RawResult<&mut Self> {
        Stmt2::prepare(self, sql).await?;
        Ok(self)
    }

    async fn bind(&mut self, params: &[Stmt2BindParam]) -> RawResult<&mut Self> {
        Stmt2::bind(self, params).await?;
        Ok(self)
    }

    async fn exec(&mut self) -> RawResult<usize> {
        Stmt2::exec(self).await
    }

    async fn affected_rows(&self) -> usize {
        self.affected_rows()
    }

    async fn result_set(&self) -> RawResult<<Taos as AsyncQueryable>::AsyncResultSet> {
        self.result_set().await
    }
}

#[cfg(test)]
mod tests;

#[cfg(feature = "rustls-ring-crypto-provider")]
#[cfg(test)]
mod cloud_tests;

#[cfg(test)]
mod recover_tests;
