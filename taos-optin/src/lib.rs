use std::{
    cell::UnsafeCell,
    ffi::{c_char, CStr, CString},
    sync::Arc,
    time::Duration,
};

use anyhow::Context;
use once_cell::sync::OnceCell;
use raw::{ApiEntry, BlockState, RawRes, RawTaos};
use tracing::warn;

use taos_query::{
    prelude::tokio::time,
    prelude::{Field, Precision, RawBlock, RawMeta, RawResult},
    util::Edition,
};

const MAX_CONNECT_RETRIES: u8 = 2;

mod into_c_str;
mod raw;
mod stmt;

#[allow(non_camel_case_types)]
pub(crate) mod types;

pub mod tmq;
pub use stmt::Stmt;
pub use tmq::{Consumer, TmqBuilder};

pub mod prelude {
    pub use super::{Consumer, ResultSet, Stmt, Taos, TaosBuilder, TmqBuilder};

    pub use taos_query::prelude::*;

    pub mod sync {
        pub use crate::{Consumer, ResultSet, Stmt, Taos, TaosBuilder, TmqBuilder};
        pub use taos_query::prelude::sync::*;
    }
}

#[macro_export(local_inner_macros)]
macro_rules! err_or {
    ($res:ident, $code:expr, $ret:expr) => {
        unsafe {
            let code: taos_query::prelude::Code = { $code }.into();
            if code.success() {
                Ok($ret)
            } else {
                Err(taos_query::prelude::RawError::new(code, $res.err_as_str()))
            }
        }
    };

    ($res:ident, $code:expr) => {{
        err_or!($res, $code, ())
    }};
    ($code:expr, $ret:expr) => {
        unsafe {
            let code: Code = { $code }.into();
            if code.success() {
                Ok($ret)
            } else {
                Err(RawError::from_code(code))
            }
        }
    };

    ($code:expr) => {
        err_or!($code, ())
    };
}

#[derive(Debug)]
pub struct Taos {
    raw: RawTaos,
}

impl Drop for Taos {
    fn drop(&mut self) {
        self.raw.close();
    }
}

impl taos_query::Queryable for Taos {
    type ResultSet = ResultSet;

    fn query<T: AsRef<str>>(&self, sql: T) -> RawResult<Self::ResultSet> {
        tracing::trace!("Query with SQL: {}", sql.as_ref());
        self.raw.query(sql.as_ref()).map(ResultSet::new)
    }

    fn query_with_req_id<T: AsRef<str>>(
        &self,
        _sql: T,
        _req_id: u64,
    ) -> RawResult<Self::ResultSet> {
        tracing::trace!("Query with SQL: {}", _sql.as_ref());
        self.raw
            .query_with_req_id(_sql.as_ref(), _req_id)
            .map(ResultSet::new)
    }

    fn write_raw_meta(&self, meta: &RawMeta) -> RawResult<()> {
        let raw = meta.as_raw_data_t();
        self.raw.write_raw_meta(raw)
    }

    fn write_raw_block(&self, raw: &RawBlock) -> RawResult<()> {
        self.raw.write_raw_block(raw)
    }

    fn write_raw_block_with_req_id(&self, raw: &RawBlock, req_id: u64) -> RawResult<()> {
        self.raw.write_raw_block_with_req_id(raw, req_id)
    }

    fn put(&self, data: &taos_query::common::SmlData) -> RawResult<()> {
        self.raw.put(data)
    }

    fn table_vgroup_id(&self, db: &str, table: &str) -> Option<i32> {
        self.raw.get_table_vgroup_id(db, table).ok()
    }

    fn tables_vgroup_ids<T: AsRef<str>>(&self, db: &str, tables: &[T]) -> Option<Vec<i32>> {
        self.raw.get_tables_vgroup_ids(db, tables).ok()
    }
}

#[async_trait::async_trait]
impl taos_query::AsyncQueryable for Taos {
    type AsyncResultSet = ResultSet;

    async fn query<T: AsRef<str> + Send + Sync>(&self, sql: T) -> RawResult<Self::AsyncResultSet> {
        tracing::trace!("Async query with SQL: {}", sql.as_ref());

        match self.raw.query_async(sql.as_ref()).await {
            Err(err) if err.code() == 0x2603 => {
                self.raw.query_async(sql.as_ref()).await.map(ResultSet::new)
            }
            Err(err) => Err(err),
            Ok(raw) => Ok(ResultSet::new(raw)),
        }
    }

    async fn query_with_req_id<T: AsRef<str> + Send + Sync>(
        &self,
        _sql: T,
        _req_id: u64,
    ) -> RawResult<Self::AsyncResultSet> {
        self.raw
            .query_with_req_id(_sql.as_ref(), _req_id)
            .map(ResultSet::new)
    }

    async fn write_raw_meta(&self, meta: &taos_query::common::RawMeta) -> RawResult<()> {
        self.raw.write_raw_meta(meta.as_raw_data_t())
    }

    async fn write_raw_block(&self, block: &RawBlock) -> RawResult<()> {
        self.raw.write_raw_block(block)
    }

    async fn write_raw_block_with_req_id(&self, block: &RawBlock, req_id: u64) -> RawResult<()> {
        self.raw.write_raw_block_with_req_id(block, req_id)
    }

    async fn put(&self, data: &taos_query::common::SmlData) -> RawResult<()> {
        self.raw.put(data)
    }

    async fn table_vgroup_id(&self, db: &str, table: &str) -> Option<i32> {
        self.raw.get_table_vgroup_id(db, table).ok()
    }

    async fn tables_vgroup_ids<T: AsRef<str> + Sync>(
        &self,
        db: &str,
        tables: &[T],
    ) -> Option<Vec<i32>> {
        self.raw.get_tables_vgroup_ids(db, tables).ok()
    }
}

/// Connection builder.
///
/// ## Examples
///
/// ### Synchronous
///
/// ```rust
/// use taos_optin::prelude::sync::*;
/// fn main() -> anyhow::Result<()> {
///     let builder = TaosBuilder::from_dsn("taos://localhost:6030")?;
///     let taos = builder.build()?;
///     let mut query = taos.query("show databases")?;
///     for row in query.rows() {
///         println!("{:?}", row?.into_values());
///     }
///     Ok(())
/// }
/// ```
///
/// ### Async
///
/// ```rust
/// use taos_optin::prelude::*;
///
/// #[tokio::main]
/// async fn main() -> anyhow::Result<()> {
///     let builder = TaosBuilder::from_dsn("taos://localhost:6030")?;
///     let taos = builder.build().await?;
///     let mut query = taos.query("show databases").await?;
///
///     while let Some(row) = query.rows().try_next().await? {
///         println!("{:?}", row.into_values());
///     }
///     Ok(())
/// }
/// #
/// ```
#[derive(Debug)]
pub struct TaosBuilder {
    // dsn: Dsn,
    auth: Auth,
    lib: Arc<ApiEntry>,
    inner_conn: OnceCell<Taos>,
    server_version: OnceCell<String>,
}
impl TaosBuilder {
    fn inner_connection(&self) -> RawResult<&Taos> {
        if let Some(taos) = self.inner_conn.get() {
            Ok(taos)
        } else {
            let ptr = self
                .lib
                .connect_with_retries(&self.auth, self.auth.max_retries())?;

            let raw = RawTaos::new(self.lib.clone(), ptr)?;
            let taos = Ok(Taos { raw });
            self.inner_conn.get_or_try_init(|| taos)
        }
    }
}

#[derive(Debug, Default)]
struct Auth {
    host: Option<CString>,
    user: Option<CString>,
    pass: Option<CString>,
    db: Option<CString>,
    port: u16,
    max_retries: u8,
}

impl Auth {
    pub(crate) fn host(&self) -> Option<&CStr> {
        self.host.as_deref()
    }
    pub(crate) fn host_as_ptr(&self) -> *const c_char {
        self.host().map_or_else(std::ptr::null, |s| s.as_ptr())
    }
    pub(crate) fn user(&self) -> Option<&CStr> {
        self.user.as_deref()
    }
    pub(crate) fn user_as_ptr(&self) -> *const c_char {
        self.user().map_or_else(std::ptr::null, |s| s.as_ptr())
    }
    pub(crate) fn password(&self) -> Option<&CStr> {
        self.pass.as_deref()
    }
    pub(crate) fn password_as_ptr(&self) -> *const c_char {
        self.password().map_or_else(std::ptr::null, |s| s.as_ptr())
    }
    pub(crate) fn database(&self) -> Option<&CStr> {
        self.db.as_deref()
    }
    pub(crate) fn database_as_ptr(&self) -> *const c_char {
        self.database().map_or_else(std::ptr::null, |s| s.as_ptr())
    }
    pub(crate) fn port(&self) -> u16 {
        self.port
    }
    pub(crate) fn max_retries(&self) -> u8 {
        self.max_retries
    }
}

impl taos_query::TBuilder for TaosBuilder {
    type Target = Taos;

    fn available_params() -> &'static [&'static str] {
        const PARAMS: &[&str] = &["configDir", "libraryPath"];
        PARAMS
    }

    fn from_dsn<D: taos_query::IntoDsn>(dsn: D) -> RawResult<Self> {
        let mut dsn = dsn.into_dsn()?;

        let lib = if let Some(path) = dsn.params.remove("libraryPath") {
            tracing::trace!("using library path: {path}");
            ApiEntry::dlopen(path).map_err(|err| taos_query::RawError::any(err))?
        } else {
            tracing::trace!("using default library of taos");
            ApiEntry::open_default().map_err(|err| taos_query::RawError::any(err))?
        };
        let mut auth = Auth::default();
        // let mut builder = TaosBuilder::default();
        if let Some(addr) = dsn.addresses.first() {
            if let Some(host) = &addr.host {
                auth.host.replace(CString::new(host.as_str()).unwrap());
            }
            if let Some(port) = addr.port {
                auth.port = port;
            }
        }
        if let Some(db) = dsn.subject.as_deref() {
            auth.db.replace(CString::new(db).unwrap());
        }
        if let Some(user) = dsn.username.as_deref() {
            auth.user.replace(CString::new(user).unwrap());
        }
        if let Some(pass) = dsn.password.as_deref() {
            auth.pass.replace(CString::new(pass).unwrap());
        }
        let params = &dsn.params;
        if let Some(dir) = params.get("configDir") {
            lib.options(types::TSDB_OPTION::ConfigDir, dir);
        }

        lib.options(types::TSDB_OPTION::ShellActivityTimer, "3600");

        if let Some(max_retries) = params.get("maxRetries") {
            auth.max_retries = max_retries.parse().unwrap_or(MAX_CONNECT_RETRIES);
        } else {
            auth.max_retries = MAX_CONNECT_RETRIES;
        }

        Ok(Self {
            // dsn,
            auth,
            lib: Arc::new(lib),
            inner_conn: OnceCell::new(),
            server_version: OnceCell::new(),
        })
    }

    fn client_version() -> &'static str {
        "dynamic"
    }

    fn ping(&self, conn: &mut Self::Target) -> RawResult<()> {
        conn.raw.query("select server_status()")?;
        Ok(())
    }

    fn ready(&self) -> bool {
        true
    }

    fn build(&self) -> RawResult<Self::Target> {
        let ptr = self
            .lib
            .connect_with_retries(&self.auth, self.auth.max_retries())?;

        let raw = RawTaos::new(self.lib.clone(), ptr)?;
        Ok(Taos { raw })
    }

    fn server_version(&self) -> RawResult<&str> {
        if let Some(v) = self.server_version.get() {
            Ok(v.as_str())
        } else {
            let conn = self.inner_connection()?;
            use taos_query::prelude::sync::Queryable;
            let v: String = Queryable::query_one(conn, "select server_version()")?.unwrap();
            Ok(match self.server_version.try_insert(v) {
                Ok(v) => v.as_str(),
                Err((v, _)) => v.as_str(),
            })
        }
    }

    fn is_enterprise_edition(&self) -> RawResult<bool> {
        let taos = self.inner_connection()?;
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
                warn!("Can't check enterprise edition with either \"show cluster\" or \"show grants\"");
                Edition::new("unknown", true)
            }
        };
        Ok(edition.is_enterprise_edition())
    }

    fn get_edition(&self) -> RawResult<Edition> {
        let taos = self.inner_connection()?;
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
                    !(expired.trim() == "false" || expired.trim() == "unlimited"),
                )
            } else {
                warn!("Can't check enterprise edition with either \"show cluster\" or \"show grants\"");
                Edition::new("unknown", true)
            }
        };
        Ok(edition)
    }
}

#[async_trait::async_trait]
impl taos_query::AsyncTBuilder for TaosBuilder {
    type Target = Taos;

    fn from_dsn<D: taos_query::IntoDsn>(dsn: D) -> RawResult<Self> {
        let mut dsn = dsn.into_dsn()?;

        let lib = if let Some(path) = dsn.params.remove("libraryPath") {
            tracing::trace!("using library path: {path}");
            ApiEntry::dlopen(path).map_err(|err| taos_query::RawError::any(err))?
        } else {
            tracing::trace!("using default library of taos");
            ApiEntry::open_default().map_err(|err| taos_query::RawError::any(err))?
        };
        let mut auth = Auth::default();
        // let mut builder = TaosBuilder::default();
        if let Some(addr) = dsn.addresses.first() {
            if let Some(host) = &addr.host {
                auth.host.replace(CString::new(host.as_str()).unwrap());
            }
            if let Some(port) = addr.port {
                auth.port = port;
            }
        }
        if let Some(db) = dsn.subject.as_deref() {
            auth.db.replace(CString::new(db).unwrap());
        }
        if let Some(user) = dsn.username.as_deref() {
            auth.user.replace(CString::new(user).unwrap());
        }
        if let Some(pass) = dsn.password.as_deref() {
            auth.pass.replace(CString::new(pass).unwrap());
        }
        let params = &dsn.params;
        if let Some(dir) = params.get("configDir") {
            lib.options(types::TSDB_OPTION::ConfigDir, dir);
        }

        lib.options(types::TSDB_OPTION::ShellActivityTimer, "3600");

        if let Some(max_retries) = params.get("maxRetries") {
            auth.max_retries = max_retries.parse().unwrap_or(MAX_CONNECT_RETRIES);
        } else {
            auth.max_retries = MAX_CONNECT_RETRIES;
        }

        Ok(Self {
            // dsn,
            auth,
            lib: Arc::new(lib),
            inner_conn: OnceCell::new(),
            server_version: OnceCell::new(),
        })
    }

    fn client_version() -> &'static str {
        "dynamic"
    }

    async fn ping(&self, _: &mut Self::Target) -> RawResult<()> {
        // use taos_query::prelude::AsyncQueryable;
        // conn.query("select server_status()").await?;
        Ok(())
    }

    async fn ready(&self) -> bool {
        true
    }

    async fn build(&self) -> RawResult<Self::Target> {
        let ptr = self
            .lib
            .connect_with_retries(&self.auth, self.auth.max_retries())?;

        let raw = RawTaos::new(self.lib.clone(), ptr)?;
        Ok(Taos { raw })
    }

    async fn server_version(&self) -> RawResult<&str> {
        if let Some(v) = self.server_version.get() {
            Ok(v.as_str())
        } else {
            let conn = self.inner_connection()?;
            use taos_query::prelude::AsyncQueryable;
            let v: String = AsyncQueryable::query_one(conn, "select server_version()")
                .await?
                .unwrap();
            Ok(match self.server_version.try_insert(v) {
                Ok(v) => v.as_str(),
                Err((v, _)) => v.as_str(),
            })
        }
    }

    async fn is_enterprise_edition(&self) -> RawResult<bool> {
        let taos = self.inner_connection()?;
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
                warn!("Can't check enterprise edition with either \"show cluster\" or \"show grants\"");
                Edition::new("unknown", true)
            }
        };
        Ok(edition.is_enterprise_edition())
    }

    async fn get_edition(&self) -> RawResult<Edition> {
        let taos = self.inner_connection()?;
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
                    !(expired.trim() == "false" || expired.trim() == "unlimited"),
                )
            } else {
                warn!("Can't check enterprise edition with either \"show cluster\" or \"show grants\"");
                Edition::new("unknown", true)
            }
        };
        Ok(edition)
    }
}

#[derive(Debug)]
pub struct ResultSet {
    raw: RawRes,
    fields: OnceCell<Vec<Field>>,
    summary: UnsafeCell<(usize, usize)>,
    state: Arc<UnsafeCell<BlockState>>,
}

impl ResultSet {
    fn new(raw: RawRes) -> Self {
        Self {
            raw,
            fields: OnceCell::new(),
            summary: UnsafeCell::new((0, 0)),
            state: Arc::new(UnsafeCell::new(BlockState::default())),
        }
    }

    fn precision(&self) -> Precision {
        self.raw.precision()
    }

    fn fields(&self) -> &[Field] {
        self.fields.get_or_init(|| self.raw.fetch_fields())
    }

    fn update_summary(&mut self, nrows: usize) {
        let summary = self.summary.get_mut();
        summary.0 += 1;
        summary.1 += nrows;
    }

    pub(crate) fn summary(&self) -> &(usize, usize) {
        unsafe { &*self.summary.get() }
    }

    pub(crate) fn affected_rows(&self) -> i32 {
        self.raw.affected_rows() as _
    }
}

impl taos_query::Fetchable for ResultSet {
    fn affected_rows(&self) -> i32 {
        self.affected_rows()
    }

    fn precision(&self) -> Precision {
        self.precision()
    }

    fn fields(&self) -> &[Field] {
        self.fields()
    }

    fn summary(&self) -> (usize, usize) {
        *self.summary()
    }

    fn update_summary(&mut self, nrows: usize) {
        self.update_summary(nrows)
    }

    fn fetch_raw_block(&mut self) -> RawResult<Option<RawBlock>> {
        self.raw.fetch_raw_block(self.fields())
    }
}

impl taos_query::AsyncFetchable for ResultSet {
    fn affected_rows(&self) -> i32 {
        self.affected_rows()
    }

    fn precision(&self) -> Precision {
        self.precision()
    }

    fn fields(&self) -> &[Field] {
        self.fields()
    }

    fn summary(&self) -> (usize, usize) {
        *self.summary()
    }

    fn fetch_raw_block(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<RawResult<Option<RawBlock>>> {
        self.raw
            .fetch_raw_block_async(self.fields(), self.precision(), &self.state, cx)
    }

    fn update_summary(&mut self, nrows: usize) {
        self.update_summary(nrows)
    }
}

impl Drop for ResultSet {
    fn drop(&mut self) {
        self.raw.free_result();
    }
}

unsafe impl Send for ResultSet {}
unsafe impl Sync for ResultSet {}

#[cfg(test)]
pub(crate) mod constants {
    // pub const DSN_V2: &str = "taos://localhost:16030?libraryPath=tests/libs/libtaos.so.2.6.0.16";
    // pub const DSN_V3: &str = "taos://localhost:26030?libraryPath=tests/libs/libtaos.so.3.0.1.5";
    pub const DSN_V2: &str = "taos://localhost:6030";
    pub const DSN_V3: &str = "taos://localhost:6030";
}

#[cfg(test)]
mod tests;
