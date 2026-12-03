use rows::{ws_fetch_raw_block, ws_free_result, ws_get_value_in_block};
use std::cell::RefCell;
use std::ffi::{c_void, CStr, CString};
use std::fmt::{Debug, Display};
use std::os::raw::{c_char, c_int};
use std::str::Utf8Error;
use std::string::FromUtf8Error;
use std::sync::OnceLock;
use std::thread;
use std::time::Duration;

use bytes::Bytes;
use taos_error::Code;
use taos_query::common::{
    Field, Precision, RawBlock as Block, SchemalessPrecision, SchemalessProtocol, SmlDataBuilder,
    SmlDataBuilderError, Timestamp, Ty,
};
use taos_query::prelude::RawError;
use taos_query::util::{hex, InlineBytes, InlineNChar, InlineStr};
use taos_query::{DsnError, Fetchable, Queryable, TBuilder};
use taos_ws::consumer::Offset;
pub use taos_ws::query::asyn::WS_ERROR_NO;
use taos_ws::query::{Error, ResultSet, Taos};
use taos_ws::TaosBuilder;

pub mod stmt;
pub mod tmq;

use tmq::WsTmqResultSet;

const MAX_ERROR_MSG_LEN: usize = 4096;
const EMPTY: &CStr = unsafe { CStr::from_bytes_with_nul_unchecked(b"\0") };
thread_local! {
    static C_ERROR_CONTAINER: RefCell<[u8; MAX_ERROR_MSG_LEN]> = const { RefCell::new([0; MAX_ERROR_MSG_LEN]) };
    static C_ERRNO: RefCell<i32> = const { RefCell::new(0) };
}

fn get_err_code_fromated(err_code: i32) -> i32 {
    if err_code >= 0 {
        let uerror_code: u32 = err_code as _;
        return (uerror_code | 0x80000000) as i32;
    }
    err_code
}

unsafe fn set_error_and_get_code(ws_err: WsError) -> i32 {
    C_ERRNO.with(|c_errno| {
        let err_num: u32 = ws_err.code.into();
        *c_errno.borrow_mut() = (err_num | 0x80000000) as i32;
    });
    C_ERROR_CONTAINER.with(|container| {
        let mut container_ref = container.borrow_mut();
        let bytes = ws_err.message.as_bytes();
        let length = bytes.len().min(MAX_ERROR_MSG_LEN - 1);
        container_ref[..length].copy_from_slice(&bytes[..length]);
        container_ref[length] = 0;
    });
    get_c_errno()
}

fn get_c_errno() -> i32 {
    C_ERRNO.with(|c_errno| *c_errno.borrow())
}

fn get_c_error_str() -> *const c_char {
    C_ERROR_CONTAINER.with(|container| {
        let container = container.borrow();
        let slice = &container[..container.len()];
        slice.as_ptr() as _
    })
}

#[allow(unused)]
unsafe fn clear_error_info() {
    C_ERRNO.with(|c_errno| {
        *c_errno.borrow_mut() = 0;
    });
    C_ERROR_CONTAINER.with(|container| {
        let bytes = b"";
        let length = bytes.len().min(MAX_ERROR_MSG_LEN - 1); // make sure the size max, and keep last byte for '\0'
        container.borrow_mut()[..length].copy_from_slice(&bytes[..length]);
        container.borrow_mut()[length] = 0; // add c str last '\0'
    });
}

#[repr(C)]
#[allow(non_camel_case_types)]
pub enum WS_TSDB_SML_PROTOCOL_TYPE {
    WS_TSDB_SML_UNKNOWN_PROTOCOL = 0,
    WS_TSDB_SML_LINE_PROTOCOL = 1,
    WS_TSDB_SML_TELNET_PROTOCOL = 2,
    WS_TSDB_SML_JSON_PROTOCOL = 3,
}

#[repr(C)]
#[allow(non_camel_case_types)]
pub enum WS_TSDB_SML_TIMESTAMP_TYPE {
    WS_TSDB_SML_TIMESTAMP_NOT_CONFIGURED = 0,
    WS_TSDB_SML_TIMESTAMP_HOURS,
    WS_TSDB_SML_TIMESTAMP_MINUTES,
    WS_TSDB_SML_TIMESTAMP_SECONDS,
    WS_TSDB_SML_TIMESTAMP_MILLI_SECONDS,
    WS_TSDB_SML_TIMESTAMP_MICRO_SECONDS,
    WS_TSDB_SML_TIMESTAMP_NANO_SECONDS,
}

/// Opaque type definition for websocket connection.
#[allow(non_camel_case_types)]
pub type WS_TAOS = c_void;

/// Opaque type definition for websocket result set.
#[allow(non_camel_case_types)]
pub type WS_RES = c_void;

/// Opaque type definition for websocket row.
#[allow(non_camel_case_types)]
pub type WS_ROW = *const *const c_void;

#[derive(Debug)]
pub struct WsError {
    code: Code,
    message: CString,
    source: Option<Box<dyn std::error::Error + 'static>>,
}

#[derive(Debug)]
pub struct WsMaybeError<T> {
    error: Option<WsError>,
    data: *mut T,
    type_id: &'static str,
}

pub type WsResult<T> = Result<T, WsError>;

type WsTaos = Result<Taos, WsError>;

/// Only useful for developers who use along with TDengine 2.x `TAOS_FIELD` struct.
/// It means that the struct has the same memory layout with the `TAOS_FIELD` struct
/// in taos.h of TDengine 2.x
#[repr(C)]
#[derive(Copy, Clone, Debug)]
#[allow(non_camel_case_types)]
pub struct WS_FIELD_V2 {
    pub name: [c_char; 65usize],
    pub r#type: u8,
    pub bytes: u16,
}

impl WS_FIELD_V2 {
    pub fn name(&self) -> &CStr {
        unsafe { CStr::from_ptr(self.name.as_ptr() as _) }
    }

    pub fn r#type(&self) -> Ty {
        self.r#type.into()
    }

    pub fn bytes(&self) -> u32 {
        self.bytes as _
    }
}

impl From<&Field> for WS_FIELD_V2 {
    fn from(field: &Field) -> Self {
        let f_name = field.name();
        let mut name = [0 as c_char; 65usize];
        unsafe {
            std::ptr::copy_nonoverlapping(f_name.as_ptr(), name.as_mut_ptr() as _, f_name.len());
        };
        Self {
            name,
            r#type: field.ty() as u8,
            bytes: field.bytes() as _,
        }
    }
}

/// Field struct that has v3-compatible memory layout, which is recommended.
#[repr(C)]
#[derive(Copy, Clone)]
#[allow(non_camel_case_types)]
pub struct WS_FIELD {
    pub name: [c_char; 65usize],
    pub r#type: u8,
    pub bytes: u32,
}

impl WS_FIELD {
    pub fn name(&self) -> &CStr {
        unsafe { CStr::from_ptr(self.name.as_ptr() as _) }
    }

    pub fn r#type(&self) -> Ty {
        self.r#type.into()
    }

    pub fn bytes(&self) -> u32 {
        self.bytes as _
    }
}

impl Debug for WS_FIELD {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WS_FIELD")
            .field("name", &self.name())
            .field("type", &self.r#type)
            .field("bytes", &self.bytes)
            .finish()
    }
}

impl From<&Field> for WS_FIELD {
    fn from(field: &Field) -> Self {
        let f_name = field.name();
        let mut name = [0 as c_char; 65usize];
        unsafe {
            std::ptr::copy_nonoverlapping(f_name.as_ptr(), name.as_mut_ptr() as _, f_name.len());
        };
        Self {
            name,
            r#type: field.ty() as u8,
            bytes: field.bytes(),
        }
    }
}

#[derive(Debug)]
pub struct ROW {
    /// Data is used to hold the row data
    data: Vec<*const c_void>,
    /// Current row to get
    current_row: usize,
}

#[derive(Debug)]
pub struct WsSchemalessResultSet {
    affected_rows: i64,
    precision: Precision,
    timing: Duration,
}

#[derive(Debug)]
struct WsSqlResultSet {
    rs: ResultSet,
    block: Option<Block>,
    fields: Vec<WS_FIELD>,
    fields_v2: Vec<WS_FIELD_V2>,
    row: ROW,
}

#[derive(Debug)]
enum WsResultSet {
    Sql(WsSqlResultSet),
    Schemaless(WsSchemalessResultSet),
    Tmq(WsTmqResultSet),
}

trait WsResultSetTrait {
    fn tmq_get_topic_name(&self) -> *const c_char;
    fn tmq_get_db_name(&self) -> *const c_char;
    fn tmq_get_table_name(&self) -> *const c_char;
    fn tmq_get_vgroup_offset(&self) -> i64;
    fn tmq_get_vgroup_id(&self) -> i32;
    fn tmq_get_offset(&self) -> Offset;

    fn precision(&self) -> Precision;

    fn affected_rows(&self) -> i32;

    fn affected_rows64(&self) -> i64;

    fn num_of_fields(&self) -> i32;

    fn get_fields(&mut self) -> *const WS_FIELD;
    fn get_fields_v2(&mut self) -> *const WS_FIELD_V2;

    unsafe fn fetch_block(&mut self, ptr: *mut *const c_void, rows: *mut i32) -> Result<(), Error>;

    unsafe fn fetch_row(&mut self) -> Result<WS_ROW, Error>;

    unsafe fn get_raw_value(&mut self, row: usize, col: usize) -> (Ty, u32, *const c_void);

    fn take_timing(&mut self) -> Duration;

    fn stop_query(&mut self);
}

unsafe fn connect_with_dsn(dsn: *const c_char) -> WsTaos {
    let dsn = if dsn.is_null() {
        CStr::from_bytes_with_nul(b"taos://localhost:6041\0").unwrap()
    } else {
        CStr::from_ptr(dsn)
    };

    let dsn = dsn.to_str()?;
    let builder = TaosBuilder::from_dsn(dsn)?;

    if cfg!(all(windows, target_pointer_width = "32")) {
        tracing::debug!(
            "Connecting with dsn: {dsn}, using thread to avoid stack overflow on 32-bit Windows"
        );

        let stack_size = 4 * 1024 * 1024;

        let handle = thread::Builder::new()
            .stack_size(stack_size)
            .spawn(move || {
                let result = builder.build();
                match result {
                    Ok(mut taos) => {
                        builder.ping(&mut taos)?;
                        Ok(taos)
                    }
                    Err(e) => Err(e),
                }
            })
            .expect("Failed to spawn thread");

        let result = handle.join().expect("Thread panicked");
        match result {
            Ok(taos) => Ok(taos),
            Err(e) => Err(WsError::new(Code::FAILED, &format!("{e}"))),
        }
    } else {
        let mut taos = builder.build()?;
        builder.ping(&mut taos)?;
        Ok(taos)
    }
}

/// Enable inner log to stdout with para log_level.
///
/// # Example
///
/// ```c
/// ws_enable_log("debug");
/// ```
#[no_mangle]
pub unsafe extern "C" fn ws_enable_log(log_level: *const c_char) -> i32 {
    static ONCE_INIT: std::sync::Once = std::sync::Once::new();

    let log_level = if log_level.is_null() {
        "info"
    } else if let Ok(log_level_str) = CStr::from_ptr(log_level).to_str() {
        log_level_str
    } else {
        return set_error_and_get_code(WsError::new(
            Code::INVALID_PARA,
            "log_level is not a valid string",
        ));
    };

    ONCE_INIT.call_once(|| {
        let mut builder = pretty_env_logger::formatted_timed_builder();
        builder.format_timestamp_nanos();
        builder.parse_filters(log_level);
        let _ = builder.try_init();
    });

    Code::SUCCESS.into()
}

#[no_mangle]
pub extern "C" fn ws_data_type(r#type: i32) -> *const c_char {
    match Ty::from_u8_option(r#type as _) {
        Some(ty) => ty.tsdb_name(),
        None => std::ptr::null(),
    }
}

/// Connect via dsn string, returns NULL if failed.
///
/// Remember to check the return pointer is null and get error details.
///
/// # Example
///
/// ```c
/// char* dsn = "taos://localhost:6041";
/// WS_TAOS* taos = ws_connect(dsn);
/// if (taos == NULL) {
///   int errno = ws_errno(NULL);
///   char* errstr = ws_errstr(NULL);
///   printf("Connection failed[%d]: %s", errno, errstr);
///   exit(-1);
/// }
/// ```
#[no_mangle]
pub unsafe extern "C" fn ws_connect(dsn: *const c_char) -> *mut WS_TAOS {
    match connect_with_dsn(dsn) {
        Ok(client) => Box::into_raw(Box::new(client)) as _,
        Err(err) => {
            set_error_and_get_code(err);
            std::ptr::null_mut()
        }
    }
}

#[no_mangle]
#[allow(static_mut_refs)]
/// Same to taos_get_server_info, returns server version info.
pub unsafe extern "C" fn ws_get_server_info(taos: *mut WS_TAOS) -> *const c_char {
    static VERSION_INFO: OnceLock<CString> = OnceLock::new();

    if taos.is_null() {
        set_error_and_get_code(WsError::new(Code::INVALID_PARA, "taos is null"));
        return std::ptr::null();
    }

    let version_info = VERSION_INFO.get_or_init(|| {
        if let Some(taos) = (taos as *mut Taos).as_mut() {
            CString::new(taos.version().as_bytes()).unwrap()
        } else {
            CString::new("").unwrap()
        }
    });

    version_info.as_ptr()
}

#[no_mangle]
/// Same to taos_close. This should always be called after everything done with the connection.
pub unsafe extern "C" fn ws_close(taos: *mut WS_TAOS) -> i32 {
    if !taos.is_null() {
        tracing::trace!("close connection {taos:p}");
        let client = Box::from_raw(taos as *mut Taos);
        // client.close();
        drop(client);
        return Code::SUCCESS.into();
    }
    set_error_and_get_code(WsError::new(Code::INVALID_PARA, "taos is null"))
}

unsafe fn get_req_id(taos: *const WS_TAOS) -> u64 {
    let reqid = match (taos as *const Taos).as_ref() {
        Some(client) => client.get_req_id(),
        None => return 0,
    };
    reqid
}

unsafe fn query_with_sql(
    taos: *mut WS_TAOS,
    sql: *const c_char,
    req_id: u64,
) -> WsResult<WsResultSet> {
    let client = (taos as *mut Taos)
        .as_mut()
        .ok_or(WsError::new(Code::INVALID_PARA, "client pointer is null"))?;

    let sql = CStr::from_ptr(sql).to_str()?;
    let rs = client.query_with_req_id(sql, req_id)?;
    Ok(WsResultSet::Sql(WsSqlResultSet::new(rs)))
}

unsafe fn query_with_sql_timeout(
    taos: *mut WS_TAOS,
    sql: *const c_char,
    timeout: Duration,
) -> WsResult<WsResultSet> {
    let _ = timeout;
    let client = (taos as *mut Taos)
        .as_mut()
        .ok_or(WsError::new(Code::INVALID_PARA, "client pointer it null"))?;

    let sql = CStr::from_ptr(sql as _).to_str()?;
    let rs = client.query(sql)?;
    Ok(WsResultSet::Sql(WsSqlResultSet::new(rs)))
}

#[no_mangle]
/// Query with a sql command, returns pointer to result set.
///
/// Please always use `ws_errno` to check it work and `ws_free_result` to free memory.
pub unsafe extern "C" fn ws_query(taos: *mut WS_TAOS, sql: *const c_char) -> *mut WS_RES {
    ws_query_with_reqid(taos, sql, get_req_id(taos))
}

#[no_mangle]
pub unsafe extern "C" fn ws_query_with_reqid(
    taos: *mut WS_TAOS,
    sql: *const c_char,
    req_id: u64,
) -> *mut WS_RES {
    tracing::trace!("query {:?}, req_id {:?}", CStr::from_ptr(sql), req_id);
    let res: WsMaybeError<WsResultSet> = query_with_sql(taos, sql, req_id).into();
    tracing::trace!("query done: {:?}", res);
    Box::into_raw(Box::new(res)) as _
}

#[no_mangle]
pub unsafe extern "C" fn ws_stop_query(rs: *mut WS_RES) -> i32 {
    match (rs as *mut WsMaybeError<WsResultSet>)
        .as_mut()
        .and_then(|s| s.safe_deref_mut())
    {
        Some(rs) => {
            rs.stop_query();
            Code::SUCCESS.into()
        }
        _ => set_error_and_get_code(WsError::new(Code::INVALID_PARA, "object is invalid")),
    }
}

#[no_mangle]
/// Query a sql with timeout.
///
/// Please always use `ws_errno` to check it work and `ws_free_result` to free memory.
pub unsafe extern "C" fn ws_query_timeout(
    taos: *mut WS_TAOS,
    sql: *const c_char,
    seconds: u32,
) -> *mut WS_RES {
    let res: WsMaybeError<WsResultSet> =
        query_with_sql_timeout(taos, sql, Duration::from_secs(seconds as _)).into();
    Box::into_raw(Box::new(res)) as _
}

/// Get taosc execution timing duration as nanoseconds.
#[no_mangle]
pub unsafe extern "C" fn ws_take_timing(rs: *mut WS_RES) -> i64 {
    match (rs as *mut WsMaybeError<WsResultSet>)
        .as_mut()
        .and_then(|s| s.safe_deref_mut())
    {
        Some(rs) => rs.take_timing().as_nanos() as _,
        _ => set_error_and_get_code(WsError::new(Code::INVALID_PARA, "WS_RES is null")) as _,
    }
}

#[no_mangle]
/// Always use this to ensure that the query is executed correctly.
pub unsafe extern "C" fn ws_errno(rs: *mut WS_RES) -> i32 {
    if rs.is_null() {
        return get_c_errno();
    }
    match (rs as *mut WsMaybeError<()>)
        .as_ref()
        .and_then(WsMaybeError::errno)
    {
        Some(c) => get_err_code_fromated(c),
        _ => Code::SUCCESS.into(),
    }
}

#[no_mangle]
/// Use this method to get a formatted error string when query errno is not 0.
pub unsafe extern "C" fn ws_errstr(rs: *mut WS_RES) -> *const c_char {
    if rs.is_null() {
        if get_c_errno() == 0 {
            return EMPTY.as_ptr();
        }
        return get_c_error_str() as _;
    }
    match (rs as *mut WsMaybeError<()>)
        .as_ref()
        .and_then(WsMaybeError::errstr)
    {
        Some(e) => e,
        _ => EMPTY.as_ptr(),
    }
}

#[no_mangle]
/// Works exactly the same to taos_affected_rows.
pub unsafe extern "C" fn ws_affected_rows(rs: *const WS_RES) -> i32 {
    match (rs as *mut WsMaybeError<WsResultSet>)
        .as_ref()
        .and_then(|s| s.safe_deref())
    {
        Some(rs) => rs.affected_rows() as _,
        _ => set_error_and_get_code(WsError::new(Code::INVALID_PARA, "rs is invallid")),
    }
}

#[no_mangle]
/// Works exactly the same to taos_affected_rows64.
pub unsafe extern "C" fn ws_affected_rows64(rs: *const WS_RES) -> i64 {
    match (rs as *mut WsMaybeError<WsResultSet>)
        .as_ref()
        .and_then(|s| s.safe_deref())
    {
        Some(rs) => rs.affected_rows64() as _,
        _ => set_error_and_get_code(WsError::new(Code::INVALID_PARA, "rs is invallid")) as _,
    }
}

#[no_mangle]
/// use db.
pub unsafe extern "C" fn ws_select_db(taos: *mut WS_TAOS, db: *const c_char) -> i32 {
    tracing::trace!("db {:?}", CStr::from_ptr(db));

    let client = (taos as *mut Taos).as_mut();
    let client = match client {
        Some(t) => t,
        None => {
            return set_error_and_get_code(WsError::new(Code::INVALID_PARA, "taos is invallid"))
        }
    };

    let db = CStr::from_ptr(db).to_str();
    let db = match db {
        Ok(t) => t,
        Err(_) => {
            return set_error_and_get_code(WsError::new(Code::INVALID_PARA, "db is invallid"))
        }
    };

    let sql = format!("use {db}");
    let rs = client.query(sql);

    match rs {
        Err(e) => set_error_and_get_code(WsError::from(e)),
        _ => Code::SUCCESS.into(),
    }
}

#[no_mangle]
/// If the query is update query or not
pub unsafe extern "C" fn ws_get_client_info() -> *const c_char {
    static VERSION_INFO: OnceLock<CString> = OnceLock::new();
    VERSION_INFO
        .get_or_init(|| CString::new(env!("CARGO_PKG_VERSION")).unwrap())
        .as_ptr()
}

#[no_mangle]
/// Same to taos_get_current_db.
pub unsafe extern "C" fn ws_get_current_db(
    taos: *mut WS_TAOS,
    database: *mut c_char,
    len: c_int,
    required: *mut c_int,
) -> i32 {
    if taos.is_null() {
        return set_error_and_get_code(WsError::new(Code::INVALID_PARA, "taos is null"));
    }

    let rs = ws_query(taos, b"SELECT DATABASE()\0" as *const u8 as _);
    if rs.is_null() {
        return set_error_and_get_code(WsError::new(Code::FAILED, "query failed"));
    }

    let mut block: *const c_void = std::ptr::null();
    let mut rows = 0;
    let mut code = ws_fetch_raw_block(rs, &mut block, &mut rows);
    if code != 0 {
        ws_free_result(rs);
        return code;
    }

    let mut ty: Ty = Ty::Null;
    let mut len_actual = 0u32;
    let res = ws_get_value_in_block(rs, 0, 0, &mut ty as *mut Ty as _, &mut len_actual);
    if res.is_null() {
        ws_free_result(rs);
        return set_error_and_get_code(WsError::new(Code::FAILED, "get value failed"));
    }

    let copy_len = if len <= 0 {
        0
    } else if len_actual < len as u32 {
        len_actual as usize
    } else {
        (len - 1) as usize
    };

    std::ptr::copy_nonoverlapping(res as _, database, copy_len);
    if copy_len > 0 {
        *database.add(copy_len) = 0;
    }

    if len as u32 <= len_actual {
        *required = len_actual as _;
        code = -1;
    }

    ws_free_result(rs);

    code
}

/*  --------------------------schemaless INTERFACE------------------------------- */
#[no_mangle]
pub unsafe extern "C" fn ws_schemaless_insert_raw(
    taos: *mut WS_TAOS,
    lines: *const c_char,
    len: c_int,
    #[allow(non_snake_case)] totalRows: *mut i32,
    protocal: c_int,
    precision: c_int,
) -> *mut WS_RES {
    ws_schemaless_insert_raw_ttl_with_reqid(
        taos,
        lines,
        len,
        totalRows,
        protocal,
        precision,
        0,
        get_req_id(taos),
    )
}

#[no_mangle]
pub unsafe extern "C" fn ws_schemaless_insert_raw_with_reqid(
    taos: *mut WS_TAOS,
    lines: *const c_char,
    len: c_int,
    #[allow(non_snake_case)] totalRows: *mut i32,
    protocal: c_int,
    precision: c_int,
    reqid: u64,
) -> *mut WS_RES {
    ws_schemaless_insert_raw_ttl_with_reqid(
        taos, lines, len, totalRows, protocal, precision, 0, reqid,
    )
}

#[no_mangle]
pub unsafe extern "C" fn ws_schemaless_insert_raw_ttl(
    taos: *mut WS_TAOS,
    lines: *const c_char,
    len: c_int,
    #[allow(non_snake_case)] totalRows: *mut i32,
    protocal: c_int,
    precision: c_int,
    ttl: c_int,
) -> *mut WS_RES {
    ws_schemaless_insert_raw_ttl_with_reqid(
        taos,
        lines,
        len,
        totalRows,
        protocal,
        precision,
        ttl,
        get_req_id(taos),
    )
}

#[no_mangle]
pub unsafe extern "C" fn ws_schemaless_insert_raw_ttl_with_reqid(
    taos: *mut WS_TAOS,
    lines: *const c_char,
    len: c_int,
    #[allow(non_snake_case)] totalRows: *mut i32,
    protocal: c_int,
    precision: c_int,
    ttl: c_int,
    reqid: u64,
) -> *mut WS_RES {
    match schemaless_insert_raw(taos, lines, len, totalRows, protocal, precision, ttl, reqid) {
        Ok(rs) => {
            tracing::trace!("schemaless insert done: {:?}", rs);
            let rs: WsMaybeError<WsResultSet> = rs.into();
            Box::into_raw(Box::new(rs)) as _
        }
        Err(e) => {
            tracing::trace!("schemaless insert failed: {:?}", e);
            let error_message = format!("schemaless insert failed: {e}");
            set_error_and_get_code(WsError::new(e.code, &error_message));
            std::ptr::null_mut() as _
        }
    }
}

#[allow(clippy::too_many_arguments)]
unsafe fn schemaless_insert_raw(
    taos: *mut WS_TAOS,
    lines: *const c_char,
    len: c_int,
    _total_rows: *mut i32,
    protocal: c_int,
    precision: c_int,
    ttl: c_int,
    reqid: u64,
) -> WsResult<WsResultSet> {
    let client = (taos as *mut Taos)
        .as_mut()
        .ok_or(WsError::new(Code::INVALID_PARA, "client pointer it null"))?;

    let slice = std::slice::from_raw_parts(lines as *const u8, len as usize);

    let data = String::from_utf8(slice.to_vec())?;

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::from(protocal))
        .precision(SchemalessPrecision::from(precision))
        .data(vec![data])
        .ttl(ttl)
        .req_id(reqid)
        .build()?;

    client.put(&sml_data)?;
    let r = WsResultSet::Schemaless(WsSchemalessResultSet::new(
        0,
        Precision::Millisecond,
        Duration::from_millis(0),
    ));
    Ok(r)
}

#[cfg(test)]
pub fn init_env() {
    unsafe {
        std::env::set_var("LIBTAOSWS_LOG_LEVEL", "info");
        ws_enable_log("info\0".as_ptr() as *const c_char);
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod cloud_tests;

mod error;
mod result_set;
pub mod rows;
