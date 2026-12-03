use blocks::taos_fetch_raw_block;
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::sync::OnceLock;
use std::time::Duration;
use std::{ptr, slice};

use taos_error::Code;
use taos_query::common::{Precision, Ty};
use taos_query::util::{generate_req_id, hex, InlineBytes, InlineStr};
use taos_query::{
    block_in_place_or_global, global_tokio_runtime, Fetchable, Queryable, RawBlock as Block,
};
use taos_ws::query::Error;
use taos_ws::{Offset, Taos};
use tracing::{debug, error, Instrument};

use crate::ws::error::{
    clear_err_and_ret_succ, format_errno, set_err_and_get_code, TaosError, TaosMaybeError,
};
use crate::ws::{
    config, ResultSet, ResultSetOperations, Row, SafePtr, TaosResult, __taos_async_fn_t, TAOS,
    TAOS_FIELD, TAOS_FIELD_E, TAOS_RES, TAOS_ROW,
};

pub const TSDB_DATA_TYPE_NULL: usize = 0;
pub const TSDB_DATA_TYPE_BOOL: usize = 1;
pub const TSDB_DATA_TYPE_TINYINT: usize = 2;
pub const TSDB_DATA_TYPE_SMALLINT: usize = 3;
pub const TSDB_DATA_TYPE_INT: usize = 4;
pub const TSDB_DATA_TYPE_BIGINT: usize = 5;
pub const TSDB_DATA_TYPE_FLOAT: usize = 6;
pub const TSDB_DATA_TYPE_DOUBLE: usize = 7;
pub const TSDB_DATA_TYPE_VARCHAR: usize = 8;
pub const TSDB_DATA_TYPE_TIMESTAMP: usize = 9;
pub const TSDB_DATA_TYPE_NCHAR: usize = 10;
pub const TSDB_DATA_TYPE_UTINYINT: usize = 11;
pub const TSDB_DATA_TYPE_USMALLINT: usize = 12;
pub const TSDB_DATA_TYPE_UINT: usize = 13;
pub const TSDB_DATA_TYPE_UBIGINT: usize = 14;
pub const TSDB_DATA_TYPE_JSON: usize = 15;
pub const TSDB_DATA_TYPE_VARBINARY: usize = 16;
pub const TSDB_DATA_TYPE_DECIMAL: usize = 17;
pub const TSDB_DATA_TYPE_BLOB: usize = 18;
pub const TSDB_DATA_TYPE_MEDIUMBLOB: usize = 19;
pub const TSDB_DATA_TYPE_BINARY: usize = TSDB_DATA_TYPE_VARCHAR;
pub const TSDB_DATA_TYPE_GEOMETRY: usize = 20;
pub const TSDB_DATA_TYPE_DECIMAL64: usize = 21;
pub const TSDB_DATA_TYPE_MAX: usize = 22;

#[allow(non_camel_case_types)]
pub type __taos_notify_fn_t = extern "C" fn(param: *mut c_void, ext: *mut c_void, r#type: c_int);

#[repr(C)]
#[allow(non_snake_case)]
#[allow(non_camel_case_types)]
pub struct TAOS_VGROUP_HASH_INFO {
    pub vgId: i32,
    pub hashBegin: u32,
    pub hashEnd: u32,
}

#[repr(C)]
#[allow(non_snake_case)]
#[allow(non_camel_case_types)]
pub struct TAOS_DB_ROUTE_INFO {
    pub routeVersion: i32,
    pub hashPrefix: i16,
    pub hashSuffix: i16,
    pub hashMethod: i8,
    pub vgNum: i32,
    pub vgHash: *mut TAOS_VGROUP_HASH_INFO,
}

#[repr(C)]
#[derive(Debug, PartialEq, Eq)]
#[allow(non_camel_case_types)]
pub enum TSDB_SERVER_STATUS {
    TSDB_SRV_STATUS_UNAVAILABLE = 0,
    TSDB_SRV_STATUS_NETWORK_OK = 1,
    TSDB_SRV_STATUS_SERVICE_OK = 2,
    TSDB_SRV_STATUS_SERVICE_DEGRADED = 3,
    TSDB_SRV_STATUS_EXTING = 4,
}

impl From<i32> for TSDB_SERVER_STATUS {
    fn from(value: i32) -> Self {
        match value {
            1 => TSDB_SERVER_STATUS::TSDB_SRV_STATUS_NETWORK_OK,
            2 => TSDB_SERVER_STATUS::TSDB_SRV_STATUS_SERVICE_OK,
            3 => TSDB_SERVER_STATUS::TSDB_SRV_STATUS_SERVICE_DEGRADED,
            4 => TSDB_SERVER_STATUS::TSDB_SRV_STATUS_EXTING,
            _ => TSDB_SERVER_STATUS::TSDB_SRV_STATUS_UNAVAILABLE,
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_query(taos: *mut TAOS, sql: *const c_char) -> *mut TAOS_RES {
    taos_query_with_reqid(taos, sql, generate_req_id() as _)
}

#[no_mangle]
#[allow(non_snake_case)]
pub unsafe extern "C" fn taos_query_with_reqid(
    taos: *mut TAOS,
    sql: *const c_char,
    reqId: i64,
) -> *mut TAOS_RES {
    debug!("taos_query_with_reqid start, taos: {taos:?}, sql: {sql:?}, req_id: {reqId}");
    match query(taos, sql, reqId as u64) {
        Ok(rs) => {
            let res: TaosMaybeError<ResultSet> = rs.into();
            let res = Box::into_raw(Box::new(res)) as _;
            debug!("taos_query_with_reqid succ, res: {res:?}");
            res
        }
        Err(err) => {
            error!("taos_query_with_reqid failed, err: {err:?}");
            set_err_and_get_code(err);
            ptr::null_mut()
        }
    }
}

unsafe fn query(taos: *mut TAOS, sql: *const c_char, req_id: u64) -> TaosResult<ResultSet> {
    let taos = (taos as *mut Taos)
        .as_mut()
        .ok_or(TaosError::new(Code::INVALID_PARA, "taos is null"))?;
    let sql = CStr::from_ptr(sql).to_str()?;
    debug!("query, sql: {sql:?}");
    let rs = taos.query_with_req_id(sql, req_id)?;
    Ok(ResultSet::Query(QueryResultSet::new(rs)))
}

#[no_mangle]
pub unsafe extern "C" fn taos_fetch_row(res: *mut TAOS_RES) -> TAOS_ROW {
    fn handle_error(code: Code, msg: &str) -> TAOS_ROW {
        error!("taos_fetch_row failed, code: {code:?}, msg: {msg}");
        set_err_and_get_code(TaosError::new(code, msg));
        ptr::null_mut()
    }

    debug!("taos_fetch_row start, res: {res:?}");

    let maybe_err = match (res as *mut TaosMaybeError<ResultSet>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return handle_error(Code::INVALID_PARA, "res is null"),
    };

    let rs = match maybe_err.deref_mut() {
        Some(rs) => rs,
        None => {
            maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "res is invalid")));
            return handle_error(Code::INVALID_PARA, "res is invalid");
        }
    };

    match rs.fetch_row() {
        Ok(row) => {
            maybe_err.clear_err();
            debug!("taos_fetch_row succ, row: {row:?}");
            row
        }
        Err(err) => {
            let code = err.errno();
            let msg = err.errstr();
            maybe_err.with_err(Some(TaosError::new(code, &msg)));
            handle_error(code, &msg)
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_result_precision(res: *mut TAOS_RES) -> c_int {
    debug!("taos_result_precision start, res: {res:?}");
    match (res as *mut TaosMaybeError<ResultSet>)
        .as_mut()
        .and_then(|rs| rs.deref_mut())
    {
        Some(rs) => {
            debug!("taos_result_precision succ, rs: {rs:?}");
            rs.precision() as _
        }
        None => {
            error!("taos_result_precision failed, res is null");
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "res is null"))
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_free_result(res: *mut TAOS_RES) {
    debug!("taos_free_result, res: {res:?}");
    if !res.is_null() {
        let _ = Box::from_raw(res as *mut TaosMaybeError<ResultSet>);
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_field_count(res: *mut TAOS_RES) -> c_int {
    debug!("taos_field_count start, res: {res:?}");
    match (res as *mut TaosMaybeError<ResultSet>)
        .as_ref()
        .and_then(|rs| rs.deref())
    {
        Some(rs) => {
            debug!(rs=?rs, "taos_field_count done");
            debug!("taos_field_count succ, rs: {rs:?}");
            rs.num_of_fields()
        }
        None => {
            error!("taos_field_count failed, res is null");
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "res is null"))
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_num_fields(res: *mut TAOS_RES) -> c_int {
    taos_field_count(res)
}

#[no_mangle]
pub unsafe extern "C" fn taos_affected_rows(res: *mut TAOS_RES) -> c_int {
    debug!("taos_affected_rows start, res: {res:?}");
    match (res as *mut TaosMaybeError<ResultSet>)
        .as_ref()
        .and_then(|rs| rs.deref())
    {
        Some(rs) => {
            debug!("taos_affected_rows succ, rs: {rs:?}");
            rs.affected_rows() as _
        }
        None => {
            error!("taos_affected_rows failed, res is null");
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "res is null"))
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_affected_rows64(res: *mut TAOS_RES) -> i64 {
    debug!("taos_affected_rows64 start, res: {res:?}");
    match (res as *mut TaosMaybeError<ResultSet>)
        .as_ref()
        .and_then(|rs| rs.deref())
    {
        Some(rs) => {
            debug!("taos_affected_rows64 succ, rs: {rs:?}");
            rs.affected_rows64() as _
        }
        None => {
            error!("taos_affected_rows64 failed, res is null");
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "res is null")) as _
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_fetch_fields(res: *mut TAOS_RES) -> *mut TAOS_FIELD {
    debug!("taos_fetch_fields start, res: {res:?}");
    match (res as *mut TaosMaybeError<ResultSet>)
        .as_mut()
        .and_then(|rs| rs.deref_mut())
    {
        Some(rs) => {
            debug!("taos_fetch_fields succ, rs: {rs:?}");
            rs.get_fields()
        }
        None => {
            error!("taos_fetch_fields failed, res is null");
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "res is null"));
            ptr::null_mut()
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_fetch_fields_e(res: *mut TAOS_RES) -> *mut TAOS_FIELD_E {
    debug!("taos_fetch_fields_e start, res: {res:?}");
    match (res as *mut TaosMaybeError<ResultSet>)
        .as_mut()
        .and_then(|rs| rs.deref_mut())
    {
        Some(rs) => {
            debug!("taos_fetch_fields_e succ, rs: {rs:?}");
            rs.get_fields_e()
        }
        None => {
            error!("taos_fetch_fields_e failed, res is null");
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "res is null"));
            ptr::null_mut()
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_select_db(taos: *mut TAOS, db: *const c_char) -> c_int {
    debug!("taos_select_db start, taos: {taos:?}, db: {db:?}");

    let taos = match (taos as *mut Taos).as_mut() {
        Some(taos) => taos,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "taos is null")),
    };

    if db.is_null() {
        error!("taos_select_db failed, db is null");
        return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "db is null"));
    }

    let db = match CStr::from_ptr(db).to_str() {
        Ok(db) => db,
        Err(_) => {
            error!("taos_select_db failed, db is invalid utf-8");
            return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "db is invalid utf-8"));
        }
    };

    match taos.query(format!("use {db}")) {
        Ok(_) => {
            debug!("taos_select_db succ");
            0
        }
        Err(err) => {
            error!("taos_select_db failed, err: {err:?}");
            set_err_and_get_code(err.into())
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_print_row(
    str: *mut c_char,
    row: TAOS_ROW,
    fields: *mut TAOS_FIELD,
    num_fields: c_int,
) -> c_int {
    taos_print_row_with_size(str, i32::MAX as _, row, fields, num_fields)
}

#[no_mangle]
pub unsafe extern "C" fn taos_print_row_with_size(
    str: *mut c_char,
    size: u32,
    row: TAOS_ROW,
    fields: *mut TAOS_FIELD,
    num_fields: c_int,
) -> c_int {
    unsafe fn write_to_cstr(size: &mut usize, str: *mut c_char, content: &[u8]) -> i32 {
        if content.len() > *size {
            return -1;
        }
        let cstr = content.as_ptr() as *const c_char;
        ptr::copy_nonoverlapping(cstr, str, content.len());
        *size -= content.len();
        content.len() as _
    }

    debug!("taos_print_row_with_size start, str: {str:?}, size: {size}, row: {row:?}, fields: {fields:?}, num_fields: {num_fields}");

    if str.is_null() || row.is_null() || fields.is_null() || num_fields <= 0 {
        error!("taos_print_row_with_size failed, invalid params");
        return 0;
    }

    let row = slice::from_raw_parts(row, num_fields as usize);
    let fields = slice::from_raw_parts(fields, num_fields as usize);

    let mut len: usize = 0;
    let mut size = (size - 1) as usize;

    let mut int_buf = itoa::Buffer::new();
    let mut float_buf = ryu::Buffer::new();

    for i in 0..num_fields as usize {
        if i > 0 && size > 0 {
            *str.add(len) = ' ' as c_char;
            len += 1;
            size -= 1;
        }

        let write_len = if row[i].is_null() {
            write_to_cstr(&mut size, str.add(len), b"NULL")
        } else {
            macro_rules! read_and_write {
                ($ty:ty) => {{
                    let value = ptr::read_unaligned(row[i] as *const $ty);
                    write_to_cstr(
                        &mut size,
                        str.add(len as usize),
                        int_buf.format(value).as_bytes(),
                    )
                }};
            }

            match Ty::from(fields[i].r#type) {
                Ty::TinyInt => read_and_write!(i8),
                Ty::UTinyInt => read_and_write!(u8),
                Ty::SmallInt => read_and_write!(i16),
                Ty::USmallInt => read_and_write!(u16),
                Ty::Int => read_and_write!(i32),
                Ty::UInt => read_and_write!(u32),
                Ty::BigInt | Ty::Timestamp => read_and_write!(i64),
                Ty::UBigInt => read_and_write!(u64),
                Ty::Float => {
                    let value = ptr::read_unaligned(row[i] as *const f32);
                    write_to_cstr(
                        &mut size,
                        str.add(len),
                        float_buf.format_finite(value).as_bytes(),
                    )
                }
                Ty::Double => {
                    let value = ptr::read_unaligned(row[i] as *const f64);
                    write_to_cstr(
                        &mut size,
                        str.add(len),
                        float_buf.format_finite(value).as_bytes(),
                    )
                }
                Ty::Bool => {
                    let value = ptr::read_unaligned(row[i] as *const bool);
                    let b = if value { b"1" } else { b"0" };
                    write_to_cstr(&mut size, str.add(len), b)
                }
                Ty::VarBinary => {
                    let data = row[i].offset(-2) as *const InlineBytes;
                    let data = (*data).as_bytes();
                    let content = hex::slice_to_hex_upper_with_prefix(data);
                    write_to_cstr(&mut size, str.add(len), &content)
                }
                Ty::Blob => {
                    let data = row[i].offset(-4) as *const InlineBytes<u32>;
                    let data = (*data).as_bytes();
                    let content = hex::slice_to_hex_upper_with_prefix(data);
                    write_to_cstr(&mut size, str.add(len), &content)
                }
                Ty::Geometry => {
                    let data = row[i].offset(-2) as *const InlineBytes;
                    write_to_cstr(&mut size, str.add(len), (*data).as_bytes())
                }
                Ty::VarChar | Ty::NChar => {
                    let data = row[i].offset(-2) as *const InlineStr;
                    write_to_cstr(&mut size, str.add(len), (*data).as_bytes())
                }
                Ty::Decimal | Ty::Decimal64 => {
                    let data = CStr::from_ptr(row[i] as *mut c_char).to_str().unwrap();
                    write_to_cstr(&mut size, str.add(len), data.as_bytes())
                }
                _ => 0,
            }
        };

        if write_len == -1 {
            break;
        }
        len += write_len as usize;
    }

    *str.add(len) = 0;

    debug!("taos_print_row_with_size succ, str: {str:?}, len: {len}");

    len as _
}

#[no_mangle]
pub unsafe extern "C" fn taos_stop_query(res: *mut TAOS_RES) {
    debug!("taos_stop_query start, res: {res:?}");
    match (res as *mut TaosMaybeError<ResultSet>)
        .as_mut()
        .and_then(|rs| rs.deref_mut())
    {
        Some(rs) => {
            debug!("taos_stop_query succ, rs: {rs:?}");
            rs.stop_query();
        }
        None => {
            error!("taos_stop_query failed, res is null");
            let _ = set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "res is null"));
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_is_null(res: *mut TAOS_RES, row: i32, col: i32) -> bool {
    debug!("taos_is_null start, res: {res:?}, row: {row}, col: {col}");
    match (res as *mut TaosMaybeError<ResultSet>)
        .as_ref()
        .and_then(|rs| rs.deref())
    {
        Some(ResultSet::Query(rs)) => match &rs.block {
            Some(block) => {
                let is_null = block.is_null(row as _, col as _);
                debug!("taos_is_null succ, is_null: {is_null}");
                is_null
            }
            None => true,
        },
        _ => true,
    }
}

#[no_mangle]
#[allow(non_snake_case)]
pub unsafe extern "C" fn taos_is_null_by_column(
    res: *mut TAOS_RES,
    columnIndex: c_int,
    result: *mut bool,
    rows: *mut c_int,
) -> c_int {
    debug!("taos_is_null_by_column start, res: {res:?}, column_index: {columnIndex}, result: {result:?}, rows: {rows:?}");

    if res.is_null() || result.is_null() || rows.is_null() || *rows <= 0 || columnIndex < 0 {
        error!("taos_is_null_by_column failed, invalid params");
        return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "invalid params"));
    }

    let maybe_err = (res as *mut TaosMaybeError<ResultSet>).as_mut().unwrap();
    match maybe_err.deref_mut() {
        Some(rs) => match rs.is_null_by_column(columnIndex as usize, result, rows) {
            Ok(()) => {
                debug!("taos_is_null_by_column succ, column_index: {columnIndex}");
                maybe_err.clear_err();
                clear_err_and_ret_succ()
            }
            Err(err) => {
                error!("taos_is_null_by_column failed, err: {err:?}");
                let code = err.code().into();
                maybe_err.with_err(Some(err));
                format_errno(code)
            }
        },
        None => {
            error!("taos_is_null_by_column failed, res is invalid");
            maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "res is invalid")));
            format_errno(Code::INVALID_PARA.into())
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_is_update_query(res: *mut TAOS_RES) -> bool {
    debug!("taos_is_update_query, res: {res:?}");
    match (res as *mut TaosMaybeError<ResultSet>)
        .as_ref()
        .and_then(|rs| rs.deref())
    {
        Some(rs) => rs.num_of_fields() == 0,
        None => true,
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_validate_sql(taos: *mut TAOS, sql: *const c_char) -> c_int {
    debug!("taos_validate_sql start, taos: {taos:?}, sql: {sql:?}");

    if taos.is_null() {
        error!("taos_validate_sql failed, taos is null");
        return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "taos is null"));
    }

    if sql.is_null() {
        error!("taos_validate_sql failed, sql is null");
        return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "sql is null"));
    }

    let sql = match CStr::from_ptr(sql).to_str() {
        Ok(sql) => sql,
        Err(_) => {
            error!("taos_validate_sql failed, sql is invalid utf-8");
            return set_err_and_get_code(TaosError::new(
                Code::INVALID_PARA,
                "sql is invalid utf-8",
            ));
        }
    };

    debug!("taos_validate_sql, sql: {sql}");

    let taos = (taos as *mut Taos).as_mut().unwrap();
    if let Err(err) = taos_query::block_in_place_or_global(taos.client().validate_sql(sql)) {
        error!("taos_validate_sql failed, err: {err:?}");
        return set_err_and_get_code(err.into());
    }

    debug!("taos_validate_sql succ");
    0
}

#[no_mangle]
pub unsafe extern "C" fn taos_fetch_lengths(res: *mut TAOS_RES) -> *mut c_int {
    debug!("taos_fetch_lengths start, res: {res:?}");

    if res.is_null() {
        error!("taos_fetch_lengths failed, res is null");
        return ptr::null_mut();
    }

    let maybe_err = (res as *mut TaosMaybeError<ResultSet>).as_mut().unwrap();
    let rs = match maybe_err.deref_mut() {
        Some(rs) => rs,
        None => {
            error!("taos_fetch_lengths failed, res is invalid");
            return ptr::null_mut();
        }
    };

    if let ResultSet::Query(rs) = rs {
        if let Some(block) = rs.block.as_ref() {
            let lengths = if rs.has_called_fetch_row {
                let mut lengths = Vec::with_capacity(block.ncols());
                for col in 0..block.ncols() {
                    tracing::debug!(
                        "taos_fetch_lengths, row: {:?}, col: {:?}",
                        rs.row.current_row - 1,
                        col
                    );
                    let (_, len, _) = block.get_raw_value_unchecked(rs.row.current_row - 1, col);
                    lengths.push(len as i32);
                }
                lengths
            } else {
                block
                    .schemas()
                    .iter()
                    .map(|schema| schema.len() as i32)
                    .collect::<Vec<_>>()
            };

            debug!("taos_fetch_lengths succ, lengths: {lengths:?}");

            if lengths.is_empty() {
                return ptr::null_mut();
            }

            rs.lengths = Some(lengths);
            return rs.lengths.as_ref().unwrap().as_ptr() as *mut _;
        }
        error!("taos_fetch_lengths failed, block is none");
    } else {
        error!("taos_fetch_lengths failed, rs is invalid");
    }

    ptr::null_mut()
}

#[no_mangle]
pub unsafe extern "C" fn taos_get_server_info(taos: *mut TAOS) -> *const c_char {
    debug!("taos_get_server_info start, taos: {taos:?}");

    static SERVER_INFO: OnceLock<CString> = OnceLock::new();

    if taos.is_null() {
        set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "taos is null"));
        return ptr::null();
    }

    let server_info = SERVER_INFO.get_or_init(|| {
        if let Some(taos) = (taos as *mut Taos).as_mut() {
            CString::new(taos.version().as_bytes()).unwrap()
        } else {
            CString::new("").unwrap()
        }
    });

    debug!("taos_get_server_info succ, server_info: {server_info:?}");

    server_info.as_ptr()
}

#[no_mangle]
pub unsafe extern "C" fn taos_get_client_info() -> *const c_char {
    debug!("taos_get_client_info");
    static VERSION: OnceLock<CString> = OnceLock::new();
    VERSION
        .get_or_init(|| {
            let version = env!("TD_VERSION");
            CString::new(version).unwrap()
        })
        .as_ptr()
}

#[no_mangle]
pub unsafe extern "C" fn taos_get_current_db(
    taos: *mut TAOS,
    database: *mut c_char,
    len: c_int,
    required: *mut c_int,
) -> c_int {
    debug!("taos_get_current_db start, taos: {taos:?}, database: {database:?}, len: {len}, required: {required:?}");

    if taos.is_null() {
        error!("taos_get_current_db failed, taos is null");
        return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "taos is null"));
    }

    let res = taos_query(taos, c"SELECT DATABASE()".as_ptr());
    if res.is_null() {
        error!("taos_get_current_db failed, query failed");
        return set_err_and_get_code(TaosError::new(Code::FAILED, "query failed"));
    }

    let mut rows = 0;
    let mut data = ptr::null_mut();
    let mut code = taos_fetch_raw_block(res, &mut rows, &mut data);
    if code != 0 {
        taos_free_result(res);
        error!("taos_get_current_db failed, err: fetch raw block failed, code: {code}");
        return code;
    }

    let mut len_actual = 0;
    let mut db = ptr::null();
    if let Some(rs) = (res as *mut TaosMaybeError<ResultSet>)
        .as_mut()
        .and_then(|rs| rs.deref_mut())
    {
        (_, len_actual, db) = rs.get_raw_value(0, 0);
    }

    if db.is_null() {
        taos_free_result(res);
        error!("taos_get_current_db failed, get db failed");
        return set_err_and_get_code(TaosError::new(Code::FAILED, "get db failed"));
    }

    if len_actual < len as u32 {
        ptr::copy_nonoverlapping(db as _, database, len_actual as _);
    } else {
        ptr::copy_nonoverlapping(db as _, database, len as _);
        *required = len_actual as _;
        code = -1;
    }

    taos_free_result(res);

    debug!("taos_get_current_db succ, database: {database:?}");

    code
}

#[no_mangle]
pub extern "C" fn taos_data_type(r#type: c_int) -> *const c_char {
    debug!("taos_data_type, type: {}", r#type);
    match Ty::from_u8_option(r#type as _) {
        Some(ty) => ty.tsdb_name(),
        None => ptr::null(),
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_query_a(
    taos: *mut TAOS,
    sql: *const c_char,
    fp: __taos_async_fn_t,
    param: *mut c_void,
) {
    taos_query_a_with_reqid(taos, sql, fp, param, generate_req_id() as _);
}

#[no_mangle]
pub unsafe extern "C" fn taos_query_a_with_reqid(
    taos: *mut TAOS,
    sql: *const c_char,
    fp: __taos_async_fn_t,
    param: *mut c_void,
    reqid: i64,
) {
    debug!("taos_query_a_with_reqid start, taos: {taos:?}, sql: {sql:?}, reqid: {reqid}, fp: {fp:?}, param: {param:?}");

    let taos = SafePtr(taos);
    let sql = SafePtr(sql);
    let param = SafePtr(param);

    global_tokio_runtime().spawn(
        async move {
            let taos = taos;
            let sql = sql;
            let param = param;

            let cb = fp as *const ();
            if taos.0.is_null() || sql.0.is_null() || cb.is_null() {
                if !cb.is_null() {
                    let code = format_errno(Code::INVALID_PARA.into());
                    fp(param.0, ptr::null_mut(), code);
                }
                return;
            }

            let sql = match CStr::from_ptr(sql.0).to_str() {
                Ok(sql) => sql,
                Err(_) => {
                    error!("taos_query_a_with_reqid failed, err: sql is invalid utf-8");
                    let code = format_errno(Code::INVALID_PARA.into());
                    fp(param.0, ptr::null_mut(), code);
                    return;
                }
            };

            let taos = (taos.0 as *mut Taos).as_mut().unwrap();

            match taos_query::AsyncQueryable::query_with_req_id(taos, sql, reqid as _).await {
                Ok(rs) => {
                    debug!("taos_query_a_with_reqid callback, result_set: {rs:?}");
                    let rs: TaosMaybeError<ResultSet> =
                        ResultSet::Query(QueryResultSet::new(rs)).into();
                    let res = Box::into_raw(Box::new(rs));
                    fp(param.0, res as _, 0);
                }
                Err(err) => {
                    // TODO: use TaosMaybeError to handle error
                    error!("taos_query_a_with_reqid failed, err: {err:?}");
                    let code = format_errno(err.code().into());
                    fp(param.0, ptr::null_mut(), code);
                }
            };
        }
        .in_current_span(),
    );

    debug!("taos_query_a_with_reqid succ");
}

#[no_mangle]
pub unsafe extern "C" fn taos_fetch_rows_a(
    res: *mut TAOS_RES,
    fp: __taos_async_fn_t,
    param: *mut c_void,
) {
    debug!("taos_fetch_rows_a start, res: {res:?}, fp: {fp:?}, param: {param:?}");

    let res = SafePtr(res);
    let param = SafePtr(param);

    global_tokio_runtime().spawn(
        async move {
            let res = res;
            let param = param;

            let cb = fp as *const ();
            if res.0.is_null() || cb.is_null() {
                if !cb.is_null() {
                    let code = format_errno(Code::INVALID_PARA.into());
                    fp(param.0, ptr::null_mut(), code);
                }
                return;
            }

            let maybe_err = (res.0 as *mut TaosMaybeError<ResultSet>).as_mut().unwrap();
            if maybe_err.deref_mut().is_none() {
                let code = format_errno(Code::INVALID_PARA.into());
                fp(param.0, ptr::null_mut(), code);
                return;
            }

            let rs = maybe_err.deref_mut().unwrap();
            let rows = if let ResultSet::Query(rs) = rs {
                match rs.fetch() {
                    Ok(rows) => rows,
                    Err(err) => {
                        let code = format_errno(err.errno().into());
                        fp(param.0, ptr::null_mut(), code);
                        return;
                    }
                }
            } else {
                let code = format_errno(Code::INVALID_PARA.into());
                fp(param.0, ptr::null_mut(), code);
                return;
            };

            fp(param.0, res.0, rows as _);
        }
        .in_current_span(),
    );

    debug!("taos_fetch_rows_a succ");
}

#[no_mangle]
pub unsafe extern "C" fn taos_get_raw_block(res: *mut TAOS_RES) -> *const c_void {
    debug!("taos_get_raw_block start, res: {res:?}");
    let mut num_of_rows = 0;
    let mut data = ptr::null_mut();
    taos_fetch_raw_block(res, &mut num_of_rows, &mut data);
    debug!("taos_get_raw_block succ, data: {data:?}");
    data
}

#[no_mangle]
pub unsafe extern "C" fn taos_check_server_status(
    fqdn: *const c_char,
    mut port: i32,
    details: *mut c_char,
    maxlen: i32,
) -> TSDB_SERVER_STATUS {
    debug!("taos_check_server_status start, fqdn: {fqdn:?}, port: {port}, details: {details:?}, maxlen: {maxlen}");

    let fqdn = if !fqdn.is_null() {
        match CStr::from_ptr(fqdn).to_str() {
            Ok(fqdn) => Some(fqdn.to_string().into()),
            Err(_) => {
                error!("taos_check_server_status failed, fqdn is invalid utf-8");
                set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "fqdn is invalid utf-8"));
                return TSDB_SERVER_STATUS::TSDB_SRV_STATUS_UNAVAILABLE;
            }
        }
    } else {
        config::fqdn()
    };

    if port == 0 {
        port = config::server_port() as _;
    }

    debug!("taos_check_server_status, fqdn: {fqdn:?}, port: {port}");

    let addr = config::adapter_list()
        .map_or_else(|| "localhost:6041".to_string(), |addr| addr.to_string());

    let dsn = format!("ws://{addr}");

    debug!("taos_check_server_status, dsn: {dsn}");

    let (status, ds) =
        match block_in_place_or_global(taos_ws::query::check_server_status(&dsn, fqdn, port)) {
            Ok(res) => res,
            Err(err) => {
                error!("taos_check_server_status failed, err: {err:?}");
                set_err_and_get_code(err.into());
                return TSDB_SERVER_STATUS::TSDB_SRV_STATUS_UNAVAILABLE;
            }
        };

    debug!("taos_check_server_status succ, status: {status}, details: {ds:?}");

    let len = ds.len().min(maxlen as usize);
    ptr::copy_nonoverlapping(ds.as_ptr() as _, details, len);
    status.into()
}

#[derive(Debug)]
pub struct QueryResultSet {
    rs: taos_ws::ResultSet,
    block: Option<Block>,
    fields: Vec<TAOS_FIELD>,
    fields_e: Vec<TAOS_FIELD_E>,
    row: Row,
    #[allow(dead_code)]
    row_data_ptr: TAOS_ROW,
    row_data_ptr_ptr: *mut TAOS_ROW,
    offsets: Option<Vec<i32>>,
    lengths: Option<Vec<i32>>,
    has_called_fetch_row: bool,
    rows: Vec<*const c_void>,
}

#[cfg(test)]
mod tests;

pub mod blocks;
mod result_set;
