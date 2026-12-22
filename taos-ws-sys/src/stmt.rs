use std::ffi::c_void;
use std::fmt::Debug;
use std::os::raw::*;

use taos_query::prelude::{Itertools, RawError};
use taos_query::stmt::Bindable;
use taos_ws::stmt::StmtField as WsStmtField;
use taos_ws::stmt::WsFieldsable;
use taos_ws::Stmt;

use crate::*;

mod bind;

pub use bind::{TaosMultiBind, WS_BIND, WS_MULTI_BIND};

#[repr(C)]
#[derive(Debug, Clone)]
pub struct StmtField {
    name: [c_char; 65usize],
    r#type: i8,
    precision: u8,
    scale: u8,
    bytes: i32,
}

impl From<WsStmtField> for StmtField {
    fn from(f: WsStmtField) -> Self {
        let f_name = f.name.as_str();
        let mut name = [0 as c_char; 65usize];
        unsafe {
            std::ptr::copy_nonoverlapping(f_name.as_ptr(), name.as_mut_ptr() as _, f_name.len())
        };

        Self {
            name,
            r#type: f.field_type,
            precision: f.precision,
            scale: f.scale,
            bytes: f.bytes,
        }
    }
}

/// Opaque STMT type alias.
#[allow(non_camel_case_types)]
pub type WS_STMT = c_void;

unsafe fn stmt_init(taos: *const WS_TAOS) -> WsResult<Stmt> {
    let client = (taos as *mut Taos)
        .as_mut()
        .ok_or(WsError::new(Code::FAILED, "client pointer it null"))?;
    Ok(taos_ws::Stmt::init(client)?)
    // Ok(client.stmt_init()?)
}

/// Create new stmt object.
#[no_mangle]
pub unsafe extern "C" fn ws_stmt_init(taos: *const WS_TAOS) -> *mut WS_STMT {
    let stmt: WsMaybeError<Stmt> = stmt_init(taos).into();
    Box::into_raw(Box::new(stmt)) as _
}

/// Prepare with sql command
#[no_mangle]
pub unsafe extern "C" fn ws_stmt_prepare(
    stmt: *mut WS_STMT,
    sql: *const c_char,
    len: c_ulong,
) -> c_int {
    match (stmt as *mut WsMaybeError<Stmt>).as_mut() {
        Some(stmt) => {
            let sql = if len > 0 {
                std::str::from_utf8_unchecked(std::slice::from_raw_parts(sql as _, len as _))
            } else {
                CStr::from_ptr(sql).to_str().expect(
                    "ws_stmt_prepare with a sql len 0 means the input should always be valid utf-8",
                )
            };

            if let Some(no) = stmt.errno() {
                return no;
            }

            if let Err(e) = stmt
                .safe_deref_mut()
                .ok_or_else(|| RawError::from_string("stmt ptr should not be null"))
                .and_then(|stmt| stmt.prepare(sql))
            {
                let errno = e.code();
                stmt.set_error(WsError::new(errno, &e.to_string()));
                errno.into()
            } else {
                0
            }
        }
        _ => 0,
    }
}

/// Set table name.
#[no_mangle]
pub unsafe extern "C" fn ws_stmt_set_tbname(stmt: *mut WS_STMT, name: *const c_char) -> c_int {
    match (stmt as *mut WsMaybeError<Stmt>).as_mut() {
        Some(stmt) => {
            let name = CStr::from_ptr(name).to_str().unwrap();

            if let Err(e) = stmt
                .safe_deref_mut()
                .ok_or_else(|| RawError::from_string("stmt ptr should not be null"))
                .and_then(|stmt| stmt.set_tbname(name))
            {
                let errno = e.code();
                stmt.set_error(WsError::new(errno, &e.to_string()));
                errno.into()
            } else {
                0
            }
        }
        _ => 0,
    }
}

/// Set sub table name.
#[no_mangle]
pub unsafe extern "C" fn ws_stmt_set_sub_tbname(stmt: *mut WS_STMT, name: *const c_char) -> c_int {
    match (stmt as *mut WsMaybeError<Stmt>).as_mut() {
        Some(stmt) => {
            let name = CStr::from_ptr(name).to_str().unwrap();

            if let Err(e) = stmt
                .safe_deref_mut()
                .ok_or_else(|| RawError::from_string("stmt ptr should not be null"))
                .and_then(|stmt| stmt.set_tbname(name))
            {
                let errno = e.code();
                stmt.set_error(WsError::new(errno, &e.to_string()));
                errno.into()
            } else {
                0
            }
        }
        _ => 0,
    }
}

/// Set table name and tags.
#[no_mangle]
pub unsafe extern "C" fn ws_stmt_set_tbname_tags(
    stmt: *mut WS_STMT,
    name: *const c_char,
    bind: *const WS_MULTI_BIND,
    len: u32,
) -> c_int {
    match (stmt as *mut WsMaybeError<Stmt>).as_mut() {
        Some(stmt) => {
            let name = CStr::from_ptr(name).to_str().unwrap();
            let tags = std::slice::from_raw_parts(bind, len as usize)
                .iter()
                .map(|bind| bind.to_tag_value())
                .collect_vec();

            if let Err(e) = stmt
                .safe_deref_mut()
                .ok_or_else(|| RawError::from_string("stmt ptr should not be null"))
                .and_then(|stmt| stmt.set_tbname_tags(name, &tags))
            {
                let errno = e.code();
                stmt.set_error(WsError::new(errno, &e.to_string()));
                errno.into()
            } else {
                0
            }
        }
        _ => 0,
    }
}

/// Get tag fields.
///
/// Please always use `ws_stmt_reclaim_fields` to free memory.
#[allow(non_snake_case)]
#[no_mangle]
pub unsafe extern "C" fn ws_stmt_get_tag_fields(
    stmt: *mut WS_STMT,
    fields: *mut *mut StmtField,
    fieldNum: *mut c_int,
) -> c_int {
    match (stmt as *mut WsMaybeError<Stmt>).as_mut() {
        Some(stmt) => match stmt
            .safe_deref_mut()
            .ok_or_else(|| RawError::from_string("stmt ptr should not be null"))
            .and_then(|s| s.get_tag_fields())
        {
            Ok(fields_vec) => {
                let fields_vec: Vec<StmtField> = fields_vec.into_iter().map(|f| f.into()).collect();

                *fieldNum = fields_vec.len() as _;

                *fields = Box::into_raw(fields_vec.into_boxed_slice()) as _;

                0
            }

            Err(e) => {
                let errno = e.code();
                stmt.set_error(WsError::new(errno, &e.to_string()));
                errno.into()
            }
        },

        _ => 0,
    }
}

/// Get col fields.
///
/// Please always use `ws_stmt_reclaim_fields` to free memory.
#[allow(non_snake_case)]
#[no_mangle]
pub unsafe extern "C" fn ws_stmt_get_col_fields(
    stmt: *mut WS_STMT,
    fields: *mut *mut StmtField,
    fieldNum: *mut c_int,
) -> c_int {
    match (stmt as *mut WsMaybeError<Stmt>).as_mut() {
        Some(stmt) => match stmt
            .safe_deref_mut()
            .ok_or_else(|| RawError::from_string("stmt ptr should not be null"))
            .and_then(|s| s.get_col_fields())
        {
            Ok(fields_vec) => {
                let fields_vec: Vec<StmtField> = fields_vec.into_iter().map(|f| f.into()).collect();

                *fieldNum = fields_vec.len() as _;

                *fields = Box::into_raw(fields_vec.into_boxed_slice()) as _;

                0
            }

            Err(e) => {
                let errno = e.code();
                stmt.set_error(WsError::new(errno, &e.to_string()));
                errno.into()
            }
        },

        _ => 0,
    }
}

/// Free memory of fields that was allocated by `ws_stmt_get_tag_fields` or `ws_stmt_get_col_fields`.
#[allow(non_snake_case)]
#[no_mangle]
pub unsafe extern "C" fn ws_stmt_reclaim_fields(fields: *mut *mut StmtField, fieldNum: c_int) {
    let _ = Vec::from_raw_parts(*fields, fieldNum as usize, fieldNum as usize);
}

/// Currently only insert sql is supported.
#[no_mangle]
pub unsafe extern "C" fn ws_stmt_is_insert(stmt: *mut WS_STMT, insert: *mut c_int) -> c_int {
    let _ = stmt;
    *insert = 1;
    0
}

#[no_mangle]
pub unsafe extern "C" fn ws_stmt_set_tags(
    stmt: *mut WS_STMT,
    bind: *const WS_MULTI_BIND,
    len: u32,
) -> c_int {
    match (stmt as *mut WsMaybeError<Stmt>).as_mut() {
        Some(stmt) => {
            let columns = std::slice::from_raw_parts(bind, len as usize)
                .iter()
                .map(|bind| bind.to_tag_value())
                .collect_vec();

            if let Err(e) = stmt
                .safe_deref_mut()
                .ok_or_else(|| RawError::from_string("stmt ptr should not be null"))
                .and_then(|s| s.set_tags(&columns))
            {
                let errno = e.code();
                stmt.set_error(WsError::new(errno, &e.to_string()));
                errno.into()
            } else {
                0
            }
        }
        _ => 0,
    }
}

#[no_mangle]
pub unsafe extern "C" fn ws_stmt_bind_param_batch(
    stmt: *mut WS_STMT,
    bind: *const WS_MULTI_BIND,
    len: u32,
) -> c_int {
    match (stmt as *mut WsMaybeError<Stmt>).as_mut() {
        Some(stmt) => {
            let columns = std::slice::from_raw_parts(bind, len as usize)
                .iter()
                .map(|bind| bind.to_json())
                .collect();

            if let Err(e) = stmt
                .safe_deref_mut()
                .ok_or_else(|| RawError::from_string("stmt ptr should not be null"))
                .and_then(|s| crate::block_in_place_or_global(s.stmt_bind(columns)))
            {
                let errno = e.code();
                stmt.set_error(WsError::new(errno, &e.to_string()));
                errno.into()
            } else {
                0
            }
        }
        _ => 0,
    }
}

#[no_mangle]
pub unsafe extern "C" fn ws_stmt_add_batch(stmt: *mut WS_STMT) -> c_int {
    match (stmt as *mut WsMaybeError<Stmt>).as_mut() {
        Some(stmt) => {
            if let Err(e) = stmt
                .safe_deref_mut()
                .ok_or_else(|| RawError::from_string("stmt ptr should not be null"))
                .and_then(|stmt| stmt.add_batch())
            {
                let errno = e.code();
                stmt.set_error(WsError::new(errno, &e.to_string()));
                errno.into()
            } else {
                0
            }
        }
        _ => 0,
    }
}

/// Execute the bind batch, get inserted rows in `affected_row` pointer.
#[no_mangle]
pub unsafe extern "C" fn ws_stmt_execute(stmt: *mut WS_STMT, affected_rows: *mut i32) -> c_int {
    match (stmt as *mut WsMaybeError<Stmt>).as_mut() {
        Some(stmt) => match stmt
            .safe_deref_mut()
            .ok_or_else(|| RawError::from_string("stmt ptr should not be null"))
            .and_then(|stmt| stmt.execute())
        {
            Ok(rows) => {
                *affected_rows = rows as _;
                0
            }
            Err(e) => {
                let errno = e.code();
                stmt.set_error(WsError::new(errno, &e.to_string()));
                errno.into()
            }
        },
        _ => 0,
    }
}

/// Get inserted rows in current statement.
#[no_mangle]
pub unsafe extern "C" fn ws_stmt_affected_rows(stmt: *mut WS_STMT) -> c_int {
    match (stmt as *mut WsMaybeError<Stmt>)
        .as_mut()
        .and_then(|s| s.safe_deref_mut())
    {
        Some(stmt) => stmt.affected_rows() as _,
        _ => 0,
    }
}

/// Get inserted rows in current statement.
#[no_mangle]
pub unsafe extern "C" fn ws_stmt_affected_rows_once(stmt: *mut WS_STMT) -> c_int {
    match (stmt as *mut WsMaybeError<Stmt>)
        .as_mut()
        .and_then(|s| s.safe_deref_mut())
    {
        Some(stmt) => stmt.affected_rows_once() as _,
        _ => 0,
    }
}

/// Get num_params in current statement.
#[no_mangle]
pub unsafe extern "C" fn ws_stmt_num_params(stmt: *mut WS_STMT, nums: *mut c_int) -> c_int {
    match (stmt as *mut WsMaybeError<Stmt>).as_mut() {
        Some(stmt) => match stmt
            .safe_deref_mut()
            .ok_or_else(|| RawError::from_string("stmt ptr should not be null"))
            .and_then(|stmt| stmt.s_num_params())
        {
            Ok(n) => {
                *nums = n as _;
                0
            }
            Err(e) => {
                let errno = e.code();
                stmt.set_error(WsError::new(errno, &e.to_string()));
                errno.into()
            }
        },
        _ => 0,
    }
}

/// Get param by index in current statement.
#[no_mangle]
pub unsafe extern "C" fn ws_stmt_get_param(
    stmt: *mut WS_STMT,
    idx: c_int,
    r#type: *mut c_int,
    bytes: *mut c_int,
) -> c_int {
    match (stmt as *mut WsMaybeError<Stmt>).as_mut() {
        Some(stmt) => match stmt
            .safe_deref_mut()
            .ok_or_else(|| RawError::from_string("stmt ptr should not be null"))
            .and_then(|stmt| stmt.s_get_param(idx as _))
        {
            Ok(param) => {
                *r#type = param.data_type as _;
                *bytes = param.length as _;
                0
            }
            Err(e) => {
                let errno = e.code();
                stmt.set_error(WsError::new(errno, &e.to_string()));
                errno.into()
            }
        },
        _ => 0,
    }
}

/// Equivalent to ws_errstr
#[no_mangle]
pub unsafe extern "C" fn ws_stmt_errstr(stmt: *mut WS_STMT) -> *const c_char {
    ws_errstr(stmt as _)
}

/// Same to taos_stmt_close
#[no_mangle]
pub unsafe extern "C" fn ws_stmt_close(stmt: *mut WS_STMT) {
    let _ = Box::from_raw(stmt as *mut WsMaybeError<Stmt>);
}

#[cfg(test)]
mod tests;
