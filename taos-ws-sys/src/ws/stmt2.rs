use std::ffi::{c_char, c_int, c_ulong, c_void, CStr};
use std::{ptr, slice, str};

use byteorder::{ByteOrder, LittleEndian};
use taos_error::Code;
use taos_query::common::Ty;
use taos_query::stmt2::Stmt2Bindable;
use taos_query::util::generate_req_id;
use taos_query::{block_in_place_or_global, global_tokio_runtime};
use taos_ws::query::{BindType, Stmt2Field};
use taos_ws::{Stmt2, Taos};
use tracing::{debug, error, trace, Instrument};

use crate::ws::error::*;
use crate::ws::query::QueryResultSet;
use crate::ws::{ResultSet, SafePtr, TaosResult, __taos_async_fn_t, TAOS, TAOS_RES};

#[allow(non_camel_case_types)]
pub type TAOS_STMT2 = c_void;

#[repr(C)]
#[derive(Debug)]
#[allow(non_camel_case_types)]
#[allow(non_snake_case)]
pub struct TAOS_STMT2_OPTION {
    pub reqid: i64,
    pub singleStbInsert: bool,
    pub singleTableBindOnce: bool,
    pub asyncExecFn: __taos_async_fn_t,
    pub userdata: *mut c_void,
}

#[repr(C)]
#[derive(Clone, Debug)]
#[allow(non_camel_case_types)]
pub struct TAOS_STMT2_BIND {
    pub buffer_type: c_int,
    pub buffer: *mut c_void,
    pub length: *mut i32,
    pub is_null: *mut c_char,
    pub num: c_int,
}

#[repr(C)]
#[allow(non_camel_case_types)]
pub struct TAOS_STMT2_BINDV {
    pub count: c_int,
    pub tbnames: *mut *mut c_char,
    pub tags: *mut *mut TAOS_STMT2_BIND,
    pub bind_cols: *mut *mut TAOS_STMT2_BIND,
}

#[repr(C)]
#[derive(Clone, Debug)]
#[allow(non_camel_case_types)]
pub struct TAOS_STMT2_COLUMN_BIND {
    pub buffer_type: c_int,
    pub buffer: *mut c_void,
    pub length: *mut i32,
    pub is_null: *mut c_char,
}

#[repr(C)]
#[derive(Debug)]
#[allow(non_camel_case_types)]
pub struct TAOS_STMT2_COLUMN_BINDV {
    pub num_columns: c_int,
    pub num_rows: c_int,
    pub num_tables: c_int,
    pub columns: *mut TAOS_STMT2_COLUMN_BIND,
}

#[repr(C)]
#[derive(Debug)]
#[allow(non_camel_case_types)]
pub struct TAOS_FIELD_ALL {
    pub name: [c_char; 65],
    pub r#type: i8,
    pub precision: u8,
    pub scale: u8,
    pub bytes: i32,
    pub field_type: u8,
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt2_init(
    taos: *mut TAOS,
    option: *mut TAOS_STMT2_OPTION,
) -> *mut TAOS_STMT2 {
    debug!("taos_stmt2_init start, taos: {taos:?}, option: {option:?}");
    let taos_stmt2: TaosMaybeError<TaosStmt2> = match stmt2_init(taos, option) {
        Ok(taos_stmt2) => taos_stmt2.into(),
        Err(err) => {
            error!("taos_stmt2_init failed, err: {err:?}");
            set_err_and_get_code(err);
            return ptr::null_mut();
        }
    };
    debug!("taos_stmt2_init, taos_stmt2: {taos_stmt2:?}");
    let res = Box::into_raw(Box::new(taos_stmt2)) as _;
    debug!("taos_stmt2_init succ, res: {res:?}");
    res
}

unsafe fn stmt2_init(taos: *mut TAOS, option: *mut TAOS_STMT2_OPTION) -> TaosResult<TaosStmt2> {
    let taos = (taos as *mut Taos)
        .as_mut()
        .ok_or(TaosError::new(Code::INVALID_PARA, "taos is null"))?;

    let stmt2 = Stmt2::new(taos.client_cloned());

    let (req_id, single_stb_insert, single_table_bind_once, async_exec_fn, userdata) =
        match option.as_ref() {
            Some(option) => {
                let async_exec_fn = option.asyncExecFn as *const ();
                let async_exec_fn = if !async_exec_fn.is_null() {
                    Some(option.asyncExecFn)
                } else {
                    None
                };

                (
                    option.reqid as _,
                    option.singleStbInsert,
                    option.singleTableBindOnce,
                    async_exec_fn,
                    option.userdata,
                )
            }
            None => (generate_req_id(), false, false, None, ptr::null_mut()),
        };

    debug!("stmt2_init, req_id: 0x{req_id:x}, single_stb_insert: {single_stb_insert}, single_table_bind_once: {single_table_bind_once}, async_exec_fn: {async_exec_fn:?}, userdata: {userdata:?}");

    block_in_place_or_global(stmt2.init_with_options(
        req_id,
        single_stb_insert,
        single_table_bind_once,
    ))?;

    Ok(TaosStmt2::new(stmt2, async_exec_fn, userdata))
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt2_prepare(
    stmt: *mut TAOS_STMT2,
    sql: *const c_char,
    length: c_ulong,
) -> c_int {
    debug!("taos_stmt2_prepare start, stmt: {stmt:?}, sql: {sql:?}, length: {length}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt2>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null")),
    };

    let stmt2 = match maybe_err.deref_mut() {
        Some(taos_stmt2) => &mut taos_stmt2.stmt2,
        None => {
            maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "stmt is invalid")));
            return format_errno(Code::INVALID_PARA.into());
        }
    };

    if sql.is_null() {
        maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "sql is null")));
        return format_errno(Code::INVALID_PARA.into());
    }

    let sql = if length > 0 {
        // TODO: check utf-8
        str::from_utf8_unchecked(slice::from_raw_parts(sql as _, length as _))
    } else {
        match CStr::from_ptr(sql).to_str() {
            Ok(sql) => sql,
            Err(_) => {
                maybe_err.with_err(Some(TaosError::new(
                    Code::INVALID_PARA,
                    "sql is invalid utf-8",
                )));
                return format_errno(Code::INVALID_PARA.into());
            }
        }
    };

    debug!("taos_stmt2_prepare, sql: {sql}");

    match stmt2.prepare(sql) {
        Ok(_) => {
            debug!("taos_stmt2_prepare succ");
            maybe_err.clear_err();
            clear_err_and_ret_succ()
        }
        Err(err) => {
            error!("taos_stmt2_prepare failed, err: {err:?}");
            maybe_err.with_err(Some(TaosError::new(err.code(), &err.to_string())));
            format_errno(err.code().into())
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt2_bind_param(
    stmt: *mut TAOS_STMT2,
    bindv: *mut TAOS_STMT2_BINDV,
    col_idx: i32,
) -> c_int {
    debug!("taos_stmt2_bind_param start, stmt: {stmt:?}, bindv: {bindv:?}, col_idx: {col_idx}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt2>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null")),
    };

    let stmt2 = match maybe_err.deref_mut() {
        Some(taos_stmt2) => &mut taos_stmt2.stmt2,
        None => {
            maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "stmt is invalid")));
            return format_errno(Code::INVALID_PARA.into());
        }
    };

    let bindv = match bindv.as_ref() {
        Some(bindv) => bindv,
        None => {
            maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "bindv is null")));
            return format_errno(Code::INVALID_PARA.into());
        }
    };

    let mut tag_cnt = 0;
    let mut col_cnt = 0;
    if stmt2.is_insert().unwrap() {
        for field in stmt2.fields().unwrap() {
            match field.bind_type {
                BindType::Tag => tag_cnt += 1,
                BindType::Column => col_cnt += 1,
                BindType::TableName | BindType::Unknown(_) => {}
            }
        }
    } else {
        col_cnt = stmt2.fields_count().unwrap();
    }

    let req_id = generate_req_id();
    let bytes = match bindv.to_bytes(req_id, stmt2.stmt_id(), tag_cnt, col_cnt) {
        Ok(bytes) => bytes,
        Err(err) => {
            error!("taos_stmt2_bind_param failed, err: {err:?}");
            let code = err.code();
            maybe_err.with_err(Some(err));
            return format_errno(code.into());
        }
    };

    trace!("taos_stmt2_bind_param, bind bytes: {bytes:?}");

    match block_in_place_or_global(stmt2.bind_bytes(req_id, bytes)) {
        Ok(_) => {
            debug!("taos_stmt2_bind_param succ");
            maybe_err.clear_err();
            0
        }
        Err(err) => {
            error!("taos_stmt2_bind_param failed, err: {err:?}");
            maybe_err.with_err(Some(TaosError::new(err.code(), &err.to_string())));
            format_errno(err.code().into())
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt2_bind_param_a(
    stmt: *mut TAOS_STMT2,
    bindv: *mut TAOS_STMT2_BINDV,
    col_idx: i32,
    fp: __taos_async_fn_t,
    param: *mut c_void,
) -> c_int {
    0
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt2_bind_param_column(
    _stmt: *mut TAOS_STMT2,
    _bindv: *mut TAOS_STMT2_COLUMN_BINDV,
) -> c_int {
    stmt2_column_bind_not_implemented("taos_stmt2_bind_param_column")
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt2_bind_param_column_a(
    _stmt: *mut TAOS_STMT2,
    _bindv: *mut TAOS_STMT2_COLUMN_BINDV,
    fp: __taos_async_fn_t,
    param: *mut c_void,
) -> c_int {
    let code = stmt2_column_bind_not_implemented("taos_stmt2_bind_param_column_a");
    fp(param, ptr::null_mut(), code);
    code
}

fn stmt2_column_bind_not_implemented(api: &str) -> c_int {
    let msg = format!("{api} is not implemented");
    error!("{msg}");
    set_err_and_get_code(TaosError::new(Code::FAILED, &msg))
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt2_exec(
    stmt: *mut TAOS_STMT2,
    affected_rows: *mut c_int,
) -> c_int {
    debug!("taos_stmt2_exec start, stmt: {stmt:?}, affected_rows: {affected_rows:?}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt2>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null")),
    };

    let taos_stmt2 = match maybe_err.deref_mut() {
        Some(taos_stmt2) => taos_stmt2,
        None => {
            maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "stmt is invalid")));
            return format_errno(Code::INVALID_PARA.into());
        }
    };

    if taos_stmt2.async_exec_fn.is_none() {
        if affected_rows.is_null() {
            maybe_err.with_err(Some(TaosError::new(
                Code::INVALID_PARA,
                "affected_rows is null",
            )));
            return format_errno(Code::INVALID_PARA.into());
        }

        match taos_stmt2.stmt2.exec() {
            Ok(rows) => {
                *affected_rows = rows as _;
                debug!("taos_stmt2_exec succ, affected_rows: {rows}");
                maybe_err.clear_err();
                return clear_err_and_ret_succ();
            }
            Err(err) => {
                error!("taos_stmt2_exec failed, err: {err:?}");
                maybe_err.with_err(Some(TaosError::new(err.code(), &err.to_string())));
                return format_errno(err.code().into());
            }
        }
    }

    global_tokio_runtime().spawn(
        async move {
            use taos_query::stmt2::Stmt2AsyncBindable;

            let taos_stmt2 = maybe_err.deref_mut().unwrap();
            let stmt2 = &mut taos_stmt2.stmt2;
            let async_exec_fn = taos_stmt2.async_exec_fn.unwrap();
            let userdata = SafePtr(taos_stmt2.userdata);

            // TODO: add lock
            if let Err(err) = Stmt2AsyncBindable::exec(stmt2).await {
                error!("async taos_stmt2_exec exec failed, err: {err:?}");
                maybe_err.with_err(Some(TaosError::new(err.code(), &err.to_string())));
                let code = format_errno(err.code().into());
                async_exec_fn(userdata.0, ptr::null_mut(), code);
                return;
            }

            match Stmt2AsyncBindable::result_set(stmt2).await {
                Ok(rs) => {
                    debug!("async taos_stmt2_exec callback, result_set: {rs:?}");
                    let rs: TaosMaybeError<ResultSet> =
                        ResultSet::Query(QueryResultSet::new(rs)).into();
                    let res = Box::into_raw(Box::new(rs));
                    maybe_err.clear_err();
                    async_exec_fn(userdata.0, res as _, 0);
                }
                Err(err) => {
                    error!("async taos_stmt2_exec result failed, err: {err:?}");
                    maybe_err.with_err(Some(TaosError::new(err.code(), &err.to_string())));
                    let code = format_errno(err.code().into());
                    async_exec_fn(userdata.0, ptr::null_mut(), code as _);
                }
            }
        }
        .in_current_span(),
    );

    debug!("async taos_stmt2_exec succ");
    clear_err_and_ret_succ()
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt2_close(stmt: *mut TAOS_STMT2) -> c_int {
    debug!("taos_stmt2_close, stmt: {stmt:?}");
    if stmt.is_null() {
        return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null"));
    }
    let _ = Box::from_raw(stmt as *mut TaosMaybeError<TaosStmt2>);
    clear_err_and_ret_succ()
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt2_is_insert(stmt: *mut TAOS_STMT2, insert: *mut c_int) -> c_int {
    debug!("taos_stmt2_is_insert start, stmt: {stmt:?}, insert: {insert:?}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt2>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null")),
    };

    let stmt2 = match maybe_err.deref_mut() {
        Some(taos_stmt2) => &mut taos_stmt2.stmt2,
        None => {
            maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "stmt is invalid")));
            return format_errno(Code::INVALID_PARA.into());
        }
    };

    if insert.is_null() {
        maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "insert is null")));
        return format_errno(Code::INVALID_PARA.into());
    }

    match stmt2.is_insert() {
        Some(is_insert) => {
            *insert = is_insert as _;
            debug!("taos_stmt2_is_insert succ, is_insert: {is_insert}");
            maybe_err.clear_err();
            clear_err_and_ret_succ()
        }
        None => {
            maybe_err.with_err(Some(TaosError::new(
                Code::FAILED,
                "taos_stmt2_prepare is not called",
            )));
            format_errno(Code::FAILED.into())
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt2_get_fields(
    stmt: *mut TAOS_STMT2,
    count: *mut c_int,
    fields: *mut *mut TAOS_FIELD_ALL,
) -> c_int {
    debug!("taos_stmt2_get_fields start, stmt: {stmt:?}, count: {count:?}, fields: {fields:?}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt2>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null")),
    };

    let taos_stmt2 = match maybe_err.deref_mut() {
        Some(taos_stmt2) => taos_stmt2,
        None => {
            maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "stmt is invalid")));
            return format_errno(Code::INVALID_PARA.into());
        }
    };

    if count.is_null() {
        maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "count is null")));
        return format_errno(Code::INVALID_PARA.into());
    }

    let stmt2 = &mut taos_stmt2.stmt2;
    if stmt2.is_insert().is_none() {
        maybe_err.with_err(Some(TaosError::new(
            Code::FAILED,
            "taos_stmt2_prepare is not called",
        )));
        return format_errno(Code::FAILED.into());
    }

    if stmt2.is_insert().unwrap() {
        let stmt2_fields = stmt2.fields().unwrap();
        let field_all: Vec<TAOS_FIELD_ALL> = stmt2_fields.iter().map(|f| f.into()).collect();
        if !field_all.is_empty() && !fields.is_null() {
            *fields = Box::into_raw(field_all.into_boxed_slice()) as _;
            taos_stmt2.fields_len = Some(stmt2_fields.len());
        }
        *count = stmt2_fields.len() as _;
    } else {
        *count = stmt2.fields_count().unwrap() as _;
    }

    debug!("taos_stmt2_get_fields succ, fields: {fields:?}, count: {count:?}");

    maybe_err.clear_err();
    clear_err_and_ret_succ()
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt2_free_fields(
    stmt: *mut TAOS_STMT2,
    fields: *mut TAOS_FIELD_ALL,
) {
    debug!("taos_stmt2_free_fields start, stmt: {stmt:?}, fields: {fields:?}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt2>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => {
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null"));
            return;
        }
    };

    let taos_stmt2 = match maybe_err.deref_mut() {
        Some(taos_stmt2) => taos_stmt2,
        None => {
            maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "stmt is invalid")));
            return;
        }
    };

    if taos_stmt2.fields_len.is_none() {
        maybe_err.with_err(Some(TaosError::new(
            Code::FAILED,
            "taos_stmt2_get_fields is not called",
        )));
        return;
    }

    let len = taos_stmt2.fields_len.unwrap();
    let fields = Vec::from_raw_parts(fields, len, len);

    debug!("taos_stmt2_free_fields succ, fields: {fields:?}");

    maybe_err.clear_err();
    clear_error_info();
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt2_result(stmt: *mut TAOS_STMT2) -> *mut TAOS_RES {
    debug!("taos_stmt2_result start, stmt: {stmt:?}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt2>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => {
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null"));
            return ptr::null_mut();
        }
    };

    let stmt2 = match maybe_err.deref_mut() {
        Some(taos_stmt2) => &mut taos_stmt2.stmt2,
        None => {
            maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "stmt is invalid")));
            return ptr::null_mut();
        }
    };

    match stmt2.result_set() {
        Ok(rs) => {
            let rs: TaosMaybeError<ResultSet> = ResultSet::Query(QueryResultSet::new(rs)).into();
            debug!("taos_stmt2_result succ, result_set: {rs:?}");
            maybe_err.clear_err();
            clear_err_and_ret_succ();
            Box::into_raw(Box::new(rs)) as _
        }
        Err(err) => {
            error!("taos_stmt2_result failed, err: {err:?}");
            maybe_err.with_err(Some(TaosError::new(err.code(), &err.to_string())));
            ptr::null_mut()
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt2_error(stmt: *mut TAOS_STMT2) -> *mut c_char {
    taos_errstr(stmt) as _
}

#[derive(Debug)]
struct TaosStmt2 {
    stmt2: Stmt2,
    async_exec_fn: Option<__taos_async_fn_t>,
    userdata: *mut c_void,
    fields_len: Option<usize>,
}

impl TaosStmt2 {
    fn new(stmt2: Stmt2, async_exec_fn: Option<__taos_async_fn_t>, userdata: *mut c_void) -> Self {
        Self {
            stmt2,
            async_exec_fn,
            userdata,
            fields_len: None,
        }
    }
}

impl TAOS_STMT2_BIND {
    fn ty(&self) -> Ty {
        self.buffer_type.into()
    }
}

const REQ_ID_POS: usize = 0;
const STMT_ID_POS: usize = REQ_ID_POS + 8;
const ACTION_POS: usize = STMT_ID_POS + 8;
const VERSION_POS: usize = ACTION_POS + 8;
const COL_IDX_POS: usize = VERSION_POS + 2;
const HEADER_LEN: usize = COL_IDX_POS + 4;

const TOTAL_LENGTH_POS: usize = 0;
const TABLE_COUNT_POS: usize = TOTAL_LENGTH_POS + 4;
const TAG_COUNT_POS: usize = TABLE_COUNT_POS + 4;
const COL_COUNT_POS: usize = TAG_COUNT_POS + 4;
const TABLE_NAMES_OFFSET_POS: usize = COL_COUNT_POS + 4;
const TAGS_OFFSET_POS: usize = TABLE_NAMES_OFFSET_POS + 4;
const COLS_OFFSET_POS: usize = TAGS_OFFSET_POS + 4;
const DATA_POS: usize = COLS_OFFSET_POS + 4;

const ACTION: u64 = 9;
const VERSION: u16 = 1;
const COL_IDX: i32 = -1;

impl TAOS_STMT2_BINDV {
    fn to_bytes(
        &self,
        req_id: u64,
        stmt_id: u64,
        tag_cnt: usize,
        col_cnt: usize,
    ) -> TaosResult<Vec<u8>> {
        debug!("to_bytes, req_id: 0x{req_id:x}, stmt_id: {stmt_id}, tag_cnt: {tag_cnt}, col_cnt: {col_cnt}");

        let (tbname_buf_len, tbname_lens) = if !self.tbnames.is_null() {
            self.calc_tbname_lens()?
        } else {
            (0, vec![])
        };

        let (tag_buf_len, tag_lens, tag_total_lens, tag_buf_lens) = if !self.tags.is_null() {
            self.calc_tag_or_col_lens(self.tags, tag_cnt)?
        } else {
            (0, vec![], vec![], vec![])
        };

        let (col_buf_len, col_lens, col_total_lens, col_buf_lens) = if !self.bind_cols.is_null() {
            self.calc_tag_or_col_lens(self.bind_cols, col_cnt)?
        } else {
            (0, vec![], vec![], vec![])
        };

        let have_tbname = tbname_buf_len > 0;
        let have_tag = tag_buf_len > 0;
        let have_col = col_buf_len > 0;

        let tbname_total_len = tbname_lens.len() * 2 + tbname_buf_len;
        let tag_total_len = tag_lens.len() * 4 + tag_buf_len as usize;
        let col_total_len = col_lens.len() * 4 + col_buf_len as usize;
        let total_len = 28 + tbname_total_len + tag_total_len + col_total_len;

        trace!("to_bytes, tbname_buf_len: {tbname_buf_len}, tbname_lens: {tbname_lens:?}");
        trace!("to_bytes, tag_buf_len: {tag_buf_len}, tag_lens: {tag_lens:?}, tag_total_lens: {tag_total_lens:?}, tag_buf_lens: {tag_buf_lens:?}");
        trace!("to bytes, col_buf_len: {col_buf_len}, col_lens: {col_lens:?}, col_total_lens: {col_total_lens:?}, col_buf_lens: {col_buf_lens:?}");
        trace!("to bytes, tbname_total_len: {tbname_total_len}, tag_total_len: {tag_total_len}, col_total_len: {col_total_len}, total_len: {total_len}");

        let mut data = vec![0u8; HEADER_LEN + total_len];
        self.write_headers(&mut data, req_id, stmt_id);

        let bytes = &mut data[HEADER_LEN..];
        LittleEndian::write_u32(&mut bytes[TOTAL_LENGTH_POS..], total_len as _);
        LittleEndian::write_i32(&mut bytes[TABLE_COUNT_POS..], self.count);
        LittleEndian::write_i32(&mut bytes[TAG_COUNT_POS..], tag_cnt as _);
        LittleEndian::write_i32(&mut bytes[COL_COUNT_POS..], col_cnt as _);

        if have_tbname {
            LittleEndian::write_u32(&mut bytes[TABLE_NAMES_OFFSET_POS..], DATA_POS as _);
            self.write_tbnames(&mut bytes[DATA_POS..], &tbname_lens);
        }

        if have_tag {
            let tags_offset = DATA_POS + tbname_total_len;
            LittleEndian::write_u32(&mut bytes[TAGS_OFFSET_POS..], tags_offset as _);
            self.write_tags_or_cols(
                &mut bytes[tags_offset..],
                self.tags,
                tag_cnt,
                &tag_lens,
                &tag_total_lens,
                &tag_buf_lens,
            );
        }

        if have_col {
            let cols_offset = DATA_POS + tbname_total_len + tag_total_len;
            LittleEndian::write_u32(&mut bytes[COLS_OFFSET_POS..], cols_offset as _);
            self.write_tags_or_cols(
                &mut bytes[cols_offset..],
                self.bind_cols,
                col_cnt,
                &col_lens,
                &col_total_lens,
                &col_buf_lens,
            );
        }

        Ok(data)
    }

    fn calc_tbname_lens(&self) -> TaosResult<(usize, Vec<u16>)> {
        let mut len = 0;
        let mut lens = vec![0u16; self.count as usize];
        for i in 0..self.count as usize {
            let tbname_ptr = unsafe { self.tbnames.add(i).read() };
            if tbname_ptr.is_null() {
                return Err(TaosError::new(
                    Code::INVALID_PARA,
                    "stmt2 bind tbname is null",
                ));
            }
            lens[i] = unsafe { CStr::from_ptr(tbname_ptr).to_bytes_with_nul().len() } as _;
            len += lens[i] as usize;
        }
        Ok((len, lens))
    }

    #[allow(clippy::type_complexity)]
    fn calc_tag_or_col_lens(
        &self,
        binds_ptr: *mut *mut TAOS_STMT2_BIND,
        tc_cnt: usize,
    ) -> TaosResult<(u32, Vec<u32>, Vec<u32>, Vec<u32>)> {
        let cnt = self.count as usize;
        let mut len = 0;
        let mut data_lens = vec![0; cnt];
        let mut total_lens = vec![0; cnt * tc_cnt];
        let mut buf_lens = vec![0; cnt * tc_cnt];

        for i in 0..cnt {
            let bind_ptr = unsafe { binds_ptr.add(i).read() };
            if bind_ptr.is_null() {
                return Err(TaosError::new(
                    Code::INVALID_PARA,
                    "stmt2 bind tag or column is null",
                ));
            }

            for j in 0..tc_cnt {
                let bind = unsafe { bind_ptr.add(j).read() };
                let have_len = bind.ty().fixed_length() == 0 || bind.ty().is_decimal();
                let buf_len = if self.check_tag_or_col_is_null(bind.is_null, bind.num as _) {
                    0
                } else if have_len {
                    if bind.length.is_null() {
                        return Err(TaosError::new(
                            Code::INVALID_PARA,
                            "stmt2 bind tag or column length is null",
                        ));
                    }

                    let lens = unsafe { slice::from_raw_parts(bind.length, bind.num as _) };
                    let is_null = bind.is_null.is_null();
                    let mut buf_len = 0;
                    for (k, len) in lens.iter().enumerate() {
                        if is_null || unsafe { bind.is_null.add(k).read() } == 0 {
                            buf_len += lens[k] as u32;
                        }
                    }
                    buf_len
                } else {
                    bind.num as u32 * bind.ty().fixed_length() as u32
                };

                let k = i * tc_cnt + j;
                buf_lens[k] = buf_len;
                total_lens[k] = self.calc_tag_or_col_header_len(bind.num as _, have_len) + buf_len;
                data_lens[i] += total_lens[k];
                len += total_lens[k];
            }
        }

        Ok((len, data_lens, total_lens, buf_lens))
    }

    fn check_tag_or_col_is_null(&self, is_null: *const c_char, len: usize) -> bool {
        if is_null.is_null() {
            return false;
        }
        let slice = unsafe { slice::from_raw_parts(is_null, len) };
        slice.iter().all(|&v| v == 1)
    }

    fn calc_tag_or_col_header_len(&self, num: u32, have_len: bool) -> u32 {
        let mut len = 17 + num;
        if have_len {
            len += num * 4;
        }
        len
    }

    fn write_headers(&self, bytes: &mut [u8], req_id: u64, stmt_id: u64) {
        LittleEndian::write_u64(&mut bytes[REQ_ID_POS..], req_id);
        LittleEndian::write_u64(&mut bytes[STMT_ID_POS..], stmt_id);
        LittleEndian::write_u64(&mut bytes[ACTION_POS..], ACTION);
        LittleEndian::write_u16(&mut bytes[VERSION_POS..], VERSION);
        LittleEndian::write_i32(&mut bytes[COL_IDX_POS..], COL_IDX);
    }

    fn write_tbnames(&self, bytes: &mut [u8], tbname_lens: &[u16]) {
        let mut offset = 0;
        for len in tbname_lens {
            LittleEndian::write_u16(&mut bytes[offset..], *len);
            offset += 2;
        }
        for i in 0..self.count as usize {
            let tbname_ptr = unsafe { self.tbnames.add(i).read() };
            let tbname = unsafe { CStr::from_ptr(tbname_ptr).to_bytes_with_nul() };
            bytes[offset..offset + tbname.len()].copy_from_slice(tbname);
            offset += tbname.len();
        }
    }

    fn write_tags_or_cols(
        &self,
        bytes: &mut [u8],
        binds_ptr: *mut *mut TAOS_STMT2_BIND,
        tc_cnt: usize,
        tc_lens: &[u32],
        tc_total_lens: &[u32],
        tc_buf_lens: &[u32],
    ) {
        let mut offset = 0;
        for len in tc_lens {
            LittleEndian::write_u32(&mut bytes[offset..], *len);
            offset += 4;
        }

        for i in 0..self.count as usize {
            let bind_ptr = unsafe { binds_ptr.add(i).read() };
            for j in 0..tc_cnt {
                let bind = unsafe { bind_ptr.add(j).read() };
                LittleEndian::write_u32(&mut bytes[offset..], tc_total_lens[i * tc_cnt + j]);
                offset += 4;
                LittleEndian::write_i32(&mut bytes[offset..], bind.ty() as _);
                offset += 4;
                LittleEndian::write_i32(&mut bytes[offset..], bind.num);
                offset += 4;

                if !bind.is_null.is_null() {
                    unsafe {
                        ptr::copy_nonoverlapping(
                            bind.is_null as *const u8,
                            bytes.as_mut_ptr().add(offset),
                            bind.num as _,
                        );
                    }
                }
                offset += bind.num as usize;

                let have_len = bind.ty().fixed_length() == 0 || bind.ty().is_decimal();
                if have_len {
                    bytes[offset] = 1;
                }
                offset += 1;

                if have_len {
                    let cnt = bind.num as usize * 4;
                    if !self.check_tag_or_col_is_null(bind.is_null, bind.num as _) {
                        unsafe {
                            ptr::copy_nonoverlapping(
                                bind.length as *const u8,
                                bytes.as_mut_ptr().add(offset),
                                cnt,
                            );
                        }
                    }
                    offset += cnt;
                }

                let buf_len = tc_buf_lens[i * tc_cnt + j];
                LittleEndian::write_u32(&mut bytes[offset..], buf_len);
                offset += 4;

                if !bind.buffer.is_null() {
                    unsafe {
                        ptr::copy_nonoverlapping(
                            bind.buffer as *const u8,
                            bytes.as_mut_ptr().add(offset),
                            buf_len as _,
                        );
                    }
                    offset += buf_len as usize;
                }
            }
        }
    }
}

impl From<&Stmt2Field> for TAOS_FIELD_ALL {
    fn from(field: &Stmt2Field) -> Self {
        let field_name = field.name.as_str();
        let mut name = [0 as c_char; 65];
        unsafe {
            ptr::copy_nonoverlapping(
                field_name.as_ptr(),
                name.as_mut_ptr() as _,
                field_name.len(),
            );
        };

        Self {
            name,
            r#type: field.field_type,
            precision: field.precision,
            scale: field.scale,
            bytes: field.bytes,
            field_type: field.bind_type.as_u8(),
        }
    }
}

#[cfg(test)]
mod tests;
