use std::collections::HashMap;
use std::ffi::{c_char, c_int, c_ulong, c_void, CStr};
use std::{ptr, slice};

use taos_error::Code;
use taos_query::block_in_place_or_global;
use taos_query::common::{ColumnView, Timestamp, Ty, Value};
use taos_query::stmt2::{Stmt2BindParam, Stmt2Bindable};
use taos_query::util::generate_req_id;
use taos_ws::query::{BindType, Stmt2Field};
use taos_ws::{Stmt2, Taos};
use tracing::{debug, error};

use crate::ws::error::{
    clear_err_and_ret_succ, format_errno, set_err_and_get_code, taos_errstr, TaosError,
    TaosMaybeError,
};
use crate::ws::query::QueryResultSet;
use crate::ws::{ResultSet, TaosResult, TAOS, TAOS_FIELD_E, TAOS_RES};

#[allow(non_camel_case_types)]
pub type TAOS_STMT = c_void;

#[repr(C)]
#[allow(non_camel_case_types)]
#[allow(non_snake_case)]
pub struct TAOS_STMT_OPTIONS {
    pub reqId: i64,
    pub singleStbInsert: bool,
    pub singleTableBindOnce: bool,
}

#[repr(C)]
#[derive(Debug, Clone)]
#[allow(non_camel_case_types)]
pub struct TAOS_MULTI_BIND {
    pub buffer_type: c_int,
    pub buffer: *mut c_void,
    pub buffer_length: usize,
    pub length: *mut i32,
    pub is_null: *mut c_char,
    pub num: c_int,
}

#[derive(Debug)]
struct TaosStmt {
    stmt2: Stmt2,
    stb_insert: bool,
    tag_fields: Option<Vec<Stmt2Field>>,
    col_fields: Option<Vec<Stmt2Field>>,
    tag_fields_addr: Option<usize>,
    col_fields_addr: Option<usize>,
    bind_params: Vec<Stmt2BindParam>,
    tbname: Option<String>,
    tags: Option<Vec<Value>>,
    cols: Option<Vec<ColumnView>>,
    single_cols: Option<HashMap<usize, ColumnView>>,
}

impl TaosStmt {
    fn new(stmt2: Stmt2, stb_insert: bool) -> Self {
        Self {
            stmt2,
            stb_insert,
            tag_fields: None,
            col_fields: None,
            tag_fields_addr: None,
            col_fields_addr: None,
            bind_params: Vec::new(),
            tbname: None,
            tags: None,
            cols: None,
            single_cols: None,
        }
    }

    fn set_tbname(&mut self, tbname: String) {
        self.tbname = Some(tbname);
    }

    fn set_tags(&mut self, tags: Vec<Value>) {
        self.tags = Some(tags);
    }

    fn set_cols(&mut self, cols: Vec<ColumnView>) {
        self.cols = Some(cols);
    }

    fn set_single_col(&mut self, idx: usize, col: ColumnView) {
        if self.single_cols.is_none() {
            self.single_cols = Some(HashMap::new());
        }
        self.single_cols.as_mut().unwrap().insert(idx, col);
    }

    fn move_to_bind_params(&mut self) -> TaosResult<()> {
        if let Some(cols) = self.cols.take() {
            let param = Stmt2BindParam::new(self.tbname.clone(), self.tags.clone(), Some(cols));
            self.bind_params.push(param);
        }

        if let Some(mut map) = self.single_cols.take() {
            let len = self.col_fields.as_ref().unwrap().len();
            if map.len() != len {
                error!("move_to_bind_params, incorrect number of fields bound");
                return Err(TaosError::new(
                    Code::FAILED,
                    "incorrect number of fields bound",
                ));
            }

            let mut cols = Vec::with_capacity(len);
            for i in 0..len {
                if let Some(col) = map.remove(&i) {
                    debug!("move_to_bind_params, idx: {i}, col: {col:?}");
                    cols.push(col);
                }
            }

            let param = Stmt2BindParam::new(self.tbname.clone(), self.tags.clone(), Some(cols));
            self.bind_params.push(param);
        }

        Ok(())
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_init(taos: *mut TAOS) -> *mut TAOS_STMT {
    taos_stmt_init_with_reqid(taos, generate_req_id() as _)
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_init_with_reqid(taos: *mut TAOS, reqid: i64) -> *mut TAOS_STMT {
    debug!("taos_stmt_init_with_reqid start, taos: {taos:?}, reqid: {reqid}");
    let taos_stmt: TaosMaybeError<TaosStmt> = match stmt_init(taos, reqid as _, false, false) {
        Ok(taos_stmt) => taos_stmt.into(),
        Err(err) => {
            error!("taos_stmt_init_with_reqid failed, err: {err:?}");
            set_err_and_get_code(err);
            return ptr::null_mut();
        }
    };
    debug!("taos_stmt_init_with_reqid, taos_stmt: {taos_stmt:?}");
    let res = Box::into_raw(Box::new(taos_stmt)) as _;
    debug!("taos_stmt_init_with_reqid succ, res: {res:?}");
    res
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_init_with_options(
    taos: *mut TAOS,
    options: *mut TAOS_STMT_OPTIONS,
) -> *mut TAOS_STMT {
    debug!("taos_stmt_init_with_options start, taos: {taos:?}, options: {options:?}");
    let (req_id, single_stb_insert, single_table_bind_once) = match options.as_ref() {
        Some(options) => (
            options.reqId as u64,
            options.singleStbInsert,
            options.singleTableBindOnce,
        ),
        None => (generate_req_id(), false, false),
    };

    let taos_stmt: TaosMaybeError<TaosStmt> =
        match stmt_init(taos, req_id, single_stb_insert, single_table_bind_once) {
            Ok(taos_stmt) => taos_stmt.into(),
            Err(err) => {
                error!("taos_stmt_init_with_options failed, err: {err:?}");
                set_err_and_get_code(err);
                return ptr::null_mut();
            }
        };
    debug!("taos_stmt_init_with_options, taos_stmt: {taos_stmt:?}");
    let res = Box::into_raw(Box::new(taos_stmt)) as _;
    debug!("taos_stmt_init_with_options succ, res: {res:?}");
    res
}

unsafe fn stmt_init(
    taos: *mut TAOS,
    req_id: u64,
    single_stb_insert: bool,
    single_table_bind_once: bool,
) -> TaosResult<TaosStmt> {
    debug!("stmt_init start, req_id: 0x{req_id:x}, single_stb_insert: {single_stb_insert}, single_table_bind_once: {single_table_bind_once}");

    let taos = (taos as *mut Taos)
        .as_mut()
        .ok_or(TaosError::new(Code::FAILED, "taos is null"))?;

    let stmt2 = Stmt2::new(taos.client_cloned());

    block_in_place_or_global(stmt2.init_with_options(
        req_id,
        single_stb_insert,
        single_table_bind_once,
    ))?;

    let taos_stmt = TaosStmt::new(stmt2, single_stb_insert && single_table_bind_once);
    debug!("stmt_init succ, taos_stmt: {taos_stmt:?}");
    Ok(taos_stmt)
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_prepare(
    stmt: *mut TAOS_STMT,
    sql: *const c_char,
    length: c_ulong,
) -> c_int {
    debug!("taos_stmt_prepare start, stmt: {stmt:?}, sql: {sql:?}, length: {length}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null")),
    };

    let taos_stmt = match maybe_err.deref_mut() {
        Some(taos_stmt) => taos_stmt,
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

    debug!("taos_stmt_prepare, sql: {sql}");

    let stmt2 = &mut taos_stmt.stmt2;

    if let Err(err) = stmt2.prepare(sql) {
        error!("taos_stmt_prepare failed, err: {err:?}");
        maybe_err.with_err(Some(TaosError::new(err.code(), &err.to_string())));
        return format_errno(err.code().into());
    }

    if stmt2.is_insert().unwrap() {
        let mut tag_fields = Vec::new();
        let mut col_fields = Vec::new();

        for field in stmt2.fields().unwrap() {
            if field.bind_type == BindType::Tag {
                tag_fields.push(field.clone());
            } else if field.bind_type == BindType::Column {
                col_fields.push(field.clone());
            }
        }

        taos_stmt.tag_fields = Some(tag_fields);
        taos_stmt.col_fields = Some(col_fields);
    }

    debug!("taos_stmt_prepare succ, taos_stmt: {taos_stmt:?}");

    maybe_err.clear_err();
    clear_err_and_ret_succ()
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_set_tbname_tags(
    stmt: *mut TAOS_STMT,
    name: *const c_char,
    tags: *mut TAOS_MULTI_BIND,
) -> c_int {
    debug!("taos_stmt_set_tbname_tags, stmt: {stmt:?}, name: {name:?}, tags: {tags:?}");
    let code = taos_stmt_set_tbname(stmt, name);
    if code != 0 {
        return code;
    }
    taos_stmt_set_tags(stmt, tags)
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_set_tbname(stmt: *mut TAOS_STMT, name: *const c_char) -> c_int {
    debug!("taos_stmt_set_tbname start, stmt: {stmt:?}, name: {name:?}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null")),
    };

    let taos_stmt = match maybe_err.deref_mut() {
        Some(taos_stmt) => taos_stmt,
        None => {
            maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "stmt is invalid")));
            return format_errno(Code::INVALID_PARA.into());
        }
    };

    let name = match CStr::from_ptr(name).to_str() {
        Ok(name) => name,
        Err(_) => {
            maybe_err.with_err(Some(TaosError::new(
                Code::INVALID_PARA,
                "name is invalid utf-8",
            )));
            return format_errno(Code::INVALID_PARA.into());
        }
    };

    taos_stmt.set_tbname(name.to_owned());

    debug!("taos_stmt_set_tbname succ, taos_stmt: {taos_stmt:?}");

    maybe_err.clear_err();
    clear_err_and_ret_succ()
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_set_tags(
    stmt: *mut TAOS_STMT,
    tags: *mut TAOS_MULTI_BIND,
) -> c_int {
    debug!("taos_stmt_set_tags start, stmt: {stmt:?}, tags: {tags:?}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null")),
    };

    let taos_stmt = match maybe_err.deref_mut() {
        Some(taos_stmt) => taos_stmt,
        None => {
            maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "stmt is invalid")));
            return format_errno(Code::INVALID_PARA.into());
        }
    };

    let stmt2 = &mut taos_stmt.stmt2;

    match stmt2.is_insert() {
        Some(true) => {}
        Some(false) => {
            maybe_err.with_err(Some(TaosError::new(
                Code::FAILED,
                "taos_stmt_set_tags can only be called for insertion",
            )));
            return format_errno(Code::FAILED.into());
        }
        None => {
            maybe_err.with_err(Some(TaosError::new(
                Code::FAILED,
                "taos_stmt_prepare is not called",
            )));
            return format_errno(Code::FAILED.into());
        }
    }

    let tag_cnt = taos_stmt
        .tag_fields
        .as_ref()
        .map_or(0, |fields| fields.len());

    let binds = slice::from_raw_parts(tags, tag_cnt);
    let tags: Result<Vec<Value>, _> = binds.iter().map(|bind| bind.to_value()).collect();
    let tags = match tags {
        Ok(tags) => tags,
        Err(err) => {
            error!("taos_stmt_set_tags failed, err: {err:?}");
            let code = err.code();
            maybe_err.with_err(Some(err));
            return format_errno(code.into());
        }
    };

    taos_stmt.set_tags(tags);
    debug!("taos_stmt_set_tags succ, taos_stmt: {taos_stmt:?}");

    maybe_err.clear_err();
    clear_err_and_ret_succ()
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_set_sub_tbname(
    stmt: *mut TAOS_STMT,
    name: *const c_char,
) -> c_int {
    taos_stmt_set_tbname(stmt, name)
}

#[no_mangle]
#[allow(non_snake_case)]
pub unsafe extern "C" fn taos_stmt_get_tag_fields(
    stmt: *mut TAOS_STMT,
    fieldNum: *mut c_int,
    fields: *mut *mut TAOS_FIELD_E,
) -> c_int {
    debug!("taos_stmt_get_tag_fields start, stmt: {stmt:?}, field_num: {fieldNum:?}, fields: {fields:?}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null")),
    };

    let taos_stmt = match maybe_err.deref_mut() {
        Some(taos_stmt) => taos_stmt,
        None => {
            maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "stmt is invalid")));
            return format_errno(Code::INVALID_PARA.into());
        }
    };

    if fieldNum.is_null() {
        maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "fieldNum is null")));
        return format_errno(Code::INVALID_PARA.into());
    }

    if fields.is_null() {
        maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "fields is null")));
        return format_errno(Code::INVALID_PARA.into());
    }

    let stmt2 = &mut taos_stmt.stmt2;

    match stmt2.is_insert() {
        Some(true) => {}
        Some(false) => {
            maybe_err.with_err(Some(TaosError::new(
                Code::FAILED,
                "taos_stmt_get_tag_fields can only be called for insertion",
            )));
            return format_errno(Code::FAILED.into());
        }
        None => {
            maybe_err.with_err(Some(TaosError::new(
                Code::FAILED,
                "taos_stmt_prepare is not called",
            )));
            return format_errno(Code::FAILED.into());
        }
    }

    let tag_fields: Vec<TAOS_FIELD_E> = taos_stmt
        .tag_fields
        .as_ref()
        .unwrap()
        .iter()
        .map(|field| field.into())
        .collect();

    debug!("taos_stmt_get_tag_fields, fields: {tag_fields:?}");

    *fieldNum = tag_fields.len() as _;

    if !tag_fields.is_empty() {
        *fields = Box::into_raw(tag_fields.into_boxed_slice()) as _;
        taos_stmt.tag_fields_addr = Some(*fields as usize);
    }

    debug!("taos_stmt_get_tag_fields succ, taos_stmt: {taos_stmt:?}");

    maybe_err.clear_err();
    clear_err_and_ret_succ()
}

#[no_mangle]
#[allow(non_snake_case)]
pub unsafe extern "C" fn taos_stmt_get_col_fields(
    stmt: *mut TAOS_STMT,
    fieldNum: *mut c_int,
    fields: *mut *mut TAOS_FIELD_E,
) -> c_int {
    debug!("taos_stmt_get_col_fields start, stmt: {stmt:?}, field_num: {fieldNum:?}, fields: {fields:?}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null")),
    };

    let taos_stmt = match maybe_err.deref_mut() {
        Some(taos_stmt) => taos_stmt,
        None => {
            maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "stmt is invalid")));
            return format_errno(Code::INVALID_PARA.into());
        }
    };

    if fieldNum.is_null() {
        maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "fieldNum is null")));
        return format_errno(Code::INVALID_PARA.into());
    }

    if fields.is_null() {
        maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "fields is null")));
        return format_errno(Code::INVALID_PARA.into());
    }

    let stmt2 = &mut taos_stmt.stmt2;

    match stmt2.is_insert() {
        Some(true) => {}
        Some(false) => {
            maybe_err.with_err(Some(TaosError::new(
                Code::FAILED,
                "taos_stmt_get_col_fields can only be called for insertion",
            )));
            return format_errno(Code::FAILED.into());
        }
        None => {
            maybe_err.with_err(Some(TaosError::new(
                Code::FAILED,
                "taos_stmt_prepare is not called",
            )));
            return format_errno(Code::FAILED.into());
        }
    }

    let col_fields: Vec<TAOS_FIELD_E> = taos_stmt
        .col_fields
        .as_ref()
        .unwrap()
        .iter()
        .map(|field| field.into())
        .collect();

    debug!("taos_stmt_get_col_fields, fields: {col_fields:?}");

    *fieldNum = col_fields.len() as _;

    if !col_fields.is_empty() {
        *fields = Box::into_raw(col_fields.into_boxed_slice()) as _;
        taos_stmt.col_fields_addr = Some(*fields as usize);
    }

    debug!("taos_stmt_get_col_fields succ, taos_stmt: {taos_stmt:?}");

    maybe_err.clear_err();
    clear_err_and_ret_succ()
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_reclaim_fields(stmt: *mut TAOS_STMT, fields: *mut TAOS_FIELD_E) {
    debug!("taos_stmt_reclaim_fields start, stmt: {stmt:?}, fields: {fields:?}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => {
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null"));
            return;
        }
    };

    let taos_stmt = match maybe_err.deref_mut() {
        Some(taos_stmt) => taos_stmt,
        None => {
            maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "stmt is invalid")));
            return;
        }
    };

    if fields.is_null() {
        maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "fields is null")));
        return;
    }

    if let Some(addr) = taos_stmt.tag_fields_addr {
        if addr == fields as usize {
            let len = taos_stmt
                .tag_fields
                .as_ref()
                .map_or(0, |fields| fields.len());
            let _ = Vec::from_raw_parts(fields, len, len);
            taos_stmt.tag_fields_addr = None;
            maybe_err.clear_err();
            clear_err_and_ret_succ();
            return;
        }
    }

    if let Some(addr) = taos_stmt.col_fields_addr {
        if addr == fields as usize {
            let len = taos_stmt
                .col_fields
                .as_ref()
                .map_or(0, |fields| fields.len());
            let _ = Vec::from_raw_parts(fields, len, len);
            taos_stmt.col_fields_addr = None;
            maybe_err.clear_err();
            clear_err_and_ret_succ();
            return;
        }
    }

    maybe_err.with_err(Some(TaosError::new(
        Code::INVALID_PARA,
        "fields is invalid",
    )));
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_is_insert(stmt: *mut TAOS_STMT, insert: *mut c_int) -> c_int {
    debug!("taos_stmt_is_insert start, stmt: {stmt:?}, insert: {insert:?}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null")),
    };

    let taos_stmt = match maybe_err.deref_mut() {
        Some(taos_stmt) => taos_stmt,
        None => {
            maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "stmt is invalid")));
            return format_errno(Code::INVALID_PARA.into());
        }
    };

    if insert.is_null() {
        maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "insert is null")));
        return format_errno(Code::INVALID_PARA.into());
    }

    let stmt2 = &mut taos_stmt.stmt2;

    if stmt2.is_insert().is_none() {
        maybe_err.with_err(Some(TaosError::new(
            Code::FAILED,
            "taos_stmt_prepare is not called",
        )));
        return format_errno(Code::FAILED.into());
    }

    let is_insert = stmt2.is_insert().unwrap();
    *insert = is_insert as _;

    debug!("taos_stmt_is_insert succ, is_insert: {is_insert}");

    maybe_err.clear_err();
    clear_err_and_ret_succ()
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_num_params(stmt: *mut TAOS_STMT, nums: *mut c_int) -> c_int {
    debug!("taos_stmt_num_params start, stmt: {stmt:?}, nums: {nums:?}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null")),
    };

    let taos_stmt = match maybe_err.deref_mut() {
        Some(taos_stmt) => taos_stmt,
        None => {
            maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "stmt is invalid")));
            return format_errno(Code::INVALID_PARA.into());
        }
    };

    if nums.is_null() {
        maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "nums is null")));
        return format_errno(Code::INVALID_PARA.into());
    }

    let stmt2 = &mut taos_stmt.stmt2;
    if let Some(cnt) = stmt2.fields_count() {
        *nums = cnt as _;
    } else {
        maybe_err.with_err(Some(TaosError::new(
            Code::FAILED,
            "taos_stmt_prepare is not called",
        )));
        return format_errno(Code::FAILED.into());
    }

    debug!("taos_stmt_num_params succ");

    maybe_err.clear_err();
    clear_err_and_ret_succ()
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_get_param(
    stmt: *mut TAOS_STMT,
    idx: c_int,
    r#type: *mut c_int,
    bytes: *mut c_int,
) -> c_int {
    debug!(
        "taos_stmt_get_param start, stmt: {stmt:?}, idx: {idx}, type: {type:?}, bytes: {bytes:?}"
    );

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null")),
    };

    let taos_stmt = match maybe_err.deref_mut() {
        Some(taos_stmt) => taos_stmt,
        None => {
            maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "stmt is invalid")));
            return format_errno(Code::INVALID_PARA.into());
        }
    };

    if r#type.is_null() {
        maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "type is null")));
        return format_errno(Code::INVALID_PARA.into());
    }

    if bytes.is_null() {
        maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "bytes is null")));
        return format_errno(Code::INVALID_PARA.into());
    }

    let stmt2 = &mut taos_stmt.stmt2;

    match stmt2.is_insert() {
        Some(true) => {}
        Some(false) => {
            maybe_err.with_err(Some(TaosError::new(
                Code::FAILED,
                "taos_stmt_get_param can only be called for insertion",
            )));
            return format_errno(Code::FAILED.into());
        }
        None => {
            maybe_err.with_err(Some(TaosError::new(
                Code::FAILED,
                "taos_stmt_prepare is not called",
            )));
            return format_errno(Code::FAILED.into());
        }
    }

    let col_cnt = taos_stmt
        .col_fields
        .as_ref()
        .map_or(0, |fields| fields.len());

    if idx < 0 || (idx as usize) >= col_cnt {
        maybe_err.with_err(Some(TaosError::new(
            Code::INVALID_PARA,
            "idx is out of range",
        )));
        return format_errno(Code::INVALID_PARA.into());
    }

    let field = taos_stmt
        .col_fields
        .as_ref()
        .unwrap()
        .get(idx as usize)
        .unwrap();

    *r#type = field.field_type as _;
    *bytes = field.bytes as _;

    debug!("taos_stmt_get_param succ, field: {field:?}");

    maybe_err.clear_err();
    clear_err_and_ret_succ()
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_add_batch(stmt: *mut TAOS_STMT) -> c_int {
    debug!("taos_stmt_add_batch start, stmt: {stmt:?}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null")),
    };

    let taos_stmt = match maybe_err.deref_mut() {
        Some(taos_stmt) => taos_stmt,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is invalid")),
    };

    let stmt2 = &mut taos_stmt.stmt2;

    match stmt2.is_insert() {
        Some(true) => {}
        Some(false) => {
            maybe_err.with_err(Some(TaosError::new(
                Code::FAILED,
                "taos_stmt_add_batch can only be called for insertion",
            )));
            return format_errno(Code::FAILED.into());
        }
        None => {
            maybe_err.with_err(Some(TaosError::new(
                Code::FAILED,
                "taos_stmt_prepare is not called",
            )));
            return format_errno(Code::FAILED.into());
        }
    }

    if let Err(err) = taos_stmt.move_to_bind_params() {
        error!("taos_stmt_add_batch failed, err: {err:?}");
        maybe_err.with_err(Some(TaosError::new(err.code(), &err.to_string())));
        return format_errno(err.code().into());
    }

    debug!("taos_stmt_add_batch succ, taos_stmt: {taos_stmt:?}");

    maybe_err.with_err(None);
    clear_err_and_ret_succ()
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_execute(stmt: *mut TAOS_STMT) -> c_int {
    debug!("taos_stmt_execute start, stmt: {stmt:?}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null")),
    };

    let taos_stmt = match maybe_err.deref_mut() {
        Some(taos_stmt) => taos_stmt,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is invalid")),
    };

    if let Err(err) = taos_stmt.move_to_bind_params() {
        error!("taos_stmt_execute failed, err: {err:?}");
        maybe_err.with_err(Some(TaosError::new(err.code(), &err.to_string())));
        return format_errno(err.code().into());
    }

    debug!("taos_stmt_execute, taos_stmt: {taos_stmt:?}");

    let stmt2 = &mut taos_stmt.stmt2;

    let params = std::mem::take(&mut taos_stmt.bind_params);
    debug!("taos_stmt_execute, params: {params:?}");

    if let Err(err) = stmt2.bind(&params) {
        error!("taos_stmt_execute failed, err: {err:?}");
        maybe_err.with_err(Some(TaosError::new(err.code(), &err.to_string())));
        return format_errno(err.code().into());
    }

    match stmt2.exec() {
        Ok(_) => {
            debug!("taos_stmt_execute succ");
            maybe_err.clear_err();
            clear_err_and_ret_succ()
        }
        Err(err) => {
            error!("taos_stmt_execute failed, err: {err:?}");
            maybe_err.with_err(Some(TaosError::new(err.code(), &err.to_string())));
            format_errno(err.code().into())
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_use_result(stmt: *mut TAOS_STMT) -> *mut TAOS_RES {
    debug!("taos_stmt_use_result start, stmt: {stmt:?}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => {
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null"));
            return ptr::null_mut();
        }
    };

    let stmt2 = match maybe_err.deref_mut() {
        Some(taos_stmt) => &mut taos_stmt.stmt2,
        None => {
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is invalid"));
            return ptr::null_mut();
        }
    };

    match stmt2.result_set() {
        Ok(rs) => {
            let rs: TaosMaybeError<ResultSet> = ResultSet::Query(QueryResultSet::new(rs)).into();
            debug!("taos_stmt_use_result succ, result_set: {rs:?}");
            maybe_err.clear_err();
            clear_err_and_ret_succ();
            Box::into_raw(Box::new(rs)) as _
        }
        Err(err) => {
            error!("taos_stmt_use_result failed, err: {err:?}");
            maybe_err.with_err(Some(TaosError::new(err.code(), &err.to_string())));
            ptr::null_mut()
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_close(stmt: *mut TAOS_STMT) -> c_int {
    debug!("taos_stmt_close, stmt: {stmt:?}");
    if stmt.is_null() {
        return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null"));
    }
    let _ = Box::from_raw(stmt as *mut TaosMaybeError<TaosStmt>);
    clear_err_and_ret_succ()
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_errstr(stmt: *mut TAOS_STMT) -> *mut c_char {
    taos_errstr(stmt as _) as _
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_affected_rows(stmt: *mut TAOS_STMT) -> c_int {
    debug!("taos_stmt_affected_rows start, stmt: {stmt:?}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null")),
    };

    let stmt2 = match maybe_err.deref_mut() {
        Some(taos_stmt) => &mut taos_stmt.stmt2,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is invalid")),
    };

    debug!(
        "taos_stmt_affected_rows succ, affected_rows: {}",
        stmt2.affected_rows()
    );

    stmt2.affected_rows() as _
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_affected_rows_once(stmt: *mut TAOS_STMT) -> c_int {
    debug!("taos_stmt_affected_rows_once start, stmt: {stmt:?}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null")),
    };

    let stmt2 = match maybe_err.deref_mut() {
        Some(taos_stmt) => &mut taos_stmt.stmt2,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is invalid")),
    };

    debug!(
        "taos_stmt_affected_rows_once succ, affected_rows_once: {}",
        stmt2.affected_rows_once(),
    );

    stmt2.affected_rows_once() as _
}

#[cfg(test)]
mod tests;

pub mod binding;
