#![allow(non_snake_case)]

use std::borrow::Cow;
use std::cell::UnsafeCell;
use std::collections::HashMap;
use std::ffi::{c_char, c_int, c_ulong, c_void, CStr, CString};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Waker};

use dlopen2::raw::Library;
use exec_future::ExecFuture;
use taos_query::common::{c_field_t, raw_data_t, JsonMeta, RawData, SmlData};
use taos_query::prelude::{Code, Field, Precision, RawError};
use taos_query::tmq::Assignment;
use taos_query::RawBlock;
use tracing::instrument;

use self::query_future::QueryFuture;
use crate::into_c_str::IntoCStr;
use crate::types::{
    from_raw_fields, taos_async_fetch_cb, taos_async_query_cb, tmq_commit_cb, tmq_conf_res_t,
    tmq_conf_t, tmq_list_t, tmq_res_t, tmq_resp_err_t, tmq_t, TaosMultiBind, TaosStmt2Bindv,
    TaosStmt2Option, TAOS, TAOS_RES, TAOS_ROW, TAOS_STMT, TAOS_STMT2, TSDB_OPTION,
};
use crate::{err_or, Auth};

mod exec_future;
mod query_future;

lazy_static::lazy_static! {
    static ref RAW_LIBRARIES: Mutex<HashMap<PathBuf, Arc<Library>>> = Mutex::new(HashMap::new());
}

#[derive(Debug)]
#[allow(dead_code, non_snake_case)]
pub struct ApiEntry {
    lib: Arc<Library>,
    version: String,
    taos_init: unsafe extern "C" fn() -> c_int,
    taos_cleanup: unsafe extern "C" fn(),
    taos_get_client_info: unsafe extern "C" fn() -> *const c_char,
    taos_options: unsafe extern "C" fn(option: TSDB_OPTION, arg: *const c_void, ...) -> c_int,
    taos_connect: unsafe extern "C" fn(
        ip: *const c_char,
        user: *const c_char,
        pass: *const c_char,
        db: *const c_char,
        port: u16,
    ) -> *mut TAOS,
    taos_connect_totp: Option<
        unsafe extern "C" fn(
            ip: *const c_char,
            user: *const c_char,
            pass: *const c_char,
            totp: *const c_char,
            db: *const c_char,
            port: u16,
        ) -> *mut TAOS,
    >,
    taos_connect_token: Option<
        unsafe extern "C" fn(
            ip: *const c_char,
            token: *const c_char,
            db: *const c_char,
            port: u16,
        ) -> *mut TAOS,
    >,
    taos_close: unsafe extern "C" fn(taos: *mut TAOS),

    // error handler
    taos_errno: unsafe extern "C" fn(taos: *const TAOS) -> c_int,
    taos_errstr: unsafe extern "C" fn(taos: *const TAOS) -> *const c_char,

    // async query
    taos_fetch_rows_a:
        unsafe extern "C" fn(res: *mut TAOS_RES, fp: taos_async_fetch_cb, param: *mut c_void),
    taos_query_a: unsafe extern "C" fn(
        taos: *mut TAOS,
        sql: *const c_char,
        fp: taos_async_query_cb,
        param: *mut c_void,
    ),
    taos_result_block: Option<unsafe extern "C" fn(taos: *mut TAOS_RES) -> *mut *mut c_void>,
    taos_get_raw_block: Option<unsafe extern "C" fn(taos: *mut TAOS_RES) -> *mut c_void>,
    taos_fetch_raw_block_a: Option<
        unsafe extern "C" fn(res: *mut TAOS_RES, fp: taos_async_fetch_cb, param: *mut c_void),
    >,
    tmq_write_raw: Option<unsafe extern "C" fn(taos: *mut TAOS, meta: raw_data_t) -> i32>,
    taos_write_raw_block: Option<
        unsafe extern "C" fn(
            taos: *mut TAOS,
            nrows: i32,
            ptr: *const c_char,
            tbname: *const c_char,
        ) -> i32,
    >,
    taos_write_raw_block_with_reqid: Option<
        unsafe extern "C" fn(
            taos: *mut TAOS,
            nrows: i32,
            ptr: *const c_char,
            tbname: *const c_char,
            req_id: u64,
        ) -> i32,
    >,
    taos_write_raw_block_with_fields: Option<
        unsafe extern "C" fn(
            taos: *mut TAOS,
            nrows: i32,
            ptr: *const c_char,
            tbname: *const c_char,
            fields: *const c_field_t,
            fields_count: i32,
        ) -> i32,
    >,
    taos_write_raw_block_with_fields_with_reqid: Option<
        unsafe extern "C" fn(
            taos: *mut TAOS,
            nrows: i32,
            ptr: *const c_char,
            tbname: *const c_char,
            fields: *const c_field_t,
            fields_count: i32,
            req_id: u64,
        ) -> i32,
    >,

    // query
    taos_query: unsafe extern "C" fn(taos: *mut TAOS, sql: *const c_char) -> *mut TAOS_RES,
    taos_query_with_reqid: Option<
        unsafe extern "C" fn(taos: *mut TAOS, sql: *const c_char, req_id: u64) -> *mut TAOS_RES,
    >,
    taos_free_result: unsafe extern "C" fn(res: *mut TAOS_RES),
    taos_result_precision: unsafe extern "C" fn(res: *mut TAOS_RES) -> c_int,
    taos_field_count: unsafe extern "C" fn(res: *mut TAOS_RES) -> c_int,
    taos_affected_rows: unsafe extern "C" fn(res: *mut TAOS_RES) -> c_int,
    taos_fetch_fields: unsafe extern "C" fn(res: *mut TAOS_RES) -> *mut c_void,
    taos_fetch_lengths: unsafe extern "C" fn(res: *mut TAOS_RES) -> *mut c_int,
    taos_fetch_block: unsafe extern "C" fn(res: *mut TAOS_RES, rows: *mut TAOS_ROW) -> c_int,
    taos_fetch_block_s: Option<
        unsafe extern "C" fn(
            res: *mut TAOS_RES,
            num_of_rows: *mut c_int,
            rows: *mut TAOS_ROW,
        ) -> c_int,
    >,
    taos_fetch_raw_block: Option<
        unsafe extern "C" fn(res: *mut TAOS_RES, num: *mut i32, data: *mut *mut c_void) -> c_int,
    >,

    #[allow(non_snake_case)]
    taos_get_table_vgId: Option<
        unsafe extern "C" fn(
            taos: *mut TAOS,
            db: *const c_char,
            table: *const c_char,
            vgId: *mut i32,
        ) -> c_int,
    >,

    #[allow(non_snake_case)]
    taos_get_tables_vgId: Option<
        unsafe extern "C" fn(
            taos: *mut TAOS,
            db: *const c_char,
            table: *const *const c_char,
            tableNum: c_int,
            vgId: *mut i32,
        ) -> c_int,
    >,

    pub(crate) stmt: StmtApi,
    pub(crate) stmt2: Stmt2Api,
    pub(crate) tmq: Option<TmqApi>,

    taos_schemaless_insert_raw: Option<
        unsafe extern "C" fn(
            taos: *mut TAOS,
            lines: *const c_char,
            len: c_int,
            totalRows: *mut i32,
            protocol: c_int,
            precision: c_int,
        ) -> *mut TAOS_RES,
    >,

    taos_schemaless_insert_raw_with_reqid: Option<
        unsafe extern "C" fn(
            taos: *mut TAOS,
            lines: *const c_char,
            len: c_int,
            totalRows: *mut i32,
            protocol: c_int,
            precision: c_int,
            req_id: u64,
        ) -> *mut TAOS_RES,
    >,

    taos_schemaless_insert_raw_ttl: Option<
        unsafe extern "C" fn(
            taos: *mut TAOS,
            lines: *const c_char,
            len: c_int,
            totalRows: *mut i32,
            protocol: c_int,
            precision: c_int,
            ttl: i32,
        ) -> *mut TAOS_RES,
    >,

    taos_schemaless_insert_raw_ttl_with_reqid: Option<
        unsafe extern "C" fn(
            taos: *mut TAOS,
            lines: *const c_char,
            len: c_int,
            totalRows: *mut i32,
            protocol: c_int,
            precision: c_int,
            ttl: i32,
            req_id: u64,
        ) -> *mut TAOS_RES,
    >,
}

#[derive(Clone, Copy, Debug)]
pub struct TmqListApi {
    tmq_list_new: unsafe extern "C" fn() -> *mut tmq_list_t,
    tmq_list_append: unsafe extern "C" fn(arg1: *mut tmq_list_t, arg2: *const c_char) -> i32,
    tmq_list_destroy: unsafe extern "C" fn(list: *mut tmq_list_t),
    tmq_list_get_size: unsafe extern "C" fn(list: *const tmq_list_t) -> i32,
    tmq_list_to_c_array: unsafe extern "C" fn(list: *const tmq_list_t) -> *const *mut c_char,
}

#[derive(Debug, Clone, Copy)]
pub struct TmqConfApi {
    tmq_conf_new: unsafe extern "C" fn() -> *mut tmq_conf_t,

    tmq_conf_destroy: unsafe extern "C" fn(conf: *mut tmq_conf_t),

    tmq_conf_set: unsafe extern "C" fn(
        conf: *mut tmq_conf_t,
        key: *const c_char,
        value: *const c_char,
    ) -> tmq_conf_res_t,

    #[allow(dead_code)]
    tmq_conf_set_auto_commit_cb:
        unsafe extern "C" fn(conf: *mut tmq_conf_t, cb: tmq_commit_cb, param: *mut c_void),

    tmq_consumer_new: unsafe extern "C" fn(
        conf: *mut tmq_conf_t,
        errstr: *mut c_char,
        errstr_len: i32,
    ) -> *mut tmq_t,
}

#[derive(Clone, Copy, Debug)]
pub struct TmqApi {
    tmq_get_res_type: unsafe extern "C" fn(res: *mut TAOS_RES) -> tmq_res_t,
    tmq_get_table_name: unsafe extern "C" fn(res: *mut TAOS_RES) -> *const c_char,
    tmq_get_db_name: unsafe extern "C" fn(res: *mut TAOS_RES) -> *const c_char,
    tmq_get_json_meta: unsafe extern "C" fn(res: *mut TAOS_RES) -> *mut c_char,
    tmq_free_json_meta: unsafe extern "C" fn(json: *mut c_char),
    tmq_get_topic_name: unsafe extern "C" fn(res: *mut TAOS_RES) -> *const c_char,
    tmq_get_vgroup_id: unsafe extern "C" fn(res: *mut TAOS_RES) -> i32,
    tmq_get_raw: unsafe extern "C" fn(res: *mut TAOS_RES, raw: *mut raw_data_t) -> i32,
    tmq_free_raw: unsafe extern "C" fn(raw: raw_data_t) -> i32,

    pub(crate) tmq_subscribe:
        unsafe extern "C" fn(tmq: *mut tmq_t, topics: *mut tmq_list_t) -> tmq_resp_err_t,
    pub(crate) tmq_unsubscribe: unsafe extern "C" fn(tmq: *mut tmq_t) -> tmq_resp_err_t,
    #[allow(dead_code)]
    pub(crate) tmq_subscription:
        unsafe extern "C" fn(tmq: *mut tmq_t, topic_list: *mut *mut tmq_list_t) -> tmq_resp_err_t,
    pub(crate) tmq_consumer_poll:
        unsafe extern "C" fn(tmq: *mut tmq_t, blocking_time: i64) -> *mut TAOS_RES,
    pub(crate) tmq_consumer_close: unsafe extern "C" fn(tmq: *mut tmq_t) -> tmq_resp_err_t,
    pub(crate) tmq_commit_sync:
        unsafe extern "C" fn(tmq: *mut tmq_t, msg: *const TAOS_RES) -> tmq_resp_err_t,
    pub(crate) tmq_commit_async: unsafe extern "C" fn(
        tmq: *mut tmq_t,
        msg: *const TAOS_RES,
        cb: tmq_commit_cb,
        param: *mut c_void,
    ),

    pub(crate) tmq_commit_offset_sync: Option<
        unsafe extern "C" fn(
            tmq: *mut tmq_t,
            topic_name: *const c_char,
            vgroup_id: i32,
            offset: i64,
        ) -> tmq_resp_err_t,
    >,

    pub(crate) tmq_commit_offset_async: Option<
        unsafe extern "C" fn(
            tmq: *mut tmq_t,
            topic_name: *const c_char,
            vgroup_id: i32,
            offset: i64,
            cb: tmq_commit_cb,
            param: *mut c_void,
        ),
    >,

    pub(crate) tmq_get_topic_assignment: Option<
        unsafe extern "C" fn(
            tmq: *mut tmq_t,
            topic_name: *const c_char,
            tmq_topic_assignment: *mut *mut Assignment,
            num_of_assignment: *mut i32,
        ) -> tmq_resp_err_t,
    >,
    pub(crate) tmq_free_assignment: Option<unsafe extern "C" fn(assignment: *mut Assignment)>,

    pub(crate) tmq_offset_seek: Option<
        unsafe extern "C" fn(
            tmq: *mut tmq_t,
            topic_name: *const c_char,
            vgroup_id: i32,
            offset: i64,
        ) -> tmq_resp_err_t,
    >,

    pub(crate) tmq_committed: Option<
        unsafe extern "C" fn(
            tmq: *mut tmq_t,
            topic_name: *const c_char,
            vgroup_id: i32,
        ) -> tmq_resp_err_t,
    >,

    pub(crate) tmq_position: Option<
        unsafe extern "C" fn(
            tmq: *mut tmq_t,
            topic_name: *const c_char,
            vgroup_id: i32,
        ) -> tmq_resp_err_t,
    >,

    pub(crate) tmq_err2str: unsafe extern "C" fn(err: tmq_resp_err_t) -> *const c_char,

    pub(crate) conf_api: TmqConfApi,
    pub(crate) list_api: TmqListApi,
}

#[derive(Clone, Copy, Debug)]
#[allow(dead_code)]
pub struct StmtApi {
    pub(crate) taos_stmt_init: unsafe extern "C" fn(taos: *mut TAOS) -> *mut TAOS_STMT,

    pub(crate) taos_stmt_init_with_reqid:
        Option<unsafe extern "C" fn(taos: *mut TAOS, req_id: u64) -> *mut TAOS_STMT>,

    pub(crate) taos_stmt_prepare:
        unsafe extern "C" fn(stmt: *mut TAOS_STMT, sql: *const c_char, length: c_ulong) -> c_int,

    pub(crate) taos_stmt_set_tbname_tags: Option<
        unsafe extern "C" fn(stmt: *mut TAOS_STMT, name: *const c_char, tags: *mut c_void) -> c_int,
    >,

    pub(crate) taos_stmt_set_tbname:
        Option<unsafe extern "C" fn(stmt: *mut TAOS_STMT, name: *const c_char) -> c_int>,

    pub(crate) taos_stmt_set_tags:
        Option<unsafe extern "C" fn(stmt: *mut TAOS_STMT, tags: *mut c_void) -> c_int>,

    pub(crate) taos_stmt_set_sub_tbname:
        Option<unsafe extern "C" fn(stmt: *mut TAOS_STMT, name: *const c_char) -> c_int>,

    pub(crate) taos_stmt_is_insert:
        unsafe extern "C" fn(stmt: *mut TAOS_STMT, insert: *mut c_int) -> c_int,

    pub(crate) taos_stmt_num_params:
        unsafe extern "C" fn(stmt: *mut TAOS_STMT, nums: *mut c_int) -> c_int,

    pub(crate) taos_stmt_get_param: unsafe extern "C" fn(
        stmt: *mut TAOS_STMT,
        idx: c_int,
        type_: *mut c_int,
        bytes: *mut c_int,
    ) -> c_int,

    pub(crate) taos_stmt_bind_param:
        unsafe extern "C" fn(stmt: *mut TAOS_STMT, bind: *const c_void) -> c_int,

    pub(crate) taos_stmt_bind_param_batch:
        Option<unsafe extern "C" fn(stmt: *mut TAOS_STMT, bind: *const TaosMultiBind) -> c_int>,

    pub(crate) taos_stmt_bind_single_param_batch: Option<
        unsafe extern "C" fn(
            stmt: *mut TAOS_STMT,
            bind: *const TaosMultiBind,
            colIdx: c_int,
        ) -> c_int,
    >,

    pub(crate) taos_stmt_add_batch: unsafe extern "C" fn(stmt: *mut TAOS_STMT) -> c_int,

    pub(crate) taos_stmt_execute: unsafe extern "C" fn(stmt: *mut TAOS_STMT) -> c_int,

    pub(crate) taos_stmt_affected_rows: Option<unsafe extern "C" fn(stmt: *mut TAOS_STMT) -> c_int>,

    pub(crate) taos_stmt_use_result: unsafe extern "C" fn(stmt: *mut TAOS_STMT) -> *mut TAOS_RES,

    pub(crate) taos_stmt_close: unsafe extern "C" fn(stmt: *mut TAOS_STMT) -> c_int,

    pub(crate) taos_stmt_errstr:
        Option<unsafe extern "C" fn(stmt: *mut TAOS_STMT) -> *const c_char>,
}

#[derive(Debug, Clone, Copy)]
pub struct Stmt2Api {
    taos_stmt2_init: Option<
        unsafe extern "C" fn(taos: *mut TAOS, option: *mut TaosStmt2Option) -> *mut TAOS_STMT2,
    >,

    taos_stmt2_prepare: Option<
        unsafe extern "C" fn(stmt: *mut TAOS_STMT2, sql: *const c_char, length: c_ulong) -> c_int,
    >,

    taos_stmt2_bind_param: Option<
        unsafe extern "C" fn(
            stmt: *mut TAOS_STMT2,
            bindv: *mut TaosStmt2Bindv,
            col_idx: i32,
        ) -> c_int,
    >,

    taos_stmt2_exec:
        Option<unsafe extern "C" fn(stmt: *mut TAOS_STMT2, affected_rows: *mut c_int) -> c_int>,

    taos_stmt2_close: Option<unsafe extern "C" fn(stmt: *mut TAOS_STMT2) -> c_int>,

    taos_stmt2_error: Option<unsafe extern "C" fn(stmt: *mut TAOS_STMT2) -> *mut c_char>,
}

#[derive(Debug, Clone)]
pub struct RawTaos {
    pub(crate) c: Arc<ApiEntry>,
    ptr: *mut TAOS,
}

unsafe impl Send for RawTaos {}
unsafe impl Sync for RawTaos {}

#[derive(Debug, Clone)]
pub struct RawRes {
    c: Arc<ApiEntry>,
    ptr: *mut TAOS_RES,
    owned: bool,
}

unsafe impl Send for RawRes {}
unsafe impl Sync for RawRes {}

/// Shared block state in a ResultSet.
#[derive(Default)]
pub struct BlockState {
    pub result: Option<Result<Option<(*mut c_void, usize)>, RawError>>,
    pub in_use: bool,
}

#[cfg(test)]
mod tests;

mod api;
mod connection;
mod result;
