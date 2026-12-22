// use dlopen2::wrapper::{Container, WrapperApi};
// use dlopen2::symbor::{Library, PtrOrNull, Ref, SymBorApi, Symbol};
use dlopen2::raw::Library;
use std::{
    borrow::Cow,
    ffi::{c_char, c_int, c_ulong, c_void, CStr, CString},
    sync::Arc,
};

use taos_query::{
    common::{c_field_t, raw_data_t},
    prelude::{Code, RawError},
    tmq::Assignment,
};

use crate::{
    into_c_str::IntoCStr,
    types::{
        taos_async_fetch_cb, taos_async_query_cb, tmq_commit_cb, tmq_conf_res_t, tmq_conf_t,
        tmq_list_t, tmq_res_t, tmq_resp_err_t, tmq_t, TaosMultiBind, TAOS, TAOS_RES, TAOS_ROW,
        TAOS_STMT, TSDB_OPTION,
    },
    Auth,
};

mod calls;
mod loader;
mod query_future;
mod res;
mod taos;
pub(crate) mod tmq_config;

pub use res::{BlockState, RawRes};
pub use taos::RawTaos;
use tmq_config::TmqConfig;

#[derive(Debug)]
#[allow(dead_code, non_snake_case)]
pub struct ApiEntry {
    lib: Arc<Library>,
    version: String,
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
    // taos_result_block: Option<unsafe extern "C" fn(taos: *mut TAOS_RES) -> *mut c_void>,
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

    // int taos_get_table_vgId(TAOS *taos, const char *db, const char *table, int *vgId)
    #[allow(non_snake_case)]
    taos_get_table_vgId: Option<
        unsafe extern "C" fn(
            taos: *mut TAOS,
            db: *const c_char,
            table: *const c_char,
            vgId: *mut i32,
        ) -> c_int,
    >,

    // int taos_get_tables_vgId(TAOS *taos, const char *db, const char *table[], int tableNum, int *vgId);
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
    // stmt
    pub(crate) stmt: StmtApi,
    //  tmq
    tmq: Option<TmqApi>,

    // sml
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

/// 已创建的 TMQ 消费者句柄及其静态函数表。
#[derive(Debug, Clone, Copy)]
pub(crate) struct TmqConsumerHandle {
    pub(crate) api: TmqApi,
    pub(crate) ptr: *mut tmq_t,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct TmqListApi {
    pub tmq_list_new: unsafe extern "C" fn() -> *mut tmq_list_t,
    tmq_list_append: unsafe extern "C" fn(arg1: *mut tmq_list_t, arg2: *const c_char) -> i32,
    tmq_list_destroy: unsafe extern "C" fn(list: *mut tmq_list_t),
    tmq_list_get_size: unsafe extern "C" fn(list: *const tmq_list_t) -> i32,
    tmq_list_to_c_array: unsafe extern "C" fn(list: *const tmq_list_t) -> *const *mut c_char,
}

impl TmqListApi {
    pub(crate) unsafe fn new(&self) -> *mut tmq_list_t {
        (self.tmq_list_new)()
    }
    pub(crate) unsafe fn destroy(&self, list: *mut tmq_list_t) {
        (self.tmq_list_destroy)(list)
    }

    pub(crate) unsafe fn from_c_str_iter<'a, T: IntoCStr<'a>>(
        &self,
        iter: impl IntoIterator<Item = T>,
    ) -> Result<*mut tmq_list_t, RawError> {
        let list = self.new();
        for item in iter {
            self.append(list, item)?;
        }
        Ok(list)
    }

    pub(crate) fn append<'a>(
        &self,
        list: *mut tmq_list_t,
        item: impl IntoCStr<'a>,
    ) -> Result<(), RawError> {
        let code = unsafe { (self.tmq_list_append)(list, item.into_c_str().as_ptr()) };
        if code == 0 {
            Ok(())
        } else {
            Err(RawError::new(Code::FAILED, "append tmq list error"))
        }
    }

    pub(crate) fn len(&self, list: *mut tmq_list_t) -> i32 {
        unsafe { (self.tmq_list_get_size)(list) }
    }
    pub(crate) fn as_c_str_slice(&self, list: *mut tmq_list_t) -> &[*mut c_char] {
        let len = self.len(list) as usize;
        let data = unsafe { (self.tmq_list_to_c_array)(list) };
        unsafe { std::slice::from_raw_parts(data, len) }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct TmqConfApi {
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

impl TmqConfApi {
    pub(crate) unsafe fn new(&self) -> *mut tmq_conf_t {
        (self.tmq_conf_new)()
    }
    pub(crate) unsafe fn destroy(&self, conf: *mut tmq_conf_t) {
        (self.tmq_conf_destroy)(conf)
    }
    pub(crate) unsafe fn set(
        &self,
        conf: *mut tmq_conf_t,
        k: &str,
        v: &str,
    ) -> Result<(), RawError> {
        let key = k.into_c_str();
        let value = v.into_c_str();
        (self.tmq_conf_set)(conf, key.as_ptr(), value.as_ptr()).ok(k, v)
    }

    // pub(crate) unsafe fn auto_commit_cb(
    //     &self,
    //     conf: *mut tmq_conf_t,
    //     cb: tmq_commit_cb,
    //     param: *mut c_void,
    // ) {
    //     (self.tmq_conf_set_auto_commit_cb)(conf, cb, param)
    // }

    pub(crate) unsafe fn consumer(&self, conf: *mut tmq_conf_t) -> Result<*mut tmq_t, RawError> {
        let mut err = [0; 256];
        let tmq = (self.tmq_consumer_new)(conf, err.as_mut_ptr() as _, 255);
        if err[0] != 0 {
            Err(RawError::from_string(
                String::from_utf8_lossy(&err).to_string(),
            ))
        } else if tmq.is_null() {
            Err(RawError::from_string("[optin] create new consumer failed"))
        } else {
            Ok(tmq)
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct TmqApi {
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

#[derive(Debug, Clone, Copy)]
#[allow(dead_code)]
pub(crate) struct StmtApi {
    pub(crate) taos_stmt_init: unsafe extern "C" fn(taos: *mut TAOS) -> *mut TAOS_STMT,

    pub(crate) taos_stmt_init_with_reqid:
        Option<unsafe extern "C" fn(taos: *mut TAOS, req_id: u64) -> *mut TAOS_STMT>,

    pub(crate) taos_stmt_prepare:
        unsafe extern "C" fn(stmt: *mut TAOS_STMT, sql: *const c_char, length: c_ulong) -> c_int,

    pub(crate) taos_stmt_set_tbname_tags:
        unsafe extern "C" fn(stmt: *mut TAOS_STMT, name: *const c_char, tags: *mut c_void) -> c_int,

    pub(crate) taos_stmt_set_tbname:
        unsafe extern "C" fn(stmt: *mut TAOS_STMT, name: *const c_char) -> c_int,

    pub(crate) taos_stmt_set_tags:
        Option<unsafe extern "C" fn(stmt: *mut TAOS_STMT, tags: *mut c_void) -> c_int>,

    pub(crate) taos_stmt_set_sub_tbname:
        unsafe extern "C" fn(stmt: *mut TAOS_STMT, name: *const c_char) -> c_int,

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
        unsafe extern "C" fn(stmt: *mut TAOS_STMT, bind: *const TaosMultiBind) -> c_int,

    pub(crate) taos_stmt_bind_single_param_batch: unsafe extern "C" fn(
        stmt: *mut TAOS_STMT,
        bind: *const TaosMultiBind,
        colIdx: c_int,
    ) -> c_int,

    pub(crate) taos_stmt_add_batch: unsafe extern "C" fn(stmt: *mut TAOS_STMT) -> c_int,

    pub(crate) taos_stmt_execute: unsafe extern "C" fn(stmt: *mut TAOS_STMT) -> c_int,

    pub(crate) taos_stmt_affected_rows: unsafe extern "C" fn(stmt: *mut TAOS_STMT) -> c_int,

    pub(crate) taos_stmt_use_result: unsafe extern "C" fn(stmt: *mut TAOS_STMT) -> *mut TAOS_RES,

    pub(crate) taos_stmt_close: unsafe extern "C" fn(stmt: *mut TAOS_STMT) -> c_int,

    pub(crate) taos_stmt_errstr: unsafe extern "C" fn(stmt: *mut TAOS_STMT) -> *const c_char,
}

impl ApiEntry {
    pub(crate) fn configure_tmq(&self, dsn: &taos_query::Dsn) -> Result<TmqConfig, RawError> {
        let api = self
            .tmq
            .ok_or_else(|| RawError::from_string("tmq api is not available"))?;
        TmqConfig::from_dsn(dsn, api.conf_api)
    }

    pub(crate) fn new_tmq_consumer(&self, conf: &TmqConfig) -> Result<TmqConsumerHandle, RawError> {
        let api = self
            .tmq
            .ok_or_else(|| RawError::from_string("tmq api is not available"))?;
        Ok(TmqConsumerHandle {
            api,
            ptr: conf.build()?,
        })
    }

    pub fn version(&self) -> &str {
        &self.version
    }

    pub fn is_v3(&self) -> bool {
        self.version.starts_with('3')
    }

    pub(super) fn options(&self, opt: TSDB_OPTION, val: &str) -> &Self {
        unsafe {
            let val = CString::new(val.as_bytes()).unwrap();
            (self.taos_options)(opt, val.as_ptr() as _);
        }
        self
    }

    pub(super) fn connect(&self, auth: &Auth) -> *mut TAOS {
        unsafe {
            (self.taos_connect)(
                auth.host_as_ptr(),
                auth.user_as_ptr(),
                auth.password_as_ptr(),
                auth.database_as_ptr(),
                auth.port(),
            )
        }
    }

    pub(super) fn connect_with_retries(
        &self,
        auth: &Auth,
        mut retries: u8,
    ) -> Result<*mut TAOS, RawError> {
        if retries == 0 {
            retries = 1;
        }
        loop {
            let ptr = self.connect(auth);
            if ptr.is_null() {
                retries -= 1;
                let err = self.check(ptr).unwrap_err();
                if retries <= 0 {
                    break Err(err);
                }
                if err.code() == 0x000B {
                    continue;
                } else {
                    break Err(err);
                }
            } else {
                break Ok(ptr);
            }
        }
    }

    pub(super) fn check(&self, ptr: *const TAOS_RES) -> Result<(), RawError> {
        let code: Code = unsafe { (self.taos_errno)(ptr as _) & 0xffff }.into();
        if code.success() {
            Ok(())
        } else {
            let message = unsafe {
                std::str::from_utf8_unchecked(CStr::from_ptr((self.taos_errstr)(ptr)).to_bytes())
            };
            Err(RawError::new(code, message))
        }
    }

    pub(crate) fn err_str(&self, res: *mut c_void) -> Cow<'_, str> {
        unsafe { CStr::from_ptr((self.taos_errstr)(res)) }.to_string_lossy()
    }
    pub(crate) fn errno(&self, res: *mut c_void) -> i32 {
        unsafe { (self.taos_errno)(res) }
    }
    pub(crate) fn free_result(&self, res: *mut c_void) {
        unsafe { (self.taos_free_result)(res) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_raw_taos() {
        let c = Arc::new(ApiEntry::open_default().unwrap());
        let taos = RawTaos::new(c, 1 as _).unwrap();
        let raw = raw_data_t {
            raw: std::ptr::null_mut(),
            raw_len: 0,
            raw_type: 2,
        };
        let err = taos.write_raw_meta(raw).unwrap_err();

        dbg!(&err);
        assert_eq!(
            err.to_string(),
            "[0x0118] Internal error: `Invalid parameters,detail:taos:0x1 or data:(nil) is NULL`"
        );
    }
}
