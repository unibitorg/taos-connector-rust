use super::*;

impl TmqListApi {
    pub(crate) unsafe fn new_list(&self) -> *mut tmq_list_t {
        (self.tmq_list_new)()
    }

    pub(crate) unsafe fn destroy_list(&self, list: *mut tmq_list_t) {
        (self.tmq_list_destroy)(list);
    }

    pub(crate) unsafe fn new_list_from_cstr<'a, T: IntoCStr<'a>>(
        &self,
        iter: impl IntoIterator<Item = T>,
    ) -> Result<*mut tmq_list_t, RawError> {
        let list = self.new_list();
        for item in iter {
            self.append_list(list, item)?;
        }
        Ok(list)
    }

    pub(crate) fn append_list<'a>(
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

    pub(crate) fn list_len(&self, list: *mut tmq_list_t) -> i32 {
        unsafe { (self.tmq_list_get_size)(list) }
    }

    pub(crate) fn as_c_str_slice(&self, list: *mut tmq_list_t) -> &[*mut c_char] {
        let len = self.list_len(list) as usize;
        let data = unsafe { (self.tmq_list_to_c_array)(list) };
        unsafe { std::slice::from_raw_parts(data, len) }
    }
}
impl TmqConfApi {
    pub(crate) unsafe fn new_conf(&self) -> *mut tmq_conf_t {
        (self.tmq_conf_new)()
    }

    pub(crate) unsafe fn destroy_conf(&self, conf: *mut tmq_conf_t) {
        (self.tmq_conf_destroy)(conf);
    }

    pub(crate) unsafe fn set_conf(
        &self,
        conf: *mut tmq_conf_t,
        k: &str,
        v: &str,
    ) -> Result<(), RawError> {
        let key = k.into_c_str();
        let value = v.into_c_str();
        (self.tmq_conf_set)(conf, key.as_ptr(), value.as_ptr()).ok(k, v)
    }

    pub(crate) unsafe fn auto_commit_cb(
        &self,
        conf: *mut tmq_conf_t,
        cb: tmq_commit_cb,
        param: *mut c_void,
    ) {
        (self.tmq_conf_set_auto_commit_cb)(conf, cb, param);
    }

    pub(crate) unsafe fn new_consumer(
        &self,
        conf: *mut tmq_conf_t,
    ) -> Result<*mut tmq_t, RawError> {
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
impl Stmt2Api {
    fn check_api<T>(&self, api: Option<T>) -> Result<T, RawError> {
        if let Some(api) = api {
            Ok(api)
        } else {
            Err(RawError::from_string(
                "Stmt2 API missing (requires TDengine >= v3.3.5.0)",
            ))
        }
    }

    pub(crate) fn init(
        &self,
        taos: *mut TAOS,
        option: *mut TaosStmt2Option,
    ) -> Result<*mut TAOS_STMT2, RawError> {
        let taos_stmt2_init = self.check_api(self.taos_stmt2_init)?;
        let stmt = unsafe { taos_stmt2_init(taos, option) };
        if stmt.is_null() {
            return Err(RawError::from_string(
                self.err_as_str(std::ptr::null_mut())?,
            ));
        }
        Ok(stmt)
    }

    pub(crate) fn prepare(
        &self,
        stmt: *mut TAOS_STMT2,
        sql: *const c_char,
        length: c_ulong,
    ) -> Result<(), RawError> {
        let taos_stmt2_prepare = self.check_api(self.taos_stmt2_prepare)?;
        let code = unsafe { taos_stmt2_prepare(stmt, sql, length) };
        if code != 0 {
            return Err(RawError::from_string(self.err_as_str(stmt)?));
        }
        Ok(())
    }

    pub(crate) fn bind(
        &self,
        stmt: *mut TAOS_STMT2,
        bindv: *mut TaosStmt2Bindv,
        col_idx: i32,
    ) -> Result<(), RawError> {
        let taos_stmt2_bind_param = self.check_api(self.taos_stmt2_bind_param)?;
        let code = unsafe { taos_stmt2_bind_param(stmt, bindv, col_idx) };
        if code != 0 {
            return Err(RawError::from_string(self.err_as_str(stmt)?));
        }
        Ok(())
    }

    pub(crate) fn exec(&self, stmt: *mut TAOS_STMT2) -> Result<(), RawError> {
        let taos_stmt2_exec = self.check_api(self.taos_stmt2_exec)?;
        let code = unsafe { taos_stmt2_exec(stmt, std::ptr::null_mut()) };
        if code != 0 {
            return Err(RawError::from_string(self.err_as_str(stmt)?));
        }
        Ok(())
    }

    pub(crate) fn close(&self, stmt: *mut TAOS_STMT2) -> Result<(), RawError> {
        let taos_stmt2_close = self.check_api(self.taos_stmt2_close)?;
        let code = unsafe { taos_stmt2_close(stmt) };
        if code != 0 {
            return Err(RawError::from_string(self.err_as_str(stmt)?));
        }
        Ok(())
    }

    pub(crate) fn err_as_str(&self, stmt: *mut TAOS_STMT2) -> Result<String, RawError> {
        let taos_stmt2_error = self.check_api(self.taos_stmt2_error)?;
        unsafe {
            let err_ptr = taos_stmt2_error(stmt);
            Ok(CStr::from_ptr(err_ptr).to_string_lossy().to_string())
        }
    }
}

const fn default_lib_name() -> &'static str {
    if cfg!(target_os = "windows") {
        "taos.dll"
    } else if cfg!(target_os = "linux") {
        "libtaos.so"
    } else if cfg!(target_os = "macos") {
        "libtaos.dylib"
    } else {
        panic!("current os is not supported")
    }
}

impl ApiEntry {
    pub fn open_default() -> Result<Self, dlopen2::Error> {
        let lib_env = "TAOS_LIBRARY_PATH";
        let path = if let Some(path) = std::env::var_os(lib_env) {
            PathBuf::from(path)
        } else {
            PathBuf::from(default_lib_name())
        };
        Self::dlopen(path)
    }

    pub fn dlopen<S>(path: S) -> Result<Self, dlopen2::Error>
    where
        S: AsRef<Path>,
    {
        let path = path.as_ref();
        let path = if path.is_file() {
            path.to_owned()
        } else if path.is_dir() {
            path.join(default_lib_name())
        } else if path.as_os_str().is_empty() {
            PathBuf::from(default_lib_name())
        } else {
            path.to_path_buf()
        };

        let mut guard = RAW_LIBRARIES.lock().unwrap();
        let lib = if let Some(lib) = guard.get(&path) {
            lib.clone()
        } else {
            let lib = Library::open(path.as_os_str())?;
            let lib = Arc::new(lib);
            guard.insert(path, lib.clone());
            lib
        };

        macro_rules! symbol {
            ($($name:ident),*) => {
                $(let $name = lib.symbol(stringify!($name))?;)*
            };
        }
        macro_rules! optional_symbol {
            ($($name:ident),*) => {
                $(let $name = lib.symbol(stringify!($name)).ok();)*
            };
        }
        unsafe {
            let taos_get_client_info: extern "C" fn() -> *const c_char =
                lib.symbol("taos_get_client_info")?;
            let version = CStr::from_ptr(taos_get_client_info()).to_str().unwrap();
            symbol!(
                taos_init,
                taos_cleanup,
                taos_options,
                taos_connect,
                taos_close,
                taos_errno,
                taos_errstr,
                taos_fetch_rows_a,
                taos_query_a,
                taos_query,
                taos_free_result,
                taos_result_precision,
                taos_field_count,
                taos_affected_rows,
                taos_fetch_fields,
                taos_fetch_lengths,
                taos_fetch_block
            );

            optional_symbol!(
                taos_connect_totp,
                taos_connect_token,
                taos_fetch_block_s,
                taos_fetch_raw_block,
                taos_fetch_raw_block_a,
                tmq_write_raw,
                taos_write_raw_block,
                taos_write_raw_block_with_reqid,
                taos_query_with_reqid,
                taos_schemaless_insert_raw,
                taos_schemaless_insert_raw_with_reqid,
                taos_schemaless_insert_raw_ttl,
                taos_schemaless_insert_raw_ttl_with_reqid,
                taos_write_raw_block_with_fields,
                taos_write_raw_block_with_fields_with_reqid,
                taos_get_raw_block,
                taos_result_block,
                taos_get_table_vgId,
                taos_get_tables_vgId
            );

            // stmt 2.0.22.3
            symbol!(
                taos_stmt_init,
                taos_stmt_prepare,
                taos_stmt_is_insert,
                taos_stmt_num_params,
                taos_stmt_get_param,
                taos_stmt_bind_param,
                taos_stmt_add_batch,
                taos_stmt_execute,
                taos_stmt_use_result,
                taos_stmt_close
            );
            optional_symbol!(
                taos_stmt_set_tags,
                taos_stmt_init_with_reqid,
                taos_stmt_set_tbname_tags,         // 2.6.0.65
                taos_stmt_set_tbname,              // 2.6.0.65
                taos_stmt_set_sub_tbname,          // 2.6.0.65
                taos_stmt_bind_param_batch,        // 2.6.0.65
                taos_stmt_bind_single_param_batch, // 2.6.0.65
                taos_stmt_affected_rows,           // 2.6.0.65
                taos_stmt_errstr                   // 2.6.0.65
            );

            let stmt = StmtApi {
                taos_stmt_init,
                taos_stmt_init_with_reqid,
                taos_stmt_prepare,
                taos_stmt_set_tbname_tags,
                taos_stmt_set_tbname,
                taos_stmt_set_tags,
                taos_stmt_set_sub_tbname,
                taos_stmt_is_insert,
                taos_stmt_num_params,
                taos_stmt_get_param,
                taos_stmt_bind_param,
                taos_stmt_bind_param_batch,
                taos_stmt_bind_single_param_batch,
                taos_stmt_add_batch,
                taos_stmt_execute,
                taos_stmt_affected_rows,
                taos_stmt_use_result,
                taos_stmt_close,
                taos_stmt_errstr,
            };

            optional_symbol!(
                taos_stmt2_init,
                taos_stmt2_prepare,
                taos_stmt2_bind_param,
                taos_stmt2_exec,
                taos_stmt2_close,
                taos_stmt2_error
            );

            let stmt2 = Stmt2Api {
                taos_stmt2_init,
                taos_stmt2_prepare,
                taos_stmt2_bind_param,
                taos_stmt2_exec,
                taos_stmt2_close,
                taos_stmt2_error,
            };

            let tmq = if version.starts_with('3') {
                symbol!(
                    tmq_get_res_type,
                    tmq_get_table_name,
                    tmq_get_db_name,
                    tmq_get_json_meta,
                    tmq_free_json_meta,
                    tmq_get_topic_name,
                    tmq_get_vgroup_id,
                    tmq_get_raw,
                    tmq_free_raw,
                    tmq_conf_new,
                    tmq_conf_destroy,
                    tmq_conf_set,
                    tmq_conf_set_auto_commit_cb,
                    tmq_list_new,
                    tmq_list_append,
                    tmq_list_destroy,
                    tmq_list_get_size,
                    tmq_list_to_c_array,
                    tmq_subscribe,
                    tmq_unsubscribe,
                    tmq_subscription,
                    tmq_consumer_poll,
                    tmq_consumer_close,
                    tmq_commit_sync,
                    tmq_commit_async,
                    tmq_err2str,
                    tmq_consumer_new
                );
                optional_symbol!(
                    tmq_get_topic_assignment,
                    tmq_free_assignment,
                    tmq_offset_seek,
                    tmq_commit_offset_sync,
                    tmq_commit_offset_async,
                    tmq_committed,
                    tmq_position
                );

                let conf_api = TmqConfApi {
                    tmq_conf_new,
                    tmq_conf_destroy,
                    tmq_conf_set,
                    tmq_conf_set_auto_commit_cb,
                    tmq_consumer_new,
                };

                let list_api = TmqListApi {
                    tmq_list_new,
                    tmq_list_append,
                    tmq_list_destroy,
                    tmq_list_get_size,
                    tmq_list_to_c_array,
                };
                Some(TmqApi {
                    tmq_get_res_type,
                    tmq_get_table_name,
                    tmq_get_db_name,
                    tmq_get_json_meta,
                    tmq_free_json_meta,
                    tmq_get_topic_name,
                    tmq_get_vgroup_id,
                    tmq_get_raw,
                    tmq_free_raw,
                    tmq_subscribe,
                    tmq_unsubscribe,
                    tmq_subscription,
                    tmq_consumer_poll,
                    tmq_consumer_close,
                    tmq_commit_sync,
                    tmq_commit_async,
                    tmq_commit_offset_sync,
                    tmq_commit_offset_async,
                    tmq_get_topic_assignment,
                    tmq_free_assignment,
                    tmq_offset_seek,
                    tmq_committed,
                    tmq_position,
                    tmq_err2str,

                    conf_api,
                    list_api,
                })
            } else {
                None
            };

            Ok(Self {
                lib,
                version: version.to_string(),
                taos_init,
                taos_cleanup,
                taos_get_client_info,
                taos_options,
                taos_connect,
                taos_connect_totp,
                taos_connect_token,
                taos_close,

                taos_errno,
                taos_errstr,

                taos_fetch_rows_a,
                taos_query_a,
                taos_query,
                taos_query_with_reqid,
                tmq_write_raw,
                taos_write_raw_block,
                taos_write_raw_block_with_reqid,
                taos_write_raw_block_with_fields,
                taos_write_raw_block_with_fields_with_reqid,
                taos_result_block,

                taos_free_result,
                taos_result_precision,
                taos_field_count,
                taos_affected_rows,
                taos_fetch_fields,
                taos_fetch_lengths,
                taos_fetch_block,
                taos_fetch_block_s,
                taos_fetch_raw_block,
                taos_fetch_raw_block_a,
                taos_get_raw_block,

                taos_get_table_vgId,
                taos_get_tables_vgId,

                stmt,
                stmt2,
                tmq,

                taos_schemaless_insert_raw,
                taos_schemaless_insert_raw_with_reqid,
                taos_schemaless_insert_raw_ttl,
                taos_schemaless_insert_raw_ttl_with_reqid,
            })
        }
    }

    pub fn version(&self) -> &str {
        &self.version
    }

    pub fn is_v20(&self) -> bool {
        self.version.starts_with("2.0")
    }

    pub fn is_v3(&self) -> bool {
        self.version.starts_with('3')
    }

    pub fn ge_v3358(&self) -> bool {
        let mut version = [0u32; 4];
        for (i, seg) in self.version.split('.').take(4).enumerate() {
            version[i] = seg.parse().unwrap_or(0);
        }
        version >= [3, 3, 5, 8]
    }

    pub(crate) fn options(&self, opt: TSDB_OPTION, val: &str) -> &Self {
        unsafe {
            let val = CString::new(val.as_bytes()).unwrap();
            (self.taos_options)(opt, val.as_ptr() as _, 0);
        }
        self
    }

    fn connect(&self, auth: &Auth) -> *mut TAOS {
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

    fn connect_totp(&self, auth: &Auth) -> Result<*mut TAOS, RawError> {
        unsafe {
            if let Some(taos_connect_totp) = self.taos_connect_totp {
                Ok(taos_connect_totp(
                    auth.host_as_ptr(),
                    auth.user_as_ptr(),
                    auth.password_as_ptr(),
                    auth.totp_as_ptr(),
                    auth.database_as_ptr(),
                    auth.port(),
                ))
            } else {
                Err(RawError::from_string(
                    "taos_connect_totp is only available in TDengine v3.4.0.0 and above",
                ))
            }
        }
    }

    fn connect_token(&self, auth: &Auth) -> Result<*mut TAOS, RawError> {
        unsafe {
            if let Some(taos_connect_token) = self.taos_connect_token {
                Ok(taos_connect_token(
                    auth.host_as_ptr(),
                    auth.token_as_ptr(),
                    auth.database_as_ptr(),
                    auth.port(),
                ))
            } else {
                Err(RawError::from_string(
                    "taos_connect_token is only available in TDengine v3.4.0.0 and above",
                ))
            }
        }
    }

    fn connect_with_auth(&self, auth: &Auth) -> Result<*mut TAOS, RawError> {
        if auth.token().is_some() {
            tracing::debug!(connect_method = "connect_token", "calling connect method");
            self.connect_token(auth)
        } else if auth.totp().is_some() {
            tracing::debug!(connect_method = "connect_totp", "calling connect method");
            self.connect_totp(auth)
        } else {
            tracing::debug!(connect_method = "connect", "calling connect method");
            Ok(self.connect(auth))
        }
    }

    #[instrument("connect_with_retries", skip(self, auth), fields(host = auth.host().and_then(|s| s.to_str().ok()), user = ?auth.user().and_then(|s| s.to_str().ok())))]
    pub(crate) fn connect_with_retries(
        &self,
        auth: &Auth,
        mut retries: u8,
    ) -> Result<*mut TAOS, RawError> {
        if retries == 0 {
            retries = 1;
        }
        loop {
            let now = std::time::Instant::now();
            let ptr = self.connect_with_auth(auth)?;
            let elapsed = now.elapsed();
            if ptr.is_null() {
                tracing::trace!(cost = ?elapsed, "connect failed");
                retries -= 1;
                let err = match self.check(ptr) {
                    Ok(()) => RawError::new(
                        Code::FAILED,
                        "taos_connect returned null without an error code",
                    ),
                    Err(err) => err,
                };
                tracing::error!(
                    error = ?err,
                    retries_remaining = retries,
                    cost = ?elapsed,
                    "connect failed"
                );
                if retries == 0 {
                    break Err(err);
                }
                if err.code() == 0x000B {
                    continue;
                }
                break Err(err);
            }
            tracing::trace!(cost = ?elapsed, "connected");
            break Ok(ptr);
        }
    }

    pub(crate) fn check(&self, ptr: *const TAOS_RES) -> Result<(), RawError> {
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
