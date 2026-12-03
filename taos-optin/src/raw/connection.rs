use super::*;

impl RawTaos {
    pub(crate) fn new(c: Arc<ApiEntry>, ptr: *mut TAOS) -> Result<Self, RawError> {
        if ptr.is_null() {
            Err(c.check(ptr).unwrap_err())
        } else {
            Ok(Self { c, ptr })
        }
    }

    #[inline]
    pub fn as_ptr(&self) -> *mut TAOS {
        self.ptr
    }

    pub fn get_table_vgroup_id(&self, db: &str, table: &str) -> Result<i32, RawError> {
        if self.c.taos_get_table_vgId.is_none() {
            return Err(RawError::from_string(
                "Current version does not support get table vgId",
            ));
        }
        let db = CString::new(db).unwrap();
        let table = CString::new(table).unwrap();
        let mut vg_id = 0;
        let code = unsafe {
            (self.c.taos_get_table_vgId.unwrap())(
                self.as_ptr(),
                db.as_ptr(),
                table.as_ptr(),
                &mut vg_id,
            )
        };
        if code == 0 {
            Ok(vg_id)
        } else {
            Err(self.c.check(std::ptr::null_mut()).unwrap_err())
        }
    }

    pub fn get_tables_vgroup_ids<T: AsRef<str>>(
        &self,
        db: &str,
        tables: &[T],
    ) -> Result<Vec<i32>, RawError> {
        if self.c.taos_get_tables_vgId.is_none() {
            return Err(RawError::from_string(
                "Current version does not support get tables vgId",
            ));
        }
        let db = CString::new(db).unwrap();
        let tables: Vec<_> = tables
            .iter()
            .map(|t| CString::new(t.as_ref()).unwrap())
            .collect();
        let tables: Vec<_> = tables.iter().map(|t| t.as_ptr()).collect();
        let mut vg_ids = vec![0; tables.len()];
        let code = unsafe {
            (self.c.taos_get_tables_vgId.unwrap())(
                self.as_ptr(),
                db.as_ptr(),
                tables.as_ptr(),
                tables.len() as i32,
                vg_ids.as_mut_ptr(),
            )
        };
        if code == 0 {
            Ok(vg_ids)
        } else {
            Err(self.c.check(std::ptr::null_mut()).unwrap_err())
        }
    }

    #[inline]
    pub fn query<'a, S: IntoCStr<'a>>(&self, sql: S) -> Result<RawRes, RawError> {
        let sql = sql.into_c_str();
        tracing::trace!("query with sql: {:?}", sql);
        let ptr = unsafe { (self.c.taos_query)(self.as_ptr(), sql.as_ptr()) };
        if ptr.is_null() {
            let code = self.c.errno(std::ptr::null_mut());
            let str = self.c.err_str(std::ptr::null_mut());
            return Err(RawError::new_with_context(
                code,
                str.to_string(),
                format!("Query with sql: {sql:?}"),
            ));
        }
        RawRes::from_ptr(self.c.clone(), ptr)
    }

    #[inline]
    pub fn query_with_req_id<'a, S: IntoCStr<'a>>(
        &self,
        sql: S,
        req_id: u64,
    ) -> Result<RawRes, RawError> {
        let sql = sql.into_c_str();
        tracing::trace!("query with sql: {}", sql.to_str().unwrap_or("<...>"));
        if let Some(taos_query_with_req_id) = self.c.taos_query_with_reqid {
            RawRes::from_ptr(self.c.clone(), unsafe {
                (taos_query_with_req_id)(self.as_ptr(), sql.as_ptr(), req_id)
            })
        } else {
            unimplemented!("2.x does not support req_id")
        }
    }

    #[inline]
    pub fn query_async<'a, S: IntoCStr<'a>>(&self, sql: S) -> QueryFuture<'a> {
        let sql = if self.c.is_v20() {
            // remove all backquotes
            sql.into_c_str()
                .to_str()
                .unwrap()
                .chars()
                .filter(|c| *c != '`')
                .collect::<String>()
                .into_c_str()
        } else {
            sql.into_c_str()
        };
        QueryFuture::new(self.clone(), sql.into_owned())
    }

    #[inline]
    pub fn exec_async<'a, S: IntoCStr<'a>>(&self, sql: S) -> ExecFuture<'_, 'a> {
        let sql = if self.c.is_v20() {
            // remove all backquotes
            sql.into_c_str()
                .to_str()
                .unwrap()
                .chars()
                .filter(|c| *c != '`')
                .collect::<String>()
                .into_c_str()
        } else {
            sql.into_c_str()
        };
        ExecFuture::new(self, sql.into_owned())
    }

    #[inline]
    pub fn query_a<'a, S: IntoCStr<'a>>(
        &self,
        sql: S,
        fp: taos_async_query_cb,
        param: *mut c_void,
    ) {
        unsafe { (self.c.taos_query_a)(self.as_ptr(), sql.into_c_str().as_ptr(), fp, param) }
    }

    //     #[inline]
    //     pub fn validate_sql(self, sql: *const c_char) -> Result<(), RawError> {
    //         let code: Code = unsafe { taos_validate_sql(self.as_ptr(), sql) }.into();
    //         if code.success() {
    //             Ok(())
    //         } else {
    //             let err = unsafe { taos_errstr(std::ptr::null_mut()) };
    //             let err = unsafe { std::str::from_utf8_unchecked(CStr::from_ptr(err).to_bytes()) };
    //             Err(Error::new(code, err))
    //         }
    //     }

    //     #[inline]
    //     pub fn reset_current_db(&self) {
    //         unsafe { taos_reset_current_db(self.as_ptr()) }
    //     }

    //     #[inline]
    //     pub fn server_version(&self) -> &CStr {
    //         unsafe { CStr::from_ptr(taos_get_server_info(self.as_ptr())) }
    //     }

    //     #[inline]
    //     pub fn load_table_info(&self, list: *const c_char) -> Result<(), RawError> {
    //         err_or!(taos_load_table_info(self.as_ptr(), list))
    //     }

    #[inline]
    pub fn write_raw_meta(&self, meta: raw_data_t) -> Result<(), RawError> {
        // try 5 times if write_raw_meta fails with 0x2603 error.
        let tmq_write_raw = self
            .c
            .tmq_write_raw
            .ok_or_else(|| RawError::from_string("2.x does not support write raw meta"))?;
        let tmq_err2str = self
            .c
            .tmq
            .ok_or_else(|| RawError::from_string("tmq api is not available"))?
            .tmq_err2str;
        let mut retries = 2;
        let now = std::time::Instant::now();
        loop {
            tracing::trace!("write raw");
            let raw_code = unsafe { tmq_write_raw(self.as_ptr(), meta) };
            let code = Code::from(raw_code);
            if code.success() {
                let elapsed = now.elapsed();
                if elapsed > std::time::Duration::from_secs(30) {
                    tracing::warn!(tmq.write_raw.cost = ?elapsed, "write raw cost too long");
                } else {
                    tracing::trace!(tmq.write_raw.cost = ?elapsed, "write raw success");
                }
                tracing::trace!(tmq.write_raw.cost = ?now.elapsed(), "write raw success");
                return Ok(());
            }
            if code != Code::from(0x2603) {
                let err = unsafe { tmq_err2str(tmq_resp_err_t(raw_code)) };
                let err = unsafe { std::str::from_utf8_unchecked(CStr::from_ptr(err).to_bytes()) };
                tracing::trace!(error.code = %code, error.message = err, tmq.write_raw.cost = ?now.elapsed(), "write raw failed");
                if err == "success" {
                    return Err(RawError::from_code(code));
                }
                return Err(taos_query::prelude::RawError::new(code, err));
            }
            tracing::trace!("received error code 0x2603, try once");
            retries -= 1;
            if retries == 0 {
                let err = unsafe { tmq_err2str(tmq_resp_err_t(raw_code)) };
                let err = unsafe { std::str::from_utf8_unchecked(CStr::from_ptr(err).to_bytes()) };
                if err == "success" {
                    return Err(RawError::from_code(code));
                }
                return Err(taos_query::prelude::RawError::new(code, err));
            }
        }
    }

    #[inline]
    pub fn write_raw_block(&self, block: &RawBlock) -> Result<(), RawError> {
        let nrows = block.nrows();
        let name = block
            .table_name()
            .ok_or_else(|| RawError::new(Code::FAILED, "raw block should have table name"))?;
        let ptr = block.as_raw_bytes().as_ptr();
        if let Some(f) = self.c.taos_write_raw_block_with_fields {
            let tmq_err2str = self
                .c
                .tmq
                .ok_or_else(|| RawError::from_string("tmq api is not available"))?
                .tmq_err2str;
            let fields: Vec<_> = block.fields().into_iter().map(|f| f.to_c_field()).collect();
            let code = unsafe {
                f(
                    self.as_ptr(),
                    nrows as _,
                    ptr as _,
                    name.into_c_str().as_ptr(),
                    fields.as_ptr() as _,
                    fields.len() as _,
                )
            };
            if code == 0 {
                Ok(())
            } else {
                let err = unsafe { tmq_err2str(tmq_resp_err_t(code)) };
                let err = unsafe { std::str::from_utf8_unchecked(CStr::from_ptr(err).to_bytes()) };
                if err == "success" {
                    return Err(RawError::from_code(code));
                }
                Err(taos_query::prelude::RawError::new(Code::from(code), err))
            }
        } else if let Some(f) = self.c.taos_write_raw_block {
            err_or!(f(
                self.as_ptr(),
                nrows as _,
                ptr as _,
                name.into_c_str().as_ptr()
            ))
        } else {
            unimplemented!("2.x does not support write raw block")
        }
    }

    #[inline]
    pub fn write_raw_block_with_req_id(
        &self,
        block: &RawBlock,
        req_id: u64,
    ) -> Result<(), RawError> {
        let nrows = block.nrows();
        let name = block
            .table_name()
            .ok_or_else(|| RawError::new(Code::FAILED, "raw block should have table name"))?;
        let ptr = block.as_raw_bytes().as_ptr();
        if let Some(f) = self.c.taos_write_raw_block_with_fields_with_reqid {
            let fields: Vec<_> = block.fields().into_iter().map(|f| f.to_c_field()).collect();
            let code = unsafe {
                f(
                    self.as_ptr(),
                    nrows as _,
                    ptr as _,
                    name.into_c_str().as_ptr(),
                    fields.as_ptr() as _,
                    fields.len() as _,
                    req_id,
                )
            };

            if code == 0 {
                Ok(())
            } else {
                let tmq_err2str = self
                    .c
                    .tmq
                    .ok_or_else(|| RawError::from_string("tmq api is not available"))?
                    .tmq_err2str;
                let err = unsafe { tmq_err2str(tmq_resp_err_t(code)) };
                let err = unsafe { std::str::from_utf8_unchecked(CStr::from_ptr(err).to_bytes()) };
                if err == "success" {
                    return Err(RawError::from_code(code));
                }
                Err(taos_query::prelude::RawError::new(Code::from(code), err))
            }
        } else if let Some(f) = self.c.taos_write_raw_block_with_reqid {
            err_or!(f(
                self.as_ptr(),
                nrows as _,
                ptr as _,
                name.into_c_str().as_ptr(),
                req_id
            ))
        } else {
            self.write_raw_block(block)
        }
    }

    #[inline]
    pub fn put(&self, sml: &SmlData) -> Result<(), RawError> {
        let data = sml.data().join("\n");
        tracing::trace!("sml insert with data: {}", data);
        let length = data.len() as i32;
        let mut total_rows: i32 = 0;
        let res;

        if sml.req_id().is_some() && sml.ttl().is_some() {
            tracing::trace!(
                "sml insert with req_id: {} and ttl {}",
                sml.req_id().unwrap(),
                sml.ttl().unwrap()
            );
            if let Some(taos_schemaless_insert_raw_ttl_with_reqid) =
                self.c.taos_schemaless_insert_raw_ttl_with_reqid
            {
                res = RawRes::from_ptr(self.c.clone(), unsafe {
                    taos_schemaless_insert_raw_ttl_with_reqid(
                        self.as_ptr(),
                        data.into_c_str().as_ptr(),
                        length,
                        &mut total_rows,
                        sml.protocol() as c_int,
                        sml.precision() as c_int,
                        sml.ttl().unwrap(),
                        sml.req_id().unwrap(),
                    )
                });
            } else {
                unimplemented!("does not support schemaless")
            }
        } else if sml.req_id().is_some() {
            tracing::trace!("sml insert with req_id: {}", sml.req_id().unwrap());
            if let Some(taos_schemaless_insert_raw_with_reqid) =
                self.c.taos_schemaless_insert_raw_with_reqid
            {
                res = RawRes::from_ptr(self.c.clone(), unsafe {
                    taos_schemaless_insert_raw_with_reqid(
                        self.as_ptr(),
                        data.into_c_str().as_ptr(),
                        length,
                        &mut total_rows,
                        sml.protocol() as c_int,
                        sml.precision() as c_int,
                        sml.req_id().unwrap(),
                    )
                });
            } else {
                unimplemented!("does not support schemaless")
            }
        } else if sml.ttl().is_some() {
            tracing::trace!("sml insert with ttl: {}", sml.ttl().unwrap());
            if let Some(taos_schemaless_insert_raw_ttl) = self.c.taos_schemaless_insert_raw_ttl {
                res = RawRes::from_ptr(self.c.clone(), unsafe {
                    taos_schemaless_insert_raw_ttl(
                        self.as_ptr(),
                        data.into_c_str().as_ptr(),
                        length,
                        &mut total_rows,
                        sml.protocol() as c_int,
                        sml.precision() as c_int,
                        sml.ttl().unwrap(),
                    )
                });
            } else {
                unimplemented!("does not support schemaless")
            }
        } else {
            tracing::trace!("sml insert without req_id and ttl");
            if let Some(taos_schemaless_insert_raw) = self.c.taos_schemaless_insert_raw {
                res = RawRes::from_ptr(self.c.clone(), unsafe {
                    taos_schemaless_insert_raw(
                        self.as_ptr(),
                        data.into_c_str().as_ptr(),
                        length,
                        &mut total_rows,
                        sml.protocol() as c_int,
                        sml.precision() as c_int,
                    )
                });
            } else {
                unimplemented!("does not support schemaless")
            }
        }

        tracing::trace!("sml total rows: {}", total_rows);
        match res {
            Ok(mut raw_res) => {
                tracing::trace!("sml insert success");
                raw_res.free_result();
                Ok(())
            }
            Err(e) => {
                tracing::trace!("sml insert failed: {e:?}");
                Err(e)
            }
        }
    }

    #[inline]
    pub fn close(&mut self) {
        tracing::trace!("call taos_close");
        unsafe { (self.c.as_ref().taos_close)(self.as_ptr()) }
    }
}
