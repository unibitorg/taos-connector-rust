//! Safe-signature wrappers over the resolved query, write and message symbols.

use std::ffi::{c_void, CStr, CString};

use taos_query::{
    common::{raw_data_t, RawData},
    prelude::{Code, RawError},
    RawBlock,
};

use super::ApiEntry;
use crate::{
    err_or,
    into_c_str::IntoCStr,
    types::{taos_async_fetch_cb, taos_async_query_cb, tmq_res_t, tmq_resp_err_t, TAOS, TAOS_RES},
};

impl ApiEntry {
    pub(super) fn query_a(
        &self,
        connection: *mut TAOS,
        sql: &CStr,
        callback: taos_async_query_cb,
        param: *mut c_void,
    ) {
        unsafe { (self.taos_query_a)(connection, sql.as_ptr(), callback, param) }
    }

    pub(super) fn fetch_raw_block(
        &self,
        res: *mut TAOS_RES,
    ) -> Result<Option<*mut c_void>, RawError> {
        let fetch = self.taos_fetch_raw_block.ok_or_else(|| {
            RawError::from_string("Current version does not support fetch raw block")
        })?;
        let mut block = std::ptr::null_mut();
        let mut rows = 0;
        let code = Code::from(unsafe { fetch(res, &mut rows, &mut block) });
        if !code.success() {
            return Err(RawError::new(code, self.err_str(res)));
        }
        Ok((rows > 0 && !block.is_null()).then_some(block))
    }

    pub(super) fn fetch_raw_block_a(
        &self,
        res: *mut TAOS_RES,
        callback: taos_async_fetch_cb,
        param: *mut c_void,
    ) {
        unsafe { (self.taos_fetch_raw_block_a.unwrap())(res, callback, param) }
    }

    pub(super) fn get_table_vgroup_id(
        &self,
        connection: *mut TAOS,
        db: &str,
        table: &str,
    ) -> Result<i32, RawError> {
        if self.taos_get_table_vgId.is_none() {
            return Err(RawError::from_string(
                "Current version does not support get table vgId",
            ));
        }
        let db = CString::new(db).unwrap();
        let table = CString::new(table).unwrap();
        let mut vg_id = 0;
        let code = unsafe {
            (self.taos_get_table_vgId.unwrap())(connection, db.as_ptr(), table.as_ptr(), &mut vg_id)
        };
        if code == 0 {
            Ok(vg_id)
        } else {
            Err(self.check(std::ptr::null_mut()).unwrap_err())
        }
    }

    pub(super) fn get_tables_vgroup_ids<T: AsRef<str>>(
        &self,
        connection: *mut TAOS,
        db: &str,
        tables: &[T],
    ) -> Result<Vec<i32>, RawError> {
        if self.taos_get_tables_vgId.is_none() {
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
            (self.taos_get_tables_vgId.unwrap())(
                connection,
                db.as_ptr(),
                tables.as_ptr(),
                tables.len() as i32,
                vg_ids.as_mut_ptr(),
            )
        };
        if code == 0 {
            Ok(vg_ids)
        } else {
            Err(self.check(std::ptr::null_mut()).unwrap_err())
        }
    }

    pub(super) fn write_raw_meta(
        &self,
        connection: *mut TAOS,
        meta: raw_data_t,
    ) -> Result<(), RawError> {
        // try 5 times if write_raw_meta fails with 0x2603 error.
        let tmq_write_raw = self
            .tmq_write_raw
            .ok_or_else(|| RawError::from_string("2.x does not support write raw meta"))?;
        let tmq_err2str = self
            .tmq
            .ok_or_else(|| RawError::from_string("tmq api is not available"))?
            .tmq_err2str;
        let mut retries = 2;
        loop {
            let raw_code = unsafe { tmq_write_raw(connection, meta.clone()) };
            let code = Code::from(raw_code);
            if code.success() {
                return Ok(());
            }
            if code != Code::from(0x2603) {
                let err = unsafe { tmq_err2str(tmq_resp_err_t(raw_code)) };
                let err = unsafe { std::str::from_utf8_unchecked(CStr::from_ptr(err).to_bytes()) };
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

    pub(super) fn write_raw_block(
        &self,
        connection: *mut TAOS,
        block: &RawBlock,
    ) -> Result<(), RawError> {
        let nrows = block.nrows();
        let name = block
            .table_name()
            .ok_or_else(|| RawError::new(Code::FAILED, "raw block should have table name"))?;
        let ptr = block.as_raw_bytes().as_ptr();
        if let Some(f) = self.taos_write_raw_block_with_fields {
            let tmq_err2str = self
                .tmq
                .ok_or_else(|| RawError::from_string("tmq api is not available"))?
                .tmq_err2str;
            let fields: Vec<_> = block.fields().into_iter().map(|f| f.to_c_field()).collect();
            let code = unsafe {
                f(
                    connection,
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
        } else if let Some(f) = self.taos_write_raw_block {
            err_or!(f(
                connection,
                nrows as _,
                ptr as _,
                name.into_c_str().as_ptr()
            ))
        } else {
            unimplemented!("2.x does not support write raw block")
        }
    }

    pub(super) fn write_raw_block_with_req_id(
        &self,
        connection: *mut TAOS,
        block: &RawBlock,
        req_id: u64,
    ) -> Result<(), RawError> {
        let nrows = block.nrows();
        let name = block
            .table_name()
            .ok_or_else(|| RawError::new(Code::FAILED, "raw block should have table name"))?;
        let ptr = block.as_raw_bytes().as_ptr();
        if let Some(f) = self.taos_write_raw_block_with_fields_with_reqid {
            let fields: Vec<_> = block.fields().into_iter().map(|f| f.to_c_field()).collect();
            let code = unsafe {
                f(
                    connection,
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
        } else if let Some(f) = self.taos_write_raw_block_with_reqid {
            err_or!(f(
                connection,
                nrows as _,
                ptr as _,
                name.into_c_str().as_ptr(),
                req_id
            ))
        } else {
            self.write_raw_block(connection, block)
        }
    }

    pub(super) fn tmq_message_type(&self, res: *mut TAOS_RES) -> tmq_res_t {
        unsafe { (self.tmq.as_ref().unwrap().tmq_get_res_type)(res) }
    }

    pub(super) fn tmq_table_name(&self, res: *mut TAOS_RES) -> Option<&str> {
        unsafe {
            let c = (self.tmq.as_ref().unwrap().tmq_get_table_name)(res);
            if c.is_null() {
                None
            } else {
                CStr::from_ptr(c).to_str().ok()
            }
        }
    }

    pub(super) fn tmq_db_name(&self, res: *mut TAOS_RES) -> Option<&str> {
        unsafe {
            let c = (self.tmq.as_ref().unwrap().tmq_get_db_name)(res);
            if c.is_null() {
                None
            } else {
                CStr::from_ptr(c).to_str().ok()
            }
        }
    }

    pub(super) fn tmq_topic_name(&self, res: *mut TAOS_RES) -> Option<&str> {
        unsafe {
            let c = (self.tmq.as_ref().unwrap().tmq_get_topic_name)(res);
            if c.is_null() {
                None
            } else {
                CStr::from_ptr(c).to_str().ok()
            }
        }
    }

    pub(super) fn tmq_vgroup_id(&self, res: *mut TAOS_RES) -> Option<i32> {
        unsafe {
            let c = (self.tmq.as_ref().unwrap().tmq_get_vgroup_id)(res);
            if c == -1 {
                None
            } else {
                Some(c)
            }
        }
    }

    pub(super) fn tmq_get_json_meta(&self, res: *mut TAOS_RES) -> String {
        unsafe {
            let meta = (self.tmq.as_ref().unwrap().tmq_get_json_meta)(res);
            let meta_cstr = CStr::from_ptr(meta).to_string_lossy().into_owned();
            (self.tmq.as_ref().unwrap().tmq_free_json_meta)(meta);
            tracing::debug!(json = meta_cstr, "Received TMQ json meta");
            meta_cstr
        }
    }

    pub(super) fn tmq_get_raw(&self, res: *mut TAOS_RES) -> RawData {
        let mut meta = raw_data_t {
            raw: std::ptr::null_mut(),
            raw_len: 0,
            raw_type: 0,
        };
        unsafe {
            let _code = (self.tmq.as_ref().unwrap().tmq_get_raw)(res, &mut meta as _);
            let raw = RawData::from(&meta);
            (self.tmq.as_ref().unwrap().tmq_free_raw)(meta);
            raw
        }
    }
}
