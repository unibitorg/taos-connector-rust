//! Native connection handle.

use std::{
    ffi::{c_int, c_void},
    sync::Arc,
};

use taos_query::{
    common::{raw_data_t, SmlData},
    prelude::RawError,
    RawBlock,
};

use super::{query_future::QueryFuture, ApiEntry, RawRes};
use crate::{
    into_c_str::IntoCStr,
    types::{taos_async_query_cb, TAOS},
};

#[derive(Debug, Clone)]
pub struct RawTaos {
    pub(crate) c: Arc<ApiEntry>,
    ptr: *mut TAOS,
}

unsafe impl Send for RawTaos {}

unsafe impl Sync for RawTaos {}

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
        self.c.get_table_vgroup_id(self.ptr, db, table)
    }

    pub fn get_tables_vgroup_ids<T: AsRef<str>>(
        &self,
        db: &str,
        tables: &[T],
    ) -> Result<Vec<i32>, RawError> {
        self.c.get_tables_vgroup_ids(self.ptr, db, tables)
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
                format!("Query with sql: {:?}", sql),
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
    pub(crate) fn query_async<'a, S: IntoCStr<'a>>(&'a self, sql: S) -> QueryFuture<'a> {
        // Future 的生命周期受连接借用约束；动态库由 Arc 保活。
        unsafe { QueryFuture::new(self.c.clone(), self.ptr, sql) }
    }

    #[inline]
    pub fn query_a<'a, S: IntoCStr<'a>>(
        &self,
        sql: S,
        fp: taos_async_query_cb,
        param: *mut c_void,
    ) {
        self.c
            .query_a(self.ptr, sql.into_c_str().as_ref(), fp, param)
    }

    #[inline]
    pub fn write_raw_meta(&self, meta: raw_data_t) -> Result<(), RawError> {
        self.c.write_raw_meta(self.ptr, meta)
    }

    #[inline]
    pub fn write_raw_block(&self, block: &RawBlock) -> Result<(), RawError> {
        self.c.write_raw_block(self.ptr, block)
    }

    #[inline]
    pub fn write_raw_block_with_req_id(
        &self,
        block: &RawBlock,
        req_id: u64,
    ) -> Result<(), RawError> {
        self.c.write_raw_block_with_req_id(self.ptr, block, req_id)
    }

    #[inline]
    pub fn put(&self, sml: &SmlData) -> Result<(), RawError> {
        let data = sml.data().join("\n").to_string();
        tracing::trace!("sml insert with data: {}", data.clone());
        let length = data.clone().len() as i32;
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
            Ok(_) => {
                tracing::trace!("sml insert success");
                Ok(())
            }
            Err(e) => {
                tracing::trace!("sml insert failed: {:?}", e);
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
