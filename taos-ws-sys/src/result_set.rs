//! Result set state behind a `WS_RES` pointer.

use std::{ffi::c_void, time::Duration};

use taos_query::{
    common::{Precision, RawBlock as Block, Ty},
    Fetchable,
};
use taos_ws::query::{Error, ResultSet};

use crate::{WS_FIELD, WS_FIELD_V2, WS_ROW};

#[derive(Debug)]
pub struct ROW {
    /// Data is used to hold the row data
    data: Vec<*const c_void>,
    /// current row to get
    current_row: usize,
}

#[derive(Debug)]
pub(crate) struct WsResultSet {
    rs: ResultSet,
    block: Option<Block>,
    fields: Vec<WS_FIELD>,
    fields_v2: Vec<WS_FIELD_V2>,
    row: ROW,
}

// impl Deref for WsResultSet {
//     type Target = ResultSet;

// }

impl WsResultSet {
    pub(crate) fn new(rs: ResultSet) -> Self {
        let num_of_fields = rs.num_of_fields();
        let mut data_vec = Vec::with_capacity(num_of_fields);
        for _col in 0..num_of_fields {
            data_vec.push(std::ptr::null());
        }

        Self {
            rs,
            block: None,
            fields: Vec::new(),
            fields_v2: Vec::new(),
            row: ROW {
                data: data_vec,
                current_row: 0,
            },
        }
    }

    /// Whether `(row, col)` of the current block is NULL; no block counts as NULL.
    pub(crate) fn is_null(&self, row: usize, col: usize) -> bool {
        match &(self.block) {
            Some(block) => block.is_null(row, col),
            _ => true,
        }
    }

    pub(crate) fn precision(&self) -> Precision {
        self.rs.precision()
    }

    pub(crate) fn affected_rows(&self) -> i32 {
        self.rs.affected_rows() as _
    }

    pub(crate) fn affected_rows64(&self) -> i64 {
        self.rs.affected_rows64() as _
    }

    pub(crate) fn num_of_fields(&self) -> i32 {
        self.rs.num_of_fields() as _
    }

    pub(crate) fn get_fields(&mut self) -> *const WS_FIELD {
        if self.fields.len() == self.rs.num_of_fields() {
            self.fields.as_ptr()
        } else {
            self.fields.clear();
            self.fields
                .extend(self.rs.fields().iter().map(WS_FIELD::from));
            self.fields.as_ptr()
        }
    }
    pub(crate) fn get_fields_v2(&mut self) -> *const WS_FIELD_V2 {
        if self.fields_v2.len() == self.rs.num_of_fields() {
            self.fields_v2.as_ptr()
        } else {
            self.fields_v2.clear();
            self.fields_v2
                .extend(self.rs.fields().iter().map(WS_FIELD_V2::from));
            self.fields_v2.as_ptr()
        }
    }

    pub(crate) unsafe fn fetch_block(
        &mut self,
        ptr: *mut *const c_void,
        rows: *mut i32,
    ) -> Result<(), Error> {
        log::trace!("fetch block with ptr {ptr:p}");
        self.block = self.rs.fetch_raw_block()?;
        if let Some(block) = self.block.as_ref() {
            *ptr = block.as_raw_bytes().as_ptr() as _;
            *rows = block.nrows() as _;
        } else {
            *rows = 0;
        }
        log::trace!("fetch block with ptr {ptr:p} with rows {}", *rows);
        Ok(())
    }

    pub(crate) unsafe fn fetch_row(&mut self) -> Result<WS_ROW, Error> {
        if self.block.is_none() || self.row.current_row >= self.block.as_ref().unwrap().nrows() {
            self.block = self.rs.fetch_raw_block()?;
            self.row.current_row = 0;
        }

        if let Some(block) = self.block.as_ref() {
            if block.nrows() == 0 {
                return Ok(std::ptr::null());
            }

            for col in 0..block.ncols() {
                let tuple = block.get_raw_value_unchecked(self.row.current_row, col);
                self.row.data[col] = tuple.2;
            }

            self.row.current_row = self.row.current_row + 1;
            Ok(self.row.data.as_ptr() as _)
        } else {
            Ok(std::ptr::null())
        }
    }

    pub(crate) unsafe fn get_raw_value(
        &mut self,
        row: usize,
        col: usize,
    ) -> (Ty, u32, *const c_void) {
        log::trace!("try to get raw value at ({row}, {col})");
        match self.block.as_ref() {
            Some(block) => {
                if row < block.nrows() && col < block.ncols() {
                    let res = block.get_raw_value_unchecked(row, col);
                    log::trace!("got raw value at ({row}, {col}): {:?}", res);
                    res
                } else {
                    log::trace!("out of range at ({row}, {col}), return null");
                    (Ty::Null, 0, std::ptr::null())
                }
            }
            None => (Ty::Null, 0, std::ptr::null()),
        }
    }

    pub(crate) fn take_timing(&mut self) -> Duration {
        self.rs.take_timing()
    }

    pub(crate) fn stop_query(&mut self) {
        taos_query::block_in_place_or_global(self.rs.stop());
    }
}
