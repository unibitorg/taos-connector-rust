use super::*;

impl Drop for QueryResultSet {
    fn drop(&mut self) {
        unsafe {
            let _ = Box::from_raw(self.row_data_ptr_ptr);
        }
    }
}

impl QueryResultSet {
    pub fn new(rs: taos_ws::ResultSet) -> Self {
        let num_of_fields = rs.num_of_fields();
        let mut row = Row {
            data: vec![ptr::null(); num_of_fields],
            current_row: 0,
        };
        let row_data_ptr = row.data.as_mut_ptr() as _;
        let row_data_ptr_ptr = Box::into_raw(Box::new(row_data_ptr));

        Self {
            rs,
            block: None,
            fields: Vec::new(),
            fields_e: Vec::new(),
            row,
            row_data_ptr,
            row_data_ptr_ptr,
            offsets: None,
            lengths: None,
            has_called_fetch_row: false,
            rows: vec![ptr::null(); num_of_fields],
        }
    }

    pub fn fetch(&mut self) -> Result<usize, Error> {
        self.block = self.rs.fetch_raw_block()?;
        if let Some(block) = self.block.as_ref() {
            self.row.current_row = 0;
            tracing::trace!("fetch new block with {} rows", block.nrows());
            return Ok(block.nrows());
        }
        tracing::trace!("fetch no more rows");
        Ok(0)
    }
}

impl ResultSetOperations for QueryResultSet {
    fn tmq_get_topic_name(&self) -> *const c_char {
        ptr::null()
    }

    fn tmq_get_db_name(&self) -> *const c_char {
        ptr::null()
    }

    fn tmq_get_table_name(&self) -> *const c_char {
        ptr::null()
    }

    fn tmq_get_offset(&self) -> Offset {
        todo!()
    }

    fn tmq_get_vgroup_offset(&self) -> i64 {
        0
    }

    fn tmq_get_vgroup_id(&self) -> i32 {
        0
    }

    fn precision(&self) -> Precision {
        self.rs.precision()
    }

    fn affected_rows(&self) -> i32 {
        self.rs.affected_rows() as _
    }

    fn affected_rows64(&self) -> i64 {
        self.rs.affected_rows64() as _
    }

    fn num_of_fields(&self) -> i32 {
        self.rs.num_of_fields() as _
    }

    fn get_fields(&mut self) -> *mut TAOS_FIELD {
        if self.fields.len() != self.rs.num_of_fields() {
            self.fields.clear();
            self.fields
                .extend(self.rs.fields().iter().map(TAOS_FIELD::from));
        }
        self.fields.as_mut_ptr()
    }

    fn get_fields_e(&mut self) -> *mut TAOS_FIELD_E {
        if self.fields_e.len() != self.rs.num_of_fields() {
            self.fields_e.clear();
            let precisions = self.rs.fields_precisions().unwrap();
            let scales = self.rs.fields_scales().unwrap();
            for (i, field) in self.rs.fields().iter().enumerate() {
                self.fields_e
                    .push(TAOS_FIELD_E::new(field, precisions[i] as _, scales[i] as _));
            }
        }
        self.fields_e.as_mut_ptr()
    }

    unsafe fn fetch_raw_block(
        &mut self,
        ptr: *mut *mut c_void,
        rows: *mut i32,
    ) -> Result<(), Error> {
        self.block = self.rs.fetch_raw_block()?;
        if let Some(block) = self.block.as_ref() {
            *ptr = block.as_raw_bytes().as_ptr() as _;
            *rows = block.nrows() as _;
        } else {
            *rows = 0;
        }
        Ok(())
    }

    unsafe fn fetch_block(&mut self, rows: *mut TAOS_ROW, num: *mut c_int) -> Result<(), Error> {
        if self.block.is_none() || self.row.current_row >= self.block.as_ref().unwrap().nrows() {
            self.block = self.rs.fetch_raw_block()?;
            self.row.current_row = 0;
        }

        if let Some(block) = self.block.as_ref() {
            if block.nrows() > 0 {
                for (i, col) in block.columns().enumerate() {
                    self.rows[i] = col.as_raw_ptr();
                }
                self.row.current_row = block.nrows();
                *rows = self.rows.as_ptr() as _;
                *num = block.nrows() as _;
            }
        }

        Ok(())
    }

    unsafe fn fetch_row(&mut self) -> Result<TAOS_ROW, Error> {
        if !self.has_called_fetch_row {
            self.has_called_fetch_row = true;
        }

        if self.block.is_none() || self.row.current_row >= self.block.as_ref().unwrap().nrows() {
            self.block = self.rs.fetch_raw_block()?;
            self.row.current_row = 0;
        }

        if let Some(block) = self.block.as_ref() {
            if block.nrows() == 0 {
                return Ok(ptr::null_mut());
            }

            for col in 0..block.ncols() {
                let res = block.get_raw_value_unchecked(self.row.current_row, col);
                self.row.data[col] = res.2;
            }

            self.row.current_row += 1;
            Ok(self.row.data.as_ptr() as _)
        } else {
            Ok(ptr::null_mut())
        }
    }

    unsafe fn get_raw_value(&mut self, row: usize, col: usize) -> (Ty, u32, *const c_void) {
        if let Some(block) = self.block.as_ref() {
            if row < block.nrows() && col < block.ncols() {
                return block.get_raw_value_unchecked(row, col);
            }
        }
        (Ty::Null, 0, ptr::null())
    }

    fn take_timing(&mut self) -> Duration {
        self.rs.take_timing()
    }

    fn stop_query(&mut self) {
        taos_query::block_in_place_or_global(self.rs.stop());
    }

    unsafe fn is_null_by_column(
        &mut self,
        column_index: usize,
        result: *mut bool,
        rows: *mut c_int,
    ) -> Result<(), TaosError> {
        let block = self.block.as_ref().ok_or_else(|| {
            error!("query is_null_by_column failed, block is none");
            TaosError::new(Code::FAILED, "block is none")
        })?;

        let ncols = block.ncols();
        if ncols == 0 || column_index >= ncols {
            error!("query is_null_by_column failed, column_index:{column_index} is invalid, columns_num: {ncols}");
            return Err(TaosError::new(
                Code::INVALID_PARA,
                "column index is invalid",
            ));
        }

        let is_nulls = block.is_null_by_col_unchecked(*rows as _, column_index);
        debug!("query is_null_by_column, column_index: {column_index}, is_nulls: {is_nulls:?}");
        *rows = is_nulls.len() as _;
        let res = slice::from_raw_parts_mut(result, is_nulls.len());
        for (i, is_null) in is_nulls.iter().enumerate() {
            res[i] = *is_null;
        }
        Ok(())
    }

    fn get_column_data_offset(&mut self, column_index: usize) -> Result<*mut c_int, TaosError> {
        let block = self.block.as_ref().ok_or_else(|| {
            error!("query get_column_data_offset failed, block is none");
            TaosError::new(Code::FAILED, "block is none")
        })?;

        let ncols = block.ncols();
        if ncols == 0 || column_index >= ncols {
            error!("query get_column_data_offset failed, column_index:{column_index} is invalid, columns_num: {ncols}");
            return Err(TaosError::new(
                Code::INVALID_PARA,
                "column index is invalid",
            ));
        }

        let offsets = block.get_col_data_offset_unchecked(column_index);
        debug!("query get_column_data_offset, column_index: {column_index}, offsets: {offsets:?}");
        if offsets.is_empty() {
            return Ok(ptr::null_mut());
        }
        self.offsets = Some(offsets);
        Ok(self.offsets.as_mut().unwrap().as_mut_ptr())
    }
}
