use super::*;

impl TmqResultSet {
    pub(super) fn new(block: Block, offset: Offset, data: Data) -> Self {
        let mut fields = Vec::new();
        fields.extend(block.fields().iter().map(TAOS_FIELD::from));

        let num_of_fields = block.ncols();
        let row_data = vec![ptr::null(); num_of_fields];
        let precision = block.precision();
        let table_name = block.table_name().and_then(|name| CString::new(name).ok());
        let topic_name = CString::new(offset.topic()).ok();
        let db_name = CString::new(offset.database()).ok();

        Self {
            block: Some(block),
            fields,
            num_of_fields: num_of_fields as i32,
            precision,
            offset,
            row: Row::new(row_data, 0),
            data,
            table_name,
            topic_name,
            db_name,
            rows: vec![ptr::null(); num_of_fields],
            offsets: None,
        }
    }
}

impl ResultSetOperations for TmqResultSet {
    fn tmq_get_topic_name(&self) -> *const c_char {
        match self.topic_name {
            Some(ref name) => name.as_ptr(),
            None => ptr::null(),
        }
    }

    fn tmq_get_db_name(&self) -> *const c_char {
        match self.db_name {
            Some(ref name) => name.as_ptr(),
            None => ptr::null(),
        }
    }

    fn tmq_get_table_name(&self) -> *const c_char {
        match self.table_name {
            Some(ref name) => name.as_ptr(),
            None => ptr::null(),
        }
    }

    fn tmq_get_offset(&self) -> Offset {
        self.offset.clone()
    }

    fn tmq_get_vgroup_offset(&self) -> i64 {
        self.offset.offset()
    }

    fn tmq_get_vgroup_id(&self) -> i32 {
        self.offset.vgroup_id()
    }

    fn precision(&self) -> Precision {
        self.precision
    }

    fn affected_rows(&self) -> i32 {
        0
    }

    fn affected_rows64(&self) -> i64 {
        0
    }

    fn num_of_fields(&self) -> i32 {
        self.num_of_fields
    }

    fn get_fields(&mut self) -> *mut TAOS_FIELD {
        self.fields.as_mut_ptr()
    }

    fn get_fields_e(&mut self) -> *mut TAOS_FIELD_E {
        ptr::null_mut()
    }

    unsafe fn fetch_raw_block(
        &mut self,
        ptr: *mut *mut c_void,
        rows: *mut i32,
    ) -> Result<(), Error> {
        self.block = self.data.fetch_raw_block()?;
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
            self.block = self.data.fetch_raw_block()?;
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
        if self.block.is_none() || self.row.current_row >= self.block.as_ref().unwrap().nrows() {
            self.block = self.data.fetch_raw_block()?;
            self.row.current_row = 0;
        }

        match self.block.as_ref() {
            Some(block) => {
                if block.nrows() == 0 {
                    return Ok(ptr::null_mut());
                }

                for col in 0..block.ncols() {
                    let res = block.get_raw_value_unchecked(self.row.current_row, col);
                    self.row.data[col] = res.2;
                }

                self.row.current_row += 1;
                Ok(self.row.data.as_ptr() as _)
            }
            None => Ok(ptr::null_mut()),
        }
    }

    unsafe fn get_raw_value(&mut self, row: usize, col: usize) -> (Ty, u32, *const c_void) {
        if let Some(block) = &self.block {
            if row < block.nrows() && col < block.ncols() {
                return block.get_raw_value_unchecked(row, col);
            }
        }
        (Ty::Null, 0, ptr::null())
    }

    fn take_timing(&mut self) -> Duration {
        Duration::from_millis(self.offset.timing() as u64)
    }

    fn stop_query(&mut self) {}

    unsafe fn is_null_by_column(
        &mut self,
        column_index: usize,
        result: *mut bool,
        rows: *mut c_int,
    ) -> Result<(), TaosError> {
        let block = self.block.as_ref().ok_or_else(|| {
            error!("tmq is_null_by_column failed, block is none");
            TaosError::new(Code::FAILED, "block is none")
        })?;

        let ncols = block.ncols();
        if ncols == 0 || column_index >= ncols {
            error!("tmq is_null_by_column failed, column_index:{column_index} is invalid, columns_num: {ncols}");
            return Err(TaosError::new(
                Code::INVALID_PARA,
                "column index is invalid",
            ));
        }

        unsafe {
            let is_nulls = block.is_null_by_col_unchecked(*rows as _, column_index);
            debug!("tmq is_null_by_column, column_index: {column_index}, is_nulls: {is_nulls:?}");
            *rows = is_nulls.len() as _;
            let res = std::slice::from_raw_parts_mut(result, is_nulls.len());
            for (i, is_null) in is_nulls.iter().enumerate() {
                res[i] = *is_null;
            }
        }
        Ok(())
    }

    fn get_column_data_offset(&mut self, column_index: usize) -> Result<*mut c_int, TaosError> {
        let block = self.block.as_ref().ok_or_else(|| {
            error!("tmq get_column_data_offset failed, block is none");
            TaosError::new(Code::FAILED, "block is none")
        })?;

        let ncols = block.ncols();
        if ncols == 0 || column_index >= ncols {
            error!("tmq get_column_data_offset failed, column_index:{column_index} is invalid, columns_num: {ncols}");
            return Err(TaosError::new(
                Code::INVALID_PARA,
                "column index is invalid",
            ));
        }

        let offsets = block.get_col_data_offset_unchecked(column_index);
        debug!("tmq get_column_data_offset, column_index: {column_index}, offsets: {offsets:?}");
        if offsets.is_empty() {
            return Ok(ptr::null_mut());
        }
        self.offsets = Some(offsets);
        Ok(self.offsets.as_mut().unwrap().as_mut_ptr())
    }
}
