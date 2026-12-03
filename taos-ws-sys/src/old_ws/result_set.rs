use super::*;

impl WsSchemalessResultSet {
    pub(super) fn new(affected_rows: i64, precision: Precision, timing: Duration) -> Self {
        Self {
            affected_rows,
            precision,
            timing,
        }
    }
}
impl WsResultSetTrait for WsSchemalessResultSet {
    fn tmq_get_topic_name(&self) -> *const c_char {
        std::ptr::null()
    }
    fn tmq_get_db_name(&self) -> *const c_char {
        std::ptr::null()
    }
    fn tmq_get_table_name(&self) -> *const c_char {
        std::ptr::null()
    }
    fn tmq_get_vgroup_offset(&self) -> i64 {
        0
    }
    fn tmq_get_vgroup_id(&self) -> i32 {
        0
    }
    fn tmq_get_offset(&self) -> Offset {
        todo!()
    }

    fn precision(&self) -> Precision {
        self.precision
    }

    fn affected_rows(&self) -> i32 {
        self.affected_rows as _
    }

    fn affected_rows64(&self) -> i64 {
        self.affected_rows
    }

    fn num_of_fields(&self) -> i32 {
        0
    }

    fn get_fields(&mut self) -> *const WS_FIELD {
        std::ptr::null()
    }
    fn get_fields_v2(&mut self) -> *const WS_FIELD_V2 {
        std::ptr::null()
    }

    unsafe fn fetch_block(
        &mut self,
        _ptr: *mut *const c_void,
        _rows: *mut i32,
    ) -> Result<(), Error> {
        Err(Error::CommonError(
            "schemaless result set does not support fetch block".to_string(),
        ))
    }

    unsafe fn fetch_row(&mut self) -> Result<WS_ROW, Error> {
        Err(Error::CommonError(
            "schemaless result set does not support fetch row".to_string(),
        ))
    }

    unsafe fn get_raw_value(&mut self, _row: usize, _col: usize) -> (Ty, u32, *const c_void) {
        (Ty::Null, 0, std::ptr::null())
    }

    fn take_timing(&mut self) -> Duration {
        self.timing
    }

    fn stop_query(&mut self) {}
}

impl WsResultSetTrait for WsResultSet {
    fn tmq_get_topic_name(&self) -> *const c_char {
        match self {
            WsResultSet::Sql(rs) => rs.tmq_get_topic_name(),
            WsResultSet::Tmq(rs) => rs.tmq_get_topic_name(),
            WsResultSet::Schemaless(rs) => rs.tmq_get_topic_name(),
        }
    }

    fn tmq_get_db_name(&self) -> *const c_char {
        match self {
            WsResultSet::Sql(rs) => rs.tmq_get_db_name(),
            WsResultSet::Tmq(rs) => rs.tmq_get_db_name(),
            WsResultSet::Schemaless(rs) => rs.tmq_get_db_name(),
        }
    }

    fn tmq_get_table_name(&self) -> *const c_char {
        match self {
            WsResultSet::Sql(rs) => rs.tmq_get_table_name(),
            WsResultSet::Tmq(rs) => rs.tmq_get_table_name(),
            WsResultSet::Schemaless(rs) => rs.tmq_get_table_name(),
        }
    }

    fn tmq_get_offset(&self) -> Offset {
        match self {
            WsResultSet::Sql(rs) => rs.tmq_get_offset(),
            WsResultSet::Tmq(rs) => rs.tmq_get_offset(),
            WsResultSet::Schemaless(rs) => rs.tmq_get_offset(),
        }
    }

    fn tmq_get_vgroup_offset(&self) -> i64 {
        match self {
            WsResultSet::Sql(rs) => rs.tmq_get_vgroup_offset(),
            WsResultSet::Tmq(rs) => rs.tmq_get_vgroup_offset(),
            WsResultSet::Schemaless(rs) => rs.tmq_get_vgroup_offset(),
        }
    }

    fn tmq_get_vgroup_id(&self) -> i32 {
        match self {
            WsResultSet::Sql(rs) => rs.tmq_get_vgroup_id(),
            WsResultSet::Tmq(rs) => rs.tmq_get_vgroup_id(),
            WsResultSet::Schemaless(rs) => rs.tmq_get_vgroup_id(),
        }
    }

    fn precision(&self) -> Precision {
        match self {
            WsResultSet::Sql(rs) => rs.precision(),
            WsResultSet::Tmq(rs) => rs.precision(),
            WsResultSet::Schemaless(rs) => rs.precision(),
        }
    }

    fn affected_rows(&self) -> i32 {
        match self {
            WsResultSet::Sql(rs) => rs.affected_rows(),
            WsResultSet::Tmq(rs) => rs.affected_rows(),
            WsResultSet::Schemaless(rs) => rs.affected_rows(),
        }
    }

    fn affected_rows64(&self) -> i64 {
        match self {
            WsResultSet::Sql(rs) => rs.affected_rows64(),
            WsResultSet::Tmq(rs) => rs.affected_rows64(),
            WsResultSet::Schemaless(rs) => rs.affected_rows64(),
        }
    }

    fn num_of_fields(&self) -> i32 {
        match self {
            WsResultSet::Sql(rs) => rs.num_of_fields(),
            WsResultSet::Tmq(rs) => rs.num_of_fields(),
            WsResultSet::Schemaless(rs) => rs.num_of_fields(),
        }
    }

    fn get_fields(&mut self) -> *const WS_FIELD {
        match self {
            WsResultSet::Sql(rs) => rs.get_fields(),
            WsResultSet::Tmq(rs) => rs.get_fields(),
            WsResultSet::Schemaless(rs) => rs.get_fields(),
        }
    }

    fn get_fields_v2(&mut self) -> *const WS_FIELD_V2 {
        match self {
            WsResultSet::Sql(rs) => rs.get_fields_v2(),
            WsResultSet::Tmq(rs) => rs.get_fields_v2(),
            WsResultSet::Schemaless(rs) => rs.get_fields_v2(),
        }
    }

    unsafe fn fetch_block(&mut self, ptr: *mut *const c_void, rows: *mut i32) -> Result<(), Error> {
        match self {
            WsResultSet::Sql(rs) => rs.fetch_block(ptr, rows),
            WsResultSet::Tmq(rs) => rs.fetch_block(ptr, rows),
            WsResultSet::Schemaless(rs) => rs.fetch_block(ptr, rows),
        }
    }

    unsafe fn fetch_row(&mut self) -> Result<WS_ROW, Error> {
        match self {
            WsResultSet::Sql(rs) => rs.fetch_row(),
            WsResultSet::Tmq(rs) => rs.fetch_row(),
            WsResultSet::Schemaless(rs) => rs.fetch_row(),
        }
    }

    unsafe fn get_raw_value(&mut self, row: usize, col: usize) -> (Ty, u32, *const c_void) {
        match self {
            WsResultSet::Sql(rs) => rs.get_raw_value(row, col),
            WsResultSet::Tmq(rs) => rs.get_raw_value(row, col),
            WsResultSet::Schemaless(rs) => rs.get_raw_value(row, col),
        }
    }

    fn take_timing(&mut self) -> Duration {
        match self {
            WsResultSet::Sql(rs) => rs.take_timing(),
            WsResultSet::Tmq(rs) => rs.take_timing(),
            WsResultSet::Schemaless(rs) => rs.take_timing(),
        }
    }

    fn stop_query(&mut self) {
        match self {
            WsResultSet::Sql(rs) => rs.stop_query(),
            WsResultSet::Tmq(rs) => rs.stop_query(),
            WsResultSet::Schemaless(rs) => rs.stop_query(),
        }
    }
}

impl WsSqlResultSet {
    pub(super) fn new(rs: ResultSet) -> Self {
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
}

impl WsResultSetTrait for WsSqlResultSet {
    fn tmq_get_topic_name(&self) -> *const c_char {
        std::ptr::null()
    }
    fn tmq_get_db_name(&self) -> *const c_char {
        std::ptr::null()
    }
    fn tmq_get_table_name(&self) -> *const c_char {
        std::ptr::null()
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

    fn get_fields(&mut self) -> *const WS_FIELD {
        if self.fields.len() != self.rs.num_of_fields() {
            self.fields.clear();
            self.fields
                .extend(self.rs.fields().iter().map(WS_FIELD::from));
        }
        self.fields.as_ptr()
    }

    fn get_fields_v2(&mut self) -> *const WS_FIELD_V2 {
        if self.fields_v2.len() != self.rs.num_of_fields() {
            self.fields_v2.clear();
            self.fields_v2
                .extend(self.rs.fields().iter().map(WS_FIELD_V2::from));
        }
        self.fields_v2.as_ptr()
    }

    unsafe fn fetch_block(&mut self, ptr: *mut *const c_void, rows: *mut i32) -> Result<(), Error> {
        tracing::trace!("fetch block with ptr {ptr:p}");
        self.block = self.rs.fetch_raw_block()?;
        if let Some(block) = self.block.as_ref() {
            *ptr = block.as_raw_bytes().as_ptr() as _;
            *rows = block.nrows() as _;
        } else {
            *rows = 0;
        }
        tracing::trace!("fetch block with ptr {ptr:p} with rows {}", *rows);
        Ok(())
    }

    unsafe fn fetch_row(&mut self) -> Result<WS_ROW, Error> {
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

            self.row.current_row += 1;
            Ok(self.row.data.as_ptr() as _)
        } else {
            Ok(std::ptr::null())
        }
    }

    unsafe fn get_raw_value(&mut self, row: usize, col: usize) -> (Ty, u32, *const c_void) {
        tracing::trace!("try to get raw value at ({row}, {col})");
        match self.block.as_ref() {
            Some(block) => {
                if row < block.nrows() && col < block.ncols() {
                    let res = block.get_raw_value_unchecked(row, col);
                    tracing::trace!("got raw value at ({row}, {col}): {:?}", res);
                    res
                } else {
                    tracing::trace!("out of range at ({row}, {col}), return null");
                    (Ty::Null, 0, std::ptr::null())
                }
            }
            None => (Ty::Null, 0, std::ptr::null()),
        }
    }

    fn take_timing(&mut self) -> Duration {
        self.rs.take_timing()
    }

    fn stop_query(&mut self) {
        taos_query::block_in_place_or_global(self.rs.stop());
    }
}
