#![allow(clippy::size_of_in_element_count)]
#![allow(clippy::type_complexity)]

use std::cell::{Cell, UnsafeCell};
use std::collections::VecDeque;
use std::ffi::c_void;
use std::fmt::{Debug, Display};
use std::io::Cursor;
use std::ops::Deref;
use std::ops::DerefMut;
use std::ptr::NonNull;
use std::rc::Rc;
use std::sync::atomic::AtomicU32;

use bytes::Bytes;
use chrono_tz::Tz;
pub use data::*;
use derive_builder::Builder;
use itertools::Itertools;
use layout::Layout;
pub use meta::*;
use rayon::prelude::*;
pub use rows::*;
use serde::Deserialize;
use taos_error::Error;
pub use views::ColumnView;
use views::*;

use crate::common::{BorrowedValue, Field, Precision, Ty, Value};

pub mod layout;
pub mod meta;
#[allow(clippy::missing_safety_doc)]
#[allow(clippy::should_implement_trait)]
pub mod views;

mod data;
mod rows;

#[derive(Debug, Clone, Copy)]
#[repr(C, packed(1))]
struct Header {
    version: u32,
    length: u32,
    nrows: u32,
    ncols: u32,
    flag: u32,
    group_id: u64,
}

impl Default for Header {
    fn default() -> Self {
        Self {
            version: 1,
            length: Default::default(),
            nrows: Default::default(),
            ncols: Default::default(),
            flag: u32::MAX,
            group_id: Default::default(),
        }
    }
}

impl Header {
    fn as_bytes(&self) -> &[u8] {
        unsafe {
            let ptr = self as *const Self;
            let len = std::mem::size_of::<Self>();
            std::slice::from_raw_parts(ptr as *const u8, len)
        }
    }

    fn len(&self) -> usize {
        self.length as _
    }

    fn nrows(&self) -> usize {
        self.nrows as _
    }

    fn ncols(&self) -> usize {
        self.ncols as _
    }
}

/// Raw data block format (B for bytes):
///
/// ```text,ignore
/// +-----+----------+---------------+-----------+-----------------------+-----------------+
/// | header | col_schema... | length... | (bitmap or offsets    | col data)   ... |
/// | 28 B   | (1+4)B * cols | 4B * cols | (row+7)/8 or 4 * rows | length[col] ... |
/// +-----+----------+---------------+-----------+-----------------------+-----------------+
/// ```
///
/// The length of bitmap is decided by number of rows of this data block, and the length of each column data is
/// recorded in the first segment, next to the struct header
pub struct RawBlock {
    /// Layout is auto detected.
    layout: Rc<AtomicU32>,
    /// Raw bytes version, may be v2 or v3.
    version: Version,
    /// Data is required, which could be v2 websocket block or a v3 raw block.
    data: Cell<Bytes>,
    /// Number of rows in current data block.
    rows: usize,
    /// Number of columns (or fields) in current data block.
    cols: usize,
    /// Timestamp precision in current data block.
    precision: Precision,
    /// Database name, if is tmq message.
    database: Option<String>,
    /// Table name of current data block.
    table: Option<String>,
    /// Field names of current data block.
    fields: Vec<String>,
    /// Group id in current data block, it always be 0 in v2 block, and be meaningful in v3.
    group_id: u64,
    /// Column schemas of current data block, contains only data type and the length defined in `create table`.
    schemas: Schemas,
    /// Data lengths collection for all columns.
    lengths: Lengths,
    /// A vector of [ColumnView] that represent column of values efficiently.
    columns: Vec<ColumnView>,
    /// Time zone for the block, if applicable.
    tz: Option<Tz>,
}

unsafe impl Send for RawBlock {}
unsafe impl Sync for RawBlock {}

impl Debug for RawBlock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // todo: more helpful debug impl.
        f.debug_struct("Raw")
            .field("layout", &self.layout)
            .field("version", &self.version)
            .field("data", &"...")
            .field("rows", &self.rows)
            .field("cols", &self.cols)
            .field("precision", &self.precision)
            .field("table", &self.table)
            .field("fields", &self.fields)
            .field("group_id", &self.group_id)
            .field("schemas", &self.schemas)
            .field("lengths", &self.lengths)
            .field("columns", &self.columns)
            .finish_non_exhaustive()
    }
}

impl RawBlock {
    /// Set table name of the block
    pub fn with_database_name<T: Into<String>>(&mut self, name: T) -> &mut Self {
        self.database = Some(name.into());
        self
    }

    /// Set table name of the block
    pub fn with_table_name<T: Into<String>>(&mut self, name: T) -> &mut Self {
        self.table = Some(name.into());
        unsafe { &mut *(self.layout.as_ptr() as *mut Layout) }.with_table_name();

        self
    }

    /// Set field names of the block
    pub fn with_field_names<S: Display, I: IntoIterator<Item = S>>(
        &mut self,
        names: I,
    ) -> &mut Self {
        self.fields = names.into_iter().map(|name| name.to_string()).collect();
        unsafe { &mut *(self.layout.as_ptr() as *mut Layout) }.with_field_names();
        self
    }

    pub fn with_timezone(mut self, tz: Option<Tz>) -> Self {
        self.tz = tz;
        self
    }

    fn with_layout(mut self, layout: Layout) -> Self {
        self.layout = Rc::new(AtomicU32::new(layout.as_inner()));
        self
    }

    #[inline]
    pub fn timezone(&self) -> Option<Tz> {
        self.tz
    }

    /// Number of columns
    #[inline]
    pub fn ncols(&self) -> usize {
        self.columns.len()
    }

    /// Number of rows
    #[inline]
    pub fn nrows(&self) -> usize {
        self.rows
    }

    /// Precision for current block.
    #[inline]
    pub const fn precision(&self) -> Precision {
        self.precision
    }

    #[inline]
    pub const fn group_id(&self) -> u64 {
        self.group_id
    }

    #[inline]
    pub fn table_name(&self) -> Option<&str> {
        self.table.as_deref()
    }

    #[inline]
    pub fn tmq_db_name(&self) -> Option<&str> {
        self.database.as_deref()
    }

    #[inline]
    pub fn schemas(&self) -> &[DataType] {
        &self.schemas
    }

    /// Get field names.
    pub fn field_names(&self) -> &[String] {
        &self.fields
    }

    /// Data view in columns.
    #[inline]
    pub fn columns(&self) -> std::slice::Iter<'_, ColumnView> {
        self.columns.iter()
    }

    pub fn column_views(&self) -> &[ColumnView] {
        &self.columns
    }

    /// Data view in rows.
    #[inline]
    pub fn rows<'a>(&self) -> RowsIter<'a> {
        RowsIter {
            raw: NonNull::new(self as *const Self as *mut Self).unwrap(),
            row: 0,
            tz: self.tz,
            _marker: std::marker::PhantomData,
        }
    }

    #[inline]
    pub fn into_rows<'a>(self) -> IntoRowsIter<'a>
    where
        Self: 'a,
    {
        let tz = self.tz;
        IntoRowsIter {
            raw: self,
            row: 0,
            tz,
            _marker: std::marker::PhantomData,
        }
    }

    #[inline]
    pub fn deserialize<'de, 'a: 'de, T>(
        &'a self,
    ) -> std::iter::Map<rows::RowsIter<'a>, fn(RowView<'a>) -> Result<T, DeError>>
    where
        T: Deserialize<'de>,
    {
        self.rows().map(|mut row| T::deserialize(&mut row))
    }

    pub fn as_raw_bytes(&self) -> &[u8] {
        let mut layout = self.layout();
        if layout.schema_changed() {
            let bytes = views_to_raw_block(&self.columns);
            let bytes = bytes.into();
            self.data.replace(bytes);
            layout.set_schema_changed(false);
            self.set_layout(layout);
        }
        unsafe { &(*self.data.as_ptr()) }
    }

    pub fn is_null(&self, row: usize, col: usize) -> bool {
        if row >= self.nrows() || col >= self.ncols() {
            return true;
        }
        unsafe { self.columns.get_unchecked(col).is_null_unchecked(row) }
    }

    pub fn is_null_by_col_unchecked(&self, mut rows: usize, col: usize) -> Vec<bool> {
        if rows > self.nrows() {
            rows = self.nrows();
        }
        let mut is_nulls = Vec::with_capacity(rows);
        for row in 0..rows {
            is_nulls.push(self.is_null(row, col));
        }
        is_nulls
    }

    pub fn get_col_data_offset_unchecked(&self, col: usize) -> Vec<i32> {
        let view = unsafe { self.columns.get_unchecked(col) };
        match view {
            ColumnView::VarChar(view) => {
                let len = view.offsets.len();
                let mut offsets = Vec::with_capacity(len);
                for i in 0..len {
                    let offset = unsafe { view.offsets.get_unchecked(i) };
                    offsets.push(offset);
                }
                offsets
            }
            ColumnView::NChar(view) => {
                let len = view.offsets.len();
                let mut offsets = Vec::with_capacity(len);
                for i in 0..len {
                    let offset = unsafe { view.offsets.get_unchecked(i) };
                    offsets.push(offset);
                }
                offsets
            }
            ColumnView::Json(view) => {
                let len = view.offsets.len();
                let mut offsets = Vec::with_capacity(len);
                for i in 0..len {
                    let offset = unsafe { view.offsets.get_unchecked(i) };
                    offsets.push(offset);
                }
                offsets
            }
            ColumnView::VarBinary(view) => {
                let len = view.offsets.len();
                let mut offsets = Vec::with_capacity(len);
                for i in 0..len {
                    let offset = unsafe { view.offsets.get_unchecked(i) };
                    offsets.push(offset);
                }
                offsets
            }
            ColumnView::Geometry(view) => {
                let len = view.offsets.len();
                let mut offsets = Vec::with_capacity(len);
                for i in 0..len {
                    let offset = unsafe { view.offsets.get_unchecked(i) };
                    offsets.push(offset);
                }
                offsets
            }
            ColumnView::Blob(view) => {
                let len = view.offsets.len();
                let mut offsets = Vec::with_capacity(len);
                for i in 0..len {
                    let offset = unsafe { view.offsets.get_unchecked(i) };
                    offsets.push(offset);
                }
                offsets
            }
            _ => vec![],
        }
    }

    /// Get one value at `(row, col)` of the block.
    ///
    /// # Safety
    ///
    /// `(row, col)` should not exceed the block limit.
    #[inline]
    pub unsafe fn get_raw_value_unchecked(
        &self,
        row: usize,
        col: usize,
    ) -> (Ty, u32, *const c_void) {
        let view = self.columns.get_unchecked(col);
        view.get_raw_value_unchecked(row)
    }

    pub fn get_ref(&self, row: usize, col: usize) -> Option<BorrowedValue<'_>> {
        if row >= self.nrows() || col >= self.ncols() {
            return None;
        }
        Some(unsafe { self.get_ref_unchecked(row, col) })
    }

    /// Get one value at `(row, col)` of the block.
    ///
    /// # Safety
    ///
    /// Ensure that `row` and `col` not exceed the limit of the block.
    #[inline]
    pub unsafe fn get_ref_unchecked(&self, row: usize, col: usize) -> BorrowedValue<'_> {
        self.columns.get_unchecked(col).get_ref_unchecked(row)
    }

    pub fn to_values(&self) -> Vec<Vec<Value>> {
        self.rows().map(RowView::into_values).collect_vec()
    }

    pub fn write<W: std::io::Write>(&self, _wtr: W) -> std::io::Result<usize> {
        todo!()
    }

    fn layout(&self) -> Layout {
        unsafe { *(self.layout.as_ptr() as *mut Layout) }
    }

    fn set_layout(&self, layout: Layout) {
        unsafe { *(self.layout.as_ptr() as *mut Layout) = layout }
    }

    pub fn fields(&self) -> Vec<Field> {
        self.schemas()
            .iter()
            .zip(self.field_names())
            .map(|(schema, name)| Field::new(name, schema.ty(), schema.len()))
            .collect_vec()
    }

    pub fn pretty_format(&self) -> PrettyBlock<'_> {
        PrettyBlock::new(self)
    }

    pub fn to_create(&self) -> Option<MetaCreate> {
        self.table_name().map(|table_name| MetaCreate::Normal {
            table_name: table_name.to_string(),
            columns: self.fields().into_iter().map(Into::into).collect(),
        })
    }

    /// Concatenate two blocks into one by rows.
    ///
    /// # Panics
    ///
    /// If the two blocks have different schemas.
    pub fn concat(&self, rhs: &Self) -> Self {
        debug_assert_eq!(self.ncols(), rhs.ncols());
        #[cfg(debug_assertions)]
        {
            for (l, r) in self.fields().into_iter().zip(rhs.fields()) {
                debug_assert_eq!(l, r);
            }
        }
        let fields = self.field_names();
        let views = rhs
            .column_views()
            .iter()
            .zip(self.column_views())
            .collect_vec()
            .into_par_iter()
            .map(|(r, l)| r.concat_strictly(l))
            .collect::<Vec<_>>();
        let mut block = Self::from_views(&views, self.precision());
        block.with_field_names(fields);
        if let Some(table_name) = self.table_name().or(rhs.table_name()) {
            block.with_table_name(table_name);
        }
        block
    }

    /// Cast the block into a new block with new precision.
    pub fn cast_precision(&self, precision: Precision) -> Self {
        let views = self
            .column_views()
            .iter()
            .map(|view| view.cast_precision(precision))
            .collect::<Vec<ColumnView>>();
        let mut block = Self::from_views(&views, precision);
        block.with_field_names(self.field_names());
        if let Some(table_name) = self.table_name() {
            block.with_table_name(table_name);
        }
        block
    }
}

impl std::ops::Add for RawBlock {
    type Output = Self;

    fn add(self, rhs: Self) -> Self::Output {
        self.concat(&rhs)
    }
}

impl std::ops::Add for &RawBlock {
    type Output = RawBlock;

    fn add(self, rhs: Self) -> Self::Output {
        self.concat(rhs)
    }
}

pub struct PrettyBlock<'a> {
    raw: &'a RawBlock,
}

impl<'a> PrettyBlock<'a> {
    fn new(raw: &'a RawBlock) -> Self {
        Self { raw }
    }
}

impl Deref for PrettyBlock<'_> {
    type Target = RawBlock;
    fn deref(&self) -> &Self::Target {
        self.raw
    }
}

impl Display for PrettyBlock<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use prettytable::{Row, Table};
        let mut table = Table::new();
        if let Some(table) = self.table_name() {
            writeln!(
                f,
                "Table view with {} rows, {} columns, table name \"{}\"",
                self.nrows(),
                self.ncols(),
                table
            )?;
        } else {
            writeln!(
                f,
                "Table view with {} rows, {} columns",
                self.nrows(),
                self.ncols(),
            )?;
        }
        table.set_titles(Row::from_iter(self.field_names()));
        let types: Row = self
            .column_views()
            .iter()
            .map(|view| view.schema().to_string())
            .collect();
        table.add_row(types);
        let nrows = self.nrows();
        const MAX_DISPLAY_ROWS: usize = 10;
        let mut rows_iter = self.raw.rows();
        if f.alternate() {
            for row in rows_iter {
                table.add_row(row.map(|s| s.1.to_string().unwrap_or_default()).collect());
            }
        } else if nrows > 2 * MAX_DISPLAY_ROWS {
            for row in (&mut rows_iter).take(MAX_DISPLAY_ROWS) {
                table.add_row(row.map(|s| s.1.to_string().unwrap_or_default()).collect());
            }
            table.add_row(std::iter::repeat_n("...", self.ncols()).collect());
            for row in rows_iter.skip(nrows - 2 * MAX_DISPLAY_ROWS) {
                table.add_row(row.map(|s| s.1.to_string().unwrap_or_default()).collect());
            }
        } else {
            for row in rows_iter {
                table.add_row(row.map(|s| s.1.to_string().unwrap_or_default()).collect());
            }
        }

        f.write_fmt(format_args!("{table}"))?;
        Ok(())
    }
}

#[repr(C)]
#[derive(Default, Debug, Copy, Clone, PartialEq, Eq)]
pub enum SchemalessProtocol {
    Unknown = 0,
    #[default]
    Line,
    Telnet,
    Json,
}

impl From<i32> for SchemalessProtocol {
    fn from(value: i32) -> Self {
        match value {
            1 => SchemalessProtocol::Line,
            2 => SchemalessProtocol::Telnet,
            3 => SchemalessProtocol::Json,
            _ => SchemalessProtocol::Unknown,
        }
    }
}

#[repr(C)]
#[derive(Default, Debug, Copy, Clone)]
pub enum SchemalessPrecision {
    NonConfigured = 0,
    Hours,
    Minutes,
    Seconds,
    #[default]
    Millisecond,
    Microsecond,
    Nanosecond,
}

impl From<SchemalessPrecision> for String {
    fn from(precision: SchemalessPrecision) -> Self {
        match precision {
            SchemalessPrecision::Hours => "h".to_string(),
            SchemalessPrecision::Minutes => "m".to_string(),
            SchemalessPrecision::Seconds => "s".to_string(),
            SchemalessPrecision::Millisecond => "ms".to_string(),
            SchemalessPrecision::Microsecond => "u".to_string(),
            SchemalessPrecision::Nanosecond => "ns".to_string(),
            SchemalessPrecision::NonConfigured => String::new(),
        }
    }
}

impl From<i32> for SchemalessPrecision {
    fn from(value: i32) -> Self {
        match value {
            0 => SchemalessPrecision::NonConfigured,
            1 => SchemalessPrecision::Hours,
            2 => SchemalessPrecision::Minutes,
            3 => SchemalessPrecision::Seconds,
            5 => SchemalessPrecision::Microsecond,
            6 => SchemalessPrecision::Nanosecond,
            _ => SchemalessPrecision::Millisecond,
        }
    }
}

#[derive(Default, Builder, Debug)]
#[builder(setter(into))]
pub struct SmlData {
    protocol: SchemalessProtocol,
    #[builder(setter(into, strip_option), default)]
    precision: SchemalessPrecision,
    data: Vec<String>,
    #[builder(setter(into, strip_option), default)]
    ttl: Option<i32>,
    #[builder(setter(into, strip_option), default)]
    req_id: Option<u64>,
    #[builder(setter(into, strip_option), default)]
    table_name_key: Option<String>,
}

impl SmlData {
    #[inline]
    pub fn protocol(&self) -> SchemalessProtocol {
        self.protocol
    }

    #[inline]
    pub fn precision(&self) -> SchemalessPrecision {
        self.precision
    }

    #[inline]
    pub fn data(&self) -> &Vec<String> {
        &self.data
    }

    #[inline]
    pub fn ttl(&self) -> Option<i32> {
        self.ttl
    }

    #[inline]
    pub fn req_id(&self) -> Option<u64> {
        self.req_id
    }

    #[inline]
    pub fn table_name_key(&self) -> Option<&String> {
        self.table_name_key.as_ref()
    }
}

impl From<SmlDataBuilderError> for Error {
    fn from(value: SmlDataBuilderError) -> Self {
        Error::from_any(value)
    }
}

pub struct MultiBlockCursor {
    cursor: Cursor<Bytes>,
}

impl Deref for MultiBlockCursor {
    type Target = Cursor<Bytes>;

    fn deref(&self) -> &Self::Target {
        &self.cursor
    }
}

impl DerefMut for MultiBlockCursor {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.cursor
    }
}

impl MultiBlockCursor {
    pub fn new(data: Cursor<Bytes>) -> Self {
        Self { cursor: data }
    }

    fn get_type_skip(t: u8) -> i32 {
        match t {
            1 => 8,
            2 | 3 => 16,
            _ => panic!("getTypeSkip error, type: {t}"),
        }
    }

    fn skip_head(&mut self) -> Result<(), std::io::Error> {
        use byteorder::ReadBytesExt;

        let version: u8 = self.cursor.read_u8()?;
        if version >= 100 {
            let skip: u32 = self.cursor.read_u32::<byteorder::LittleEndian>()?;
            self.cursor
                .set_position(self.cursor.position() + skip as u64);
        } else {
            let skip = MultiBlockCursor::get_type_skip(version);
            self.cursor
                .set_position(self.cursor.position() + skip as u64);

            let version = self.cursor.read_u8()?;
            let skip = MultiBlockCursor::get_type_skip(version);
            self.cursor
                .set_position(self.cursor.position() + skip as u64);
        }

        Ok(())
    }

    fn zigzag_decode(n: i32) -> i32 {
        (n >> 1) ^ -(n & 1)
    }

    fn parse_zigzag_variable_byte_integer(&mut self) -> Result<i32, std::io::Error> {
        let i = self.parse_variable_byte_integer()?;
        Ok(MultiBlockCursor::zigzag_decode(i))
    }

    fn parse_variable_byte_integer(&mut self) -> Result<i32, std::io::Error> {
        use byteorder::ReadBytesExt;

        let mut multiplier = 1;
        let mut value = 0;
        loop {
            let encoded_byte = self.cursor.read_u8()?;
            value += (encoded_byte & 127) as i32 * multiplier;
            if (encoded_byte & 128) == 0 {
                break;
            }
            multiplier *= 128;
        }
        Ok(value)
    }

    fn convert_error(err: std::string::FromUtf8Error) -> std::io::Error {
        std::io::Error::new(std::io::ErrorKind::InvalidData, err)
    }

    fn parse_name(&mut self) -> Result<String, std::io::Error> {
        use std::io::Read;

        let name_len = self.parse_variable_byte_integer()? as usize;
        let mut name = vec![0; name_len - 1];

        self.cursor.read_exact(&mut name).unwrap();
        self.cursor.set_position(self.cursor.position() + 1);
        let result = String::from_utf8(name).map_err(MultiBlockCursor::convert_error)?;
        Ok(result)
    }

    fn get_str(&mut self) -> Result<String, std::io::Error> {
        use std::io::Read;

        use byteorder::ReadBytesExt;

        let len = self.cursor.read_u32::<byteorder::LittleEndian>()?;
        let mut str = vec![0; len as usize];

        self.cursor.read_exact(&mut str).unwrap();
        let result = String::from_utf8(str).map_err(MultiBlockCursor::convert_error)?;
        Ok(result)
    }

    fn parse_schema(&mut self) -> Result<String, std::io::Error> {
        use std::io::Read;

        use byteorder::ReadBytesExt;
        let _taos_type = self.cursor.read_u8()?;
        self.cursor.read_u8()?; // skip flag
        self.parse_zigzag_variable_byte_integer()?; // skip field len
        self.parse_zigzag_variable_byte_integer()?; // skip colid

        let name_len = self.parse_variable_byte_integer()? as usize;
        let mut name = vec![0; name_len - 1];
        self.cursor.read_exact(&mut name).unwrap();
        self.cursor.set_position(self.cursor.position() + 1);

        let field_name = String::from_utf8(name).map_err(MultiBlockCursor::convert_error)?;
        Ok(field_name)
    }
}

#[cfg(test)]
mod tests;

mod inline;
mod parsing;
#[cfg(test)]
mod v2_tests;
