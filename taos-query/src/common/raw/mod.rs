#![allow(clippy::size_of_in_element_count)]
#![allow(clippy::type_complexity)]

use crate::common::{BorrowedValue, Field, Precision, Ty, Value};

use bytes::Bytes;
use itertools::Itertools;
use rayon::prelude::*;

use serde::Deserialize;

use std::{
    cell::{Cell, RefCell},
    ffi::c_void,
    fmt::Debug,
    fmt::Display,
    ops::Deref,
    ptr::NonNull,
    rc::Rc,
};

pub mod layout;
pub mod meta;

mod columns;
mod data;
mod inline;
mod parse;
mod sml;

use layout::Layout;

#[allow(clippy::missing_safety_doc)]
#[allow(clippy::should_implement_trait)]
pub mod views;

pub use views::ColumnView;

use views::*;

pub use data::*;
pub use meta::*;
pub use sml::*;

use columns::BlockColumns;

mod de;
mod rows;
pub use rows::*;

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
// #[derive(Debug)]
pub struct RawBlock {
    /// Layout is auto detected.
    layout: Rc<RefCell<Layout>>,
    /// Raw bytes version, may be v2 or v3.
    version: Version,
    /// Data is required, which could be v2 websocket block or a v3 raw block.
    data: Cell<Bytes>,
    /// Number of columns (or fields) in current data block.
    cols: usize,
    /// Timestamp precision in current data block.
    precision: Precision,
    /// Database name, if is tmq message.
    database: Option<String>,
    /// Table name of current data block.
    table: Option<String>,
    /// Group id in current data block, it always be 0 in v2 block, and be meaningful in v3.
    group_id: u64,
    /// Column schemas of current data block, contains only data type and the length defined in `create table`.
    schemas: Schemas,
    /// Data lengths collection for all columns.
    lengths: Lengths,
    /// Column views, field names and row count: everything needed to address values.
    columns: BlockColumns,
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
            .field("rows", &self.nrows())
            .field("cols", &self.cols)
            .field("precision", &self.precision)
            .field("table", &self.table)
            .field("fields", &self.field_names())
            // .field("raw_fields", &self.raw_fields)
            .field("group_id", &self.group_id)
            .field("schemas", &self.schemas)
            .field("lengths", &self.lengths)
            .field("columns", &self.column_views())
            .finish()
    }
}

impl RawBlock {
    pub fn from_views(views: &[ColumnView], precision: Precision) -> Self {
        Self::parse_from_raw_block(views_to_raw_block(views), precision)
    }

    /// Set table name of the block
    pub fn with_database_name(&mut self, name: impl Into<String>) -> &mut Self {
        self.database = Some(name.into());
        self
    }
    /// Set table name of the block
    pub fn with_table_name(&mut self, name: impl Into<String>) -> &mut Self {
        self.table = Some(name.into());
        self.layout.borrow_mut().with_table_name();

        self
    }

    /// Set field names of the block
    pub fn with_field_names<S: Display, I: IntoIterator<Item = S>>(
        &mut self,
        names: I,
    ) -> &mut Self {
        self.columns
            .set_names(names.into_iter().map(|name| name.to_string()).collect());
        self.layout.borrow_mut().with_field_names();
        self
    }

    fn with_layout(mut self, layout: Layout) -> Self {
        self.layout = Rc::new(RefCell::new(layout));
        self
    }

    /// Number of columns
    #[inline]
    pub fn ncols(&self) -> usize {
        self.columns.ncols()
    }

    /// Number of rows
    #[inline]
    pub fn nrows(&self) -> usize {
        self.columns.nrows()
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

    // todo: db name?
    #[inline]
    pub fn tmq_db_name(&self) -> Option<&str> {
        self.database.as_deref()
    }

    #[inline]
    pub fn schemas(&self) -> &[ColSchema] {
        &self.schemas
    }

    /// Get field names.
    pub fn field_names(&self) -> &[String] {
        self.columns.names()
    }

    /// Data view in columns.
    #[inline]
    pub fn columns(&self) -> std::slice::Iter<ColumnView> {
        self.columns.views().iter()
    }

    pub fn column_views(&self) -> &[ColumnView] {
        self.columns.views()
    }

    /// Data view in rows.
    #[inline]
    pub fn rows<'a>(&self) -> RowsIter<'a> {
        RowsIter::new(NonNull::from(&self.columns))
    }

    #[inline]
    pub fn into_rows<'a>(self) -> IntoRowsIter<'a>
    where
        Self: 'a,
    {
        IntoRowsIter::new(self.columns)
    }

    #[inline]
    pub fn deserialize<'de, 'a: 'de, T>(
        &'a self,
    ) -> std::iter::Map<rows::RowsIter<'_>, fn(RowView<'a>) -> Result<T, DeError>>
    where
        T: Deserialize<'de>,
    {
        self.rows().map(|mut row| T::deserialize(&mut row))
    }

    pub fn as_raw_bytes(&self) -> &[u8] {
        if self.layout.borrow().schema_changed() {
            let bytes = views_to_raw_block(self.columns.views());
            let bytes = bytes.into();
            self.data.replace(bytes);
            self.layout.borrow_mut().set_schema_changed(false);
            unsafe { &*self.data.as_ptr() }
        } else {
            unsafe { &(*self.data.as_ptr()) }
        }
    }

    pub fn is_null(&self, row: usize, col: usize) -> bool {
        if row >= self.nrows() || col >= self.ncols() {
            return true;
        }
        unsafe { self.columns.view_unchecked(col).is_null_unchecked(row) }
    }

    #[inline]
    /// Get one value at `(row, col)` of the block.
    ///
    /// # Safety
    ///
    /// `(row, col)` should not exceed the block limit.
    pub unsafe fn get_raw_value_unchecked(
        &self,
        row: usize,
        col: usize,
    ) -> (Ty, u32, *const c_void) {
        let view = self.columns.view_unchecked(col);
        view.get_raw_value_unchecked(row)
    }

    pub fn get_ref(&self, row: usize, col: usize) -> Option<BorrowedValue> {
        if row >= self.nrows() || col >= self.ncols() {
            return None;
        }
        Some(unsafe { self.get_ref_unchecked(row, col) })
    }

    #[inline]
    /// Get one value at `(row, col)` of the block.
    ///
    /// # Safety
    ///
    /// Ensure that `row` and `col` not exceed the limit of the block.
    pub unsafe fn get_ref_unchecked(&self, row: usize, col: usize) -> BorrowedValue {
        self.columns.get_ref_unchecked(row, col)
    }

    // unsafe fn get_col_unchecked(&self, col: usize) -> &ColumnView {
    //     self.columns.get_unchecked(col)
    // }

    pub fn to_values(&self) -> Vec<Vec<Value>> {
        self.rows().map(|row| row.into_values()).collect_vec()
    }

    pub fn write<W: std::io::Write>(&self, _wtr: W) -> std::io::Result<usize> {
        todo!()
    }

    fn layout(&self) -> Layout {
        Layout::from_bits(self.layout.borrow().as_inner()).unwrap()
    }

    pub fn fields(&self) -> Vec<Field> {
        self.schemas()
            .iter()
            .zip(self.field_names())
            .map(|(schema, name)| Field::new(name, schema.ty, schema.len))
            .collect_vec()
    }

    pub fn pretty_format(&self) -> PrettyBlock {
        PrettyBlock::new(self)
    }

    // pub fn fields_iter(&self) -> impl Iterator<Item = Field> + '_ {
    //     self.schemas()
    //         .iter()
    //         .zip(self.field_names())
    //         .map(|(schema, name)| Field::new(name, schema.ty, schema.len))
    // }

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
            .map(|view| view.cast_precision(precision).to_owned())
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

impl<'a> Deref for PrettyBlock<'a> {
    type Target = RawBlock;
    fn deref(&self) -> &Self::Target {
        self.raw
    }
}

impl<'a> Display for PrettyBlock<'a> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use prettytable::{Row, Table};
        let mut table = Table::new();
        writeln!(
            f,
            "Table view with {} rows, {} columns, table name \"{}\"",
            self.nrows(),
            self.ncols(),
            self.table_name().unwrap_or_default(),
        )?;
        table.set_titles(Row::from_iter(self.field_names()));
        let nrows = self.nrows();
        const MAX_DISPLAY_ROWS: usize = 10;
        let mut rows_iter = self.raw.rows();
        if f.alternate() {
            for row in rows_iter {
                table.add_row(Row::from_iter(
                    row.map(|s| s.1.to_string().unwrap_or_default()),
                ));
            }
        } else if nrows > 2 * MAX_DISPLAY_ROWS {
            for row in (&mut rows_iter).take(MAX_DISPLAY_ROWS) {
                table.add_row(Row::from_iter(
                    row.map(|s| s.1.to_string().unwrap_or_default()),
                ));
            }
            table.add_row(Row::from_iter(std::iter::repeat("...").take(self.ncols())));
            for row in rows_iter.skip(nrows - 2 * MAX_DISPLAY_ROWS) {
                table.add_row(Row::from_iter(
                    row.map(|s| s.1.to_string().unwrap_or_default()),
                ));
            }
        } else {
            for row in rows_iter {
                table.add_row(Row::from_iter(
                    row.map(|s| s.1.to_string().unwrap_or_default()),
                ));
            }
        }

        f.write_fmt(format_args!("{}", table))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
