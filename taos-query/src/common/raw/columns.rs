use super::views::ColumnView;
use crate::common::BorrowedValue;

/// Columnar core of a raw block: the column views together with the row count and field names
/// that are required to address a value.
///
/// Row iterators depend on this type only, so they know nothing about block layout, wire bytes or
/// TMQ metadata, which stay private to [RawBlock](super::RawBlock).
pub(crate) struct BlockColumns {
    nrows: usize,
    names: Vec<String>,
    views: Vec<ColumnView>,
}

impl BlockColumns {
    pub(super) fn new(nrows: usize, names: Vec<String>, views: Vec<ColumnView>) -> Self {
        Self {
            nrows,
            names,
            views,
        }
    }

    #[inline]
    pub(super) fn set_names(&mut self, names: Vec<String>) {
        self.names = names;
    }

    #[inline]
    pub(super) fn nrows(&self) -> usize {
        self.nrows
    }

    #[inline]
    pub(super) fn ncols(&self) -> usize {
        self.views.len()
    }

    #[inline]
    pub(super) fn names(&self) -> &[String] {
        &self.names
    }

    #[inline]
    pub(super) fn views(&self) -> &[ColumnView] {
        &self.views
    }

    /// # Safety
    ///
    /// `col` must be less than `ncols()`.
    #[inline]
    pub(super) unsafe fn view_unchecked(&self, col: usize) -> &ColumnView {
        self.views.get_unchecked(col)
    }

    /// # Safety
    ///
    /// `row` and `col` must not exceed the limit of the block.
    #[inline]
    pub(super) unsafe fn get_ref_unchecked(&self, row: usize, col: usize) -> BorrowedValue {
        self.view_unchecked(col).get_ref_unchecked(row)
    }
}

impl std::fmt::Debug for BlockColumns {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Raw")
            .field("rows", &self.nrows)
            .field("fields", &self.names)
            .field("columns", &self.views)
            .finish()
    }
}
