//! Views of variable-length columns: an offset table followed by inlined payloads.

mod geometry_view;
mod json_view;
mod n_char_view;
mod var_char_view;
mod varbinary_view;

pub use geometry_view::GeometryView;
pub use json_view::JsonView;
pub use n_char_view::NCharView;
pub use var_char_view::VarCharView;
pub use varbinary_view::VarBinaryView;
