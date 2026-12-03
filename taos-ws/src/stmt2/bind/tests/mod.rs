use bytes::Bytes;
use taos_query::common::{ColumnView, Timestamp, Ty, Value};

use super::{bind_params_to_bytes, Stmt2BindParam};
use crate::query::messages::BindType;
use crate::stmt2::Stmt2Field;

mod columns;
mod table_names;
mod table_tags;
mod table_tags_columns;
mod tags;
mod validation;
