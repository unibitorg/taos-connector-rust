use futures::TryStreamExt;
use serde::Deserialize;
use taos_query::common::{ColumnView, Ty, Value};
use taos_query::stmt2::Stmt2BindParam;
use taos_query::{AsyncFetchable, AsyncQueryable, AsyncTBuilder};

use crate::stmt2::Stmt2;
use crate::TaosBuilder;

#[cfg(feature = "test-new-feat")]
fn push_tag<T, F>(tag: &mut Vec<Value>, v: Option<T>, ty: Ty, f: F)
where
    F: FnOnce(T) -> Value,
{
    match v {
        Some(x) => tag.push(f(x)),
        None => tag.push(Value::Null(ty)),
    }
}

mod column_types;
mod execution;
mod table_types;
