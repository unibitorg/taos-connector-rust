use std::ffi::CString;
use std::ptr;
use std::sync::Arc;

use futures::future::try_join_all;
use rand::Rng;
use taos_query::util::ws_proxy::{InterceptFn, ProxyAction, WsProxy};
use tokio_tungstenite::tungstenite::Message;

use super::*;
use crate::ws::{query::*, taos_connect};
use crate::ws::{taos_close, test_connect, test_exec, test_exec_many};

macro_rules! new_bind {
    ($ty:expr, $buffer:ident, $length:ident, $is_null:ident) => {
        TAOS_STMT2_BIND {
            buffer_type: $ty as _,
            buffer: $buffer.as_mut_ptr() as _,
            length: $length.as_mut_ptr(),
            is_null: $is_null.as_mut_ptr(),
            num: $is_null.len() as _,
        }
    };
}

macro_rules! new_bind_without_is_null {
    ($ty:expr, $buffer:ident, $length:ident) => {
        TAOS_STMT2_BIND {
            buffer_type: $ty as _,
            buffer: $buffer.as_mut_ptr() as _,
            length: $length.as_mut_ptr(),
            is_null: ptr::null_mut(),
            num: $length.len() as _,
        }
    };
}

static STMT2_COLUMN_BIND_CALLBACK_CODE: std::sync::atomic::AtomicI32 =
    std::sync::atomic::AtomicI32::new(0);

extern "C" fn capture_column_bind_code(_param: *mut c_void, res: *mut TAOS_RES, code: c_int) {
    assert!(res.is_null());
    STMT2_COLUMN_BIND_CALLBACK_CODE.store(code, std::sync::atomic::Ordering::SeqCst);
}

mod binding;
mod blob;
mod column_binding;
mod concurrency;
mod decimal;
mod encoding;
mod execution;
mod fields;
