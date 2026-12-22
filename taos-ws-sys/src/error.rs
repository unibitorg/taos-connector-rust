//! Errors carried across the C ABI, and the result wrapper that owns them.

use std::{
    ffi::{CStr, CString},
    fmt::Display,
    os::raw::c_char,
    str::Utf8Error,
};

use taos_error::Code;
use taos_query::{prelude::RawError, DsnError};
use taos_ws::query::{asyn::WS_ERROR_NO, Error};

#[derive(Debug)]
pub struct WsError {
    code: Code,
    message: CString,
    source: Option<Box<dyn std::error::Error + 'static>>,
}

impl WsError {
    pub fn from_err(err: Box<dyn std::error::Error + 'static>) -> Self {
        Self {
            code: Code::FAILED,
            message: CString::new(err.to_string()).unwrap(),
            source: Some(err),
        }
    }
}

#[derive(Debug)]
pub struct WsMaybeError<T> {
    error: Option<WsError>,
    data: *mut T,
    type_id: &'static str,
}

impl<T> Drop for WsMaybeError<T> {
    fn drop(&mut self) {
        if !self.data.is_null() {
            log::trace!("dropping obj {}", self.type_id);
            // let _ = unsafe { self.data.read() };
            let _ = unsafe { Box::from_raw(self.data) };
        }
    }
}

impl<T> WsMaybeError<T> {
    pub fn errno(&self) -> Option<i32> {
        self.error.as_ref().map(|s| s.code().into())
    }

    pub fn errstr(&self) -> Option<*const c_char> {
        self.error.as_ref().map(|s| s.message().as_ptr())
    }

    /// Attach the error of a failed follow-up call, so that `ws_errno`/`ws_errstr` report it.
    pub(crate) fn set_error(&mut self, error: WsError) {
        self.error = Some(error);
    }

    pub fn safe_deref(&self) -> Option<&T> {
        unsafe { self.data.as_ref() }
    }

    pub fn safe_deref_mut(&self) -> Option<&mut T> {
        unsafe { self.data.as_mut() }
    }
}

impl<T: 'static> From<T> for WsMaybeError<T> {
    fn from(value: T) -> Self {
        Self {
            error: None,
            data: Box::into_raw(Box::new(value)),
            type_id: std::any::type_name::<T>(),
        }
    }
}

impl<T: 'static> From<Box<T>> for WsMaybeError<T> {
    fn from(value: Box<T>) -> Self {
        Self {
            error: None,
            data: Box::into_raw(value),
            type_id: std::any::type_name::<T>(),
        }
    }
}

impl<T: 'static, E> From<Result<T, E>> for WsMaybeError<T>
where
    E: Into<WsError>,
{
    fn from(value: Result<T, E>) -> Self {
        match value {
            Ok(value) => Self {
                error: None,
                data: Box::into_raw(Box::new(value)),
                type_id: std::any::type_name::<T>(),
            },
            Err(err) => Self {
                error: Some(err.into()),
                data: std::ptr::null_mut(),
                type_id: std::any::type_name::<T>(),
            },
        }
    }
}

impl<T: 'static, E> From<Result<Box<T>, E>> for WsMaybeError<T>
where
    E: Into<WsError>,
{
    fn from(value: Result<Box<T>, E>) -> Self {
        match value {
            Ok(value) => Self {
                error: None,
                data: Box::into_raw(value),
                type_id: std::any::type_name::<T>(),
            },
            Err(err) => Self {
                error: Some(err.into()),
                data: std::ptr::null_mut(),
                type_id: std::any::type_name::<T>(),
            },
        }
    }
}

pub type WsResult<T> = Result<T, WsError>;

impl WsError {
    pub(crate) fn code(&self) -> Code {
        self.code
    }

    /// NUL-terminated message, valid for as long as the error itself.
    pub(crate) fn message(&self) -> &CStr {
        &self.message
    }

    pub(crate) fn new(code: Code, message: &str) -> Self {
        Self {
            code,
            message: CString::new(message).unwrap(),
            source: None,
        }
    }
}

impl Display for WsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{:#06X}] {}", self.code, self.message.to_str().unwrap())
    }
}

impl std::error::Error for WsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source.as_ref().map(|e| e.as_ref())
    }
}

impl From<Utf8Error> for WsError {
    fn from(e: Utf8Error) -> Self {
        Self {
            code: Code::FAILED,
            message: CString::new(format!("{}", e)).unwrap(),
            source: Some(Box::new(e)),
        }
    }
}

impl From<Error> for WsError {
    fn from(e: Error) -> Self {
        Self {
            code: e.errno(),
            message: CString::new(e.errstr()).unwrap(),
            source: None,
        }
    }
}

impl From<&WsError> for WsError {
    fn from(e: &WsError) -> Self {
        Self {
            code: e.code,
            message: e.message.clone(),
            source: None,
        }
    }
}

impl From<taos_ws::Error> for WsError {
    fn from(e: taos_ws::Error) -> Self {
        Self {
            code: e.errno(),
            message: CString::new(e.errstr()).unwrap(),
            source: None,
        }
    }
}

impl From<RawError> for WsError {
    fn from(e: RawError) -> Self {
        Self {
            code: e.code(),
            message: CString::new(e.to_string()).unwrap(),
            source: None,
        }
    }
}

impl From<DsnError> for WsError {
    fn from(e: DsnError) -> Self {
        Self {
            code: WS_ERROR_NO::DSN_ERROR.as_code(),
            message: CString::new(e.to_string()).unwrap(),
            source: None,
        }
    }
}
