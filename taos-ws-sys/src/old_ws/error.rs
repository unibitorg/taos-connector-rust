use super::*;

impl WsError {
    pub(super) fn new(code: Code, message: &str) -> Self {
        Self {
            code,
            message: CString::new(message).unwrap(),
            source: None,
        }
    }

    pub fn from_err(err: Box<dyn std::error::Error + 'static>) -> Self {
        Self {
            code: Code::FAILED,
            message: CString::new(err.to_string()).unwrap(),
            source: Some(err),
        }
    }
}
impl<T> Drop for WsMaybeError<T> {
    fn drop(&mut self) {
        if !self.data.is_null() {
            tracing::trace!("dropping obj {}", self.type_id);
            let _ = unsafe { Box::from_raw(self.data) };
        }
    }
}

impl<T> WsMaybeError<T> {
    pub fn errno(&self) -> Option<i32> {
        self.error.as_ref().map(|s| s.code.into())
    }

    pub fn errstr(&self) -> Option<*const c_char> {
        self.error.as_ref().map(|s| s.message.as_ptr())
    }

    pub fn safe_deref(&self) -> Option<&T> {
        unsafe { self.data.as_ref() }
    }

    #[allow(clippy::mut_from_ref)]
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
            message: CString::new(format!("{e}")).unwrap(),
            source: Some(Box::new(e)),
        }
    }
}

impl From<FromUtf8Error> for WsError {
    fn from(e: FromUtf8Error) -> Self {
        Self {
            code: Code::FAILED,
            message: CString::new(format!("{e}")).unwrap(),
            source: Some(Box::new(e)),
        }
    }
}

impl From<SmlDataBuilderError> for WsError {
    fn from(e: SmlDataBuilderError) -> Self {
        Self {
            code: Code::FAILED,
            message: CString::new(format!("{e}")).unwrap(),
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
