//! `TAOS_MULTI_BIND`-compatible parameter columns.

use std::ffi::c_void;
use std::os::raw::{c_char, c_int};

use taos_query::common::{Timestamp, Ty, Value};

#[derive(Debug)]
#[repr(transparent)]
#[allow(non_camel_case_types)]
pub struct WS_BIND(TaosMultiBind);

#[repr(C)]
#[derive(Debug, Clone)]
pub struct TaosMultiBind {
    pub buffer_type: c_int,
    pub buffer: *const c_void,
    pub buffer_length: usize,
    pub length: *const i32,
    pub is_null: *const c_char,
    pub num: c_int,
}

#[allow(non_camel_case_types)]
pub type WS_MULTI_BIND = TaosMultiBind;

impl TaosMultiBind {
    pub fn new(ty: Ty) -> Self {
        Self {
            buffer_type: ty as _,
            buffer: std::ptr::null_mut(),
            buffer_length: 0,
            length: std::ptr::null_mut(),
            is_null: std::ptr::null_mut(),
            num: 1,
        }
    }

    pub fn ty(&self) -> Ty {
        self.buffer_type.into()
    }

    pub fn first_to_json(&self) -> serde_json::Value {
        self.to_json().as_array().unwrap().first().unwrap().clone()
    }
    pub fn to_tag_value(&self) -> Value {
        if !self.is_null.is_null() && unsafe { self.is_null.read() != 0 } {
            return Value::Null(self.ty());
        }
        match Ty::from(self.buffer_type) {
            Ty::Null => Value::Null(self.ty()),
            Ty::Bool => unsafe { Value::Bool(*(self.buffer as *const bool)) },
            Ty::TinyInt => unsafe { Value::TinyInt(*(self.buffer as *const i8)) },
            Ty::SmallInt => unsafe { Value::SmallInt(*(self.buffer as *const i16)) },
            Ty::Int => unsafe { Value::Int(*(self.buffer as *const i32)) },
            Ty::BigInt => unsafe { Value::BigInt(*(self.buffer as *const _)) },
            Ty::UTinyInt => unsafe { Value::UTinyInt(*(self.buffer as *const _)) },
            Ty::USmallInt => unsafe { Value::USmallInt(*(self.buffer as *const _)) },
            Ty::UInt => unsafe { Value::UInt(*(self.buffer as *const _)) },
            Ty::UBigInt => unsafe { Value::UBigInt(*(self.buffer as *const _)) },
            Ty::Float => unsafe { Value::Float(*(self.buffer as *const _)) },
            Ty::Double => unsafe { Value::Double(*(self.buffer as *const _)) },
            Ty::Timestamp => unsafe {
                Value::Timestamp(Timestamp::Milliseconds(*(self.buffer as *const _)))
            },
            Ty::VarChar => unsafe {
                assert!(!self.length.is_null());
                assert!(!self.buffer.is_null());
                let slice =
                    std::slice::from_raw_parts(self.buffer as _, self.length.read() as usize);
                let v = std::str::from_utf8_unchecked(slice);
                Value::VarChar(v.to_string())
            },
            Ty::NChar => unsafe {
                assert!(!self.length.is_null());
                assert!(!self.buffer.is_null());
                let slice =
                    std::slice::from_raw_parts(self.buffer as _, self.length.read() as usize);
                let v = std::str::from_utf8_unchecked(slice);
                Value::NChar(v.to_string())
            },
            Ty::Json => unsafe {
                assert!(!self.length.is_null());
                assert!(!self.buffer.is_null());
                let slice =
                    std::slice::from_raw_parts(self.buffer as _, self.length.read() as usize);
                // let v = std::str::from_utf8_unchecked(slice);
                Value::Json(serde_json::from_slice(slice).unwrap())
            },
            _ => todo!(),
        }
    }

    pub fn to_json(&self) -> serde_json::Value {
        use serde_json::json;
        use serde_json::Value;
        assert!(self.num > 0, "invalid bind value");
        let len = self.num as usize;

        macro_rules! _nulls {
            () => {
                json!(std::iter::repeat(Value::Null).take(len).collect::<Vec<_>>())
            };
        }
        if self.buffer.is_null() {
            return _nulls!();
        }

        macro_rules! _impl_primitive {
            ($t:ty) => {{
                let slice = std::slice::from_raw_parts(self.buffer as *const $t, len);
                match self.is_null.is_null() {
                    true => json!(slice),
                    false => {
                        let nulls = std::slice::from_raw_parts(self.is_null as *const bool, len);
                        let column: Vec<_> = slice
                            .iter()
                            .zip(nulls)
                            .map(
                                |(value, is_null)| {
                                    if *is_null {
                                        None
                                    } else {
                                        Some(*value)
                                    }
                                },
                            )
                            .collect();
                        json!(column)
                    }
                }
            }};
        }

        unsafe {
            match Ty::from(self.buffer_type) {
                Ty::Null => _nulls!(),
                Ty::Bool => _impl_primitive!(bool),
                Ty::TinyInt => _impl_primitive!(i8),
                Ty::SmallInt => _impl_primitive!(i16),
                Ty::Int => _impl_primitive!(i32),
                Ty::BigInt => _impl_primitive!(i64),
                Ty::Float => _impl_primitive!(f32),
                Ty::Double => _impl_primitive!(f64),
                Ty::VarChar => {
                    let len = self.num as usize;
                    if self.is_null.is_null() {
                        let column = (0..len)
                            .map(|i| {
                                let ptr = (self.buffer as *const u8)
                                    .offset(self.buffer_length as isize * i as isize);
                                let len = *self.length.add(i) as usize;
                                let bytes = std::slice::from_raw_parts(ptr, len);
                                std::str::from_utf8_unchecked(bytes)
                            })
                            .collect::<Vec<_>>();
                        return json!(column);
                    }
                    let nulls = std::slice::from_raw_parts(self.is_null as *const bool, len);
                    let column = (0..len)
                        .zip(nulls)
                        .map(|(i, is_null)| {
                            if *is_null {
                                None
                            } else {
                                let ptr = (self.buffer as *const u8)
                                    .offset(self.buffer_length as isize * i as isize);
                                let len = *self.length.add(i) as usize;
                                let bytes = std::slice::from_raw_parts(ptr, len);
                                Some(std::str::from_utf8_unchecked(bytes))
                                // Some(bytes.escape_ascii().to_string())
                            }
                        })
                        .collect::<Vec<_>>();
                    json!(column)
                }
                Ty::Timestamp => _impl_primitive!(i64),
                Ty::NChar => {
                    let len = self.num as usize;
                    if self.is_null.is_null() {
                        let column = (0..len)
                            .map(|i| {
                                let ptr = (self.buffer as *const u8)
                                    .offset(self.buffer_length as isize * i as isize);
                                let len = *self.length.add(i) as usize;
                                let bytes = std::slice::from_raw_parts(ptr, len);
                                std::str::from_utf8_unchecked(bytes)
                            })
                            .collect::<Vec<_>>();
                        return json!(column);
                    }
                    let nulls = std::slice::from_raw_parts(self.is_null as *const bool, len);
                    let column = (0..len)
                        .zip(nulls)
                        .map(|(i, is_null)| {
                            if *is_null {
                                None
                            } else {
                                let ptr = (self.buffer as *const u8)
                                    .offset(self.buffer_length as isize * i as isize);
                                let len = *self.length.add(i) as usize;
                                let bytes = std::slice::from_raw_parts(ptr, len);
                                Some(std::str::from_utf8_unchecked(bytes))
                            }
                        })
                        .collect::<Vec<_>>();
                    json!(column)
                }
                Ty::UTinyInt => _impl_primitive!(u8),
                Ty::USmallInt => _impl_primitive!(u16),
                Ty::UInt => _impl_primitive!(u32),
                Ty::UBigInt => _impl_primitive!(u64),
                Ty::Json => {
                    let len = self.num as usize;
                    if self.is_null.is_null() {
                        let column = (0..len)
                            .map(|i| {
                                let ptr = (self.buffer as *const u8)
                                    .offset(self.buffer_length as isize * i as isize);
                                let len = *self.length.add(i) as usize;
                                let bytes = std::slice::from_raw_parts(ptr, len);
                                std::str::from_utf8_unchecked(bytes)
                                // serde_json::from_slice::<serde_json::Value>(bytes)
                                //     .expect("input should be valid json format")
                            })
                            .collect::<Vec<_>>();
                        return json!(column);
                    }
                    let nulls = std::slice::from_raw_parts(self.is_null as *const bool, len);
                    let column = (0..len)
                        .zip(nulls)
                        .map(|(i, is_null)| {
                            if *is_null {
                                None
                            } else {
                                let ptr = (self.buffer as *const u8)
                                    .offset(self.buffer_length as isize * i as isize);
                                let len = *self.length.add(i) as usize;
                                let bytes = std::slice::from_raw_parts(ptr, len);
                                Some(serde_json::from_slice::<serde_json::Value>(bytes).unwrap())
                            }
                        })
                        .collect::<Vec<_>>();
                    json!(column)
                }
                Ty::VarBinary => todo!(),
                Ty::Decimal => todo!(),
                Ty::Blob => todo!(),
                Ty::MediumBlob => todo!(),
                _ => todo!(),
            }
        }
        // serde_json::json!([1, 2])
    }
}

#[cfg(test)]
impl TaosMultiBind {
    // pub(crate) fn nulls(n: usize) -> Self {
    //     TaosMultiBind {
    //         buffer_type: Ty::Null as _,
    //         buffer: std::ptr::null_mut(),
    //         buffer_length: 0,
    //         length: n as _,
    //         is_null: std::ptr::null_mut(),
    //         num: n as _,
    //     }
    // }
    pub(crate) fn from_primitives<T: taos_query::common::itypes::IValue>(
        nulls: Vec<bool>,
        values: &[T],
    ) -> Self {
        TaosMultiBind {
            buffer_type: T::TY as _,
            buffer: values.as_ptr() as _,
            buffer_length: std::mem::size_of::<T>(),
            length: values.len() as _,
            is_null: std::mem::ManuallyDrop::new(nulls).as_ptr() as _,
            num: values.len() as _,
        }
    }
    pub(crate) fn from_raw_timestamps(nulls: Vec<bool>, values: &[i64]) -> Self {
        TaosMultiBind {
            buffer_type: Ty::Timestamp as _,
            buffer: values.as_ptr() as _,
            buffer_length: std::mem::size_of::<i64>(),
            length: values.len() as _,
            is_null: std::mem::ManuallyDrop::new(nulls).as_ptr() as _,
            num: values.len() as _,
        }
    }

    pub(crate) fn from_binary_vec(values: &[Option<impl AsRef<[u8]>>]) -> Self {
        let mut buffer_length = 0;
        let num = values.len();
        let mut nulls = std::mem::ManuallyDrop::new(Vec::with_capacity(num));
        nulls.resize(num, false);
        let mut length: std::mem::ManuallyDrop<Vec<i32>> =
            std::mem::ManuallyDrop::new(Vec::with_capacity(num));
        // unsafe { length.set_len(num) };
        for (i, v) in values.iter().enumerate() {
            if let Some(v) = v {
                let v = v.as_ref();
                // length[i] = v.len() as _;
                length.push(v.len() as _);
                if v.len() > buffer_length {
                    buffer_length = v.len();
                }
            } else {
                length.push(-1);
                nulls[i] = true;
            }
        }
        let buffer_size = buffer_length * values.len();
        let mut buffer: std::mem::ManuallyDrop<Vec<u8>> =
            std::mem::ManuallyDrop::new(Vec::with_capacity(buffer_size));
        unsafe { buffer.set_len(buffer_size) };
        buffer.fill(0);
        for (i, v) in values.iter().enumerate() {
            if let Some(v) = v {
                let v = v.as_ref();
                unsafe {
                    let dst = buffer.as_mut_ptr().add(buffer_length * i);
                    std::intrinsics::copy_nonoverlapping(v.as_ptr(), dst, v.len());
                }
            }
        }
        TaosMultiBind {
            buffer_type: Ty::VarChar as _,
            buffer: buffer.as_ptr() as _,
            buffer_length,
            length: length.as_ptr() as _,
            is_null: nulls.as_ptr() as _,
            num: num as _,
        }
    }
    pub(crate) fn from_string_vec(values: &[Option<impl AsRef<str>>]) -> Self {
        let values: Vec<_> = values
            .iter()
            .map(|f| f.as_ref().map(|s| s.as_ref().as_bytes()))
            .collect();
        let mut s = Self::from_binary_vec(&values);
        s.buffer_type = Ty::NChar as _;
        s
    }
    // pub(crate) fn from_json(values: &[Option<impl AsRef<str>>]) -> Self {
    //     let values: Vec<_> = values
    //         .iter()
    //         .map(|f| f.as_ref().map(|s| s.as_ref().as_bytes()))
    //         .collect();
    //     let mut s = Self::from_binary_vec(&values);
    //     s.buffer_type = Ty::Json as _;
    //     s
    // }

    // pub(crate) fn buffer(&self) -> *const c_void {
    //     self.buffer
    // }
}

impl Drop for TaosMultiBind {
    fn drop(&mut self) {
        unsafe { Vec::from_raw_parts(self.is_null as *mut i8, self.num as _, self.num as _) };
    }
}
