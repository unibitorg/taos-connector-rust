//! C-compatible field descriptors.

use std::{ffi::CStr, fmt::Debug, os::raw::c_char};

use taos_query::common::{Field, Ty};

/// Only useful for developers who use along with TDengine 2.x `TAOS_FIELD` struct.
/// It means that the struct has the same memory layout with the `TAOS_FIELD` struct
/// in taos.h of TDengine 2.x
#[repr(C)]
#[derive(Copy, Clone, Debug)]
pub struct WS_FIELD_V2 {
    pub name: [c_char; 65usize],
    pub r#type: u8,
    pub bytes: u16,
}

impl WS_FIELD_V2 {
    pub fn name(&self) -> &CStr {
        unsafe { CStr::from_ptr(self.name.as_ptr() as _) }
    }
    pub fn r#type(&self) -> Ty {
        self.r#type.into()
    }

    pub fn bytes(&self) -> u32 {
        self.bytes as _
    }
}

impl From<&Field> for WS_FIELD_V2 {
    fn from(field: &Field) -> Self {
        let f_name = field.name();
        let mut name = [0 as c_char; 65usize];
        unsafe {
            std::ptr::copy_nonoverlapping(f_name.as_ptr(), name.as_mut_ptr() as _, f_name.len())
        };
        Self {
            name,
            r#type: field.ty() as u8,
            bytes: field.bytes() as _,
        }
    }
}

/// Field struct that has v3-compatible memory layout, which is recommended.
#[repr(C)]
#[derive(Copy, Clone)]
pub struct WS_FIELD {
    pub name: [c_char; 65usize],
    pub r#type: u8,
    pub bytes: u32,
}

impl WS_FIELD {
    pub fn name(&self) -> &CStr {
        unsafe { CStr::from_ptr(self.name.as_ptr() as _) }
    }
    pub fn r#type(&self) -> Ty {
        self.r#type.into()
    }

    pub fn bytes(&self) -> u32 {
        self.bytes as _
    }
}

impl Debug for WS_FIELD {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WS_FIELD")
            .field("name", &self.name())
            .field("type", &self.r#type)
            .field("bytes", &self.bytes)
            .finish()
    }
}

impl From<&Field> for WS_FIELD {
    fn from(field: &Field) -> Self {
        let f_name = field.name();
        let mut name = [0 as c_char; 65usize];
        unsafe {
            std::ptr::copy_nonoverlapping(f_name.as_ptr(), name.as_mut_ptr() as _, f_name.len())
        };
        Self {
            name,
            r#type: field.ty() as u8,
            bytes: field.bytes(),
        }
    }
}
