//! Owned native topic list.

use std::ffi::CStr;
use std::os::raw::c_char;

use taos_query::prelude::RawResult;

use crate::{into_c_str::IntoCStr, raw::TmqListApi, types::tmq_list_t};

#[derive(Debug)]
pub(crate) struct Topics {
    api: TmqListApi,
    ptr: *mut tmq_list_t,
}

impl Topics {
    pub(super) fn as_ptr(&self) -> *mut tmq_list_t {
        self.ptr
    }

    pub(crate) fn new(api: TmqListApi) -> Self {
        Self {
            api,
            ptr: unsafe { api.new() },
        }
    }

    // pub(crate) fn append<'a>(&mut self, c_str: impl IntoCStr<'a>) -> Result<()> {
    //     self.api.append(self.as_ptr(), c_str)
    // }

    pub(crate) fn from_topics<'a, T: IntoCStr<'a>>(
        api: TmqListApi,
        topics: impl IntoIterator<Item = T>,
    ) -> RawResult<Self> {
        let ptr = unsafe { api.from_c_str_iter(topics)? };
        Ok(Self { api, ptr })
    }

    pub fn iter(&self) -> Iter {
        let inner = self.api.as_c_str_slice(self.as_ptr());
        let len = inner.len();
        Iter {
            len,
            inner,
            index: 0,
        }
    }

    pub fn to_strings(&self) -> Vec<String> {
        self.iter().map(|s| s.to_string()).collect()
    }
}

impl<'a> IntoIterator for &'a Topics {
    type Item = &'a str;

    type IntoIter = Iter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

///
pub struct Iter<'a> {
    inner: &'a [*mut c_char],
    len: usize,
    index: usize,
}

impl<'a> Iterator for Iter<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner
            .get(self.index)
            .map(|ptr| {
                unsafe { CStr::from_ptr(*ptr) }
                    .to_str()
                    .expect("topic name must be valid utf8 str")
            })
            .map(|s| {
                self.index += 1;
                s
            })
    }
}

impl<'a> ExactSizeIterator for Iter<'a> {
    fn len(&self) -> usize {
        if self.len >= self.index {
            self.len - self.index
        } else {
            0
        }
    }
}

// todo: tmq_list_destroy cause double free error.
impl Drop for Topics {
    fn drop(&mut self) {
        unsafe {
            self.api.destroy(self.as_ptr());
        }
    }
}
