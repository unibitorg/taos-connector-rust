use super::*;

impl RawRes {
    #[inline]
    pub fn as_ptr(&self) -> *mut TAOS_RES {
        self.ptr
    }

    #[inline]
    fn errno(&self) -> Code {
        unsafe { (self.c.taos_errno)(self.as_ptr()) & 0xffff }.into()
    }

    #[inline]
    pub fn err_as_str(&self) -> &'static str {
        unsafe {
            std::str::from_utf8_unchecked(
                CStr::from_ptr((self.c.taos_errstr)(self.as_ptr())).to_bytes(),
            )
        }
    }

    #[inline]
    pub fn with_code(self, code: Code) -> Result<Self, RawError> {
        if code.success() {
            Ok(self)
        } else {
            Err(RawError::new(code, self.err_as_str()))
        }
    }

    #[inline]
    pub fn from_ptr(c: Arc<ApiEntry>, ptr: *mut TAOS_RES) -> Result<Self, RawError> {
        let raw = unsafe { Self::from_ptr_unchecked(c, ptr) };
        let code = raw.errno();
        raw.with_code(code)
    }

    #[inline]
    pub unsafe fn from_ptr_unchecked(c: Arc<ApiEntry>, ptr: *mut TAOS_RES) -> Self {
        Self {
            c,
            ptr,
            owned: true,
        }
    }

    #[inline]
    pub unsafe fn from_ptr_unowned(c: Arc<ApiEntry>, ptr: *mut TAOS_RES) -> Self {
        RawRes {
            c,
            ptr,
            owned: false,
        }
    }

    #[inline]
    pub fn from_ptr_with_code(
        c: Arc<ApiEntry>,
        ptr: *mut TAOS_RES,
        code: Code,
    ) -> Result<RawRes, RawError> {
        unsafe { RawRes::from_ptr_unchecked(c, ptr) }.with_code(code)
    }

    #[inline]
    pub fn affected_rows(&self) -> i32 {
        unsafe { (self.c.taos_affected_rows)(self.as_ptr()) }
    }

    #[inline]
    pub fn free_result(&mut self) {
        if self.owned {
            unsafe { (self.c.taos_free_result)(self.as_ptr()) }
        }
    }

    #[inline]
    pub fn precision(&self) -> Precision {
        unsafe { (self.c.taos_result_precision)(self.as_ptr()) }.into()
    }

    #[inline]
    pub fn field_count(&self) -> usize {
        unsafe { (self.c.taos_field_count)(self.as_ptr()) as _ }
    }

    pub fn fetch_fields(&self) -> Vec<Field> {
        let len = unsafe { (self.c.taos_field_count)(self.as_ptr()) };
        from_raw_fields(
            self.c.version(),
            unsafe { (self.c.taos_fetch_fields)(self.as_ptr()) },
            len as usize,
        )
    }

    #[inline]
    pub fn fetch_lengths(&self) -> &[u32] {
        unsafe {
            std::slice::from_raw_parts(
                (self.c.taos_fetch_lengths)(self.as_ptr()) as *const u32,
                self.field_count(),
            )
        }
    }

    #[inline]
    unsafe fn fetch_lengths_raw(&self) -> *const i32 {
        (self.c.taos_fetch_lengths)(self.as_ptr())
    }

    #[inline]
    pub fn fetch_block(&self) -> Result<Option<(TAOS_ROW, i32, *const i32)>, RawError> {
        let block = Box::into_raw(Box::new(std::ptr::null_mut()));
        let num = unsafe { (self.c.taos_fetch_block)(self.as_ptr(), block) };
        if num > 0 {
            Ok(Some(unsafe { (*block, num, self.fetch_lengths_raw()) }))
        } else {
            Ok(None)
        }
    }

    #[inline]
    pub fn fetch_raw_block(&self, fields: &[Field]) -> Result<Option<RawBlock>, RawError> {
        if self.c.is_v3() {
            self.fetch_raw_block_v3(fields)
        } else {
            self.fetch_raw_block_v2(fields)
        }
    }

    #[inline]
    fn fetch_raw_block_v2(&self, fields: &[Field]) -> Result<Option<RawBlock>, RawError> {
        let mut block: *mut *mut c_void = std::ptr::null_mut();
        let mut num = 0;
        if let Some(taos_fetch_block_s) = self.c.taos_fetch_block_s {
            let fetch =
                unsafe { (taos_fetch_block_s)(self.as_ptr(), &mut num as _, &mut block as _) };
            let lengths = self.fetch_lengths();
            if fetch == 0 {
                if num > 0 {
                    let raw = unsafe {
                        RawBlock::parse_from_ptr_v2(
                            block as _,
                            fields,
                            lengths,
                            num as usize,
                            self.precision(),
                        )
                    };
                    Ok(Some(raw))
                } else {
                    Ok(None)
                }
            } else {
                let code: Code = fetch.into();
                let err = self.err_as_str();
                Err(RawError::new(code, err))
            }
        } else {
            num = unsafe { (self.c.taos_fetch_block)(self.as_ptr(), &mut block as _) };
            let lengths = self.fetch_lengths();
            if num > 0 {
                let raw = unsafe {
                    RawBlock::parse_from_ptr_v2(
                        block as _,
                        fields,
                        lengths,
                        num as usize,
                        self.precision(),
                    )
                };
                Ok(Some(raw))
            } else {
                Ok(None)
            }
        }
    }

    #[inline]
    fn fetch_raw_block_v3(&self, fields: &[Field]) -> Result<Option<RawBlock>, RawError> {
        let mut block: *mut c_void = std::ptr::null_mut();
        let mut num = 0;
        crate::err_or!(
            self,
            (self.c.taos_fetch_raw_block.unwrap())(self.as_ptr(), &mut num as _, &mut block as _),
            if num > 0 {
                match self.tmq_message_type() {
                    tmq_res_t::TMQ_RES_INVALID => {
                        let mut raw = RawBlock::parse_from_ptr(block as _, self.precision());
                        raw.with_field_names(fields.iter().map(Field::name));
                        Some(raw)
                    }
                    tmq_res_t::TMQ_RES_DATA | tmq_res_t::TMQ_RES_METADATA => {
                        let fields = self.fetch_fields();
                        let mut raw = RawBlock::parse_from_ptr(block as _, self.precision());
                        raw.with_field_names(fields.iter().map(Field::name));
                        if let Some(name) = self.tmq_db_name() {
                            raw.with_database_name(name);
                        }
                        if let Some(name) = self.tmq_table_name() {
                            raw.with_table_name(name);
                        }
                        Some(raw)
                    }
                    ty => unreachable!("unknown tmq message type: {ty:?}"),
                }
            } else {
                None
            }
        )
    }

    pub fn fetch_raw_block_async(
        &self,
        fields: &[Field],
        precision: Precision,
        state: &Rc<UnsafeCell<BlockState>>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<RawBlock>, RawError>> {
        if self.c.is_v3() {
            self.fetch_raw_block_async_v3(fields, precision, state, cx)
        } else if self.c.is_v20() {
            self.fetch_raw_block_async_v20(fields, precision, state, cx)
        } else {
            self.fetch_raw_block_async_v2(fields, precision, state, cx)
        }
    }

    pub fn fetch_raw_block_async_v20(
        &self,
        fields: &[Field],
        precision: Precision,
        _state: &Rc<UnsafeCell<BlockState>>,
        _cx: &mut Context<'_>,
    ) -> Poll<Result<Option<RawBlock>, RawError>> {
        let block = Box::into_raw(Box::new(std::ptr::null_mut()));
        let res = unsafe { (self.c.taos_fetch_block)(self.as_ptr(), block) };
        if res > 0 {
            let block = unsafe { *block };
            let raw = unsafe {
                RawBlock::parse_from_ptr_v2(
                    block as _,
                    fields,
                    self.fetch_lengths(),
                    res as usize,
                    precision,
                )
            };
            Poll::Ready(Ok(Some(raw)))
        } else {
            Poll::Ready(Ok(None))
        }
    }

    pub fn fetch_raw_block_async_v2(
        &self,
        fields: &[Field],
        precision: Precision,
        state: &Rc<UnsafeCell<BlockState>>,
        cx: &Context<'_>,
    ) -> Poll<Result<Option<RawBlock>, RawError>> {
        let current = unsafe { &mut *state.get() };
        if current.in_use {
            tracing::trace!("call back in use");
            return Poll::Pending;
        }

        if let Some(res) = current.result.take() {
            let item = res.map(|block| {
                block.map(|(ptr, rows)| {
                    assert!(rows > 0);
                    tracing::trace!("{:p} current block has {} rows", self.as_ptr(), rows);
                    // has next block.
                    let mut raw = unsafe {
                        RawBlock::parse_from_ptr_v2(
                            ptr as _,
                            fields,
                            self.fetch_lengths(),
                            rows,
                            precision,
                        )
                    };
                    raw.with_field_names(fields.iter().map(Field::name));
                    raw
                })
            });
            Poll::Ready(item)
        } else {
            current.in_use = true;
            let param = Box::new((
                Rc::downgrade(state),
                Arc::downgrade(&self.c),
                cx.waker().clone(),
            ));
            #[no_mangle]
            unsafe extern "C" fn taos_optin_fetch_rows_callback(
                param: *mut c_void,
                res: *mut TAOS_RES,
                num_of_rows: c_int,
            ) {
                // use weak pointer in case that the result is freed earlier than callback received.
                let param = param as *mut (Weak<UnsafeCell<BlockState>>, Weak<ApiEntry>, Waker);
                let param = Box::from_raw(param);

                if let (Some(state), Some(api)) = (param.0.upgrade(), param.1.upgrade()) {
                    let state = &mut *state.get();
                    let api = &*api;
                    // state.done = true;
                    state.in_use = false;
                    if num_of_rows < 0 {
                        // error
                        let old = state.result.replace(Err(RawError::new_with_context(
                            num_of_rows,
                            api.err_str(res),
                            "fetch_rows_a",
                        )));
                        drop(old);
                    } else {
                        // success
                        if num_of_rows > 0 {
                            // has a block
                            let block = match api.taos_result_block {
                                Some(f) => (f)(res).read() as _,
                                None => todo!(),
                            };
                            state
                                .result
                                .replace(Ok(Some((block, num_of_rows as usize))));
                        } else {
                            // retrieving completed
                            state.result.replace(Ok(None));
                        }
                    }
                    param.2.wake();
                }
            }
            unsafe {
                (self.c.taos_fetch_rows_a)(
                    self.as_ptr(),
                    taos_optin_fetch_rows_callback as _,
                    Box::into_raw(param) as *mut _ as _,
                );
            };
            Poll::Pending
        }
    }

    pub fn fetch_raw_block_async_v3(
        &self,
        fields: &[Field],
        precision: Precision,
        state: &Rc<UnsafeCell<BlockState>>,
        cx: &Context<'_>,
    ) -> Poll<Result<Option<RawBlock>, RawError>> {
        let current = unsafe { &mut *state.get() };
        // Do not do anything until callback received.
        if current.in_use {
            return Poll::Pending;
        }

        if let Some(res) = current.result.take() {
            let item = res.map(|block| {
                block.map(|(ptr, rows)| {
                    debug_assert!(rows > 0);
                    // has next block.
                    let mut raw = unsafe { RawBlock::parse_from_ptr(ptr as _, precision) };
                    raw.with_field_names(fields.iter().map(Field::name));
                    raw
                })
            });
            Poll::Ready(item)
        } else {
            current.in_use = true;
            let param = Box::new((
                Rc::downgrade(state),
                Arc::downgrade(&self.c),
                cx.waker().clone(),
            ));
            #[no_mangle]
            unsafe extern "C" fn taos_optin_fetch_raw_block_callback(
                param: *mut c_void,
                res: *mut TAOS_RES,
                num_of_rows: c_int,
            ) {
                // use weak pointer in case that the result is freed earlier than callback received.
                let param: Box<(Weak<UnsafeCell<BlockState>>, Weak<ApiEntry>, Waker)> =
                    Box::from_raw(param as _);
                if let Some(state) = param.0.upgrade() {
                    if let Some(api) = param.1.upgrade() {
                        let state = &mut *state.get();
                        let api = &*api;
                        // state.done = true;
                        state.in_use = false;
                        if num_of_rows < 0 {
                            // state.code = num_of_rows;
                            // state.num = 0;
                            state.result.replace(Err(RawError::new_with_context(
                                num_of_rows,
                                api.err_str(res),
                                "taos_fetch_raw_block_a",
                            )));
                        } else {
                            // state.num = num_of_rows as _;
                            if num_of_rows > 0 {
                                let block = (api.taos_get_raw_block.unwrap())(res) as _;
                                state
                                    .result
                                    .replace(Ok(Some((block, num_of_rows as usize))));
                            } else {
                                state.result.replace(Ok(None));
                            }
                        }
                        param.2.wake();
                    }
                }
            }
            unsafe {
                (self.c.taos_fetch_raw_block_a.unwrap())(
                    self.as_ptr(),
                    taos_optin_fetch_raw_block_callback as _,
                    Box::into_raw(param) as *mut _ as _,
                );
            };
            Poll::Pending
        }
    }

    /// Only for tmq.
    pub(crate) fn fetch_raw_message(&self) -> Option<RawBlock> {
        let mut block: *mut c_void = std::ptr::null_mut();
        let mut num = 0;
        unsafe {
            (self.c.taos_fetch_raw_block.unwrap())(self.as_ptr(), &mut num as _, &mut block as _)
        };
        let fields = self.fetch_fields();

        if num == 0 || block.is_null() {
            return None;
        }
        let mut raw = unsafe { RawBlock::parse_from_ptr(block as _, self.precision()) };

        raw.with_field_names(fields.iter().map(Field::name));

        if let Some(name) = self.tmq_table_name() {
            raw.with_table_name(name);
        }

        Some(raw)
    }

    #[inline]
    pub(crate) fn tmq_message_type(&self) -> tmq_res_t {
        unsafe { (self.c.tmq.as_ref().unwrap().tmq_get_res_type)(self.as_ptr()) }
    }

    #[inline]
    pub fn tmq_table_name(&self) -> Option<&str> {
        unsafe {
            let c = (self.c.tmq.as_ref().unwrap().tmq_get_table_name)(self.as_ptr());
            if c.is_null() {
                None
            } else {
                CStr::from_ptr(c).to_str().ok()
            }
        }
    }

    #[inline]
    pub(crate) fn tmq_db_name(&self) -> Option<&str> {
        unsafe {
            let c = (self.c.tmq.as_ref().unwrap().tmq_get_db_name)(self.as_ptr());
            if c.is_null() {
                None
            } else {
                CStr::from_ptr(c).to_str().ok()
            }
        }
    }

    #[inline]
    pub fn tmq_topic_name(&self) -> Option<&str> {
        unsafe {
            let c = (self.c.tmq.as_ref().unwrap().tmq_get_topic_name)(self.as_ptr());
            if c.is_null() {
                None
            } else {
                CStr::from_ptr(c).to_str().ok()
            }
        }
    }

    #[inline]
    pub fn tmq_vgroup_id(&self) -> Option<i32> {
        unsafe {
            let c = (self.c.tmq.as_ref().unwrap().tmq_get_vgroup_id)(self.as_ptr());
            if c == -1 {
                None
            } else {
                Some(c)
            }
        }
    }

    #[inline]
    pub(crate) fn tmq_get_json_meta(&self) -> Result<JsonMeta, RawError> {
        unsafe {
            let meta = (self.c.tmq.as_ref().unwrap().tmq_get_json_meta)(self.as_ptr());
            if meta.is_null() {
                return Err(RawError::from_string("tmq_get_json_meta returns null"));
            }

            let meta_cstr = CStr::from_ptr(meta);
            tracing::trace!(json = %meta_cstr.to_string_lossy(), "Received TMQ json meta");
            match serde_json::from_slice(meta_cstr.to_bytes()) {
                Ok(json_meta) => {
                    (self.c.tmq.as_ref().unwrap().tmq_free_json_meta)(meta);
                    Ok(json_meta)
                }
                Err(err) => {
                    (self.c.tmq.as_ref().unwrap().tmq_free_json_meta)(meta);
                    Err(RawError::from_string(err.to_string()))
                }
            }
        }
    }

    #[inline]
    pub(crate) fn tmq_get_raw(&self) -> Result<RawData, RawError> {
        let mut meta = raw_data_t {
            raw: std::ptr::null_mut(),
            raw_len: 0,
            raw_type: 0,
        };
        unsafe {
            let code = (self.c.tmq.as_ref().unwrap().tmq_get_raw)(self.as_ptr(), &mut meta as _);
            if code == 0 {
                return Ok(RawData::new(
                    meta,
                    self.c.tmq.as_ref().unwrap().tmq_free_raw,
                ));
            }
            let c_str = (self.c.tmq.as_ref().unwrap().tmq_err2str)(tmq_resp_err_t(code));
            let err = CStr::from_ptr(c_str).to_string_lossy().into_owned();
            Err(RawError::new_with_context(code, err, "tmq_get_raw error"))
        }
    }
}
