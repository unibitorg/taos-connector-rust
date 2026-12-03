use super::*;

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_bind_param(
    stmt: *mut TAOS_STMT,
    bind: *mut TAOS_MULTI_BIND,
) -> c_int {
    debug!("taos_stmt_bind_param start, stmt: {stmt:?}, bind: {bind:?}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null")),
    };

    let taos_stmt = match maybe_err.deref_mut() {
        Some(taos_stmt) => taos_stmt,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is invalid")),
    };

    if bind.is_null() {
        maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "bind is null")));
        return format_errno(Code::INVALID_PARA.into());
    }

    let stmt2 = &mut taos_stmt.stmt2;

    let col_cnt = match stmt2.is_insert() {
        Some(true) => taos_stmt
            .col_fields
            .as_ref()
            .map_or(0, |fields| fields.len()),
        Some(false) => stmt2.fields_count().unwrap_or(0),
        None => {
            maybe_err.with_err(Some(TaosError::new(
                Code::FAILED,
                "taos_stmt_prepare is not called",
            )));
            return format_errno(Code::FAILED.into());
        }
    };

    let binds = slice::from_raw_parts(bind, col_cnt);

    let mut cols = Vec::with_capacity(col_cnt);
    for bind in binds {
        cols.push(bind.to_column_view());
    }

    taos_stmt.set_cols(cols);

    if taos_stmt.stb_insert {
        if let Err(err) = taos_stmt.move_to_bind_params() {
            error!("taos_stmt_bind_param failed, err: {err:?}");
            maybe_err.with_err(Some(TaosError::new(err.code(), &err.to_string())));
            return format_errno(err.code().into());
        }
    }

    debug!("taos_stmt_bind_param succ, taos_stmt: {taos_stmt:?}");

    maybe_err.with_err(None);
    clear_err_and_ret_succ()
}

#[no_mangle]
pub unsafe extern "C" fn taos_stmt_bind_param_batch(
    stmt: *mut TAOS_STMT,
    bind: *mut TAOS_MULTI_BIND,
) -> c_int {
    debug!("taos_stmt_bind_param_batch start, stmt: {stmt:?}, bind: {bind:?}");

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null")),
    };

    let taos_stmt = match maybe_err.deref_mut() {
        Some(taos_stmt) => taos_stmt,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is invalid")),
    };

    if bind.is_null() {
        maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "bind is null")));
        return format_errno(Code::INVALID_PARA.into());
    }

    let stmt2 = &mut taos_stmt.stmt2;

    match stmt2.is_insert() {
        Some(true) => {}
        Some(false) => {
            maybe_err.with_err(Some(TaosError::new(
                Code::FAILED,
                "taos_stmt_bind_param_batch can only be called for insertion",
            )));
            return format_errno(Code::FAILED.into());
        }
        None => {
            maybe_err.with_err(Some(TaosError::new(
                Code::FAILED,
                "taos_stmt_prepare is not called",
            )));
            return format_errno(Code::FAILED.into());
        }
    }

    let col_cnt = taos_stmt
        .col_fields
        .as_ref()
        .map_or(0, |fields| fields.len());

    let binds = slice::from_raw_parts(bind, col_cnt);

    let mut cols = Vec::with_capacity(col_cnt);
    for bind in binds {
        cols.push(bind.to_column_view());
    }

    taos_stmt.set_cols(cols);

    if taos_stmt.stb_insert {
        if let Err(err) = taos_stmt.move_to_bind_params() {
            error!("taos_stmt_bind_param_batch failed, err: {err:?}");
            maybe_err.with_err(Some(TaosError::new(err.code(), &err.to_string())));
            return format_errno(err.code().into());
        }
    }

    debug!("taos_stmt_bind_param_batch succ, taos_stmt: {taos_stmt:?}");

    maybe_err.with_err(None);
    clear_err_and_ret_succ()
}

#[no_mangle]
#[allow(non_snake_case)]
pub unsafe extern "C" fn taos_stmt_bind_single_param_batch(
    stmt: *mut TAOS_STMT,
    bind: *mut TAOS_MULTI_BIND,
    colIdx: c_int,
) -> c_int {
    debug!(
        "taos_stmt_bind_single_param_batch start, stmt: {stmt:?}, bind: {bind:?}, col_idx: {colIdx}"
    );

    let maybe_err = match (stmt as *mut TaosMaybeError<TaosStmt>).as_mut() {
        Some(maybe_err) => maybe_err,
        None => return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "stmt is null")),
    };

    let taos_stmt = match maybe_err.deref_mut() {
        Some(taos_stmt) => taos_stmt,
        None => {
            maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "stmt is invalid")));
            return format_errno(Code::INVALID_PARA.into());
        }
    };

    let stmt2 = &mut taos_stmt.stmt2;

    match stmt2.is_insert() {
        Some(true) => {}
        Some(false) => {
            maybe_err.with_err(Some(TaosError::new(
                Code::FAILED,
                "taos_stmt_bind_single_param_batch can only be called for insertion",
            )));
            return format_errno(Code::FAILED.into());
        }
        None => {
            maybe_err.with_err(Some(TaosError::new(
                Code::FAILED,
                "taos_stmt_bind_single_param_batch is not called",
            )));
            return format_errno(Code::FAILED.into());
        }
    }

    let view = match bind.as_ref() {
        Some(bind) => bind.to_column_view(),
        None => {
            maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "bind is null")));
            return format_errno(Code::INVALID_PARA.into());
        }
    };

    debug!("taos_stmt_bind_single_param_batch, idx: {colIdx}, view: {view:?}");

    taos_stmt.set_single_col(colIdx as _, view);

    debug!("taos_stmt_bind_single_param_batch succ, taos_stmt: {taos_stmt:?}");
    maybe_err.with_err(None);
    0
}
impl TAOS_MULTI_BIND {
    pub(super) fn to_value(&self) -> TaosResult<Value> {
        debug!("to_value, bind: {self:?}");

        if !self.is_null.is_null() && unsafe { self.is_null.read() != 0 } {
            let val = Value::Null(self.ty());
            debug!("to_value, value: {val:?}");
            return Ok(val);
        }

        assert!(!self.buffer.is_null());

        let val = match self.ty() {
            Ty::Null => Value::Null(self.ty()),
            Ty::Bool => unsafe { Value::Bool(*(self.buffer as *const _)) },
            Ty::TinyInt => unsafe { Value::TinyInt(*(self.buffer as *const _)) },
            Ty::SmallInt => unsafe { Value::SmallInt(*(self.buffer as *const _)) },
            Ty::Int => unsafe { Value::Int(*(self.buffer as *const _)) },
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
            Ty::VarChar | Ty::NChar | Ty::Json | Ty::VarBinary | Ty::Geometry => unsafe {
                assert!(!self.length.is_null());
                let slice = slice::from_raw_parts(self.buffer as *const _, self.length.read() as _);
                match self.ty() {
                    Ty::VarChar => str::from_utf8(slice)
                        .map(String::from)
                        .map(Value::VarChar)?,
                    Ty::NChar => str::from_utf8(slice).map(String::from).map(Value::NChar)?,
                    Ty::Json => serde_json::from_slice(slice).map(Value::Json)?,
                    Ty::VarBinary => Value::VarBinary(slice.into()),
                    Ty::Geometry => Value::Geometry(slice.into()),
                    _ => unreachable!("unreachable branch"),
                }
            },
            _ => todo!(),
        };

        debug!("to_value, value: {val:?}");

        Ok(val)
    }

    pub(super) fn to_column_view(&self) -> ColumnView {
        debug!("to_column_view, bind: {self:?}");

        let ty = self.ty();
        let num = self.num as usize;

        let mut is_nulls = None;
        if !self.is_null.is_null() {
            is_nulls = Some(unsafe { slice::from_raw_parts(self.is_null, num) });
        }
        debug!("to_column_view, ty: {ty}, num: {num}, is_nulls: {is_nulls:?}");

        macro_rules! view {
            ($ty:ty, $from:expr) => {{
                let buf = self.buffer as *const $ty;
                let mut vals = vec![None; num];
                for i in 0..num {
                    if let Some(is_nulls) = is_nulls {
                        for i in 0..num {
                            if is_nulls[i] == 0 {
                                vals[i] = Some(ptr::read_unaligned(buf.add(i)));
                            }
                        }
                    } else {
                        for i in 0..num {
                            vals[i] = Some(ptr::read_unaligned(buf.add(i)));
                        }
                    }
                }
                $from(vals)
            }};
        }

        let view = unsafe {
            match ty {
                Ty::Bool => view!(bool, ColumnView::from_bools),
                Ty::TinyInt => view!(i8, ColumnView::from_tiny_ints),
                Ty::SmallInt => view!(i16, ColumnView::from_small_ints),
                Ty::Int => view!(i32, ColumnView::from_ints),
                Ty::BigInt => view!(i64, ColumnView::from_big_ints),
                Ty::UTinyInt => view!(u8, ColumnView::from_unsigned_tiny_ints),
                Ty::USmallInt => view!(u16, ColumnView::from_unsigned_small_ints),
                Ty::UInt => view!(u32, ColumnView::from_unsigned_ints),
                Ty::UBigInt => view!(u64, ColumnView::from_unsigned_big_ints),
                Ty::Float => view!(f32, ColumnView::from_floats),
                Ty::Double => view!(f64, ColumnView::from_doubles),
                Ty::Timestamp => view!(i64, ColumnView::from_millis_timestamp),
                Ty::VarChar => {
                    if let Some(is_nulls) = is_nulls {
                        let vals = (0..num)
                            .zip(is_nulls)
                            .map(|(i, is_null)| {
                                if *is_null != 0 {
                                    None
                                } else {
                                    let ptr = (self.buffer as *const u8)
                                        .offset(self.buffer_length as isize * i as isize);
                                    let len = *self.length.add(i) as usize;
                                    let bytes = slice::from_raw_parts(ptr, len);
                                    Some(str::from_utf8_unchecked(bytes))
                                }
                            })
                            .collect::<Vec<_>>();
                        ColumnView::from_varchar::<&str, _, _, _>(vals)
                    } else {
                        let vals = (0..num)
                            .map(|i| {
                                let ptr = (self.buffer as *const u8)
                                    .offset(self.buffer_length as isize * i as isize);
                                let len = *self.length.add(i) as usize;
                                let bytes = slice::from_raw_parts(ptr, len);
                                std::str::from_utf8_unchecked(bytes)
                            })
                            .collect::<Vec<_>>();
                        ColumnView::from_varchar::<&str, _, _, _>(vals)
                    }
                }
                Ty::NChar => {
                    if let Some(is_nulls) = is_nulls {
                        let vals = (0..num)
                            .zip(is_nulls)
                            .map(|(i, is_null)| {
                                if *is_null != 0 {
                                    None
                                } else {
                                    let ptr = (self.buffer as *const u8)
                                        .offset(self.buffer_length as isize * i as isize);
                                    let len = *self.length.add(i) as usize;
                                    let bytes = slice::from_raw_parts(ptr, len);
                                    Some(std::str::from_utf8_unchecked(bytes))
                                }
                            })
                            .collect::<Vec<_>>();
                        ColumnView::from_nchar::<&str, _, _, _>(vals)
                    } else {
                        let vals = (0..num)
                            .map(|i| {
                                let ptr = (self.buffer as *const u8)
                                    .offset(self.buffer_length as isize * i as isize);
                                let len = *self.length.add(i) as usize;
                                let bytes = slice::from_raw_parts(ptr, len);
                                std::str::from_utf8_unchecked(bytes)
                            })
                            .collect::<Vec<_>>();
                        ColumnView::from_nchar::<&str, _, _, _>(vals)
                    }
                }
                Ty::VarBinary => {
                    if let Some(is_nulls) = is_nulls {
                        let vals = (0..num)
                            .zip(is_nulls)
                            .map(|(i, is_null)| {
                                if *is_null != 0 {
                                    None
                                } else {
                                    let ptr = (self.buffer as *const u8)
                                        .offset(self.buffer_length as isize * i as isize);
                                    let len = *self.length.add(i) as usize;
                                    Some(slice::from_raw_parts(ptr, len))
                                }
                            })
                            .collect::<Vec<_>>();
                        ColumnView::from_bytes::<&[u8], _, _, _>(vals)
                    } else {
                        let vals = (0..num)
                            .map(|i| {
                                let ptr = (self.buffer as *const u8)
                                    .offset(self.buffer_length as isize * i as isize);
                                let len = *self.length.add(i) as usize;
                                slice::from_raw_parts(ptr, len)
                            })
                            .collect::<Vec<_>>();
                        ColumnView::from_bytes::<&[u8], _, _, _>(vals)
                    }
                }
                Ty::Geometry => {
                    if let Some(is_nulls) = is_nulls {
                        let vals = (0..num)
                            .zip(is_nulls)
                            .map(|(i, is_null)| {
                                if *is_null != 0 {
                                    None
                                } else {
                                    let ptr = (self.buffer as *const u8)
                                        .offset(self.buffer_length as isize * i as isize);
                                    let len = *self.length.add(i) as usize;
                                    Some(slice::from_raw_parts(ptr, len))
                                }
                            })
                            .collect::<Vec<_>>();
                        ColumnView::from_geobytes::<&[u8], _, _, _>(vals)
                    } else {
                        let vals = (0..num)
                            .map(|i| {
                                let ptr = (self.buffer as *const u8)
                                    .offset(self.buffer_length as isize * i as isize);
                                let len = *self.length.add(i) as usize;
                                slice::from_raw_parts(ptr, len)
                            })
                            .collect::<Vec<_>>();
                        ColumnView::from_geobytes::<&[u8], _, _, _>(vals)
                    }
                }
                _ => todo!(),
            }
        };

        debug!("to_column_view, view: {view:?}");

        view
    }

    fn ty(&self) -> Ty {
        self.buffer_type.into()
    }

    #[cfg(test)]
    pub(super) fn from_primitives<T: taos_query::common::itypes::IValue>(
        values: &[T],
        nulls: &[bool],
        lens: &[i32],
    ) -> Self {
        Self {
            buffer_type: T::TY as _,
            buffer: values.as_ptr() as _,
            buffer_length: std::mem::size_of::<T>(),
            length: lens.as_ptr() as _,
            is_null: nulls.as_ptr() as _,
            num: values.len() as _,
        }
    }

    #[cfg(test)]
    pub(super) fn from_timestamps(values: &[i64], nulls: &[bool], lens: &[i32]) -> Self {
        Self {
            buffer_type: Ty::Timestamp as _,
            buffer: values.as_ptr() as _,
            buffer_length: std::mem::size_of::<i64>(),
            length: lens.as_ptr() as _,
            is_null: nulls.as_ptr() as _,
            num: values.len() as _,
        }
    }
}

impl From<&Stmt2Field> for TAOS_FIELD_E {
    fn from(field: &Stmt2Field) -> Self {
        let field_name = field.name.as_str();
        let mut name = [0 as c_char; 65];
        unsafe {
            ptr::copy_nonoverlapping(
                field_name.as_ptr(),
                name.as_mut_ptr() as _,
                field_name.len(),
            );
        };

        Self {
            name,
            r#type: field.field_type,
            precision: field.precision,
            scale: field.scale,
            bytes: field.bytes,
        }
    }
}
