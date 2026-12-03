use super::*;

#[no_mangle]
pub unsafe extern "C" fn taos_fetch_block(res: *mut TAOS_RES, rows: *mut TAOS_ROW) -> c_int {
    debug!("taos_fetch_block start, res: {res:?}, rows: {rows:?}");
    let mut num_of_rows = 0;
    let _ = taos_fetch_block_s(res, &mut num_of_rows, rows);
    debug!("taos_fetch_block succ, num_of_rows: {num_of_rows}");
    num_of_rows
}

#[no_mangle]
#[allow(non_snake_case)]
pub unsafe extern "C" fn taos_fetch_block_s(
    res: *mut TAOS_RES,
    numOfRows: *mut c_int,
    rows: *mut TAOS_ROW,
) -> c_int {
    debug!("taos_fetch_block_s start, res: {res:?}, num_of_rows: {numOfRows:?}, rows: {rows:?}");

    if numOfRows.is_null() {
        error!("taos_fetch_block_s failed, num_of_rows is null");
        return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "numOfRows is null"));
    }

    match (res as *mut TaosMaybeError<ResultSet>).as_mut() {
        Some(maybe_err) => match maybe_err.deref_mut() {
            Some(rs) => match rs.fetch_block(rows, numOfRows) {
                Ok(()) => {
                    debug!("taos_fetch_block_s succ, num_of_rows: {}", *numOfRows);
                    0
                }
                Err(err) => {
                    error!("taos_fetch_block_s failed, err: {err:?}");
                    set_err_and_get_code(TaosError::new(err.errno(), &err.errstr()));
                    maybe_err.with_err(Some(TaosError::new(err.errno(), &err.errstr())));
                    err.errno().into()
                }
            },
            None => {
                error!("taos_fetch_block_s failed, res is invalid");
                set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "res is invalid"))
            }
        },
        None => {
            error!("taos_fetch_block_s failed, res is null");
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "res is null"))
        }
    }
}

#[no_mangle]
#[allow(non_snake_case)]
pub unsafe extern "C" fn taos_fetch_raw_block(
    res: *mut TAOS_RES,
    numOfRows: *mut c_int,
    pData: *mut *mut c_void,
) -> c_int {
    unsafe fn handle_error(message: &str, rows: *mut i32) -> i32 {
        error!("taos_fetch_raw_block failed, message: {message}, rows: {rows:?}");
        *rows = 0;
        set_err_and_get_code(TaosError::new(Code::FAILED, message))
    }

    debug!(
        "taos_fetch_raw_block start, res: {res:?}, num_of_rows: {numOfRows:?}, p_data: {pData:?}"
    );

    match (res as *mut TaosMaybeError<ResultSet>).as_mut() {
        Some(maybe_err) => match maybe_err.deref_mut() {
            Some(rs) => match rs.fetch_raw_block(pData, numOfRows) {
                Ok(()) => {
                    debug!("taos_fetch_raw_block succ, rs: {rs:?}");
                    0
                }
                Err(err) => {
                    error!("taos_fetch_raw_block failed, err: {err:?}");
                    set_err_and_get_code(TaosError::new(err.errno(), &err.errstr()));
                    let code = err.errno();
                    maybe_err.with_err(Some(err.into()));
                    code.into()
                }
            },
            None => handle_error("res is invalid", numOfRows),
        },
        None => handle_error("res is null", numOfRows),
    }
}

#[no_mangle]
pub unsafe extern "C" fn taos_fetch_raw_block_a(
    res: *mut TAOS_RES,
    fp: __taos_async_fn_t,
    param: *mut c_void,
) {
    debug!("taos_fetch_raw_block_a start, res: {res:?}, fp: {fp:?}, param: {param:?}");

    let cb = fp as *const ();
    if res.is_null() || cb.is_null() {
        error!("taos_fetch_raw_block_a failed, res or fp is null");
        if !cb.is_null() {
            let code = format_errno(Code::INVALID_PARA.into());
            fp(param, res, code);
        }
        return;
    }

    let res = SafePtr(res);
    let param = SafePtr(param);

    global_tokio_runtime().spawn(
        async move {
            let res = res;
            let param = param;

            let maybe_err = (res.0 as *mut TaosMaybeError<ResultSet>).as_mut().unwrap();
            if maybe_err.deref_mut().is_none() {
                error!("taos_fetch_raw_block_a callback failed, res is invalid");
                maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "res is invalid")));
                let code = format_errno(Code::INVALID_PARA.into());
                fp(param.0, res.0, code);
                return;
            }

            let rs = maybe_err.deref_mut().unwrap();
            if let ResultSet::Query(qrs) = rs {
                match qrs.rs.fetch_raw_block() {
                    Ok(block) => {
                        debug!("taos_fetch_raw_block_a callback succ");
                        qrs.block = block;
                        fp(param.0, res.0, 0);
                    }
                    Err(err) => {
                        error!("taos_fetch_raw_block_a callback failed, err: {err:?}");
                        let code = format_errno(err.code().into());
                        fp(param.0, res.0, code);
                    }
                }
            } else {
                error!("taos_fetch_raw_block_a callback failed, rs is invalid");
                maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "rs is invalid")));
                let code = format_errno(Code::INVALID_PARA.into());
                fp(param.0, res.0, code);
            };
        }
        .in_current_span(),
    );

    debug!("taos_fetch_raw_block_a succ");
}

#[no_mangle]
pub unsafe extern "C" fn taos_result_block(res: *mut TAOS_RES) -> *mut TAOS_ROW {
    debug!("taos_result_block start, res: {res:?}");

    if res.is_null() {
        error!("taos_result_block failed, res is null");
        return ptr::null_mut();
    }

    let maybe_err = (res as *mut TaosMaybeError<ResultSet>).as_mut().unwrap();
    if maybe_err.deref_mut().is_none() {
        error!("taos_result_block failed, res is invalid");
        maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "res is invalid")));
        return ptr::null_mut();
    }

    let rs = maybe_err.deref_mut().unwrap();
    if let ResultSet::Query(qrs) = rs {
        match qrs.fetch_row() {
            Ok(_) => {
                debug!("taos_result_block succ, ptr: {:?}", qrs.row_data_ptr_ptr);
                return qrs.row_data_ptr_ptr;
            }
            Err(err) => {
                error!("taos_result_block failed, err: {err:?}");
                maybe_err.with_err(Some(TaosError::new(err.errno(), &err.errstr())));
            }
        }
    } else {
        error!("taos_result_block failed, rs is invalid");
        maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "rs is invalid")));
    };

    ptr::null_mut()
}

#[no_mangle]
#[allow(non_snake_case)]
pub unsafe extern "C" fn taos_get_column_data_offset(
    res: *mut TAOS_RES,
    columnIndex: c_int,
) -> *mut c_int {
    debug!("taos_get_column_data_offset start, res: {res:?}, column_index: {columnIndex}");

    if res.is_null() || columnIndex < 0 {
        error!("taos_get_column_data_offset failed, invalid params");
        set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "invalid params"));
        return ptr::null_mut();
    }

    let maybe_err = (res as *mut TaosMaybeError<ResultSet>).as_mut().unwrap();
    let rs = match maybe_err.deref_mut() {
        Some(rs) => rs,
        None => {
            error!("taos_get_column_data_offset failed, res is invalid");
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "res is invalid"));
            return ptr::null_mut();
        }
    };

    match rs.get_column_data_offset(columnIndex as usize) {
        Ok(offsets) => {
            debug!("taos_get_column_data_offset succ, offsets: {offsets:?}");
            maybe_err.clear_err();
            clear_err_and_ret_succ();
            offsets
        }
        Err(err) => {
            error!("taos_get_column_data_offset failed, err: {err:?}");
            maybe_err.with_err(Some(err));
            ptr::null_mut()
        }
    }
}
