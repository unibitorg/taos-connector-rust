use super::*;

#[no_mangle]
/// Returns number of fields in current result set.
pub unsafe extern "C" fn ws_field_count(rs: *const WS_RES) -> i32 {
    match (rs as *mut WsMaybeError<WsResultSet>)
        .as_ref()
        .and_then(|s| s.safe_deref())
    {
        Some(rs) => rs.num_of_fields(),
        _ => set_error_and_get_code(WsError::new(Code::INVALID_PARA, "rs is invalid")),
    }
}

#[no_mangle]
/// If the element is update query or not
pub unsafe extern "C" fn ws_is_update_query(rs: *const WS_RES) -> bool {
    match (rs as *mut WsMaybeError<WsResultSet>)
        .as_ref()
        .and_then(|s| s.safe_deref())
    {
        Some(rs) => rs.num_of_fields() == 0,
        _ => true,
    }
}

#[no_mangle]
/// Works like taos_fetch_fields, users should use it along with a `num_of_fields`.
pub unsafe extern "C" fn ws_fetch_fields(rs: *mut WS_RES) -> *const WS_FIELD {
    match (rs as *mut WsMaybeError<WsResultSet>)
        .as_mut()
        .and_then(|s| s.safe_deref_mut())
    {
        Some(rs) => rs.get_fields(),
        _ => {
            set_error_and_get_code(WsError::new(Code::INVALID_PARA, "rs is invalid"));
            std::ptr::null()
        }
    }
}

#[no_mangle]
/// To fetch v2-compatible fields structs.
pub unsafe extern "C" fn ws_fetch_fields_v2(rs: *mut WS_RES) -> *const WS_FIELD_V2 {
    match (rs as *mut WsMaybeError<WsResultSet>)
        .as_mut()
        .and_then(|s| s.safe_deref_mut())
    {
        Some(rs) => rs.get_fields_v2(),
        _ => {
            set_error_and_get_code(WsError::new(Code::INVALID_PARA, "rs is invalid"));
            std::ptr::null()
        }
    }
}

#[no_mangle]
#[allow(non_snake_case)]
/// Works like taos_fetch_raw_block, it will always return block with format v3.
pub unsafe extern "C" fn ws_fetch_raw_block(
    rs: *mut WS_RES,
    pData: *mut *const c_void,
    numOfRows: *mut i32,
) -> i32 {
    unsafe fn handle_error(error_message: &str, rows: *mut i32) -> i32 {
        *rows = 0;
        set_error_and_get_code(WsError::new(Code::FAILED, error_message))
    }

    match (rs as *mut WsMaybeError<WsResultSet>).as_mut() {
        Some(rs) => match rs.safe_deref_mut() {
            Some(s) => match s.fetch_block(pData, numOfRows) {
                Ok(()) => Code::SUCCESS.into(),
                Err(err) => {
                    set_error_and_get_code(WsError::new(err.errno(), &err.errstr()));
                    let code = err.errno();
                    rs.error = Some(err.into());
                    code.into()
                }
            },
            None => handle_error("WS_RES data is null", numOfRows),
        },
        _ => handle_error("WS_RES is null", numOfRows),
    }
}

#[no_mangle]
/// If the element in (row, column) is null or not
pub unsafe extern "C" fn ws_is_null(rs: *const WS_RES, row: i32, col: i32) -> bool {
    match (rs as *mut WsMaybeError<WsResultSet>)
        .as_ref()
        .and_then(|s| s.safe_deref())
    {
        Some(WsResultSet::Sql(rs)) => match &(rs.block) {
            Some(block) => block.is_null(row as _, col as _),
            _ => true,
        },
        _ => true,
    }
}

#[no_mangle]
/// Works like taos_fetch_row
pub unsafe extern "C" fn ws_fetch_row(rs: *mut WS_RES) -> WS_ROW {
    match (rs as *mut WsMaybeError<WsResultSet>).as_mut() {
        Some(rs) => match rs.safe_deref_mut() {
            Some(s) => match s.fetch_row() {
                Ok(p_row) => p_row,
                Err(err) => {
                    set_error_and_get_code(WsError::new(err.errno(), &err.errstr()));
                    std::ptr::null()
                }
            },
            None => {
                set_error_and_get_code(WsError::new(Code::INVALID_PARA, "WS_RES data is null"));
                std::ptr::null()
            }
        },
        _ => {
            set_error_and_get_code(WsError::new(Code::INVALID_PARA, "WS_RES is null"));
            std::ptr::null()
        }
    }
}

#[no_mangle]
/// Returns number of fields in current result set.
pub unsafe extern "C" fn ws_num_fields(rs: *const WS_RES) -> i32 {
    match (rs as *mut WsMaybeError<WsResultSet>)
        .as_ref()
        .and_then(|s| s.safe_deref())
    {
        Some(rs) => rs.num_of_fields(),
        _ => set_error_and_get_code(WsError::new(Code::INVALID_PARA, "rs is null")),
    }
}

#[no_mangle]
/// Same to taos_free_result. Every websocket result-set object should be freed with this method.
pub unsafe extern "C" fn ws_free_result(rs: *mut WS_RES) -> i32 {
    if !rs.is_null() {
        let _ = Box::from_raw(rs as *mut WsMaybeError<WsResultSet>);
    }
    Code::SUCCESS.into()
}

#[no_mangle]
/// Same to taos_result_precision.
pub unsafe extern "C" fn ws_result_precision(rs: *const WS_RES) -> i32 {
    match (rs as *mut WsMaybeError<WsResultSet>)
        .as_mut()
        .and_then(|s| s.safe_deref_mut())
    {
        Some(rs) => rs.precision() as i32,
        _ => set_error_and_get_code(WsError::new(Code::INVALID_PARA, "rs is null")),
    }
}
/// To get value at (row, col) in a block (as a 2-dimension matrix), input row/col index,
/// it will write the value type in *ty, and data length in *len, return a pointer to the real data.
///
/// For type which is var-data (varchar/nchar/json), the `*len` is the bytes length, others is fixed size of that type.
///
/// ## Example
///
/// ```c
/// u8 ty = 0;
/// int len = 0;
/// void* v = ws_get_value_in_block(rs, 0, 0, &ty, &len);
/// if (ty == TSDB_DATA_TYPE_TIMESTAMP) {
///   int64_t* timestamp = (int64_t*)v;
///   printf("ts: %d\n", *timestamp);
/// }
/// ```
#[no_mangle]
pub unsafe extern "C" fn ws_get_value_in_block(
    rs: *mut WS_RES,
    row: i32,
    col: i32,
    ty: *mut u8,
    len: *mut u32,
) -> *const c_void {
    match (rs as *mut WsMaybeError<WsResultSet>)
        .as_mut()
        .and_then(|s| s.safe_deref_mut())
    {
        Some(rs) => {
            let value = rs.get_raw_value(row as _, col as _);
            *ty = value.0 as u8;
            *len = value.1 as _;
            value.2
        }
        _ => {
            *ty = Ty::Null as u8;
            *len = 0;
            std::ptr::null()
        }
    }
}

/// Convert timestamp to C string.
///
/// This function use a thread-local variable to print, it may works in most cases but not always be thread-safe,
///  use it only if it work as you expected.
#[no_mangle]
pub unsafe extern "C" fn ws_timestamp_to_rfc3339(
    dest: *mut u8,
    raw: i64,
    precision: i32,
    use_z: bool,
) {
    let precision = Precision::from_u8(precision as u8);
    let s = Timestamp::new(raw, precision)
        .to_datetime_with_tz()
        .to_rfc3339_opts(precision.to_seconds_format(), use_z);

    std::ptr::copy_nonoverlapping(s.as_ptr(), dest, s.len());
}

#[no_mangle]
pub unsafe extern "C" fn ws_print_row(
    str: *mut c_char,
    str_len: i32,
    row: WS_ROW,
    fields: *const WS_FIELD,
    num_fields: i32,
) -> i32 {
    // rust string to cstr
    unsafe fn write_to_cstr(remain_space: &mut usize, str: *mut c_char, content: &str) -> i32 {
        if content.len() > *remain_space {
            return 0;
        }
        let cstr = CString::new(content).unwrap();
        std::ptr::copy_nonoverlapping(cstr.as_ptr(), str, content.len());
        *remain_space -= content.len();
        content.len() as i32
    }

    let mut len = 0;
    let mut remain_space = (str_len - 1) as usize;
    if remain_space == 0
        || str_len <= 0
        || str.is_null()
        || row.is_null()
        || fields.is_null()
        || num_fields <= 0
    {
        return Code::SUCCESS.into();
    }

    let row_slice = std::slice::from_raw_parts(row, num_fields as usize);
    let fields_slice = std::slice::from_raw_parts(fields, num_fields as usize);

    for i in 0..num_fields as usize {
        if i > 0 && remain_space > 0 {
            *str.add(len as usize) = ' ' as c_char;
            len += 1;
            remain_space -= 1;
        }

        let field_ptr = row_slice[i];
        if field_ptr.is_null() {
            len += write_to_cstr(&mut remain_space, str.add(len as usize), "NULL");
            continue;
        }

        match Ty::from(fields_slice[i].r#type) {
            Ty::TinyInt => {
                let value = std::ptr::read_unaligned(field_ptr as *const i8);
                len += write_to_cstr(
                    &mut remain_space,
                    str.add(len as usize),
                    format!("{value}").as_str(),
                );
            }
            Ty::UTinyInt => {
                let value = std::ptr::read_unaligned(field_ptr as *const u8);
                len += write_to_cstr(
                    &mut remain_space,
                    str.add(len as usize),
                    format!("{value}").as_str(),
                );
            }
            Ty::SmallInt => {
                let value = std::ptr::read_unaligned(field_ptr as *const i16);
                len += write_to_cstr(
                    &mut remain_space,
                    str.add(len as usize),
                    format!("{value}").as_str(),
                );
            }
            Ty::USmallInt => {
                let value = std::ptr::read_unaligned(field_ptr as *const u16);
                len += write_to_cstr(
                    &mut remain_space,
                    str.add(len as usize),
                    format!("{value}").as_str(),
                );
            }
            Ty::Int => {
                let value = std::ptr::read_unaligned(field_ptr as *const i32);
                len += write_to_cstr(
                    &mut remain_space,
                    str.add(len as usize),
                    format!("{value}").as_str(),
                );
            }
            Ty::UInt => {
                let value = std::ptr::read_unaligned(field_ptr as *const u32);
                len += write_to_cstr(
                    &mut remain_space,
                    str.add(len as usize),
                    format!("{value}").as_str(),
                );
            }
            Ty::BigInt | Ty::Timestamp => {
                let value = std::ptr::read_unaligned(field_ptr as *const i64);
                len += write_to_cstr(
                    &mut remain_space,
                    str.add(len as usize),
                    format!("{value}").as_str(),
                );
            }
            Ty::UBigInt => {
                let value = std::ptr::read_unaligned(field_ptr as *const u64);
                len += write_to_cstr(
                    &mut remain_space,
                    str.add(len as usize),
                    format!("{value}").as_str(),
                );
            }
            Ty::Float => {
                let value = std::ptr::read_unaligned(field_ptr as *const f32);
                len += write_to_cstr(
                    &mut remain_space,
                    str.add(len as usize),
                    format!("{value}").as_str(),
                );
            }
            Ty::Double => {
                let value = std::ptr::read_unaligned(field_ptr as *const f64);
                len += write_to_cstr(
                    &mut remain_space,
                    str.add(len as usize),
                    format!("{value}").as_str(),
                );
            }
            Ty::Bool => {
                let value = std::ptr::read_unaligned(field_ptr as *const bool);
                len += write_to_cstr(
                    &mut remain_space,
                    str.add(len as usize),
                    format!("{}", value as i32).as_str(),
                );
            }
            Ty::VarBinary | Ty::Geometry => {
                let data = field_ptr.offset(-2) as *const InlineBytes;
                let data = &*data;
                let data = Bytes::from(data.as_bytes());

                len += write_to_cstr(
                    &mut remain_space,
                    str.add(len as usize),
                    &hex::bytes_to_hex_string(data),
                );
            }
            Ty::VarChar => {
                let data = field_ptr.offset(-2) as *const InlineStr;
                let data = &*data;

                len += write_to_cstr(&mut remain_space, str.add(len as usize), data.as_str());
            }
            Ty::NChar => {
                let data = field_ptr.offset(-2) as *const InlineNChar;
                let data = &*data;

                len += write_to_cstr(&mut remain_space, str.add(len as usize), &data.to_string());
            }
            _ => {}
        }
    }

    *str.add(len as usize) = 0; // add the null terminator
    len
}
