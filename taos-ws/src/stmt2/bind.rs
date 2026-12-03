use std::collections::HashMap;

use byteorder::{ByteOrder, LittleEndian};
use taos_query::common::{BorrowedValue, ColumnView, Value};
use taos_query::stmt2::Stmt2BindParam;
use taos_query::RawResult;

use crate::query::messages::{BindType, ReqId, Stmt2Field, StmtId};

pub(super) const REQ_ID_POS: usize = 0;
pub(super) const STMT_ID_POS: usize = REQ_ID_POS + 8;
const ACTION_POS: usize = STMT_ID_POS + 8;
const VERSION_POS: usize = ACTION_POS + 8;
const COL_IDX_POS: usize = VERSION_POS + 2;
const FIXED_HEADER_LEN: usize = COL_IDX_POS + 4;

const TOTAL_LENGTH_POS: usize = 0;
const TABLE_COUNT_POS: usize = TOTAL_LENGTH_POS + 4;
const TAG_COUNT_POS: usize = TABLE_COUNT_POS + 4;
const COL_COUNT_POS: usize = TAG_COUNT_POS + 4;
const TABLE_NAMES_OFFSET_POS: usize = COL_COUNT_POS + 4;
const TAGS_OFFSET_POS: usize = TABLE_NAMES_OFFSET_POS + 4;
const COLS_OFFSET_POS: usize = TAGS_OFFSET_POS + 4;
const DATA_POS: usize = COLS_OFFSET_POS + 4;

// `TC` (Tag and Column) is an abbreviation used to represent tag and column.
const TC_DATA_TOTAL_LENGTH_POS: usize = 0;
const TC_DATA_TYPE_POS: usize = TC_DATA_TOTAL_LENGTH_POS + 4;
const TC_DATA_NUM_POS: usize = TC_DATA_TYPE_POS + 4;
const TC_DATA_IS_NULL_POS: usize = TC_DATA_NUM_POS + 4;

const ACTION: u64 = 9;
const VERSION: u16 = 1;
const COL_IDX: i32 = -1;

type DecimalCache = HashMap<(usize, usize), Vec<Option<Vec<u8>>>>;

pub(super) fn bind_params_to_bytes(
    params: &[Stmt2BindParam],
    req_id: ReqId,
    stmt_id: StmtId,
    is_insert: bool,
    fields: Option<&Vec<Stmt2Field>>,
    fields_count: usize,
) -> RawResult<Vec<u8>> {
    if params.is_empty() {
        return Err("no params to bind".into());
    }

    let mut need_tbnames = false;
    let mut need_tags = false;
    let mut need_cols = false;

    let table_cnt = params.len();
    let mut tag_cnt = 0;
    let mut col_cnt = 0;

    if is_insert {
        if fields.is_none() || fields.unwrap().is_empty() {
            return Err("fields is empty".into());
        }

        for field in fields.unwrap() {
            match field.bind_type {
                BindType::TableName => {
                    need_tbnames = true;
                }
                BindType::Tag => {
                    need_tags = true;
                    tag_cnt += 1;
                }
                BindType::Column => {
                    need_cols = true;
                    col_cnt += 1;
                }
                BindType::Unknown(_) => {}
            }
        }
    } else {
        need_cols = true;
        col_cnt = fields_count;
    }

    tracing::trace!("need_tbnames: {need_tbnames}, need_tags: {need_tags}, need_cols: {need_cols}");
    tracing::trace!("table_cnt: {table_cnt}, tag_cnt: {tag_cnt}, col_cnt: {col_cnt}");

    let mut tbname_lens = vec![];
    let mut tbname_buf_len = 0;
    if need_tbnames {
        tbname_lens = get_tbname_lens(params)?;
        tbname_buf_len = tbname_lens.iter().map(|&x| x as usize).sum();
    }

    let mut tag_lens = vec![];
    let mut tag_buf_len = 0;
    if need_tags {
        tag_lens = get_tag_lens(params, tag_cnt)?;
        tag_buf_len = tag_lens.iter().map(|&x| x as usize).sum();
    }

    let mut col_lens = vec![];
    let mut col_buf_len = 0;
    let decimal_cache = if need_cols {
        preconvert_decimal_columns(params)
    } else {
        DecimalCache::new()
    };

    if need_cols {
        col_lens = get_col_lens(params, col_cnt, &decimal_cache)?;
        col_buf_len = col_lens.iter().map(|&x| x as usize).sum();
    }

    let tbname_total_len = tbname_lens.len() * 2 + tbname_buf_len;
    let tag_total_len = tag_lens.len() * 4 + tag_buf_len;
    let col_total_len = col_lens.len() * 4 + col_buf_len;
    let total_len = DATA_POS + tbname_total_len + tag_total_len + col_total_len;

    tracing::trace!("tbname_total_len: {tbname_total_len}, tbname_buf_len: {tbname_buf_len}");
    tracing::trace!("tag_total_len: {tag_total_len}, tag_buf_len: {tag_buf_len}");
    tracing::trace!("col_total_len: {col_total_len}, col_buf_len: {col_buf_len}");
    tracing::trace!("total_len: {total_len}");

    let mut data = vec![0u8; FIXED_HEADER_LEN + total_len];
    write_fixed_headers(&mut data, req_id, stmt_id);

    let bytes = &mut data[FIXED_HEADER_LEN..];
    LittleEndian::write_u32(&mut bytes[TOTAL_LENGTH_POS..], total_len as _);
    LittleEndian::write_i32(&mut bytes[TABLE_COUNT_POS..], table_cnt as _);
    LittleEndian::write_i32(&mut bytes[TAG_COUNT_POS..], tag_cnt as _);
    LittleEndian::write_i32(&mut bytes[COL_COUNT_POS..], col_cnt as _);

    if need_tbnames {
        LittleEndian::write_u32(&mut bytes[TABLE_NAMES_OFFSET_POS..], DATA_POS as _);
        write_tbnames(&mut bytes[DATA_POS..], params, &tbname_lens);
    }

    if need_tags {
        let tags_offset = DATA_POS + tbname_total_len;
        LittleEndian::write_u32(&mut bytes[TAGS_OFFSET_POS..], tags_offset as _);
        write_tags(&mut bytes[tags_offset..], params, &tag_lens);
    }

    if need_cols {
        let cols_offset = DATA_POS + tbname_total_len + tag_total_len;
        LittleEndian::write_u32(&mut bytes[COLS_OFFSET_POS..], cols_offset as _);
        write_cols(&mut bytes[cols_offset..], params, &col_lens, &decimal_cache)?;
    }

    Ok(data)
}

fn preconvert_decimal_columns(params: &[Stmt2BindParam]) -> DecimalCache {
    let mut cache = DecimalCache::new();

    for (param_idx, param) in params.iter().enumerate() {
        let Some(cols) = param.columns() else {
            continue;
        };

        for (col_idx, col) in cols.iter().enumerate() {
            use ColumnView::*;
            let converted = match col {
                Decimal(view) => Some(
                    view.iter()
                        .map(|v| v.map(|d| d.to_string().into_bytes()))
                        .collect(),
                ),
                Decimal64(view) => Some(
                    view.iter()
                        .map(|v| v.map(|d| d.to_string().into_bytes()))
                        .collect(),
                ),
                _ => None,
            };

            if let Some(converted) = converted {
                cache.insert((param_idx, col_idx), converted);
            }
        }
    }

    cache
}

fn get_tbname_lens(params: &[Stmt2BindParam]) -> RawResult<Vec<u16>> {
    let mut tbname_lens = vec![0u16; params.len()];
    for (i, param) in params.iter().enumerate() {
        if param.table_name().is_none_or(|s| s.is_empty()) {
            return Err("table name is empty".into());
        }
        let tbname = param.table_name().unwrap();
        // Add 1 because the table name ends with '\0'
        tbname_lens[i] = (tbname.len() + 1) as _;
    }
    Ok(tbname_lens)
}

fn get_tag_lens(params: &[Stmt2BindParam], tag_cnt: usize) -> RawResult<Vec<u32>> {
    let mut tag_lens = vec![0u32; params.len()];
    for (i, param) in params.iter().enumerate() {
        if param.tags().is_none() {
            return Err("tags is empty".into());
        }

        let tags = param.tags().unwrap();
        if tags.len() != tag_cnt {
            return Err("tags len mismatch".into());
        }

        let mut len = 0;
        for tag in tags {
            let have_len = tag.ty().fixed_length() == 0;
            len += get_tc_header_len(1, have_len);
            len += get_tag_data_len(tag);
        }
        tag_lens[i] = len as _;
    }
    Ok(tag_lens)
}

fn get_col_lens(
    params: &[Stmt2BindParam],
    col_cnt: usize,
    decimal_cache: &DecimalCache,
) -> RawResult<Vec<u32>> {
    let mut col_lens = vec![0u32; params.len()];
    for (param_idx, param) in params.iter().enumerate() {
        if param.columns().is_none() {
            return Err("columns is empty".into());
        }

        let cols = param.columns().unwrap();
        if cols.len() != col_cnt {
            return Err("columns len mismatch".into());
        }

        let mut len = 0;
        for (col_idx, col) in cols.iter().enumerate() {
            let have_len = col.as_ty().fixed_length() == 0
                || matches!(col, ColumnView::Decimal(_) | ColumnView::Decimal64(_));
            len += get_tc_header_len(col.len(), have_len);
            len += get_col_data_len(col, param_idx, col_idx, decimal_cache)?;
        }
        col_lens[param_idx] = len as _;
    }
    Ok(col_lens)
}

fn get_tc_header_len(num: usize, have_len: bool) -> usize {
    // TotalLength(4) + Type(4) + Num(4) + HaveLength(1) + BufferLength(4) + IsNull(num)
    let mut len = 17 + num;
    if have_len {
        // Length(num * 4)
        len += num * 4;
    }
    len
}

fn get_tag_data_len(tag: &Value) -> usize {
    use Value::*;
    match tag {
        Null(_) => 0,
        VarChar(v) | NChar(v) => v.len(),
        Blob(v) | MediumBlob(v) | VarBinary(v) | Geometry(v) => v.len(),
        Json(v) => serde_json::to_vec(v).unwrap().len(),
        _ => tag.ty().fixed_length(),
    }
}

fn get_col_data_len(
    col: &ColumnView,
    param_idx: usize,
    col_idx: usize,
    decimal_cache: &DecimalCache,
) -> RawResult<usize> {
    if check_col_is_null(col) {
        return Ok(0);
    }

    let mut len = 0;

    macro_rules! view_iter {
        ($view:ident) => {
            for val in $view.iter() {
                if let Some(v) = val {
                    len += v.len();
                }
            }
        };
    }

    use ColumnView::*;
    match col {
        VarChar(view) => view_iter!(view),
        NChar(view) => view_iter!(view),
        VarBinary(view) => view_iter!(view),
        Geometry(view) => view_iter!(view),
        Blob(view) => view_iter!(view),
        Decimal(_) | Decimal64(_) => {
            let Some(decimal_values) = decimal_cache.get(&(param_idx, col_idx)) else {
                return Err(taos_query::RawError::from_string(format!(
                    "missing cached decimal column, param_idx: {param_idx}, col_idx: {col_idx}"
                )));
            };
            for bytes in decimal_values.iter().flatten() {
                len += bytes.len();
            }
        }
        Json(_) => panic!("column does not support json type"),
        _ => len = col.as_ty().fixed_length() * col.len(),
    }

    Ok(len)
}

fn check_col_is_null(col: &ColumnView) -> bool {
    for val in col.iter() {
        if !val.is_null() {
            return false;
        }
    }
    true
}

fn write_fixed_headers(bytes: &mut [u8], req_id: ReqId, stmt_id: StmtId) {
    LittleEndian::write_u64(&mut bytes[REQ_ID_POS..], req_id);
    LittleEndian::write_u64(&mut bytes[STMT_ID_POS..], stmt_id);
    LittleEndian::write_u64(&mut bytes[ACTION_POS..], ACTION);
    LittleEndian::write_u16(&mut bytes[VERSION_POS..], VERSION);
    LittleEndian::write_i32(&mut bytes[COL_IDX_POS..], COL_IDX);
}

fn write_tbnames(bytes: &mut [u8], params: &[Stmt2BindParam], tbname_lens: &[u16]) {
    // Write TableNameLength
    let mut offset = 0;
    for len in tbname_lens {
        LittleEndian::write_u16(&mut bytes[offset..], *len);
        offset += 2;
    }

    // Write TableNameBuffer
    for param in params {
        let tbname = param.table_name().unwrap();
        let len = tbname.len();
        bytes[offset..offset + len].copy_from_slice(tbname.as_bytes());
        // Add 1 because the table name end with '\0'
        offset += len + 1;
    }
}

fn write_tags(bytes: &mut [u8], params: &[Stmt2BindParam], tag_lens: &[u32]) {
    // Write TagsDataLength
    let mut offset = 0;
    for len in tag_lens {
        LittleEndian::write_u32(&mut bytes[offset..], *len);
        offset += 4;
    }

    // Write TagsBuffer
    for param in params {
        for tag in param.tags().unwrap() {
            offset += write_tag(&mut bytes[offset..], tag);
        }
    }
}

fn write_tag(bytes: &mut [u8], tag: &Value) -> usize {
    let ty = tag.ty();
    let is_null = tag.is_null();
    let have_len = ty.fixed_length() == 0;
    let header_len = get_tc_header_len(1, have_len);

    let offset = header_len;
    let mut buf_len = 0;
    if !is_null {
        buf_len = ty.fixed_length();
        let val = tag.to_borrowed_value();

        // Write Buffer
        use BorrowedValue::*;
        match val {
            Bool(v) => bytes[offset] = v as _,
            TinyInt(v) => bytes[offset] = v as _,
            UTinyInt(v) => bytes[offset] = v,
            SmallInt(v) => LittleEndian::write_i16(&mut bytes[offset..], v as _),
            USmallInt(v) => LittleEndian::write_u16(&mut bytes[offset..], v),
            Int(v) => LittleEndian::write_i32(&mut bytes[offset..], v as _),
            UInt(v) => LittleEndian::write_u32(&mut bytes[offset..], v),
            BigInt(v) => LittleEndian::write_i64(&mut bytes[offset..], v as _),
            UBigInt(v) => LittleEndian::write_u64(&mut bytes[offset..], v),
            Float(v) => LittleEndian::write_f32(&mut bytes[offset..], v),
            Double(v) => LittleEndian::write_f64(&mut bytes[offset..], v),
            Timestamp(v) => LittleEndian::write_i64(&mut bytes[offset..], v.as_raw_i64() as _),
            VarChar(v) => {
                buf_len = v.len();
                bytes[offset..offset + v.len()].copy_from_slice(v.as_bytes());
            }
            NChar(v) => {
                buf_len = v.len();
                bytes[offset..offset + v.len()].copy_from_slice(v.as_bytes());
            }
            Json(v) | VarBinary(v) | Geometry(v) => {
                buf_len = v.len();
                bytes[offset..offset + v.len()].copy_from_slice(&v);
            }
            _ => unreachable!("Unsupported Type"),
        };

        // Write BufferLength
        LittleEndian::write_u32(&mut bytes[header_len - 4..], buf_len as _);
    }

    let total_len = header_len + buf_len;

    LittleEndian::write_u32(&mut bytes[TC_DATA_TOTAL_LENGTH_POS..], total_len as _);
    LittleEndian::write_u32(&mut bytes[TC_DATA_TYPE_POS..], ty as _);
    LittleEndian::write_u32(&mut bytes[TC_DATA_NUM_POS..], 1);

    if is_null {
        bytes[TC_DATA_IS_NULL_POS] = 1;
    }

    if have_len {
        // Write HaveLength
        bytes[TC_DATA_IS_NULL_POS + 1] = 1;
        // Write Length
        LittleEndian::write_u32(&mut bytes[TC_DATA_IS_NULL_POS + 2..], buf_len as _);
    }

    total_len
}

fn write_cols(
    bytes: &mut [u8],
    params: &[Stmt2BindParam],
    col_lens: &[u32],
    decimal_cache: &DecimalCache,
) -> RawResult<()> {
    // Write ColDataLength
    let mut offset = 0;
    for len in col_lens {
        LittleEndian::write_u32(&mut bytes[offset..], *len);
        offset += 4;
    }

    // Write ColBuffer
    for (param_idx, param) in params.iter().enumerate() {
        let cols = param.columns().unwrap();
        for (col_idx, col) in cols.iter().enumerate() {
            offset += write_col(&mut bytes[offset..], col, param_idx, col_idx, decimal_cache)?;
        }
    }

    Ok(())
}

fn write_col(
    bytes: &mut [u8],
    col: &ColumnView,
    param_idx: usize,
    col_idx: usize,
    decimal_cache: &DecimalCache,
) -> RawResult<usize> {
    let num = col.len();
    let ty = col.as_ty();
    let is_null = check_col_is_null(col);
    let have_len =
        ty.fixed_length() == 0 || matches!(col, ColumnView::Decimal(_) | ColumnView::Decimal64(_));
    let header_len = get_tc_header_len(num, have_len);
    let mut buf_offset = header_len;

    if is_null {
        // Write IsNull
        for b in bytes.iter_mut().skip(TC_DATA_IS_NULL_POS).take(num) {
            *b = 1;
        }
    } else {
        // Write IsNull, Length and Buffer
        let mut is_null_offset = TC_DATA_IS_NULL_POS;
        // TC_DATA_IS_NULL_POS + IsNull(num) + HaveLength(1)
        let mut len_offset = is_null_offset + num + 1;

        macro_rules! fixed_view_iter {
            ($view:ident, $ty:ty) => {
                for val in $view.iter() {
                    if val.is_none() {
                        bytes[is_null_offset] = 1;
                    }
                    let size = std::mem::size_of::<$ty>();
                    bytes[buf_offset..buf_offset + size]
                        .copy_from_slice(&val.unwrap_or_default().to_le_bytes());
                    buf_offset += size;
                    is_null_offset += 1;
                }
            };
        }

        macro_rules! variable_view_iter {
            ($view:ident) => {
                for val in $view.iter() {
                    let mut len = 0;
                    match val {
                        Some(v) => {
                            len = v.len();
                            bytes[buf_offset..buf_offset + len].copy_from_slice(v.as_bytes());
                            buf_offset += len;
                        }
                        None => bytes[is_null_offset] = 1,
                    }
                    LittleEndian::write_i32(&mut bytes[len_offset..], len as _);
                    is_null_offset += 1;
                    len_offset += 4;
                }
            };
        }

        use ColumnView::*;
        match col {
            Bool(view) => {
                for val in view.iter() {
                    match val {
                        Some(b) => bytes[buf_offset] = b as _,
                        None => bytes[is_null_offset] = 1,
                    }
                    buf_offset += 1;
                    is_null_offset += 1;
                }
            }
            Timestamp(view) => {
                for val in view.iter() {
                    let ts = match val {
                        Some(ts) => ts.as_raw_i64(),
                        None => {
                            bytes[is_null_offset] = 1;
                            0
                        }
                    };
                    LittleEndian::write_i64(&mut bytes[buf_offset..], ts);
                    buf_offset += 8;
                    is_null_offset += 1;
                }
            }
            TinyInt(view) => fixed_view_iter!(view, i8),
            UTinyInt(view) => fixed_view_iter!(view, u8),
            SmallInt(view) => fixed_view_iter!(view, i16),
            USmallInt(view) => fixed_view_iter!(view, u16),
            Int(view) => fixed_view_iter!(view, i32),
            UInt(view) => fixed_view_iter!(view, u32),
            BigInt(view) => fixed_view_iter!(view, i64),
            UBigInt(view) => fixed_view_iter!(view, u64),
            Float(view) => fixed_view_iter!(view, f32),
            Double(view) => fixed_view_iter!(view, f64),
            VarChar(view) => variable_view_iter!(view),
            NChar(view) => variable_view_iter!(view),
            Json(view) => variable_view_iter!(view),
            VarBinary(view) => variable_view_iter!(view),
            Geometry(view) => variable_view_iter!(view),
            Blob(view) => variable_view_iter!(view),
            Decimal(_) | Decimal64(_) => {
                let Some(decimal_values) = decimal_cache.get(&(param_idx, col_idx)) else {
                    return Err(taos_query::RawError::from_string(format!(
                        "missing cached decimal column, param_idx: {param_idx}, col_idx: {col_idx}"
                    )));
                };
                for val in decimal_values {
                    let mut len = 0;
                    match val {
                        Some(v) => {
                            len = v.len();
                            bytes[buf_offset..buf_offset + len].copy_from_slice(v);
                            buf_offset += len;
                        }
                        None => bytes[is_null_offset] = 1,
                    }
                    LittleEndian::write_i32(&mut bytes[len_offset..], len as _);
                    is_null_offset += 1;
                    len_offset += 4;
                }
            }
        }
    }

    let total_len = buf_offset;

    LittleEndian::write_u32(&mut bytes[TC_DATA_TOTAL_LENGTH_POS..], total_len as _);
    LittleEndian::write_u32(&mut bytes[TC_DATA_TYPE_POS..], ty as _);
    LittleEndian::write_u32(&mut bytes[TC_DATA_NUM_POS..], num as _);

    if have_len {
        // Write HaveLenght
        bytes[TC_DATA_IS_NULL_POS + num] = 1;
    }

    if !is_null {
        // Write BufferLength
        let buf_len = total_len - header_len;
        LittleEndian::write_u32(&mut bytes[header_len - 4..], buf_len as _);
    }

    Ok(total_len)
}

#[cfg(test)]
mod tests;
