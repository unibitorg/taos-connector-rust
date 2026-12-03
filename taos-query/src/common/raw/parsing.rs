use super::*;

impl RawBlock {
    pub fn from_views(views: &[ColumnView], precision: Precision) -> Self {
        Self::parse_from_raw_block(views_to_raw_block(views), precision)
    }

    /// # Safety
    ///
    /// When using this with correct TDengine 3.x raw block pointer, it's safe.
    pub unsafe fn parse_from_ptr(ptr: *mut c_void, precision: Precision) -> Self {
        let header = &*(ptr as *const Header);
        let len = header.length as usize;
        let bytes = std::slice::from_raw_parts(ptr as *const u8, len);
        let bytes = Bytes::from(bytes.to_vec());
        Self::parse_from_raw_block(bytes, precision).with_layout(Layout::default())
    }

    /// # Safety
    ///
    /// When using this with correct TDengine 2.x block pointer, it's safe.
    #[allow(clippy::needless_range_loop)]
    pub unsafe fn parse_from_ptr_v2(
        ptr: *const *const c_void,
        fields: &[Field],
        lengths: &[u32],
        rows: usize,
        precision: Precision,
    ) -> Self {
        let mut bytes = Vec::new();
        for i in 0..fields.len() {
            let slice = ptr.add(i).read();
            bytes.extend_from_slice(std::slice::from_raw_parts(
                slice as *const u8,
                lengths[i] as usize * rows,
            ));
        }
        Self::parse_from_raw_block_v2(bytes, fields, lengths, rows, precision)
    }

    pub fn parse_from_raw_block_v2<T: Into<Bytes>>(
        bytes: T,
        fields: &[Field],
        lengths: &[u32],
        rows: usize,
        precision: Precision,
    ) -> Self {
        use bytes::BufMut;
        debug_assert_eq!(fields.len(), lengths.len());

        #[inline(always)]
        fn bool_is_null(v: *const bool) -> bool {
            unsafe { (v as *const u8).read_unaligned() == 0x02 }
        }
        #[inline(always)]
        fn tiny_int_is_null(v: *const i8) -> bool {
            unsafe { (v as *const u8).read_unaligned() == 0x80 }
        }
        #[inline(always)]
        fn small_int_is_null(v: *const i16) -> bool {
            unsafe { (v as *const u16).read_unaligned() == 0x8000 }
        }
        #[inline(always)]
        fn int_is_null(v: *const i32) -> bool {
            unsafe { (v as *const u32).read_unaligned() == 0x80000000 }
        }
        #[inline(always)]
        fn big_int_is_null(v: *const i64) -> bool {
            unsafe { (v as *const u64).read_unaligned() == 0x8000000000000000 }
        }
        #[inline(always)]
        fn u_tiny_int_is_null(v: *const u8) -> bool {
            unsafe { v.read_unaligned() == 0xFF }
        }
        #[inline(always)]
        fn u_small_int_is_null(v: *const u16) -> bool {
            unsafe { v.read_unaligned() == 0xFFFF }
        }
        #[inline(always)]
        fn u_int_is_null(v: *const u32) -> bool {
            unsafe { v.read_unaligned() == 0xFFFFFFFF }
        }
        #[inline(always)]
        fn u_big_int_is_null(v: *const u64) -> bool {
            unsafe { v.read_unaligned() == 0xFFFFFFFFFFFFFFFF }
        }
        #[inline(always)]
        fn float_is_null(v: *const f32) -> bool {
            unsafe { (v as *const u32).read_unaligned() == 0x7FF00000 }
        }
        #[inline(always)]
        fn double_is_null(v: *const f64) -> bool {
            unsafe { (v as *const u64).read_unaligned() == 0x7FFFFF0000000000 }
        }

        let layout = Rc::new(AtomicU32::new(
            Layout::INLINE_DEFAULT.with_schema_changed().as_inner(),
        ));

        let bytes = bytes.into();
        let cols = fields.len();

        let mut schemas_bytes =
            bytes::BytesMut::with_capacity(cols * std::mem::size_of::<DataType>());
        for field in fields.iter() {
            schemas_bytes.put(field.to_column_schema().as_bytes());
        }
        let schemas = Schemas::from(schemas_bytes);

        let mut data_lengths = LengthsMut::new(cols);

        let mut columns = Vec::new();

        let mut offset = 0;

        for (i, (field, length)) in fields.iter().zip(lengths).enumerate() {
            macro_rules! _primitive_view {
                ($ty:ident, $prim:ty) => {{
                    debug_assert_eq!(field.bytes(), *length);
                    // column start
                    let start = offset;
                    // column end
                    offset += rows * std::mem::size_of::<$prim>() as usize;
                    // byte slice from start to end: `[start, end)`.
                    let data = bytes.slice(start..offset);
                    let nulls = NullBits::from_iter((0..rows).map(|row| unsafe {
                        paste::paste! { [<$ty:snake _is_null>] (
                            data
                                .as_ptr()
                                .offset(row as isize * std::mem::size_of::<$prim>() as isize)
                                as *const $prim,
                        ) }
                    }));

                    // Set data lengths for v3-compatible block.
                    data_lengths[i] = data.len() as u32;

                    // build column view
                    let column = paste::paste! { ColumnView::$ty([<$ty View>] { nulls, data }) };
                    columns.push(column);
                }};
            }

            match field.ty() {
                Ty::Null => unreachable!(),
                Ty::Bool => _primitive_view!(Bool, bool),
                Ty::TinyInt => _primitive_view!(TinyInt, i8),
                Ty::SmallInt => _primitive_view!(SmallInt, i16),
                Ty::Int => _primitive_view!(Int, i32),
                Ty::BigInt => _primitive_view!(BigInt, i64),
                Ty::UTinyInt => _primitive_view!(UTinyInt, u8),
                Ty::USmallInt => _primitive_view!(USmallInt, u16),
                Ty::UInt => _primitive_view!(UInt, u32),
                Ty::UBigInt => _primitive_view!(UBigInt, u64),
                Ty::Float => _primitive_view!(Float, f32),
                Ty::Double => _primitive_view!(Double, f64),
                Ty::VarChar => {
                    let start = offset;
                    offset += *length as usize * rows;
                    let data = bytes.slice(start..offset);
                    let data_ptr = data.as_ptr();

                    let offsets = Offsets::from_offsets((0..rows).map(|row| unsafe {
                        let offset = row as i32 * *length as i32;
                        let ptr = data_ptr.offset(offset as isize);
                        let len = (ptr as *const u16).read_unaligned();
                        if len == 1 && *ptr.offset(2) == 0xFF {
                            -1
                        } else {
                            offset
                        }
                    }));

                    columns.push(ColumnView::VarChar(VarCharView { offsets, data }));

                    data_lengths[i] = *length * rows as u32;
                }
                Ty::Timestamp => {
                    // column start
                    let start = offset;
                    // column end
                    offset += rows * std::mem::size_of::<i64>();
                    // byte slice from start to end: `[start, end)`.
                    let data = bytes.slice(start..offset);
                    let nulls = (0..rows)
                        .map(|row| unsafe {
                            big_int_is_null(
                                &(data
                                    .as_ptr()
                                    .offset(row as isize * std::mem::size_of::<i64>() as isize)
                                    as *const i64)
                                    .read_unaligned() as _,
                            )
                        })
                        .collect();

                    // Set data lengths for v3-compatible block.
                    data_lengths[i] = data.len() as u32;

                    // build column view
                    let column = ColumnView::Timestamp(TimestampView {
                        nulls,
                        data,
                        precision,
                    });
                    columns.push(column);
                }
                Ty::NChar => {
                    let start = offset;
                    offset += *length as usize * rows;
                    let data = bytes.slice(start..offset);
                    let data_ptr = data.as_ptr();

                    let offsets = Offsets::from_offsets((0..rows).map(|row| unsafe {
                        let offset = row as i32 * *length as i32;
                        let ptr = data_ptr.offset(offset as isize);
                        let len = (ptr as *const u16).read_unaligned();
                        if len == 4 && (ptr.offset(2) as *const u32).read_unaligned() == 0xFFFFFFFF
                        {
                            -1
                        } else {
                            offset
                        }
                    }));

                    columns.push(ColumnView::NChar(NCharView {
                        offsets,
                        data,
                        is_chars: UnsafeCell::new(false),
                        version: Version::V2,
                        layout: layout.clone(),
                    }));

                    data_lengths[i] = *length * rows as u32;
                }
                Ty::Json => {
                    let start = offset;
                    offset += *length as usize * rows;
                    let data = bytes.slice(start..offset);
                    let data_ptr = data.as_ptr();

                    let offsets = Offsets::from_offsets((0..rows).map(|row| unsafe {
                        let offset = row as i32 * *length as i32;
                        let ptr = data_ptr.offset(offset as isize);
                        let len = (ptr as *const u16).read_unaligned();
                        if len == 4 && (ptr.offset(2) as *const u32).read_unaligned() == 0xFFFFFFFF
                        {
                            -1
                        } else {
                            offset
                        }
                    }));

                    columns.push(ColumnView::Json(JsonView { offsets, data }));

                    data_lengths[i] = *length * rows as u32;
                }
                _ => todo!(),
            }
        }

        Self {
            layout,
            version: Version::V2,
            data: Cell::new(bytes),
            rows,
            cols,
            schemas,
            lengths: data_lengths.into_lengths(),
            precision,
            database: None,
            table: None,
            fields: fields.iter().map(|s| s.name().to_string()).collect(),
            columns,
            group_id: 0,
            tz: None,
        }
    }

    pub fn parse_from_raw_block<T: Into<Bytes>>(bytes: T, precision: Precision) -> Self {
        let schema_start: usize = std::mem::size_of::<Header>();

        let layout = Rc::new(AtomicU32::new(Layout::INLINE_DEFAULT.as_inner()));

        let bytes = bytes.into();
        let ptr = bytes.as_ptr();

        let header = unsafe { &*(ptr as *const Header) };

        let rows = header.nrows();
        let cols = header.ncols();
        let len = header.len();
        debug_assert_eq!(bytes.len(), len);
        let group_id = header.group_id;

        let schema_end = schema_start + cols * std::mem::size_of::<DataType>();
        let schemas = Schemas::from(bytes.slice(schema_start..schema_end));

        let lengths_end = schema_end + std::mem::size_of::<u32>() * cols;
        let lengths = Lengths::from(bytes.slice(schema_end..lengths_end));

        let mut data_offset = lengths_end;
        let mut columns = Vec::with_capacity(cols);
        for col in 0..cols {
            let length = unsafe { lengths.get_unchecked(col) } as usize;
            let schema = unsafe { schemas.get_unchecked(col) };

            macro_rules! _primitive_value {
                ($ty:ident, $prim:ty) => {{
                    let o1 = data_offset;
                    let o2 = data_offset + ((rows + 7) >> 3); // bitmap len
                    data_offset = o2 + rows * std::mem::size_of::<$prim>();
                    let nulls = bytes.slice(o1..o2);
                    let data = bytes.slice(o2..data_offset);
                    ColumnView::$ty(paste::paste! {[<$ty View>] {
                        nulls: NullBits(nulls),
                        data,
                    }})
                }};
            }

            macro_rules! _variable_value {
                ($ty:ident) => {{
                    let o1 = data_offset;
                    let o2 = data_offset + std::mem::size_of::<i32>() * rows;
                    data_offset = o2 + length;
                    let offsets = Offsets::from(bytes.slice(o1..o2));
                    let data = bytes.slice(o2..data_offset);
                    ColumnView::$ty(paste::paste! {[<$ty View>] {
                        offsets,
                        data,
                    }})
                }};
            }

            macro_rules! _decimal_value {
                ($ty:expr, $prim:ty) => {{
                    let o1 = data_offset;
                    let o2 = data_offset + ((rows + 7) >> 3); // null bitmap len.
                    data_offset = o2 + rows * std::mem::size_of::<$prim>();
                    let nulls = bytes.slice(o1..o2);
                    let data = bytes.slice(o2..data_offset);
                    $ty(DecimalView::new(
                        NullBits(nulls),
                        data,
                        schema.as_prec_scale_unchecked(),
                    ))
                }};
            }

            let column = match schema.ty() {
                Ty::Null => unreachable!("raw block does not contains type NULL"),
                Ty::Bool => _primitive_value!(Bool, i8),
                Ty::TinyInt => _primitive_value!(TinyInt, i8),
                Ty::SmallInt => _primitive_value!(SmallInt, i16),
                Ty::Int => _primitive_value!(Int, i32),
                Ty::BigInt => _primitive_value!(BigInt, i64),
                Ty::UTinyInt => _primitive_value!(UTinyInt, u8),
                Ty::USmallInt => _primitive_value!(USmallInt, u16),
                Ty::UInt => _primitive_value!(UInt, u32),
                Ty::UBigInt => _primitive_value!(UBigInt, u64),
                Ty::Float => _primitive_value!(Float, f32),
                Ty::Double => _primitive_value!(Double, f64),
                Ty::VarChar => _variable_value!(VarChar),
                Ty::VarBinary => _variable_value!(VarBinary),
                Ty::Geometry => _variable_value!(Geometry),
                Ty::Json => _variable_value!(Json),
                Ty::Blob => _variable_value!(Blob),
                Ty::Decimal => _decimal_value!(ColumnView::Decimal, i128),
                Ty::Decimal64 => _decimal_value!(ColumnView::Decimal64, i64),
                Ty::Timestamp => {
                    let o1 = data_offset;
                    let o2 = data_offset + ((rows + 7) >> 3);
                    data_offset = o2 + rows * std::mem::size_of::<i64>();
                    let nulls = bytes.slice(o1..o2);
                    let data = bytes.slice(o2..data_offset);
                    ColumnView::Timestamp(TimestampView {
                        nulls: NullBits(nulls),
                        data,
                        precision,
                    })
                }
                Ty::NChar => {
                    let o1 = data_offset;
                    let o2 = data_offset + std::mem::size_of::<i32>() * rows;
                    data_offset = o2 + length;
                    let offsets = Offsets::from(bytes.slice(o1..o2));
                    let data = bytes.slice(o2..data_offset);
                    ColumnView::NChar(NCharView {
                        offsets,
                        data,
                        is_chars: UnsafeCell::new(true),
                        version: Version::V3,
                        layout: layout.clone(),
                    })
                }
                ty => unreachable!("unsupported type: {ty}"),
            };
            columns.push(column);
            debug_assert!(data_offset <= len);
        }

        RawBlock {
            layout,
            version: Version::V3,
            data: Cell::new(bytes),
            rows,
            cols,
            precision,
            group_id,
            schemas,
            lengths,
            database: None,
            table: None,
            fields: Vec::new(),
            columns,
            tz: None,
        }
    }

    pub fn parse_from_multi_raw_block<T: Into<Bytes>>(
        bytes: T,
    ) -> Result<VecDeque<Self>, std::io::Error> {
        use byteorder::ReadBytesExt;

        let mut cursor = MultiBlockCursor::new(Cursor::new(bytes.into()));
        let code = cursor.read_i32::<byteorder::LittleEndian>()?;
        let message = cursor.get_str()?;
        if code != 0 {
            return Err(std::io::Error::other(message));
        }

        cursor.read_u64::<byteorder::LittleEndian>()?; //skip msg id
        cursor.read_u16::<byteorder::LittleEndian>()?; //skip meta type
        cursor.read_u32::<byteorder::LittleEndian>()?; //skip raw block length

        // skip header
        cursor.skip_head()?;

        let block_num = cursor.read_i32::<byteorder::LittleEndian>()?;
        let with_table_name: bool = cursor.read_u8()? != 0; // withTableName
        cursor.read_u8()?; // skip withSchema, always true

        let mut raw_block_queue = VecDeque::with_capacity(block_num as usize);
        for _ in 0..block_num {
            let block_total_len = cursor.parse_variable_byte_integer()?;
            let cur_position = cursor.position() + 17;
            cursor.set_position(cur_position);
            let precision = cursor.read_u8()?;

            // parse block data
            let block_start_pos = cursor.position() as usize;
            let block_end_pos = cursor.position() + block_total_len as u64 - 18;

            let bytes = cursor
                .get_ref()
                .slice(block_start_pos..block_end_pos as usize);
            let mut raw_block = RawBlock::parse_from_raw_block(bytes, precision.into());

            cursor.set_position(block_end_pos);

            // parse block schema
            let cols = cursor.parse_zigzag_variable_byte_integer()?;
            cursor.parse_zigzag_variable_byte_integer()?; // skip version

            let mut fields = Vec::new();
            for _ in 0..cols {
                let field = cursor.parse_schema()?;
                fields.push(field);
            }
            if with_table_name {
                raw_block.with_table_name(cursor.parse_name()?);
            }
            raw_block.with_field_names(fields.iter());
            raw_block_queue.push_back(raw_block);
        }

        Ok(raw_block_queue)
    }
}
