mod cases {
    use super::super::*;

    #[test]
    fn test_stmt2_calc_col_lens_decimal64_use_variable_length() {
        let mut buffer = b"99.98761.0234".to_vec();
        let mut length = vec![7, 6];
        let mut is_null = vec![0, 0];
        let c1 = new_bind!(Ty::Decimal64, buffer, length, is_null);

        let mut col = vec![c1];
        let mut cols = vec![col.as_mut_ptr()];
        let bindv = TAOS_STMT2_BINDV {
            count: 1,
            tbnames: ptr::null_mut(),
            tags: ptr::null_mut(),
            bind_cols: cols.as_mut_ptr(),
        };

        let (len, data_lens, total_lens, buf_lens) =
            bindv.calc_tag_or_col_lens(bindv.bind_cols, 1).unwrap();
        assert_eq!(buf_lens, vec![13]);
        assert_eq!(total_lens, vec![40]);
        assert_eq!(data_lens, vec![40]);
        assert_eq!(len, 40);
    }

    #[test]
    fn test_stmt2_calc_col_lens_decimal_use_variable_length_with_null_and_scientific() {
        let mut buffer = b"1234567890.12345678901231.23e+5".to_vec();
        let mut length = vec![24, 0, 7];
        let mut is_null = vec![0, 1, 0];
        let c1 = new_bind!(Ty::Decimal, buffer, length, is_null);

        let mut col = vec![c1];
        let mut cols = vec![col.as_mut_ptr()];
        let bindv = TAOS_STMT2_BINDV {
            count: 1,
            tbnames: ptr::null_mut(),
            tags: ptr::null_mut(),
            bind_cols: cols.as_mut_ptr(),
        };

        let (len, data_lens, total_lens, buf_lens) =
            bindv.calc_tag_or_col_lens(bindv.bind_cols, 1).unwrap();
        assert_eq!(buf_lens, vec![31]);
        assert_eq!(total_lens, vec![63]);
        assert_eq!(data_lens, vec![63]);
        assert_eq!(len, 63);
    }

    #[test]
    fn test_stmt2_write_cols_all_null_varbinary_keeps_length_slot() {
        let mut ts_buffer = vec![1739521477831i64, 1739521477832];
        let mut ts_length = vec![8, 8];
        let mut ts_is_null = vec![0, 0];
        let ts = new_bind!(Ty::Timestamp, ts_buffer, ts_length, ts_is_null);

        let mut c1_is_null = vec![1, 1];
        let c1 = TAOS_STMT2_BIND {
            buffer_type: Ty::VarBinary as _,
            buffer: ptr::null_mut(),
            length: ptr::null_mut(),
            is_null: c1_is_null.as_mut_ptr(),
            num: c1_is_null.len() as _,
        };

        let mut c2_buffer = vec![10i32, 11];
        let mut c2_length = vec![4, 4];
        let mut c2_is_null = vec![0, 0];
        let c2 = new_bind!(Ty::Int, c2_buffer, c2_length, c2_is_null);

        let mut col = vec![ts, c1, c2];
        let mut cols = vec![col.as_mut_ptr()];
        let bindv = TAOS_STMT2_BINDV {
            count: 1,
            tbnames: ptr::null_mut(),
            tags: ptr::null_mut(),
            bind_cols: cols.as_mut_ptr(),
        };

        let bytes = bindv.to_bytes(1, 1, 0, 3).unwrap();
        let payload = &bytes[HEADER_LEN..];
        let cols_offset = LittleEndian::read_u32(&payload[COLS_OFFSET_POS..]) as usize;
        let cols_data = &payload[cols_offset..];

        let table_len = LittleEndian::read_u32(&cols_data[0..4]) as usize;
        let ts_total = LittleEndian::read_u32(&cols_data[4..8]) as usize;
        let c1_pos = 4 + ts_total;
        let c1_total = LittleEndian::read_u32(&cols_data[c1_pos..c1_pos + 4]) as usize;
        let c2_pos = c1_pos + c1_total;
        let c2_total = LittleEndian::read_u32(&cols_data[c2_pos..c2_pos + 4]) as usize;

        assert_eq!(ts_total, 35);
        assert_eq!(c1_total, 27);
        assert_eq!(c2_total, 27);
        assert_eq!(table_len, ts_total + c1_total + c2_total);
    }
}
