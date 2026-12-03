mod cases {
    use super::*;

    use bytes::{BufMut, BytesMut};

    use super::super::*;
    use crate::common::decimal::Decimal;

    #[test]
    fn parse_decimal64_raw_block_test() -> anyhow::Result<()> {
        let mut bytes = BytesMut::new();

        // header
        bytes.extend_from_slice(
            Header {
                version: 3,
                length: 82,
                nrows: 1,
                ncols: 3,
                flag: 0,
                group_id: 0,
            }
            .as_bytes(),
        );
        // 28

        // schema (1+4) * 3
        bytes.extend_from_slice(
            DataType::new(Ty::Decimal64, 16 << 24 | 0 << 16 | 5 << 8 | 2).as_bytes(), // 123.45
        );
        bytes.extend_from_slice(
            DataType::new(Ty::Decimal64, 16 << 24 | 0 << 16 | 5 << 8 | 0).as_bytes(), // 12345
        );
        bytes.extend_from_slice(
            DataType::new(Ty::Decimal64, 16 << 24 | 0 << 16 | 5 << 8 | 5).as_bytes(), // 0.12345
        );
        // 43

        // length 4 * 3
        for _ in 0..3 {
            bytes.put_u32_ne(9);
        }

        // nums (1 + 8) * 3
        for _ in 0..3 {
            bytes.extend(NullBits::from_iter([false, false, false]).0);
            bytes.put_i64_ne(12345);
        }

        let block = RawBlock::parse_from_raw_block(bytes, Precision::Microsecond);
        let cols = block.column_views();
        let mut iter = cols.iter();

        let mut check_decimal = |precision: u8, scale: u8| {
            let col1 = iter.next();
            let Some(ColumnView::Decimal64(rows)) = col1 else {
                anyhow::bail!("not decimal type")
            };
            let Some(Some(decimal)) = rows.iter().next() else {
                anyhow::bail!("decimal row not found")
            };
            assert_eq!(
                decimal,
                Decimal {
                    data: 12345,
                    precision,
                    scale
                }
            );
            Ok(())
        };
        check_decimal(5, 2)?;
        check_decimal(5, 0)?;
        check_decimal(5, 5)?;

        Ok(())
    }

    #[test]
    fn parse_decimal_raw_block_test() -> anyhow::Result<()> {
        let mut bytes = BytesMut::new();

        // header
        bytes.extend_from_slice(
            Header {
                version: 3,
                length: 106,
                nrows: 1,
                ncols: 3,
                flag: 0,
                group_id: 0,
            }
            .as_bytes(),
        );
        // 28

        // schema (1+4) * 3
        bytes.extend_from_slice(
            DataType::new(Ty::Decimal, 16 << 24 | 0 << 16 | 5 << 8 | 2).as_bytes(), // 123.45
        );
        bytes.extend_from_slice(
            DataType::new(Ty::Decimal, 16 << 24 | 0 << 16 | 5 << 8 | 0).as_bytes(), // 12345
        );
        bytes.extend_from_slice(
            DataType::new(Ty::Decimal, 16 << 24 | 0 << 16 | 5 << 8 | 5).as_bytes(), // 0.12345
        );
        // 43

        // length 4 * 3
        for _ in 0..3 {
            bytes.put_u32_ne(9);
        }

        // nums (1 + 16) * 3
        for _ in 0..3 {
            bytes.extend(NullBits::from_iter([false, false, false]).0);
            bytes.put_i128_ne(12345);
        }

        let block = RawBlock::parse_from_raw_block(bytes, Precision::Microsecond);
        let cols = block.column_views();
        let mut iter = cols.iter();

        let mut check_decimal = |precision: u8, scale: u8| {
            let col1 = iter.next();
            let Some(ColumnView::Decimal(rows)) = col1 else {
                anyhow::bail!("not decimal type")
            };
            let Some(Some(decimal)) = rows.iter().next() else {
                anyhow::bail!("decimal row not found")
            };
            assert_eq!(
                decimal,
                Decimal {
                    data: 12345,
                    precision,
                    scale
                }
            );
            Ok(())
        };
        check_decimal(5, 2)?;
        check_decimal(5, 0)?;
        check_decimal(5, 5)?;

        Ok(())
    }

    #[test]
    fn parse_decimal_float_test() -> anyhow::Result<()> {
        let bytes = Bytes::from_static(&[
            1, 0, 0, 0, 79, 0, 0, 0, 1, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 128, 0, 0, 0, 0, 0, 0, 0, 0,
            9, 8, 0, 0, 0, 21, 2, 5, 0, 8, 4, 4, 0, 0, 0, 8, 0, 0, 0, 8, 0, 0, 0, 4, 0, 0, 0, 0,
            171, 120, 92, 155, 153, 1, 0, 0, 0, 57, 48, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0,
        ]);
        let block = RawBlock::parse_from_raw_block(bytes, Precision::Microsecond);
        let cols = block.column_views();
        let mut iter = cols.iter();
        while let Some(ColumnView::Decimal64(rows)) = iter.next() {
            let Some(Some(decimal)) = rows.iter().next() else {
                anyhow::bail!("decimal row not found")
            };
            assert_eq!(
                decimal,
                Decimal {
                    data: 12345,
                    precision: 5,
                    scale: 2
                }
            );
        }

        Ok(())
    }

    #[test]
    fn test_parse_blob_raw_block() -> anyhow::Result<()> {
        let mut bytes = BytesMut::new();

        // header
        bytes.extend_from_slice(
            Header {
                version: 3,
                length: 82,
                nrows: 1,
                ncols: 3,
                flag: 0,
                group_id: 0,
            }
            .as_bytes(),
        );

        // schema
        bytes.extend_from_slice(DataType::new(Ty::Blob, 0).as_bytes());
        bytes.extend_from_slice(DataType::new(Ty::Blob, 0).as_bytes());
        bytes.extend_from_slice(DataType::new(Ty::Blob, 0).as_bytes());

        // length
        bytes.put_u32_ne(8);
        bytes.put_u32_ne(0);
        bytes.put_u32_ne(7);

        // blobs
        bytes.put_i32_ne(0);
        bytes.put_u32_ne(4);
        bytes.put_slice(&[1, 2, 3, 4]);

        bytes.put_i32_le(-1);

        bytes.put_i32_ne(0);
        bytes.put_u32_ne(3);
        bytes.put_slice(&[2, 3, 3]);

        let block = RawBlock::parse_from_raw_block(bytes, Precision::Millisecond);
        let views = block.column_views();
        assert_eq!(views.len(), 3);

        if let Some(ColumnView::Blob(view)) = views.get(0) {
            assert_eq!(view.len(), 1);
            assert_eq!(view.to_vec(), [Some(vec![1, 2, 3, 4])]);
        } else {
            panic!("expected blob column");
        }

        if let Some(ColumnView::Blob(view)) = views.get(1) {
            assert_eq!(view.len(), 1);
            assert_eq!(view.to_vec(), [None]);
        } else {
            panic!("expected blob column");
        }

        if let Some(ColumnView::Blob(view)) = views.get(2) {
            assert_eq!(view.len(), 1);
            assert_eq!(view.to_vec(), [Some(vec![2, 3, 3])]);
        } else {
            panic!("expected blob column");
        }

        let offsets = block.get_col_data_offset_unchecked(0);
        assert_eq!(offsets, &[0]);

        let offsets = block.get_col_data_offset_unchecked(1);
        assert_eq!(offsets, &[-1]);

        let offsets = block.get_col_data_offset_unchecked(2);
        assert_eq!(offsets, &[0]);

        Ok(())
    }
}
