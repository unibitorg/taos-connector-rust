mod cases {
    use super::*;

    use std::borrow::Cow;

    use super::super::*;
    use crate::common::decimal::Decimal;

    #[test]
    fn test_column_view_null() {
        let null_value = Value::Null(Ty::Int);
        let null_column_view = ColumnView::from(null_value);
        assert_eq!(null_column_view.len(), 1);
        assert_eq!(null_column_view.as_ty(), Ty::Int);
    }

    #[test]
    fn test_column_view_bool() {
        let bool_value = Value::Bool(true);
        let bool_column_view = ColumnView::from(bool_value);
        assert_eq!(bool_column_view.len(), 1);
        assert_eq!(bool_column_view.as_ty(), Ty::Bool);
        assert_eq!(ColumnView::null(1, Ty::Bool).len(), 1);
        assert_eq!(bool_column_view.max_variable_length(), 1);
        println!("{:?}", bool_column_view.slice(0..1));
        println!("{:?}", bool_column_view.cast(Ty::TinyInt).unwrap());
        println!("{:?}", bool_column_view.cast(Ty::SmallInt).unwrap());
        println!("{:?}", bool_column_view.cast(Ty::Int).unwrap());
        println!("{:?}", bool_column_view.cast(Ty::BigInt).unwrap());
        println!("{:?}", bool_column_view.cast(Ty::UTinyInt).unwrap());
        println!("{:?}", bool_column_view.cast(Ty::USmallInt).unwrap());
        println!("{:?}", bool_column_view.cast(Ty::UInt).unwrap());
        println!("{:?}", bool_column_view.cast(Ty::UBigInt).unwrap());
        println!("{:?}", bool_column_view.cast(Ty::Float).unwrap());
        println!("{:?}", bool_column_view.cast(Ty::Double).unwrap());
        println!("{:?}", bool_column_view.cast(Ty::VarChar).unwrap());
        println!("{:?}", bool_column_view.cast(Ty::NChar).unwrap());
    }

    #[test]
    fn test_concat_iter() {
        let values = [
            BorrowedValue::Int(7),
            BorrowedValue::UInt(8),
            BorrowedValue::Int(9),
        ];

        let column_view_int = ColumnView::from(vec![1, 2, 3]);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::Bool);
        assert_eq!(res.len(), 6);
        let column_view_int = ColumnView::from(vec![1, 2, 3]);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::Bool);
        assert_eq!(res.len(), 6);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::TinyInt);
        assert_eq!(res.len(), 6);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::SmallInt);
        assert_eq!(res.len(), 6);
        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::TinyInt);
        assert_eq!(res.len(), 6);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::SmallInt);
        assert_eq!(res.len(), 6);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::Int);
        assert_eq!(res.len(), 6);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::BigInt);
        assert_eq!(res.len(), 6);
        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::Int);
        assert_eq!(res.len(), 6);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::BigInt);
        assert_eq!(res.len(), 6);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::UTinyInt);
        assert_eq!(res.len(), 6);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::USmallInt);
        assert_eq!(res.len(), 6);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::UInt);
        assert_eq!(res.len(), 6);
        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::UTinyInt);
        assert_eq!(res.len(), 6);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::USmallInt);
        assert_eq!(res.len(), 6);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::UInt);
        assert_eq!(res.len(), 6);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::UBigInt);
        assert_eq!(res.len(), 6);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::Float);
        assert_eq!(res.len(), 6);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::Double);
        assert_eq!(res.len(), 6);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::VarChar);
        assert_eq!(res.len(), 6);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::NChar);
        assert_eq!(res.len(), 6);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::Json);
        assert_eq!(res.len(), 6);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::VarBinary);
        assert_eq!(res.len(), 6);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::Blob);
        assert_eq!(res.len(), 6);

        let res = column_view_int.concat_iter(values.iter().cloned(), Ty::Geometry);
        assert_eq!(res.len(), 6);
    }

    #[test]
    fn decimal_column_view_test() -> anyhow::Result<()> {
        let view = ColumnView::from_decimal([Some(12345), None, Some(333)], 10, 2);
        assert_eq!(format!("{view:?}"), "Decimal([Some(Decimal { data: 12345, precision: 10, scale: 2 }), None, Some(Decimal { data: 333, precision: 10, scale: 2 })])");
        assert_eq!(view.len(), 3);
        assert_eq!(view.max_variable_length(), 16);
        assert!(!unsafe { view.is_null_unchecked(0) });
        assert!(unsafe { view.is_null_unchecked(1) });
        assert!(!unsafe { view.is_null_unchecked(2) });
        assert_eq!(
            view.get(0),
            Some(BorrowedValue::Decimal(Decimal::new(12345, 10, 2)))
        );
        assert_eq!(view.get(1), Some(BorrowedValue::Null(Ty::Decimal)));
        assert_eq!(
            view.get(2),
            Some(BorrowedValue::Decimal(Decimal::new(333, 10, 2)))
        );
        let slice = view.slice(1..3).unwrap();
        assert_eq!(slice.len(), 2);
        assert_eq!(slice.get(0), Some(BorrowedValue::Null(Ty::Decimal)));
        assert_eq!(
            slice.get(1),
            Some(BorrowedValue::Decimal(Decimal::new(333, 10, 2)))
        );

        let view = ColumnView::from_decimal64([Some(12345), None, Some(333)], 10, 0);
        assert_eq!(format!("{view:?}"), "Decimal64([Some(Decimal { data: 12345, precision: 10, scale: 0 }), None, Some(Decimal { data: 333, precision: 10, scale: 0 })])");
        assert_eq!(view.len(), 3);
        assert_eq!(view.max_variable_length(), 8);
        assert!(!unsafe { view.is_null_unchecked(0) });
        assert!(unsafe { view.is_null_unchecked(1) });
        assert!(!unsafe { view.is_null_unchecked(2) });
        assert_eq!(
            view.get(0),
            Some(BorrowedValue::Decimal64(Decimal::new(12345, 10, 0)))
        );
        assert_eq!(view.get(1), Some(BorrowedValue::Null(Ty::Decimal64)));
        assert_eq!(
            view.get(2),
            Some(BorrowedValue::Decimal64(Decimal::new(333, 10, 0)))
        );
        let slice = view.slice(1..3).unwrap();
        assert_eq!(slice.len(), 2);
        assert_eq!(slice.get(0), Some(BorrowedValue::Null(Ty::Decimal64)));
        assert_eq!(
            slice.get(1),
            Some(BorrowedValue::Decimal64(Decimal::new(333, 10, 0)))
        );

        Ok(())
    }

    #[test]
    fn any_to_decimal_view() {
        let schema = DataType::from_str("DECIMAL(10,2)").unwrap();
        assert_eq!(schema.to_string(), "DECIMAL(10,2)");
        let view = ColumnView::from_bools(vec![true, false, true]);
        let decimal_view = view.cast_with_schema(&schema).unwrap();
        assert_eq!(decimal_view.get(0).unwrap().to_string().unwrap(), "1.00");

        let view = ColumnView::from_tiny_ints(vec![1, 2, 3]);
        let decimal_view = view.cast_with_schema(&schema).unwrap();
        assert_eq!(decimal_view.get(0).unwrap().to_string().unwrap(), "1.00");

        let view = ColumnView::from_small_ints(vec![1, 2, 3]);
        let decimal_view = view.cast_with_schema(&schema).unwrap();
        assert_eq!(decimal_view.get(0).unwrap().to_string().unwrap(), "1.00");

        let view = ColumnView::from_ints(vec![1, 2, 3]);
        let decimal_view = view.cast_with_schema(&schema).unwrap();
        assert_eq!(decimal_view.get(0).unwrap().to_string().unwrap(), "1.00");

        let view = ColumnView::from_big_ints(vec![1, 2, 3]);
        let decimal_view = view.cast_with_schema(&schema).unwrap();
        assert_eq!(decimal_view.get(0).unwrap().to_string().unwrap(), "1.00");

        let view = ColumnView::from_unsigned_tiny_ints(vec![1, 2, 3]);
        let decimal_view = view.cast_with_schema(&schema).unwrap();
        assert_eq!(decimal_view.get(0).unwrap().to_string().unwrap(), "1.00");

        let view = ColumnView::from_unsigned_small_ints(vec![1, 2, 3]);
        let decimal_view = view.cast_with_schema(&schema).unwrap();
        assert_eq!(decimal_view.get(0).unwrap().to_string().unwrap(), "1.00");

        let view = ColumnView::from_unsigned_ints(vec![1, 2, 3]);
        let decimal_view = view.cast_with_schema(&schema).unwrap();
        assert_eq!(decimal_view.get(0).unwrap().to_string().unwrap(), "1.00");

        let view = ColumnView::from_unsigned_big_ints(vec![1, 2, 3]);
        let decimal_view = view.cast_with_schema(&schema).unwrap();
        assert_eq!(decimal_view.get(0).unwrap().to_string().unwrap(), "1.00");

        let view = ColumnView::from_floats(vec![1.23f32, 2.0, 3.0]);
        let decimal_view = view.cast_with_schema(&schema).unwrap();
        assert_eq!(decimal_view.get(0).unwrap().to_string().unwrap(), "1.23");

        let view = ColumnView::from_doubles(vec![1.23f64, 2.0, 3.0]);
        let decimal_view = view.cast_with_schema(&schema).unwrap();
        assert_eq!(
            dbg!(decimal_view.get(0)).unwrap().to_string().unwrap(),
            "1.23"
        );

        let view = ColumnView::from_varchar(vec!["1.23", "2.0", "3.0"]);
        let decimal_view = view.cast_with_schema(&schema).unwrap();
        assert_eq!(decimal_view.get(0).unwrap().to_string().unwrap(), "1.23");

        let view = ColumnView::from_nchar(vec!["1.23", "2.0", "3.0"]);
        let decimal_view = view.cast_with_schema(&schema).unwrap();
        assert_eq!(decimal_view.get(0).unwrap().to_string().unwrap(), "1.23");

        let view = ColumnView::from_millis_timestamp(vec![1234567890]);
        let decimal_view = view.cast_with_schema(&schema).unwrap();
        assert_eq!(
            decimal_view.get(0).unwrap().to_string().unwrap(),
            "1234567890.00"
        );

        let view = ColumnView::from_decimal(vec![12345], 10, 1);
        let decimal_view = view.cast_with_schema(&schema).unwrap();
        assert_eq!(decimal_view.get(0).unwrap().to_string().unwrap(), "1234.50");

        let view = ColumnView::from_decimal64(vec![12345], 10, 1);
        let decimal_view = view.cast_with_schema(&schema).unwrap();
        assert_eq!(decimal_view.get(0).unwrap().to_string().unwrap(), "1234.50");

        let view = ColumnView::from_json(vec![serde_json::json!({"key": "value"}).to_string()]);
        let decimal_view = view.cast_with_schema(&schema);
        assert!(decimal_view.is_err());

        let view = ColumnView::from_bytes(vec![bytes::Bytes::from("test")]);
        let decimal_view = view.cast_with_schema(&schema);
        assert!(decimal_view.is_err());

        let view = ColumnView::from_geobytes(vec!["", ""]);
        let decimal_view = view.cast_with_schema(&schema);
        assert!(decimal_view.is_err());

        let view = ColumnView::from_blob_bytes(vec!["", ""]);
        let decimal_view = view.cast_with_schema(&schema);
        assert!(decimal_view.is_err());
    }

    #[test]
    fn test_blob_column_view() -> anyhow::Result<()> {
        let view = ColumnView::from_blob_bytes::<Vec<u8>, _, _, _>([
            Some(vec![1, 2, 3, 4]),
            None,
            Some(vec![2, 3, 3]),
        ]);

        assert_eq!(view.as_ty(), Ty::Blob);
        assert_eq!(view.len(), 3);
        assert_eq!(view.max_variable_length(), 4);
        assert_eq!(
            format!("{view:?}"),
            "Blob([Some([1, 2, 3, 4]), None, Some([2, 3, 3])])"
        );

        assert!(!view.as_raw_ptr().is_null());

        unsafe {
            assert!(!view.is_null_unchecked(0));
            assert!(view.is_null_unchecked(1));
            assert!(!view.is_null_unchecked(2));
        }

        assert_eq!(
            view.get(0),
            Some(BorrowedValue::Blob(Cow::from(vec![1, 2, 3, 4])))
        );
        assert_eq!(view.get(1), Some(BorrowedValue::Null(Ty::Blob)));
        assert_eq!(
            view.get(2),
            Some(BorrowedValue::Blob(Cow::from(vec![2, 3, 3])))
        );

        unsafe {
            assert_eq!(
                view.get_ref_unchecked(0),
                BorrowedValue::Blob(Cow::from(vec![1, 2, 3, 4]))
            );
            assert_eq!(view.get_ref_unchecked(1), BorrowedValue::Null(Ty::Blob));
            assert_eq!(
                view.get_ref_unchecked(2),
                BorrowedValue::Blob(Cow::from(vec![2, 3, 3]))
            );
        }

        unsafe {
            let (ty, size, ptr) = view.get_raw_value_unchecked(0);
            assert_eq!(ty, Ty::Blob);
            assert_eq!(size, 4);
            assert!(!ptr.is_null());

            let (ty, size, ptr) = view.get_raw_value_unchecked(1);
            assert_eq!(ty, Ty::Blob);
            assert_eq!(size, 0);
            assert!(ptr.is_null());

            let (ty, size, ptr) = view.get_raw_value_unchecked(2);
            assert_eq!(ty, Ty::Blob);
            assert_eq!(size, 3);
            assert!(!ptr.is_null());
        }

        Ok(())
    }
}
