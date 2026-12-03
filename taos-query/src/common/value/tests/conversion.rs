mod cases {
    use super::super::*;

    #[test]
    fn test_borrowed_value_to_native() {
        let tiny_int_value = BorrowedValue::TinyInt(42);
        assert_eq!(tiny_int_value.to_i8(), Some(42));
        assert_eq!(tiny_int_value.to_i16(), Some(42));
        assert_eq!(tiny_int_value.to_i32(), Some(42));
        assert_eq!(tiny_int_value.to_i64(), Some(42));
        assert_eq!(tiny_int_value.to_u8(), Some(42));
        assert_eq!(tiny_int_value.to_u16(), Some(42));
        assert_eq!(tiny_int_value.to_u32(), Some(42));
        assert_eq!(tiny_int_value.to_u64(), Some(42));

        let float_value = BorrowedValue::Float(3.14);
        println!("float_value: {:?}", float_value.to_f32());
        println!("float_value: {:?}", float_value.to_f64());
    }

    #[test]
    fn test_ty() {
        let null_value = BorrowedValue::Null(Ty::Int);
        assert_eq!(null_value.ty(), Ty::Int);

        let bool_value = BorrowedValue::Bool(true);
        assert_eq!(bool_value.ty(), Ty::Bool);

        let tiny_int_value = BorrowedValue::TinyInt(42);
        assert_eq!(tiny_int_value.ty(), Ty::TinyInt);

        let small_int_value = BorrowedValue::SmallInt(1000);
        assert_eq!(small_int_value.ty(), Ty::SmallInt);

        let int_value = BorrowedValue::Int(-500);
        assert_eq!(int_value.ty(), Ty::Int);

        let big_int_value = BorrowedValue::BigInt(1234567890);
        assert_eq!(big_int_value.ty(), Ty::BigInt);

        let utiny_int_value = BorrowedValue::UTinyInt(42);
        assert_eq!(utiny_int_value.ty(), Ty::UTinyInt);

        let usmall_int_value = BorrowedValue::USmallInt(1000);
        assert_eq!(usmall_int_value.ty(), Ty::USmallInt);

        let uint_value = BorrowedValue::UInt(5000);
        assert_eq!(uint_value.ty(), Ty::UInt);

        let ubig_int_value = BorrowedValue::UBigInt(1234567890);
        assert_eq!(ubig_int_value.ty(), Ty::UBigInt);

        let float_value = BorrowedValue::Float(3.14);
        assert_eq!(float_value.ty(), Ty::Float);

        let double_value = BorrowedValue::Double(2.71828);
        assert_eq!(double_value.ty(), Ty::Double);

        let varchar_value = BorrowedValue::VarChar("hello");
        assert_eq!(varchar_value.ty(), Ty::VarChar);

        let timestamp_value = BorrowedValue::Timestamp(Timestamp::new(1, Precision::Millisecond));
        assert_eq!(timestamp_value.ty(), Ty::Timestamp);

        let blob_value = BorrowedValue::Blob(Cow::from(vec![1, 2, 3]));
        assert_eq!(blob_value.ty(), Ty::Blob);

        let medium_blob_value = BorrowedValue::MediumBlob(Cow::from(vec![1, 2, 3]));
        assert_eq!(medium_blob_value.ty(), Ty::MediumBlob);

        let varbinary_value = BorrowedValue::VarBinary(Cow::from(vec![1, 2, 3]));
        assert_eq!(varbinary_value.ty(), Ty::VarBinary);

        let geometry_value = BorrowedValue::Geometry(Cow::from(vec![1, 2, 3]));
        assert_eq!(geometry_value.ty(), Ty::Geometry);
    }

    #[test]
    fn to_value_test() -> anyhow::Result<()> {
        let ref1 = BorrowedValue::Decimal64(Decimal {
            data: 12345,
            precision: 5,
            scale: 2,
        });
        let Value::Decimal64(decimal) = ref1.to_value() else {
            anyhow::bail!("not decimal value")
        };
        assert_eq!(decimal.to_string(), "123.45");
        let value1 = ref1.to_value();
        let ref2 = value1.to_borrowed_value();
        assert_eq!(
            ref2,
            BorrowedValue::Decimal64(Decimal {
                data: 12345,
                precision: 5,
                scale: 2
            })
        );
        Ok(())
    }

    #[test]
    fn test_borrowed_value_strict_as_str() {
        let varchar_value_borrowed = BorrowedValue::VarChar("hello");
        let str = varchar_value_borrowed.strict_as_str();
        assert_eq!(str, "hello");

        let nchar_value_borrowed = BorrowedValue::NChar(Cow::from("hello"));
        let str = nchar_value_borrowed.strict_as_str();
        assert_eq!(str, "hello");
    }

    #[test]
    fn test_value_strict_as_str() {
        let varchar_value = Value::VarChar("hello".to_string());
        let str = varchar_value.strict_as_str();
        assert_eq!(str, "hello");

        let nchar_value = Value::NChar("hello".to_string());
        let str = nchar_value.strict_as_str();
        assert_eq!(str, "hello");
    }
}
