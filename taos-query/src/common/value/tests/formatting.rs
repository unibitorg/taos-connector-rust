mod cases {
    use super::super::*;

    #[test]
    fn test_value_to_sql_value() {
        let varbinary_value = Value::VarBinary(Bytes::from(vec![0x00, 0x01, 0xAB, 0xFF]));
        assert_eq!(varbinary_value.to_sql_value(), "\"\\x0001ABFF\"");

        let blob_value = Value::Blob(Bytes::from(vec![0x00, 0x01, 0xAB, 0xFF]));
        assert_eq!(blob_value.to_sql_value(), "\"\\x0001ABFF\"");
    }

    #[test]
    fn test_value_to_sql_value_with_rfc3339() {
        let null_value = Value::Null(Ty::Int);
        assert_eq!(null_value.to_sql_value_with_rfc3339(), "NULL".to_string());

        let bool_value = Value::Bool(true);
        assert_eq!(bool_value.to_sql_value_with_rfc3339(), "true".to_string());

        let tiny_int_value = Value::TinyInt(42);
        assert_eq!(tiny_int_value.to_sql_value_with_rfc3339(), "42".to_string());

        let small_int_value = Value::SmallInt(1000);
        assert_eq!(
            small_int_value.to_sql_value_with_rfc3339(),
            "1000".to_string()
        );

        let int_value = Value::Int(-500);
        assert_eq!(int_value.to_sql_value_with_rfc3339(), "-500".to_string());

        let big_int_value = Value::BigInt(1234567890);
        assert_eq!(
            big_int_value.to_sql_value_with_rfc3339(),
            "1234567890".to_string()
        );

        let utiny_int_value = Value::UTinyInt(42);
        assert_eq!(
            utiny_int_value.to_sql_value_with_rfc3339(),
            "42".to_string()
        );

        let usmall_int_value = Value::USmallInt(1000);
        assert_eq!(
            usmall_int_value.to_sql_value_with_rfc3339(),
            "1000".to_string()
        );

        let uint_value = Value::UInt(5000);
        assert_eq!(uint_value.to_sql_value_with_rfc3339(), "5000".to_string());

        let ubig_int_value = Value::UBigInt(1234567890);
        assert_eq!(
            ubig_int_value.to_sql_value_with_rfc3339(),
            "1234567890".to_string()
        );

        let float_value = Value::Float(3.14);
        assert_eq!(float_value.to_sql_value_with_rfc3339(), "3.14".to_string());

        let double_value = Value::Double(2.71828);
        assert_eq!(
            double_value.to_sql_value_with_rfc3339(),
            "2.71828".to_string()
        );

        let varchar_value = Value::VarChar("hello".into());
        assert_eq!(
            varchar_value.to_sql_value_with_rfc3339(),
            "\"hello\"".to_string()
        );

        let timestamp_value = Value::Timestamp(Timestamp::new(1, Precision::Millisecond));
        assert!(timestamp_value
            .to_sql_value_with_rfc3339()
            .contains("1970-01-01T"));

        let nchar_value = Value::NChar("hello".to_string());
        assert_eq!(
            nchar_value.to_sql_value_with_rfc3339(),
            "\"hello\"".to_string()
        );

        let json_value = Value::Json(serde_json::json!({"hello": "world"}));
        assert_eq!(
            json_value.to_sql_value_with_rfc3339(),
            "\"{\"hello\":\"world\"}\"".to_string()
        );

        let varbinary_value = Value::VarBinary(Bytes::from(vec![0x00, 0x01, 0xAB, 0xFF]));
        assert_eq!(
            varbinary_value.to_sql_value_with_rfc3339(),
            "\"\\x0001ABFF\""
        );

        let blob_value = Value::Blob(Bytes::from(vec![0x00, 0x01, 0xAB, 0xFF]));
        assert_eq!(blob_value.to_sql_value_with_rfc3339(), "\"\\x0001ABFF\"");
    }

    #[test]
    fn test_value_to_string() {
        let varbinary_value = Value::VarBinary(Bytes::from(vec![0x68, 0x65, 0x6C, 0x6C, 0x6F]));
        assert_eq!(varbinary_value.to_string(), Ok("hello".to_string()));

        let varbinary_value = Value::VarBinary(Bytes::from(vec![0x00, 0x01, 0xAB, 0xFF]));
        assert!(varbinary_value.to_string().is_err());

        let blob_value = Value::Blob(Bytes::from(vec![0x68, 0x65, 0x6C, 0x6C, 0x6F]));
        assert_eq!(blob_value.to_string(), Ok("hello".to_string()));

        let blob_value = Value::Blob(Bytes::from(vec![0x00, 0x01, 0xAB, 0xFF]));
        assert!(blob_value.to_string().is_err());

        let geo_value = Value::Geometry(Bytes::from(vec![
            0x70, 0x6F, 0x69, 0x6E, 0x74, 0x28, 0x31, 0x20, 0x31, 0x29,
        ]));
        assert_eq!(geo_value.to_string(), Ok("point(1 1)".to_string()));

        let geo_value = Value::Geometry(Bytes::from(vec![0x00, 0x01, 0xAB, 0xFF]));
        assert!(geo_value.to_string().is_err());
    }

    #[test]
    fn test_to_sql_value_with_rfc3339() {
        let null_value = BorrowedValue::Null(Ty::Int);
        assert_eq!(null_value.to_sql_value_with_rfc3339(), "NULL".to_string());

        let bool_value = BorrowedValue::Bool(true);
        assert_eq!(bool_value.to_sql_value_with_rfc3339(), "true".to_string());

        let tiny_int_value = BorrowedValue::TinyInt(42);
        assert_eq!(tiny_int_value.to_sql_value_with_rfc3339(), "42".to_string());

        let small_int_value = BorrowedValue::SmallInt(1000);
        assert_eq!(
            small_int_value.to_sql_value_with_rfc3339(),
            "1000".to_string()
        );

        let int_value = BorrowedValue::Int(-500);
        assert_eq!(int_value.to_sql_value_with_rfc3339(), "-500".to_string());

        let big_int_value = BorrowedValue::BigInt(1234567890);
        assert_eq!(
            big_int_value.to_sql_value_with_rfc3339(),
            "1234567890".to_string()
        );

        let utiny_int_value = BorrowedValue::UTinyInt(42);
        assert_eq!(
            utiny_int_value.to_sql_value_with_rfc3339(),
            "42".to_string()
        );

        let usmall_int_value = BorrowedValue::USmallInt(1000);
        assert_eq!(
            usmall_int_value.to_sql_value_with_rfc3339(),
            "1000".to_string()
        );

        let uint_value = BorrowedValue::UInt(5000);
        assert_eq!(uint_value.to_sql_value_with_rfc3339(), "5000".to_string());

        let ubig_int_value = BorrowedValue::UBigInt(1234567890);
        assert_eq!(
            ubig_int_value.to_sql_value_with_rfc3339(),
            "1234567890".to_string()
        );

        let float_value = BorrowedValue::Float(3.14);
        assert_eq!(float_value.to_sql_value_with_rfc3339(), "3.14".to_string());

        let double_value = BorrowedValue::Double(2.71828);
        assert_eq!(
            double_value.to_sql_value_with_rfc3339(),
            "2.71828".to_string()
        );

        let varchar_value = BorrowedValue::VarChar("hello");
        assert_eq!(
            varchar_value.to_sql_value_with_rfc3339(),
            "\"hello\"".to_string()
        );

        let timestamp_value = BorrowedValue::Timestamp(Timestamp::new(1, Precision::Millisecond));
        assert!(timestamp_value
            .to_sql_value_with_rfc3339()
            .contains("1970-01-01T"));

        let nchar_value = Value::NChar("hello".to_string());
        let b_nchar_value = nchar_value.to_borrowed_value();
        assert_eq!(b_nchar_value.to_sql_value(), "\"hello\"".to_string());

        let varbinary_value = BorrowedValue::VarBinary(Cow::from(vec![0x00, 0x01, 0xAB, 0xFF]));
        assert_eq!(
            varbinary_value.to_sql_value_with_rfc3339(),
            "\"\\x0001ABFF\""
        );

        let blob_value = BorrowedValue::Blob(Cow::from(vec![0x00, 0x01, 0xAB, 0xFF]));
        assert_eq!(blob_value.to_sql_value_with_rfc3339(), "\"\\x0001ABFF\"");
    }

    #[test]
    fn test_to_sql_value() {
        let null_value = BorrowedValue::Null(Ty::Int);
        assert_eq!(null_value.to_sql_value(), "NULL".to_string());

        let bool_value = BorrowedValue::Bool(true);
        assert_eq!(bool_value.to_sql_value(), "true".to_string());

        let tiny_int_value = BorrowedValue::TinyInt(42);
        assert_eq!(tiny_int_value.to_sql_value(), "42".to_string());

        let small_int_value = BorrowedValue::SmallInt(1000);
        assert_eq!(small_int_value.to_sql_value(), "1000".to_string());

        let int_value = BorrowedValue::Int(-500);
        assert_eq!(int_value.to_sql_value(), "-500".to_string());

        let big_int_value = BorrowedValue::BigInt(1234567890);
        assert_eq!(big_int_value.to_sql_value(), "1234567890".to_string());

        let utiny_int_value = BorrowedValue::UTinyInt(42);
        assert_eq!(utiny_int_value.to_sql_value(), "42".to_string());

        let usmall_int_value = BorrowedValue::USmallInt(1000);
        assert_eq!(usmall_int_value.to_sql_value(), "1000".to_string());

        let uint_value = BorrowedValue::UInt(5000);
        assert_eq!(uint_value.to_sql_value(), "5000".to_string());

        let ubig_int_value = BorrowedValue::UBigInt(1234567890);
        assert_eq!(ubig_int_value.to_sql_value(), "1234567890".to_string());

        let float_value = BorrowedValue::Float(3.14);
        assert_eq!(float_value.to_sql_value(), "3.14".to_string());

        let double_value = BorrowedValue::Double(2.71828);
        assert_eq!(double_value.to_sql_value(), "2.71828".to_string());

        let varchar_value = BorrowedValue::VarChar("hello");
        assert_eq!(varchar_value.to_sql_value(), "\"hello\"".to_string());

        let timestamp_value = BorrowedValue::Timestamp(Timestamp::new(1, Precision::Millisecond));
        assert_eq!(timestamp_value.to_sql_value(), "1".to_string());

        let nchar_value = Value::NChar("hello".to_string());
        let b_nchar_value = nchar_value.to_borrowed_value();
        assert_eq!(b_nchar_value.to_sql_value(), "\"hello\"".to_string());

        let varbinary_value = BorrowedValue::VarBinary(Cow::from(vec![0x00, 0x01, 0xAB, 0xFF]));
        assert_eq!(varbinary_value.to_sql_value(), "\"\\x0001ABFF\"");

        let blob_value = BorrowedValue::Blob(Cow::from(vec![0x00, 0x01, 0xAB, 0xFF]));
        assert_eq!(blob_value.to_sql_value(), "\"\\x0001ABFF\"");
    }

    #[test]
    fn test_to_string() {
        let varbinary_value =
            BorrowedValue::VarBinary(Cow::from(vec![0x68, 0x65, 0x6C, 0x6C, 0x6F]));
        assert_eq!(varbinary_value.to_string(), Ok("hello".to_string()));

        let varbinary_value = BorrowedValue::VarBinary(Cow::from(vec![0x00, 0x01, 0xAB, 0xFF]));
        assert!(varbinary_value.to_string().is_err());

        let blob_value = BorrowedValue::Blob(Cow::from(vec![0x68, 0x65, 0x6C, 0x6C, 0x6F]));
        assert_eq!(blob_value.to_string(), Ok("hello".to_string()));

        let blob_value = BorrowedValue::Blob(Cow::from(vec![0x00, 0x01, 0xAB, 0xFF]));
        assert!(blob_value.to_string().is_err());

        let geo_value = BorrowedValue::Geometry(Cow::from(vec![
            0x70, 0x6F, 0x69, 0x6E, 0x74, 0x28, 0x31, 0x20, 0x31, 0x29,
        ]));
        assert_eq!(geo_value.to_string(), Ok("point(1 1)".to_string()));

        let geo_value = BorrowedValue::Geometry(Cow::from(vec![0x00, 0x01, 0xAB, 0xFF]));
        assert!(geo_value.to_string().is_err());
    }

    #[test]
    fn test_to_json_value() {
        let null_value = BorrowedValue::Null(Ty::Int);
        assert_eq!(null_value.to_json_value(), serde_json::Value::Null);

        let bool_value = BorrowedValue::Bool(true);
        assert_eq!(bool_value.to_json_value(), serde_json::Value::Bool(true));

        let tiny_int_value = BorrowedValue::TinyInt(42);
        assert_eq!(
            tiny_int_value.to_json_value(),
            serde_json::Value::Number(42.into())
        );

        let small_int_value = BorrowedValue::SmallInt(1000);
        assert_eq!(
            small_int_value.to_json_value(),
            serde_json::Value::Number(1000.into())
        );

        let int_value = BorrowedValue::Int(-500);
        assert_eq!(
            int_value.to_json_value(),
            serde_json::Value::Number((-500).into())
        );

        let big_int_value = BorrowedValue::BigInt(1234567890);
        assert_eq!(
            big_int_value.to_json_value(),
            serde_json::Value::Number(1234567890.into())
        );

        let utiny_int_value = BorrowedValue::UTinyInt(42);
        assert_eq!(
            utiny_int_value.to_json_value(),
            serde_json::Value::Number(42.into())
        );

        let usmall_int_value = BorrowedValue::USmallInt(1000);
        assert_eq!(
            usmall_int_value.to_json_value(),
            serde_json::Value::Number(1000.into())
        );

        let uint_value = BorrowedValue::UInt(5000);
        assert_eq!(
            uint_value.to_json_value(),
            serde_json::Value::Number(5000.into())
        );

        let ubig_int_value = BorrowedValue::UBigInt(1234567890);
        assert_eq!(
            ubig_int_value.to_json_value(),
            serde_json::Value::Number(1234567890.into())
        );

        let float_value = BorrowedValue::Float(3.14);
        assert_eq!(
            float_value.to_json_value(),
            serde_json::json!(3.140000104904175)
        );

        let double_value = BorrowedValue::Double(2.71828);
        assert_eq!(double_value.to_json_value(), serde_json::json!(2.71828));

        let varchar_value = BorrowedValue::VarChar("hello");
        assert_eq!(
            varchar_value.to_json_value(),
            serde_json::Value::String("hello".to_string())
        );

        let timestamp_value = BorrowedValue::Timestamp(Timestamp::new(1, Precision::Millisecond));
        assert_eq!(
            timestamp_value.to_json_value(),
            serde_json::Value::Number(1.into())
        );

        let json_value = Value::Json(serde_json::json!({"hello": "world"}));
        let b_json_value = json_value.to_borrowed_value();
        assert_eq!(
            b_json_value.to_json_value(),
            serde_json::json!({"hello": "world"})
        );

        let nchar_value = Value::NChar("hello".to_string());
        let b_nchar_value = nchar_value.to_borrowed_value();
        assert_eq!(
            b_nchar_value.to_json_value(),
            serde_json::Value::String("hello".to_string())
        );
    }
}
