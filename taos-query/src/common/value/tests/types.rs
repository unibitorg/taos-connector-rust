mod cases {
    use super::super::*;

    #[test]
    fn test_null_value() {
        let null_value = Value::Null(Ty::Int);
        assert_eq!(null_value.ty(), Ty::Int);
        assert_eq!(null_value.to_sql_value(), "NULL".to_string());
        assert_eq!(null_value.to_string(), Ok("".to_string()));
        assert_eq!(null_value.to_json_value(), serde_json::Value::Null);
        assert_eq!(format!("{}", null_value), "NULL");
        let null_value_borrowed = null_value.to_borrowed_value();
        assert_eq!(null_value_borrowed.ty(), Ty::Int);
        assert_eq!(null_value_borrowed.to_sql_value(), "NULL".to_string());
        assert_eq!(null_value_borrowed.to_string(), Ok("".to_string()));
        assert_eq!(null_value_borrowed.to_json_value(), serde_json::Value::Null);
        assert_eq!(format!("{}", null_value_borrowed), "NULL");
        println!("{:?}", null_value_borrowed.to_str());
        assert_eq!(null_value_borrowed.to_bool(), None);
        assert_eq!(null_value_borrowed.to_value(), null_value);
        assert_eq!(null_value_borrowed.clone().into_value(), null_value);
        assert_eq!(null_value_borrowed, null_value);
        assert_eq!(null_value, null_value_borrowed);
        assert_eq!(null_value_borrowed, &null_value);
    }

    #[test]
    fn test_bool_value() {
        let bool_value = Value::Bool(true);
        assert_eq!(bool_value.ty(), Ty::Bool);
        assert_eq!(bool_value.to_sql_value(), "true".to_string());
        assert_eq!(bool_value.to_string(), Ok("true".to_string()));
        assert_eq!(bool_value.to_json_value(), serde_json::Value::Bool(true));
        assert_eq!(format!("{}", bool_value), "true");
        let bool_value_borrowed = bool_value.to_borrowed_value();
        assert_eq!(bool_value_borrowed.ty(), Ty::Bool);
        assert_eq!(bool_value_borrowed.to_sql_value(), "true".to_string());
        assert_eq!(bool_value_borrowed.to_string(), Ok("true".to_string()));
        assert_eq!(
            bool_value_borrowed.to_json_value(),
            serde_json::Value::Bool(true)
        );
        assert_eq!(format!("{}", bool_value_borrowed), "true");
        println!("{:?}", bool_value_borrowed.to_str());
        assert_eq!(bool_value_borrowed.to_bool(), Some(true));
        assert_eq!(bool_value_borrowed.to_value(), bool_value);
        assert_eq!(bool_value_borrowed.clone().into_value(), bool_value);
        assert_eq!(bool_value_borrowed, bool_value);
        assert_eq!(bool_value, bool_value_borrowed);
        assert_eq!(bool_value_borrowed, &bool_value);
    }

    #[test]
    fn test_tiny_int_value() {
        let tiny_int_value = Value::TinyInt(42);
        assert_eq!(tiny_int_value.ty(), Ty::TinyInt);
        assert_eq!(tiny_int_value.to_sql_value(), "42".to_string());
        assert_eq!(tiny_int_value.to_string(), Ok("42".to_string()));
        assert_eq!(
            tiny_int_value.to_json_value(),
            serde_json::Value::Number(42.into())
        );
        assert_eq!(format!("{}", tiny_int_value), "42");
        let tiny_int_value_borrowed = tiny_int_value.to_borrowed_value();
        assert_eq!(tiny_int_value_borrowed.ty(), Ty::TinyInt);
        assert_eq!(tiny_int_value_borrowed.to_sql_value(), "42".to_string());
        assert_eq!(tiny_int_value_borrowed.to_string(), Ok("42".to_string()));
        assert_eq!(
            tiny_int_value_borrowed.to_json_value(),
            serde_json::Value::Number(42.into())
        );
        assert_eq!(format!("{}", tiny_int_value_borrowed), "42");
        println!("{:?}", tiny_int_value_borrowed.to_str());
        assert_eq!(tiny_int_value_borrowed.to_bool(), Some(true));
        assert_eq!(tiny_int_value_borrowed.to_value(), tiny_int_value);
        assert_eq!(tiny_int_value_borrowed.clone().into_value(), tiny_int_value);
        assert_eq!(tiny_int_value_borrowed, tiny_int_value);
        assert_eq!(tiny_int_value, tiny_int_value_borrowed);
        assert_eq!(tiny_int_value_borrowed, &tiny_int_value);
    }

    #[test]
    fn test_small_int_value() {
        let small_int_value = Value::SmallInt(1000);
        assert_eq!(small_int_value.ty(), Ty::SmallInt);
        assert_eq!(small_int_value.to_sql_value(), "1000".to_string());
        assert_eq!(small_int_value.to_string(), Ok("1000".to_string()));
        assert_eq!(
            small_int_value.to_json_value(),
            serde_json::Value::Number(1000.into())
        );
        assert_eq!(format!("{}", small_int_value), "1000");
        let small_int_value_borrowed = small_int_value.to_borrowed_value();
        assert_eq!(small_int_value_borrowed.ty(), Ty::SmallInt);
        assert_eq!(small_int_value_borrowed.to_sql_value(), "1000".to_string());
        assert_eq!(small_int_value_borrowed.to_string(), Ok("1000".to_string()));
        assert_eq!(
            small_int_value_borrowed.to_json_value(),
            serde_json::Value::Number(1000.into())
        );
        assert_eq!(format!("{}", small_int_value_borrowed), "1000");
        println!("{:?}", small_int_value_borrowed.to_str());
        assert_eq!(small_int_value_borrowed.to_bool(), Some(true));
        assert_eq!(small_int_value_borrowed.to_value(), small_int_value);
        assert_eq!(
            small_int_value_borrowed.clone().into_value(),
            small_int_value
        );
        assert_eq!(small_int_value_borrowed, small_int_value);
        assert_eq!(small_int_value, small_int_value_borrowed);
        assert_eq!(small_int_value_borrowed, &small_int_value);
    }

    #[test]
    fn test_int_value() {
        let int_value = Value::Int(-500);
        assert_eq!(int_value.ty(), Ty::Int);
        assert_eq!(int_value.to_sql_value(), "-500".to_string());
        assert_eq!(int_value.to_string(), Ok("-500".to_string()));
        assert_eq!(
            int_value.to_json_value(),
            serde_json::Value::Number((-500).into())
        );
        assert_eq!(format!("{}", int_value), "-500");
        let int_value_borrowed = int_value.to_borrowed_value();
        assert_eq!(int_value_borrowed.ty(), Ty::Int);
        assert_eq!(int_value_borrowed.to_sql_value(), "-500".to_string());
        assert_eq!(int_value_borrowed.to_string(), Ok("-500".to_string()));
        assert_eq!(
            int_value_borrowed.to_json_value(),
            serde_json::Value::Number((-500).into())
        );
        assert_eq!(format!("{}", int_value_borrowed), "-500");
        println!("{:?}", int_value_borrowed.to_str());
        assert_eq!(int_value_borrowed.to_bool(), Some(false));
        assert_eq!(int_value_borrowed.to_value(), int_value);
        assert_eq!(int_value_borrowed.clone().into_value(), int_value);
        assert_eq!(int_value_borrowed, int_value);
        assert_eq!(int_value, int_value_borrowed);
        assert_eq!(int_value_borrowed, &int_value);
    }

    #[test]
    fn test_big_int_value() {
        let big_int_value = Value::BigInt(1234567890);
        assert_eq!(big_int_value.ty(), Ty::BigInt);
        assert_eq!(big_int_value.to_sql_value(), "1234567890".to_string());
        assert_eq!(big_int_value.to_string(), Ok("1234567890".to_string()));
        assert_eq!(
            big_int_value.to_json_value(),
            serde_json::Value::Number(1234567890.into())
        );
        assert_eq!(format!("{}", big_int_value), "1234567890");
        let big_int_value_borrowed = big_int_value.to_borrowed_value();
        assert_eq!(big_int_value_borrowed.ty(), Ty::BigInt);
        assert_eq!(
            big_int_value_borrowed.to_sql_value(),
            "1234567890".to_string()
        );
        assert_eq!(
            big_int_value_borrowed.to_string(),
            Ok("1234567890".to_string())
        );
        assert_eq!(
            big_int_value_borrowed.to_json_value(),
            serde_json::Value::Number(1234567890.into())
        );
        assert_eq!(format!("{}", big_int_value_borrowed), "1234567890");
        println!("{:?}", big_int_value_borrowed.to_str());
        assert_eq!(big_int_value_borrowed.to_bool(), Some(true));
        assert_eq!(big_int_value_borrowed.to_value(), big_int_value);
        assert_eq!(big_int_value_borrowed.clone().into_value(), big_int_value);
        assert_eq!(big_int_value_borrowed, big_int_value);
        assert_eq!(big_int_value, big_int_value_borrowed);
        assert_eq!(big_int_value_borrowed, &big_int_value);
    }

    #[test]
    fn test_utiny_int_value() {
        let utiny_int_value = Value::UTinyInt(42);
        assert_eq!(utiny_int_value.ty(), Ty::UTinyInt);
        assert_eq!(utiny_int_value.to_sql_value(), "42".to_string());
        assert_eq!(utiny_int_value.to_string(), Ok("42".to_string()));
        assert_eq!(
            utiny_int_value.to_json_value(),
            serde_json::Value::Number(42.into())
        );
        assert_eq!(format!("{}", utiny_int_value), "42");
        let utiny_int_value_borrowed = utiny_int_value.to_borrowed_value();
        assert_eq!(utiny_int_value_borrowed.ty(), Ty::UTinyInt);
        assert_eq!(utiny_int_value_borrowed.to_sql_value(), "42".to_string());
        assert_eq!(utiny_int_value_borrowed.to_string(), Ok("42".to_string()));
        assert_eq!(
            utiny_int_value_borrowed.to_json_value(),
            serde_json::Value::Number(42.into())
        );
        assert_eq!(format!("{}", utiny_int_value_borrowed), "42");
        println!("{:?}", utiny_int_value_borrowed.to_str());
        assert_eq!(utiny_int_value_borrowed.to_bool(), Some(true));
        assert_eq!(utiny_int_value_borrowed.to_value(), utiny_int_value);
        assert_eq!(
            utiny_int_value_borrowed.clone().into_value(),
            utiny_int_value
        );
        assert_eq!(utiny_int_value_borrowed, utiny_int_value);
        assert_eq!(utiny_int_value, utiny_int_value_borrowed);
        assert_eq!(utiny_int_value_borrowed, &utiny_int_value);
    }

    #[test]
    fn test_usmall_int_value() {
        let usmall_int_value = Value::USmallInt(1000);
        assert_eq!(usmall_int_value.ty(), Ty::USmallInt);
        assert_eq!(usmall_int_value.to_sql_value(), "1000".to_string());
        assert_eq!(usmall_int_value.to_string(), Ok("1000".to_string()));
        assert_eq!(
            usmall_int_value.to_json_value(),
            serde_json::Value::Number(1000.into())
        );
        assert_eq!(format!("{}", usmall_int_value), "1000");
        let usmall_int_value_borrowed = usmall_int_value.to_borrowed_value();
        assert_eq!(usmall_int_value_borrowed.ty(), Ty::USmallInt);
        assert_eq!(usmall_int_value_borrowed.to_sql_value(), "1000".to_string());
        assert_eq!(
            usmall_int_value_borrowed.to_string(),
            Ok("1000".to_string())
        );
        assert_eq!(
            usmall_int_value_borrowed.to_json_value(),
            serde_json::Value::Number(1000.into())
        );
        assert_eq!(format!("{}", usmall_int_value_borrowed), "1000");
        println!("{:?}", usmall_int_value_borrowed.to_str());
        assert_eq!(usmall_int_value_borrowed.to_bool(), Some(true));
        assert_eq!(usmall_int_value_borrowed.to_value(), usmall_int_value);
        assert_eq!(
            usmall_int_value_borrowed.clone().into_value(),
            usmall_int_value
        );
        assert_eq!(usmall_int_value_borrowed, usmall_int_value);
        assert_eq!(usmall_int_value, usmall_int_value_borrowed);
        assert_eq!(usmall_int_value_borrowed, &usmall_int_value);
    }

    #[test]
    fn test_uint_value() {
        let uint_value = Value::UInt(5000);
        assert_eq!(uint_value.ty(), Ty::UInt);
        assert_eq!(uint_value.to_sql_value(), "5000".to_string());
        assert_eq!(uint_value.to_string(), Ok("5000".to_string()));
        assert_eq!(
            uint_value.to_json_value(),
            serde_json::Value::Number(5000.into())
        );
        assert_eq!(format!("{}", uint_value), "5000");
        let uint_value_borrowed = uint_value.to_borrowed_value();
        assert_eq!(uint_value_borrowed.ty(), Ty::UInt);
        assert_eq!(uint_value_borrowed.to_sql_value(), "5000".to_string());
        assert_eq!(uint_value_borrowed.to_string(), Ok("5000".to_string()));
        assert_eq!(
            uint_value_borrowed.to_json_value(),
            serde_json::Value::Number(5000.into())
        );
        assert_eq!(format!("{}", uint_value_borrowed), "5000");
        println!("{:?}", uint_value_borrowed.to_str());
        assert_eq!(uint_value_borrowed.to_bool(), Some(true));
        assert_eq!(uint_value_borrowed.to_value(), uint_value);
        assert_eq!(uint_value_borrowed.clone().into_value(), uint_value);
        assert_eq!(uint_value_borrowed, uint_value);
        assert_eq!(uint_value, uint_value_borrowed);
        assert_eq!(uint_value_borrowed, &uint_value);
    }

    #[test]
    fn test_ubig_int_value() {
        let ubig_int_value = Value::UBigInt(1234567890);
        assert_eq!(ubig_int_value.ty(), Ty::UBigInt);
        assert_eq!(ubig_int_value.to_sql_value(), "1234567890".to_string());
        assert_eq!(ubig_int_value.to_string(), Ok("1234567890".to_string()));
        assert_eq!(
            ubig_int_value.to_json_value(),
            serde_json::Value::Number(1234567890.into())
        );
        assert_eq!(format!("{}", ubig_int_value), "1234567890");
        let ubig_int_value_borrowed = ubig_int_value.to_borrowed_value();
        assert_eq!(ubig_int_value_borrowed.ty(), Ty::UBigInt);
        assert_eq!(
            ubig_int_value_borrowed.to_sql_value(),
            "1234567890".to_string()
        );
        assert_eq!(
            ubig_int_value_borrowed.to_string(),
            Ok("1234567890".to_string())
        );
        assert_eq!(
            ubig_int_value_borrowed.to_json_value(),
            serde_json::Value::Number(1234567890.into())
        );
        assert_eq!(format!("{}", ubig_int_value_borrowed), "1234567890");
        println!("{:?}", ubig_int_value_borrowed.to_str());
        assert_eq!(ubig_int_value_borrowed.to_bool(), Some(true));
        assert_eq!(ubig_int_value_borrowed.to_value(), ubig_int_value);
        assert_eq!(ubig_int_value_borrowed.clone().into_value(), ubig_int_value);
        assert_eq!(ubig_int_value_borrowed, ubig_int_value);
        assert_eq!(ubig_int_value, ubig_int_value_borrowed);
        assert_eq!(ubig_int_value_borrowed, &ubig_int_value);
    }

    #[test]
    fn test_float_value() {
        let float_value = Value::Float(3.14);
        assert_eq!(float_value.ty(), Ty::Float);
        assert_eq!(float_value.to_sql_value(), "3.14".to_string());
        assert_eq!(float_value.to_string(), Ok("3.14".to_string()));
        println!("{:?}", float_value.to_json_value());
        assert_eq!(format!("{}", float_value), "3.14");
        let float_value_borrowed = float_value.to_borrowed_value();
        assert_eq!(float_value_borrowed.ty(), Ty::Float);
        assert_eq!(float_value_borrowed.to_sql_value(), "3.14".to_string());
        assert_eq!(float_value_borrowed.to_string(), Ok("3.14".to_string()));
        println!("{:?}", float_value_borrowed.to_json_value());
        assert_eq!(format!("{}", float_value_borrowed), "3.14");
        println!("{:?}", float_value_borrowed.to_str());
        assert_eq!(float_value_borrowed.to_bool(), Some(true));
        assert_eq!(float_value_borrowed.to_value(), float_value);
        assert_eq!(float_value_borrowed.clone().into_value(), float_value);
        assert_eq!(float_value_borrowed, float_value);
        assert_eq!(float_value, float_value_borrowed);
        assert_eq!(float_value_borrowed, &float_value);
    }

    #[test]
    fn test_double_value() {
        let double_value = Value::Double(2.71828);
        assert_eq!(double_value.ty(), Ty::Double);
        assert_eq!(double_value.to_sql_value(), "2.71828".to_string());
        assert_eq!(double_value.to_string(), Ok("2.71828".to_string()));
        println!("{:?}", double_value.to_json_value());
        assert_eq!(format!("{}", double_value), "2.71828");
        let double_value_borrowed = double_value.to_borrowed_value();
        assert_eq!(double_value_borrowed.ty(), Ty::Double);
        assert_eq!(double_value_borrowed.to_sql_value(), "2.71828".to_string());
        assert_eq!(double_value_borrowed.to_string(), Ok("2.71828".to_string()));
        println!("{:?}", double_value_borrowed.to_json_value());
        assert_eq!(format!("{}", double_value_borrowed), "2.71828");
        println!("{:?}", double_value_borrowed.to_str());
        assert_eq!(double_value_borrowed.to_bool(), Some(true));
        assert_eq!(double_value_borrowed.to_value(), double_value);
        assert_eq!(double_value_borrowed.clone().into_value(), double_value);
        assert_eq!(double_value_borrowed, double_value);
        assert_eq!(double_value, double_value_borrowed);
        assert_eq!(double_value_borrowed, &double_value);
    }

    #[test]
    fn test_var_char_value() {
        let varchar_value = Value::VarChar("hello".to_string());
        assert_eq!(varchar_value.ty(), Ty::VarChar);
        assert_eq!(varchar_value.to_sql_value(), "\"hello\"".to_string());
        assert_eq!(varchar_value.to_string(), Ok("hello".to_string()));
        assert_eq!(
            varchar_value.to_json_value(),
            serde_json::Value::String("hello".to_string())
        );
        assert_eq!(format!("{}", varchar_value), "hello");
        let varchar_value_borrowed = varchar_value.to_borrowed_value();
        assert_eq!(varchar_value_borrowed.ty(), Ty::VarChar);
        assert_eq!(
            varchar_value_borrowed.to_sql_value(),
            "\"hello\"".to_string()
        );
        assert_eq!(varchar_value_borrowed.to_string(), Ok("hello".to_string()));
        assert_eq!(
            varchar_value_borrowed.to_json_value(),
            serde_json::Value::String("hello".to_string())
        );
        assert_eq!(format!("{}", varchar_value_borrowed), "hello");
        println!("{:?}", varchar_value_borrowed.to_str());
        assert_eq!(varchar_value_borrowed.to_bool(), Some(true));
        assert_eq!(varchar_value_borrowed.to_value(), varchar_value);
        assert_eq!(varchar_value_borrowed.clone().into_value(), varchar_value);
        assert_eq!(varchar_value_borrowed, varchar_value);
        assert_eq!(varchar_value, varchar_value_borrowed);
        assert_eq!(varchar_value_borrowed, &varchar_value);
    }

    #[test]
    fn test_timestamp_value() {
        let timestamp_value = Value::Timestamp(Timestamp::new(1, Precision::Millisecond));
        assert_eq!(timestamp_value.ty(), Ty::Timestamp);
        assert_eq!(timestamp_value.to_sql_value(), "1".to_string());
        println!("{:?}", timestamp_value.to_string());
        assert_eq!(
            timestamp_value.to_json_value(),
            serde_json::Value::Number(1.into())
        );
        println!("{}", format!("{}", timestamp_value));
        let timestamp_value_borrowed = timestamp_value.to_borrowed_value();
        assert_eq!(timestamp_value_borrowed.ty(), Ty::Timestamp);
        assert_eq!(timestamp_value_borrowed.to_sql_value(), "1".to_string());
        println!("{:?}", timestamp_value_borrowed.to_string());
        assert_eq!(
            timestamp_value_borrowed.to_json_value(),
            serde_json::Value::Number(1.into())
        );
        println!("{}", format!("{}", timestamp_value_borrowed));
        println!("{:?}", timestamp_value_borrowed.to_str());
        assert_eq!(timestamp_value_borrowed.to_bool(), Some(true));
        assert_eq!(timestamp_value_borrowed.to_value(), timestamp_value);
        assert_eq!(
            timestamp_value_borrowed.clone().into_value(),
            timestamp_value
        );
        assert_eq!(timestamp_value_borrowed, timestamp_value);
        assert_eq!(timestamp_value, timestamp_value_borrowed);
        assert_eq!(timestamp_value_borrowed, &timestamp_value);
    }

    #[test]
    fn test_nchar_value() {
        let nchar_value = Value::NChar("hello".to_string());
        assert_eq!(nchar_value.ty(), Ty::NChar);
        assert_eq!(nchar_value.to_sql_value(), "\"hello\"".to_string());
        assert_eq!(nchar_value.to_string(), Ok("hello".to_string()));
        assert_eq!(
            nchar_value.to_json_value(),
            serde_json::Value::String("hello".to_string())
        );
        assert_eq!(format!("{}", nchar_value), "hello");
        let nchar_value_borrowed = nchar_value.to_borrowed_value();
        assert_eq!(nchar_value_borrowed.ty(), Ty::NChar);
        assert_eq!(nchar_value_borrowed.to_sql_value(), "\"hello\"".to_string());
        assert_eq!(nchar_value_borrowed.to_string(), Ok("hello".to_string()));
        assert_eq!(
            nchar_value_borrowed.to_json_value(),
            serde_json::Value::String("hello".to_string())
        );
        assert_eq!(format!("{}", nchar_value_borrowed), "hello");
        println!("{:?}", nchar_value_borrowed.to_str());
        assert_eq!(nchar_value_borrowed.to_bool(), Some(true));
        assert_eq!(nchar_value_borrowed.to_value(), nchar_value);
        assert_eq!(nchar_value_borrowed.clone().into_value(), nchar_value);
        assert_eq!(nchar_value_borrowed, nchar_value);
        assert_eq!(nchar_value, nchar_value_borrowed);
        assert_eq!(nchar_value_borrowed, &nchar_value);
    }

    #[test]
    fn test_json_value() {
        let json_value = Value::Json(serde_json::json!({"hello": "world"}));
        assert_eq!(json_value.ty(), Ty::Json);
        assert_eq!(
            json_value.to_sql_value(),
            "\"{\"hello\":\"world\"}\"".to_string()
        );
        assert_eq!(
            json_value.to_string(),
            Ok("{\"hello\":\"world\"}".to_string())
        );
        assert_eq!(
            json_value.to_json_value(),
            serde_json::json!({"hello": "world"})
        );
        assert_eq!(format!("{}", json_value), "{\"hello\":\"world\"}");
        let json_value_borrowed = json_value.to_borrowed_value();
        assert_eq!(json_value_borrowed.ty(), Ty::Json);
        assert_eq!(
            json_value_borrowed.to_sql_value(),
            "\"{\"hello\":\"world\"}\"".to_string()
        );
        assert_eq!(
            json_value_borrowed.to_string(),
            Ok("{\"hello\":\"world\"}".to_string())
        );
        assert_eq!(
            json_value_borrowed.to_json_value(),
            serde_json::json!({"hello": "world"})
        );
        assert_eq!(
            format!("{}", json_value_borrowed),
            "{\\\"hello\\\":\\\"world\\\"}"
        );
        println!("{:?}", json_value_borrowed.to_str());
        assert_eq!(json_value_borrowed.to_bool(), Some(true));
        assert_eq!(json_value_borrowed.to_value(), json_value);
        assert_eq!(json_value_borrowed.clone().into_value(), json_value);
        assert_eq!(json_value_borrowed, json_value);
        assert_eq!(json_value, json_value_borrowed);
        assert_eq!(json_value_borrowed, &json_value);
    }

    #[test]
    fn test_blob_value() -> anyhow::Result<()> {
        let blob_value = Value::Blob(Bytes::from(vec![1, 2, 3]));
        assert_eq!(blob_value.ty(), Ty::Blob);
        assert_eq!(
            blob_value.to_json_value(),
            serde_json::Value::String("[1, 2, 3]".to_string())
        );
        assert_eq!(format!("{}", blob_value), "[1, 2, 3]");

        let blob_value_borrowed = blob_value.to_borrowed_value();
        assert_eq!(blob_value_borrowed.ty(), Ty::Blob);
        assert_eq!(
            blob_value_borrowed.to_json_value(),
            serde_json::Value::String("[1, 2, 3]".to_string())
        );
        assert_eq!(format!("{}", blob_value_borrowed), "[1, 2, 3]");

        assert_eq!(blob_value_borrowed.to_value(), blob_value);
        assert_eq!(blob_value_borrowed.clone().into_value(), blob_value);
        assert_eq!(
            blob_value_borrowed.to_bytes(),
            Some(Bytes::from(vec![1, 2, 3]))
        );

        assert_eq!(blob_value_borrowed, blob_value);
        assert_eq!(blob_value, blob_value_borrowed);
        assert_eq!(blob_value_borrowed, &blob_value);

        Ok(())
    }

    #[test]
    fn test_nonfinite_float_value() {
        let cases = [f32::NAN, f32::INFINITY, f32::NEG_INFINITY];
        for &v in &cases {
            assert_eq!(Value::Float(v).to_json_value(), serde_json::Value::Null);
            assert_eq!(
                BorrowedValue::Float(v).to_json_value(),
                serde_json::Value::Null
            );
        }
    }

    #[test]
    fn test_nonfinite_double_value() {
        let cases = [f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
        for &v in &cases {
            assert_eq!(Value::Double(v).to_json_value(), serde_json::Value::Null);
            assert_eq!(
                BorrowedValue::Double(v).to_json_value(),
                serde_json::Value::Null
            );
        }
    }
}
