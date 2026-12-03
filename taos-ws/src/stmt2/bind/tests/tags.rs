mod cases {
    use super::super::*;

    #[test]
    fn test_bind_params_to_bytes_with_tags() -> anyhow::Result<()> {
        let tags = vec![
            Value::Timestamp(Timestamp::Milliseconds(1726803356466)),
            Value::Bool(true),
            Value::TinyInt(1),
            Value::SmallInt(2),
            Value::Int(3),
            Value::BigInt(4),
            Value::Float(5.5),
            Value::Double(6.6),
            Value::UTinyInt(7),
            Value::USmallInt(8),
            Value::UInt(9),
            Value::UBigInt(10),
            Value::VarChar("varchar".to_string()),
            Value::NChar("nchar".to_string()),
            Value::Json(serde_json::json!({"key": "value"})),
            Value::VarBinary(Bytes::from("varbinary".as_bytes())),
            Value::Geometry(Bytes::from(vec![
                0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x59, 0x40, 0x00,
                0x00, 0x00, 0x00, 0x00, 0x00, 0x59, 0x40,
            ])),
        ];

        let param = Stmt2BindParam::new(None, Some(tags), None);
        let params = [param];

        let fields = vec![
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
        ];

        let res = bind_params_to_bytes(&params, 100, 200, true, Some(&fields), 0)?;

        #[rustfmt::skip]
        let expected = [
            // fixed headers
            0x64, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // req_id
            0xc8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // stmt_id
            0x09, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // action
            0x01, 0x00, // version
            0xff, 0xff, 0xff, 0xff, // col_idx

            // data
            0xd2, 0x01, 0x00, 0x00, // TotalLength
            0x01, 0x00, 0x00, 0x00, // TableCount
            0x11, 0x00, 0x00, 0x00, // TagCount
            0x00, 0x00, 0x00, 0x00, // ColCount
            0x00, 0x00, 0x00, 0x00, // TableNamesOffset
            0x1c, 0x00, 0x00, 0x00, // TagsOffset
            0x00, 0x00, 0x00, 0x00, // ColsOffset

            // tags
            // TagsDataLength
            0xb2, 0x01, 0x00, 0x00,
            // TagsBuffer
            // table 0 tags
            // tag 0
            0x1a, 0x00, 0x00, 0x00, // TotalLength
            0x09, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x00, // IsNull
            0x00, // HaveLength
            0x08, 0x00, 0x00, 0x00, // BufferLength
            0x32, 0x2b, 0x80, 0x0d, 0x92, 0x01, 0x00, 0x00, // Buffer

            // tag 1
            0x13, 0x00, 0x00, 0x00, // TotalLength
            0x01, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x00, // IsNull
            0x00, // HaveLength
            0x01, 0x00, 0x00, 0x00, // BufferLength
            0x01, // Buffer

            // tag 2
            0x13, 0x00, 0x00, 0x00, // TotalLength
            0x02, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x00, // IsNull
            0x00, // HaveLength
            0x01, 0x00, 0x00, 0x00, // BufferLength
            0x01, // Buffer

            // tag 3
            0x14, 0x00, 0x00, 0x00, // TotalLength
            0x03, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x00, // IsNull
            0x00, // HaveLength
            0x02, 0x00, 0x00, 0x00, // BufferLength
            0x02, 0x00, // Buffer

            // tag 4
            0x16, 0x00, 0x00, 0x00, // TotalLength
            0x04, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x00, // IsNull
            0x00, // HaveLength
            0x04, 0x00, 0x00, 0x00, // BufferLength
            0x03, 0x00, 0x00, 0x00, // Buffer

            // tag 5
            0x1a, 0x00, 0x00, 0x00, // TotalLength
            0x05, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x00, // IsNull
            0x00, // HaveLength
            0x08, 0x00, 0x00, 0x00, // BufferLength
            0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // Buffer

            // tag 6
            0x16, 0x00, 0x00, 0x00, // TotalLength
            0x06, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x00, // IsNull
            0x00, // HaveLength
            0x04, 0x00, 0x00, 0x00, // BufferLength
            0x00, 0x00, 0xb0, 0x40, // Buffer

            // tag 7
            0x1a, 0x00, 0x00, 0x00, // TotalLength
            0x07, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x00, // IsNull
            0x00, // HaveLength
            0x08, 0x00, 0x00, 0x00, // BufferLength
            0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x1a, 0x40, // Buffer

            // tag 8
            0x13, 0x00, 0x00, 0x00, // TotalLength
            0x0b, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x00, // IsNull
            0x00, // HaveLength
            0x01, 0x00, 0x00, 0x00, // BufferLength
            0x07, // Buffer

            // tag 9
            0x14, 0x00, 0x00, 0x00, // TotalLength
            0x0c, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x00, // IsNull
            0x00, // HaveLength
            0x02, 0x00, 0x00, 0x00, // BufferLength
            0x08, 0x00, // Buffer

            // tag 10
            0x16, 0x00, 0x00, 0x00, // TotalLength
            0x0d, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x00, // IsNull
            0x00, // HaveLength
            0x04, 0x00, 0x00, 0x00, // BufferLength
            0x09, 0x00, 0x00, 0x00, // Buffer

            // tag 11
            0x1a, 0x00, 0x00, 0x00, // TotalLength
            0x0e, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x00, // IsNull
            0x00, // HaveLength
            0x08, 0x00, 0x00, 0x00, // BufferLength
            0x0a, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // Buffer

            // tag 12
            0x1d, 0x00, 0x00, 0x00, // TotalLength
            0x08, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x00, // IsNull
            0x01, // HaveLength
            0x07, 0x00, 0x00, 0x00, // Length
            0x07, 0x00, 0x00, 0x00, // BufferLength
            0x76, 0x61, 0x72, 0x63, 0x68, 0x61, 0x72, // Buffer

            // tag 13
            0x1b, 0x00, 0x00, 0x00, // TotalLength
            0x0a, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x00, // IsNull
            0x01, // HaveLength
            0x05, 0x00, 0x00, 0x00, // Length
            0x05, 0x00, 0x00, 0x00, // BufferLength
            0x6e, 0x63, 0x68, 0x61, 0x72, // Buffer

            // tag 14
            0x25, 0x00, 0x00, 0x00, // TotalLength
            0x0f, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x00, // IsNull
            0x01, // HaveLength
            0x0f, 0x00, 0x00, 0x00, // Length
            0x0f, 0x00, 0x00, 0x00, // BufferLength
            0x7b, 0x22, 0x6b, 0x65, 0x79, 0x22, 0x3a, 0x22, 0x76, 0x61, 0x6c, 0x75, 0x65, 0x22, 0x7d, // Buffer

            // tag 15
            0x1f, 0x00, 0x00, 0x00, // TotalLength
            0x10, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x00, // IsNull
            0x01, // HaveLength
            0x09, 0x00, 0x00, 0x00, // Length
            0x09, 0x00, 0x00, 0x00, // BufferLength
            0x76, 0x61, 0x72, 0x62, 0x69, 0x6e, 0x61, 0x72, 0x79, // Buffer

            // tag 16
            0x2b, 0x00, 0x00, 0x00, // TotalLength
            0x14, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x00, // IsNull
            0x01, // HaveLength
            0x15, 0x00, 0x00, 0x00, // Length
            0x15, 0x00, 0x00, 0x00, // BufferLength
            0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x59, 0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x59, 0x40, // Buffer
        ];

        assert_eq!(res, expected);

        Ok(())
    }

    #[test]
    fn test_bind_params_to_bytes_with_null_tags() -> anyhow::Result<()> {
        let tags = vec![
            Value::Null(Ty::Timestamp),
            Value::Null(Ty::Bool),
            Value::Null(Ty::TinyInt),
            Value::Null(Ty::SmallInt),
            Value::Null(Ty::Int),
            Value::Null(Ty::BigInt),
            Value::Null(Ty::Float),
            Value::Null(Ty::Double),
            Value::Null(Ty::UTinyInt),
            Value::Null(Ty::USmallInt),
            Value::Null(Ty::UInt),
            Value::Null(Ty::UBigInt),
            Value::Null(Ty::VarChar),
            Value::Null(Ty::NChar),
            Value::Null(Ty::Json),
            Value::Null(Ty::VarBinary),
            Value::Null(Ty::Geometry),
        ];

        let param = Stmt2BindParam::new(None, Some(tags), None);
        let params = [param];

        let fields = vec![
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
        ];

        let res = bind_params_to_bytes(&params, 100, 200, true, Some(&fields), 0)?;

        #[rustfmt::skip]
        let expected = [
            // fixed headers
            0x64, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // req_id
            0xc8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // stmt_id
            0x09, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // action
            0x01, 0x00, // version
            0xff, 0xff, 0xff, 0xff, // col_idx

            // data
            0x66, 0x01, 0x00, 0x00, // TotalLength
            0x01, 0x00, 0x00, 0x00, // TableCount
            0x11, 0x00, 0x00, 0x00, // TagCount
            0x00, 0x00, 0x00, 0x00, // ColCount
            0x00, 0x00, 0x00, 0x00, // TableNamesOffset
            0x1c, 0x00, 0x00, 0x00, // TagsOffset
            0x00, 0x00, 0x00, 0x00, // ColsOffset

            // tags
            // TagsDataLength
            0x46, 0x01, 0x00, 0x00,
            // TagsBuffer
            // table 0 tags
            // tag 0
            0x12, 0x00, 0x00, 0x00, // TotalLength
            0x09, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x01, // IsNull
            0x00, // HaveLength
            0x00, 0x00, 0x00, 0x00, // BufferLength

            // tag 1
            0x12, 0x00, 0x00, 0x00, // TotalLength
            0x01, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x01, // IsNull
            0x00, // HaveLength
            0x00, 0x00, 0x00, 0x00, // BufferLength

            // tag 2
            0x12, 0x00, 0x00, 0x00, // TotalLength
            0x02, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x01, // IsNull
            0x00, // HaveLength
            0x00, 0x00, 0x00, 0x00, // BufferLength

            // tag 3
            0x12, 0x00, 0x00, 0x00, // TotalLength
            0x03, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x01, // IsNull
            0x00, // HaveLength
            0x00, 0x00, 0x00, 0x00, // BufferLength

            // tag 4
            0x12, 0x00, 0x00, 0x00, // TotalLength
            0x04, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x01, // IsNull
            0x00, // HaveLength
            0x00, 0x00, 0x00, 0x00, // BufferLength

            // tag 5
            0x12, 0x00, 0x00, 0x00, // TotalLength
            0x05, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x01, // IsNull
            0x00, // HaveLength
            0x00, 0x00, 0x00, 0x00, // BufferLength

            // tag 6
            0x12, 0x00, 0x00, 0x00, // TotalLength
            0x06, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x01, // IsNull
            0x00, // HaveLength
            0x00, 0x00, 0x00, 0x00, // BufferLength

            // tag 7
            0x12, 0x00, 0x00, 0x00, // TotalLength
            0x07, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x01, // IsNull
            0x00, // HaveLength
            0x00, 0x00, 0x00, 0x00, // BufferLength

            // tag 8
            0x12, 0x00, 0x00, 0x00, // TotalLength
            0x0b, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x01, // IsNull
            0x00, // HaveLength
            0x00, 0x00, 0x00, 0x00, // BufferLength

            // tag 9
            0x12, 0x00, 0x00, 0x00, // TotalLength
            0x0c, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x01, // IsNull
            0x00, // HaveLength
            0x00, 0x00, 0x00, 0x00, // BufferLength

            // tag 10
            0x12, 0x00, 0x00, 0x00, // TotalLength
            0x0d, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x01, // IsNull
            0x00, // HaveLength
            0x00, 0x00, 0x00, 0x00, // BufferLength

            // tag 11
            0x12, 0x00, 0x00, 0x00, // TotalLength
            0x0e, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x01, // IsNull
            0x00, // HaveLength
            0x00, 0x00, 0x00, 0x00, // BufferLength

            // tag 12
            0x16, 0x00, 0x00, 0x00, // TotalLength
            0x08, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x01, // IsNull
            0x01, // HaveLength
            0x00, 0x00, 0x00, 0x00, // Length
            0x00, 0x00, 0x00, 0x00, // BufferLength

            // tag 13
            0x16, 0x00, 0x00, 0x00, // TotalLength
            0x0a, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x01, // IsNull
            0x01, // HaveLength
            0x00, 0x00, 0x00, 0x00, // Length
            0x00, 0x00, 0x00, 0x00, // BufferLength

            // tag 14
            0x16, 0x00, 0x00, 0x00, // TotalLength
            0x0f, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x01, // IsNull
            0x01, // HaveLength
            0x00, 0x00, 0x00, 0x00, // Length
            0x00, 0x00, 0x00, 0x00, // BufferLength

            // tag 15
            0x16, 0x00, 0x00, 0x00, // TotalLength
            0x10, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x01, // IsNull
            0x01, // HaveLength
            0x00, 0x00, 0x00, 0x00, // Length
            0x00, 0x00, 0x00, 0x00, // BufferLength

            // tag 16
            0x16, 0x00, 0x00, 0x00, // TotalLength
            0x14, 0x00, 0x00, 0x00, // Type
            0x01, 0x00, 0x00, 0x00, // Num
            0x01, // IsNull
            0x01, // HaveLength
            0x00, 0x00, 0x00, 0x00, // Length
            0x00, 0x00, 0x00, 0x00, // BufferLength
        ];

        assert_eq!(res, expected);

        Ok(())
    }
}
