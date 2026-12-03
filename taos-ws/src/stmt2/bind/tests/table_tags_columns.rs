mod cases {
    use super::super::*;

    #[test]
    fn test_bind_params_to_bytes_with_tbnames_tags_and_cols() -> anyhow::Result<()> {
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

        let cols = vec![
            ColumnView::from_millis_timestamp(vec![Some(1726803356466), None, Some(1726803358466)]),
            ColumnView::from_bools(vec![Some(true), None, Some(false)]),
            ColumnView::from_tiny_ints(vec![Some(11), None, Some(12)]),
            ColumnView::from_small_ints(vec![Some(11), None, Some(12)]),
            ColumnView::from_ints(vec![Some(11), None, Some(12)]),
            ColumnView::from_big_ints(vec![Some(11), None, Some(12)]),
            ColumnView::from_floats(vec![Some(11.2), None, Some(12.2)]),
            ColumnView::from_doubles(vec![Some(11.2), None, Some(12.2)]),
            ColumnView::from_unsigned_tiny_ints(vec![Some(11), None, Some(12)]),
            ColumnView::from_unsigned_small_ints(vec![Some(11), None, Some(12)]),
            ColumnView::from_unsigned_ints(vec![Some(11), None, Some(12)]),
            ColumnView::from_unsigned_big_ints(vec![Some(11), None, Some(12)]),
            ColumnView::from_varchar::<&str, _, _, _>(vec![
                Some("varchar1"),
                None,
                Some("varchar2"),
            ]),
            ColumnView::from_nchar::<&str, _, _, _>(vec![Some("nchar1"), None, Some("nchar2")]),
            ColumnView::from_bytes::<&[u8], _, _, _>(vec![
                Some("varbinary1".as_bytes()),
                None,
                Some("varbinary2".as_bytes()),
            ]),
            ColumnView::from_geobytes::<Vec<u8>, _, _, _>(vec![
                Some(vec![
                    0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x59, 0x40,
                    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x59, 0x40,
                ]),
                None,
                Some(vec![
                    0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x59, 0x40,
                    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x59, 0x40,
                ]),
            ]),
        ];

        let param = Stmt2BindParam::new(Some("test1".to_owned()), Some(tags), Some(cols));

        let fields = vec![
            Stmt2Field {
                name: "".to_string(),
                field_type: 1,
                precision: 0,
                scale: 0,
                bytes: 131584,
                bind_type: BindType::TableName,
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
            Stmt2Field {
                name: "ts".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "a".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Column,
            },
            Stmt2Field {
                name: "a".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Column,
            },
            Stmt2Field {
                name: "a".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Column,
            },
            Stmt2Field {
                name: "a".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Column,
            },
            Stmt2Field {
                name: "a".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Column,
            },
            Stmt2Field {
                name: "a".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Column,
            },
            Stmt2Field {
                name: "a".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Column,
            },
            Stmt2Field {
                name: "a".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Column,
            },
            Stmt2Field {
                name: "a".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Column,
            },
            Stmt2Field {
                name: "a".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Column,
            },
            Stmt2Field {
                name: "a".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Column,
            },
            Stmt2Field {
                name: "a".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Column,
            },
            Stmt2Field {
                name: "a".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Column,
            },
            Stmt2Field {
                name: "a".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Column,
            },
            Stmt2Field {
                name: "a".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Column,
            },
            Stmt2Field {
                name: "a".to_string(),
                field_type: 9,
                precision: 0,
                scale: 0,
                bytes: 8,
                bind_type: BindType::Column,
            },
        ];

        let res = bind_params_to_bytes(&[param], 100, 200, true, Some(&fields), 0)?;

        #[rustfmt::skip]
        let expected = [
            // fixed headers
            0x64, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // req_id
            0xc8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // stmt_id
            0x09, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // action
            0x01, 0x00, // version
            0xff, 0xff, 0xff, 0xff, // col_id

            // data
            0x41, 0x04, 0x00, 0x00, // TotalLength
            0x01, 0x00, 0x00, 0x00, // TableCount
            0x11, 0x00, 0x00, 0x00, // TagCount
            0x10, 0x00, 0x00, 0x00, // ColCount
            0x1c, 0x00, 0x00, 0x00, // TableNamesOffset
            0x24, 0x00, 0x00, 0x00, // TagsOffset
            0xda, 0x01, 0x00, 0x00, // ColsOffset

            // table names
            // TableNameLength
            0x06, 0x00,
            // TableNameBuffer
            0x74, 0x65, 0x73, 0x74, 0x31, 0x00,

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


            // cols
            // ColDataLength
            0x63, 0x02, 0x00, 0x00,
            // ColBuffer
            // table 0 cols
            // col 0
            0x2c, 0x00, 0x00, 0x00, // TotalLength
            0x09, 0x00, 0x00, 0x00, // Type
            0x03, 0x00, 0x00, 0x00, // Num
            0x00, 0x01, 0x00, // IsNull
            0x00, // HaveLength
            0x18, 0x00, 0x00, 0x00, // BufferLength
            0x32, 0x2b, 0x80, 0x0d, 0x92, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x33, 0x80, 0x0d, 0x92, 0x01, 0x00, 0x00, // Buffer

            // col 1
            0x17, 0x00, 0x00, 0x00, // TotalLength
            0x01, 0x00, 0x00, 0x00, // Type
            0x03, 0x00, 0x00, 0x00, // Num
            0x00, 0x01, 0x00, // IsNull
            0x00, // HaveLength
            0x03, 0x00, 0x00, 0x00, // BufferLength
            0x01, 0x00, 0x00, // Buffer

            // col 2
            0x17, 0x00, 0x00, 0x00, // TotalLength
            0x02, 0x00, 0x00, 0x00, // Type
            0x03, 0x00, 0x00, 0x00, // Num
            0x00, 0x01, 0x00, // IsNull
            0x00, // HaveLength
            0x03, 0x00, 0x00, 0x00, // BufferLength
            0x0b, 0x00, 0x0c, // Buffer

            // col 3
            0x1a, 0x00, 0x00, 0x00, // TotalLength
            0x03, 0x00, 0x00, 0x00, // Type
            0x03, 0x00, 0x00, 0x00, // Num
            0x00, 0x01, 0x00, // IsNull
            0x00, // HaveLength
            0x06, 0x00, 0x00, 0x00, // BufferLength
            0x0b, 0x00, 0x00, 0x00, 0x0c, 0x00, // Buffer

            // col 4
            0x20, 0x00, 0x00, 0x00, // TotalLength
            0x04, 0x00, 0x00, 0x00, // Type
            0x03, 0x00, 0x00, 0x00, // Num
            0x00, 0x01, 0x00, // IsNull
            0x00, // HaveLength
            0x0c, 0x00, 0x00, 0x00, // BufferLength
            0x0b, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0c, 0x00, 0x00, 0x00, // Buffer

            // col 5
            0x2c, 0x00, 0x00, 0x00, // TotalLength
            0x05, 0x00, 0x00, 0x00, // Type
            0x03, 0x00, 0x00, 0x00, // Num
            0x00, 0x01, 0x00, // IsNull
            0x00, // HaveLength
            0x18, 0x00, 0x00, 0x00, // BufferLength
            0x0b, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0c, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // Buffer

            // col 6
            0x20, 0x00, 0x00, 0x00, // TotalLength
            0x06, 0x00, 0x00, 0x00, // Type
            0x03, 0x00, 0x00, 0x00, // Num
            0x00, 0x01, 0x00, // IsNull
            0x00, // HaveLength
            0x0c, 0x00, 0x00, 0x00, // BufferLength
            0x33, 0x33, 0x33, 0x41, 0x00, 0x00, 0x00, 0x00, 0x33, 0x33, 0x43, 0x41, // Buffer

            // col 7
            0x2c, 0x00, 0x00, 0x00, // TotalLength
            0x07, 0x00, 0x00, 0x00, // Type
            0x03, 0x00, 0x00, 0x00, // Num
            0x00, 0x01, 0x00, // IsNull
            0x00, // HaveLength
            0x18, 0x00, 0x00, 0x00, // BufferLength
            0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x26, 0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x28, 0x40, // Buffer

            // col 8
            0x17, 0x00, 0x00, 0x00, // TotalLength
            0x0b, 0x00, 0x00, 0x00, // Type
            0x03, 0x00, 0x00, 0x00, // Num
            0x00, 0x01, 0x00, // IsNull
            0x00, // HaveLength
            0x03, 0x00, 0x00, 0x00, // BufferLength
            0x0b, 0x00, 0x0c, // Buffer

            // col 9
            0x1a, 0x00, 0x00, 0x00, // TotalLength
            0x0c, 0x00, 0x00, 0x00, // Type
            0x03, 0x00, 0x00, 0x00, // Num
            0x00, 0x01, 0x00, // IsNull
            0x00, // HaveLength
            0x06, 0x00, 0x00, 0x00, // BufferLength
            0x0b, 0x00, 0x00, 0x00, 0x0c, 0x00, // Buffer

            // col 10
            0x20, 0x00, 0x00, 0x00, // TotalLength
            0x0d, 0x00, 0x00, 0x00, // Type
            0x03, 0x00, 0x00, 0x00, // Num
            0x00, 0x01, 0x00, // IsNull
            0x00, // HaveLength
            0x0c, 0x00, 0x00, 0x00, // BufferLength
            0x0b, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0c, 0x00, 0x00, 0x00, // Buffer

            // col 11
            0x2c, 0x00, 0x00, 0x00, // TotalLength
            0x0e, 0x00, 0x00, 0x00, // Type
            0x03, 0x00, 0x00, 0x00, // Num
            0x00, 0x01, 0x00, // IsNull
            0x00, // HaveLength
            0x18, 0x00, 0x00, 0x00, // BufferLength
            0x0b, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0c, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // Buffer

            // col 12
            0x30, 0x00, 0x00, 0x00, // TotalLength
            0x08, 0x00, 0x00, 0x00, // Type
            0x03, 0x00, 0x00, 0x00, // Num
            0x00, 0x01, 0x00, // IsNull
            0x01, // HaveLength
            // Length
            0x08, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00,
            0x08, 0x00, 0x00, 0x00,
            0x10, 0x00, 0x00, 0x00, // BufferLength
            0x76, 0x61, 0x72, 0x63, 0x68, 0x61, 0x72, 0x31, 0x76, 0x61, 0x72, 0x63, 0x68, 0x61, 0x72, 0x32, // Buffer

            // col 13
            0x2c, 0x00, 0x00, 0x00, // TotalLength
            0x0a, 0x00, 0x00, 0x00, // Type
            0x03, 0x00, 0x00, 0x00, // Num
            0x00, 0x01, 0x00, // IsNull
            0x01, // HaveLength
            // Length
            0x06, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00,
            0x06, 0x00, 0x00, 0x00,
            0x0c, 0x00, 0x00, 0x00, // BufferLength
            0x6e, 0x63, 0x68, 0x61, 0x72, 0x31, 0x6e, 0x63, 0x68, 0x61, 0x72, 0x32, // Buffer

            // col 14
            0x34, 0x00, 0x00, 0x00, // TotalLength
            0x10, 0x00, 0x00, 0x00, // Type
            0x03, 0x00, 0x00, 0x00, // Num
            0x00, 0x01, 0x00, // IsNull
            0x01, // HaveLength
            // Length
            0x0a, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00,
            0x0a, 0x00, 0x00, 0x00,
            0x14, 0x00, 0x00, 0x00, // BufferLength
            0x76, 0x61, 0x72, 0x62, 0x69, 0x6e, 0x61, 0x72, 0x79, 0x31, 0x76, 0x61, 0x72, 0x62, 0x69, 0x6e, 0x61, 0x72, 0x79, 0x32, // Buffer

            // col 15
            0x4a, 0x00, 0x00, 0x00, // TotalLength
            0x14, 0x00, 0x00, 0x00, // Type
            0x03, 0x00, 0x00, 0x00, // Num
            0x00, 0x01, 0x00, // IsNull
            0x01, // HaveLength
            // Length
            0x15, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00,
            0x15, 0x00, 0x00, 0x00,
            0x2a, 0x00, 0x00, 0x00, // BufferLength
            0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x59, 0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x59, 0x40, 0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x59, 0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x59, 0x40, // Buffer
        ];

        assert_eq!(res, expected);

        Ok(())
    }
}
