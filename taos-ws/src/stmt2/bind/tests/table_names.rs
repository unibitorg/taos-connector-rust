mod cases {
    use super::super::*;

    #[test]
    fn test_bind_params_to_bytes_with_tbnames() -> anyhow::Result<()> {
        let param1 = Stmt2BindParam::new(Some("test1".to_owned()), None, None);
        let param2 = Stmt2BindParam::new(Some("test2".to_owned()), None, None);
        let param3 = Stmt2BindParam::new(Some("test3".to_owned()), None, None);
        let params = [param1, param2, param3];

        let fields = vec![Stmt2Field {
            name: "".to_string(),
            field_type: 1,
            precision: 0,
            scale: 0,
            bytes: 131584,
            bind_type: BindType::TableName,
        }];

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
            0x34, 0x00, 0x00, 0x00, // TotalLength
            0x03, 0x00, 0x00, 0x00, // TableCount
            0x00, 0x00, 0x00, 0x00, // TagCount
            0x00, 0x00, 0x00, 0x00, // ColCount
            0x1c, 0x00, 0x00, 0x00, // TableNamesOffset
            0x00, 0x00, 0x00, 0x00, // TagsOffset
            0x00, 0x00, 0x00, 0x00, // ColsOffset

            // table names
            // TableNameLength
            0x06, 0x00,
            0x06, 0x00,
            0x06, 0x00,
            // TableNameBuffer
            0x74, 0x65, 0x73, 0x74, 0x31, 0x00,
            0x74, 0x65, 0x73, 0x74, 0x32, 0x00,
            0x74, 0x65, 0x73, 0x74, 0x33, 0x00,
        ];

        assert_eq!(res, expected);

        Ok(())
    }
}
