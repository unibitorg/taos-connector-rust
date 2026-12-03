mod cases {
    use super::super::*;

    #[test]
    #[should_panic = "no params to bind"]
    fn test_bind_params_to_bytes_without_params() {
        let _ = bind_params_to_bytes(&[], 100, 200, true, None, 0).unwrap();
    }

    #[test]
    fn test_bind_params_to_bytes_without_fields() {
        let fields = vec![];
        let test_cases = vec![None, Some(&fields)];
        for fields in test_cases {
            let param = Stmt2BindParam::new(None, None, None);
            let res = bind_params_to_bytes(&[param], 100, 200, true, fields, 0);
            assert!(res.is_err());
        }
    }

    #[test]
    fn test_bind_params_to_bytes_without_tbnames() {
        let test_cases = vec![None, Some(String::new())];
        for tbname in test_cases {
            let param = Stmt2BindParam::new(tbname, None, None);

            let fields = vec![Stmt2Field {
                name: "".to_string(),
                field_type: 1,
                precision: 0,
                scale: 0,
                bytes: 131584,
                bind_type: BindType::TableName,
            }];

            let res = bind_params_to_bytes(&[param], 100, 200, true, Some(&fields), 0);
            assert!(res.is_err());
        }
    }

    #[test]
    #[should_panic = "tags is empty"]
    fn test_bind_params_to_bytes_without_tags() {
        let param = Stmt2BindParam::new(None, None, None);

        let fields = vec![Stmt2Field {
            name: "".to_string(),
            field_type: 1,
            precision: 0,
            scale: 0,
            bytes: 131584,
            bind_type: BindType::Tag,
        }];

        let _ = bind_params_to_bytes(&[param], 100, 200, true, Some(&fields), 0).unwrap();
    }

    #[test]
    #[should_panic = "tags len mismatch"]
    fn test_bind_params_to_bytes_tags_len_mismatch() {
        let tags = vec![Value::Int(1)];
        let param = Stmt2BindParam::new(None, Some(tags), None);

        let fields = vec![
            Stmt2Field {
                name: "".to_string(),
                field_type: 1,
                precision: 0,
                scale: 0,
                bytes: 131584,
                bind_type: BindType::Tag,
            },
            Stmt2Field {
                name: "".to_string(),
                field_type: 1,
                precision: 0,
                scale: 0,
                bytes: 131584,
                bind_type: BindType::Tag,
            },
        ];

        let _ = bind_params_to_bytes(&[param], 100, 200, true, Some(&fields), 0).unwrap();
    }

    #[test]
    #[should_panic = "columns is empty"]
    fn test_bind_params_to_bytes_without_cols() {
        let param = Stmt2BindParam::new(None, None, None);

        let fields = vec![Stmt2Field {
            name: "".to_string(),
            field_type: 1,
            precision: 0,
            scale: 0,
            bytes: 131584,
            bind_type: BindType::Column,
        }];

        let _ = bind_params_to_bytes(&[param], 100, 200, true, Some(&fields), 0).unwrap();
    }

    #[test]
    #[should_panic = "columns len mismatch"]
    fn test_bind_params_to_bytes_cols_len_mismatch() {
        let cols = vec![ColumnView::from_ints(vec![1])];
        let param = Stmt2BindParam::new(None, None, Some(cols));

        let fields = vec![
            Stmt2Field {
                name: "".to_string(),
                field_type: 1,
                precision: 0,
                scale: 0,
                bytes: 131584,
                bind_type: BindType::Column,
            },
            Stmt2Field {
                name: "".to_string(),
                field_type: 1,
                precision: 0,
                scale: 0,
                bytes: 131584,
                bind_type: BindType::Column,
            },
        ];

        let _ = bind_params_to_bytes(&[param], 100, 200, true, Some(&fields), 0).unwrap();
    }

    #[test]
    #[should_panic = "column does not support json type"]
    fn test_bind_params_to_bypes_with_json_col() {
        let cols = vec![ColumnView::from_json(vec!["{\"key\":\"value\"}"])];
        let param = Stmt2BindParam::new(None, None, Some(cols));

        let fields = vec![Stmt2Field {
            name: "".to_string(),
            field_type: 1,
            precision: 0,
            scale: 0,
            bytes: 131584,
            bind_type: BindType::Column,
        }];

        let _ = bind_params_to_bytes(&[param], 100, 200, true, Some(&fields), 0).unwrap();
    }
}
