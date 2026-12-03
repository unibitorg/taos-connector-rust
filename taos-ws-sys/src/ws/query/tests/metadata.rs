mod cases {
    use super::super::*;

    #[test]
    fn test_taos_result_precision() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1737102399",
                    "create database test_1737102399",
                    "use test_1737102399",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 1)",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let precision: Precision = taos_result_precision(res).into();
            assert_eq!(precision, Precision::Millisecond);

            taos_free_result(res);
            test_exec(taos, "drop database test_1737102399");
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_field_count() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1737102400",
                    "create database test_1737102400",
                    "use test_1737102400",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 1)",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let count = taos_field_count(res);
            assert_eq!(count, 2);

            taos_free_result(res);
            test_exec(taos, "drop database test_1737102400");
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_num_fields() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1737102401",
                    "create database test_1737102401",
                    "use test_1737102401",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 1)",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let num = taos_num_fields(res);
            assert_eq!(num, 2);

            taos_free_result(res);
            test_exec(taos, "drop database test_1737102401");
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_affected_rows() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1737102402",
                    "create database test_1737102402",
                    "use test_1737102402",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 1)",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let rows = taos_affected_rows(res);
            assert_eq!(rows, 0);

            taos_free_result(res);

            let res = taos_query(taos, c"insert into t0 values (now, 2)".as_ptr());
            assert!(!res.is_null());

            let rows = taos_affected_rows(res);
            assert_eq!(rows, 1);

            taos_free_result(res);

            test_exec(taos, "drop database test_1737102402");
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_affected_rows64() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1737102403",
                    "create database test_1737102403",
                    "use test_1737102403",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 1)",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let rows = taos_affected_rows64(res);
            assert_eq!(rows, 0);

            taos_free_result(res);

            let res = taos_query(taos, c"insert into t0 values (now, 2)".as_ptr());
            assert!(!res.is_null());

            let rows = taos_affected_rows(res);
            assert_eq!(rows, 1);

            taos_free_result(res);

            test_exec(taos, "drop database test_1737102403");
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_fetch_fields() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1737102404",
                    "create database test_1737102404",
                    "use test_1737102404",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 1)",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let fields = taos_fetch_fields(res);
            assert!(!fields.is_null());

            taos_free_result(res);
            test_exec(taos, "drop database test_1737102404");
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_is_null() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1737102408",
                    "create database test_1737102408",
                    "use test_1737102408",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 1)",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let is_null = taos_is_null(res, 0, 0);
            assert!(is_null);

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let is_null = taos_is_null(res, 0, 0);
            assert!(!is_null);

            let is_null = taos_is_null(ptr::null_mut(), 0, 0);
            assert!(is_null);

            taos_free_result(res);
            test_exec(taos, "drop database test_1737102408");
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_data_type() {
        unsafe {
            let type_null_ptr = taos_data_type(0);
            let type_null = CStr::from_ptr(type_null_ptr);
            assert_eq!(type_null, c"TSDB_DATA_TYPE_NULL");

            let type_geo_ptr = taos_data_type(20);
            let type_geo = CStr::from_ptr(type_geo_ptr);
            assert_eq!(type_geo, c"TSDB_DATA_TYPE_GEOMETRY");

            let type_invalid = taos_data_type(100);
            assert_eq!(type_invalid, ptr::null(),);
        }
    }

    #[test]
    fn test_taos_is_null_by_column() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1740644681",
                    "create database test_1740644681",
                    "use test_1740644681",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now+1s, 1)",
                    "insert into t0 values (now+2s, null)",
                    "insert into t0 values (now+3s, 2)",
                    "insert into t0 values (now+4s, null)",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let mut rows = 0;
            let mut data = ptr::null_mut();
            let code = taos_fetch_raw_block(res, &mut rows, &mut data);
            assert_eq!(code, 0);
            assert_eq!(rows, 4);
            assert!(!data.is_null());

            let mut rows = 100;
            let mut result = vec![false; rows as _];
            let code = taos_is_null_by_column(res, 1, result.as_mut_ptr(), &mut rows);
            assert_eq!(code, 0);
            assert_eq!(rows, 4);

            assert!(!result[0]);
            assert!(result[1]);
            assert!(!result[2]);
            assert!(result[3]);

            taos_free_result(res);

            test_exec(taos, "drop database test_1740644681");
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_fetch_fields_e() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1743154970",
                    "create database test_1743154970",
                    "use test_1743154970",
                    "create table t0 (ts timestamp, c1 int, c2 decimal(10, 2), c3 decimal(38, 20))",
                    "insert into t0 values (now, 1, 1234.56, 1234567890.123456789)",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let fields = taos_fetch_fields_e(res);
            assert!(!fields.is_null());

            let num_fields = taos_num_fields(res);
            assert_eq!(num_fields, 4);

            let fields = slice::from_raw_parts(fields, num_fields as _);

            assert_eq!(fields[0].r#type, TSDB_DATA_TYPE_TIMESTAMP as i8);
            assert_eq!(fields[0].bytes, 8);

            assert_eq!(fields[1].r#type, TSDB_DATA_TYPE_INT as i8);
            assert_eq!(fields[1].bytes, 4);

            assert_eq!(fields[2].r#type, TSDB_DATA_TYPE_DECIMAL64 as i8);
            assert_eq!(fields[2].bytes, 8);
            assert_eq!(fields[2].precision, 10);
            assert_eq!(fields[2].scale, 2);

            assert_eq!(fields[3].r#type, TSDB_DATA_TYPE_DECIMAL as i8);
            assert_eq!(fields[3].bytes, 16);
            assert_eq!(fields[3].precision, 38);
            assert_eq!(fields[3].scale, 20);

            taos_free_result(res);
            test_exec(taos, "drop database test_1743154970");
            taos_close(taos);
        }
    }
}
