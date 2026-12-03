mod cases {
    use super::super::*;

    #[test]
    fn test_taos_query() {
        let taos = test_connect();
        test_exec_many(
            taos,
            &[
                "drop database if exists test_1737102397",
                "create database test_1737102397",
                "use test_1737102397",
                "create table t0 (ts timestamp, c1 int)",
                "insert into t0 values (now, 1)",
                "select * from t0",
                "create table s0 (ts timestamp, c1 int) tags (t1 int)",
                "create table d0 using s0 tags(1)",
                "insert into d0 values (now, 1)",
                "select * from d0",
                "insert into d1 using s0 tags(2) values(now, 1)",
                "select * from d1",
                "select * from s0",
                "drop database test_1737102397",
            ],
        );

        unsafe { taos_close(taos) };
    }

    #[test]
    fn test_taos_fetch_row() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1737102398",
                    "create database test_1737102398",
                    "use test_1737102398",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 1)",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            taos_free_result(res);
            test_exec(taos, "drop database test_1737102398");
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_fetch_row_errno_from_res_after_global_clear() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1775734869",
                    "create database test_1775734869",
                    "use test_1775734869",
                ],
            );

            let line = c"m1,t=t1 c1=1i 1741153642000";
            let mut total_rows = 0;

            let res = crate::ws::sml::taos_schemaless_insert_raw(
                taos,
                line.as_ptr() as *mut c_char,
                line.to_bytes().len() as c_int,
                &mut total_rows,
                crate::ws::sml::TSDB_SML_PROTOCOL_TYPE::TSDB_SML_LINE_PROTOCOL as c_int,
                crate::ws::sml::TSDB_SML_TIMESTAMP_TYPE::TSDB_SML_TIMESTAMP_MILLI_SECONDS as c_int,
            );

            assert!(!res.is_null());

            let row = taos_fetch_row(res);
            assert!(row.is_null());

            let code_from_res = taos_errno(res);
            assert_ne!(code_from_res, 0);

            clear_error_info();
            assert_eq!(taos_errno(ptr::null_mut()), 0);

            let code_from_res_after_clear = taos_errno(res);
            assert_eq!(code_from_res_after_clear, code_from_res);

            taos_free_result(res);
            test_exec(taos, "drop database if exists test_1775734869");
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_select_db() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1737102405",
                    "create database test_1737102405",
                ],
            );

            let res = taos_select_db(taos, c"test_1737102405".as_ptr());
            assert_eq!(res, 0);

            test_exec_many(
                taos,
                &[
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 1)",
                    "drop database test_1737102405",
                ],
            );

            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_stop_query() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1737102407",
                    "create database test_1737102407",
                    "use test_1737102407",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 1)",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            taos_stop_query(res);
            let errno = taos_errno(ptr::null_mut());
            assert_eq!(errno, 0);

            taos_free_result(res);
            test_exec(taos, "drop database test_1737102407");
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_is_update_query() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1737102409",
                    "create database test_1737102409",
                    "use test_1737102409",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 1)",
                ],
            );

            let res = taos_query(taos, c"insert into t0 values (now, 2)".as_ptr());
            assert!(!res.is_null());

            let is_update = taos_is_update_query(res);
            assert!(is_update);

            taos_free_result(res);

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let is_update = taos_is_update_query(res);
            assert!(!is_update);

            taos_free_result(res);

            let is_update = taos_is_update_query(ptr::null_mut());
            assert!(is_update);

            test_exec(taos, "drop database test_1737102409");
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_get_server_info() {
        unsafe {
            let taos = test_connect();
            let server_info = taos_get_server_info(taos);
            assert!(!server_info.is_null());
            let server_info = CStr::from_ptr(server_info).to_str().unwrap();
            println!("server_info: {server_info}");
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_get_client_info_default() {
        unsafe {
            let client_info = taos_get_client_info();
            assert!(!client_info.is_null());
            let client_info = CStr::from_ptr(client_info).to_str().unwrap();
            assert_eq!(client_info, env!("CARGO_PKG_VERSION"));
        }
    }

    #[test]
    #[ignore]
    fn test_taos_get_client_info_injected() {
        unsafe {
            let client_info = taos_get_client_info();
            assert!(!client_info.is_null());
            let client_info = CStr::from_ptr(client_info).to_str().unwrap();
            assert_eq!(client_info, "3.9.9.9");
        }
    }

    #[test]
    fn test_taos_get_current_db() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1737102411",
                    "create database test_1737102411",
                ],
            );
            taos_close(taos);

            let taos = taos_connect(
                c"localhost".as_ptr(),
                ptr::null(),
                ptr::null(),
                c"test_1737102411".as_ptr(),
                6041,
            );
            assert!(!taos.is_null());

            let mut db = vec![0 as c_char; 1024];
            let mut required = 0;
            let code = taos_get_current_db(taos, db.as_mut_ptr(), db.len() as _, &mut required);
            assert_eq!(code, 0);
            println!("db: {:?}", CStr::from_ptr(db.as_ptr()));

            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_get_current_db_without_db() {
        unsafe {
            let taos = test_connect();
            let mut db = vec![0 as c_char; 1024];
            let mut required = 0;
            let code = taos_get_current_db(taos, db.as_mut_ptr(), db.len() as _, &mut required);
            assert!(code != 0);
            let errstr = taos_errstr(ptr::null_mut());
            println!("errstr: {:?}", CStr::from_ptr(errstr));
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_validate_sql() {
        unsafe {
            let taos = test_connect();
            let sql = c"create database if not exists test_1741339814";
            let code = taos_validate_sql(taos, sql.as_ptr());
            assert_eq!(code, 0);
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_check_server_status() {
        unsafe {
            let max_len = 20;
            let mut details = vec![0 as c_char; max_len];
            let fqdn = c"localhost";
            let status =
                taos_check_server_status(fqdn.as_ptr(), 6030, details.as_mut_ptr(), max_len as _);
            assert_eq!(status, TSDB_SERVER_STATUS::TSDB_SRV_STATUS_SERVICE_OK);
            let details = CStr::from_ptr(details.as_ptr());
            println!("status: {status:?}, details: {details:?}");
        }

        unsafe {
            let max_len = 20;
            let mut details = vec![0 as c_char; max_len];
            let status =
                taos_check_server_status(ptr::null(), 0, details.as_mut_ptr(), max_len as _);
            assert_eq!(status, TSDB_SERVER_STATUS::TSDB_SRV_STATUS_SERVICE_OK);
            let details = CStr::from_ptr(details.as_ptr());
            println!("status: {status:?}, details: {details:?}");
        }
    }

    #[test]
    #[ignore]
    fn test_ipv6() {
        unsafe {
            let taos = taos_connect(
                c"[::1]".as_ptr(),
                ptr::null(),
                ptr::null(),
                ptr::null(),
                6041,
            );
            assert!(!taos.is_null());

            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1748918064",
                    "create database test_1748918064",
                    "use test_1748918064",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (1741660079228, 1)",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let fields = taos_fetch_fields(res);
            assert!(!fields.is_null());

            let num_fields = taos_num_fields(res);
            assert_eq!(num_fields, 2);

            let mut str = vec![0 as c_char; 1024];
            let len = taos_print_row(str.as_mut_ptr(), row, fields, num_fields);
            assert_eq!(len, 15);
            assert_eq!(
                "1741660079228 1",
                CStr::from_ptr(str.as_ptr()).to_str().unwrap()
            );

            taos_free_result(res);
            test_exec(taos, "drop database test_1748918064");
            taos_close(taos);
        }
    }

    #[cfg(feature = "test-new-feat")]
    #[test]
    fn test_blob() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1753149897",
                    "create database test_1753149897",
                    "use test_1753149897",
                    "create table t0 (ts timestamp, c1 int, c2 blob)",
                    "insert into t0 values (1741660079228, 1, NULL)",
                    "insert into t0 values (1741660079229, 2, '')",
                    "insert into t0 values (1741660079230, 3, 'hello')",
                    "insert into t0 values (1741660079231, 4, '\\x12345678')",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let fields = taos_fetch_fields(res);
            assert!(!fields.is_null());

            let num_fields = taos_num_fields(res);
            assert_eq!(num_fields, 3);

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let mut str = vec![0 as c_char; 1024];
            let _ = taos_print_row(str.as_mut_ptr(), row, fields, num_fields);
            assert_eq!(
                CStr::from_ptr(str.as_ptr()).to_str().unwrap(),
                "1741660079228 1 NULL",
            );

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let mut str = vec![0 as c_char; 1024];
            let _ = taos_print_row(str.as_mut_ptr(), row, fields, num_fields);
            assert_eq!(
                CStr::from_ptr(str.as_ptr()).to_str().unwrap(),
                "1741660079229 2 \\x",
            );

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let mut str = vec![0 as c_char; 1024];
            let _ = taos_print_row(str.as_mut_ptr(), row, fields, num_fields);
            assert_eq!(
                CStr::from_ptr(str.as_ptr()).to_str().unwrap(),
                "1741660079230 3 \\x68656C6C6F",
            );

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let mut str = vec![0 as c_char; 1024];
            let _ = taos_print_row(str.as_mut_ptr(), row, fields, num_fields);
            assert_eq!(
                CStr::from_ptr(str.as_ptr()).to_str().unwrap(),
                "1741660079231 4 \\x12345678",
            );

            taos_free_result(res);
            test_exec(taos, "drop database test_1753149897");
            taos_close(taos);
        }
    }
}
