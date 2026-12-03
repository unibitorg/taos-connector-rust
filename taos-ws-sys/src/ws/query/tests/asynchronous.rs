mod cases {
    use super::super::*;

    #[test]
    fn test_taos_query_a() {
        unsafe {
            extern "C" fn cb(param: *mut c_void, res: *mut TAOS_RES, code: c_int) {
                unsafe {
                    assert_eq!(code, 0);
                    assert_eq!(CStr::from_ptr(param as _), c"hello, world");
                    assert!(!res.is_null());

                    let row = taos_fetch_row(res);
                    assert!(!row.is_null());

                    let fields = taos_fetch_fields(res);
                    assert!(!fields.is_null());

                    let num_fields = taos_num_fields(res);
                    assert_eq!(num_fields, 2);

                    let mut str = vec![0 as c_char; 1024];
                    let len = taos_print_row(str.as_mut_ptr(), row, fields, num_fields);
                    assert!(len > 0);
                    println!("str: {:?}, len: {}", CStr::from_ptr(str.as_ptr()), len);

                    taos_free_result(res);
                }
            }

            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1740664844",
                    "create database test_1740664844",
                    "use test_1740664844",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 1)",
                ],
            );

            let sql = c"select * from t0";
            let param = c"hello, world";
            taos_query_a(taos, sql.as_ptr(), cb, param.as_ptr() as _);

            sleep(Duration::from_secs(1));

            test_exec(taos, "drop database test_1740664844");
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_fetch_rows_a() {
        unsafe {
            extern "C" fn fetch_rows_cb(taos: *mut c_void, res: *mut TAOS_RES, num_of_row: c_int) {
                unsafe {
                    println!("fetch_rows_cb, num_of_row: {}", num_of_row);
                    let num_fields = taos_num_fields(res);
                    let fields = taos_fetch_fields(res);
                    if num_of_row > 0 {
                        assert_eq!(num_of_row, 4);
                        for i in 0..num_of_row {
                            let row = taos_fetch_row(res);
                            let mut str = vec![0 as c_char; 1024];
                            let len = taos_print_row(str.as_mut_ptr(), row, fields, num_fields);
                            println!("str: {:?}, len: {}", CStr::from_ptr(str.as_ptr()), len);
                        }
                        taos_fetch_rows_a(res, fetch_rows_cb, taos);
                    } else {
                        println!("fetch_rows_cb, no more data");
                        taos_free_result(res);
                    }
                }
            }

            extern "C" fn query_cb(taos: *mut c_void, res: *mut TAOS_RES, code: c_int) {
                unsafe {
                    println!("query_cb");
                    if code == 0 && !res.is_null() {
                        taos_fetch_rows_a(res, fetch_rows_cb, taos);
                    } else {
                        taos_free_result(res);
                    }
                }
            }

            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1740731669",
                    "create database test_1740731669",
                    "use test_1740731669",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 1)",
                    "insert into t0 values (now+1s, 2)",
                    "insert into t0 values (now+2s, 3)",
                    "insert into t0 values (now+3s, 4)",
                ],
            );

            let sql = c"select * from t0";
            taos_query_a(taos, sql.as_ptr(), query_cb, taos);

            sleep(Duration::from_secs(1));

            test_exec(taos, "drop database test_1740731669");
            taos_close(taos);
        }
    }

    #[test]
    #[ignore]
    fn test_taos_fetch_rows_a_() {
        unsafe {
            extern "C" fn fetch_rows_cb(taos: *mut c_void, res: *mut TAOS_RES, num_of_row: c_int) {
                unsafe {
                    println!("fetch_rows_cb, num_of_row: {}", num_of_row);
                    let num_fields = taos_num_fields(res);
                    let fields = taos_fetch_fields(res);
                    if num_of_row > 0 {
                        for i in 0..num_of_row {
                            let row = taos_fetch_row(res);
                            let mut str = vec![0 as c_char; 1024];
                            let len = taos_print_row(str.as_mut_ptr(), row, fields, num_fields);
                            println!("str: {:?}, len: {}", CStr::from_ptr(str.as_ptr()), len);
                        }
                        taos_fetch_rows_a(res, fetch_rows_cb, taos);
                    } else {
                        println!("fetch_rows_cb, no more data");
                        taos_free_result(res);
                    }
                }
            }

            extern "C" fn query_cb(taos: *mut c_void, res: *mut TAOS_RES, code: c_int) {
                unsafe {
                    println!("query_cb");
                    if code == 0 && !res.is_null() {
                        taos_fetch_rows_a(res, fetch_rows_cb, taos);
                    } else {
                        taos_free_result(res);
                    }
                }
            }

            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1740732937",
                    "create database test_1740732937",
                    "use test_1740732937",
                    "create table t0 (ts timestamp, c1 int)",
                ],
            );

            let ts = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis();

            let num = 7000;
            for i in 0..num {
                let sql = format!("insert into t0 values ({}, {})", ts + i, i);
                test_exec(taos, &sql);
            }

            let sql = c"select * from t0";
            taos_query_a(taos, sql.as_ptr(), query_cb, taos);

            sleep(Duration::from_secs(5));

            test_exec(taos, "drop database test_1740732937");
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_fetch_rows_a_large_batch() {
        #[repr(C)]
        struct Param {
            rows: usize,
            done_sender: flume::Sender<()>,
        }

        unsafe {
            taos_init();
            let taos = test_connect();

            let ts = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64;

            let num = 10000;
            let mut sql = "insert into t0 values ".to_string();
            for i in 0..num {
                sql.push_str(&format!("({}, {}) ", ts + i, i));
            }

            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1751610087",
                    "create database test_1751610087",
                    "use test_1751610087",
                    "create table t0(ts timestamp, c1 int)",
                    &sql,
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());

            extern "C" fn cb(param: *mut c_void, res: *mut TAOS_RES, num_of_rows: c_int) {
                unsafe {
                    let para = (param as *mut Param).as_mut().unwrap();
                    tracing::trace!("cb, num_of_rows: {}, rows: {}", num_of_rows, para.rows);
                    if num_of_rows > 0 {
                        para.rows += num_of_rows as usize;
                        taos_fetch_rows_a(res, cb, param);
                    } else if num_of_rows < 0 {
                        let errstr = taos_errstr(res);
                        tracing::trace!("failed to fetch rows: {:?}", CStr::from_ptr(errstr));
                    } else {
                        tracing::trace!("no more data, total rows fetched: {}", para.rows);
                        let _ = para.done_sender.send(());
                    }
                }
            }

            let (done_tx, done_rx) = flume::bounded(1);

            let mut param = Param {
                rows: 0,
                done_sender: done_tx,
            };

            taos_fetch_rows_a(res, cb, &mut param as *mut _ as *mut _);

            let _ = done_rx.recv();
            assert_eq!(param.rows, num as usize);

            taos_free_result(res);
            test_exec(taos, "drop database test_1751610087");
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_fetch_raw_block_a() {
        unsafe {
            extern "C" fn cb(param: *mut c_void, res: *mut TAOS_RES, code: c_int) {
                unsafe {
                    assert_eq!(code, 0);
                    assert!(!res.is_null());
                    assert!(!param.is_null());
                    assert_eq!(CStr::from_ptr(param as _), c"hello");

                    let row = taos_result_block(res);
                    assert!(!row.is_null());

                    let fields = taos_fetch_fields(res);
                    assert!(!fields.is_null());

                    let num_fields = taos_num_fields(res);
                    assert_eq!(num_fields, 2);

                    let mut str = vec![0 as c_char; 1024];
                    let len = taos_print_row(str.as_mut_ptr(), *row, fields, num_fields);
                    assert!(len > 0);
                    println!("str: {:?}, len: {}", CStr::from_ptr(str.as_ptr()), len);
                }
            }

            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1741443150",
                    "create database test_1741443150",
                    "use test_1741443150",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 1)",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let param = c"hello";
            taos_fetch_raw_block_a(res, cb, param.as_ptr() as _);

            sleep(Duration::from_secs(1));

            taos_free_result(res);

            test_exec(taos, "drop database test_1741443150");
            taos_close(taos);
        }
    }
}
