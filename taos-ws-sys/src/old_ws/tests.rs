use crate::old_ws::rows::*;
mod cases {
    use super::*;

    use super::super::*;

    #[test]
    fn test_result() {
        assert_eq!(
            std::mem::size_of::<WsMaybeError<ResultSet>>(),
            std::mem::size_of::<WsMaybeError<()>>()
        );
    }

    #[test]
    fn test_client_info() {
        unsafe {
            let pclient_info = ws_get_client_info();
            dbg!(CStr::from_ptr(pclient_info));
            assert_eq!(
                CStr::from_ptr(pclient_info).to_str().unwrap(),
                env!("CARGO_PKG_VERSION")
            );
        }
    }

    #[test]
    fn test_server_info() {
        unsafe {
            let taos = ws_connect(c"http://localhost:6041".as_ptr());
            assert!(!taos.is_null());

            let version = ws_get_server_info(taos);
            dbg!(CStr::from_ptr(version as _));

            assert_eq!(ws_close(taos), 0);
        }
    }

    #[test]
    #[ignore]
    fn dsn_error() {
        init_env();
        unsafe {
            let taos = ws_connect(b"ws://unknown-host:15237\0" as *const u8 as _);
            assert!(taos.is_null(), "connection return NULL when failed");
            // check taos.is_null() when in production use case.
            if taos.is_null() {
                let code = ws_errno(taos);
                assert!(code != 0);
                let str = ws_errstr(taos);
                dbg!(CStr::from_ptr(str));
            }
        }
    }

    #[test]
    fn query_error() {
        init_env();
        unsafe {
            let taos = ws_connect(b"ws://localhost:6041\0" as *const u8 as _);
            assert!(!taos.is_null(), "client pointer is not null when success");

            let sql = b"show x\0" as *const u8 as _;
            let rs = ws_query(taos, sql);
            let code = ws_errno(rs);
            let err = CStr::from_ptr(ws_errstr(rs) as _);
            // Incomplete SQL statement
            assert!(code != 0);
            assert!(err
                .to_str()
                .unwrap()
                .match_indices("Incomplete SQL statement")
                .next()
                .is_some());
            assert_eq!(ws_free_result(rs), 0);

            assert_eq!(ws_close(taos), 0);
        }
    }

    #[test]
    fn is_update_query() {
        init_env();
        unsafe {
            let taos = ws_connect(b"ws://localhost:6041\0" as *const u8 as _);
            assert!(!taos.is_null(), "client pointer is not null when success");

            let sql = b"show databases\0" as *const u8 as _;
            let rs = ws_query(taos, sql);
            let code = ws_errno(rs);
            assert!(code == 0);
            assert!(!ws_is_update_query(rs));
            assert_eq!(ws_free_result(rs), 0);

            let sql = b"create database if not exists ws_is_update\0" as *const u8 as _;
            let rs = ws_query(taos, sql);
            let code = ws_errno(rs);
            assert!(code == 0);
            assert!(ws_is_update_query(rs));
            assert_eq!(ws_free_result(rs), 0);

            assert_eq!(ws_close(taos), 0);
        }
    }

    #[test]
    fn ts_to_rfc3339() {
        unsafe {
            let mut ts = [0; 192];
            ws_timestamp_to_rfc3339(ts.as_mut_ptr(), 0, 0, true);
            let s = CStr::from_ptr(ts.as_ptr() as _);
            dbg!(s);
        }
    }

    #[test]
    fn connect_with_null() {
        unsafe {
            let taos = ws_connect(std::ptr::null());
            assert!(!taos.is_null());
            assert_eq!(ws_close(taos), 0);
        }
    }

    #[test]
    fn test_affected_row() {
        init_env();

        unsafe {
            let taos = ws_connect(b"ws://localhost:6041\0" as *const u8 as _);
            if taos.is_null() {
                let code = ws_errno(taos);
                assert!(code != 0);
                let str = ws_errstr(taos);
                dbg!(CStr::from_ptr(str));
            }
            assert!(!taos.is_null());

            macro_rules! execute {
                ($sql:expr) => {
                    let sql = $sql as *const u8 as _;
                    let rs = ws_query(taos, sql);
                    let code = ws_errno(rs);
                    assert!(code == 0, "{:?}", CStr::from_ptr(ws_errstr(rs)));
                    ws_free_result(rs);
                };
            }

            execute!(b"drop database if exists ws_affected_row\0");
            execute!(b"create database ws_affected_row keep 36500\0");
            execute!(b"create table ws_affected_row.s1 (ts timestamp, v int, b binary(100))\0");

            let rs = ws_query(
                taos,
                b"insert into ws_affected_row.s1 values (now, 1, 'hello')\0" as *const u8 as _,
            );
            let row = ws_affected_rows(rs);
            assert_eq!(row, 1);
            assert_eq!(ws_free_result(rs), 0);

            let rs = ws_query(
                taos,
                b"insert into ws_affected_row.s1 values (now, 2, 'world')\0" as *const u8 as _,
            );
            let row = ws_affected_rows64(rs);
            assert_eq!(row, 1);
            assert_eq!(ws_free_result(rs), 0);

            execute!(b"drop database if exists ws_affected_row\0");
            assert_eq!(ws_close(taos), 0);
        }
    }

    #[test]
    fn connect() {
        init_env();
        unsafe {
            let taos = ws_connect(b"http://localhost:6041\0" as *const u8 as _);
            if taos.is_null() {
                let code = ws_errno(taos);
                assert!(code != 0);
                let str = ws_errstr(taos);
                dbg!(CStr::from_ptr(str));
            }
            assert!(!taos.is_null());

            let version = ws_get_server_info(taos);
            dbg!(CStr::from_ptr(version as _));

            let sql = b"select ts, phase from test.d0 limit 10\0" as *const u8 as _;
            let rs = ws_query(taos, sql);

            let code = ws_errno(rs);
            let errstr = CStr::from_ptr(ws_errstr(rs));

            if code != 0 {
                dbg!(errstr);
                ws_free_result(rs);
                ws_close(taos);
                return;
            }
            assert_eq!(code, 0, "{errstr:?}");

            let affected_rows = ws_affected_rows(rs);
            assert!(affected_rows == 0);

            let affected_rows64 = ws_affected_rows64(rs);
            assert!(affected_rows64 == 0);

            let cols = ws_field_count(rs);
            dbg!(cols);
            // assert!(num_of_fields == 21);
            let fields = ws_fetch_fields(rs);

            for field in std::slice::from_raw_parts(fields, cols as usize) {
                dbg!(field);
            }

            let mut block: *const c_void = std::ptr::null();
            let mut rows = 0;
            let code = ws_fetch_raw_block(rs, &mut block as *mut *const c_void, &mut rows as _);
            assert_eq!(code, 0);

            let is_null = ws_is_null(rs, 0, 0);
            assert!(!is_null);
            let is_null = ws_is_null(rs, 0, cols);
            assert!(is_null);
            let is_null = ws_is_null(rs, 0, 1);
            assert!(!is_null);

            dbg!(rows);
            for row in 0..rows {
                for col in 0..cols {
                    let mut ty: Ty = Ty::Null;
                    let mut len = 0u32;
                    let v =
                        ws_get_value_in_block(rs, row, col, &mut ty as *mut Ty as _, &mut len as _);
                    print!("({row}, {col}): ");
                    if v.is_null() || ty.is_null() {
                        println!("NULL");
                        continue;
                    }
                    match ty {
                        Ty::Null => println!("NULL"),
                        Ty::Bool => println!("{}", *(v as *const bool)),
                        Ty::TinyInt => println!("{}", *(v as *const i8)),
                        Ty::SmallInt => println!("{}", (v as *const i16).read_unaligned()),
                        Ty::Int => println!("{}", (v as *const i32).read_unaligned()),
                        Ty::BigInt => println!("{}", (v as *const i64).read_unaligned()),
                        Ty::Float => println!("{}", (v as *const f32).read_unaligned()),
                        Ty::Double => println!("{}", (v as *const f64).read_unaligned()),
                        Ty::VarChar => println!(
                            "{}",
                            std::str::from_utf8(std::slice::from_raw_parts(
                                v as *const u8,
                                len as usize
                            ))
                            .unwrap()
                        ),
                        Ty::Timestamp => println!("{}", (v as *const i64).read_unaligned()),
                        Ty::NChar => println!(
                            "{}",
                            std::str::from_utf8(std::slice::from_raw_parts(
                                v as *const u8,
                                len as usize
                            ))
                            .unwrap()
                        ),
                        Ty::UTinyInt => println!("{}", *(v as *const u8)),
                        Ty::USmallInt => println!("{}", *(v as *const u16)),
                        Ty::UInt => println!("{}", *(v as *const u32)),
                        Ty::UBigInt => println!("{}", *(v as *const u64)),
                        Ty::Json => println!(
                            "{}",
                            std::str::from_utf8(std::slice::from_raw_parts(
                                v as *const u8,
                                len as usize
                            ))
                            .unwrap()
                        ),
                        Ty::VarBinary => todo!(),
                        Ty::Decimal => todo!(),
                        Ty::Blob => todo!(),
                        Ty::MediumBlob => todo!(),
                        _ => todo!(),
                    }
                }
            }
        }
    }

    #[test]
    fn kepware_connect() {
        let stack_size = 1024 * 1024;

        let handle = thread::Builder::new()
            .stack_size(stack_size)
            .spawn(|| {
                let dsn = "http://localhost:6041?company=kepware";

                init_env();
                unsafe {
                    let c_dsn = CString::new(dsn).expect("CString::new failed");

                    let taos = ws_connect(c_dsn.as_ptr() as *const u8 as _);
                    if taos.is_null() {
                        let code = ws_errno(taos);
                        assert!(code != 0);
                        let str = ws_errstr(taos);
                        dbg!(CStr::from_ptr(str));
                    }
                    assert!(!taos.is_null());

                    let version = ws_get_server_info(taos);
                    dbg!(CStr::from_ptr(version as _));
                    assert_eq!(ws_close(taos), 0);
                }
            })
            .expect("Failed to spawn thread");

        handle.join().expect("Thread panicked");
    }

    #[test]
    fn test_connect() {
        let dsn = "http://localhost:6041";

        init_env();
        unsafe {
            let c_dsn = CString::new(dsn).expect("CString::new failed");

            let taos = ws_connect(c_dsn.as_ptr() as *const u8 as _);
            if taos.is_null() {
                let code = ws_errno(taos);
                assert!(code != 0);
                let str = ws_errstr(taos);
                dbg!(CStr::from_ptr(str));
            }
            assert!(!taos.is_null());

            let version = ws_get_server_info(taos);
            dbg!(CStr::from_ptr(version as _));

            assert_eq!(ws_close(taos), 0);
        }
    }

    #[test]
    fn test_timing() {
        use std::time::Instant;
        init_env();
        unsafe {
            let taos = ws_connect(b"http://localhost:6041\0".as_ptr() as *const u8 as _);
            if taos.is_null() {
                let code = ws_errno(taos);
                assert!(code != 0);
                let str = ws_errstr(taos);
                dbg!(CStr::from_ptr(str));
            }
            assert!(!taos.is_null());

            let sql = b"show databases;\0" as *const u8 as _;

            let start = Instant::now();
            let rs = ws_query(taos, sql);
            let timing1 = ws_take_timing(rs);

            let mut block: *const c_void = std::ptr::null();
            let mut rows = 0;
            let code = ws_fetch_raw_block(rs, &mut block as *mut *const c_void, &mut rows as _);
            assert_eq!(code, 0);

            let end = Instant::now();

            let duration = end.duration_since(start);
            println!("total: {:?}", duration.as_nanos());

            let timing2 = ws_take_timing(rs);
            ws_free_result(rs);
            ws_close(taos);
            dbg!((timing1) as u128);
            dbg!((timing2) as u128);
            dbg!((timing2 + timing1) as u128);
            assert!(((timing1 + timing2) as u64) < duration.as_nanos() as u64);
        }
    }

    #[test]
    fn simple_fetch_row_test() {
        init_env();

        unsafe {
            let taos = ws_connect(b"http://localhost:6041\0" as *const u8 as _);
            if taos.is_null() {
                let code = ws_errno(taos);
                assert!(code != 0);
                let str = ws_errstr(taos);
                dbg!(CStr::from_ptr(str));
            }
            assert!(!taos.is_null());

            let version = ws_get_server_info(taos);
            dbg!(CStr::from_ptr(version as _));

            let sql = b"select ts, groupid, current, location  from test.meters limit 10\0"
                as *const u8 as _;

            let rs = ws_query(taos, sql);

            let code = ws_errno(rs);
            let errstr = CStr::from_ptr(ws_errstr(rs));

            if code != 0 {
                dbg!(errstr);
                ws_free_result(rs);
                ws_close(taos);
                return;
            }
            assert_eq!(code, 0, "{errstr:?}");

            let cols = ws_field_count(rs);
            dbg!(cols);
            // assert!(num_of_fields == 21);
            let fields = ws_fetch_fields(rs);
            let fields = std::slice::from_raw_parts(fields, cols as usize);

            for field in fields {
                dbg!(field);
            }

            let mut line_num = 1;

            loop {
                let row_data = ws_fetch_row(rs);
                let errno = ws_errno(rs);
                if errno != 0 {
                    let errstr = ws_errstr(rs);
                    dbg!(CStr::from_ptr(errstr));
                    break;
                }

                if row_data == std::ptr::null() {
                    break;
                }
                let row_data = std::slice::from_raw_parts(row_data, cols as usize);

                for col in 0..cols {
                    let col_type = fields[col as usize].r#type;
                    let ty: Ty = Ty::from(col_type);

                    let v = row_data[col as usize] as *const c_void;
                    let len = 0u32;
                    if v.is_null() || ty.is_null() {
                        println!("NULL");
                        continue;
                    }
                    match ty {
                        Ty::Null => println!("NULL"),
                        Ty::Bool => println!("{}", *(v as *const bool)),
                        Ty::TinyInt => println!("{}", *(v as *const i8)),
                        Ty::SmallInt => println!("{}", (v as *const i16).read_unaligned()),
                        Ty::Int => println!("{}", (v as *const i32).read_unaligned()),
                        Ty::BigInt => println!("{}", (v as *const i64).read_unaligned()),
                        Ty::Float => println!("{}", (v as *const f32).read_unaligned()),
                        Ty::Double => println!("{}", (v as *const f64).read_unaligned()),
                        Ty::VarChar => println!(
                            "{}",
                            std::str::from_utf8(std::slice::from_raw_parts(
                                v as *const u8,
                                ((v as *const u8).wrapping_sub(2) as *const i16).read_unaligned()
                                    as usize
                            ))
                            .unwrap()
                        ),
                        Ty::Timestamp => println!("{}", (v as *const i64).read_unaligned()),
                        Ty::NChar => println!(
                            "{}",
                            std::str::from_utf8(std::slice::from_raw_parts(
                                v as *const u8,
                                len as usize
                            ))
                            .unwrap()
                        ),
                        Ty::UTinyInt => println!("{}", *(v as *const u8)),
                        Ty::USmallInt => println!("{}", *(v as *const u16)),
                        Ty::UInt => println!("{}", *(v as *const u32)),
                        Ty::UBigInt => println!("{}", *(v as *const u64)),
                        Ty::Json => println!(
                            "{}",
                            std::str::from_utf8(std::slice::from_raw_parts(
                                v as *const u8,
                                len as usize
                            ))
                            .unwrap()
                        ),
                        Ty::VarBinary => todo!(),
                        Ty::Decimal => todo!(),
                        Ty::Blob => todo!(),
                        Ty::MediumBlob => todo!(),
                        _ => todo!(),
                    }
                }

                println!("line num = {}", line_num);
                line_num += 1;
            }

            if get_c_errno() == 0 {
                println!("fetch row done");
            } else {
                let error = ws_errstr(rs);
                dbg!(CStr::from_ptr(error));
            }
        }
    }

    #[test]
    fn test_stop_query() {
        init_env();
        unsafe {
            let taos = ws_connect(b"http://localhost:6041\0" as *const u8 as _);
            if taos.is_null() {
                let code = ws_errno(taos);
                assert!(code != 0);
                let str = ws_errstr(taos);
                dbg!(CStr::from_ptr(str));
            }
            assert!(!taos.is_null());

            macro_rules! execute {
                ($sql:expr) => {
                    let sql = $sql as *const u8 as _;
                    let rs = ws_query(taos, sql);
                    let code = ws_errno(rs);
                    assert!(code == 0, "{:?}", CStr::from_ptr(ws_errstr(rs)));
                    ws_free_result(rs);
                };
            }

            execute!(b"drop database if exists ws_stop_query\0");
            execute!(b"create database ws_stop_query keep 36500\0");
            execute!(b"create table ws_stop_query.s1 (ts timestamp, v int, b binary(100))\0");

            let version = ws_get_server_info(taos);
            dbg!(CStr::from_ptr(version as _));

            let res = ws_query(
                taos,
                b"select count(*) from ws_stop_query.s1\0" as *const u8 as _,
            );
            let cols = ws_field_count(res);
            dbg!(cols);
            let fields = ws_fetch_fields(res);

            for field in std::slice::from_raw_parts(fields, cols as usize) {
                dbg!(field);
            }

            ws_stop_query(res);
            assert_eq!(ws_free_result(res), 0);

            execute!(b"drop database if exists ws_stop_query\0");
            assert_eq!(ws_close(taos), 0);
        }
    }

    #[test]
    fn test_ws_num_fields() {
        init_env();
        unsafe {
            let taos = ws_connect(b"http://localhost:6041\0" as *const u8 as _);
            if taos.is_null() {
                let code = ws_errno(taos);
                assert!(code != 0);
                let str = ws_errstr(taos);
                dbg!(CStr::from_ptr(str));
            }
            assert!(!taos.is_null());

            macro_rules! execute {
                ($sql:expr) => {
                    let sql = $sql as *const u8 as _;
                    let rs = ws_query(taos, sql);
                    let code = ws_errno(rs);
                    assert!(code == 0, "{:?}", CStr::from_ptr(ws_errstr(rs)));
                    ws_free_result(rs);
                };
            }

            execute!(b"drop database if exists ws_num_fields\0");
            execute!(b"create database ws_num_fields keep 36500\0");
            execute!(b"create table ws_num_fields.s1 (ts timestamp, v int, b binary(100))\0");

            let version = ws_get_server_info(taos);
            dbg!(CStr::from_ptr(version as _));

            let res = ws_query(
                taos,
                b"select count(*) from ws_num_fields.s1\0" as *const u8 as _,
            );
            let cols = ws_field_count(res);
            dbg!(cols);

            assert_eq!(ws_free_result(res), 0);
            execute!(b"drop database if exists ws_num_fields\0");
            assert_eq!(ws_close(taos), 0);
        }
    }

    #[test]
    fn test_get_current_db() {
        init_env();
        unsafe {
            let taos = ws_connect(b"http://localhost:6041\0" as *const u8 as _);
            if taos.is_null() {
                let code = ws_errno(taos);
                assert!(code != 0);
                let str = ws_errstr(taos);
                dbg!(CStr::from_ptr(str));
            }
            assert!(!taos.is_null());

            macro_rules! execute {
                ($sql:expr) => {
                    let sql = $sql as *const u8 as _;
                    let rs = ws_query(taos, sql);
                    let code = ws_errno(rs);
                    assert!(code == 0, "{:?}", CStr::from_ptr(ws_errstr(rs)));
                    ws_free_result(rs);
                };
            }

            execute!(b"drop database if exists ws_get_current_db\0");
            execute!(b"create database ws_get_current_db keep 36500\0");
            execute!(b"use ws_get_current_db\0");

            let mut database_buffer = vec![0; 10];
            let database = database_buffer.as_mut_ptr();
            let len = database_buffer.len() as c_int;
            let mut required = 0;
            let code = ws_get_current_db(taos, database, len, &mut required);
            assert_eq!(code, -1);
            assert_eq!(required, 17);

            let database = CStr::from_ptr(database as _);
            assert_eq!(database, CStr::from_bytes_with_nul(b"ws_get_cu\0").unwrap());

            let mut database_buffer = vec![0; 128];
            let database = database_buffer.as_mut_ptr();
            let len = database_buffer.len() as c_int;
            let mut required = 0;
            let code = ws_get_current_db(taos, database, len, &mut required);
            assert_eq!(code, 0);

            let database = CStr::from_ptr(database as _);
            assert_eq!(
                database,
                CStr::from_bytes_with_nul(b"ws_get_current_db\0").unwrap()
            );

            execute!(b"drop database if exists ws_get_current_db\0");
            assert_eq!(ws_close(taos), 0);
        }
    }

    #[test]
    fn test_bi_mode() {
        init_env();
        unsafe {
            let taos = ws_connect(b"http://localhost:6041?conn_mode=1\0" as *const u8 as _);
            if taos.is_null() {
                let code = ws_errno(taos);
                assert!(code != 0);
                let str = ws_errstr(taos);
                dbg!(CStr::from_ptr(str));
            }
            assert!(!taos.is_null());

            macro_rules! execute {
                ($sql:expr) => {
                    let sql = $sql as *const u8 as _;
                    let rs = ws_query(taos, sql);
                    let code = ws_errno(rs);
                    assert!(code == 0, "{:?}", CStr::from_ptr(ws_errstr(rs)));
                    ws_free_result(rs);
                };
            }

            execute!(b"drop database if exists ws_bi_mode\0");
            execute!(b"create database ws_bi_mode keep 36500\0");
            execute!(b"use ws_bi_mode\0");
            execute!(b"CREATE STABLE meters (ts timestamp, current float, voltage int, phase float) TAGS (location binary(64), groupId int)\0");
            execute!(b"CREATE TABLE d1001 USING meters TAGS ('California.SanFrancisco', 2)\0");
            execute!(b"INSERT INTO d1001 USING meters TAGS ('California.SanFrancisco', 2) VALUES (NOW, 10.2, 219, 0.32)\0");

            let sql = b"select * from meters\0" as *const u8 as _;
            let rs = ws_query(taos, sql);
            let code = ws_errno(rs);
            let errstr = CStr::from_ptr(ws_errstr(rs));

            if code != 0 {
                dbg!(errstr);
                ws_free_result(rs);
                ws_close(taos);
                return;
            }
            assert_eq!(code, 0, "{errstr:?}");

            let cols = ws_field_count(rs);
            dbg!(cols);
            let fields = ws_fetch_fields(rs);
            let fields = std::slice::from_raw_parts(fields, cols as usize);

            for field in fields {
                dbg!(field);
            }

            // bi mode will show tbname
            assert!(fields.len() >= 6);

            assert_eq!(ws_free_result(rs), 0);
            execute!(b"drop database if exists ws_bi_mode\0");
            assert_eq!(ws_close(taos), 0);
        }
    }

    #[test]
    fn test_schemaless() {
        init_env();
        unsafe {
            let taos = ws_connect(b"http://localhost:6041\0" as *const u8 as _);
            if taos.is_null() {
                let code = ws_errno(taos);
                assert!(code != 0);
                let str = ws_errstr(taos);
                dbg!(CStr::from_ptr(str));
            }
            assert!(!taos.is_null());

            macro_rules! execute {
                ($sql:expr) => {
                    let sql = $sql as *const u8 as _;
                    let rs = ws_query(taos, sql);
                    let code = ws_errno(rs);
                    assert!(code == 0, "{:?}", CStr::from_ptr(ws_errstr(rs)));
                    ws_free_result(rs);
                };
            }
            execute!(b"drop database if exists schemaless_test\0");
            execute!(b"create database if not exists schemaless_test\0");
            execute!(b"use schemaless_test\0");

            let data = "meters,groupid=2,location=California.SanFrancisco current=10.3000002f64,voltage=219i32,phase=0.31f64 1626006833639";
            let c_data = CString::new(data).expect("CString::new failed");
            let lines = c_data.as_ptr() as *const c_char;
            let len = data.len() as c_int;

            let _total_rows: *mut i32 = &mut 0;
            let protocal = WS_TSDB_SML_PROTOCOL_TYPE::WS_TSDB_SML_LINE_PROTOCOL as i32;
            let precision = WS_TSDB_SML_TIMESTAMP_TYPE::WS_TSDB_SML_TIMESTAMP_MILLI_SECONDS as i32;
            let ttl = 0;
            let reqid = 123456u64;
            let _rs = schemaless_insert_raw(
                taos,
                lines as *const c_char,
                len as i32,
                _total_rows,
                protocal,
                precision,
                ttl,
                reqid,
            )
            .unwrap();

            assert_eq!(ws_close(taos), 0);
        }
    }

    #[test]
    fn test_tsdb_type() {
        init_env();
        unsafe {
            let type_null_str = ws_data_type(0);
            let type_null_str = CStr::from_ptr(type_null_str);
            assert_eq!(
                type_null_str,
                CStr::from_bytes_with_nul(b"TSDB_DATA_TYPE_NULL\0").unwrap()
            );

            let type_geo_str = ws_data_type(20);
            let type_geo_str = CStr::from_ptr(type_geo_str);
            assert_eq!(
                type_geo_str,
                CStr::from_bytes_with_nul(b"TSDB_DATA_TYPE_GEOMETRY\0").unwrap()
            );

            let type_invalid = ws_data_type(100);
            assert_eq!(type_invalid, std::ptr::null(),);
        }
    }

    #[test]
    fn test_err_code() {
        init_env();
        unsafe {
            let taos = ws_connect(b"http://localhost:6041\0" as *const u8 as _);
            assert!(!taos.is_null());

            let sql = b"select * from db_not_exsits.tb1\0" as *const u8 as _;
            let rs = ws_query(taos, sql);
            let code = ws_errno(rs);
            assert!(code != 0, "{:?}", CStr::from_ptr(ws_errstr(rs)));
            ws_free_result(rs);
            ws_close(taos);

            let taos = ws_connect(b"http://localhost:6041\0" as *const u8 as _);
            assert!(!taos.is_null());

            let sql = b"select to_iso8601(0) as ts\0" as *const u8 as _;
            let rs = ws_query(taos, sql);
            let code = ws_errno(rs);
            assert!(code == 0, "{:?}", CStr::from_ptr(ws_errstr(rs)));
            ws_free_result(rs);
            ws_close(taos);
        }
    }

    #[test]
    #[ignore]
    fn test_ipv6() {
        unsafe {
            let taos = ws_connect(b"ws://[::1]:6041\0" as *const u8 as _);
            assert!(!taos.is_null());

            macro_rules! execute {
                ($sql:expr) => {
                    let sql = $sql as *const u8 as _;
                    let rs = ws_query(taos, sql);
                    let code = ws_errno(rs);
                    assert!(code == 0, "{:?}", CStr::from_ptr(ws_errstr(rs)));
                    ws_free_result(rs);
                };
            }

            execute!(b"drop database if exists test_1748918714\0");
            execute!(b"create database test_1748918714\0");
            execute!(b"use test_1748918714\0");
            execute!(b"create table t0 (ts timestamp, c1 int)\0");
            execute!(b"insert into t0 values (1741660079228, 1)\0");

            let res = ws_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let row = ws_fetch_row(res);
            assert!(!row.is_null());

            let fields = ws_fetch_fields(res);
            assert!(!fields.is_null());

            let num_fields = ws_num_fields(res);
            assert_eq!(num_fields, 2);

            let mut str = vec![0 as c_char; 1024];
            let len = ws_print_row(str.as_mut_ptr(), str.len() as _, row, fields, num_fields);
            assert_eq!(len, 15);
            assert_eq!(
                "1741660079228 1",
                CStr::from_ptr(str.as_ptr()).to_str().unwrap()
            );

            ws_free_result(res);
            execute!(b"drop database test_1748918714\0");
            ws_close(taos);
        }
    }
}
