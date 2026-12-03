mod cases {
    use super::super::*;

    #[test]
    fn test_taos_fetch_raw_block() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1737102410",
                    "create database test_1737102410",
                    "use test_1737102410",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 1)",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let mut rows = 0;
            let mut data = ptr::null_mut();
            let code = taos_fetch_raw_block(res, &mut rows, &mut data);
            assert_eq!(code, 0);
            assert_eq!(rows, 1);
            assert!(!data.is_null());

            taos_free_result(res);
            test_exec(taos, "drop database test_1737102410");
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_get_column_data_offset() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1740785939",
                    "create database test_1740785939",
                    "use test_1740785939",
                    "create table t0 (ts timestamp, c1 varchar(20), c2 nchar(20), c3 varbinary(20), c4 geometry(50))",
                    "insert into t0 values (now+1s, 'hello', 'hello', 'hello', 'POINT(1.0 1.0)')",
                    "insert into t0 values (now+2s, 'world', 'world', 'world', 'POINT(2.0 2.0)')",
                    "insert into t0 values (now+3s, null, null, null, null)",
                    "insert into t0 values (now+4s, 'hello, world', 'hello, world', 'hello, world', 'POINT(3.0 3.0)')",
                    "insert into t0 values (now+5s, null, null, null, null)",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let mut rows = 0;
            let mut data = ptr::null_mut();
            let code = taos_fetch_raw_block(res, &mut rows, &mut data);
            assert_eq!(code, 0);
            assert_eq!(rows, 5);
            assert!(!data.is_null());

            let offset = taos_get_column_data_offset(res, 0);
            assert!(offset.is_null());

            let offset = taos_get_column_data_offset(res, 1);
            assert!(!offset.is_null());

            let offsets = slice::from_raw_parts(offset, rows as _);
            assert_eq!(offsets, [0, 7, -1, 14, -1]);

            let offset = taos_get_column_data_offset(res, 2);
            assert!(!offset.is_null());

            // TODO: confirm the offsets
            let offsets = slice::from_raw_parts(offset, rows as _);
            assert_eq!(offsets, [0, 22, -1, 44, -1]);

            let offset = taos_get_column_data_offset(res, 3);
            assert!(!offset.is_null());

            let offsets = slice::from_raw_parts(offset, rows as _);
            assert_eq!(offsets, [0, 7, -1, 14, -1]);

            let offset = taos_get_column_data_offset(res, 4);
            assert!(!offset.is_null());

            let offsets = slice::from_raw_parts(offset, rows as _);
            assert_eq!(offsets, [0, 23, -1, 46, -1]);

            taos_free_result(res);

            test_exec(taos, "drop database test_1740785939");
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_fetch_lengths() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1740838806",
                    "create database test_1740838806",
                    "use test_1740838806",
                    "create table t0 (ts timestamp, c1 bool, c2 int, c3 varchar(10), c4 nchar(15))",
                    "insert into t0 values (now, 1, 2025, 'hello', 'helloworld')",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let mut rows = 0;
            let mut data = ptr::null_mut();
            let code = taos_fetch_raw_block(res, &mut rows, &mut data);
            assert_eq!(code, 0);
            assert_eq!(rows, 1);
            assert!(!data.is_null());

            let lengths = taos_fetch_lengths(res);
            assert!(!lengths.is_null());

            // TODO: confirm the lengths
            let lengths = slice::from_raw_parts(lengths, 5);
            assert_eq!(lengths, [8, 1, 4, 12, 62]);

            taos_free_result(res);

            test_exec(taos, "drop database test_1740838806");
            taos_close(taos);
        }

        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1740841972",
                    "create database test_1740841972",
                    "use test_1740841972",
                    "create table t0 (ts timestamp, c1 bool, c2 int, c3 varchar(10), c4 nchar(15))",
                    "insert into t0 values (now, 1, 2025, 'hello', 'helloworld')",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let mut rows = 0;
            let mut data = ptr::null_mut();
            let code = taos_fetch_raw_block(res, &mut rows, &mut data);
            assert_eq!(code, 0);
            assert_eq!(rows, 1);
            assert!(!data.is_null());

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let lengths = taos_fetch_lengths(res);
            assert!(!lengths.is_null());

            let lengths = slice::from_raw_parts(lengths, 5);
            assert_eq!(lengths, [8, 1, 4, 5, 10]);

            taos_free_result(res);

            test_exec(taos, "drop database test_1740841972");
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_get_raw_block() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1741489408",
                    "create database test_1741489408",
                    "use test_1741489408",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 2025)",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let block = taos_get_raw_block(res);
            assert!(!block.is_null());

            taos_free_result(res);

            test_exec(taos, "drop database test_1741489408");
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_fetch_block_s() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1741779708",
                    "create database test_1741779708",
                    "use test_1741779708",
                    "create table t0 (ts timestamp, c1 int, c2 varchar(20))",
                    "insert into t0 values (1741780784749, 2025, 'hello')",
                    "insert into t0 values (1741780784750, 999, null)",
                    "insert into t0 values (1741780784751, null, 'world')",
                    "insert into t0 values (1741780784752, null, null)",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let num_fields = taos_num_fields(res);
            let fields = taos_fetch_fields(res);
            let fields = slice::from_raw_parts(fields, num_fields as _);

            loop {
                let mut num_of_rows = 0;
                let mut rows = ptr::null_mut();
                let code = taos_fetch_block_s(res, &mut num_of_rows, &mut rows);
                assert_eq!(code, 0);
                println!("num_of_rows: {}", num_of_rows);

                if num_of_rows == 0 {
                    break;
                }

                let rows = slice::from_raw_parts(rows, num_fields as _);

                for (c, field) in fields.iter().enumerate() {
                    for r in 0..num_of_rows as usize {
                        match field.r#type as usize {
                            TSDB_DATA_TYPE_TIMESTAMP => {
                                if taos_is_null(res, r as _, c as _) {
                                    println!("col: {}, row: {}, val: NULL", c, r);
                                } else {
                                    let ptr = rows[c].offset((r * 8) as isize) as *mut i64;
                                    let val = ptr::read_unaligned(ptr);
                                    println!("col: {}, row: {}, val: {}", c, r, val);
                                }
                            }
                            TSDB_DATA_TYPE_INT => {
                                if taos_is_null(res, r as _, c as _) {
                                    println!("col: {}, row: {}, val: NULL", c, r);
                                } else {
                                    let ptr = rows[c].offset((r * 4) as isize) as *mut i32;
                                    let val = ptr::read_unaligned(ptr);
                                    println!("col: {}, row: {}, val: {}", c, r, val);
                                }
                            }
                            TSDB_DATA_TYPE_VARCHAR => {
                                let offsets = taos_get_column_data_offset(res, c as _);
                                let offsets = slice::from_raw_parts(offsets, num_of_rows as _);
                                if offsets[r] == -1 {
                                    println!("col: {}, row: {}, val: NULL", c, r);
                                } else {
                                    let ptr = rows[c].offset(offsets[r] as isize) as *const i16;
                                    let len = ptr::read_unaligned(ptr);
                                    let val =
                                        rows[c].offset((offsets[r] + 2) as isize) as *mut c_char;
                                    let val = CStr::from_ptr(val).to_str().unwrap();
                                    println!("col: {}, row: {}, val: {}", c, r, val);
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }

            taos_free_result(res);
            test_exec(taos, "drop database test_1741779708");
            taos_close(taos);
        }

        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1741782821",
                    "create database test_1741782821",
                    "use test_1741782821",
                    "create table t0 (ts timestamp, c1 bool, c2 tinyint, c3 smallint, c4 int, \
                    c5 bigint, c6 tinyint unsigned, c7 smallint unsigned, c8 int unsigned, \
                    c9 bigint unsigned, c10 float, c11 double, c12 varchar(10), c13 nchar(10), \
                    c14 varbinary(10), c15 geometry(50))",
                    "insert into t0 values (1741780784752, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1.1, 1.1, \
                    'hello', 'hello', 'hello', 'POINT(1 1)')",
                    "insert into t0 values (1741780784753, null, null, null, null, null, null, \
                    null, null, null, null, null, null, null, null, null)",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let num_fields = taos_num_fields(res);
            let fields = taos_fetch_fields(res);
            let fields = slice::from_raw_parts(fields, num_fields as _);

            loop {
                let mut num_of_rows = 0;
                let mut rows = ptr::null_mut();
                let code = taos_fetch_block_s(res, &mut num_of_rows, &mut rows);
                assert_eq!(code, 0);
                println!("num_of_rows: {}", num_of_rows);

                if num_of_rows == 0 {
                    break;
                }

                let rows = slice::from_raw_parts(rows, num_fields as _);

                for (c, field) in fields.iter().enumerate() {
                    for r in 0..num_of_rows as usize {
                        match field.r#type as usize {
                            TSDB_DATA_TYPE_TIMESTAMP => {
                                if taos_is_null(res, r as _, c as _) {
                                    println!("col: {}, row: {}, val: NULL", c, r);
                                } else {
                                    let ptr = rows[c].offset((r * 8) as isize) as *mut i64;
                                    let val = ptr::read_unaligned(ptr);
                                    println!("col: {}, row: {}, val: {}", c, r, val);
                                }
                            }
                            TSDB_DATA_TYPE_BOOL => {
                                if taos_is_null(res, r as _, c as _) {
                                    println!("col: {}, row: {}, val: NULL", c, r);
                                } else {
                                    let ptr = rows[c].offset(r as isize) as *mut bool;
                                    let val = ptr::read_unaligned(ptr);
                                    println!("col: {}, row: {}, val: {}", c, r, val);
                                }
                            }
                            TSDB_DATA_TYPE_TINYINT => {
                                if taos_is_null(res, r as _, c as _) {
                                    println!("col: {}, row: {}, val: NULL", c, r);
                                } else {
                                    let ptr = rows[c].offset(r as isize) as *mut i8;
                                    let val = ptr::read_unaligned(ptr);
                                    println!("col: {}, row: {}, val: {}", c, r, val);
                                }
                            }
                            TSDB_DATA_TYPE_SMALLINT => {
                                if taos_is_null(res, r as _, c as _) {
                                    println!("col: {}, row: {}, val: NULL", c, r);
                                } else {
                                    let ptr = rows[c].offset(r as isize) as *mut i16;
                                    let val = ptr::read_unaligned(ptr);
                                    println!("col: {}, row: {}, val: {}", c, r, val);
                                }
                            }
                            TSDB_DATA_TYPE_INT => {
                                if taos_is_null(res, r as _, c as _) {
                                    println!("col: {}, row: {}, val: NULL", c, r);
                                } else {
                                    let ptr = rows[c].offset((r * 4) as isize) as *mut i32;
                                    let val = ptr::read_unaligned(ptr);
                                    println!("col: {}, row: {}, val: {}", c, r, val);
                                }
                            }
                            TSDB_DATA_TYPE_BIGINT => {
                                if taos_is_null(res, r as _, c as _) {
                                    println!("col: {}, row: {}, val: NULL", c, r);
                                } else {
                                    let ptr = rows[c].offset((r * 4) as isize) as *mut i64;
                                    let val = ptr::read_unaligned(ptr);
                                    println!("col: {}, row: {}, val: {}", c, r, val);
                                }
                            }
                            TSDB_DATA_TYPE_UTINYINT => {
                                if taos_is_null(res, r as _, c as _) {
                                    println!("col: {}, row: {}, val: NULL", c, r);
                                } else {
                                    let ptr = rows[c].offset(r as isize) as *mut u8;
                                    let val = ptr::read_unaligned(ptr);
                                    println!("col: {}, row: {}, val: {}", c, r, val);
                                }
                            }
                            TSDB_DATA_TYPE_USMALLINT => {
                                if taos_is_null(res, r as _, c as _) {
                                    println!("col: {}, row: {}, val: NULL", c, r);
                                } else {
                                    let ptr = rows[c].offset(r as isize) as *mut u16;
                                    let val = ptr::read_unaligned(ptr);
                                    println!("col: {}, row: {}, val: {}", c, r, val);
                                }
                            }
                            TSDB_DATA_TYPE_UINT => {
                                if taos_is_null(res, r as _, c as _) {
                                    println!("col: {}, row: {}, val: NULL", c, r);
                                } else {
                                    let ptr = rows[c].offset((r * 4) as isize) as *mut u32;
                                    let val = ptr::read_unaligned(ptr);
                                    println!("col: {}, row: {}, val: {}", c, r, val);
                                }
                            }
                            TSDB_DATA_TYPE_UBIGINT => {
                                if taos_is_null(res, r as _, c as _) {
                                    println!("col: {}, row: {}, val: NULL", c, r);
                                } else {
                                    let ptr = rows[c].offset((r * 4) as isize) as *mut u64;
                                    let val = ptr::read_unaligned(ptr);
                                    println!("col: {}, row: {}, val: {}", c, r, val);
                                }
                            }
                            TSDB_DATA_TYPE_FLOAT => {
                                if taos_is_null(res, r as _, c as _) {
                                    println!("col: {}, row: {}, val: NULL", c, r);
                                } else {
                                    let ptr = rows[c].offset((r * 4) as isize) as *mut f32;
                                    let val = ptr::read_unaligned(ptr);
                                    println!("col: {}, row: {}, val: {}", c, r, val);
                                }
                            }
                            TSDB_DATA_TYPE_DOUBLE => {
                                if taos_is_null(res, r as _, c as _) {
                                    println!("col: {}, row: {}, val: NULL", c, r);
                                } else {
                                    let ptr = rows[c].offset((r * 8) as isize) as *mut f64;
                                    let val = ptr::read_unaligned(ptr);
                                    println!("col: {}, row: {}, val: {}", c, r, val);
                                }
                            }
                            TSDB_DATA_TYPE_VARCHAR => {
                                let offsets = taos_get_column_data_offset(res, c as _);
                                let offsets = slice::from_raw_parts(offsets, num_of_rows as _);
                                if offsets[r] == -1 {
                                    println!("col: {}, row: {}, val: NULL", c, r);
                                } else {
                                    let ptr = rows[c].offset(offsets[r] as isize) as *const i16;
                                    let len = ptr::read_unaligned(ptr);
                                    let val =
                                        rows[c].offset((offsets[r] + 2) as isize) as *mut c_char;
                                    let val = CStr::from_ptr(val).to_str().unwrap();
                                    println!("col: {}, row: {}, val: {}", c, r, val);
                                }
                            }
                            TSDB_DATA_TYPE_NCHAR => {
                                let offsets = taos_get_column_data_offset(res, c as _);
                                let offsets = slice::from_raw_parts(offsets, num_of_rows as _);
                                if offsets[r] == -1 {
                                    println!("col: {}, row: {}, val: NULL", c, r);
                                } else {
                                    let ptr = rows[c].offset(offsets[r] as isize) as *const i16;
                                    let len = ptr::read_unaligned(ptr);
                                    let mut bytes = Vec::with_capacity(len as _);
                                    for i in 0..(len / 4) as i32 {
                                        let val = rows[c].offset((offsets[r] + 2 + i * 4) as isize)
                                            as *mut u32;
                                        let val = ptr::read_unaligned(val);
                                        bytes.push(val);
                                    }
                                    println!("col: {}, row: {}, val: {:?}", c, r, bytes);
                                }
                            }
                            TSDB_DATA_TYPE_VARBINARY => {
                                let offsets = taos_get_column_data_offset(res, c as _);
                                let offsets = slice::from_raw_parts(offsets, num_of_rows as _);
                                if offsets[r] == -1 {
                                    println!("col: {}, row: {}, val: NULL", c, r);
                                } else {
                                    let ptr = rows[c].offset(offsets[r] as isize) as *const i16;
                                    let len = ptr::read_unaligned(ptr);
                                    let val = rows[c].offset((offsets[r] + 2) as isize) as *mut u8;
                                    let val = slice::from_raw_parts(val, len as usize);
                                    println!("col: {}, row: {}, val: {:?}", c, r, val);
                                }
                            }
                            TSDB_DATA_TYPE_GEOMETRY => {
                                let offsets = taos_get_column_data_offset(res, c as _);
                                let offsets = slice::from_raw_parts(offsets, num_of_rows as _);
                                if offsets[r] == -1 {
                                    println!("col: {}, row: {}, val: NULL", c, r);
                                } else {
                                    let ptr = rows[c].offset(offsets[r] as isize) as *const i16;
                                    let len = ptr::read_unaligned(ptr);
                                    let val = rows[c].offset((offsets[r] + 2) as isize) as *mut u8;
                                    let val = slice::from_raw_parts(val, len as usize);
                                    println!("col: {}, row: {}, val: {:?}", c, r, val);
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }

            taos_free_result(res);
            test_exec(taos, "drop database test_1741782821");
            taos_close(taos);
        }
    }

    #[test]
    fn test_fetch_block_nchar() {
        fn nchar_bytes_to_string(bytes: &[u8]) -> String {
            bytes
                .chunks_exact(4)
                .filter_map(|chunk| {
                    let code = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
                    std::char::from_u32(code)
                })
                .collect()
        }

        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1758526794",
                    "create database test_1758526794",
                    "use test_1758526794",
                    "create table t0 (ts timestamp, c1 nchar(50))",
                    "insert into t0 values (1741780784752, null)",
                    "insert into t0 values (1741780784753, 'hello, world')",
                    "insert into t0 values (1741780784754, '你好，世界')",
                    "insert into t0 values (1741780784755, '你好，世界 hello, world 1234567890')",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let num_fields = taos_num_fields(res);
            let fields = taos_fetch_fields(res);
            let fields = slice::from_raw_parts(fields, num_fields as _);

            let mut actual = Vec::with_capacity(8);
            let expected = vec![
                "1741780784752",
                "NULL",
                "1741780784753",
                "hello, world",
                "1741780784754",
                "你好，世界",
                "1741780784755",
                "你好，世界 hello, world 1234567890",
            ];

            loop {
                let mut num_of_rows = 0;
                let mut rows = ptr::null_mut();
                let code = taos_fetch_block_s(res, &mut num_of_rows, &mut rows);
                assert_eq!(code, 0);
                if num_of_rows == 0 {
                    break;
                }

                let rows = slice::from_raw_parts(rows, num_fields as _);

                for r in 0..num_of_rows as usize {
                    for (c, field) in fields.iter().enumerate() {
                        match field.r#type as usize {
                            TSDB_DATA_TYPE_TIMESTAMP => {
                                if taos_is_null(res, r as _, c as _) {
                                    actual.push("NULL".to_string());
                                } else {
                                    let ptr = rows[c].offset((r * 8) as isize) as *const i64;
                                    let val = ptr::read_unaligned(ptr);
                                    actual.push(val.to_string());
                                }
                            }
                            TSDB_DATA_TYPE_NCHAR => {
                                let offsets = taos_get_column_data_offset(res, c as _);
                                let offsets = slice::from_raw_parts(offsets, num_of_rows as _);
                                if offsets[r] == -1 {
                                    actual.push("NULL".to_string());
                                } else {
                                    let ptr = rows[c].offset(offsets[r] as isize) as *const i16;
                                    let len = ptr::read_unaligned(ptr);
                                    let ptr =
                                        rows[c].offset((offsets[r] + 2) as isize) as *const u8;
                                    let slice = slice::from_raw_parts(ptr, len as usize);
                                    let val = nchar_bytes_to_string(slice);
                                    actual.push(val);
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }

            assert_eq!(actual, expected);

            taos_free_result(res);
            test_exec(taos, "drop database test_1758526794");
            taos_close(taos);
        }
    }
}
