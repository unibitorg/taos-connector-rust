mod cases {
    use super::super::*;

    #[test]
    fn test_taos_print_row() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1737102406",
                    "create database test_1737102406",
                    "use test_1737102406",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (1741660079228, 1)",
                    "insert into t0 values (1741660080229, 0)",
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

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let mut str = vec![0 as c_char; 1024];
            let len = taos_print_row(str.as_mut_ptr(), row, fields, num_fields);
            assert_eq!(len, 15);
            assert_eq!(
                "1741660080229 0",
                CStr::from_ptr(str.as_ptr()).to_str().unwrap()
            );

            taos_free_result(res);
            test_exec(taos, "drop database test_1737102406");
            taos_close(taos);
        }

        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1741657731",
                    "create database test_1741657731",
                    "use test_1741657731",
                    "create table t0 (ts timestamp, c1 bool, c2 tinyint, c3 smallint, c4 int, \
                    c5 bigint, c6 tinyint unsigned, c7 smallint unsigned, c8 int unsigned, \
                    c9 bigint unsigned, c10 float, c11 double, c12 varchar(20), c13 nchar(10), \
                    c14 varbinary(10), c15 decimal(10, 3), c16 decimal(38, 10))",
                    "insert into t0 values (1743557474107, true, 1, 1, 1, 1, 1, 1, 1, 1, 1.1, 1.1, \
                    'hello world', 'hello', 'hello', 12345.123, \
                    12345678901234567890.123456789)",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let fields = taos_fetch_fields(res);
            assert!(!fields.is_null());

            let num_fields = taos_num_fields(res);
            assert_eq!(num_fields, 17);

            let mut str = vec![0 as c_char; 1024];
            let _ = taos_print_row(str.as_mut_ptr(), row, fields, num_fields);
            assert_eq!(
                CStr::from_ptr(str.as_ptr()),
                c"1743557474107 1 1 1 1 1 1 1 1 1 1.1 1.1 hello world hello \\x68656C6C6F 12345.123 12345678901234567890.1234567890"
             );

            taos_free_result(res);
            test_exec(taos, "drop database test_1741657731");
            taos_close(taos);
        }

        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1753257608",
                    "create database test_1753257608",
                    "use test_1753257608",
                    "create table t0 (ts timestamp, c2 geometry(50))",
                    "insert into t0 values (1741660079228, 'POINT(1 1)')",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let fields = taos_fetch_fields(res);
            assert!(!fields.is_null());

            let num_fields = taos_num_fields(res);
            assert_eq!(num_fields, 2);

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let mut str = vec![0 as c_char; 1024];
            let len = taos_print_row(str.as_mut_ptr(), row, fields, num_fields);
            assert_eq!(len, 35);
            assert_eq!(
                &str[..len as _],
                &[
                    49, 55, 52, 49, 54, 54, 48, 48, 55, 57, 50, 50, 56, 32, 1, 1, 0, 0, 0, 0, 0, 0,
                    0, 0, 0, -16, 63, 0, 0, 0, 0, 0, 0, -16, 63
                ]
            );

            taos_free_result(res);
            test_exec(taos, "drop database test_1753257608");
            taos_close(taos);
        }
    }

    #[test]
    fn test_print_nchar() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop database if exists test_1758525503",
                    "create database test_1758525503",
                    "use test_1758525503",
                    "create table t0 (ts timestamp, c1 nchar(50))",
                    "insert into t0 values (1741780784752, null)",
                    "insert into t0 values (1741780784753, 'hello, world')",
                    "insert into t0 values (1741780784754, '你好，世界')",
                    "insert into t0 values (1741780784755, '你好，世界 hello, world 1234567890')",
                ],
            );

            let res = taos_query(taos, c"select * from t0".as_ptr());
            assert!(!res.is_null());

            let fields = taos_fetch_fields(res);
            assert!(!fields.is_null());

            let num_fields = taos_num_fields(res);
            assert_eq!(num_fields, 2);

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let mut bytes = vec![0 as c_char; 1024];
            let len = taos_print_row(bytes.as_mut_ptr(), row, fields, num_fields);
            let str = CStr::from_ptr(bytes.as_ptr()).to_str().unwrap();
            assert_eq!(str, "1741780784752 NULL");

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let mut bytes = vec![0 as c_char; 1024];
            let len = taos_print_row(bytes.as_mut_ptr(), row, fields, num_fields);
            let str = CStr::from_ptr(bytes.as_ptr()).to_str().unwrap();
            assert_eq!(str, "1741780784753 hello, world");

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let mut bytes = vec![0 as c_char; 1024];
            let len = taos_print_row(bytes.as_mut_ptr(), row, fields, num_fields);
            let str = CStr::from_ptr(bytes.as_ptr()).to_str().unwrap();
            assert_eq!(str, "1741780784754 你好，世界");

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let mut bytes = vec![0 as c_char; 1024];
            let len = taos_print_row(bytes.as_mut_ptr(), row, fields, num_fields);
            let str = CStr::from_ptr(bytes.as_ptr()).to_str().unwrap();
            assert_eq!(str, "1741780784755 你好，世界 hello, world 1234567890");

            taos_free_result(res);
            test_exec(taos, "drop database test_1758525503");
            taos_close(taos);
        }
    }

    #[test]
    fn test_write_to_cstr() {
        unsafe fn write_to_cstr(size: &mut usize, str: *mut c_char, content: &str) -> i32 {
            if content.len() > *size {
                return -1;
            }
            let cstr = content.as_ptr() as *const c_char;
            ptr::copy_nonoverlapping(cstr, str, content.len());
            *size -= content.len();
            content.len() as _
        }

        unsafe {
            let mut len = 0;
            let mut size = 1024;
            let mut str = vec![0 as c_char; size];
            let length = write_to_cstr(&mut size, str.as_mut_ptr().add(len), "hello world");
            assert_eq!(length, 11);
            assert_eq!(
                "hello world",
                CStr::from_ptr(str.as_ptr()).to_str().unwrap()
            );

            len += length as usize;
            let length = write_to_cstr(&mut size, str.as_mut_ptr().add(len), "hello\0world");
            assert_eq!(length, 11);
            assert_eq!(
                "hello worldhello",
                CStr::from_ptr(str.as_ptr()).to_str().unwrap()
            );
        }
    }
}
