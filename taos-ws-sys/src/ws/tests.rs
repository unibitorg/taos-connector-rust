use super::{taos_set_option, OPTIONS};
use std::ffi::{c_char, CString};
use std::ptr;

pub(super) fn make_options(kvs: &[(&str, &str)]) -> OPTIONS {
    let mut opts = OPTIONS {
        keys: [ptr::null(); 256],
        values: [ptr::null(); 256],
        count: 0,
    };
    for (k, v) in kvs {
        let key = CString::new(*k).unwrap().into_raw();
        let value = CString::new(*v).unwrap().into_raw();
        unsafe { taos_set_option(&mut opts, key, value) };
    }
    opts
}

pub(super) fn free_options(opts: &OPTIONS) {
    for i in 0..opts.count as usize {
        unsafe {
            if !opts.keys[i].is_null() {
                let _ = CString::from_raw(opts.keys[i] as *mut c_char);
            }
            if !opts.values[i].is_null() {
                let _ = CString::from_raw(opts.values[i] as *mut c_char);
            }
        }
    }
}
mod cases {
    use super::{free_options, make_options};

    use std::ffi::CString;
    use std::ptr;

    use faststr::FastStr;
    use taos_query::util::test_utils::{test_password, test_username};

    use super::super::*;
    use crate::ws::error::{taos_errno, taos_errstr};
    use crate::ws::query::*;

    #[test]
    fn test_taos_connect() {
        unsafe {
            let user = CString::new(test_username()).unwrap();
            let pass = CString::new(test_password()).unwrap();

            let taos = taos_connect(
                c"localhost".as_ptr(),
                user.as_ptr(),
                pass.as_ptr(),
                ptr::null(),
                6041,
            );
            assert!(!taos.is_null());
            taos_close(taos);

            let taos = taos_connect(ptr::null(), ptr::null(), ptr::null(), ptr::null(), 0);
            assert!(!taos.is_null());
            taos_close(taos);

            let invalid_utf8 = CString::new([0xff, 0xfe, 0xfd]).unwrap();
            let invalid_utf8_ptr = invalid_utf8.as_ptr();

            let taos = taos_connect(invalid_utf8_ptr, ptr::null(), ptr::null(), ptr::null(), 0);
            assert!(taos.is_null());

            let taos = taos_connect(ptr::null(), invalid_utf8_ptr, ptr::null(), ptr::null(), 0);
            assert!(taos.is_null());

            let taos = taos_connect(ptr::null(), ptr::null(), invalid_utf8_ptr, ptr::null(), 0);
            assert!(taos.is_null());

            let taos = taos_connect(ptr::null(), ptr::null(), ptr::null(), invalid_utf8_ptr, 0);
            assert!(taos.is_null());
        }
    }

    #[test]
    fn test_taos_connect_unable_to_establish_connection() {
        unsafe {
            let user = CString::new(test_username()).unwrap();
            let pass = CString::new(test_password()).unwrap();

            let taos = taos_connect(
                c"invalid_host".as_ptr(),
                user.as_ptr(),
                pass.as_ptr(),
                ptr::null(),
                6041,
            );
            assert!(taos.is_null());

            let code = taos_errno(ptr::null_mut());
            let errstr = taos_errstr(ptr::null_mut());
            assert_eq!(Code::from(code), Code::new(0x000B));
            assert_eq!(
                CStr::from_ptr(errstr).to_str().unwrap(),
                "Unable to establish connection"
            );
        }
    }

    #[test]
    fn test_taos_connect_auth_failure() {
        unsafe {
            let taos = taos_connect(
                c"localhost".as_ptr(),
                c"root".as_ptr(),
                c"hello".as_ptr(),
                ptr::null(),
                6041,
            );
            assert!(taos.is_null());

            let code = taos_errno(ptr::null_mut());
            let errstr = taos_errstr(ptr::null_mut());
            let errstr = CStr::from_ptr(errstr).to_str().unwrap();
            assert_eq!(Code::from(code), Code::new(0x0357));
            assert!(errstr.contains("Authentication failure"));
        }
    }

    #[test]
    fn test_taos_options() {
        unsafe {
            let p = taos_options(TSDB_OPTION::TSDB_OPTION_CONFIGDIR, ptr::null());
            assert!(p != 0);
            let code = taos_errno(ptr::null_mut());
            let str = taos_errstr(ptr::null_mut());
            assert_eq!(Code::from(code), Code::INVALID_PARA);
            assert_eq!(
                CStr::from_ptr(str).to_str().unwrap(),
                "taos cfg dir is null"
            );

            let p = taos_options(
                TSDB_OPTION::TSDB_OPTION_CONFIGDIR,
                CString::new("invalid_path").unwrap().as_ptr() as *const c_void,
            );
            assert_eq!(p, 0);

            let p = taos_options(
                TSDB_OPTION::TSDB_OPTION_CONFIGDIR,
                CString::new("tests/").unwrap().as_ptr() as *const c_void,
            );
            assert_eq!(p, 0);
            taos_options(TSDB_OPTION::TSDB_OPTION_TIMEZONE, ptr::null());
            taos_options(
                TSDB_OPTION::TSDB_OPTION_TIMEZONE,
                CString::new("invalid_timezone").unwrap().as_ptr() as *const c_void,
            );
            taos_options(
                TSDB_OPTION::TSDB_OPTION_TIMEZONE,
                CString::new("UTC").unwrap().as_ptr() as *const c_void,
            );
            taos_options(
                TSDB_OPTION::TSDB_OPTION_TIMEZONE,
                CString::new("invalid_timezone").unwrap().as_ptr() as *const c_void,
            );
        }
    }

    #[test]
    fn test_taos_options_release_arg_memory() {
        unsafe {
            let arg = CString::new("/etc/taos").unwrap();
            let code = taos_options(TSDB_OPTION::TSDB_OPTION_CONFIGDIR, arg.as_ptr() as *const _);
            assert_eq!(code, 0);
            drop(arg);
            let cfg_dir = config::config_dir();
            assert_eq!(cfg_dir, FastStr::new("/etc/taos"));
        }
    }

    #[test]
    fn test_taos_options_connection() {
        let taos = test_connect();

        unsafe {
            let code = taos_options_connection(
                taos,
                TSDB_OPTION_CONNECTION::TSDB_OPTION_CONNECTION_CLEAR,
                ptr::null(),
            );
            assert_eq!(code, 0);

            let code = taos_options_connection(
                taos,
                TSDB_OPTION_CONNECTION::TSDB_OPTION_CONNECTION_CHARSET,
                c"UTF-8".as_ptr() as *const c_void,
            );
            assert_eq!(code, 0);

            let code = taos_options_connection(
                taos,
                TSDB_OPTION_CONNECTION::TSDB_OPTION_CONNECTION_CHARSET,
                ptr::null(),
            );
            assert_eq!(code, 0);

            let code = taos_options_connection(
                taos,
                TSDB_OPTION_CONNECTION::TSDB_OPTION_CONNECTION_USER_IP,
                c"127.0.0.1".as_ptr() as *const c_void,
            );
            assert_eq!(code, 0);

            let code = taos_options_connection(
                taos,
                TSDB_OPTION_CONNECTION::TSDB_OPTION_CONNECTION_USER_APP,
                c"test".as_ptr() as *const c_void,
            );
            assert_eq!(code, 0);

            let code = taos_options_connection(
                taos,
                TSDB_OPTION_CONNECTION::TSDB_OPTION_CONNECTION_USER_APP,
                ptr::null(),
            );
            assert_eq!(code, 0);

            let code = taos_options_connection(
                taos,
                TSDB_OPTION_CONNECTION::TSDB_OPTION_CONNECTION_CLEAR,
                c"clear".as_ptr() as *const c_void,
            );
            assert_eq!(code, 0);
        }

        unsafe {
            let code = taos_options_connection(
                taos,
                TSDB_OPTION_CONNECTION::TSDB_OPTION_CONNECTION_CHARSET,
                c"GB2312".as_ptr() as *const c_void,
            );
            assert_eq!(code, 0x80000118u32 as i32);

            let errstr = taos_errstr(ptr::null_mut());
            assert_eq!(
                CStr::from_ptr(errstr).to_str().unwrap(),
                "unsupported charset: GB2312"
            );
        }

        unsafe { taos_close(taos) };
    }

    #[test]
    fn test_timezone_default() {
        unsafe {
            let taos = test_connect();

            let res = taos_query(taos, c"select timezone()".as_ptr());
            assert!(!res.is_null());

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let fields = taos_fetch_fields(res);
            assert!(!fields.is_null());

            let num_fields = taos_num_fields(res);
            assert_eq!(num_fields, 1);

            let mut str = vec![0 as c_char; 1024];
            let len = taos_print_row(str.as_mut_ptr(), row, fields, num_fields);
            assert_eq!(
                CStr::from_ptr(str.as_ptr()).to_str().unwrap(),
                "Asia/Shanghai (CST, +0800)"
            );

            taos_free_result(res);
            taos_close(taos);
        }
    }

    #[test]
    fn test_timezone_custom() {
        unsafe {
            let taos = test_connect();

            let code = taos_options_connection(
                taos,
                TSDB_OPTION_CONNECTION::TSDB_OPTION_CONNECTION_TIMEZONE,
                c"America/New_York".as_ptr() as *const c_void,
            );
            assert_eq!(code, 0);

            let res = taos_query(taos, c"select timezone()".as_ptr());
            assert!(!res.is_null());

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let fields = taos_fetch_fields(res);
            assert!(!fields.is_null());

            let num_fields = taos_num_fields(res);
            assert_eq!(num_fields, 1);

            let mut str = vec![0 as c_char; 1024];
            let len = taos_print_row(str.as_mut_ptr(), row, fields, num_fields);
            let tz = CStr::from_ptr(str.as_ptr()).to_str().unwrap();
            assert!(matches!(
                tz,
                "America/New_York (EST, -0500)" | "America/New_York (EDT, -0400)"
            ));

            taos_free_result(res);
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_connect_with_dsn() {
        unsafe {
            let taos = taos_connect_with_dsn(ptr::null());
            assert!(!taos.is_null());
            taos_close(taos);

            let dsn = CString::new(format!(
                "ws://{}:{}@localhost:6041",
                test_username(),
                test_password()
            ))
            .unwrap();
            let taos = taos_connect_with_dsn(dsn.as_ptr());
            assert!(!taos.is_null());
            taos_close(taos);

            let dsn = CString::new(format!(
                "ws://{}:{}@localhost:6041?read_timeout=1",
                test_username(),
                test_password()
            ))
            .unwrap();
            let taos = taos_connect_with_dsn(dsn.as_ptr());
            assert!(!taos.is_null());
            taos_close(taos);

            let invalid_utf8 = CString::new([0xff, 0xfe, 0xfd]).unwrap();
            let taos = taos_connect_with_dsn(invalid_utf8.as_ptr());
            assert!(taos.is_null());
        }
    }

    #[test]
    fn test_taos_set_option_with_null_options() {
        unsafe {
            taos_set_option(ptr::null_mut(), c"ip".as_ptr(), c"localhost".as_ptr());
            let code = taos_errno(ptr::null_mut());
            assert_eq!(Code::from(code), Code::INVALID_PARA);
        }
    }

    #[test]
    fn test_taos_set_option_with_null_key() {
        let mut opts = OPTIONS {
            keys: [ptr::null(); 256],
            values: [ptr::null(); 256],
            count: 0,
        };
        unsafe { taos_set_option(&mut opts, ptr::null(), c"localhost".as_ptr()) };
        assert_eq!(opts.count, 0);
        let code = unsafe { taos_errno(ptr::null_mut()) };
        assert_eq!(Code::from(code), Code::INVALID_PARA);
    }

    #[test]
    fn test_taos_set_option_with_null_value() {
        let mut opts = super::OPTIONS {
            keys: [ptr::null(); 256],
            values: [ptr::null(); 256],
            count: 0,
        };
        unsafe { taos_set_option(&mut opts, c"ip".as_ptr(), ptr::null()) };
        assert_eq!(opts.count, 0);
        let code = unsafe { taos_errno(ptr::null_mut()) };
        assert_eq!(Code::from(code), Code::INVALID_PARA);
    }

    #[test]
    fn test_taos_set_option_overflow_count() {
        let mut opts = OPTIONS {
            keys: [ptr::null(); 256],
            values: [ptr::null(); 256],
            count: 256,
        };

        unsafe { taos_set_option(&mut opts, c"ip".as_ptr(), c"localhost".as_ptr()) };
        assert_eq!(opts.count, 256);
        assert!(opts.keys[0].is_null());
        assert!(opts.values[0].is_null());
        assert!(opts.keys[255].is_null());
        assert!(opts.values[255].is_null());

        let code = unsafe { taos_errno(ptr::null_mut()) };
        assert_eq!(Code::from(code), Code::INVALID_PARA);
    }

    #[test]
    fn test_build_dsn_from_options_skip_null_key_or_value() {
        let mut opts = OPTIONS {
            keys: [ptr::null(); 256],
            values: [ptr::null(); 256],
            count: 3,
        };
        opts.keys[1] = c"ip".as_ptr();
        opts.keys[2] = c"port".as_ptr();
        opts.values[2] = c"6041".as_ptr();

        unsafe {
            let dsn = build_dsn_from_options(&opts as *const _).unwrap();
            assert!(dsn.starts_with("ws://root:taosdata@localhost:6041/"));
        }
    }

    #[test]
    fn test_build_dsn_from_options_duplicate_key_overwrite() {
        let mut opts = OPTIONS {
            keys: [ptr::null(); 256],
            values: [ptr::null(); 256],
            count: 0,
        };
        unsafe {
            taos_set_option(&mut opts, c"ip".as_ptr(), c"127.0.0.1".as_ptr());
            taos_set_option(&mut opts, c"ip".as_ptr(), c"localhost".as_ptr());
            taos_set_option(&mut opts, c"port".as_ptr(), c"6041".as_ptr());
        }

        unsafe {
            let dsn = build_dsn_from_options(&opts as *const _).unwrap();
            assert!(dsn.starts_with("ws://root:taosdata@localhost:6041/"));
        }
    }

    #[test]
    fn test_build_dsn_from_options_keeps_explicit_adapter_ha_false() {
        let opts = make_options(&[(IP, "localhost"), (PORT, "6041"), (ADAPTER_HA, "false")]);

        unsafe {
            let dsn = build_dsn_from_options(&opts as *const _).unwrap();
            assert!(dsn.contains("adapter_ha=false"), "{dsn}");
            assert_eq!(dsn.matches("adapter_ha=").count(), 1, "{dsn}");
        }

        free_options(&opts);
    }

    #[test]
    fn test_taos_connect_with_default() {
        unsafe {
            let taos = taos_connect_with(ptr::null());
            assert!(!taos.is_null(),);
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_connect_with_ip_port() {
        unsafe {
            let opts = make_options(&[(IP, "localhost"), (PORT, "6041")]);
            let taos = taos_connect_with(&opts as *const _);
            assert!(!taos.is_null());
            taos_close(taos);
            free_options(&opts);
        }
    }

    #[test]
    fn test_taos_connect_with_adapter_list_priority() {
        unsafe {
            let opts = make_options(&[(ADAPTER_LIST, "localhost:6041"), (IP, "invalid_host")]);
            let taos = taos_connect_with(&opts as *const _);
            assert!(!taos.is_null());
            taos_close(taos);
            free_options(&opts);
        }
    }

    #[test]
    fn test_taos_connect_with_user_pass_db() {
        unsafe {
            let conn = test_connect();
            test_exec_many(
                conn,
                &[
                    "drop database if exists test_1765508846",
                    "create database test_1765508846",
                ],
            );

            let user = test_username();
            let pass = test_password();

            let opts = make_options(&[
                (IP, "localhost"),
                (PORT, "6041"),
                (USER, &user),
                (PASS, &pass),
                (DB, "test_1765508846"),
            ]);
            let taos = taos_connect_with(&opts as *const _);
            assert!(!taos.is_null());
            taos_close(taos);
            free_options(&opts);

            test_exec(conn, "drop database if exists test_1765508846");
            taos_close(conn);
        }
    }

    #[test]
    fn test_taos_connect_with_invalid_port() {
        unsafe {
            let opts = make_options(&[(IP, "localhost"), (PORT, "not_a_number")]);
            let taos = taos_connect_with(&opts as *const _);
            assert!(!taos.is_null());
            taos_close(taos);
            free_options(&opts);
        }
    }

    #[test]
    fn test_taos_connect_with_compression() {
        unsafe {
            let opts = make_options(&[(IP, "localhost"), (PORT, "6041"), (COMPRESSION, "1")]);
            let taos = taos_connect_with(&opts as *const _);
            assert!(!taos.is_null());
            taos_close(taos);
            free_options(&opts);
        }

        unsafe {
            let opts = make_options(&[(IP, "localhost"), (PORT, "6041"), (COMPRESSION, "0")]);
            let taos = taos_connect_with(&opts as *const _);
            assert!(!taos.is_null());
            taos_close(taos);
            free_options(&opts);
        }
    }

    #[test]
    fn test_taos_connect_with_invalid_compression() {
        unsafe {
            let opts = make_options(&[(IP, "localhost"), (PORT, "6041"), (COMPRESSION, "maybe")]);
            let taos = taos_connect_with(&opts as *const _);
            assert!(taos.is_null());
            let code = taos_errno(ptr::null_mut());
            assert_eq!(Code::from(code), Code::INVALID_PARA);
            free_options(&opts);
        }
    }

    #[test]
    fn test_taos_connect_with_unreachable_host() {
        unsafe {
            let opts = make_options(&[(IP, "invalid_host.example"), (PORT, "6041")]);
            let taos = taos_connect_with(&opts as *const _);
            assert!(taos.is_null());
            let code = taos_errno(ptr::null_mut());
            assert_eq!(Code::from(code), Code::new(0x000B));
            free_options(&opts);
        }
    }

    #[test]
    fn test_taos_connect_with_invalid_utf8_items() {
        let mut opts = OPTIONS {
            keys: [ptr::null(); 256],
            values: [ptr::null(); 256],
            count: 0,
        };

        let bad = CString::new([0xff, 0xfe, 0xfd]).unwrap();
        let good_k = CString::new(IP).unwrap();
        let good_v = CString::new("localhost").unwrap();

        unsafe {
            taos_set_option(&mut opts, bad.as_ptr(), good_v.as_ptr());
            taos_set_option(&mut opts, good_k.as_ptr(), bad.as_ptr());

            let taos = taos_connect_with(&opts as *const _);
            assert!(taos.is_null());

            let errstr = taos_errstr(ptr::null_mut());
            let errstr = CStr::from_ptr(errstr).to_str().unwrap();
            assert!(errstr.contains("invalid utf-8"));
        }
    }

    #[test]
    fn test_taos_connect_with_count_out_of_range() {
        let opts = OPTIONS {
            keys: [ptr::null(); 256],
            values: [ptr::null(); 256],
            count: 300,
        };

        unsafe {
            let taos = taos_connect_with(&opts as *const _);
            assert!(taos.is_null());

            let code = taos_errno(ptr::null_mut());
            assert_eq!(Code::from(code), Code::INVALID_PARA);

            let errstr = taos_errstr(ptr::null_mut());
            let errstr = CStr::from_ptr(errstr).to_str().unwrap();
            assert_eq!(errstr, "options count out of range");
        }
    }

    #[test]
    fn test_taos_connect_with_ws_tls_mode_disabled() {
        unsafe {
            let opts = make_options(&[(WS_TLS_MODE, "0"), (IP, "localhost"), (PORT, "6041")]);
            let taos = taos_connect_with(&opts as *const _);
            assert!(!taos.is_null());
            taos_close(taos);
            free_options(&opts);
        }
    }

    #[test]
    fn test_taos_connect_with_verify_ca() {
        unsafe {
            let opts = make_options(&[
                (WS_TLS_MODE, "2"),
                (
                    WS_TLS_CA,
                    include_str!("../../tests/certs/ca_verify_ca.crt"),
                ),
                (IP, "localhost"),
                (PORT, "6446"),
                (WS_TLS_VERSION, "TLSv1.3,TLSv1.2"),
            ]);
            let taos = taos_connect_with(&opts as *const _);
            assert!(!taos.is_null());
            taos_close(taos);
            free_options(&opts);
        }

        unsafe {
            let ca_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/certs/ca_verify_ca.crt");
            let tls_ca = ca_path.to_str().unwrap();

            let opts = make_options(&[
                (WS_TLS_MODE, "2"),
                (WS_TLS_CA, tls_ca),
                (IP, "localhost"),
                (PORT, "6446"),
                (WS_TLS_VERSION, "TLSv1.3,TLSv1.2"),
            ]);
            let taos = taos_connect_with(&opts as *const _);
            assert!(!taos.is_null());
            taos_close(taos);
            free_options(&opts);
        }
    }

    #[test]
    fn test_taos_connect_with_verify_identity() {
        unsafe {
            let opts = make_options(&[
                (WS_TLS_MODE, "3"),
                (
                    WS_TLS_CA,
                    include_str!("../../tests/certs/ca_verify_identity.crt"),
                ),
                (IP, "localhost"),
                (PORT, "6445"),
                (WS_TLS_VERSION, "TLSv1.3,TLSv1.2"),
            ]);
            let taos = taos_connect_with(&opts as *const _);
            assert!(!taos.is_null());
            taos_close(taos);
            free_options(&opts);
        }

        unsafe {
            let ca_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/certs/ca_verify_identity.crt");
            let tls_ca = ca_path.to_str().unwrap();

            let opts = make_options(&[
                (WS_TLS_MODE, "3"),
                (WS_TLS_CA, tls_ca),
                (IP, "localhost"),
                (PORT, "6445"),
                (WS_TLS_VERSION, "TLSv1.3,TLSv1.2"),
            ]);
            let taos = taos_connect_with(&opts as *const _);
            assert!(!taos.is_null());
            taos_close(taos);
            free_options(&opts);
        }
    }

    #[test]
    fn test_taos_connect_with_verify_ca_missing_ca() {
        unsafe {
            let opts = make_options(&[
                (WS_TLS_MODE, "2"),
                (IP, "localhost"),
                (PORT, "6041"),
                (WS_TLS_VERSION, "TLSv1.3"),
            ]);

            let taos = taos_connect_with(&opts as *const _);
            assert!(taos.is_null());

            let errstr = taos_errstr(ptr::null_mut());
            let errstr = CStr::from_ptr(errstr).to_str().unwrap();
            assert!(errstr.contains("requires parameter: tls_ca"));

            free_options(&opts);
        }
    }

    #[test]
    fn test_taos_connect_with_verify_identity_missing_ca() {
        unsafe {
            let opts = make_options(&[
                (WS_TLS_MODE, "3"),
                (IP, "localhost"),
                (PORT, "6041"),
                (WS_TLS_VERSION, "TLSv1.3"),
            ]);

            let taos = taos_connect_with(&opts as *const _);
            assert!(taos.is_null());

            let errstr = taos_errstr(ptr::null_mut());
            let errstr = CStr::from_ptr(errstr).to_str().unwrap();
            assert!(errstr.contains("requires parameter: tls_ca"));

            free_options(&opts);
        }
    }

    #[test]
    fn test_taos_connect_with_all_params() {
        let conn = test_connect();
        test_exec_many(
            conn,
            &[
                "drop database if exists test_1765519301",
                "create database test_1765519301",
            ],
        );

        let user = test_username();
        let pass = test_password();

        unsafe {
            let opts = make_options(&[
                (IP, "localhost"),
                (PORT, "6445"),
                (USER, &user),
                (PASS, &pass),
                (DB, "test_1765519301"),
                (WS_TLS_MODE, "3"),
                (WS_TLS_VERSION, "TLSv1.3,TLSv1.2"),
                (
                    WS_TLS_CA,
                    include_str!("../../tests/certs/ca_verify_identity.crt"),
                ),
                (COMPRESSION, "1"),
                (CONN_RETRIES, "5"),
                (RETRY_BACKOFF_MS, "200"),
                (RETRY_BACKOFF_MAX_MS, "5000"),
                ("token", "my_token"),
                ("timezone", "UTC"),
                ("userIp", "192.168.1.1"),
                ("userApp", "my_app"),
            ]);

            let taos = taos_connect_with(&opts as *const _);
            assert!(!taos.is_null());
            taos_close(taos);

            free_options(&opts);
        }

        test_exec(conn, "drop database if exists test_1765519301");
        unsafe { taos_close(conn) };
    }

    #[cfg(feature = "test-enterprise")]
    #[test]
    fn test_taos_connect_totp() {
        use taos_query::util::totp::*;

        unsafe {
            let taos = taos_connect(
                c"localhost".as_ptr(),
                ptr::null(),
                ptr::null(),
                ptr::null(),
                6041,
            );
            assert!(!taos.is_null());

            let _ = taos_query(taos, c"drop user c_totp_user".as_ptr());

            let totp_seed = generate_totp_seed(64);
            test_exec(
                taos,
                format!("create user c_totp_user pass 'totp_pass_1' totpseed '{totp_seed}'"),
            );

            let totp_secret = generate_totp_secret(totp_seed.as_bytes());
            let totp_code = generate_totp_code(&totp_secret);

            let totp = CString::new(totp_code).unwrap();
            let taost = taos_connect_totp(
                c"localhost".as_ptr(),
                c"c_totp_user".as_ptr(),
                c"totp_pass_1".as_ptr(),
                totp.as_ptr(),
                ptr::null(),
                6041,
            );
            assert!(!taost.is_null());

            let res = taos_query(taost, c"select 1".as_ptr());
            assert!(!res.is_null());

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let fields = taos_fetch_fields(res);
            assert!(!fields.is_null());

            let num_fields = taos_num_fields(res);
            assert_eq!(num_fields, 1);

            let mut str = vec![0 as c_char; 1024];
            let _ = taos_print_row(str.as_mut_ptr(), row, fields, num_fields);
            assert_eq!("1", CStr::from_ptr(str.as_ptr()).to_str().unwrap());

            taos_free_result(res);
            taos_close(taost);

            let code = taos_connect_test(
                c"localhost".as_ptr(),
                c"c_totp_user".as_ptr(),
                c"totp_pass_1".as_ptr(),
                totp.as_ptr(),
                ptr::null(),
                6041,
            );
            assert_eq!(code, 0);

            test_exec(taos, "drop user c_totp_user");
            taos_close(taos);
        }
    }

    #[cfg(feature = "test-enterprise")]
    #[test]
    fn test_taos_connect_token() {
        unsafe {
            let taos = taos_connect(
                c"localhost".as_ptr(),
                ptr::null(),
                ptr::null(),
                ptr::null(),
                6041,
            );
            assert!(!taos.is_null());

            let _ = taos_query(taos, c"drop user c_token_user".as_ptr());
            test_exec(taos, "create user c_token_user pass 'token_pass_1'");

            let res = taos_query(
                taos,
                c"create token test_c_bearer_token from user c_token_user".as_ptr(),
            );
            assert!(!res.is_null());

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let fields = taos_fetch_fields(res);
            assert!(!fields.is_null());

            let num_fields = taos_num_fields(res);
            assert_eq!(num_fields, 1);

            let mut str = vec![0 as c_char; 1024];
            let _ = taos_print_row(str.as_mut_ptr(), row, fields, num_fields);
            let token = CStr::from_ptr(str.as_ptr()).to_str().unwrap();

            taos_free_result(res);

            let token = CString::new(token).unwrap();
            let taost =
                taos_connect_token(c"localhost".as_ptr(), token.as_ptr(), ptr::null(), 6041);
            assert!(!taost.is_null());

            let res = taos_query(taost, c"select 1".as_ptr());
            assert!(!res.is_null());

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let fields = taos_fetch_fields(res);
            assert!(!fields.is_null());

            let num_fields = taos_num_fields(res);
            assert_eq!(num_fields, 1);

            let mut str = vec![0 as c_char; 1024];
            let _ = taos_print_row(str.as_mut_ptr(), row, fields, num_fields);
            assert_eq!("1", CStr::from_ptr(str.as_ptr()).to_str().unwrap());

            taos_free_result(res);
            taos_close(taost);

            test_exec(taos, "drop user c_token_user");
            taos_close(taos);
        }
    }

    #[test]
    fn test_secret_map_debug_redacts_sensitive_values() {
        let mut map = HashMap::new();
        map.insert(IP, "localhost");
        map.insert(PASS, "secret-pass");
        map.insert(TOKEN, "secret-token");

        let output = format!("{:?}", SecretMap(&map));
        assert!(output.contains("\"ip\": \"localhost\""));
        assert!(output.contains("\"pass\": \"[REDACTED]\""));
        assert!(output.contains("\"token\": \"[REDACTED]\""));
        assert!(!output.contains("secret-pass"));
        assert!(!output.contains("secret-token"));
    }

    #[test]
    fn test_secret_map_debug_keeps_non_sensitive_values() {
        let mut map = HashMap::new();
        map.insert(USER, "root");
        map.insert(DB, "test_db");

        let output = format!("{:?}", SecretMap(&map));
        assert!(output.contains("\"user\": \"root\""));
        assert!(output.contains("\"db\": \"test_db\""));
        assert!(!output.contains("[REDACTED]"));
    }
}
