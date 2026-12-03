mod cases {
    use super::*;

    use super::super::*;

    #[test]
    fn test_connect_with_retries_reports_null_connect_without_error_code() {
        unsafe extern "C" fn null_connect(
            _ip: *const c_char,
            _user: *const c_char,
            _pass: *const c_char,
            _db: *const c_char,
            _port: u16,
        ) -> *mut TAOS {
            std::ptr::null_mut()
        }

        unsafe extern "C" fn success_errno(_taos: *const TAOS) -> c_int {
            0
        }

        let mut api = ApiEntry::open_default().unwrap();
        api.taos_connect = null_connect;
        api.taos_errno = success_errno;

        let err = api.connect_with_retries(&Auth::default(), 1).unwrap_err();

        assert_eq!(err.code(), Code::FAILED);
        assert!(err
            .message()
            .contains("taos_connect returned null without an error code"));
    }

    #[test]
    fn test_raw_taos() {
        let c = Arc::new(ApiEntry::open_default().unwrap());
        unsafe { (c.taos_init)() };
        let taos = RawTaos::new(c, 1 as _).unwrap();
        let raw = raw_data_t {
            raw: std::ptr::null_mut(),
            raw_len: 0,
            raw_type: 2,
        };
        let err = taos.write_raw_meta(raw).unwrap_err();

        dbg!(&err);
        assert!(
            err.to_string().contains("[0x0118]"),
            "Error message does not contain the expected substring"
        );
    }
}
