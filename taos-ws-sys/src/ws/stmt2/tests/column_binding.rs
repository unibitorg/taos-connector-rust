mod cases {
    use super::super::*;

    #[test]
    fn test_stmt2_column_bind_c_abi_shape() {
        let bindv = TAOS_STMT2_COLUMN_BINDV {
            num_columns: 0,
            num_rows: 0,
            num_tables: 0,
            columns: ptr::null_mut(),
        };

        let _ = format!("{bindv:?}");

        let _bind: unsafe extern "C" fn(*mut TAOS_STMT2, *mut TAOS_STMT2_COLUMN_BINDV) -> c_int =
            taos_stmt2_bind_param_column;
        let _bind_a: unsafe extern "C" fn(
            *mut TAOS_STMT2,
            *mut TAOS_STMT2_COLUMN_BINDV,
            __taos_async_fn_t,
            *mut c_void,
        ) -> c_int = taos_stmt2_bind_param_column_a;
    }

    #[test]
    fn test_stmt2_column_bind_stubs_report_unsupported() {
        use crate::ws::error::{format_errno, taos_errstr};

        let expected = format_errno(Code::FAILED.into());
        unsafe {
            assert_eq!(
                taos_stmt2_bind_param_column(ptr::null_mut(), ptr::null_mut()),
                expected
            );
            let err = CStr::from_ptr(taos_errstr(ptr::null_mut()))
                .to_str()
                .unwrap();
            assert!(err.contains("not implemented"), "{err}");

            STMT2_COLUMN_BIND_CALLBACK_CODE.store(0, std::sync::atomic::Ordering::SeqCst);
            assert_eq!(
                taos_stmt2_bind_param_column_a(
                    ptr::null_mut(),
                    ptr::null_mut(),
                    capture_column_bind_code,
                    ptr::null_mut(),
                ),
                expected
            );
            assert_eq!(
                STMT2_COLUMN_BIND_CALLBACK_CODE.load(std::sync::atomic::Ordering::SeqCst),
                expected
            );
        }
    }
}
