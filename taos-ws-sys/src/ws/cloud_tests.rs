mod cases {
    use super::*;

    use std::ffi::CString;

    use super::super::*;

    #[test]
    fn test_taos_connect() {
        let url = std::env::var("TDENGINE_CLOUD_URL");
        if url.is_err() {
            tracing::warn!("TDENGINE_CLOUD_URL is not set, skip test_taos_connect");
            return;
        }

        let token = std::env::var("TDENGINE_CLOUD_TOKEN");
        if token.is_err() {
            tracing::warn!("TDENGINE_CLOUD_TOKEN is not set, skip test_taos_connect");
            return;
        }

        let url = url.unwrap().strip_prefix("https://").unwrap().to_string();
        let url = CString::new(url).unwrap();
        let token = CString::new(token.unwrap()).unwrap();

        unsafe {
            let taos = taos_connect(
                url.as_ptr(),
                c"token".as_ptr(),
                token.as_ptr(),
                ptr::null(),
                0,
            );
            assert!(!taos.is_null());
            taos_close(taos);

            let taos = taos_connect(
                url.as_ptr(),
                c"token".as_ptr(),
                token.as_ptr(),
                ptr::null(),
                443,
            );
            assert!(!taos.is_null());
            taos_close(taos);
        }
    }

    #[test]
    fn test_taos_connect_with_dsn() -> anyhow::Result<()> {
        let url = std::env::var("TDENGINE_CLOUD_URL");
        if url.is_err() {
            tracing::warn!("TDENGINE_CLOUD_URL is not set, skip test_taos_connect_with_dsn");
            return Ok(());
        }

        let token = std::env::var("TDENGINE_CLOUD_TOKEN");
        if token.is_err() {
            tracing::warn!("TDENGINE_CLOUD_TOKEN is not set, skip test_taos_connect_with_dsn");
            return Ok(());
        }

        let dsn = format!("{}?token={}", url.unwrap(), token.unwrap());
        let dsn = CString::new(dsn).unwrap();
        let taos = unsafe { taos_connect_with_dsn(dsn.as_ptr()) };
        assert!(!taos.is_null());
        unsafe { taos_close(taos) };

        Ok(())
    }

    #[test]
    fn test_taos_connect_with() {
        let url = std::env::var("TDENGINE_CLOUD_URL");
        if url.is_err() {
            tracing::warn!("TDENGINE_CLOUD_URL is not set, skip test_taos_connect_with");
            return;
        }

        let token = std::env::var("TDENGINE_CLOUD_TOKEN");
        if token.is_err() {
            tracing::warn!("TDENGINE_CLOUD_TOKEN is not set, skip test_taos_connect_with");
            return;
        }

        let url = url.unwrap().strip_prefix("https://").unwrap().to_string();
        let token = token.unwrap();

        unsafe {
            let opts = tests::make_options(&[
                (IP, &url),
                ("token", &token),
                (WS_TLS_MODE, "1"),
                (WS_TLS_VERSION, "TLSv1.3,TLSv1.2"),
            ]);
            let taos = taos_connect_with(&opts as *const _);
            assert!(!taos.is_null());
            taos_close(taos);
            tests::free_options(&opts);
        }
    }
}
