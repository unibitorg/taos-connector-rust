use crate::old_ws::rows::*;
mod cases {
    use super::*;

    use super::super::*;

    #[test]
    fn test_connect() -> anyhow::Result<()> {
        init_env();

        let url = std::env::var("TDENGINE_CLOUD_URL");
        if url.is_err() {
            tracing::warn!("TDENGINE_CLOUD_URL is not set, skip test_connect");
            return Ok(());
        }

        let token = std::env::var("TDENGINE_CLOUD_TOKEN");
        if token.is_err() {
            tracing::warn!("TDENGINE_CLOUD_TOKEN is not set, skip test_connect");
            return Ok(());
        }

        let dsn = format!("{}/rust_test?token={}", url.unwrap(), token.unwrap());

        unsafe {
            let cdsn = CString::new(dsn).unwrap();
            let taos = ws_connect(cdsn.as_ptr() as *const u8 as _);
            assert!(!taos.is_null());

            let version = ws_get_server_info(taos);
            tracing::info!("Server version: {:?}", CStr::from_ptr(version as _));

            assert_eq!(ws_close(taos), 0);
        }

        Ok(())
    }
}
