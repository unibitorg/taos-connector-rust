mod cases {
    use super::super::*;

    #[test]
    fn test_redacted_display() {
        let dsn = Dsn::from_str("ws://root:secret@localhost:6041?param1=value1").unwrap();
        let dsn_str = format!("{}", dsn.redacted());
        assert_eq!(dsn_str, "ws://root:[REDACTED]@localhost:6041?param1=value1");

        let dsn = Dsn::from_str("ws://root@localhost:6041?totp_code=123456").unwrap();
        let dsn_str = format!("{}", dsn.redacted());
        assert_eq!(dsn_str, "ws://root@localhost:6041?totp_code=[REDACTED]");

        let dsn = Dsn::from_str("ws://root:secret@localhost:6041?totpCode=123456").unwrap();
        let dsn_str = format!("{}", dsn.redacted());
        assert_eq!(
            dsn_str,
            "ws://root:[REDACTED]@localhost:6041?totpCode=[REDACTED]"
        );

        let dsn = Dsn::from_str("ws://:secret@localhost:6041?bearer_token=my_token").unwrap();
        let dsn_str = format!("{}", dsn.redacted());
        assert_eq!(
            dsn_str,
            "ws://:[REDACTED]@localhost:6041?bearer_token=[REDACTED]"
        );

        let dsn = Dsn::from_str("ws://root:secret@localhost:6041?bearerToken=my_token").unwrap();
        let dsn_str = format!("{}", dsn.redacted());
        assert_eq!(
            dsn_str,
            "ws://root:[REDACTED]@localhost:6041?bearerToken=[REDACTED]"
        );

        let dsn = Dsn::from_str("ws://localhost:6041?token=my_cloud_token").unwrap();
        let dsn_str = format!("{}", dsn.redacted());
        assert_eq!(dsn_str, "ws://localhost:6041?token=[REDACTED]");

        let dsn = Dsn::from_str("ws://localhost:6041?td.connect.token=my_token").unwrap();
        let dsn_str = format!("{}", dsn.redacted());
        assert_eq!(dsn_str, "ws://localhost:6041?td.connect.token=[REDACTED]");
    }

    #[test]
    fn test_redacted_dsn() {
        let dsn = Dsn::from_str("taos+ws://root:secret@localhost:6041/db").unwrap();
        let dsn_str = format!("{}", dsn.redacted());
        assert_eq!(dsn_str, "taos+ws://root:[REDACTED]@localhost:6041/db");

        let dsn = Dsn::from_str("file:/path/to/file?param=value").unwrap();
        let dsn_str = format!("{}", dsn.redacted());
        assert_eq!(dsn_str, "file:/path/to/file?param=value");

        let dsn = Dsn::from_str("ws://:secret@localhost:6041").unwrap();
        let dsn_str = format!("{}", dsn.redacted());
        assert_eq!(dsn_str, "ws://:[REDACTED]@localhost:6041");

        let dsn = Dsn::from_str("taos://root:secret@localhost:6030/test_db").unwrap();
        let dsn_str = format!("{}", dsn.redacted());
        assert_eq!(dsn_str, "taos://root:[REDACTED]@localhost:6030/test_db");

        let dsn = Dsn::from_str("taos:/path/to/file").unwrap();
        let dsn_str = format!("{}", dsn.redacted());
        assert_eq!(dsn_str, "taos:/path/to/file");

        let dsn = Dsn::from_str("file:/path/to/file?token=secret").unwrap();
        let dsn_str = format!("{}", dsn.redacted());
        assert_eq!(dsn_str, "file:/path/to/file?token=[REDACTED]");
    }

    #[test]
    fn test_redact_dsn() {
        assert_eq!(
            redact_dsn("ws://root:secret@localhost:6041/db"),
            "ws://root:[REDACTED]@localhost:6041/db",
        );
        assert_eq!(redact_dsn("invalid_dsn"), "<invalid dsn>");
    }

    #[test]
    fn test_redacted_display_keeps_identity_and_hides_sensitive_params() {
        let dsn = Dsn::from_str(
            "ws://root:secret@localhost:6041?access_key=ak&client_secret=cs&password=param_pass&param=1",
        )
        .unwrap();

        let redacted = dsn.redacted().to_string();

        assert_eq!(
            redacted,
            "ws://root:[REDACTED]@localhost:6041?access_key=[REDACTED]&client_secret=[REDACTED]&param=1&password=[REDACTED]"
        );
        assert!(redacted.contains("root"));
        assert!(!redacted.contains(":secret@"));
        assert!(!redacted.contains("ak"));
        assert!(!redacted.contains("cs"));
        assert!(!redacted.contains("param_pass"));
    }

    #[test]
    fn test_redacted_with_uses_caller_sensitive_param_policy() {
        let dsn =
            Dsn::from_str("ws://root:secret@localhost:6041?session_cookie=cookie_value&param=1")
                .unwrap();

        let redacted = dsn.redacted_with(|key| key == "session_cookie").to_string();

        assert_eq!(
            redacted,
            "ws://root:[REDACTED]@localhost:6041?param=1&session_cookie=[REDACTED]"
        );
        assert!(redacted.contains("root"));
        assert!(!redacted.contains(":secret@"));
        assert!(!redacted.contains("cookie_value"));
    }
}
