mod cases {
    use super::super::*;

    #[test]
    fn fragment() {
        let s = "postgresql://%2Fvar%2Flib%2Fpostgresql/dbname";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "postgresql".to_string(),
                subject: Some("dbname".to_string()),
                addresses: vec![Address {
                    path: Some("/var/lib/postgresql".to_string()),
                    ..Default::default()
                }],
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);

        let s = "unix:/path/to/unix.sock";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "unix".to_string(),
                path: Some("/path/to/unix.sock".to_string()),
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);

        let s = "sqlite:/c:/full/windows/path/to/file.db";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "sqlite".to_string(),
                path: Some("/c:/full/windows/path/to/file.db".to_string()),
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);

        let s = "sqlite:./file.db";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "sqlite".to_string(),
                path: Some("./file.db".to_string()),
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);

        let s = "sqlite://root:pass@//full/unix/path/to/file.db?mode=0666&readonly=true";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "sqlite".to_string(),
                username: Some("root".to_string()),
                password: Some("pass".to_string()),
                subject: Some("/full/unix/path/to/file.db".to_string()),
                params: (BTreeMap::from_iter(vec![
                    ("mode".to_string(), "0666".to_string()),
                    ("readonly".to_string(), "true".to_string())
                ])),
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);
    }

    #[test]
    fn path_special_chars() {
        // support `Chinese characters`, `uppercase and lowercase letters`, `digits`, `spaces`, `%`, `$`, `@`, `.`, `-`, `_`, `(`, `)`, `[`, `]`, `{`, `}`, `（`, `）`, `【`, `】`, `｛`, `｝`
        let s = "csv:./files/1718243049903/文件Aa1 %$@.-_()[]{}（）【】｛｝.csv";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "csv".to_string(),
                path: Some(
                    "./files/1718243049903/文件Aa1 %$@.-_()[]{}（）【】｛｝.csv".to_string()
                ),
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);

        // do not support other characters which are not in the list above(such as `&` .etc)
        // Edited by @zitsen on 2024-12-16: `&` is supported now.
        let s = "csv:./files/1718243049903/文件Aa1 %$@.-_()[]{}（）【】｛｝&.csv";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "csv".to_string(),
                path: Some(
                    "./files/1718243049903/文件Aa1 %$@.-_()[]{}（）【】｛｝&.csv".to_string()
                ),
                ..Default::default()
            }
        );
    }

    #[test]
    fn unix_path_with_glob() {
        let dsn = Dsn::from_str("csv:./**.csv?param=1").unwrap();
        dbg!(&dsn);
        assert!(dsn.path.is_some());
        assert_eq!(dsn.get("param").unwrap(), "1");

        let dsn = Dsn::from_str("csv:./**.csv?param=1").unwrap();
        dbg!(&dsn);
        assert!(dsn.path.is_some());
        assert_eq!(dsn.get("param").unwrap(), "1");

        let dsn = Dsn::from_str("csv:.\\**.csv?param=1").unwrap();
        dbg!(&dsn);
        assert!(dsn.path.is_some());
        assert_eq!(dsn.get("param").unwrap(), "1");
    }

    #[test]
    fn unix_path_with_space() {
        let dsn = Dsn::from_str("csv:./a b.csv?param=1").unwrap();
        dbg!(&dsn);
        assert_eq!(dsn.path.unwrap(), "./a b.csv");
    }

    #[test]
    fn unix_multiple_path() {
        let dsn = Dsn::from_str("csv:./a b.csv,c d .csv?param=1").unwrap();
        dbg!(&dsn);
        assert_eq!(dsn.path.unwrap(), "./a b.csv,c d .csv");
    }

    #[test]
    fn unit_path_with_utf8() {
        let dsn = Dsn::from_str("csv:./文件 Aa1.csv?param=1").unwrap();
        dbg!(&dsn);
        assert_eq!(dsn.path.unwrap(), "./文件 Aa1.csv");
    }

    #[test]
    fn with_space() {
        let dsn = Dsn::from_str("pi:///Met1 ABC").unwrap();
        assert_eq!(dsn.subject, Some("Met1 ABC".to_string()));

        let dsn = Dsn::from_str("pi://u ser:pa ss@host:80/Met1 ABC").unwrap();
        dbg!(&dsn);
        assert_eq!(dsn.subject, Some("Met1 ABC".to_string()));
        assert_eq!(dsn.username, Some("u ser".to_string()));
        assert_eq!(dsn.password, Some("pa ss".to_string()));
    }
    #[test]
    fn path_with_special_chars() {
        let s = "taos:/!@#$%^&*()-_+=[]{}:;><|~,?params=1";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(dsn.path.unwrap(), "/!@#$%^&*()-_+=[]{}:;><|~,");
        assert_eq!(dsn.params.get("params").unwrap(), "1");
    }
}
