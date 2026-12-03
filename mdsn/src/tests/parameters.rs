mod cases {
    use super::super::*;

    #[test]
    fn test_into_dsn() {
        let _ = "taos://".into_dsn().unwrap();
        let _ = "taos://".to_string().into_dsn().unwrap();
        let _ = (&"taos://".to_string()).into_dsn().unwrap();

        let a: Dsn = "taos://".parse().unwrap();
        let b = a.into_dsn().unwrap();
        let c = (&b).into_dsn().unwrap();

        let d: Dsn = (&c).try_into().unwrap();
        let _: Dsn = (d).try_into().unwrap();
        let _: Dsn = ("taos://").try_into().unwrap();
        let _: Dsn = ("taos://".to_string()).try_into().unwrap();
        let _: Dsn = (&"taos://:password@".parse::<Dsn>().unwrap().to_string())
            .try_into()
            .unwrap();
    }

    #[test]
    fn test_methods() {
        let mut dsn: Dsn = "taos://localhost:6030/test?debugFlag=135".parse().unwrap();

        let flag = dsn.get("debugFlag").unwrap();
        assert_eq!(flag, "135");

        dsn.set("configDir", "/tmp/taos");
        assert_eq!(dsn.get("configDir").unwrap(), "/tmp/taos");
        let config = dsn.remove("configDir").unwrap();
        assert_eq!(config, "/tmp/taos");

        let params = dsn.drain_params();
        assert!(dsn.params.is_empty());
        assert!(params.contains_key("debugFlag"));
        assert!(params.len() == 1);
    }

    #[test]
    fn host_port_mix() {
        let s = "taos://localhost";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                addresses: vec![Address {
                    host: Some("localhost".to_string()),
                    ..Default::default()
                }],
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);

        let s = "taos://root@:6030";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                username: Some("root".to_string()),
                addresses: vec![Address {
                    port: Some(6030),
                    ..Default::default()
                }],
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);

        let s = "taos://root@localhost:6030";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                username: Some("root".to_string()),
                addresses: vec![Address {
                    host: Some("localhost".to_string()),
                    port: Some(6030),
                    ..Default::default()
                }],
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);

        let s = "taos://root@localhost:1234port";
        let e = Dsn::from_str(s).expect_err("port error");
        assert_eq!(
            e.to_string(),
            "invalid addresses: localhost:1234port, error: format error, use host:port syntax"
        );

        let s = "taos://root@localhost:";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                username: Some("root".to_string()),
                addresses: vec![Address {
                    host: Some("localhost".to_string()),
                    port: None,
                    ..Default::default()
                }],
                ..Default::default()
            }
        );
    }

    #[test]
    fn db_only() {
        let s = "taos:///db1";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                subject: Some("db1".to_string()),
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);

        let s = "taos:///db1";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                subject: Some("db1".to_string()),
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);
    }

    #[test]
    fn params() {
        let s = r#"taos://?abc=abc"#;
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                params: (BTreeMap::from_iter(vec![("abc".to_string(), "abc".to_string())])),
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);

        let s = r#"taos://root@localhost?abc=abc"#;
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                username: Some("root".to_string()),
                addresses: vec![Address::from_host("localhost")],
                params: (BTreeMap::from_iter(vec![("abc".to_string(), "abc".to_string())])),
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);

        let s = r#"taos://root@localhost?a%20b"#;
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                username: Some("root".to_string()),
                addresses: vec![Address::from_host("localhost")],
                params: (BTreeMap::from_iter(vec![("a b".to_string(), String::new())])),
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), "taos://root@localhost?a b=");
    }

    #[test]
    fn param_special_chars() {
        let p = "!@#$%^&*()";
        let e = urlencoding::encode(p);
        dbg!(&e);

        let dsn = Dsn::from_str(&format!("taos://root:{e}@localhost:6030?code1={e}")).unwrap();
        dbg!(&dsn);
        assert_eq!(dsn.password.as_deref().unwrap(), p);
        assert_eq!(dsn.get("code1").unwrap(), p);
        assert_eq!(
            dsn.to_string(),
            format!("taos://root:{e}@localhost:6030?code1={e}")
        );
    }

    #[test]
    fn param_special_chars_all() {
        let u = "a";
        let p = "!@#$%^&*()";
        let e = urlencoding::encode(p);
        dbg!(&e);

        let dsn = Dsn::from_str(&format!("taos://{u}:{p}@localhost:6030?{e}={e}")).unwrap();
        dbg!(&dsn);
        let dsn2 = Dsn::from_str(&format!("taos://{u}:{e}@localhost:6030?{e}={e}")).unwrap();
        assert_eq!(dsn, dsn2);
        assert_eq!(dsn.password.as_deref().unwrap(), p);
        assert_eq!(dsn.get(p).unwrap(), p);
        assert_eq!(
            dsn.to_string(),
            format!("taos://{u}:{e}@localhost:6030?{e}={e}")
        );
    }

    #[test]
    fn test_address() {
        let addr = Address::from_str("").unwrap();
        assert!(addr.is_empty());
        assert_eq!(addr.to_string(), "");
        let addr = Address::from_str("192.168.1.32").unwrap();
        assert!(!addr.is_empty());
        assert_eq!(addr.host.expect("host set").as_str(), "192.168.1.32");

        let addr = Address::from_str("192.168.1.32:0").unwrap();
        assert!(!addr.is_empty());
        assert_eq!(addr.host.expect("host set").as_str(), "192.168.1.32");
        assert_eq!(addr.port.expect("port set"), 0);

        let addr = Address::from_str("/path/to/file%20name").unwrap();
        assert_eq!(addr.path.as_ref().expect("path set"), "/path/to/file name");
        assert!(addr.host.is_none());
        assert!(addr.port.is_none());
        assert!(!addr.is_empty());
    }

    #[test]
    #[should_panic]
    fn test_address_panic() {
        let addr = Address {
            host: Some("localhost".to_string()),
            port: Some(6030),
            path: Some("/path/to/file".to_string()),
        };
        addr.to_string();
    }

    #[test]
    fn test_value_is_true() {
        for s in ["", "1", "true", "t", "yes", "y", "on", "enable", "enabled"] {
            assert_eq!(value_is_true(s), true);
        }
        for s in [
            "0",
            "false",
            "f",
            "no",
            "n",
            "disable",
            "disabled",
            "any-other-str",
        ] {
            assert_eq!(value_is_true(s), false);
        }
    }

    #[test]
    fn url_single_addr_special_chars() {
        let s = "taos://root:!@#$%^&*()-_+=[]{}:;><?|~,@localhost:6030";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(dsn.password.unwrap(), "!@#$%^&*()-_+=[]{}:;><?|~,");
        let s = "taos://root:Ab1!#$%^&*()-_+=[]{}:;><?|~,@localhost:6030";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(dsn.password.unwrap(), "Ab1!#$%^&*()-_+=[]{}:;><?|~,");
        let s = "taos://root:Ab1@#$%^&*()_+@localhost:6030/test?mode=all";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(dsn.password.unwrap(), "Ab1@#$%^&*()_+");
    }
    #[test]
    fn at_question_position_mix() {
        let s =
            "taos:/!@#$%^&*()-_+=[]{}:;><|~,?params=./@abc.txt&b=!@#$%^*()-_+=[]{}:;><中文汉字£¢§®";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(dsn.path.unwrap(), "/!@#$%^&*()-_+=[]{}:;><|~,");
        assert_eq!(dsn.params.get("params").unwrap(), "./@abc.txt");
        assert_eq!(
            dsn.params.get("b").unwrap(),
            "!@#$%^*()-_+=[]{}:;><中文汉字£¢§®"
        );
    }
}
