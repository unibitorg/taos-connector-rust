mod cases {
    use super::super::*;

    #[test]
    fn username_with_password() {
        let s = "taos://";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);

        let s = "taos:///";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), "taos://");

        let s = "taos://root@";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                username: Some("root".to_string()),
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);

        let s = "taos://root:taosdata@";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                username: Some("root".to_string()),
                password: Some("taosdata".to_string()),
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);
    }

    #[test]
    fn username_with_host() {
        let s = "taos://root@localhost";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                username: Some("root".to_string()),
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
                addresses: vec![Address::new("localhost", 6030)],
                ..Default::default()
            }
        );

        let s = "taos://root:taosdata@localhost:6030";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                username: Some("root".to_string()),
                password: Some("taosdata".to_string()),
                addresses: vec![Address::new("localhost", 6030)],
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);
    }

    #[test]
    fn username_with_multi_addresses() {
        let s = "taos://root@host1:6030,,,,/db1";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                username: Some("root".to_string()),
                subject: Some("db1".to_string()),
                addresses: vec![Address::new("host1", 6030)],
                ..Default::default()
            }
        );

        let s = "taos://root@host1.domain:6030,host2.domain:6031";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                username: Some("root".to_string()),
                addresses: vec![
                    Address::new("host1.domain", 6030),
                    Address::new("host2.domain", 6031)
                ],
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);

        let s = "taos://root:taosdata@host1:6030,host2:6031";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                username: Some("root".to_string()),
                password: Some("taosdata".to_string()),
                addresses: vec![Address::new("host1", 6030), Address::new("host2", 6031)],
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);
    }

    #[test]
    fn username_with_multi_addresses_database() {
        let s = "taos://root@host1:6030,host2:6031/db1";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                username: Some("root".to_string()),
                subject: Some("db1".to_string()),
                addresses: vec![Address::new("host1", 6030), Address::new("host2", 6031)],
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);

        let s = "taos://root:taosdata@host1:6030,host2:6031/db1";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                username: Some("root".to_string()),
                password: Some("taosdata".to_string()),
                subject: Some("db1".to_string()),
                addresses: vec![Address::new("host1", 6030), Address::new("host2", 6031)],
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), s);
    }

    #[test]
    fn password_special_chars() {
        let p = "!@#$%^&*()";
        let e = urlencoding::encode(p);
        dbg!(&e);

        let dsn = Dsn::from_str(&format!("taos://root:{e}@localhost:6030/")).unwrap();
        dbg!(&dsn);
        assert_eq!(dsn.password.as_deref().unwrap(), p);
        assert_eq!(dsn.to_string(), format!("taos://root:{e}@localhost:6030"));
    }
}
