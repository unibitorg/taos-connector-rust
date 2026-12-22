use super::*;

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
fn protocol() {
    let s = "taos://root@tcp(host1:6030,host2:6031)/db1";
    let dsn = Dsn::from_str(s).unwrap();
    assert_eq!(
        dsn,
        Dsn {
            driver: "taos".to_string(),
            username: Some("root".to_string()),
            subject: Some("db1".to_string()),
            protocol: Some("tcp".to_string()),
            addresses: vec![Address::new("host1", 6030), Address::new("host2", 6031)],
            ..Default::default()
        }
    );
    assert_eq!(dsn.to_string(), "taos+tcp://root@host1:6030,host2:6031/db1");

    let s = "taos+tcp://root@host1:6030,host2:6031/db1";
    let dsn = Dsn::from_str(s).unwrap();
    assert_eq!(
        dsn,
        Dsn {
            driver: "taos".to_string(),
            username: Some("root".to_string()),
            subject: Some("db1".to_string()),
            protocol: Some("tcp".to_string()),
            addresses: vec![Address::new("host1", 6030), Address::new("host2", 6031)],
            ..Default::default()
        }
    );
    assert_eq!(dsn.to_string(), "taos+tcp://root@host1:6030,host2:6031/db1");
}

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
}

#[test]
fn parse_taos_tmq() {
    let s = "taos://root:taosdata@localhost/aa23d04011eca42cf7d8c1dd05a37985?topics=aa23d04011eca42cf7d8c1dd05a37985&group.id=tg2";
    let _ = Dsn::from_str(s).unwrap();
}

#[test]
fn tmq_ws_driver() {
    let dsn = Dsn::from_str("tmq+ws:///abc1?group.id=abc3&timeout=50ms").unwrap();
    assert_eq!(dsn.driver, "tmq");
    assert_eq!(dsn.to_string(), "tmq+ws:///abc1?group.id=abc3&timeout=50ms");
}

#[test]
fn tmq_offset() {
    let dsn = Dsn::from_str("tmq+ws:///abc1?offset=10:20,11:40").unwrap();
    let offset = dsn.get("offset").unwrap();
    dbg!(&dsn);
    dbg!(&offset);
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
    let p = "!@#$%^&*()";
    let e = urlencoding::encode(p);
    dbg!(&e);

    let dsn = Dsn::from_str(&format!("taos://{e}:{e}@localhost:6030?{e}={e}")).unwrap();
    dbg!(&dsn);
    assert_eq!(dsn.password.as_deref().unwrap(), p);
    assert_eq!(dsn.get(p).unwrap(), p);
    assert_eq!(
        dsn.to_string(),
        format!("taos://{e}:{e}@localhost:6030?{e}={e}")
    );
}
#[test]
fn unix_path_with_glob() {
    let dsn = Dsn::from_str(&format!("csv:./**.csv?param=1")).unwrap();
    dbg!(&dsn);
    assert!(dsn.path.is_some());
    assert_eq!(dsn.get("param").unwrap(), "1");

    let dsn = Dsn::from_str(&format!("csv:./**.csv?param=1")).unwrap();
    dbg!(&dsn);
    assert!(dsn.path.is_some());
    assert_eq!(dsn.get("param").unwrap(), "1");

    let dsn = Dsn::from_str(&format!("csv:.\\**.csv?param=1")).unwrap();
    dbg!(&dsn);
    assert!(dsn.path.is_some());
    assert_eq!(dsn.get("param").unwrap(), "1");
}

#[test]
fn unix_path_with_space() {
    let dsn = Dsn::from_str(&format!("csv:./a b.csv?param=1")).unwrap();
    dbg!(&dsn);
    assert_eq!(dsn.path.unwrap(), "./a b.csv");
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
