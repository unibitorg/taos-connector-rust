use std::str::FromStr;

use taos_query::common::SchemalessPrecision;
use taos_query::common::SchemalessProtocol;
use taos_query::common::SmlDataBuilder;
use taos_query::{common::Timestamp, RawResult, TBuilder};

use super::TaosBuilder;

#[test]
fn builder() {
    let builder = TaosBuilder::from_dsn("taos://").unwrap();
    assert!(builder.ready());

    let mut conn = builder.build().unwrap();
    assert!(builder.ping(&mut conn).is_ok());
}

#[test]
fn test_server_version() -> RawResult<()> {
    use taos_query::prelude::sync::*;
    let dsn = std::env::var("TEST_DSN").unwrap_or("taos://localhost:6030".to_string());
    let dsn = Dsn::from_str(&dsn)?;
    let builder = TaosBuilder::from_dsn(dsn).unwrap();
    assert!(builder.ready());

    let mut conn = builder.build().unwrap();
    assert!(builder.ping(&mut conn).is_ok());

    println!("server version: {:?}", builder.server_version()?);
    assert!(builder.server_version().is_ok());

    Ok(())
}

#[test]
fn test_server_is_enterprise_edition() -> RawResult<()> {
    use taos_query::prelude::sync::*;
    let dsn = std::env::var("TEST_DSN").unwrap_or("taos://localhost:6030".to_string());
    let dsn = Dsn::from_str(&dsn)?;
    let builder = TaosBuilder::from_dsn(dsn).unwrap();
    assert!(builder.ready());

    let mut conn = builder.build().unwrap();
    assert!(builder.ping(&mut conn).is_ok());

    println!(
        "is enterprise edition: {:?}",
        builder.is_enterprise_edition()
    );

    Ok(())
}

#[test]
fn test_get_edition() -> RawResult<()> {
    use taos_query::prelude::sync::*;
    let dsn = std::env::var("TEST_DSN").unwrap_or("taos://localhost:6030".to_string());
    let dsn = Dsn::from_str(&dsn)?;
    let builder = TaosBuilder::from_dsn(dsn).unwrap();
    assert!(builder.ready());

    let mut conn = builder.build().unwrap();
    assert!(builder.ping(&mut conn).is_ok());

    println!("get enterprise edition: {:?}", builder.get_edition());

    Ok(())
}

#[test]
fn test_get_edition_ws() -> RawResult<()> {
    use taos_query::prelude::sync::*;
    let dsn = std::env::var("TEST_DSN").unwrap_or("http://localhost:6041".to_string());
    let dsn = Dsn::from_str(&dsn)?;
    let builder = TaosBuilder::from_dsn(dsn).unwrap();
    assert!(builder.ready());

    let mut conn = builder.build().unwrap();
    assert!(builder.ping(&mut conn).is_ok());

    println!("get enterprise edition: {:?}", builder.get_edition());

    Ok(())
}

#[test]
#[ignore]
fn test_get_edition_cloud() -> RawResult<()> {
    use taos_query::prelude::sync::*;
    let dsn = std::env::var("TEST_CLOUD_DSN").unwrap_or("http://localhost:6041".to_string());
    let dsn = Dsn::from_str(&dsn)?;
    let builder = TaosBuilder::from_dsn(dsn).unwrap();
    assert!(builder.ready());

    let mut conn = builder.build().unwrap();
    assert!(builder.ping(&mut conn).is_ok());

    println!("get enterprise edition: {:?}", builder.get_edition());

    Ok(())
}

#[test]
fn test_assert_enterprise_edition() -> RawResult<()> {
    use taos_query::prelude::sync::*;
    let dsn = std::env::var("TEST_DSN").unwrap_or("taos://localhost:6030".to_string());
    let dsn = Dsn::from_str(&dsn)?;
    let builder = TaosBuilder::from_dsn(dsn).unwrap();
    assert!(builder.ready());

    let mut conn = builder.build().unwrap();
    assert!(builder.ping(&mut conn).is_ok());

    let res = builder.assert_enterprise_edition();
    println!("assert enterprise edition: {:?}", res);

    Ok(())
}

#[test]
fn test_assert_enterprise_edition_ws() -> RawResult<()> {
    use taos_query::prelude::sync::*;
    let dsn = std::env::var("TEST_DSN").unwrap_or("http://localhost:6041".to_string());
    let dsn = Dsn::from_str(&dsn)?;
    let builder = TaosBuilder::from_dsn(dsn).unwrap();
    assert!(builder.ready());

    let mut conn = builder.build().unwrap();
    assert!(builder.ping(&mut conn).is_ok());

    let res = builder.assert_enterprise_edition();
    println!("assert enterprise edition: {:?}", res);

    Ok(())
}

#[test]
#[ignore]
fn test_assert_enterprise_edition_cloud() -> RawResult<()> {
    use taos_query::prelude::sync::*;
    let dsn = std::env::var("TEST_CLOUD_DSN").unwrap_or("http://localhost:6041".to_string());
    let dsn = Dsn::from_str(&dsn)?;
    let builder = TaosBuilder::from_dsn(dsn).unwrap();
    assert!(builder.ready());

    let mut conn = builder.build().unwrap();
    assert!(builder.ping(&mut conn).is_ok());

    let res = builder.assert_enterprise_edition();
    println!("assert enterprise edition: {:?}", res);

    Ok(())
}

#[test]
fn test_server_version_ws() -> RawResult<()> {
    use taos_query::prelude::sync::*;
    let dsn = std::env::var("TEST_WS_DSN").unwrap_or("taosws://localhost:6041".to_string());
    let dsn = Dsn::from_str(&dsn)?;
    let builder = TaosBuilder::from_dsn(dsn).unwrap();
    assert!(builder.ready());

    let mut conn = builder.build().unwrap();
    assert!(builder.ping(&mut conn).is_ok());

    println!("server version: {:?}", builder.server_version()?);
    assert!(builder.server_version().is_ok());

    Ok(())
}

#[test]
fn test_server_is_enterprise_edition_ws() -> RawResult<()> {
    use taos_query::prelude::sync::*;
    let dsn = std::env::var("TEST_WS_DSN").unwrap_or("taosws://localhost:6041".to_string());
    let dsn = Dsn::from_str(&dsn)?;
    let builder = TaosBuilder::from_dsn(dsn).unwrap();
    assert!(builder.ready());

    let mut conn = builder.build().unwrap();
    assert!(builder.ping(&mut conn).is_ok());

    println!(
        "is enterprise edition: {:?}",
        builder.is_enterprise_edition()
    );

    Ok(())
}

#[test]
fn sync_json_test_native() -> RawResult<()> {
    let dsn = std::env::var("TEST_DSN").unwrap_or("taos://".to_string());
    sync_json_test(&dsn, "taos")
}

#[cfg(feature = "ws")]
#[test]
fn sync_json_test_ws() -> RawResult<()> {
    sync_json_test("ws://", "ws")
}

#[cfg(feature = "ws")]
#[test]
fn sync_json_test_taosws() -> RawResult<()> {
    sync_json_test("taosws://", "taosws")
}

#[test]
fn null_test() -> RawResult<()> {
    use taos_query::prelude::sync::*;
    let dsn = std::env::var("TEST_DSN").unwrap_or("taos://localhost:6030".to_string());
    let dsn = Dsn::from_str(&dsn)?;
    let taos = TaosBuilder::from_dsn(&dsn)?.build()?;
    taos.exec_many(["drop database if exists db", "create database db", "use db"])?;

    taos.exec("create table st(ts timestamp, c1 TINYINT UNSIGNED) tags(utntag TINYINT UNSIGNED)")?;
    taos.exec("create table t1 using st tags(0)")?;
    taos.exec("insert into t1 values(1640000000000, 0)")?;
    taos.exec("create table t2 using st tags(254)")?;
    taos.exec("insert into t2 values(1640000000000, 254)")?;
    taos.exec("create table t3 using st tags(NULL)")?;
    taos.exec("insert into t3 values(1640000000000, NULL)")?;

    let mut rs = taos.query("select * from st where utntag is null")?;
    for row in rs.rows() {
        let row = row?;
        let values = row.into_values();
        assert_eq!(values[1], Value::Null(Ty::UTinyInt));
        assert_eq!(values[2], Value::Null(Ty::UTinyInt));
    }
    Ok(())
}

#[test]
fn query_with_req_id_ws() -> RawResult<()> {
    use taos_query::prelude::sync::*;
    let dsn = std::env::var("TEST_WS_DSN").unwrap_or("taosws://localhost:6041".to_string());
    let dsn = Dsn::from_str(&dsn)?;
    let taos = TaosBuilder::from_dsn(&dsn)?.build()?;
    let db = "test_reqid_ws";
    taos.exec_many([
        format!("drop database if exists {db}"),
        format!("create database {db}"),
        format!("use {db}"),
    ])?;

    taos.exec("create table st(ts timestamp, c1 TINYINT UNSIGNED) tags(utntag TINYINT UNSIGNED)")?;
    taos.exec("create table t1 using st tags(0)")?;
    taos.exec("insert into t1 values(1640000000000, 0)")?;
    taos.exec("create table t2 using st tags(254)")?;
    taos.exec("insert into t2 values(1640000000000, 254)")?;
    taos.exec("create table t3 using st tags(NULL)")?;
    taos.exec("insert into t3 values(1640000000000, NULL)")?;

    let mut rs = taos.query_with_req_id("select * from st where utntag is null", 123)?;
    for row in rs.rows() {
        let row = row?;
        let values = row.into_values();
        assert_eq!(values[1], Value::Null(Ty::UTinyInt));
        assert_eq!(values[2], Value::Null(Ty::UTinyInt));
    }
    taos.exec(format!("drop database {db}"))?;
    Ok(())
}

#[test]
fn query_with_req_id_native() -> RawResult<()> {
    use taos_query::prelude::sync::*;
    let dsn = std::env::var("TEST_DSN").unwrap_or("taos://localhost:6030".to_string());
    let dsn = Dsn::from_str(&dsn)?;
    let taos = TaosBuilder::from_dsn(&dsn)?.build()?;
    let db = "test_reqid_native";
    taos.exec_many([
        format!("drop database if exists {db}"),
        format!("create database {db}"),
        format!("use {db}"),
    ])?;

    taos.exec("create table st(ts timestamp, c1 TINYINT UNSIGNED) tags(utntag TINYINT UNSIGNED)")?;
    taos.exec("create table t1 using st tags(0)")?;
    taos.exec("insert into t1 values(1640000000000, 0)")?;
    taos.exec("create table t2 using st tags(254)")?;
    taos.exec("insert into t2 values(1640000000000, 199)")?;
    taos.exec("create table t3 using st tags(NULL)")?;
    taos.exec("insert into t3 values(1640000000000, NULL)")?;

    let mut rs = taos.query_with_req_id("select * from st where utntag is null", 123)?;
    for row in rs.rows() {
        let row = row?;
        let values = row.into_values();
        assert_eq!(values[1], Value::Null(Ty::UTinyInt));
        assert_eq!(values[2], Value::Null(Ty::UTinyInt));
    }
    taos.exec(format!("drop database {db}"))?;
    Ok(())
}

fn sync_json_test(dsn: &str, db: &str) -> RawResult<()> {
    use taos_query::prelude::sync::*;

    std::env::set_var("RUST_LOG", "debug");
    // pretty_env_logger::init();
    let client = TaosBuilder::from_dsn(dsn)?.build()?;
    assert_eq!(client.exec(format!("drop database if exists {db}"))?, 0);
    assert_eq!(client.exec(format!("create database {db} keep 36500"))?, 0);
    assert_eq!(
        client.exec(
            format!("create table {db}.stb1(ts timestamp,\
                    b1 bool, c8i1 tinyint, c16i1 smallint, c32i1 int, c64i1 bigint,\
                    c8u1 tinyint unsigned, c16u1 smallint unsigned, c32u1 int unsigned, c64u1 bigint unsigned,\
                    cb1 binary(100), cn1 nchar(10),

                    b2 bool, c8i2 tinyint, c16i2 smallint, c32i2 int, c64i2 bigint,\
                    c8u2 tinyint unsigned, c16u2 smallint unsigned, c32u2 int unsigned, c64u2 bigint unsigned,\
                    cb2 binary(10), cn2 nchar(16)) tags (jt json)")
            )?,
            0
        );
    assert_eq!(
        client.exec(format!(
            r#"insert into {db}.tb1 using {db}.stb1 tags('{{"key":"数据"}}')
                   values(0,    true, -1,  -2,  -3,  -4,   1,   2,   3,   4,   'abc', '涛思',
                                false,-5,  -6,  -7,  -8,   5,   6,   7,   8,   'def', '数据')
                         (65535,NULL, NULL,NULL,NULL,NULL, NULL,NULL,NULL,NULL, NULL,  NULL,
                                NULL, NULL,NULL,NULL,NULL, NULL,NULL,NULL,NULL, NULL,  NULL)"#
        ))?,
        2
    );
    assert_eq!(
        client.exec(format!(
            r#"insert into {db}.tb2 using {db}.stb1 tags(NULL)
                   values(1,    true, -1,  -2,  -3,  -4,   1,   2,   3,   4,   'abc', '涛思',
                                false,-5,  -6,  -7,  -8,   5,   6,   7,   8,   'def', '数据')
                         (65536,NULL, NULL,NULL,NULL,NULL, NULL,NULL,NULL,NULL, NULL,  NULL,
                                NULL, NULL,NULL,NULL,NULL, NULL,NULL,NULL,NULL, NULL,  NULL)"#
        ))?,
        2
    );

    // let mut rs = client.s_query("select * from wsabc.tb1").unwrap().unwrap();
    let mut rs = client.query(format!("select * from {db}.tb1 order by ts limit 1"))?;

    #[derive(Debug, serde::Deserialize, PartialEq, Eq)]
    #[allow(dead_code)]
    struct A {
        ts: String,
        b1: bool,
        c8i1: i8,
        c16i1: i16,
        c32i1: i32,
        c64i1: i64,
        c8u1: u8,
        c16u1: u16,
        c32u1: u32,
        c64u1: u64,

        c8i2: i8,
        c16i2: i16,
        c32i2: i32,
        c64i2: i64,
        c8u2: u8,
        c16u2: u16,
        c32u2: u32,
        c64u2: u64,

        cb1: String,
        cb2: String,
        cn1: String,
        cn2: String,
    }

    let values: Vec<A> = rs.deserialize::<A>().try_collect()?;

    dbg!(&values);

    assert_eq!(
        values[0],
        A {
            ts: format!(
                "{}",
                Value::Timestamp(Timestamp::new(0, Precision::Millisecond))
            ),
            b1: true,
            c8i1: -1,
            c16i1: -2,
            c32i1: -3,
            c64i1: -4,
            c8u1: 1,
            c16u1: 2,
            c32u1: 3,
            c64u1: 4,
            c8i2: -5,
            c16i2: -6,
            c32i2: -7,
            c64i2: -8,
            c8u2: 5,
            c16u2: 6,
            c32u2: 7,
            c64u2: 8,
            cb1: "abc".to_string(),
            cb2: "def".to_string(),
            cn1: "涛思".to_string(),
            cn2: "数据".to_string(),
        }
    );

    assert_eq!(client.exec(format!("drop database {db}"))?, 0);
    Ok(())
}

#[test]
fn test_put_line() -> RawResult<()> {
    // std::env::set_var("RUST_LOG", "taos=trace");
    std::env::set_var("RUST_LOG", "taos=debug");
    // pretty_env_logger::init();
    use taos_query::prelude::sync::*;

    let dsn = std::env::var("TEST_DSN").unwrap_or("taos://localhost:6030".to_string());
    log::debug!("dsn: {:?}", &dsn);

    let client = TaosBuilder::from_dsn(dsn)?.build()?;

    let db = "test_schemaless";

    client.exec(format!("drop database if exists {db}"))?;

    client.exec(format!("create database if not exists {db}"))?;

    // should specify database before insert
    client.exec(format!("use {db}"))?;

    let data = [
        "measurement,host=host1 field1=2i,field2=2.0 1577837300000",
        "measurement,host=host1 field1=2i,field2=2.0 1577837400000",
        "measurement,host=host1 field1=2i,field2=2.0 1577837500000",
        "measurement,host=host1 field1=2i,field2=2.0 1577837600000",
    ]
    .map(String::from)
    .to_vec();

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Line)
        .precision(SchemalessPrecision::Millisecond)
        .data(data.clone())
        .ttl(1000)
        .req_id(100u64)
        .build()?;
    assert_eq!(client.put(&sml_data)?, ());

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Line)
        .precision(SchemalessPrecision::Millisecond)
        .data(data.clone())
        .req_id(101u64)
        .build()?;
    assert_eq!(client.put(&sml_data)?, ());

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Line)
        .precision(SchemalessPrecision::Millisecond)
        .data(data.clone())
        .build()?;
    assert_eq!(client.put(&sml_data)?, ());

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Line)
        .data(data)
        .req_id(103u64)
        .build()?;
    assert_eq!(client.put(&sml_data)?, ());

    client.exec(format!("drop database if exists {db}"))?;

    Ok(())
}

#[test]
fn test_put_telnet() -> RawResult<()> {
    // std::env::set_var("RUST_LOG", "taos=trace");
    std::env::set_var("RUST_LOG", "taos=debug");
    // pretty_env_logger::init();
    use taos_query::prelude::sync::*;

    let dsn = std::env::var("TEST_DSN").unwrap_or("taos://localhost:6030".to_string());
    log::debug!("dsn: {:?}", &dsn);

    let client = TaosBuilder::from_dsn(dsn)?.build()?;

    let db = "test_schemaless_put_telnet";

    client.exec(format!("drop database if exists {db}"))?;

    client.exec(format!("create database if not exists {db}"))?;

    // should specify database before insert
    client.exec(format!("use {db}"))?;

    let data = [
        "meters.current 1648432611249 10.3 location=California.SanFrancisco group=2",
        "meters.current 1648432611250 12.6 location=California.SanFrancisco group=2",
        "meters.current 1648432611249 10.8 location=California.LosAngeles group=3",
        "meters.current 1648432611250 11.3 location=California.LosAngeles group=3",
        "meters.voltage 1648432611249 219 location=California.SanFrancisco group=2",
        "meters.voltage 1648432611250 218 location=California.SanFrancisco group=2",
        "meters.voltage 1648432611249 221 location=California.LosAngeles group=3",
        "meters.voltage 1648432611250 217 location=California.LosAngeles group=3",
    ]
    .map(String::from)
    .to_vec();

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Telnet)
        .precision(SchemalessPrecision::Millisecond)
        .data(data.clone())
        .ttl(1000)
        .req_id(100u64)
        .build()?;
    assert_eq!(client.put(&sml_data)?, ());

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Telnet)
        .precision(SchemalessPrecision::Millisecond)
        .data(data.clone())
        .req_id(101u64)
        .build()?;
    assert_eq!(client.put(&sml_data)?, ());

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Telnet)
        .precision(SchemalessPrecision::Millisecond)
        .data(data.clone())
        .build()?;
    assert_eq!(client.put(&sml_data)?, ());

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Telnet)
        .data(data)
        .req_id(103u64)
        .build()?;
    assert_eq!(client.put(&sml_data)?, ());

    client.exec(format!("drop database if exists {db}"))?;

    Ok(())
}

#[test]
fn test_put_json() -> RawResult<()> {
    // std::env::set_var("RUST_LOG", "taos=trace");
    std::env::set_var("RUST_LOG", "taos=debug");
    // pretty_env_logger::init();
    use taos_query::prelude::sync::*;

    let dsn = std::env::var("TEST_DSN").unwrap_or("taos://localhost:6030".to_string());
    log::debug!("dsn: {:?}", &dsn);

    let client = TaosBuilder::from_dsn(dsn)?.build()?;

    let db = "test_schemaless_put_json";

    client.exec(format!("drop database if exists {db}"))?;

    client.exec(format!("create database if not exists {db}"))?;

    // should specify database before insert
    client.exec(format!("use {db}"))?;

    // SchemalessProtocol::Json
    let data = [
        r#"[{"metric": "meters.current", "timestamp": 1681345954000, "value": 10.3, "tags": {"location": "California.SanFrancisco", "groupid": 2}}, {"metric": "meters.voltage", "timestamp": 1648432611249, "value": 219, "tags": {"location": "California.LosAngeles", "groupid": 1}}, {"metric": "meters.current", "timestamp": 1648432611250, "value": 12.6, "tags": {"location": "California.SanFrancisco", "groupid": 2}}, {"metric": "meters.voltage", "timestamp": 1648432611250, "value": 221, "tags": {"location": "California.LosAngeles", "groupid": 1}}]"#
    ]
    .map(String::from)
    .to_vec();

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Json)
        .precision(SchemalessPrecision::Millisecond)
        .data(data.clone())
        .ttl(1000)
        .req_id(300u64)
        .build()?;
    assert_eq!(client.put(&sml_data)?, ());

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Json)
        .data(data.clone())
        .ttl(1000)
        .req_id(301u64)
        .build()?;
    assert_eq!(client.put(&sml_data)?, ());

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Json)
        .data(data.clone())
        .req_id(302u64)
        .build()?;
    assert_eq!(client.put(&sml_data)?, ());

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Json)
        .data(data.clone())
        .build()?;
    assert_eq!(client.put(&sml_data)?, ());

    client.exec(format!("drop database if exists {db}"))?;

    Ok(())
}

#[test]
fn test_ws_write_raw_block_with_req_id() -> anyhow::Result<()> {
    use crate::TmqBuilder;
    use taos_query::prelude::sync::*;

    std::env::set_var("RUST_LOG", "taos=trace");
    // pretty_env_logger::init();

    let taos = TaosBuilder::from_dsn("http://localhost:6041")?.build()?;
    let db = "test_ws_write_raw_block_req_id";
    taos.query(format!("drop topic if exists {db}"))?;
    taos.query(format!("drop database if exists {db}"))?;
    taos.query(format!("create database {db} keep 36500 vgroups 1"))?;
    taos.query(format!("use {db}"))?;
    taos.query(
        // "create stable if not exists st1(ts timestamp, v int) tags(jt json)"
        "create stable stb1(ts timestamp, v int) tags(jt int, t1 float)",
    )?;
    taos.query(
        // "create stable if not exists st1(ts timestamp, v int) tags(jt json)"
        "insert into tb2 using stb1 tags(2, 2.2) values(now, 0) (now + 1s, 0) tb3 using stb1 tags (3, 3.3) values (now, 3) (now +1s, 3)",
    )?;

    taos.query(format!("create topic {db} with meta as database {db}"))?;

    taos.query(format!("drop database if exists {db}2"))?;
    taos.query(format!("create database {db}2"))?;
    taos.query(format!("use {db}2"))?;

    let builder =
        TmqBuilder::from_dsn("taos://localhost:6030/db?group.id=5&auto.offset.reset=earliest")?;
    let mut consumer = builder.build()?;

    consumer.subscribe([db])?;

    for message in consumer.iter_with_timeout(Timeout::from_secs(1)) {
        let (offset, msg) = message?;
        log::debug!("offset: {:?}", offset);

        match msg {
            MessageSet::Meta(meta) => {
                taos.write_raw_meta(&meta.as_raw_meta()?)?;
                // taos.w
            }
            MessageSet::Data(data) => {
                for raw in data {
                    let raw = raw?;
                    dbg!(raw.table_name().unwrap());
                    let (_nrows, _ncols) = (raw.nrows(), raw.ncols());
                    for col in raw.columns() {
                        for value in col {
                            print!("{}\t", value);
                        }
                    }
                    println!();
                    let req_id = 1002;
                    taos.write_raw_block_with_req_id(&raw, req_id)?;
                }
            }
            MessageSet::MetaData(meta, data) => {
                // meta
                taos.write_raw_meta(&meta.as_raw_meta()?)?;

                // data
                for raw in data {
                    let raw = raw?;
                    log::debug!("raw: {:?}", raw);
                    let (_nrows, _ncols) = (raw.nrows(), raw.ncols());
                    for col in raw.columns() {
                        for value in col {
                            log::debug!("value in col {}\n", value);
                        }
                    }
                    println!();
                    let req_id = 1003;
                    taos.write_raw_block_with_req_id(&raw, req_id)?;
                }
            }
        }

        let _ = consumer.commit(offset);
    }

    consumer.unsubscribe();

    let mut query = taos.query("describe stb1")?;
    for row in query.rows() {
        let raw = row?;
        log::debug!("raw: {:?}", raw);
    }
    let mut query = taos.query("select count(*) from stb1")?;
    for row in query.rows() {
        let raw = row?;
        log::debug!("raw: {:?}", raw);
    }

    taos.query(format!("drop database {db}2"))?;
    taos.query(format!("drop topic {db}")).unwrap();
    taos.query(format!("drop database {db}"))?;
    Ok(())
}
