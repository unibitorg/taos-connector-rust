use crate::constants::{DSN_V2, DSN_V3};

use super::*;

use taos_query::common::SchemalessPrecision;
use taos_query::common::SchemalessProtocol;
use taos_query::common::SmlDataBuilder;

#[test]
fn show_databases() -> RawResult<()> {
    use taos_query::prelude::sync::*;
    let builder = TaosBuilder::from_dsn(DSN_V3)?;
    let taos = builder.build()?;
    let mut set = taos.query("show databases")?;

    for raw in &mut set.blocks() {
        let raw = raw?;
        for (col, view) in raw.columns().enumerate() {
            for (row, value) in view.iter().enumerate().take(10) {
                println!("Value at (row: {}, col: {}) is: {}", row, col, value);
            }
        }

        for (row, view) in raw.rows().enumerate().take(10) {
            for (col, value) in view.enumerate() {
                println!("Value at (row: {}, col: {}) is: {:?}", row, col, value);
            }
        }
    }

    println!("summary: {:?}", set.summary());

    Ok(())
}
#[test]
fn long_query() -> RawResult<()> {
    use taos_query::prelude::sync::*;
    let builder = TaosBuilder::from_dsn(DSN_V3)?;
    let taos = builder.build()?;
    let mut set = taos.query("show databases")?;

    for raw in &mut set.blocks() {
        let raw = raw?;
        for (col, view) in raw.columns().enumerate() {
            for (row, value) in view.iter().enumerate().take(10) {
                println!("Value at (row: {}, col: {}) is: {}", row, col, value);
            }
        }

        for (row, view) in raw.rows().enumerate().take(10) {
            for (col, value) in view.enumerate() {
                println!("Value at (row: {}, col: {}) is: {:?}", row, col, value);
            }
        }
    }

    println!("summary: {:?}", set.summary());

    Ok(())
}

#[tokio::test]
#[ignore]
async fn builder_retry_once() -> RawResult<()> {
    use taos_query::prelude::*;

    let builder = TaosBuilder::from_dsn("taos://localhost:6041?maxRetries=1")?;
    assert!(builder.ready().await);

    let res = builder.build().await;
    assert!(res.is_err());

    Ok(())
}

#[tokio::test]
#[ignore]
async fn builder_retry_default() -> RawResult<()> {
    use taos_query::prelude::*;

    let builder = TaosBuilder::from_dsn("taos://localhost:6041")?;
    assert!(builder.ready().await);

    let res = builder.build().await;
    assert!(res.is_err());

    Ok(())
}

#[tokio::test]
async fn long_query_async() -> RawResult<()> {
    use taos_query::prelude::*;
    let builder = TaosBuilder::from_dsn(DSN_V3)?;
    let taos = builder.build().await?;
    let mut set = taos.query("show databases").await?;

    set.blocks()
        .try_for_each_concurrent(10, |block| async move {
            println!("{}", block.pretty_format());
            Ok(())
        })
        .await?;
    println!("summary: {:?}", set.summary());

    let mut set = taos.query("show databases").await?;

    set.rows()
        .try_for_each_concurrent(10, |row| async move {
            println!(
                "{}",
                row.map(|(_, value)| value.to_string().unwrap()).join(",")
            );
            Ok(())
        })
        .await?;

    println!("summary: {:?}", set.summary());

    Ok(())
}
#[tokio::test]
async fn show_databases_async() -> RawResult<()> {
    use taos_query::prelude::*;

    std::env::set_var("RUST_LOG", "debug");
    // let _ = pretty_env_logger::try_init();
    let builder = TaosBuilder::from_dsn(DSN_V3)?;
    let taos = builder.build().await?;
    let mut set = taos.query("show databases").await?;

    let mut rows = set.rows();
    let mut nrows = 0;
    while let Some(row) = rows.try_next().await? {
        for (col, (name, value)) in row.enumerate() {
            println!("[{}, {}] (named `{:>4}`): {}", nrows, col, name, value);
        }
        nrows += 1;
    }

    println!("summary: {:?}", set.summary());

    Ok(())
}
#[tokio::test]
async fn error_async() -> RawResult<()> {
    use taos_query::prelude::*;

    std::env::set_var("RUST_LOG", "debug");
    // let _ = pretty_env_logger::try_init();
    let builder = TaosBuilder::from_dsn("taos:///")?;
    let taos = builder.build().await?;
    let err = taos
        .exec("create table test.`abc.` (ts timestamp, val int)")
        .await
        .unwrap_err();
    // dbg!(err);
    println!("{:?}", err);
    assert!(err.code() == 0x2617);
    let err_str = err.to_string();
    assert!(err_str.contains("0x2617"));
    assert!(err_str.contains("The table name cannot contain '.'"));
    Ok(())
}
#[tokio::test]
async fn error_fetch_async() -> RawResult<()> {
    use taos_query::prelude::*;

    std::env::set_var("RUST_LOG", "debug");
    // let _ = pretty_env_logger::try_init();
    let builder = TaosBuilder::from_dsn("taos:///")?;
    let taos = builder.build().await?;
    let err = taos
        .query("select * from testxxxx.meters")
        .await
        .unwrap_err();

    tracing::trace!("{:?}", err);

    assert!(err.code() == 0x2662);
    let err_str = err.to_string();
    assert!(err_str.contains("0x2662"));
    assert!(err_str.contains("Database not exist"));

    Ok(())
}
#[tokio::test]
async fn error_sync() -> RawResult<()> {
    use taos_query::prelude::sync::*;

    std::env::set_var("RUST_LOG", "debug");
    // let _ = pretty_env_logger::try_init();
    let builder = TaosBuilder::from_dsn("taos:///")?;
    let taos = builder.build()?;
    let err = taos
        .exec("create table test.`abc.` (ts timestamp, val int)")
        .unwrap_err();
    // dbg!(err);
    assert!(err.code() == 0x2617);
    let err_str = err.to_string();
    assert!(err_str.contains("0x2617"));
    assert!(err_str.contains("The table name cannot contain '.'"));
    println!("{:?}", err);
    Ok(())
}

#[test]
fn show_databases_v2() -> RawResult<()> {
    use taos_query::prelude::sync::*;
    let builder = TaosBuilder::from_dsn(crate::constants::DSN_V2)?;
    let taos = builder.build()?;
    let mut set = taos.query("show databases")?;

    for raw in &mut set.blocks() {
        let raw = raw?;
        for (col, view) in raw.columns().enumerate() {
            for (row, value) in view.iter().enumerate().take(10) {
                println!("Value at (row: {}, col: {}) is: {}", row, col, value);
            }
        }

        for (row, view) in raw.rows().enumerate().take(10) {
            for (col, value) in view.enumerate() {
                println!("Value at (row: {}, col: {}) is: {:?}", row, col, value);
            }
        }
    }

    println!("summary: {:?}", set.summary());

    Ok(())
}

#[tokio::test]
async fn show_databases_async_v2() -> RawResult<()> {
    use taos_query::prelude::*;
    let builder = TaosBuilder::from_dsn(DSN_V2)?;
    let taos = builder.build().await?;
    let mut set = taos.query("show databases").await?;

    let mut rows = set.rows();
    let mut nrows = 0;
    while let Some(row) = rows.try_next().await? {
        for (col, (name, value)) in row.enumerate() {
            println!("[{}, {}] (named `{:>4}`): {}", nrows, col, name, value);
        }
        nrows += 1;
    }

    println!("summary: {:?}", set.summary());
    Ok(())
}

#[test]
fn test_put_line() -> anyhow::Result<()> {
    // std::env::set_var("RUST_LOG", "taos=trace");
    std::env::set_var("RUST_LOG", "taos=debug");
    // let _ = pretty_env_logger::try_init();
    use taos_query::prelude::sync::*;

    let dsn = std::env::var("TEST_DSN").unwrap_or("taos://localhost:6030".to_string());
    tracing::debug!("dsn: {:?}", &dsn);

    let client = TaosBuilder::from_dsn(dsn)?.build()?;

    let db = "test_schemaless_optin";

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
        .ttl(1000)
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
fn test_put_telnet() -> anyhow::Result<()> {
    // std::env::set_var("RUST_LOG", "taos=trace");
    std::env::set_var("RUST_LOG", "taos=debug");
    // pretty_env_logger::init();
    use taos_query::prelude::sync::*;

    let dsn = std::env::var("TEST_DSN").unwrap_or("taos://localhost:6030".to_string());
    tracing::debug!("dsn: {:?}", &dsn);

    let client = TaosBuilder::from_dsn(dsn)?.build()?;

    let db = "test_schemaless_telnet_optin";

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
fn test_put_json() -> anyhow::Result<()> {
    // std::env::set_var("RUST_LOG", "taos=trace");
    std::env::set_var("RUST_LOG", "taos=debug");
    // pretty_env_logger::init();
    use taos_query::prelude::sync::*;

    let dsn = std::env::var("TEST_DSN").unwrap_or("taos://localhost:6030".to_string());
    tracing::debug!("dsn: {:?}", &dsn);

    let client = TaosBuilder::from_dsn(dsn)?.build()?;

    let db = "test_schemaless_json_optin";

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
fn test_error_details() -> anyhow::Result<()> {
    // std::env::set_var("RUST_LOG", "taos=trace");
    std::env::set_var("RUST_LOG", "taos=debug");
    // pretty_env_logger::init();
    use taos_query::prelude::sync::*;

    let dsn = std::env::var("TEST_DSN").unwrap_or("taos://localhost:6030".to_string());
    tracing::debug!("dsn: {:?}", &dsn);

    let client = TaosBuilder::from_dsn(dsn)?.build()?;

    let db = "test_tmq_err_details";

    client.exec(format!("drop database if exists {db}"))?;

    client.exec(format!("create database if not exists {db}"))?;

    // should specify database before insert
    client.exec(format!("use {db}"))?;

    client.exec("create table t1 (ts timestamp, val int)")?;

    let views = vec![
        ColumnView::from_millis_timestamp(vec![164000000000]),
        ColumnView::from_bools(vec![true]),
    ];
    let mut block = RawBlock::from_views(&views, Precision::Millisecond);
    block.with_table_name("t1");

    let err = client.write_raw_block(&block).unwrap_err();
    dbg!(&err);

    Ok(())
}
