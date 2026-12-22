use anyhow::Context;
use taos_query::common::SchemalessPrecision;
use taos_query::common::SchemalessProtocol;
use taos_query::common::SmlDataBuilder;
use taos_query::RawResult;

use crate::AsyncQueryable;
use crate::AsyncTBuilder;
use crate::TaosBuilder;

#[tokio::test()]
#[ignore]
async fn test_recycle() -> RawResult<()> {
    std::env::set_var("RUST_LOG", "taos=debug");
    // pretty_env_logger::init();
    let builder = TaosBuilder::from_dsn("taos+ws://localhost:6041/")?;
    let pool = builder.pool()?;

    let max_time = 5;
    for i in 0..max_time {
        log::debug!("------ loop: {} ------", i);
        let taos = pool.get().await.context("taos connection error")?;
        // log taos memory location
        log::debug!("taos: {:p}", &taos);
        let version: Option<String> = taos.query_one("select server_version()").await?;
        assert!(!version.expect("server version row").is_empty());
        assert_eq!(pool.status().size, 1);
        assert_eq!(pool.status().available, 0);
        drop(taos);

        // 归还连接是同步操作；下一次 get 会执行 recycle/ping，无需等待时钟。
        assert_eq!(pool.status().available, 1);
    }

    Ok(())
}

#[tokio::test()]
#[ignore]
async fn test_put() -> RawResult<()> {
    std::env::set_var("RUST_LOG", "taos=debug");
    // pretty_env_logger::init();
    put_line().await?;
    put_telnet().await?;
    put_json().await
}

async fn put_line() -> RawResult<()> {
    // std::env::set_var("RUST_LOG", "taos=trace");
    // std::env::set_var("RUST_LOG", "taos=debug");
    // pretty_env_logger::init();

    let dsn = std::env::var("TDENGINE_ClOUD_DSN").unwrap_or("http://localhost:6041".to_string());
    log::debug!("dsn: {:?}", &dsn);

    let client = TaosBuilder::from_dsn(&dsn)?.build().await?;

    let db = "test_schemaless_ws_line";

    client.exec(format!("drop database if exists {db}")).await?;

    client
        .exec(format!("create database if not exists {db}"))
        .await?;

    // should specify database before insert
    // client.exec(format!("use {db}")).await?;

    let dsn_with_db = format!("{dsn}/{db}");

    let client = TaosBuilder::from_dsn(dsn_with_db)?.build().await?;
    log::debug!("client: {:?}", &client);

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
    assert_eq!(client.put(&sml_data).await?, ());

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Line)
        .precision(SchemalessPrecision::Millisecond)
        .data(data.clone())
        .req_id(101u64)
        .build()?;
    assert_eq!(client.put(&sml_data).await?, ());

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Line)
        .precision(SchemalessPrecision::Millisecond)
        .data(data.clone())
        .build()?;
    assert_eq!(client.put(&sml_data).await?, ());

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Line)
        .data(data)
        .req_id(103u64)
        .build()?;
    assert_eq!(client.put(&sml_data).await?, ());

    client.exec(format!("drop database if exists {db}")).await?;

    Ok(())
}

async fn put_telnet() -> RawResult<()> {
    // std::env::set_var("RUST_LOG", "taos=trace");
    // std::env::set_var("RUST_LOG", "taos=debug");
    // pretty_env_logger::init();
    let dsn = std::env::var("TDENGINE_ClOUD_DSN").unwrap_or("http://localhost:6041".to_string());
    log::debug!("dsn: {:?}", &dsn);

    let client = TaosBuilder::from_dsn(&dsn)?.build().await?;

    let db = "test_schemaless_ws_telnet";

    client.exec(format!("drop database if exists {db}")).await?;

    client
        .exec(format!("create database if not exists {db}"))
        .await?;

    // should specify database before insert
    // client.exec(format!("use {db}")).await?;

    let dsn_with_db = format!("{dsn}/{db}");

    let client = TaosBuilder::from_dsn(dsn_with_db)?.build().await?;
    log::debug!("client: {:?}", &client);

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
        .req_id(200u64)
        .build()?;
    assert_eq!(client.put(&sml_data).await?, ());

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Telnet)
        .data(data.clone())
        .ttl(1000)
        .req_id(201u64)
        .build()?;
    assert_eq!(client.put(&sml_data).await?, ());

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Telnet)
        .data(data.clone())
        .req_id(202u64)
        .build()?;
    assert_eq!(client.put(&sml_data).await?, ());

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Telnet)
        .data(data.clone())
        .build()?;
    assert_eq!(client.put(&sml_data).await?, ());

    client.exec(format!("drop database if exists {db}")).await?;

    Ok(())
}

async fn put_json() -> RawResult<()> {
    // std::env::set_var("RUST_LOG", "taos=trace");
    // std::env::set_var("RUST_LOG", "taos=debug");
    // pretty_env_logger::init();
    let dsn = std::env::var("TDENGINE_ClOUD_DSN").unwrap_or("http://localhost:6041".to_string());
    log::debug!("dsn: {:?}", &dsn);

    let client = TaosBuilder::from_dsn(&dsn)?.build().await?;

    let db = "test_schemaless_ws";

    client.exec(format!("drop database if exists {db}")).await?;

    client
        .exec(format!("create database if not exists {db}"))
        .await?;

    // should specify database before insert
    // client.exec(format!("use {db}")).await?;

    let dsn_with_db = format!("{dsn}/{db}");

    let client = TaosBuilder::from_dsn(dsn_with_db)?.build().await?;
    log::debug!("client: {:?}", &client);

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
    assert_eq!(client.put(&sml_data).await?, ());

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Json)
        .data(data.clone())
        .ttl(1000)
        .req_id(301u64)
        .build()?;
    assert_eq!(client.put(&sml_data).await?, ());

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Json)
        .data(data.clone())
        .req_id(302u64)
        .build()?;
    assert_eq!(client.put(&sml_data).await?, ());

    let sml_data = SmlDataBuilder::default()
        .protocol(SchemalessProtocol::Json)
        .data(data.clone())
        .build()?;
    assert_eq!(client.put(&sml_data).await?, ());

    client.exec(format!("drop database if exists {db}")).await?;

    Ok(())
}

#[tokio::test]
async fn test_is_enterprise_edition() -> RawResult<()> {
    std::env::set_var("RUST_LOG", "taos=debug");
    // pretty_env_logger::init();

    let dsn = std::env::var("TEST_DSN").unwrap_or("taos://localhost:6030".to_string());
    log::debug!("dsn: {:?}", &dsn);

    let client = TaosBuilder::from_dsn(dsn)?;
    log::debug!("client: {:?}", &client);
    log::debug!("is_enterprise: {:?}", client.is_enterprise_edition().await?);
    Ok(())
}

#[tokio::test]
async fn test_is_enterprise_edition_ws() -> RawResult<()> {
    std::env::set_var("RUST_LOG", "taos=debug");
    // pretty_env_logger::init();

    let dsn = std::env::var("TDENGINE_ClOUD_DSN").unwrap_or("http://localhost:6041".to_string());
    log::debug!("dsn: {:?}", &dsn);

    let client = TaosBuilder::from_dsn(dsn)?;
    log::debug!("client: {:?}", &client);
    log::debug!("is_enterprise: {:?}", client.is_enterprise_edition().await?);
    Ok(())
}

#[tokio::test]
async fn test_get_edition() -> RawResult<()> {
    std::env::set_var("RUST_LOG", "taos=debug");
    // pretty_env_logger::init();

    let dsn = std::env::var("TEST_DSN").unwrap_or("taos://localhost:6030".to_string());
    log::debug!("dsn: {:?}", &dsn);

    let client = TaosBuilder::from_dsn(dsn)?;
    log::debug!("client: {:?}", &client);
    log::debug!("get enterprise edition: {:?}", client.get_edition().await);

    Ok(())
}

#[tokio::test]
async fn test_get_edition_ws() -> RawResult<()> {
    std::env::set_var("RUST_LOG", "taos=debug");
    // pretty_env_logger::init();

    let dsn = std::env::var("TEST_DSN").unwrap_or("http://localhost:6041".to_string());
    log::debug!("dsn: {:?}", &dsn);

    let client = TaosBuilder::from_dsn(dsn)?;
    log::debug!("client: {:?}", &client);
    log::debug!("get enterprise edition: {:?}", client.get_edition().await);

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_get_edition_cloud() -> RawResult<()> {
    std::env::set_var("RUST_LOG", "taos=debug");
    // pretty_env_logger::init();

    let dsn = std::env::var("TEST_ClOUD_DSN").unwrap_or("http://localhost:6041".to_string());
    log::debug!("dsn: {:?}", &dsn);

    let client = TaosBuilder::from_dsn(dsn)?;
    log::debug!("client: {:?}", &client);
    log::debug!("get enterprise edition: {:?}", client.get_edition().await);

    Ok(())
}

#[tokio::test]
async fn test_assert_enterprise_edition() -> RawResult<()> {
    std::env::set_var("RUST_LOG", "taos=debug");
    // pretty_env_logger::init();

    let dsn = std::env::var("TEST_DSN").unwrap_or("taos://localhost:6030".to_string());
    log::debug!("dsn: {:?}", &dsn);

    let client = TaosBuilder::from_dsn(dsn)?;
    log::debug!("client: {:?}", &client);

    let res = client.assert_enterprise_edition().await;
    log::debug!("assert enterprise edition: {:?}", res);

    Ok(())
}

#[tokio::test]
async fn test_assert_enterprise_edition_ws() -> RawResult<()> {
    std::env::set_var("RUST_LOG", "taos=debug");
    // pretty_env_logger::init();

    let dsn = std::env::var("TEST_DSN").unwrap_or("http://localhost:6041".to_string());
    log::debug!("dsn: {:?}", &dsn);

    let client = TaosBuilder::from_dsn(dsn)?;
    log::debug!("client: {:?}", &client);

    let res = client.assert_enterprise_edition().await;
    log::debug!("assert enterprise edition: {:?}", res);

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_assert_enterprise_edition_cloud() -> RawResult<()> {
    std::env::set_var("RUST_LOG", "taos=debug");
    // pretty_env_logger::init();

    let dsn = std::env::var("TEST_ClOUD_DSN").unwrap_or("http://localhost:6041".to_string());
    log::debug!("dsn: {:?}", &dsn);

    let client = TaosBuilder::from_dsn(dsn)?;
    log::debug!("client: {:?}", &client);

    let res = client.assert_enterprise_edition().await;
    log::debug!("assert enterprise edition: {:?}", res);

    Ok(())
}

#[tokio::test]
async fn test_varchar() -> anyhow::Result<()> {
    // pretty_env_logger::formatted_timed_builder()
    //     .filter_level(log::LevelFilter::Trace)
    //     .init();
    let dsn = "taos://";

    let pool = TaosBuilder::from_dsn(dsn)?.pool()?;

    let taos = pool.get().await?;

    let db = "test_varchar";

    macro_rules! assert_eq {
        ($left:expr, $right:expr) => {
            let _ = taos
                .exec_with_req_id(&format!("drop database {db}"), 1)
                .await;
            if $left != $right {
                panic!(
                    "assertion failed: `(left == right)` (left: `{:?}`, right: `{:?}`)",
                    $left, $right
                )
            }
        };
    }

    // prepare database
    taos.exec_many([
        format!("DROP DATABASE IF EXISTS `{db}`"),
        format!("CREATE DATABASE `{db}`"),
        format!("USE `{db}`"),
    ])
    .await?;

    taos.exec_with_req_id("create table `tb0001` (`ts` TIMESTAMP,`data` FLOAT,`quality` INT) tags (`varchar` BINARY(64),`aid` INT,`bid` INT)", 0).await?;

    let sql = // create child table
    r#"create table if not exists `subtable00000000001` using `tb0001` (`varchar`,`aid`,`bid`) tags("涛思数据-涛思数据-涛思数据-涛思数据-涛思数据-涛思数据-涛思数据-涛思数据",1,2)"#;
    match taos.exec_with_req_id(&sql, 0).await {
        Err(e) => {
            dbg!(&e);
            assert_eq!(e.code(), 0x2653);
        }
        Ok(_) => {
            // Actually, the sql should return error 0x2605, but it success.

            // If not error, the table is created.
            let desc = taos.describe("subtable00000000001").await;
            dbg!(&desc);
            let len = desc.unwrap().len();
            assert_eq!(len, 6);
        }
    }

    Ok(())
}
