use serde_json::json;
use taos_query::{common::ColumnView, Dsn, TBuilder};

use crate::{stmt::Stmt, TaosBuilder};

#[tokio::test()]
async fn test_client() -> anyhow::Result<()> {
    use taos_query::AsyncQueryable;

    let default_dsn = "taos://localhost:6041";
    let db = "stmt";
    let dsn = std::env::var("TDENGINE_ClOUD_DSN").unwrap_or(default_dsn.to_string());

    let taos = TaosBuilder::from_dsn(&dsn)?.build()?;
    taos.exec(format!("drop database if exists {db}")).await?;
    taos.exec(format!("create database {db}")).await?;
    taos.exec(format!("create table {db}.ctb (ts timestamp, v int)"))
        .await?;

    std::env::set_var("RUST_LOG", "debug");
    // pretty_env_logger::init();
    let dsn_stmt = format!("{dsn}/{db}", dsn = dsn, db = db);
    let mut client = Stmt::from_dsn(dsn_stmt).await?;
    let s_stmt = format!("insert into {db}.ctb values(?, ?)");
    let stmt = client.s_stmt(&s_stmt).await?;

    stmt.bind_all(vec![
        json!([
            "2022-06-07T11:02:44.022450088+08:00",
            "2022-06-07T11:02:45.022450088+08:00"
        ]),
        json!([2, 3]),
    ])
    .await?;
    let res = stmt.stmt_exec().await?;

    assert_eq!(res, 2);
    Ok(())
}

#[tokio::test()]
async fn test_stmt_stable_with_json() -> anyhow::Result<()> {
    use taos_query::AsyncQueryable;

    let default_dsn = "taos://localhost:6041";
    let db = "stmt_sj";
    let dsn = std::env::var("TDENGINE_ClOUD_DSN").unwrap_or(default_dsn.to_string());

    let taos = TaosBuilder::from_dsn(&dsn)?.build()?;
    taos.exec(format!("drop database if exists {db}")).await?;
    taos.exec(format!("create database {db}")).await?;
    taos.exec(format!(
        "create table {db}.stb (ts timestamp, v int) tags(tj json)"
    ))
    .await?;

    std::env::set_var("RUST_LOG", "debug");
    // pretty_env_logger::init();
    let stmt_dsn = format!("{dsn}/{db}", dsn = dsn, db = db);
    let mut client = Stmt::from_dsn(&stmt_dsn).await?;
    let stmt = client
        .s_stmt("insert into ? using stb tags(?) values(?, ?)")
        .await?;

    stmt.stmt_set_tbname("tb1").await?;

    stmt.stmt_set_tags(vec![json!(r#"{"name": "value"}"#)])
        .await?;

    stmt.bind_all(vec![
        json!([
            "2022-06-07T11:02:44.022450088+08:00",
            "2022-06-07T11:02:45.022450088+08:00"
        ]),
        json!([2, 3]),
    ])
    .await?;
    let res = stmt.stmt_exec().await?;

    assert_eq!(res, 2);
    let row: (String, i32, std::collections::HashMap<String, String>) =
        taos.query_one("select * from stmt_sj.stb").await?.unwrap();
    dbg!(row);
    taos.exec("drop database stmt_sj").await?;
    Ok(())
}

#[tokio::test]
async fn test_stmt_get_tag_and_col_fields() -> anyhow::Result<()> {
    use taos_query::AsyncQueryable;

    let dsn = Dsn::try_from("taos://localhost:6041")?;
    dbg!(&dsn);

    let taos = TaosBuilder::from_dsn("taos://localhost:6041")?.build()?;
    taos.exec("drop database if exists ws_stmt_sj2").await?;
    taos.exec("create database ws_stmt_sj2").await?;
    taos.exec("create table ws_stmt_sj2.stb (ts timestamp, v int) tags(tj json)")
        .await?;

    std::env::set_var("RUST_LOG", "trace");
    // pretty_env_logger::init();
    let mut client = Stmt::from_dsn("taos+ws://localhost:6041/ws_stmt_sj2").await?;
    let stmt = client
        .s_stmt("insert into ? using stb tags(?) values(?, ?)")
        .await?;

    let tag_fields = stmt.stmt_get_tag_fields().await;
    if let Err(err) = tag_fields {
        log::error!("tag fields error: {:?}", err);
    } else {
        log::debug!("tag fields: {:?}", tag_fields);
    }

    stmt.stmt_set_tbname("tb1").await?;

    stmt.stmt_set_tags(vec![json!(r#"{"name": "value"}"#)])
        .await?;

    stmt.bind_all(vec![
        json!([
            "2022-06-07T11:02:44.022450088+08:00",
            "2022-06-07T11:02:45.022450088+08:00"
        ]),
        json!([2, 3]),
    ])
    .await?;
    let res = stmt.stmt_exec().await?;

    assert_eq!(res, 2);
    let row: (String, i32, std::collections::HashMap<String, String>) = taos
        .query_one("select * from ws_stmt_sj2.stb")
        .await?
        .unwrap();
    dbg!(row);

    let tag_fields = stmt.stmt_get_tag_fields().await?;

    log::debug!("tag fields: {:?}", tag_fields);

    let col_fields = stmt.stmt_get_col_fields().await?;

    log::debug!("col fields: {:?}", col_fields);

    taos.exec("drop database ws_stmt_sj2").await?;
    Ok(())
}

#[tokio::test]
async fn test_stmt_use_result() -> anyhow::Result<()> {
    use taos_query::AsyncQueryable;

    let dsn = Dsn::try_from("taos://localhost:6041")?;

    let db = "ws_stmt_use_result";

    let taos = TaosBuilder::from_dsn(&dsn)?.build()?;
    taos.exec(format!("drop database if exists {db}")).await?;
    taos.exec(format!("create database {db}")).await?;
    taos.exec(format!(
        "create table {db}.stb (ts timestamp, v int) tags(utntag TINYINT UNSIGNED)"
    ))
    .await?;
    taos.exec(format!("use {db}")).await?;
    taos.exec("create table t1 using stb tags(0)").await?;
    taos.exec("insert into t1 values(1640000000000, 0)").await?;

    std::env::set_var("RUST_LOG", "debug");
    // only init for debug
    // pretty_env_logger::init();
    let mut client = Stmt::from_dsn(format!("{dsn}/{db}", dsn = &dsn)).await?;
    let stmt = client.s_stmt("select * from t1 where v < ?").await?;

    let params = vec![ColumnView::from_ints(vec![10])];
    stmt.stmt_bind_block(&params).await?;

    let res = stmt.stmt_exec().await?;

    dbg!(res);

    assert_eq!(res, 0);

    let res = stmt.use_result().await;

    log::debug!("use result: {:?}", res);

    taos.exec(format!("drop database {db}")).await?;
    Ok(())
}

#[tokio::test]
async fn test_stmt_use_result_usage_error() -> anyhow::Result<()> {
    use taos_query::AsyncQueryable;

    let dsn = Dsn::try_from("taos://localhost:6041")?;

    let db = "ws_stmt_use_result_usage_error";

    let taos = TaosBuilder::from_dsn(&dsn)?.build()?;
    taos.exec(format!("drop database if exists {db}")).await?;
    taos.exec(format!("create database {db}")).await?;
    taos.exec(format!(
        "create table {db}.stb (ts timestamp, v int) tags(utntag TINYINT UNSIGNED)"
    ))
    .await?;
    taos.exec(format!("use {db}")).await?;
    taos.exec("create table t1 using stb tags(0)").await?;
    taos.exec("insert into t1 values(1640000000000, 0)").await?;

    std::env::set_var("RUST_LOG", "debug");
    // only init for debug
    // pretty_env_logger::init();
    let mut client = Stmt::from_dsn(format!("{dsn}/{db}", dsn = &dsn)).await?;
    let stmt = client
        .s_stmt("insert into ? using stb tags(?) values(?, ?)")
        .await?;

    stmt.stmt_set_tbname("tb1").await?;

    stmt.stmt_set_tags(vec![json!(1)]).await?;

    stmt.bind_all(vec![
        json!([
            "2022-06-07T11:02:44.022450088+08:00",
            "2022-06-07T11:02:45.022450088+08:00"
        ]),
        json!([2, 3]),
    ])
    .await?;

    let res = stmt.stmt_exec().await?;

    dbg!(res);

    assert_eq!(res, 2);

    let res = stmt.use_result().await;

    log::debug!("use result: {:?}", res);

    assert!(res.is_err());

    assert!(res
        .unwrap_err()
        .to_string()
        .contains("Can't use result for insert stmt"));

    taos.exec(format!("drop database {db}")).await?;
    Ok(())
}

#[tokio::test]
async fn test_stmt_num_params_and_get_param() -> anyhow::Result<()> {
    use taos_query::AsyncQueryable;

    let dsn = Dsn::try_from("taos://localhost:6041")?;

    let db = "ws_stmt_num_params";

    let taos = TaosBuilder::from_dsn(&dsn)?.build()?;
    taos.exec(format!("drop database if exists {db}")).await?;
    taos.exec(format!("create database {db}")).await?;
    taos.exec(format!(
        "create table {db}.stb (ts timestamp, v int) tags(tj json)"
    ))
    .await?;

    std::env::set_var("RUST_LOG", "debug");
    // only init for debug
    // pretty_env_logger::init();
    let mut client = Stmt::from_dsn(format!("{dsn}/{db}", dsn = &dsn)).await?;
    let stmt = client
        .s_stmt("insert into ? using stb tags(?) values(?, ?)")
        .await?;

    stmt.stmt_set_tbname("tb1").await?;

    stmt.stmt_set_tags(vec![json!(r#"{"name": "value"}"#)])
        .await?;

    stmt.bind_all(vec![
        json!([
            "2022-06-07T11:02:44.022450088+08:00",
            "2022-06-07T11:02:45.022450088+08:00"
        ]),
        json!([2, 3]),
    ])
    .await?;
    let res = stmt.stmt_exec().await?;

    assert_eq!(res, 2);
    let row: (String, i32, std::collections::HashMap<String, String>) = taos
        .query_one(format!("select * from {db}.stb"))
        .await?
        .unwrap();
    dbg!(row);

    let num_params = stmt.stmt_num_params().await?;

    log::debug!("stmt num params: {:?}", num_params);

    for i in 0..num_params {
        let param = stmt.stmt_get_param(i as i64).await?;
        log::debug!("param {}: {:?}", i, param);
    }

    taos.exec(format!("drop database {db}")).await?;
    Ok(())
}

#[tokio::test]
async fn test_stmt_stable() -> anyhow::Result<()> {
    use taos_query::AsyncQueryable;

    let dsn = Dsn::try_from("taos://localhost:6041")?;
    dbg!(&dsn);

    let taos = TaosBuilder::from_dsn("taos://localhost:6041")?.build()?;
    taos.exec("drop database if exists stmt_s").await?;
    taos.exec("create database stmt_s").await?;
    taos.exec("create table stmt_s.stb (ts timestamp, v int) tags(t1 int)")
        .await?;

    std::env::set_var("RUST_LOG", "debug");
    // pretty_env_logger::init();
    let mut client = Stmt::from_dsn("taos+ws://localhost:6041/stmt_s").await?;
    let stmt = client
        .s_stmt("insert into ? using stb tags(?) values(?, ?)")
        .await?;

    stmt.stmt_set_tbname("tb1").await?;

    // stmt.set_tags(vec![json!({"name": "value"})]).await?;

    stmt.stmt_set_tags(vec![json!(1)]).await?;

    stmt.bind_all(vec![
        json!([
            "2022-06-07T11:02:44.022450088+08:00",
            "2022-06-07T11:02:45.022450088+08:00"
        ]),
        json!([2, 3]),
    ])
    .await?;
    let res = stmt.stmt_exec().await?;

    assert_eq!(res, 2);
    taos.exec("drop database stmt_s").await?;
    Ok(())
}
