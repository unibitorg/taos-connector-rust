mod cases {
    use super::*;

    use std::sync::Arc;

    use futures::future::try_join_all;
    use futures::TryStreamExt;
    use rand::Rng;
    use serde::Deserialize;
    use serde_json::Value;
    use taos_query::common::ColumnView;
    use taos_query::stmt2::Stmt2BindParam;
    use taos_query::util::ws_proxy::{InterceptFn, ProxyAction, WsProxy};
    use taos_query::{AsyncFetchable, AsyncQueryable, AsyncTBuilder, RawError};
    use tokio_tungstenite::tungstenite::Message;

    use crate::{Stmt2, TaosBuilder};

    #[tokio::test(flavor = "multi_thread")]
    async fn test_init() -> anyhow::Result<()> {
        let _ = tracing_subscriber::fmt()
            .with_file(true)
            .with_line_number(true)
            .with_max_level(tracing::Level::ERROR)
            .compact()
            .try_init();

        let intercept_fn: InterceptFn = {
            Arc::new(move |msg, ctx| {
                if let Message::Text(text) = msg {
                    let req = serde_json::from_str::<Value>(text).unwrap();
                    let action = req.get("action").and_then(|v| v.as_str()).unwrap_or("");
                    if action == "stmt2_init" {
                        ctx.req_count += 1;
                        if ctx.req_count == 1 {
                            return ProxyAction::Restart;
                        }
                    }
                }
                ProxyAction::Forward
            })
        };

        let _proxy = WsProxy::start("127.0.0.1:8811", "ws://localhost:6041/ws", intercept_fn).await;

        let taos = TaosBuilder::from_dsn("ws://localhost:8811")?
            .build()
            .await?;

        let stmt2 = Stmt2::new(taos.client_cloned());
        stmt2.init().await?;

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_prepare() -> anyhow::Result<()> {
        let _ = tracing_subscriber::fmt()
            .with_file(true)
            .with_line_number(true)
            .with_max_level(tracing::Level::ERROR)
            .compact()
            .try_init();

        let intercept_fn: InterceptFn = {
            Arc::new(move |msg, ctx| {
                if let Message::Text(text) = msg {
                    let req = serde_json::from_str::<Value>(text).unwrap();
                    let action = req.get("action").and_then(|v| v.as_str()).unwrap_or("");
                    if action == "stmt2_prepare" {
                        ctx.req_count += 1;
                        if ctx.req_count == 1 {
                            return ProxyAction::Restart;
                        }
                    }
                }
                ProxyAction::Forward
            })
        };

        let _proxy = WsProxy::start("127.0.0.1:8812", "ws://localhost:6041/ws", intercept_fn).await;

        let taos = TaosBuilder::from_dsn("ws://localhost:8812")?
            .build()
            .await?;

        taos.exec_many(&[
            "drop database if exists test_1755136975",
            "create database test_1755136975",
            "use test_1755136975",
            "create table t0 (ts timestamp, c1 int)",
            "insert into t0 values(1726803356466, 99)",
            "insert into t0 values(1726803357466, 100)",
        ])
        .await?;

        let stmt2 = Stmt2::new(taos.client_cloned());
        stmt2.init().await?;
        stmt2
            .prepare("select * from test_1755136975.t0 where c1 > ?")
            .await?;

        taos.exec("drop database if exists test_1755136975").await?;

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_bind() -> anyhow::Result<()> {
        let _ = tracing_subscriber::fmt()
            .with_file(true)
            .with_line_number(true)
            .with_max_level(tracing::Level::ERROR)
            .compact()
            .try_init();

        let intercept_fn: InterceptFn = {
            Arc::new(move |msg, ctx| {
                if let Message::Binary(bytes) = msg {
                    let action = unsafe { *(bytes.as_ptr().offset(16) as *const u64) };
                    if action == 9 {
                        ctx.req_count += 1;
                        if ctx.req_count == 1 {
                            return ProxyAction::Restart;
                        }
                    }
                }
                ProxyAction::Forward
            })
        };

        let _proxy = WsProxy::start("127.0.0.1:8813", "ws://localhost:6041/ws", intercept_fn).await;

        let taos = TaosBuilder::from_dsn("ws://localhost:8813")?
            .build()
            .await?;

        taos.exec_many(&[
            "drop database if exists test_1755137215",
            "create database test_1755137215",
            "use test_1755137215",
            "create table t0 (ts timestamp, c1 int)",
        ])
        .await?;

        let stmt2 = Stmt2::new(taos.client_cloned());
        stmt2.init().await?;
        stmt2
            .prepare("insert into test_1755137215.t0 values(?, ?)")
            .await?;

        let cols = vec![
            ColumnView::from_millis_timestamp(vec![1726803356466, 1726803357466]),
            ColumnView::from_ints(vec![100, 200]),
        ];
        let param = Stmt2BindParam::new(None, None, Some(cols));
        stmt2.bind(&[param]).await?;

        taos.exec("drop database if exists test_1755137215").await?;

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_exec() -> anyhow::Result<()> {
        let _ = tracing_subscriber::fmt()
            .with_file(true)
            .with_line_number(true)
            .with_max_level(tracing::Level::ERROR)
            .compact()
            .try_init();

        let intercept_fn: InterceptFn = {
            Arc::new(move |msg, ctx| {
                if let Message::Text(text) = msg {
                    let req = serde_json::from_str::<Value>(text).unwrap();
                    let action = req.get("action").and_then(|v| v.as_str()).unwrap_or("");
                    if action == "stmt2_exec" {
                        ctx.req_count += 1;
                        if ctx.req_count == 1 {
                            return ProxyAction::Restart;
                        }
                    }
                }
                ProxyAction::Forward
            })
        };

        let _proxy = WsProxy::start("127.0.0.1:8814", "ws://localhost:6041/ws", intercept_fn).await;

        let taos = TaosBuilder::from_dsn("ws://localhost:8814")?
            .build()
            .await?;

        taos.exec_many(&[
            "drop database if exists test_1755137720",
            "create database test_1755137720",
            "use test_1755137720",
            "create table t0 (ts timestamp, c1 int)",
        ])
        .await?;

        let stmt2 = Stmt2::new(taos.client_cloned());
        stmt2.init().await?;
        stmt2
            .prepare("insert into test_1755137720.t0 values(?, ?)")
            .await?;

        let cols = vec![
            ColumnView::from_millis_timestamp(vec![1726803356466, 1726803357466]),
            ColumnView::from_ints(vec![100, 200]),
        ];
        let param = Stmt2BindParam::new(None, None, Some(cols));
        stmt2.bind(&[param]).await?;

        let cols = vec![
            ColumnView::from_millis_timestamp(vec![1726803358466, 1726803359466]),
            ColumnView::from_ints(vec![100, 200]),
        ];
        let param = Stmt2BindParam::new(None, None, Some(cols));
        stmt2.bind(&[param]).await?;

        let rows = stmt2.exec().await?;
        assert_eq!(rows, 4);

        taos.exec("drop database if exists test_1755137720").await?;

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_result() -> anyhow::Result<()> {
        let _ = tracing_subscriber::fmt()
            .with_file(true)
            .with_line_number(true)
            .with_max_level(tracing::Level::ERROR)
            .compact()
            .try_init();

        let intercept_fn: InterceptFn = {
            Arc::new(move |msg, ctx| {
                if let Message::Text(text) = msg {
                    let req = serde_json::from_str::<Value>(text).unwrap();
                    let action = req.get("action").and_then(|v| v.as_str()).unwrap_or("");
                    if action == "stmt2_result" {
                        ctx.req_count += 1;
                        if ctx.req_count == 1 {
                            return ProxyAction::Restart;
                        }
                    }
                }
                ProxyAction::Forward
            })
        };

        let _proxy = WsProxy::start("127.0.0.1:8815", "ws://localhost:6041/ws", intercept_fn).await;

        let taos = TaosBuilder::from_dsn("ws://localhost:8815")?
            .build()
            .await?;

        taos.exec_many(&[
            "drop database if exists test_1755138202",
            "create database test_1755138202",
            "use test_1755138202",
            "create table t0 (ts timestamp, c1 int)",
            "insert into t0 values(1726803356466, 99)",
            "insert into t0 values(1726803357466, 100)",
        ])
        .await?;

        let stmt2 = Stmt2::new(taos.client_cloned());
        stmt2.init().await?;
        stmt2
            .prepare("select * from test_1755138202.t0 where c1 > ?")
            .await?;

        let cols = vec![ColumnView::from_ints(vec![99])];
        let param = Stmt2BindParam::new(None, None, Some(cols));
        stmt2.bind(&[param]).await?;

        stmt2.exec().await?;

        #[derive(Debug, Deserialize)]
        struct Record {
            ts: i64,
            c1: i32,
        }

        let records: Vec<Record> = stmt2
            .result_set()
            .await?
            .deserialize()
            .try_collect()
            .await?;

        assert_eq!(records.len(), 1);
        assert_eq!(records[0].ts, 1726803357466);
        assert_eq!(records[0].c1, 100);

        taos.exec("drop database if exists test_1755138202").await?;

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_concurrent_stmt2() -> anyhow::Result<()> {
        let _ = tracing_subscriber::fmt()
            .with_file(true)
            .with_line_number(true)
            .with_max_level(tracing::Level::ERROR)
            .compact()
            .try_init();

        let intercept_fn: InterceptFn = {
            Arc::new(move |msg, _ctx| {
                if let Message::Text(text) = msg {
                    if text.contains("stmt") {
                        if rand::rng().random_bool(0.03) {
                            return ProxyAction::Restart;
                        }
                    }
                } else if let Message::Binary(bytes) = msg {
                    let action = unsafe { *(bytes.as_ptr().offset(16) as *const u64) };
                    if action == 9 {
                        if rand::rng().random_bool(0.03) {
                            return ProxyAction::Restart;
                        }
                    }
                }
                ProxyAction::Forward
            })
        };

        let _proxy = WsProxy::start("127.0.0.1:8816", "ws://localhost:6041/ws", intercept_fn).await;

        let taos = TaosBuilder::from_dsn("ws://localhost:8816")?
            .build()
            .await?;

        taos.exec_many(&[
            "drop database if exists test_1755138447",
            "create database test_1755138447",
            "use test_1755138447",
            "create table t0 (ts timestamp, c1 int)",
        ])
        .await?;

        let n = 10;
        let mut tasks = Vec::with_capacity(n);
        for i in 0..n {
            let client = taos.client_cloned();
            tasks.push(tokio::spawn(async move {
                let stmt2 = Stmt2::new(client);
                stmt2.init().await?;
                stmt2
                    .prepare("insert into test_1755138447.t0 values(?, ?)")
                    .await?;

                let ts = 1726803356466 + i as i64;
                let c1 = 100 + i as i32;
                let cols = vec![
                    ColumnView::from_millis_timestamp(vec![ts]),
                    ColumnView::from_ints(vec![c1]),
                ];
                let param = Stmt2BindParam::new(None, None, Some(cols));
                stmt2.bind(&[param]).await?;

                let affected = stmt2.exec().await?;
                assert_eq!(affected, 1);

                stmt2
                    .prepare("select * from test_1755138447.t0 where c1 = ?")
                    .await?;

                let cols = vec![ColumnView::from_ints(vec![c1])];
                let param = Stmt2BindParam::new(None, None, Some(cols));
                stmt2.bind(&[param]).await?;

                stmt2.exec().await?;

                #[derive(Debug, Deserialize)]
                struct Record {
                    ts: i64,
                    c1: i32,
                }

                let res: Result<Vec<Record>, RawError> =
                    stmt2.result_set().await?.deserialize().try_collect().await;

                if let Err(err) = res {
                    tracing::error!("failed to deserialize records: {err:?}");
                } else {
                    let records = res.unwrap();
                    assert_eq!(records.len(), 1);
                    assert_eq!(records[0].ts, ts);
                    assert_eq!(records[0].c1, c1);
                }

                Ok::<_, anyhow::Error>(())
            }));
        }

        let results = try_join_all(tasks).await.unwrap();
        for res in results {
            res?;
        }

        taos.exec("drop database if exists test_1755138447").await?;

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_concurrent_conn() -> anyhow::Result<()> {
        let _ = tracing_subscriber::fmt()
            .with_file(true)
            .with_line_number(true)
            .with_max_level(tracing::Level::ERROR)
            .compact()
            .try_init();

        let intercept_fn: InterceptFn = {
            Arc::new(move |msg, _ctx| {
                if let Message::Text(text) = msg {
                    if text.contains("stmt") {
                        if rand::rng().random_bool(0.03) {
                            return ProxyAction::Restart;
                        }
                    }
                } else if let Message::Binary(bytes) = msg {
                    let action = unsafe { *(bytes.as_ptr().offset(16) as *const u64) };
                    if action == 9 {
                        if rand::rng().random_bool(0.03) {
                            return ProxyAction::Restart;
                        }
                    }
                }
                ProxyAction::Forward
            })
        };

        let _proxy = WsProxy::start("127.0.0.1:8817", "ws://localhost:6041/ws", intercept_fn).await;

        let n = 10;
        let mut tasks = Vec::with_capacity(n);
        for i in 0..n {
            tasks.push(tokio::spawn(async move {
                let taos = TaosBuilder::from_dsn("ws://localhost:8817")?
                    .build()
                    .await?;

                let db = format!("test_{}", 1760151520 + i);

                taos.exec_many(&[
                    &format!("drop database if exists {db}"),
                    &format!("create database {db}"),
                    &format!("use {db}"),
                    "create table t0 (ts timestamp, c1 int)",
                ])
                .await?;

                let client = taos.client_cloned();
                let stmt2 = Stmt2::new(client);
                stmt2.init().await?;
                stmt2
                    .prepare(format!("insert into {db}.t0 values(?, ?)"))
                    .await?;

                let ts = 1726803356466 + i as i64;
                let c1 = 100 + i as i32;
                let cols = vec![
                    ColumnView::from_millis_timestamp(vec![ts]),
                    ColumnView::from_ints(vec![c1]),
                ];
                let param = Stmt2BindParam::new(None, None, Some(cols));
                stmt2.bind(&[param]).await?;

                let affected = stmt2.exec().await?;
                assert_eq!(affected, 1);

                stmt2
                    .prepare(format!("select * from {db}.t0 where c1 = ?"))
                    .await?;

                let cols = vec![ColumnView::from_ints(vec![c1])];
                let param = Stmt2BindParam::new(None, None, Some(cols));
                stmt2.bind(&[param]).await?;

                stmt2.exec().await?;

                #[derive(Debug, Deserialize)]
                struct Record {
                    ts: i64,
                    c1: i32,
                }

                let res: Result<Vec<Record>, RawError> =
                    stmt2.result_set().await?.deserialize().try_collect().await;

                if let Err(err) = res {
                    tracing::error!("failed to deserialize records: {err:?}");
                } else {
                    let records = res.unwrap();
                    assert_eq!(records.len(), 1);
                    assert_eq!(records[0].ts, ts);
                    assert_eq!(records[0].c1, c1);
                }

                taos.exec(format!("drop database if exists {db}")).await?;

                Ok::<_, anyhow::Error>(())
            }));
        }

        let results = try_join_all(tasks).await.unwrap();
        for res in results {
            res?;
        }

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_recover_stmt2() -> anyhow::Result<()> {
        let _ = tracing_subscriber::fmt()
            .with_file(true)
            .with_line_number(true)
            .with_max_level(tracing::Level::ERROR)
            .compact()
            .try_init();

        let intercept_fn: InterceptFn = {
            Arc::new(move |msg, _ctx| {
                if let Message::Text(text) = msg {
                    if text.contains("stmt") {
                        if rand::rng().random_bool(0.03) {
                            return ProxyAction::Restart;
                        }
                    }
                } else if let Message::Binary(bytes) = msg {
                    let action = unsafe { *(bytes.as_ptr().offset(16) as *const u64) };
                    if action == 9 {
                        if rand::rng().random_bool(0.03) {
                            return ProxyAction::Restart;
                        }
                    }
                }
                ProxyAction::Forward
            })
        };

        let _proxy = WsProxy::start("127.0.0.1:8820", "ws://localhost:6041/ws", intercept_fn).await;

        let taos = TaosBuilder::from_dsn("ws://localhost:8820")?
            .build()
            .await?;

        taos.exec_many(&[
            "drop database if exists test_1760166989",
            "create database test_1760166989",
            "use test_1760166989",
            "create table t0 (ts timestamp, c1 int)",
        ])
        .await?;

        let client = taos.client_cloned();
        let stmt2 = Stmt2::new(client);
        stmt2.init().await?;
        stmt2
            .prepare("insert into test_1760166989.t0 values(?, ?)")
            .await?;

        let n = 10;
        let mut tss = Vec::with_capacity(n);
        let mut c1s = Vec::with_capacity(n);
        for i in 0..n {
            tss.push(1726803356466 + i as i64);
            c1s.push(100 + i as i32);
        }

        let cols = vec![
            ColumnView::from_millis_timestamp(tss),
            ColumnView::from_ints(c1s),
        ];
        let param = Stmt2BindParam::new(None, None, Some(cols));

        for _ in 0..1000 {
            stmt2.bind(&[param.clone()]).await?;
            let affected = stmt2.exec().await?;
            assert_eq!(affected, 10);
        }

        taos.exec("drop database if exists test_1760166989").await?;

        Ok(())
    }
}
