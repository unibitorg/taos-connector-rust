mod cases {
    use super::super::*;

    #[tokio::test]
    async fn test_ws_tmq_poll_lost() -> anyhow::Result<()> {
        use taos_query::prelude::*;

        let _ = tracing_subscriber::fmt()
            .with_file(true)
            .with_line_number(true)
            .with_max_level(tracing::Level::TRACE)
            .compact()
            .try_init();

        let taos = TaosBuilder::from_dsn("taos://localhost:6041")?
            .build()
            .await?;

        taos.exec_many([
            "drop topic if exists test_ws_tmq_poll_lost",
            "drop database if exists test_ws_tmq_poll_lost",
            "create database test_ws_tmq_poll_lost wal_retention_period 3600",
            "create topic test_ws_tmq_poll_lost with meta as database test_ws_tmq_poll_lost",
            "use test_ws_tmq_poll_lost",
            // kind 1: create super table using all types
            "create table stb1(ts timestamp, c1 bool, c2 tinyint, c3 smallint, c4 int, c5 bigint,\
            c6 timestamp, c7 float, c8 double, c9 varchar(10), c10 nchar(16),\
            c11 tinyint unsigned, c12 smallint unsigned, c13 int unsigned, c14 bigint unsigned)\
            tags(t1 json)",
            // kind 2: create child table with json tag
            "create table tb0 using stb1 tags('{\"name\":\"value\"}')",
            "create table tb1 using stb1 tags(NULL)",
            "insert into tb0 values(now, NULL, NULL, NULL, NULL, NULL,
            NULL, NULL, NULL, NULL, NULL,
            NULL, NULL, NULL, NULL)
            tb1 values(now, true, -2, -3, -4, -5, \
            '2022-02-02 02:02:02.222', -0.1, -0.12345678910, 'abc 和我', 'Unicode + 涛思',\
            254, 65534, 1, 1)",
            "insert into tb1 using stb1 tags(NULL) values(now, NULL, NULL, NULL, NULL, NULL,
            NULL, NULL, NULL, NULL, NULL,
            NULL, NULL, NULL, NULL)
            tb1 values(now, true, -2, -3, -4, -5, \
            '2022-02-02 02:02:02.222', -0.1, -0.12345678910, 'abc 和我', 'Unicode + 涛思',\
            254, 65534, 1, 1)",
            // kind 3: create super table with all types except json (especially for tags)
            "create table stb2(ts timestamp, c1 bool, c2 tinyint, c3 smallint, c4 int, c5 bigint,\
            c6 timestamp, c7 float, c8 double, c9 varchar(10), c10 nchar(10),\
            c11 tinyint unsigned, c12 smallint unsigned, c13 int unsigned, c14 bigint unsigned)\
            tags(t1 bool, t2 tinyint, t3 smallint, t4 int, t5 bigint,\
            t6 timestamp, t7 float, t8 double, t9 varchar(10), t10 nchar(16),\
            t11 tinyint unsigned, t12 smallint unsigned, t13 int unsigned, t14 bigint unsigned)",
            // kind 4: create child table with all types except json
            "create table tb2 using stb2 tags(true, -2, -3, -4, -5, \
            '2022-02-02 02:02:02.222', -0.1, -0.12345678910, 'abc 和我', 'Unicode + 涛思',\
            254, 65534, 1, 1)",
            "create table tb3 using stb2 tags( NULL, NULL, NULL, NULL, NULL,
            NULL, NULL, NULL, NULL, NULL,
            NULL, NULL, NULL, NULL)",
            // kind 5: create common table
            "create table `table` (ts timestamp, v int)",
            // kind 6: column in super table
            "alter table stb1 add column new1 bool",
            "alter table stb1 add column new2 tinyint",
            "alter table stb1 add column new10 nchar(16)",
            "alter table stb1 modify column new10 nchar(32)",
            "alter table stb1 drop column new10",
            "alter table stb1 drop column new2",
            "alter table stb1 drop column new1",
            // kind 7: add tag in super table
            "alter table `stb2` add tag new1 bool",
            "alter table `stb2` rename tag new1 new1_new",
            "alter table `stb2` modify tag t10 nchar(32)",
            "alter table `stb2` drop tag new1_new",
            // kind 8: column in common table
            "alter table `table` add column new1 bool",
            "alter table `table` add column new2 tinyint",
            "alter table `table` add column new10 nchar(16)",
            "alter table `table` modify column new10 nchar(32)",
            "alter table `table` rename column new10 new10_new",
            "alter table `table` drop column new10_new",
            "alter table `table` drop column new2",
            "alter table `table` drop column new1",
        ])
        .await?;

        taos.exec_many([
            "drop database if exists test_ws_tmq_poll_lost2",
            "create database if not exists test_ws_tmq_poll_lost2 wal_retention_period 3600",
            "use test_ws_tmq_poll_lost2",
        ])
        .await?;

        let builder = TmqBuilder::new(
            "taos://localhost:6041?group.id=10&timeout=200ms&auto.offset.reset=earliest",
        )?;
        let mut consumer = builder.build_consumer().await?;
        consumer.subscribe(["test_ws_tmq_poll_lost"]).await?;
        unsafe { std::env::set_var("TEST_POLLING_LOST", "1") };

        {
            let sleep = tokio::time::sleep(Duration::from_millis(400));
            tokio::pin!(sleep);
            let _ = tokio::select! {
                res = consumer.recv_timeout(Timeout::Duration(Duration::from_millis(400))) => {
                    res
                }
                _ = &mut sleep => {
                    println!("sleep");
                    Ok(None)
                }
            }
            .inspect_err(|err| {
                println!("err: {:?}", err);
            })?;

            let _ = tokio::select! {
                res = consumer.recv_timeout(Timeout::Duration(Duration::from_millis(400))) => {
                    res
                }
                _ = &mut sleep => {
                    println!("sleep");
                    Ok(None)
                }
            }
            .inspect_err(|err| {
                println!("err: {:?}", err);
            })?;

            let _ = tokio::select! {
                res = consumer.recv_timeout(Timeout::Duration(Duration::from_millis(400))) => {
                    res
                }
                _ = &mut sleep => {
                    println!("sleep");
                    Ok(None)
                }
            }
            .inspect_err(|err| {
                println!("err: {:?}", err);
            })?;

            let mut stream = consumer.stream();

            while let Some((offset, message)) = stream.try_next().await? {
                // Offset contains information for topic name, database name and vgroup id,
                // similar to kafka topic/partition/offset.
                let _ = offset.topic();
                let _ = offset.database();
                let _ = offset.vgroup_id();

                match message {
                    MessageSet::Meta(meta) => {
                        let _raw = meta.as_raw_meta().await?;
                        // meta data can be write to an database seamlessly by raw or json (to sql).
                        let json = meta.as_json_meta().await?;
                        for meta in &json {
                            let sql = meta.to_string();
                            tracing::debug!("sql: {}", sql);
                        }
                    }
                    MessageSet::Data(data) => {
                        // data message may have more than one data block for various tables.
                        while let Some(block) = data.fetch_block().await? {
                            println!("{}", block.pretty_format());
                        }
                    }
                    _ => unreachable!(),
                }
                consumer.commit(offset).await?;
            }
        }

        consumer.unsubscribe().await;

        tokio::time::sleep(Duration::from_secs(2)).await;

        taos.exec_many([
            "drop database test_ws_tmq_poll_lost2",
            "drop topic test_ws_tmq_poll_lost",
            "drop database test_ws_tmq_poll_lost",
        ])
        .await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_poll() -> anyhow::Result<()> {
        use taos_query::prelude::*;

        let taos = TaosBuilder::from_dsn("ws://localhost:6041")?
            .build()
            .await?;

        taos.exec_many([
            "drop topic if exists topic_1748505708",
            "drop database if exists test_1748505708",
            "create database test_1748505708 vgroups 10",
            "create topic topic_1748505708 as database test_1748505708",
            "use test_1748505708",
            "create table t0 (ts timestamp, c1 int, c2 float, c3 float)",
        ])
        .await?;

        let num = 5000;

        let (msg_tx, mut msg_rx) =
            mpsc::channel::<(MessageSet<Meta, Data>, oneshot::Sender<()>)>(100);

        let (cancel_tx, mut cancel_rx) = watch::channel(false);

        let cnt_handle: tokio::task::JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            let mut cnt = 0;
            while let Some((mut msg, done_tx)) = msg_rx.recv().await {
                if let Some(data) = msg.data() {
                    while let Some(block) = data.fetch_block().await? {
                        cnt += block.nrows();
                    }
                }
                let _ = done_tx.send(());
            }
            assert_eq!(cnt, num);
            Ok(())
        });

        let poll_handle: tokio::task::JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            let tmq =
                TmqBuilder::from_dsn("ws://localhost:6041?group.id=10&auto.offset.reset=earliest")?;
            let mut consumer = tmq.build().await?;
            consumer.subscribe(["topic_1748505708"]).await?;

            let timeout = Timeout::Duration(Duration::from_secs(2));

            loop {
                tokio::select! {
                    _ = cancel_rx.changed() => {
                        break;
                    }
                    res = consumer.recv_timeout(timeout) => {
                        if let Some((offset, message)) = res? {
                            let (done_tx, done_rx) = oneshot::channel();
                            msg_tx.send((message, done_tx)).await?;
                            let _ = done_rx.await;
                            consumer.commit(offset).await?;
                        }
                    }
                }
            }

            consumer.unsubscribe().await;

            Ok(())
        });

        let mut sqls = Vec::with_capacity(100);

        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;

        for i in 0..num {
            sqls.push(format!(
                "insert into t0 values ({}, {}, {}, {})",
                ts + i as i64,
                i,
                i as f32 * 1.1,
                i as f32 * 2.2
            ));

            if (i + 1) % 100 == 0 {
                taos.exec_many(&sqls).await?;
                sqls.clear();
            }
        }

        tokio::time::sleep(Duration::from_secs(20)).await;

        let _ = cancel_tx.send(true);

        poll_handle.await??;
        cnt_handle.await??;

        tokio::time::sleep(Duration::from_secs(3)).await;

        taos.exec_many([
            "drop topic topic_1748505708",
            "drop database test_1748505708",
        ])
        .await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_poll_with_sleep() -> anyhow::Result<()> {
        use taos_query::prelude::*;

        let taos = TaosBuilder::from_dsn("ws://localhost:6041")?
            .build()
            .await?;

        taos.exec_many([
            "drop topic if exists topic_1748512568",
            "drop database if exists test_1748512568",
            "create database test_1748512568 vgroups 10",
            "create topic topic_1748512568 as database test_1748512568",
            "use test_1748512568",
            "create table t0 (ts timestamp, c1 int, c2 float, c3 float)",
        ])
        .await?;

        let num = 3000;

        let (msg_tx, mut msg_rx) =
            mpsc::channel::<(MessageSet<Meta, Data>, oneshot::Sender<()>)>(100);

        let (cancel_tx, mut cancel_rx) = watch::channel(false);

        let cnt_handle: tokio::task::JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            let mut cnt = 0;
            while let Some((mut msg, done_tx)) = msg_rx.recv().await {
                if let Some(data) = msg.data() {
                    while let Some(block) = data.fetch_block().await? {
                        cnt += block.nrows();
                    }
                }
                let _ = done_tx.send(());
            }
            assert_eq!(cnt, num);
            Ok(())
        });

        let poll_handle: tokio::task::JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            let tmq =
                TmqBuilder::from_dsn("ws://localhost:6041?group.id=10&auto.offset.reset=earliest")?;
            let mut consumer = tmq.build().await?;
            consumer.subscribe(["topic_1748512568"]).await?;

            let timeout = Timeout::Duration(Duration::from_secs(1));

            loop {
                tokio::select! {
                    _ = cancel_rx.changed() => {
                        break;
                    }
                    res = consumer.recv_timeout(timeout) => {
                        if let Some((offset, message)) = res? {
                            let (done_tx, done_rx) = oneshot::channel();
                            msg_tx.send((message, done_tx)).await?;
                            let _ = done_rx.await;
                            consumer.commit(offset).await?;
                        }
                    }
                }
            }

            consumer.unsubscribe().await;

            Ok(())
        });

        let mut sqls = Vec::with_capacity(100);

        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;

        for i in 0..num {
            sqls.push(format!(
                "insert into t0 values ({}, {}, {}, {})",
                ts + i as i64,
                i,
                i as f32 * 1.1,
                i as f32 * 2.2
            ));

            if (i + 1) % 100 == 0 {
                taos.exec_many(&sqls).await?;
                sqls.clear();
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }

        tokio::time::sleep(Duration::from_secs(20)).await;

        let _ = cancel_tx.send(true);

        poll_handle.await??;
        cnt_handle.await??;

        tokio::time::sleep(Duration::from_secs(3)).await;

        taos.exec_many([
            "drop topic topic_1748512568",
            "drop database test_1748512568",
        ])
        .await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_poll_data_loss() -> anyhow::Result<()> {
        use taos_query::prelude::*;

        let taos = TaosBuilder::from_dsn("ws://localhost:6041")?
            .build()
            .await?;

        taos.exec_many([
            "drop topic if exists topic_1748512722",
            "drop database if exists test_1748512722",
            "create database test_1748512722",
            "create topic topic_1748512722 as database test_1748512722",
            "use test_1748512722",
            "create table t0 (ts timestamp, c1 int, c2 float, c3 float)",
        ])
        .await?;

        let (msg_tx, mut msg_rx) =
            mpsc::channel::<(MessageSet<Meta, Data>, oneshot::Sender<()>)>(100);

        let (cancel_tx, mut cancel_rx) = watch::channel(false);

        let cnt_handle: tokio::task::JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            let mut cnt = 0;
            while let Some((mut msg, done_tx)) = msg_rx.recv().await {
                if let Some(data) = msg.data() {
                    while let Some(block) = data.fetch_block().await? {
                        cnt += block.nrows();
                    }
                }
                let _ = done_tx.send(());
            }
            assert_eq!(cnt, 3);
            Ok(())
        });

        let poll_handle: tokio::task::JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            let tmq =
                TmqBuilder::from_dsn("ws://localhost:6041?group.id=10&auto.offset.reset=earliest")?;
            let mut consumer = tmq.build().await?;
            consumer.subscribe(["topic_1748512722"]).await?;

            let timeout = Timeout::Duration(Duration::from_secs(1));

            loop {
                tokio::select! {
                    _ = cancel_rx.changed() => {
                        break;
                    }
                    res = consumer.recv_timeout(timeout) => {
                        if let Some((offset, message)) = res? {
                            let (done_tx, done_rx) = oneshot::channel();
                            msg_tx.send((message, done_tx)).await?;
                            let _ = done_rx.await;
                            consumer.commit(offset).await?;
                        }
                    }
                }
            }

            consumer.unsubscribe().await;

            Ok(())
        });

        tokio::time::sleep(Duration::from_secs(2)).await;

        taos.exec("insert into t0 values(now, 1, 2.2, 3.3)").await?;

        tokio::time::sleep(Duration::from_secs(20)).await;

        taos.exec("insert into t0 values(now, 1, 2.2, 3.3)").await?;

        tokio::time::sleep(Duration::from_secs(20)).await;

        taos.exec("insert into t0 values(now, 1, 2.2, 3.3)").await?;

        tokio::time::sleep(Duration::from_secs(10)).await;

        let _ = cancel_tx.send(true);

        poll_handle.await??;
        cnt_handle.await??;

        tokio::time::sleep(Duration::from_secs(3)).await;

        taos.exec_many([
            "drop topic topic_1748512722",
            "drop database test_1748512722",
        ])
        .await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_poll_network_packet_loss() -> anyhow::Result<()> {
        use futures::{SinkExt, StreamExt};
        use serde_json::json;
        use taos_query::AsyncTBuilder;
        use tokio::sync::mpsc;
        use tokio::task::JoinHandle;
        use tracing::debug;
        use warp::Filter;

        let poll_handle: JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            let tmq = TmqBuilder::from_dsn("ws://127.0.0.1:8864?group.id=10")?;
            let consumer = tmq.build().await?;
            let timeout = Duration::from_secs(5);

            loop {
                match consumer.poll_timeout(timeout).await? {
                    Some(res) => {
                        debug!("Received message: {res:?}");
                        break;
                    }
                    None => debug!("No message received within timeout"),
                }
            }

            Ok(())
        });

        let (close_tx, mut close_rx) = mpsc::channel(1);

        let routes = warp::path!("rest" / "tmq").and(warp::ws()).map({
            move |ws: warp::ws::Ws| {
                let close = close_tx.clone();
                ws.on_upgrade(move |ws| async {
                    let close = close;
                    let mut poll_cnt = 0;
                    let (mut tx, mut rx) = ws.split();

                    while let Some(msg) = rx.next().await {
                        let msg = msg.unwrap();
                        debug!("ws recv msg: {msg:?}");
                        if msg.is_text() {
                            let text = msg.to_str().unwrap();
                            if text.contains("version") {
                                let data = json!({
                                    "code": 0,
                                    "message": "version message",
                                    "action": "version",
                                    "req_id": 1,
                                    "version": "3.0"
                                });
                                let msg = warp::ws::Message::text(data.to_string());
                                let _ = tx.send(msg).await;
                            } else if text.contains("poll") {
                                if poll_cnt == 0 {
                                    debug!("first poll, waiting for 60 seconds");
                                    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                                    poll_cnt += 1;
                                } else if poll_cnt == 1 {
                                    debug!("second poll, sending message and closing");
                                    let data = json!({
                                        "code": 0,
                                        "message": "",
                                        "action": "poll",
                                        "req_id": 2,
                                        "timing": 1277505,
                                        "have_message": true,
                                        "topic": "topic_1748505708",
                                        "database": "test_1748505708",
                                        "vgroup_id": 56,
                                        "message_type": 1,
                                        "message_id": 1561,
                                        "offset": 5621
                                    });
                                    let msg = warp::ws::Message::text(data.to_string());
                                    let _ = tx.send(msg).await;
                                    let _ = close.send(()).await;
                                    break;
                                }
                            }
                        }
                    }
                })
            }
        });

        let (_, server) =
            warp::serve(routes).bind_with_graceful_shutdown(([127, 0, 0, 1], 8864), async move {
                let _ = close_rx.recv().await;
                debug!("Shutting down...");
            });

        server.await;

        poll_handle.await??;

        Ok(())
    }

    #[tokio::test]
    async fn test_poll_data_timeout_return() -> anyhow::Result<()> {
        use futures::{SinkExt, StreamExt};
        use serde_json::json;
        use taos_query::AsyncTBuilder;
        use tokio::sync::mpsc;
        use tokio::task::JoinHandle;
        use tracing::debug;
        use warp::Filter;

        let poll_handle: JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            let tmq = TmqBuilder::from_dsn("ws://127.0.0.1:7749?group.id=10")?;
            let consumer = tmq.build().await?;
            let timeout = Duration::from_secs(5);

            loop {
                match consumer.poll_timeout(timeout).await? {
                    Some(res) => {
                        debug!("Received message: {res:?}");
                        break;
                    }
                    None => debug!("No message received within timeout"),
                }
            }

            Ok(())
        });

        let (close_tx, mut close_rx) = mpsc::channel(1);

        let routes = warp::path!("rest" / "tmq").and(warp::ws()).map({
            move |ws: warp::ws::Ws| {
                let close = close_tx.clone();
                ws.on_upgrade(move |ws| async {
                    let close = close;
                    let (mut tx, mut rx) = ws.split();

                    while let Some(msg) = rx.next().await {
                        let msg = msg.unwrap();
                        debug!("ws recv msg: {msg:?}");
                        if msg.is_text() {
                            let text = msg.to_str().unwrap();
                            if text.contains("version") {
                                let data = json!({
                                    "code": 0,
                                    "message": "version message",
                                    "action": "version",
                                    "req_id": 1001,
                                    "version": "3.0"
                                });
                                let msg = warp::ws::Message::text(data.to_string());
                                let _ = tx.send(msg).await;
                            } else if text.contains("poll") {
                                debug!("poll waiting for 6 seconds");
                                tokio::time::sleep(std::time::Duration::from_secs(6)).await;
                                let data = json!({
                                    "code": 0,
                                    "message": "",
                                    "action": "poll",
                                    "req_id": 1,
                                    "timing": 1277505,
                                    "have_message": true,
                                    "topic": "topic_1748505708",
                                    "database": "test_1748505708",
                                    "vgroup_id": 56,
                                    "message_type": 1,
                                    "message_id": 1561,
                                    "offset": 5621
                                });
                                let msg = warp::ws::Message::text(data.to_string());
                                let _ = tx.send(msg).await;
                                let _ = close.send(()).await;
                                break;
                            }
                        }
                    }
                })
            }
        });

        let (_, server) =
            warp::serve(routes).bind_with_graceful_shutdown(([127, 0, 0, 1], 7749), async move {
                let _ = close_rx.recv().await;
                debug!("Shutting down...");
            });

        server.await;

        poll_handle.await??;

        Ok(())
    }

    #[cfg(feature = "test-new-feat")]
    #[tokio::test]
    async fn test_poll_blob() -> anyhow::Result<()> {
        use taos_query::prelude::*;

        let taos = TaosBuilder::from_dsn("ws://localhost:6041")?
            .build()
            .await?;

        taos.exec_many([
            "drop topic if exists topic_1753089865",
            "drop database if exists test_1753089865",
            "create database test_1753089865",
            "create topic topic_1753089865 as database test_1753089865",
            "use test_1753089865",
            "create table t0 (ts timestamp, c1 int, c2 blob)",
        ])
        .await?;

        let num = 100;

        let (msg_tx, mut msg_rx) =
            mpsc::channel::<(MessageSet<Meta, Data>, oneshot::Sender<()>)>(32);

        let (cancel_tx, mut cancel_rx) = watch::channel(false);

        let cnt_handle: tokio::task::JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            let mut cnt = 0;
            while let Some((mut msg, done_tx)) = msg_rx.recv().await {
                if let Some(data) = msg.data() {
                    while let Some(block) = data.fetch_block().await? {
                        cnt += block.nrows();
                    }
                }
                let _ = done_tx.send(());
            }
            assert_eq!(cnt, num);
            Ok(())
        });

        let poll_handle: tokio::task::JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            let tmq =
                TmqBuilder::from_dsn("ws://localhost:6041?group.id=10&auto.offset.reset=earliest")?;
            let mut consumer = tmq.build().await?;
            consumer.subscribe(["topic_1753089865"]).await?;

            let timeout = Timeout::Duration(Duration::from_secs(5));

            loop {
                tokio::select! {
                    _ = cancel_rx.changed() => {
                        break;
                    }
                    res = consumer.recv_timeout(timeout) => {
                        if let Some((offset, message)) = res? {
                            let (done_tx, done_rx) = oneshot::channel();
                            msg_tx.send((message, done_tx)).await?;
                            let _ = done_rx.await;
                            consumer.commit(offset).await?;
                        }
                    }
                }
            }

            consumer.unsubscribe().await;

            Ok(())
        });

        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;

        let mut sql = "insert into t0 values ".to_string();
        for i in 0..num {
            sql.push_str(&format!("({}, {}, 'blob_{}'), ", ts + i as i64, i, i));
        }

        taos.exec(sql).await?;

        tokio::time::sleep(Duration::from_secs(20)).await;

        let _ = cancel_tx.send(true);

        poll_handle.await??;
        cnt_handle.await??;

        tokio::time::sleep(Duration::from_secs(3)).await;

        taos.exec_many([
            "drop topic topic_1753089865",
            "drop database test_1753089865",
        ])
        .await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_recv_timeout_never() -> anyhow::Result<()> {
        use taos_query::prelude::*;

        let taos = TaosBuilder::from_dsn("ws://localhost:6041")?
            .build()
            .await?;

        taos.exec_many([
            "drop topic if exists topic_1758855878",
            "drop database if exists test_1758855878",
            "create database test_1758855878",
            "create topic topic_1758855878 as database test_1758855878",
        ])
        .await?;

        let handle: tokio::task::JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            let tmq = TmqBuilder::from_dsn("ws://localhost:6041?group.id=10")?;
            let mut consumer = tmq.build().await?;
            consumer.subscribe(["topic_1758855878"]).await?;
            let _ = consumer.recv_timeout(Timeout::Never).await?;
            Ok(())
        });

        let res = tokio::time::timeout(Duration::from_secs(90), handle).await;
        assert!(res.is_err());

        Ok(())
    }
}
