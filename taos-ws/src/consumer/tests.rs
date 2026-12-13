use super::{TaosBuilder, TmqBuilder};

#[tokio::test]
async fn async_unsubscribe_waits_for_ack_before_closing() {
    use super::{Consumer, HashMap, TmqInit, TmqRecvData, WsConnReq, WsTmqAgent, WsTmqSender};
    use std::sync::{atomic::AtomicU64, Arc};
    use std::time::Duration;
    use taos_query::tmq::{AsAsyncConsumer, Timeout};
    use tokio::sync::{mpsc, oneshot, watch};

    // 先阻止新请求入队，再关闭待处理应答，保证失败清理不会漏掉并发插入的请求。
    struct MemoryPeer {
        outbound: mpsc::Receiver<super::WsMessage<bytes::Bytes>>,
        queries: WsTmqAgent,
    }
    impl Drop for MemoryPeer {
        fn drop(&mut self) {
            self.outbound.close();
            self.queries.clear();
        }
    }

    let (sender, outbound) = mpsc::channel(1);
    let queries = Arc::new(HashMap::new());
    let mut peer = MemoryPeer {
        outbound,
        queries: queries.clone(),
    };
    let (close_signal, closed) = watch::channel(false);
    let consumer = Consumer {
        conn: WsConnReq::default(),
        tmq_conf: TmqInit::default(),
        sender: WsTmqSender {
            req_id: Arc::new(AtomicU64::new(1)),
            sender,
            queries: queries.clone(),
            timeout: Timeout::Never,
        },
        close_signal,
        timeout: Timeout::Never,
        topics: vec!["memory_topic".into()],
    };
    let (returned, mut completion) = oneshot::channel();
    // 验证同步调用方显式等待异步退订的路径；不对阻塞线程做无界 join。
    let _worker = std::thread::spawn(move || {
        taos_query::block_in_place_or_global(AsAsyncConsumer::unsubscribe(consumer));
        let _ = returned.send(());
    });

    let request = tokio::time::timeout(Duration::from_secs(5), peer.outbound.recv())
        .await
        .expect("unsubscribe must enqueue a request")
        .expect("consumer must not close without an unsubscribe request");
    let request: serde_json::Value = serde_json::from_slice(&request.data).unwrap();
    assert_eq!(request["action"], "unsubscribe");
    let req_id = request["args"]["req_id"].as_u64().unwrap();
    let (_, reply) = queries
        .remove(&req_id)
        .expect("unsubscribe must await a reply");

    assert!(
        !reply.is_closed(),
        "unsubscribe must retain its reply receiver"
    );
    assert!(
        !*closed.borrow(),
        "consumer must stay open before the reply"
    );
    assert!(
        matches!(
            completion.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ),
        "asynchronous unsubscribe must not return before the reply"
    );

    reply.send(Ok(TmqRecvData::Unsubscribe)).unwrap();
    tokio::time::timeout(Duration::from_secs(5), completion)
        .await
        .expect("unsubscribe must finish after the reply")
        .expect("unsubscribe worker must not panic");
    assert!(
        *closed.borrow(),
        "completed unsubscribe must close the consumer"
    );
    assert!(queries.is_empty());
}

#[tokio::test]
async fn test_ws_tmq_meta_batch() -> anyhow::Result<()> {
    use taos_query::prelude::*;
    let _ = tracing_subscriber::fmt()
        .with_file(true)
        .with_line_number(true)
        .with_max_level(tracing::Level::DEBUG)
        .compact()
        .try_init();

    let taos = TaosBuilder::from_dsn("taos://localhost:6041")?
        .build()
        .await?;
    taos.exec_many([
        "drop topic if exists ws_tmq_meta_batch",
        "drop database if exists ws_tmq_meta_batch",
        "create database ws_tmq_meta_batch wal_retention_period 3600",
        "create topic ws_tmq_meta_batch with meta as database ws_tmq_meta_batch",
        "use ws_tmq_meta_batch",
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
        // // kind 9: drop normal table
        // "drop table `table`",
        // // kind 10: drop child table
        // "drop table `tb2` `tb1`",
        // // kind 11: drop super table
        // "drop table `stb2`",
        // "drop table `stb1`",
    ])
    .await?;

    taos.exec_many([
        "drop database if exists ws_tmq_meta_batch2",
        "create database if not exists ws_tmq_meta_batch2 wal_retention_period 3600",
        "use ws_tmq_meta_batch2",
    ])
    .await?;

    let builder = TmqBuilder::new(
            "taos://localhost:6041?group.id=10&timeout=5s&auto.offset.reset=earliest&msg.enable.batchmeta=true&experimental.snapshot.enable=true",
        )?;
    let mut consumer = builder.build_consumer().await?;
    consumer.subscribe(["ws_tmq_meta_batch"]).await?;

    {
        let mut stream = consumer.stream();

        let mut count = 0;
        while let Some((offset, message)) = stream.try_next().await? {
            // Offset contains information for topic name, database name and vgroup id,
            //  similar to kafka topic/partition/offset.
            let _ = offset.topic();
            let _ = offset.database();
            let _ = offset.vgroup_id();
            count += 1;

            // Different to kafka message, TDengine consumer would consume two kind of messages.
            //
            // 1. meta
            // 2. data
            // 3. meta + data
            match message {
                MessageSet::Meta(meta) => {
                    let _raw = meta.as_raw_meta().await?;
                    // taos.write_meta(raw).await?;

                    // meta data can be write to an database seamlessly by raw or json (to sql).
                    let json = meta.as_json_meta().await?;
                    tracing::info!(count, batch.size = json.iter().len(), "{json:?}");
                    // assert!(json.iter().len() > 1, "json meta is batch");
                    for meta in &json {
                        let sql = meta.to_string();
                        tracing::debug!(count, "sql: {}", sql);
                        if let Err(err) = taos.exec(sql).await {
                            match err.code() {
                                Code::TAG_ALREADY_EXIST => log::trace!("tag already exists"),
                                Code::TAG_NOT_EXIST => log::trace!("tag not exist"),
                                Code::COLUMN_EXISTS => log::trace!("column already exists"),
                                Code::COLUMN_NOT_EXIST => log::trace!("column not exists"),
                                Code::INVALID_COLUMN_NAME => log::trace!("invalid column name"),
                                Code::MODIFIED_ALREADY => log::trace!("modified already done"),
                                Code::TABLE_NOT_EXIST => log::trace!("table does not exists"),
                                Code::STABLE_NOT_EXIST => log::trace!("stable does not exists"),
                                _ => {
                                    tracing::error!(count, "{}", err);
                                }
                            }
                        }
                    }
                }
                MessageSet::Data(data) => {
                    // data message may have more than one data block for various tables.
                    while let Some(_data) = data.fetch_block().await? {
                        // dbg!(data.table_name());
                        // dbg!(data);
                    }
                }
                _ => unreachable!(),
            }
            consumer.commit(offset).await?;
        }
    }
    // unsubscribe 返回前已收到服务端对应请求的完成应答。
    consumer.unsubscribe().await;

    taos.exec_many([
        "drop database ws_tmq_meta_batch2",
        "drop topic ws_tmq_meta_batch",
        "drop database ws_tmq_meta_batch",
    ])
    .await?;
    Ok(())
}

#[tokio::test]
async fn test_ws_tmq_meta() -> anyhow::Result<()> {
    use taos_query::prelude::*;
    let _ = tracing_subscriber::fmt()
        .with_file(true)
        .with_line_number(true)
        .with_max_level(tracing::Level::DEBUG)
        .compact()
        .try_init();

    let taos = TaosBuilder::from_dsn("taos://localhost:6041")?
        .build()
        .await?;
    taos.exec_many([
        "drop topic if exists ws_tmq_meta",
        "drop database if exists ws_tmq_meta",
        "create database ws_tmq_meta wal_retention_period 3600",
        "create topic ws_tmq_meta with meta as database ws_tmq_meta",
        "use ws_tmq_meta",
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
        // // kind 9: drop normal table
        // "drop table `table`",
        // // kind 10: drop child table
        // "drop table `tb2` `tb1`",
        // // kind 11: drop super table
        // "drop table `stb2`",
        // "drop table `stb1`",
    ])
    .await?;

    taos.exec_many([
        "drop database if exists ws_tmq_meta2",
        "create database if not exists ws_tmq_meta2 wal_retention_period 3600",
        "use ws_tmq_meta2",
    ])
    .await?;

    let builder =
        TmqBuilder::new("taos://localhost:6041?group.id=10&timeout=5s&auto.offset.reset=earliest")?;
    let mut consumer = builder.build_consumer().await?;
    consumer.subscribe(["ws_tmq_meta"]).await?;

    {
        let mut stream = consumer.stream();

        let mut count = 0;
        while let Some((offset, message)) = stream.try_next().await? {
            // Offset contains information for topic name, database name and vgroup id,
            //  similar to kafka topic/partition/offset.
            let _ = offset.topic();
            let _ = offset.database();
            let _ = offset.vgroup_id();
            count += 1;

            // Different to kafka message, TDengine consumer would consume two kind of messages.
            //
            // 1. meta
            // 2. data
            // 3. meta + data
            match message {
                MessageSet::Meta(meta) => {
                    let _raw = meta.as_raw_meta().await?;
                    // taos.write_meta(raw).await?;

                    // meta data can be write to an database seamlessly by raw or json (to sql).
                    let json = meta.as_json_meta().await?;
                    for meta in &json {
                        let sql = meta.to_string();
                        log::debug!("sql: {}", sql);
                        if let Err(err) = taos.exec(sql).await {
                            match err.code() {
                                Code::TAG_ALREADY_EXIST => log::trace!("tag already exists"),
                                Code::TAG_NOT_EXIST => log::trace!("tag not exist"),
                                Code::COLUMN_EXISTS => log::trace!("column already exists"),
                                Code::COLUMN_NOT_EXIST => log::trace!("column not exists"),
                                Code::INVALID_COLUMN_NAME => log::trace!("invalid column name"),
                                Code::MODIFIED_ALREADY => log::trace!("modified already done"),
                                Code::TABLE_NOT_EXIST => log::trace!("table does not exists"),
                                Code::STABLE_NOT_EXIST => log::trace!("stable does not exists"),
                                _ => {
                                    tracing::error!(count, "{}", err);
                                }
                            }
                        }
                    }
                }
                MessageSet::Data(data) => {
                    // data message may have more than one data block for various tables.
                    while let Some(_data) = data.fetch_block().await? {
                        // dbg!(data.table_name());
                        // dbg!(data);
                    }
                }
                _ => unreachable!(),
            }
            consumer.commit(offset).await?;
        }
    }
    // unsubscribe 返回前已收到服务端对应请求的完成应答。
    consumer.unsubscribe().await;

    taos.exec_many([
        "drop database ws_tmq_meta2",
        "drop topic ws_tmq_meta",
        "drop database ws_tmq_meta",
    ])
    .await?;
    Ok(())
}

#[test]
fn test_ws_tmq_meta_sync() -> anyhow::Result<()> {
    use taos_query::prelude::sync::*;
    // pretty_env_logger::formatted_builder()
    //     .filter_level(log::LevelFilter::Info)
    //     .init();

    let taos = TaosBuilder::from_dsn("ws://localhost:6041")?.build()?;
    taos.exec_many([
        "drop topic if exists ws_tmq_meta_sync",
        "drop database if exists ws_tmq_meta_sync",
        "create database ws_tmq_meta_sync wal_retention_period 3600",
        "create topic ws_tmq_meta_sync with meta as database ws_tmq_meta_sync",
        "use ws_tmq_meta_sync",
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
        // kind 9: drop normal table
        "drop table `table`",
        // kind 10: drop child table
        "drop table `tb2`, `tb1`",
        // kind 11: drop super table
        "drop table `stb2`",
        "drop table `stb1`",
    ])?;

    taos.exec_many([
        "drop database if exists ws_tmq_meta_sync2",
        "create database if not exists ws_tmq_meta_sync2 wal_retention_period 3600",
        "use ws_tmq_meta_sync2",
    ])?;

    let builder = TmqBuilder::new(
        "taos://localhost:6041?group.id=10&timeout=1000ms&auto.offset.reset=earliest",
    )?;
    let mut consumer = builder.build()?;
    consumer.subscribe(["ws_tmq_meta_sync"])?;

    let topics = consumer.list_topics();
    log::debug!("topics: {:?}", topics);

    let iter = consumer.iter_with_timeout(Timeout::from_secs(1));

    for msg in iter {
        let (offset, message) = msg?;
        // Offset contains information for topic name, database name and vgroup id,
        //  similar to kafka topic/partition/offset.
        let _ = offset.topic();
        let _ = offset.database();
        let _ = offset.vgroup_id();

        // Different to kafka message, TDengine consumer would consume two kind of messages.
        //
        // 1. meta
        // 2. data
        match message {
            MessageSet::Meta(meta) => {
                let _raw = meta.as_raw_meta()?;
                // taos.write_meta(raw)?;

                // meta data can be write to an database seamlessly by raw or json (to sql).
                let json = meta.as_json_meta()?;
                for meta in &json {
                    let sql = meta.to_string();
                    log::debug!("sql: {}", sql);
                    if let Err(err) = taos.exec(sql) {
                        match err.code() {
                            Code::TAG_ALREADY_EXIST => log::trace!("tag already exists"),
                            Code::TAG_NOT_EXIST => log::trace!("tag not exist"),
                            Code::COLUMN_EXISTS => log::trace!("column already exists"),
                            Code::COLUMN_NOT_EXIST => log::trace!("column not exists"),
                            Code::INVALID_COLUMN_NAME => log::trace!("invalid column name"),
                            Code::MODIFIED_ALREADY => log::trace!("modified already done"),
                            Code::TABLE_NOT_EXIST => log::trace!("table does not exists"),
                            Code::STABLE_NOT_EXIST => log::trace!("stable does not exists"),
                            _ => {
                                log::error!("{}", err);
                            }
                        }
                    }
                }
            }
            MessageSet::Data(data) => {
                // data message may have more than one data block for various tables.
                for block in data {
                    let _block = block?;
                    // dbg!(block.table_name());
                    // dbg!(block);
                }
            }
            _ => unreachable!(),
        }
        consumer.commit(offset)?;
    }

    // get assignments
    let assignments = consumer.assignments();
    log::debug!("assignments all: {:?}", assignments);

    if let Some(assignments) = assignments {
        for (topic, assignment_vec) in assignments {
            for assignment in assignment_vec {
                log::debug!("assignment: {:?} {:?}", topic, assignment);
                let vgroup_id = assignment.vgroup_id();
                let end = assignment.end();

                let position = consumer.position(&topic, vgroup_id);
                log::debug!("position: {:?}", position);
                let committed = consumer.committed(&topic, vgroup_id);
                log::debug!("committed: {:?}", committed);

                let res = consumer.offset_seek(&topic, vgroup_id, end);
                log::debug!("seek: {:?}", res);

                let position = consumer.position(&topic, vgroup_id);
                log::debug!("after seek position: {:?}", position);
                let committed = consumer.committed(&topic, vgroup_id);
                log::debug!("after seek committed: {:?}", committed);

                let res = consumer.commit_offset(&topic, vgroup_id, end);
                log::debug!("commit offset: {:?}", res);

                let position = consumer.position(&topic, vgroup_id);
                log::debug!("after commit offset position: {:?}", position);
                let committed = consumer.committed(&topic, vgroup_id);
                log::debug!("after commit offset committed: {:?}", committed);
            }
        }
    }

    // 显式等待异步退订完成，再执行资源清理。
    taos_query::block_in_place_or_global(taos_query::tmq::AsAsyncConsumer::unsubscribe(consumer));

    taos.exec_many([
        "drop database ws_tmq_meta_sync2",
        "drop topic ws_tmq_meta_sync",
        "drop database ws_tmq_meta_sync",
    ])?;
    Ok(())
}

#[test]
fn test_ws_tmq_metadata() -> anyhow::Result<()> {
    use taos_query::prelude::sync::*;
    // pretty_env_logger::formatted_builder()
    //     .filter_level(log::LevelFilter::Debug)
    //     .init();

    let taos = TaosBuilder::from_dsn("ws://localhost:6041")?.build()?;
    taos.exec_many([
        "drop topic if exists ws_tmq_meta_sync3",
        "drop database if exists ws_tmq_meta_sync3",
        "create database ws_tmq_meta_sync3 wal_retention_period 3600",
        "create topic ws_tmq_meta_sync3 with meta as database ws_tmq_meta_sync3",
        "use ws_tmq_meta_sync3",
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
        // kind 9: drop normal table
        "drop table `table`",
        // kind 10: drop child table
        "drop table `tb2`, `tb1`",
        // kind 11: drop super table
        "drop table `stb2`",
        "drop table `stb1`",
    ])?;

    taos.exec_many([
        "drop database if exists ws_tmq_meta_sync32",
        "create database if not exists ws_tmq_meta_sync32 wal_retention_period 3600",
        "use ws_tmq_meta_sync32",
    ])?;

    let builder = TmqBuilder::new(
        "taos://localhost:6041?group.id=10&timeout=1000ms&auto.offset.reset=earliest",
    )?;
    let mut consumer = builder.build()?;
    consumer.subscribe(["ws_tmq_meta_sync3"])?;

    let iter = consumer.iter_with_timeout(Timeout::from_secs(1));

    for msg in iter {
        let (offset, message) = msg?;
        // Offset contains information for topic name, database name and vgroup id,
        //  similar to kafka topic/partition/offset.
        let _ = offset.topic();
        let _ = offset.database();
        let _ = offset.vgroup_id();

        // Different to kafka message, TDengine consumer would consume two kind of messages.
        //
        // 1. meta
        // 2. data
        match message {
            MessageSet::Meta(meta) => {
                let _raw = meta.as_raw_meta()?;
                // taos.write_meta(raw)?;

                // meta data can be write to an database seamlessly by raw or json (to sql).
                let json = meta.as_json_meta()?;
                for json in &json {
                    let sql = json.to_string();
                    log::debug!("sql: {}", sql);
                    if let Err(err) = taos.exec(sql) {
                        match err.code() {
                            Code::TAG_ALREADY_EXIST => log::trace!("tag already exists"),
                            Code::TAG_NOT_EXIST => log::trace!("tag not exist"),
                            Code::COLUMN_EXISTS => log::trace!("column already exists"),
                            Code::COLUMN_NOT_EXIST => log::trace!("column not exists"),
                            Code::INVALID_COLUMN_NAME => log::trace!("invalid column name"),
                            Code::MODIFIED_ALREADY => log::trace!("modified already done"),
                            Code::TABLE_NOT_EXIST => log::trace!("table does not exists"),
                            Code::STABLE_NOT_EXIST => log::trace!("stable does not exists"),
                            _ => {
                                log::error!("{}", err);
                            }
                        }
                    }
                }
            }
            MessageSet::Data(data) => {
                // data message may have more than one data block for various tables.
                for block in data {
                    let _block = block?;
                    // dbg!(block.table_name());
                    // dbg!(block);
                }
            }
            _ => unreachable!(),
        }
        consumer.commit(offset)?;
    }
    // 显式等待异步退订完成，再执行资源清理。
    taos_query::block_in_place_or_global(taos_query::tmq::AsAsyncConsumer::unsubscribe(consumer));

    taos.exec_many([
        "drop database ws_tmq_meta_sync32",
        "drop topic ws_tmq_meta_sync3",
        "drop database ws_tmq_meta_sync3",
    ])?;
    Ok(())
}

#[cfg(feature = "rustls")]
#[tokio::test]
async fn test_consumer_cloud() -> anyhow::Result<()> {
    use taos_query::prelude::*;
    std::env::set_var("RUST_LOG", "debug");
    // let _ = pretty_env_logger::formatted_builder()
    //     .filter_level(log::LevelFilter::Debug)
    //     .try_init();
    let dsn = std::env::var("TDENGINE_ClOUD_DSN");
    if dsn.is_err() {
        println!("Skip test when not in cloud");
        return Ok(());
    }
    let dsn = dsn.unwrap();

    let taos = TaosBuilder::from_dsn(&dsn)?.build().await?;
    taos.exec_many([
        "drop topic if exists ws_tmq_meta",
        "drop database if exists ws_tmq_meta",
        "create database ws_tmq_meta wal_retention_period 3600",
        "create topic ws_tmq_meta with meta as database ws_tmq_meta",
        "use ws_tmq_meta",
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
        "drop database if exists ws_tmq_meta2",
        "create database if not exists ws_tmq_meta2 wal_retention_period 3600",
        "use ws_tmq_meta2",
    ])
    .await?;

    let builder = TmqBuilder::new(&dsn)?;
    let mut consumer = builder.build_consumer().await?;
    consumer.subscribe(["ws_tmq_meta"]).await?;

    {
        let mut stream = consumer.stream();

        while let Some((offset, message)) = stream.try_next().await? {
            // Offset contains information for topic name, database name and vgroup id,
            //  similar to kafka topic/partition/offset.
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
                        log::debug!("sql: {}", sql);
                        if let Err(err) = taos.exec(sql).await {
                            match err.code() {
                                Code::TAG_ALREADY_EXIST => log::trace!("tag already exists"),
                                Code::TAG_NOT_EXIST => log::trace!("tag not exist"),
                                Code::COLUMN_EXISTS => log::trace!("column already exists"),
                                Code::COLUMN_NOT_EXIST => log::trace!("column not exists"),
                                Code::INVALID_COLUMN_NAME => log::trace!("invalid column name"),
                                Code::MODIFIED_ALREADY => log::trace!("modified already done"),
                                Code::TABLE_NOT_EXIST => log::trace!("table does not exists"),
                                Code::STABLE_NOT_EXIST => log::trace!("stable does not exists"),
                                _ => {
                                    log::error!("{}", err);
                                }
                            }
                        }
                    }
                }
                MessageSet::Data(data) => {
                    // data message may have more than one data block for various tables.
                    while let Some(_data) = data.fetch_block().await? {
                        // dbg!(data);
                    }
                }
                _ => unreachable!(),
            }
            consumer.commit(offset).await?;
        }
    }
    // unsubscribe 返回前已收到服务端对应请求的完成应答。
    consumer.unsubscribe().await;

    taos.exec_many([
        "drop database ws_tmq_meta2",
        "drop topic ws_tmq_meta",
        "drop database ws_tmq_meta",
    ])
    .await?;
    Ok(())
}
