use super::delivery::{Delivery, ALTERATIONS, CREATED_TABLES};

use std::str::FromStr;

use crate::{TaosBuilder, TmqBuilder};

#[tokio::test]
async fn test_ws_tmq_meta() -> taos_query::RawResult<()> {
    // pretty_env_logger::formatted_timed_builder()
    //     .filter_level(log::LevelFilter::Debug)
    //     .init();
    use taos_query::prelude::*;
    let dsn = std::env::var("TEST_DSN").unwrap_or("taos+ws://localhost:6041".to_string());
    let mut dsn = Dsn::from_str(&dsn)?;

    let taos = TaosBuilder::from_dsn(&dsn)?.build().await?;

    let db = "ws_abc1";

    taos.exec(format!("drop topic if exists {db}")).await?;
    taos.exec(format!("drop database if exists {db}")).await?;

    taos.exec(format!(
        "create database if not exists {db} wal_retention_period 3600"
    ))
    .await?;

    taos.exec_many([
        "create topic ws_abc1 with meta as database ws_abc1",
        "use ws_abc1",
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
    ])
    .await?;

    taos.exec_many([
        "drop database if exists db2",
        "create database if not exists db2 wal_retention_period 3600",
        "use db2",
    ])
    .await?;

    dsn.params.insert("group.id".to_string(), "abc".to_string());

    dsn.params
        .insert("auto.offset.reset".to_string(), "earliest".to_string());

    let builder = TmqBuilder::from_dsn(&dsn)?;
    let mut consumer = builder.build().await?;
    consumer.subscribe(["ws_abc1"]).await?;
    assert_eq!(consumer.list_topics().await?, vec!["ws_abc1".to_string()]);

    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        // 源表已在订阅前删除，不能要求其历史数据仍可投递。
        // 完成条件是全部预期 CREATE/ALTER/DROP；收到的数据块仍读取并提交。
        let mut delivery = Delivery::new(
            &[],
            CREATED_TABLES,
            ALTERATIONS,
            &["table", "tb2", "tb1", "stb2", "stb1"],
        );

        // 只有全部预期元数据处理并提交后才结束，空轮询仍视为失败。
        while !delivery.is_complete() {
            let (offset, message) = consumer
                .recv_timeout(Timeout::from_secs(30))
                .await?
                .unwrap_or_else(|| panic!("incomplete TMQ delivery: {delivery:?}"));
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
                    let raw = meta.as_raw_meta().await?;
                    taos.write_raw_meta(&raw).await?;

                    // meta data can be write to an database seamlessly by raw or json (to sql).
                    let json = meta.as_json_meta().await?;
                    delivery.record_meta(&json);
                    for unit in &json {
                        let sql = unit.to_string();
                        if let Err(err) = taos.exec(sql).await {
                            println!("maybe error: {}", err);
                        }
                    }
                }
                MessageSet::Data(data) => {
                    // data message may have more than one data block for various tables.
                    while let Some(data) = data.fetch_raw_block().await? {
                        dbg!(data.table_name());
                        dbg!(data);
                    }
                }
                MessageSet::MetaData(meta, data) => {
                    let raw = meta.as_raw_meta().await?;
                    taos.write_raw_meta(&raw).await?;

                    // meta data can be write to an database seamlessly by raw or json (to sql).
                    let json = meta.as_json_meta().await?;
                    delivery.record_meta(&json);
                    for unit in &json {
                        let sql = unit.to_string();
                        if let Err(err) = taos.exec(sql).await {
                            println!("maybe error: {}", err);
                        }
                    }
                    // data message may have more than one data block for various tables.
                    while let Some(data) = data.fetch_raw_block().await? {
                        dbg!(data.table_name());
                        dbg!(data);
                    }
                }
            }
            consumer.commit(offset).await?;
        }
        Ok::<(), taos_query::RawError>(())
    })
    .await
    .expect("TMQ delivery did not finish within 60s")?;
    consumer.unsubscribe().await;

    taos.exec_many([
        "drop database db2",
        "drop topic ws_abc1",
        "drop database ws_abc1",
    ])
    .await?;
    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_tmq() -> taos_query::RawResult<()> {
    // pretty_env_logger::formatted_timed_builder()
    //     .filter_level(log::LevelFilter::Info)
    //     .init();

    use taos_query::prelude::*;
    // let dsn = std::env::var("TEST_DSN").unwrap_or("taos://localhost:6030".to_string());
    let dsn = "taos://localhost:6030".to_string();
    log::info!("dsn: {}", dsn);
    let mut dsn = Dsn::from_str(&dsn)?;

    let taos = TaosBuilder::from_dsn(&dsn)?.build().await?;
    taos.exec_many([
        "drop topic if exists ws_abc1",
        "drop database if exists ws_abc1",
        "create database ws_abc1 wal_retention_period 3600",
        "create topic ws_abc1 with meta as database ws_abc1",
        "use ws_abc1",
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
        // "drop table `table`",
        // kind 10: drop child table
        // "drop table `tb2`, `tb1`",
        // kind 11: drop super table
        // "drop table `stb2`",
        // "drop table `stb1`",
    ])
    .await?;

    taos.exec_many([
        "drop database if exists db2",
        "create database if not exists db2 wal_retention_period 3600",
        "use db2",
    ])
    .await?;

    dsn.params.insert("group.id".to_string(), "abc".to_string());

    dsn.params
        .insert("auto.offset.reset".to_string(), "earliest".to_string());

    let builder = TmqBuilder::from_dsn(&dsn)?;
    let mut consumer = builder.build().await?;
    consumer.subscribe(["ws_abc1"]).await?;
    assert_eq!(consumer.list_topics().await?, vec!["ws_abc1".to_string()]);

    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        let mut delivery =
            Delivery::new(&[("tb0", 1), ("tb1", 1)], CREATED_TABLES, ALTERATIONS, &[]);

        // 所有生产 SQL 已返回，订阅已确认；只有完整投递并提交后才结束。
        while !delivery.is_complete() {
            let (offset, message) = consumer
                .recv_timeout(Timeout::from_secs(30))
                .await?
                .unwrap_or_else(|| panic!("incomplete TMQ delivery: {delivery:?}"));
            // Offset contains information for topic name, database name and vgroup id,
            //  similar to kafka topic/partition/offset.
            let topic: &str = offset.topic();
            let database = offset.database();
            let vgroup_id = offset.vgroup_id();
            log::debug!(
                "topic: {}, database: {}, vgroup_id: {}",
                topic,
                database,
                vgroup_id
            );

            // Different to kafka message, TDengine consumer would consume two kind of messages.
            //
            // 1. meta
            // 2. data
            match message {
                MessageSet::Meta(meta) => {
                    log::debug!("Meta");
                    let raw = meta.as_raw_meta().await?;
                    taos.write_raw_meta(&raw).await?;

                    // meta data can be write to an database seamlessly by raw or json (to sql).
                    let json = meta.as_json_meta().await?;
                    delivery.record_meta(&json);
                    for unit in &json {
                        let sql = unit.to_string();
                        if let Err(err) = taos.exec(sql).await {
                            println!("maybe error: {}", err);
                        }
                    }
                }
                MessageSet::Data(data) => {
                    log::debug!("Data");
                    // data message may have more than one data block for various tables.
                    while let Some(data) = data.fetch_raw_block().await? {
                        delivery.record_block(&data);
                        log::debug!("table_name: {:?}", data.table_name());
                        log::debug!("data: {:?}", data);
                    }
                }
                MessageSet::MetaData(meta, data) => {
                    log::debug!("MetaData");
                    let raw = meta.as_raw_meta().await?;
                    taos.write_raw_meta(&raw).await?;

                    // meta data can be write to an database seamlessly by raw or json (to sql).
                    let json = meta.as_json_meta().await?;
                    delivery.record_meta(&json);
                    for unit in &json {
                        let sql = unit.to_string();
                        if let Err(err) = taos.exec(sql).await {
                            println!("maybe error: {}", err);
                        }
                    }
                    // data message may have more than one data block for various tables.
                    while let Some(data) = data.fetch_raw_block().await? {
                        delivery.record_block(&data);
                        log::debug!("table_name: {:?}", data.table_name());
                        log::debug!("data: {:?}", data);
                    }
                }
            }
            consumer.commit(offset).await?;
        }
        Ok::<(), taos_query::RawError>(())
    })
    .await
    .expect("TMQ delivery did not finish within 60s")?;

    let assignments = consumer.assignments().await.unwrap();
    log::debug!("assignments: {:?}", assignments);

    // seek offset
    for topic_vec_assignment in assignments {
        let topic = &topic_vec_assignment.0;
        let vec_assignment = topic_vec_assignment.1;
        for assignment in vec_assignment {
            let vgroup_id = assignment.vgroup_id();
            let current = assignment.current_offset();
            let begin = assignment.begin();
            let end = assignment.end();
            log::debug!(
                "topic: {}, vgroup_id: {}, current offset: {} begin {}, end: {}",
                topic,
                vgroup_id,
                current,
                begin,
                end
            );
            let res = consumer.offset_seek(topic, vgroup_id, end).await;
            if res.is_err() {
                log::error!("seek offset error: {:?}", res);
                let a = consumer.assignments().await.unwrap();
                log::error!("assignments: {:?}", a);
                // panic!()
            }
        }

        let topic_assignment = consumer.topic_assignment(topic).await;
        log::debug!("topic assignment: {:?}", topic_assignment);
    }

    // after seek offset
    let assignments = consumer.assignments().await.unwrap();
    log::debug!("after seek offset assignments: {:?}", assignments);

    consumer.unsubscribe().await;

    taos.exec_many([
        "drop database db2",
        "drop topic ws_abc1",
        "drop database ws_abc1",
    ])
    .await?;
    Ok(())
}

#[tokio::test]
async fn test_ws_tmq() -> taos_query::RawResult<()> {
    // pretty_env_logger::formatted_timed_builder()
    // .filter_level(log::LevelFilter::Info)
    // .init();

    use taos_query::prelude::*;
    // let dsn = std::env::var("TEST_DSN").unwrap_or("taos://localhost:6030".to_string());
    let dsn = "taosws://localhost:6041".to_string();
    log::info!("dsn: {}", dsn);
    let mut dsn = Dsn::from_str(&dsn)?;

    let taos = TaosBuilder::from_dsn(&dsn)?.build().await?;

    let db = "ws_tmq_1";
    let db2 = "ws_tmq_1_dest";

    taos.exec_many([
        format!("drop topic if exists {db}").as_str(),
        format!("drop database if exists {db}").as_str(),
        format!("create database {db} wal_retention_period 1").as_str(),
        format!("create topic {db} with meta as database {db}").as_str(),
        format!("use {db}").as_str(),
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
    ])
    .await?;

    taos.exec_many([
        format!("drop database if exists {db2}"),
        format!("create database if not exists {db2} wal_retention_period 1"),
        format!("use {db2}"),
    ])
    .await?;

    dsn.params.insert("group.id".to_string(), "abc".to_string());

    dsn.params
        .insert("auto.offset.reset".to_string(), "earliest".to_string());

    let builder = TmqBuilder::from_dsn(&dsn)?;
    let mut consumer = builder.build().await?;
    consumer.subscribe([db]).await?;
    assert_eq!(consumer.list_topics().await?, vec![db.to_string()]);

    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        let mut delivery = Delivery::new(&[("tb0", 1), ("tb1", 1)], CREATED_TABLES, &[], &[]);

        // 所有生产 SQL 已返回，订阅已确认；只有完整投递并提交后才结束。
        while !delivery.is_complete() {
            let (offset, message) = consumer
                .recv_timeout(Timeout::from_secs(30))
                .await?
                .unwrap_or_else(|| panic!("incomplete TMQ delivery: {delivery:?}"));
            // Offset contains information for topic name, database name and vgroup id,
            //  similar to kafka topic/partition/offset.
            let topic: &str = offset.topic();
            let database = offset.database();
            let vgroup_id = offset.vgroup_id();
            log::debug!(
                "topic: {}, database: {}, vgroup_id: {}",
                topic,
                database,
                vgroup_id
            );

            // Different to kafka message, TDengine consumer would consume two kind of messages.
            //
            // 1. meta
            // 2. data
            match message {
                MessageSet::Meta(meta) => {
                    log::debug!("Meta");
                    let raw = meta.as_raw_meta().await?;
                    taos.write_raw_meta(&raw).await?;

                    // meta data can be write to an database seamlessly by raw or json (to sql).
                    let json = meta.as_json_meta().await?;
                    delivery.record_meta(&json);
                    for unit in &json {
                        let sql = unit.to_string();
                        // dbg!(&sql);
                        if let Err(err) = taos.exec(sql).await {
                            log::error!("meta error: {}", err);
                        }
                    }
                }
                MessageSet::Data(data) => {
                    log::debug!("Data");
                    // data message may have more than one data block for various tables.
                    while let Some(data) = data.fetch_raw_block().await? {
                        delivery.record_block(&data);
                        log::debug!("table_name: {:?}", data.table_name());
                        log::debug!("data: {:?}", data);
                    }
                }
                MessageSet::MetaData(meta, data) => {
                    log::debug!("MetaData");
                    let raw = meta.as_raw_meta().await?;
                    taos.write_raw_meta(&raw).await?;

                    // meta data can be write to an database seamlessly by raw or json (to sql).
                    let json = meta.as_json_meta().await?;
                    delivery.record_meta(&json);
                    for unit in &json {
                        let sql = unit.to_string();
                        if let Err(err) = taos.exec(sql).await {
                            println!("metadata error: {}", err);
                        }
                    }
                    // data message may have more than one data block for various tables.
                    while let Some(data) = data.fetch_raw_block().await? {
                        delivery.record_block(&data);
                        log::debug!("table_name: {:?}", data.table_name());
                        log::debug!("data: {:?}", data);
                    }
                }
            }
            consumer.commit(offset).await?;
        }
        Ok::<(), taos_query::RawError>(())
    })
    .await
    .expect("TMQ delivery did not finish within 60s")?;

    let assignments = consumer.assignments().await.unwrap();
    // dbg!(&assignments);
    log::info!("assignments: {:?}", assignments);

    // seek offset
    for topic_vec_assignment in assignments {
        let topic = &topic_vec_assignment.0;
        let vec_assignment = topic_vec_assignment.1;
        for assignment in vec_assignment {
            let vgroup_id = assignment.vgroup_id();
            let current = assignment.current_offset();
            let begin = assignment.begin();
            let end = assignment.end();
            log::info!(
                "topic: {}, vgroup_id: {}, current offset: {} begin {}, end: {}",
                topic,
                vgroup_id,
                current,
                begin,
                end
            );
            let res = consumer.offset_seek(topic, vgroup_id, end).await;
            if res.is_err() {
                log::error!("seek offset error: {:?}", res);
                let a = consumer.assignments().await.unwrap();
                log::error!("assignments: {:?}", a);
                // panic!()
            }
        }

        let topic_assignment = consumer.topic_assignment(topic).await;
        log::info!("topic assignment: {:?}", topic_assignment);
    }

    // after seek offset
    let assignments = consumer.assignments().await.unwrap();
    log::info!("after seek offset assignments: {:?}", assignments);

    consumer.unsubscribe().await;

    taos.exec_many([
        format!("drop database {db2}"),
        format!("drop topic {db}"),
        format!("drop database {db}"),
    ])
    .await?;
    Ok(())
}

#[tokio::test]
async fn test_ws_raw_block_table_name() -> taos_query::RawResult<()> {
    // pretty_env_logger::formatted_timed_builder()
    // .filter_level(log::LevelFilter::Info)
    // .init();

    use taos_query::prelude::*;
    // let dsn = std::env::var("TEST_DSN").unwrap_or("taos://localhost:6030".to_string());
    let dsn = "taosws://localhost:6041".to_string();
    log::info!("dsn: {}", dsn);
    let mut dsn = Dsn::from_str(&dsn)?;

    let taos = TaosBuilder::from_dsn(&dsn)?.build().await?;

    let db = "ws_tmq_block_1";
    let db2 = "ws_tmq_block_1_dest";

    taos.exec_many([
        format!("drop topic if exists {db}").as_str(),
        format!("drop database if exists {db}").as_str(),
        format!("create database {db} wal_retention_period 1").as_str(),
        format!("create topic {db} with meta as database {db}").as_str(),
        format!("use {db}").as_str(),
        // kind 1: create super table using all types
        "create table stb1(ts timestamp, c1 bool, c2 tinyint, c3 smallint, c4 int, c5 bigint,\
        c6 timestamp, c7 float, c8 double, c9 varchar(10), c10 nchar(16),\
        c11 tinyint unsigned, c12 smallint unsigned, c13 int unsigned, c14 bigint unsigned)\
        tags(t1 json)",
        // kind 2: create child table with json tag
        "create table tb0 using stb1 tags('{\"name\":\"value\"}')",
        "insert into tb0 values(now, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL)",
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
    ])
    .await?;

    taos.exec_many([
        format!("drop database if exists {db2}"),
        format!("create database if not exists {db2} wal_retention_period 1"),
        format!("use {db2}"),
    ])
    .await?;

    dsn.params.insert("group.id".to_string(), "abc".to_string());

    dsn.params
        .insert("auto.offset.reset".to_string(), "earliest".to_string());

    let builder = TmqBuilder::from_dsn(&dsn)?;
    let mut consumer = builder.build().await?;
    consumer.subscribe([db]).await?;
    assert_eq!(consumer.list_topics().await?, vec![db.to_string()]);

    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        let mut delivery = Delivery::new(
            &[("tb0", 1)],
            &["stb1", "tb0", "stb2", "tb2", "tb3", "table"],
            &[],
            &[],
        );

        // 所有生产 SQL 已返回，订阅已确认；只有完整投递并提交后才结束。
        while !delivery.is_complete() {
            let (offset, message) = consumer
                .recv_timeout(Timeout::from_secs(30))
                .await?
                .unwrap_or_else(|| panic!("incomplete TMQ delivery: {delivery:?}"));
            let topic: &str = offset.topic();
            let database = offset.database();
            let vgroup_id = offset.vgroup_id();
            log::debug!(
                "topic: {}, database: {}, vgroup_id: {}",
                topic,
                database,
                vgroup_id
            );

            match message {
                MessageSet::Meta(meta) => {
                    log::debug!("Meta");
                    let raw = meta.as_raw_meta().await?;
                    taos.write_raw_meta(&raw).await?;

                    let json = meta.as_json_meta().await?;
                    delivery.record_meta(&json);
                    for unit in &json {
                        let sql = unit.to_string();
                        // dbg!(&sql);
                        if let Err(err) = taos.exec(sql).await {
                            log::error!("meta error: {}", err);
                        }
                    }
                }
                MessageSet::Data(data) => {
                    log::info!("Data");
                    // data message may have more than one data block for various tables.
                    while let Some(data) = data.fetch_raw_block().await? {
                        delivery.record_block(&data);
                        log::info!("table_name: {:?}", data.table_name());
                        assert_eq!(data.table_name(), Some("tb0"));
                        log::info!("data: {}", data.pretty_format());
                        assert!(data
                            .pretty_format()
                            .to_string()
                            .contains("table name \"tb0\""));
                    }
                }
                MessageSet::MetaData(meta, data) => {
                    log::info!("MetaData");
                    let raw = meta.as_raw_meta().await?;
                    taos.write_raw_meta(&raw).await?;

                    // meta data can be write to an database seamlessly by raw or json (to sql).
                    let json = meta.as_json_meta().await?;
                    delivery.record_meta(&json);
                    for unit in &json {
                        let sql = unit.to_string();
                        if let Err(err) = taos.exec(sql).await {
                            println!("metadata error: {}", err);
                        }
                    }
                    // data message may have more than one data block for various tables.
                    while let Some(data) = data.fetch_raw_block().await? {
                        delivery.record_block(&data);
                        assert_eq!(data.table_name(), Some("tb0"));
                        assert!(data
                            .pretty_format()
                            .to_string()
                            .contains("table name \"tb0\""));
                        log::info!("MetaData table_name: {:?}", data.table_name());
                        log::info!("MetaData data: {:?}", data);
                    }
                }
            }
            consumer.commit(offset).await?;
        }
        Ok::<(), taos_query::RawError>(())
    })
    .await
    .expect("TMQ delivery did not finish within 60s")?;

    consumer.unsubscribe().await;

    taos.exec_many([
        format!("drop database {db2}"),
        format!("drop topic {db}"),
        format!("drop database {db}"),
    ])
    .await?;
    Ok(())
}
