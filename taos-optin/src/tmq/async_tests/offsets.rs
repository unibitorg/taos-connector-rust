mod cases {
    use super::super::*;

    #[tokio::test]
    async fn test_tmq_committed() -> anyhow::Result<()> {
        use taos_query::prelude::*;

        let mut dsn = "tmq://localhost:6030?".to_string();
        tracing::info!("dsn: {}", dsn);

        let taos = crate::TaosBuilder::from_dsn(&dsn)?.build().await?;

        let source = "tmq_source_1";
        let target = "tmq_target_1";

        taos.exec_many([
            format!("drop topic if exists {source}").as_str(),
            format!("drop database if exists {source}").as_str(),
            format!("create database {source} wal_retention_period 3600").as_str(),
            format!("create topic {source} with meta as database {source}").as_str(),
            format!("use {source}").as_str(),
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
            // ***** we can not drop table, for the table will be checked later by desc tablename
            // // kind 9: drop normal table
            // "drop table `table`",
            // // kind 10: drop child table
            // "drop table `tb2`, `tb1`",
            // // kind 11: drop super table
            // "drop table `stb2`",
            // "drop table `stb1`",
        ])
        .await?;

        taos.exec_many([
            format!("drop database if exists {target}").as_str(),
            format!("create database if not exists {target} wal_retention_period 3600").as_str(),
            format!("use {target}").as_str(),
        ])
        .await?;

        dsn.push_str("&group.id=10&timeout=1000ms&auto.offset.reset=earliest");
        let builder = TmqBuilder::from_dsn(&dsn)?;

        let mut consumer = builder.build().await?;

        let topics = consumer.list_topics().await?;
        tracing::debug!("topics before subcribe:{:?}", topics);

        consumer.subscribe([source]).await?;

        let topics = consumer.list_topics().await?;
        tracing::debug!("topics after subcribe:{:?}", topics);

        {
            let mut stream = consumer.stream_with_timeout(Timeout::from_secs(1));

            while let Some((offset, message)) = stream.try_next().await? {
                // Offset contains information for topic name, database name and vgroup id,
                //  similar to kafka topic/partition/offset.
                let topic: &str = offset.topic();
                let database = offset.database();
                let vgroup_id = offset.vgroup_id();
                tracing::debug!(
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
                        tracing::debug!("Meta");
                        let raw = meta.as_raw_meta().await?;
                        taos.write_raw_meta(&raw).await?;

                        // meta data can be write to an database seamlessly by raw or json (to sql).
                        let json = meta.as_json_meta().await?;
                        for meta in &json {
                            let sql = meta.to_string();
                            if let Err(err) = taos.exec(sql).await {
                                println!("maybe error: {}", err);
                            }
                        }
                    }
                    MessageSet::Data(data) => {
                        tracing::debug!("Data");
                        // data message may have more than one data block for various tables.
                        while let Some(data) = data.fetch_raw_block().await? {
                            tracing::debug!("table_name: {:?}", data.table_name());
                            tracing::debug!("data: {:?}", data);
                        }
                    }
                    MessageSet::MetaData(meta, data) => {
                        tracing::debug!("MetaData");
                        let raw = meta.as_raw_meta().await?;
                        taos.write_raw_meta(&raw).await?;

                        // meta data can be write to an database seamlessly by raw or json (to sql).
                        let json = meta.as_json_meta().await?;
                        let sql = json.iter().next().unwrap().to_string();
                        if let Err(err) = taos.exec(sql).await {
                            println!("maybe error: {}", err);
                        }
                        // data message may have more than one data block for various tables.
                        while let Some(data) = data.fetch_raw_block().await? {
                            tracing::debug!("table_name: {:?}", data.table_name());
                            tracing::debug!("data: {:?}", data);
                        }
                    }
                }
                let committed = consumer.committed(topic, vgroup_id).await;
                tracing::debug!("committed: {:?} vgroup_id: {}", committed, vgroup_id);

                let pos = consumer.position(topic, vgroup_id).await;
                tracing::debug!("position: {:?} vgroup_id: {}", pos, vgroup_id);

                consumer.commit(offset).await?;
            }
        }

        let assignments = consumer.assignments().await.unwrap();
        tracing::debug!("assignments: {:?}", assignments);

        // seek offset
        for topic_vec_assignment in assignments {
            let topic = &topic_vec_assignment.0;
            let vec_assignment = topic_vec_assignment.1;
            for assignment in vec_assignment {
                let vgroup_id = assignment.vgroup_id();
                let current = assignment.current_offset();
                let begin = assignment.begin();
                let end = assignment.end();
                tracing::debug!(
                    "topic: {}, vgroup_id: {}, current offset: {} begin {}, end: {}",
                    topic,
                    vgroup_id,
                    current,
                    begin,
                    end
                );

                let committed = consumer.committed(topic, vgroup_id).await;
                tracing::debug!(
                    "before commit_offset committed: {:?} vgroup_id: {}",
                    committed,
                    vgroup_id
                );

                let pos = consumer.position(topic, vgroup_id).await;
                tracing::debug!(
                    "before commit_offset position: {:?} vgroup_id: {}",
                    pos,
                    vgroup_id
                );

                let res = consumer.commit_offset(topic, vgroup_id, end).await;

                let committed = consumer.committed(topic, vgroup_id).await;
                tracing::debug!(
                    "after commit_offset committed: {:?} vgroup_id: {}",
                    committed,
                    vgroup_id
                );

                let pos = consumer.position(topic, vgroup_id).await;
                tracing::debug!(
                    "after commit_offset position: {:?} vgroup_id: {}",
                    pos,
                    vgroup_id
                );

                if res.is_err() {
                    tracing::error!("seek offset error: {:?}", res);
                    let a = consumer.assignments().await.unwrap();
                    tracing::error!("assignments: {:?}", a);
                }

                // commit offset out of range, expect error

                let res = consumer.commit_offset(topic, vgroup_id, end + 1).await;

                let committed = consumer.committed(topic, vgroup_id).await;
                tracing::info!(
                    "after commit_offset committed: {:?} vgroup_id: {}",
                    committed,
                    vgroup_id
                );

                let pos = consumer.position(topic, vgroup_id).await;
                tracing::info!(
                    "after commit_offset position: {:?} vgroup_id: {}",
                    pos,
                    vgroup_id
                );

                if res.is_err() {
                    tracing::error!("seek offset error: {:?}", res);
                    let a = consumer.assignments().await.unwrap();
                    tracing::error!("assignments: {:?}", a);
                }
            }

            let topic_assignment = consumer.topic_assignment(topic).await;
            tracing::debug!("topic assignment: {:?}", topic_assignment);
        }

        // after seek offset
        let assignments = consumer.assignments().await.unwrap();
        tracing::debug!("after seek offset assignments: {:?}", assignments);

        consumer.unsubscribe().await;

        tokio::time::sleep(Duration::from_secs(1)).await;

        taos.exec_many([
            format!("drop database {target}").as_str(),
            format!("drop topic {source}").as_str(),
            format!("drop database {source}").as_str(),
        ])
        .await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_tmq_offset() -> anyhow::Result<()> {
        use taos_query::prelude::*;

        let mut dsn = "tmq://localhost:6030?offset=10:20,11:40".to_string();
        tracing::info!("dsn: {}", dsn);

        let taos = crate::TaosBuilder::from_dsn(&dsn)?.build().await?;
        taos.exec_many([
            "drop topic if exists ws_abc1",
            "drop database if exists ws_abc1",
            "create database ws_abc1 wal_retention_period 3600",
            "create topic ws_abc1 with meta as database ws_abc1",
            "use ws_abc1",
            // kind 1: create super table using all types
            "create table stb1(ts timestamp, c1 bool, c2 tinyint, c3 smallint, c4 int, c5 bigint, \
            c6 timestamp, c7 float, c8 double, c9 varchar(10), c10 nchar(16), \
            c11 tinyint unsigned, c12 smallint unsigned, c13 int unsigned, c14 bigint unsigned) \
            tags(t1 json)",
            // kind 2: create child table with json tag
            "create table tb0 using stb1 tags('{\"name\":\"value\"}')",
            "create table tb1 using stb1 tags(NULL)",
            "insert into tb0 values(now, NULL, NULL, NULL, NULL, NULL, NULL, \
            NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
            tb1 values(now, true, -2, -3, -4, -5, \
            '2022-02-02 02:02:02.222', -0.1, -0.12345678910, 'abc 和我', 'Unicode + 涛思', \
            254, 65534, 1, 1)",
            // kind 3: create super table with all types except json (especially for tags)
            "create table stb2(ts timestamp, c1 bool, c2 tinyint, c3 smallint, c4 int, c5 bigint, \
            c6 timestamp, c7 float, c8 double, c9 varchar(10), c10 nchar(10), \
            c11 tinyint unsigned, c12 smallint unsigned, c13 int unsigned, c14 bigint unsigned) \
            tags(t1 bool, t2 tinyint, t3 smallint, t4 int, t5 bigint, \
            t6 timestamp, t7 float, t8 double, t9 varchar(10), t10 nchar(16), \
            t11 tinyint unsigned, t12 smallint unsigned, t13 int unsigned, t14 bigint unsigned)",
            // kind 4: create child table with all types except json
            "create table tb2 using stb2 tags(true, -2, -3, -4, -5, \
            '2022-02-02 02:02:02.222', -0.1, -0.12345678910, 'abc 和我', 'Unicode + 涛思', \
            254, 65534, 1, 1)",
            "create table tb3 using stb2 tags( NULL, NULL, NULL, NULL, NULL, \
            NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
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

        dsn.push_str("&group.id=10&timeout=1000ms&auto.offset.reset=earliest");
        let builder = TmqBuilder::from_dsn(&dsn)?;
        let mut consumer = builder.build().await?;
        consumer.subscribe(["ws_abc1"]).await?;

        {
            let mut stream = consumer.stream_with_timeout(Timeout::from_secs(1));

            while let Some((offset, message)) = stream.try_next().await? {
                // Offset contains information for topic name, database name and vgroup id,
                //  similar to kafka topic/partition/offset.
                let topic: &str = offset.topic();
                let database = offset.database();
                let vgroup_id = offset.vgroup_id();
                tracing::debug!(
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
                        tracing::debug!("Meta");
                        let raw = meta.as_raw_meta().await?;
                        taos.write_raw_meta(&raw).await?;

                        // meta data can be write to an database seamlessly by raw or json (to sql).
                        let json = meta.as_json_meta().await?;
                        for meta in json {
                            let sql = meta.to_string();
                            if let Err(err) = taos.exec(sql).await {
                                println!("maybe error: {}", err);
                            }
                        }
                    }
                    MessageSet::Data(data) => {
                        tracing::debug!("Data");
                        // data message may have more than one data block for various tables.
                        while let Some(data) = data.fetch_raw_block().await? {
                            tracing::debug!("table_name: {:?}", data.table_name());
                            tracing::debug!("data: {:?}", data);
                        }
                    }
                    MessageSet::MetaData(meta, data) => {
                        tracing::debug!("MetaData");
                        let raw = meta.as_raw_meta().await?;
                        taos.write_raw_meta(&raw).await?;

                        // meta data can be write to an database seamlessly by raw or json (to sql).
                        let json = meta.as_json_meta().await?;
                        for meta in json {
                            let sql = meta.to_string();
                            if let Err(err) = taos.exec(sql).await {
                                println!("maybe error: {}", err);
                            }
                        }
                        // data message may have more than one data block for various tables.
                        while let Some(data) = data.fetch_raw_block().await? {
                            tracing::debug!("table_name: {:?}", data.table_name());
                            tracing::debug!("data: {:?}", data);
                        }
                    }
                }
                consumer.commit(offset).await?;
            }
        }

        let assignments = consumer.assignments().await.unwrap();
        tracing::debug!("assignments: {:?}", assignments);

        // seek offset
        for topic_vec_assignment in assignments {
            let topic = &topic_vec_assignment.0;
            let vec_assignment = topic_vec_assignment.1;
            for assignment in vec_assignment {
                let vgroup_id = assignment.vgroup_id();
                let current = assignment.current_offset();
                let begin = assignment.begin();
                let end = assignment.end();
                tracing::debug!(
                    "topic: {}, vgroup_id: {}, current offset: {} begin {}, end: {}",
                    topic,
                    vgroup_id,
                    current,
                    begin,
                    end
                );
                let res = consumer.offset_seek(topic, vgroup_id, end).await;
                if res.is_err() {
                    tracing::error!("seek offset error: {:?}", res);
                    let a = consumer.assignments().await.unwrap();
                    tracing::error!("assignments: {:?}", a);
                    // panic!()
                }
            }

            let topic_assignment = consumer.topic_assignment(topic).await;
            tracing::debug!("topic assignment: {:?}", topic_assignment);
        }

        // after seek offset
        let assignments = consumer.assignments().await.unwrap();
        tracing::debug!("after seek offset assignments: {:?}", assignments);

        consumer.unsubscribe().await;

        tokio::time::sleep(Duration::from_secs(1)).await;

        taos.exec_many([
            "drop database db2",
            "drop topic ws_abc1",
            "drop database ws_abc1",
        ])
        .await?;
        Ok(())
    }
}
