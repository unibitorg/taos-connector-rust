mod cases {
    use super::super::*;

    #[tokio::test]
    async fn test_tmq_meta() -> taos_query::RawResult<()> {
        use taos_query::prelude::*;

        let cases = ["ws://localhost:6041", "taos://localhost:6030"];
        for dsn_str in cases {
            let mut dsn = Dsn::from_str(&dsn_str)?;
            let taos = TaosBuilder::from_dsn(&dsn)?.build().await?;

            let topic = "topic_1775131546";
            let src_db = "test_1775131546";
            let dst_db = "test_1775131558";

            taos.exec_many([
                &format!("drop topic if exists {topic}"),
                &format!("drop database if exists {src_db}"),
                &format!("create database if not exists {src_db} wal_retention_period 3600"),
                &format!("create topic {topic} with meta as database {src_db}"),
                &format!("use {src_db}"),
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
                // kind 9: alter child table tag
                "alter table `tb2` set tag t2 = 1",
                "alter table `tb2` set tag t7 = 1.1",
                "alter table `tb2` set tag t9 = 'hello'",
                "alter table `tb2` set tag t10 = '中文'",
                "alter table `tb2` set tag t2 = 2, t7 = 2.2",
                "alter table `tb2` set tag t2 = 3, t7 = 3.3, t9 = 'world'",
                "alter table `tb2` set tag t2 = 4, t7 = 4.4, t9 = 'helloworld', t10 = '中文中文'",
                // kind 10: drop normal table
                "drop table `table`",
                // kind 11: drop child table
                "drop table `tb2`, `tb1`",
                // kind 12: drop super table
                "drop table `stb2`",
                "drop table `stb1`",
            ])
            .await?;

            taos.exec_many([
                format!("drop database if exists {dst_db}"),
                format!("create database if not exists {dst_db} wal_retention_period 3600"),
                format!("use {dst_db}"),
            ])
            .await?;

            dsn.params
                .insert("group.id".to_string(), "1001".to_string());
            dsn.params
                .insert("auto.offset.reset".to_string(), "earliest".to_string());

            let builder = TmqBuilder::from_dsn(&dsn)?;
            let mut consumer = builder.build().await?;
            consumer.subscribe([topic]).await?;

            {
                let mut stream = consumer.stream_with_timeout(Timeout::from_secs(1));
                while let Some((offset, message)) = stream.try_next().await? {
                    let _ = offset.topic();
                    let _ = offset.database();
                    let _ = offset.vgroup_id();

                    match message {
                        MessageSet::Meta(meta) => {
                            let raw = meta.as_raw_meta().await?;
                            taos.write_raw_meta(&raw).await?;

                            let meta = meta.as_json_meta().await?;
                            for unit in meta.iter() {
                                let sql = unit.to_string();
                                println!("meta exec sql: {sql}");
                                if let Err(err) = taos.exec(sql).await {
                                    println!("meta maybe error: {err}");
                                }
                            }
                        }
                        MessageSet::Data(data) => {
                            while let Some(data) = data.fetch_raw_block().await? {
                                dbg!(data.table_name());
                                dbg!(data);
                            }
                        }
                        MessageSet::MetaData(meta, data) => {
                            let raw = meta.as_raw_meta().await?;
                            taos.write_raw_meta(&raw).await?;

                            let meta = meta.as_json_meta().await?;
                            for unit in meta.iter() {
                                let sql = unit.to_string();
                                println!("metadata exec sql: {sql}");
                                if let Err(err) = taos.exec(sql).await {
                                    println!("metadata maybe error: {err}");
                                }
                            }
                            while let Some(data) = data.fetch_raw_block().await? {
                                dbg!(data.table_name());
                                dbg!(data);
                            }
                        }
                    }
                    consumer.commit(offset).await?;
                }
            }

            consumer.unsubscribe().await;
            tokio::time::sleep(Duration::from_secs(3)).await;

            taos.exec_many([
                format!("drop database if exists {dst_db}"),
                format!("drop topic if exists {topic}"),
                format!("drop database if exists {src_db}"),
            ])
            .await?;
        }

        Ok(())
    }

    #[cfg(feature = "test-new-feat")]
    #[tokio::test]
    async fn test_tmq_meta_multi_table_alter_tags() -> taos_query::RawResult<()> {
        use taos_query::prelude::*;

        let cases = ["ws://localhost:6041", "taos://localhost:6030"];
        for dsn_str in cases {
            let mut dsn = Dsn::from_str(dsn_str)?;
            let taos = TaosBuilder::from_dsn(&dsn)?.build().await?;

            let topic = "topic_1775101060";
            let src_db = "test_1775101060";
            let dst_db = "test_1775101095";

            taos.exec_many([
                &format!("drop topic if exists {topic}"),
                &format!("drop database if exists {dst_db}"),
                &format!("drop database if exists {src_db}"),
                &format!("create database {src_db} wal_retention_period 3600 vgroups 1"),
                &format!("create topic {topic} with meta as database {src_db}"),
                &format!("use {src_db}"),
                "create table stb (ts timestamp, c1 int) tags (t1 tinyint)",
                "create table tb1 using stb tags (1)",
                "create table tb2 using stb tags (2)",
                "alter table `tb1` set tag t1 = 2 `tb2` set tag t1 = 3",
                &format!("create database {dst_db} wal_retention_period 3600"),
                &format!("use {dst_db}"),
            ])
            .await?;

            dsn.params
                .insert("group.id".to_string(), "1001".to_string());
            dsn.params
                .insert("auto.offset.reset".to_string(), "earliest".to_string());

            let builder = TmqBuilder::from_dsn(&dsn)?;
            let mut consumer = builder.build().await?;
            consumer.subscribe([topic]).await?;

            let expected_sql = "ALTER TABLE `tb1` SET TAG `t1` = 2 `tb2` SET TAG `t1` = 3";
            let mut seen = false;

            {
                let mut stream = consumer.stream_with_timeout(Timeout::from_secs(1));
                while let Some((offset, message)) = stream.try_next().await? {
                    match message {
                        MessageSet::Meta(meta) => {
                            let raw = meta.as_raw_meta().await?;
                            taos.write_raw_meta(&raw).await?;

                            let meta = meta.as_json_meta().await?;
                            for unit in meta.iter() {
                                let sql = unit.to_string();
                                if sql == expected_sql {
                                    seen = true;
                                }
                                taos.exec(sql).await?;
                            }
                        }
                        MessageSet::Data(data) => {
                            while let Some(_data) = data.fetch_raw_block().await? {}
                        }
                        MessageSet::MetaData(meta, data) => {
                            let raw = meta.as_raw_meta().await?;
                            taos.write_raw_meta(&raw).await?;

                            let meta = meta.as_json_meta().await?;
                            for unit in meta.iter() {
                                let sql = unit.to_string();
                                if sql == expected_sql {
                                    seen = true;
                                }
                                taos.exec(sql).await?;
                            }

                            while let Some(_data) = data.fetch_raw_block().await? {}
                        }
                    }
                    consumer.commit(offset).await?;
                }
            }

            consumer.unsubscribe().await;
            tokio::time::sleep(Duration::from_secs(3)).await;

            taos.exec_many([
                format!("drop database if exists {dst_db}"),
                format!("drop topic if exists {topic}"),
                format!("drop database if exists {src_db}"),
            ])
            .await?;

            assert!(seen);
        }

        Ok(())
    }

    #[cfg(feature = "test-new-feat")]
    #[tokio::test]
    async fn test_tmq_meta_batch_set_tag_by_cond() -> taos_query::RawResult<()> {
        use taos_query::prelude::*;

        let cases = ["ws://localhost:6041", "taos://localhost:6030"];
        for dsn_str in cases {
            let mut dsn = Dsn::from_str(dsn_str)?;
            let taos = TaosBuilder::from_dsn(&dsn)?.build().await?;

            let topic = "topic_1775114236";
            let src_db = "test_1775114236";
            let dst_db = "test_1775114248";

            taos.exec_many([
                &format!("drop topic if exists {topic}"),
                &format!("drop database if exists {dst_db}"),
                &format!("drop database if exists {src_db}"),
                &format!("create database {src_db} wal_retention_period 3600 vgroups 1"),
                &format!("create topic {topic} with meta as database {src_db}"),
                &format!("use {src_db}"),
                "create table stb (ts timestamp, c1 int) tags (groupid int, region varchar(64), level varchar(32))",
                "create table tb1 using stb tags (100, 'tianjin', 'low')",
                "create table tb2 using stb tags (200, 'beijing', 'low')",
                "alter table using stb set tag groupid = 300",
                "alter table using stb set tag region = 'shanghai' where groupid = 100",
                "alter table using stb set tag region = REGEXP_REPLACE(region, 'tianji\"[a-z]', 'zhengzhou') where region = 'tianjin'",
                "alter table using stb set tag region = 'guangzhou', level = NULL where groupid = 200",
                "alter table using stb set tag region = REGEXP_REPLACE(region, 'bei[a-z]', 'shenzhen'), level = REGEXP_REPLACE(level, 'lo[a-z]', 'mid') where groupid = 200",
                &format!("create database {dst_db} wal_retention_period 3600"),
                &format!("use {dst_db}"),
            ])
            .await?;

            dsn.params
                .insert("group.id".to_string(), "1001".to_string());
            dsn.params
                .insert("auto.offset.reset".to_string(), "earliest".to_string());

            let builder = TmqBuilder::from_dsn(&dsn)?;
            let mut consumer = builder.build().await?;
            consumer.subscribe([topic]).await?;

            let expected_simple =
                "ALTER TABLE USING `stb` SET TAG `region` = \"shanghai\" WHERE `groupid` = 100";
            let expected_no_where = "ALTER TABLE USING `stb` SET TAG `groupid` = 300";
            let expected_regexp = "ALTER TABLE USING `stb` SET TAG `region` = REGEXP_REPLACE(region, \"tianji\\\"[a-z]\", \"zhengzhou\") WHERE `region` = 'tianjin'";
            let expected_multi = "ALTER TABLE USING `stb` SET TAG `region` = \"guangzhou\", `level` = NULL WHERE `groupid` = 200";
            let expected_regexp_multi = "ALTER TABLE USING `stb` SET TAG `region` = REGEXP_REPLACE(region, \"bei[a-z]\", \"shenzhen\"), `level` = REGEXP_REPLACE(level, \"lo[a-z]\", \"mid\") WHERE `groupid` = 200";
            let mut seen_no_where = false;
            let mut seen_simple = false;
            let mut seen_regexp = false;
            let mut seen_multi = false;
            let mut seen_regexp_multi = false;

            {
                let mut stream = consumer.stream_with_timeout(Timeout::from_secs(1));
                while let Some((offset, message)) = stream.try_next().await? {
                    match message {
                        MessageSet::Meta(meta) => {
                            let raw = meta.as_raw_meta().await?;
                            taos.write_raw_meta(&raw).await?;

                            let meta = meta.as_json_meta().await?;
                            for unit in meta.iter() {
                                let sql = unit.to_string();
                                if sql == expected_no_where {
                                    seen_no_where = true;
                                }
                                if sql == expected_simple {
                                    seen_simple = true;
                                }
                                if sql == expected_regexp {
                                    seen_regexp = true;
                                }
                                if sql == expected_multi {
                                    seen_multi = true;
                                }
                                if sql == expected_regexp_multi {
                                    seen_regexp_multi = true;
                                }
                                taos.exec(sql).await?;
                            }
                        }
                        MessageSet::Data(data) => {
                            while let Some(_data) = data.fetch_raw_block().await? {}
                        }
                        MessageSet::MetaData(meta, data) => {
                            let raw = meta.as_raw_meta().await?;
                            taos.write_raw_meta(&raw).await?;

                            let meta = meta.as_json_meta().await?;
                            for unit in meta.iter() {
                                let sql = unit.to_string();
                                if sql == expected_no_where {
                                    seen_no_where = true;
                                }
                                if sql == expected_simple {
                                    seen_simple = true;
                                }
                                if sql == expected_regexp {
                                    seen_regexp = true;
                                }
                                if sql == expected_multi {
                                    seen_multi = true;
                                }
                                if sql == expected_regexp_multi {
                                    seen_regexp_multi = true;
                                }
                                taos.exec(sql).await?;
                            }

                            while let Some(_data) = data.fetch_raw_block().await? {}
                        }
                    }
                    consumer.commit(offset).await?;
                }
            }

            consumer.unsubscribe().await;
            tokio::time::sleep(Duration::from_secs(3)).await;

            taos.exec_many([
                format!("drop database if exists {dst_db}"),
                format!("drop topic if exists {topic}"),
                format!("drop database if exists {src_db}"),
            ])
            .await?;

            assert!(seen_no_where);
            assert!(seen_simple);
            assert!(seen_regexp);
            assert!(seen_multi);
            assert!(seen_regexp_multi);
        }

        Ok(())
    }
}
