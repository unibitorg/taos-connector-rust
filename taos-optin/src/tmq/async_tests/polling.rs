mod cases {
    use super::super::*;

    #[tokio::test]
    async fn test_recv_timeout() -> anyhow::Result<()> {
        use std::str::FromStr;

        use itertools::Itertools;
        use taos_query::prelude::TryStreamExt;
        use taos_query::tmq::{AsAsyncConsumer, IsAsyncData, IsOffset};
        use taos_query::{AsyncQueryable, AsyncTBuilder, Dsn};

        use crate::TaosBuilder;

        let _ = pretty_env_logger::try_init();

        let dsn = "taos://localhost:6030";
        let taos = TaosBuilder::from_dsn(dsn)?.build().await?;

        let db = "test_recv_timeout";
        let topic = "tmq_meters_202411260917";

        taos.exec_many([
            format!("DROP TOPIC IF EXISTS {topic}"),
            format!("DROP DATABASE IF EXISTS `{db}`"),
            format!("CREATE DATABASE `{db}`"),
            format!("USE `{db}`"),
            "CREATE TABLE `meters` (`ts` TIMESTAMP, `current` FLOAT, `voltage` INT, `phase` FLOAT) TAGS (`groupid` INT, `location` BINARY(20))".into(),
            format!("CREATE TOPIC {topic} with META AS DATABASE {db}")
        ]).await?;

        let inserted = taos.exec_many([
            "CREATE TABLE `d0` USING `meters` TAGS(0, 'Los Angles')",
            "INSERT INTO `d0` values(now - 10s, 10, 116, 0.32)",
            "INSERT INTO `d0` values(now - 8s, NULL, NULL, NULL)",
            "INSERT INTO `d1` USING `meters` TAGS(1, 'San Francisco') values(now - 9s, 10.1, 119, 0.33)",
            "INSERT INTO `d1` values (now-8s, 10, 120, 0.33) (now - 6s, 10, 119, 0.34) (now - 4s, 11.2, 118, 0.322)",
        ]).await?;
        assert_eq!(inserted, 6);

        let mut dsn = Dsn::from_str("tmq://localhost:6030")?;
        dsn.params.insert("group.id".into(), "test".into());
        dsn.params.insert("timeout".into(), "1s".into());
        dsn.params
            .insert("auto.offset.reset".into(), "earliest".into());

        let mut consumer = TmqBuilder::from_dsn(dsn)?.build().await?;
        consumer.subscribe([topic]).await?;

        {
            let mut stream = consumer.stream();
            let mut cnt = 0;
            while let Some((offset, message)) = stream.try_next().await? {
                tracing::debug!(
                    "topic: {}, database: {}, vgroup_id: {}",
                    offset.topic(),
                    offset.database(),
                    offset.vgroup_id()
                );

                if let Some(data) = message.into_data() {
                    while let Some(block) = data.fetch_raw_block().await? {
                        let table_name = block.table_name().unwrap();
                        let records: Vec<Record> = block.deserialize().try_collect()?;
                        cnt += records.len();
                        tracing::debug!(
                            "table_name: {}, got {} records: {:#?}",
                            table_name,
                            records.len(),
                            records
                        );
                    }
                }

                consumer.commit(offset).await?;
            }

            assert_eq!(inserted, cnt);
        }

        consumer.unsubscribe().await;

        taos.exec_many(vec![
            format!("DROP TOPIC {topic}"),
            format!("DROP DATABASE {db}"),
        ])
        .await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_tmq_poll() -> anyhow::Result<()> {
        use taos_query::prelude::{AsAsyncConsumer, AsyncQueryable, AsyncTBuilder, TryStreamExt};
        use taos_query::tmq::Timeout;

        use crate::{TaosBuilder, TmqBuilder};

        let taos = TaosBuilder::from_dsn("taos:///")?.build().await?;
        taos.exec_many([
            "drop topic if exists tmq_poll_topic",
            "drop database if exists tmq_poll_db",
            "create database if not exists tmq_poll_db",
            "create topic if not exists tmq_poll_topic with meta as database tmq_poll_db",
            "create table if not exists tmq_poll_db.t0 (ts timestamp, c1 int, c2 double)",
            "insert into tmq_poll_db.t0 values(now, 1, 0.12)",
        ])
        .await?;

        let ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis();
        let tmq = TmqBuilder::from_dsn(format!(
            "taos:///tmq_poll_db?group.id={ms}&timeout=10s&auto.offset.reset=earliest"
        ))?;

        let mut consumer = tmq.build().await?;
        consumer.subscribe(["tmq_poll_topic"]).await?;

        {
            let mut stream = consumer.stream_with_timeout(Timeout::from_millis(9000));
            while let Ok(Some(msg)) = stream.try_next().await {
                println!("msg: {msg:?}");
            }
        }

        consumer.unsubscribe().await;

        taos.exec_many(["drop topic tmq_poll_topic", "drop database tmq_poll_db"])
            .await?;

        Ok(())
    }

    #[cfg(feature = "test-new-feat")]
    #[tokio::test]
    async fn test_poll_blob() -> anyhow::Result<()> {
        use taos_query::prelude::{AsAsyncConsumer, AsyncQueryable, AsyncTBuilder, TryStreamExt};
        use taos_query::tmq::IsAsyncData;
        use taos_query::tmq::Timeout;

        use crate::{TaosBuilder, TmqBuilder};

        let taos = TaosBuilder::from_dsn("taos:///")?.build().await?;
        taos.exec_many([
            "drop topic if exists topic_1753096703",
            "drop database if exists test_1753096703",
            "create database test_1753096703",
            "use test_1753096703",
            "create topic topic_1753096703 with meta as database test_1753096703",
            "create table t0 (ts timestamp, c1 int, c2 blob)",
            "insert into t0 values (now, 1, '\\x12345678')",
            "insert into t0 values (now, 1, '\\x12345678')",
        ])
        .await?;

        let tmq = TmqBuilder::from_dsn(format!(
            "taos:///test_1753096703?group.id=10&timeout=10s&auto.offset.reset=earliest"
        ))?;

        let mut consumer = tmq.build().await?;
        consumer.subscribe(["topic_1753096703"]).await?;

        {
            let mut cnt = 0;
            let mut stream = consumer.stream_with_timeout(Timeout::from_millis(9000));
            while let Ok(Some((_, mut msg))) = stream.try_next().await {
                if let Some(data) = msg.data() {
                    while let Some(block) = data.fetch_raw_block().await? {
                        cnt += block.nrows();
                    }
                }
            }
            assert_eq!(cnt, 2);
        }

        consumer.unsubscribe().await;

        taos.exec_many([
            "drop topic topic_1753096703",
            "drop database test_1753096703",
        ])
        .await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_tmq_recv_timeout() -> anyhow::Result<()> {
        use taos_query::prelude::{AsAsyncConsumer, AsyncQueryable, AsyncTBuilder};
        use taos_query::tmq::Timeout;

        use crate::{TaosBuilder, TmqBuilder};

        let taos = TaosBuilder::from_dsn("taos://localhost:6030")?
            .build()
            .await?;
        taos.exec_many([
            "drop topic if exists topic_1757409605",
            "drop database if exists test_1757409605",
            "create database test_1757409605",
            "create table test_1757409605.t0 (ts timestamp, c1 int)",
            "create topic topic_1757409605 as select * from test_1757409605.t0",
        ])
        .await?;

        let tmq = TmqBuilder::from_dsn("taos://localhost:6030?group.id=10&timeout=never")?;
        let mut consumer = tmq.build().await?;
        consumer.subscribe(["topic_1757409605"]).await?;

        for _ in 0..15 {
            let res = consumer.recv_timeout(Timeout::from_millis(1)).await?;
            assert!(res.is_none());
        }

        Ok(())
    }
}
