mod cases {
    use super::super::*;

    #[tokio::test]
    async fn test_timezone_default() -> anyhow::Result<()> {
        use taos_query::prelude::*;

        let taos = TaosBuilder::from_dsn("ws://localhost:6041")?
            .build()
            .await?;

        taos.exec_many([
            "drop topic if exists topic_1753758290",
            "drop database if exists test_1753758290",
            "create database test_1753758290",
            "create topic topic_1753758290 as database test_1753758290",
            "use test_1753758290",
            "create table t0 (ts timestamp, c1 int)",
            "insert into t0 values ('2025-01-01 12:00:00', 1)",
            "insert into t0 values ('2025-01-02 15:30:00', 2)",
        ])
        .await?;

        let tmq =
            TmqBuilder::from_dsn("ws://localhost:6041?group.id=10&auto.offset.reset=earliest")?;
        let mut consumer = tmq.build().await?;
        consumer.subscribe(["topic_1753758290"]).await?;

        #[derive(Debug, Deserialize)]
        struct Record {
            ts: String,
            c1: i32,
        }

        let mut cnt = 0;
        let mut records: Vec<Record> = Vec::new();

        let timeout = Timeout::Duration(Duration::from_secs(2));

        loop {
            if let Some((offset, mut message)) = consumer.recv_timeout(timeout).await? {
                if let Some(data) = message.data() {
                    while let Some(block) = data.fetch_raw_block().await? {
                        cnt += block.nrows();
                        records.append(&mut block.deserialize().try_collect()?);
                    }
                }
                consumer.commit(offset).await?;
            }

            if cnt == 2 {
                break;
            }
        }

        consumer.unsubscribe().await;

        assert_eq!(records.len(), 2);

        assert_eq!(records[0].ts, "2025-01-01T12:00:00+08:00");
        assert_eq!(records[1].ts, "2025-01-02T15:30:00+08:00");

        assert_eq!(records[0].c1, 1);
        assert_eq!(records[1].c1, 2);

        tokio::time::sleep(Duration::from_secs(3)).await;

        taos.exec_many([
            "drop topic topic_1753758290",
            "drop database test_1753758290",
        ])
        .await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_timezone_custom() -> anyhow::Result<()> {
        use taos_query::prelude::*;

        let taos = TaosBuilder::from_dsn("ws://localhost:6041?timezone=America/New_York")?
            .build()
            .await?;

        taos.exec_many([
            "drop topic if exists topic_1753759808",
            "drop database if exists test_1753759808",
            "create database test_1753759808",
            "create topic topic_1753759808 as database test_1753759808",
            "use test_1753759808",
            "create table t0 (ts timestamp, c1 int)",
            "insert into t0 values ('2025-01-01 12:00:00', 1)",
            "insert into t0 values ('2025-01-02 15:30:00', 2)",
        ])
        .await?;

        let tmq = TmqBuilder::from_dsn(
            "ws://localhost:6041?group.id=10&auto.offset.reset=earliest&timezone=America/New_York",
        )?;

        let mut consumer = tmq.build().await?;
        consumer.subscribe(["topic_1753759808"]).await?;

        #[derive(Debug, Deserialize)]
        struct Record {
            ts: String,
            c1: i32,
        }

        let mut cnt = 0;
        let mut records: Vec<Record> = Vec::new();

        let timeout = Timeout::Duration(Duration::from_secs(2));

        loop {
            if let Some((offset, mut message)) = consumer.recv_timeout(timeout).await? {
                if let Some(data) = message.data() {
                    while let Some(block) = data.fetch_raw_block().await? {
                        cnt += block.nrows();
                        records.append(&mut block.deserialize().try_collect()?);
                    }
                }
                consumer.commit(offset).await?;
            }

            if cnt == 2 {
                break;
            }
        }

        consumer.unsubscribe().await;

        assert_eq!(records.len(), 2);

        assert_eq!(records[0].ts, "2025-01-01T12:00:00-05:00");
        assert_eq!(records[1].ts, "2025-01-02T15:30:00-05:00");

        assert_eq!(records[0].c1, 1);
        assert_eq!(records[1].c1, 2);

        tokio::time::sleep(Duration::from_secs(3)).await;

        taos.exec_many([
            "drop topic topic_1753759808",
            "drop database test_1753759808",
        ])
        .await?;

        Ok(())
    }
}
