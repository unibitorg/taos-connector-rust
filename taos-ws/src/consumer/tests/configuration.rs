mod cases {
    use super::super::*;

    #[tokio::test]
    async fn test_tmq_config() -> anyhow::Result<()> {
        use taos_query::prelude::*;

        let taos = TaosBuilder::from_dsn("ws://localhost:6041")?
            .build()
            .await?;

        taos.exec_many([
            "drop topic if exists topic_1741674686",
            "drop database if exists test_1741674686",
            "create database test_1741674686",
            "create topic topic_1741674686 as database test_1741674686",
            "use test_1741674686",
            "create table t0 (ts timestamp, c1 int)",
            "insert into t0 values(now, 1)",
        ])
        .await?;

        let builder = TmqBuilder::new(
            "ws://localhost:6041?group.id=10&client.id=1&auto.offset.reset=earliest&\
            experimental.snapshot.enable=false&msg.with.table.name=true&enable.auto.commit=false&\
            auto.commit.interval.ms=5000&msg.enable.batchmeta=1&msg.consume.excluded=1&\
            msg.consume.rawdata=1&timeout=200ms&td.connect.ip=localhost&enable.replay=false&\
            compress&interval=5s&any_other_config_without_dot=value1",
        )?;

        let mut consumer = builder.build_consumer().await?;
        consumer.subscribe(["topic_1741674686"]).await?;
        consumer.unsubscribe().await;

        taos.exec_many([
            "drop topic topic_1741674686",
            "drop database test_1741674686",
        ])
        .await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_filter_td_connect_websocket_scheme_config() -> anyhow::Result<()> {
        use taos_query::prelude::*;

        let taos = TaosBuilder::from_dsn("ws://localhost:6041")?
            .build()
            .await?;

        taos.exec_many([
            "drop topic if exists topic_1743505369",
            "drop database if exists test_1743505369",
            "create database test_1743505369 wal_retention_period 3600",
            "create topic topic_1743505369 with meta as database test_1743505369",
            "use test_1743505369",
            "create table meters(ts timestamp, c1 bool, c2 tinyint, c3 smallint, c4 int, c5 bigint, \
            c6 timestamp, c7 float, c8 double, c9 varchar(10), c10 nchar(16), c11 tinyint unsigned, \
            c12 smallint unsigned, c13 int unsigned, c14 bigint unsigned) tags(t1 int)",
            "create table d0 using meters tags(1000)",
            "create table d1 using meters tags(null)",
            "insert into d0 values(now, null, null, null, null, null, null, null, null, null, null, \
            null, null, null, null) \
            d1 values(now, true, -2, -3, -4, -5, '2022-02-02 02:02:02.222', -0.1, -0.12345678910, \
            'abc 和我', 'Unicode + 涛思', 254, 65534, 1, 1)",
        ])
        .await?;

        let builder = TmqBuilder::new(
            "ws://localhost:6041?td.connect.websocket.scheme=ws&group.id=0&auto.offset.reset=earliest",
        )?;

        let mut consumer = builder.build_consumer().await?;
        consumer.subscribe(["topic_1743505369"]).await?;
        consumer.unsubscribe().await;

        taos.exec_many([
            "drop topic topic_1743505369",
            "drop database test_1743505369",
        ])
        .await?;

        Ok(())
    }

    #[test]
    fn test_tmq_builder_available_params() {
        use taos_query::TBuilder;

        let expected = [
            "token",
            "adapter_ha",
            "timeout",
            "group.id",
            "client.id",
            "auto.offset.reset",
            "enable.auto.commit",
            "auto.commit.interval.ms",
            "experimental.snapshot.enable",
            "msg.with.table.name",
            "msg.enable.batchmeta",
            "msg.consume.excluded",
            "msg.consume.rawdata",
            "bearer_token",
            "td.connect.token",
        ];
        assert_eq!(TmqBuilder::available_params(), expected);
    }
}
