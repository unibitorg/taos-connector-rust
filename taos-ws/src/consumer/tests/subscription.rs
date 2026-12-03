mod cases {
    use super::super::*;

    #[tokio::test]
    async fn test_tmq_adapter_ha_subscribe() -> anyhow::Result<()> {
        use std::sync::atomic::Ordering;
        use taos_query::prelude::*;

        let taos = TaosBuilder::from_dsn("ws://localhost:6041")?
            .build()
            .await?;

        taos.exec_many([
            "drop topic if exists topic_1779348321",
            "drop database if exists test_1779348321",
            "create database test_1779348321",
            "create topic topic_1779348321 as database test_1779348321",
            "use test_1779348321",
            "create table t0 (ts timestamp, c1 int)",
            "insert into t0 values(now, 1)",
        ])
        .await?;

        let builder = TmqBuilder::new(
            "ws://localhost:6041?group.id=9865&auto.offset.reset=earliest&adapter_ha=true",
        )?;

        assert_eq!(builder.info.build_conn_request().list_instances, Some(true));
        assert!(!builder.info.instances_fetched.load(Ordering::Acquire));

        let mut consumer = builder.build_consumer().await?;
        assert_eq!(
            consumer.builder.build_conn_request().list_instances,
            Some(true)
        );
        assert!(!consumer.builder.instances_fetched.load(Ordering::Acquire));

        consumer.subscribe(["topic_1779348321"]).await?;

        assert!(consumer.builder.instances_fetched.load(Ordering::Acquire));
        assert_eq!(
            consumer.builder.build_conn_request().list_instances,
            Some(false)
        );

        let addrs = consumer.builder.addrs.read().unwrap().clone();
        assert!(!addrs.is_empty());
        assert!(addrs.iter().all(|addr| crate::is_valid_host_port(addr)));

        consumer.unsubscribe().await;

        taos.exec_many([
            "drop topic if exists topic_1779348321",
            "drop database if exists test_1779348321",
        ])
        .await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_subscribe_with_adapter_ha_merges_instances_from_response() -> anyhow::Result<()> {
        let builder =
            TaosBuilder::from_dsn("ws://ha-consumer-merge-a.example:6041?adapter_ha=true")?;
        let existing_addr = builder.addrs.read().unwrap()[0].clone();
        let mut consumer = build_mock_consumer(
            builder,
            tmq_conf(Some("1")),
            vec![Ok(TmqRecvData::Subscribe {
                list_instances: Some(vec![
                    existing_addr,
                    "ha-consumer-merge-b.example:6041".to_string(),
                    "ha-consumer-merge-b.example:6041".to_string(),
                    "invalid-instance".to_string(),
                ]),
            })],
        );

        taos_query::prelude::AsAsyncConsumer::subscribe(&mut consumer, ["topic_test"]).await?;

        let addrs = consumer.builder.addrs.read().unwrap().clone();
        assert!(consumer.builder.instances_fetched.load(Ordering::Acquire));
        assert!(addrs.contains(&"ha-consumer-merge-b.example:6041".to_string()));
        assert_eq!(
            addrs
                .iter()
                .filter(|addr| addr.as_str() == "ha-consumer-merge-b.example:6041")
                .count(),
            1
        );
        assert!(!addrs.iter().any(|addr| addr == "invalid-instance"));

        Ok(())
    }

    #[tokio::test]
    async fn test_subscribe_returns_error_on_unexpected_response() -> anyhow::Result<()> {
        let builder =
            TaosBuilder::from_dsn("ws://ha-consumer-unexpected.example:6041?adapter_ha=true")?;
        let mut consumer = build_mock_consumer(
            builder,
            tmq_conf(Some("1")),
            vec![Ok(TmqRecvData::Unsubscribe)],
        );

        let err = taos_query::prelude::AsAsyncConsumer::subscribe(&mut consumer, ["topic_test"])
            .await
            .unwrap_err();
        assert!(err
            .to_string()
            .contains("unexpected subscribe response: Unsubscribe"));

        Ok(())
    }
}
