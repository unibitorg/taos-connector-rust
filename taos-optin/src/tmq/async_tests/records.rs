mod cases {
    use super::super::*;

    #[tokio::test]
    async fn test_tmq_records() -> anyhow::Result<()> {
        use taos_query::prelude::*;

        // let dsn = std::env::var("TEST_DSN").unwrap_or("taos://localhost:6030".to_string());
        let mut dsn = "tmq://localhost:6030?offset=10:20,11:40".to_string();
        tracing::info!("dsn: {}", dsn);
        let db = "test_tmq_records";

        let taos = crate::TaosBuilder::from_dsn(&dsn)?.build().await?;
        taos.exec_many([
            "DROP TOPIC IF EXISTS tmq_meters".to_string(),
            format!("DROP DATABASE IF EXISTS `{db}`"),
            format!("CREATE DATABASE `{db}` WAL_RETENTION_PERIOD 3600"),
            format!("USE `{db}`"),
            // create super table
            "CREATE TABLE `meters` (`ts` TIMESTAMP, `current` FLOAT, `voltage` INT, `phase` FLOAT, cvb1 varbinary(50)) TAGS (`groupid` INT, `location` BINARY(24))".to_string(),
            // create topic for subscription
            "CREATE TOPIC tmq_meters AS SELECT * FROM `meters`".to_string()
        ])
        .await?;

        let task = tokio::spawn(prepare(taos));
        task.await??;

        dsn.push_str("&group.id=10&timeout=1000ms&auto.offset.reset=earliest");
        let builder = crate::TmqBuilder::from_dsn(&dsn)?;
        // dbg!(&builder.dsn);
        let mut consumer = builder.build().await?;
        consumer.subscribe(["tmq_meters"]).await?;

        consumer
            .stream()
            .try_for_each(|(offset, message)| async {
                let topic = offset.topic();
                // the vgroup id, like partition id in kafka.
                let vgroup_id = offset.vgroup_id();

                let assignments = consumer.assignments().await;
                println!(
                    "* in vgroup id {vgroup_id} of topic {topic}, assignments: {assignments:?}\n"
                );

                if let Some(data) = message.into_data() {
                    while let Some(block) = data.fetch_raw_block().await? {
                        let records: Vec<Record> = block.deserialize().try_collect()?;
                        println!("** read {} records: {:#?}\n", records.len(), records);
                        assert_eq!(
                            records[records.len() - 1].cvb1,
                            Some(Bytes::from(vec![0x12, 0x34, 0x56]))
                        );
                    }
                }
                consumer.commit(offset).await?;
                Ok(())
            })
            .await?;

        consumer.unsubscribe().await;

        Ok(())
    }
}
