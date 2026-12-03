mod cases {
    use super::super::*;

    #[cfg(feature = "test-enterprise")]
    #[tokio::test]
    async fn test_connect_with_token() -> anyhow::Result<()> {
        use crate::tmq::{Data, Meta};
        use crate::{TaosBuilder, TmqBuilder};
        use taos_query::prelude::*;
        use taos_query::tmq::IsAsyncData;
        use taos_query::util::test_utils::test_username;
        use tokio::sync::{mpsc, oneshot};

        let taos = TaosBuilder::from_dsn("taos://localhost:6030")?
            .build()
            .await?;

        taos.exec_many([
            "drop token if exists token_1772587050",
            "drop topic if exists topic_1772587050",
            "drop database if exists test_1772587050",
            "create database test_1772587050",
            "create topic topic_1772587050 as database test_1772587050",
            "use test_1772587050",
            "create table t0 (ts timestamp, c1 int)",
        ])
        .await?;

        let mut rs = taos
            .query(format!(
                "create token token_1772587050 from user {}",
                test_username()
            ))
            .await?;
        let mut rows: Vec<String> = rs.deserialize().try_collect().await?;
        assert_eq!(rows.len(), 1);
        let token = rows.remove(0);

        let num = 100;
        let (msg_tx, mut msg_rx) =
            mpsc::channel::<(MessageSet<Meta, Data>, oneshot::Sender<bool>)>(32);

        let cnt_handle: tokio::task::JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            let mut cnt = 0;
            while let Some((mut msg, done_tx)) = msg_rx.recv().await {
                if let Some(data) = msg.data() {
                    while let Some(block) = data.fetch_raw_block().await? {
                        cnt += block.nrows();
                    }
                }
                if cnt >= num {
                    let _ = done_tx.send(true);
                    break;
                } else {
                    let _ = done_tx.send(false);
                }
            }
            assert_eq!(cnt, num);
            Ok(())
        });

        let poll_handle: tokio::task::JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            let tmq = TmqBuilder::from_dsn(format!(
                "taos://invalid_user:invalid_pass@localhost:6030?group.id=8939&auto.offset.reset=earliest&bearer_token={token}"
            ))?;
            let mut consumer = tmq.build().await?;
            consumer.subscribe(["topic_1772587050"]).await?;

            let timeout = Timeout::Duration(Duration::from_secs(5));

            loop {
                if let Some((offset, message)) = consumer.recv_timeout(timeout).await? {
                    let (done_tx, done_rx) = oneshot::channel();
                    msg_tx.send((message, done_tx)).await?;
                    if done_rx.await? {
                        break;
                    }
                    consumer.commit(offset).await?;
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
            sql.push_str(&format!("({}, {}), ", ts + i as i64, i));
        }

        taos.exec(sql).await?;

        poll_handle.await??;
        cnt_handle.await??;

        tokio::time::sleep(Duration::from_secs(3)).await;

        taos.exec_many([
            "drop token if exists token_1772587050",
            "drop topic if exists topic_1772587050",
            "drop database if exists test_1772587050",
        ])
        .await?;

        Ok(())
    }

    #[cfg(feature = "test-enterprise")]
    #[tokio::test]
    async fn test_connect_with_invalid_token() -> anyhow::Result<()> {
        use crate::{TaosBuilder, TmqBuilder};
        use taos_query::prelude::*;

        let taos = TaosBuilder::from_dsn("taos://localhost:6030")?
            .build()
            .await?;

        taos.exec_many([
            "drop topic if exists topic_1772587689",
            "drop database if exists test_1772587689",
            "create database test_1772587689",
            "create topic topic_1772587689 as database test_1772587689",
        ])
        .await?;

        let tmq = TmqBuilder::from_dsn(
            "taos://invalid_user:invalid_pass@localhost:6030?group.id=9378&td.connect.token=invalid_token"
        )?;
        let err = tmq.build().await.unwrap_err();
        assert!(err.to_string().contains("Invalid token"));

        let tmq = TmqBuilder::from_dsn(
            "taos://invalid_user:invalid_pass@localhost:6030?group.id=7362&bearer_token=invalid_token"
        )?;
        let err = tmq.build().await.unwrap_err();
        assert!(err.to_string().contains("Invalid token"));

        let tmq = TmqBuilder::from_dsn(
            "taos://invalid_user:invalid_pass@localhost:6030?group.id=8392&bearerToken=invalid_token"
        )?;
        let err = tmq.build().await.unwrap_err();
        assert!(err.to_string().contains("Invalid token"));

        tokio::time::sleep(Duration::from_secs(3)).await;

        taos.exec_many([
            "drop topic if exists topic_1772587689",
            "drop database if exists test_1772587689",
        ])
        .await?;

        Ok(())
    }

    #[cfg(feature = "test-enterprise")]
    #[tokio::test]
    async fn test_token_priority() -> anyhow::Result<()> {
        use crate::{TaosBuilder, TmqBuilder};
        use taos_query::prelude::*;
        use taos_query::util::test_utils::test_username;

        let taos = TaosBuilder::from_dsn("taos://localhost:6030")?
            .build()
            .await?;

        taos.exec_many([
            "drop token if exists token_1772590919",
            "drop topic if exists topic_1772590919",
            "drop database if exists test_1772590919",
            "create database test_1772590919",
            "create topic topic_1772590919 as database test_1772590919",
        ])
        .await?;

        let mut rs = taos
            .query(format!(
                "create token token_1772590919 from user {}",
                test_username()
            ))
            .await?;
        let mut rows: Vec<String> = rs.deserialize().try_collect().await?;
        assert_eq!(rows.len(), 1);
        let token = rows.remove(0);

        let tmq = TmqBuilder::from_dsn(format!(
            "taos://invalid_user:invalid_pass@localhost:6030?group.id=7465&td.connect.token={token}&bearer_token=invalid_token"
        ))?;
        let mut consumer = tmq.build().await?;
        consumer.subscribe(["topic_1772590919"]).await?;
        consumer.unsubscribe().await;

        let tmq = TmqBuilder::from_dsn(format!(
            "taos://invalid_user:invalid_pass@localhost:6030?group.id=6152&td.connect.token={token}&bearerToken=invalid_token"
        ))?;
        let mut consumer = tmq.build().await?;
        consumer.subscribe(["topic_1772590919"]).await?;
        consumer.unsubscribe().await;

        let tmq = TmqBuilder::from_dsn(format!(
            "taos://invalid_user:invalid_pass@localhost:6030?group.id=8764&bearerToken={token}&bearer_token=invalid_token"
        ))?;
        let mut consumer = tmq.build().await?;
        consumer.subscribe(["topic_1772590919"]).await?;
        consumer.unsubscribe().await;

        let tmq = TmqBuilder::from_dsn(format!(
            "taos://invalid_user:invalid_pass@localhost:6030?group.id=9876&bearerToken={token}"
        ))?;
        let mut consumer = tmq.build().await?;
        consumer.subscribe(["topic_1772590919"]).await?;
        consumer.unsubscribe().await;

        let tmq = TmqBuilder::from_dsn(format!(
            "taos://invalid_user:invalid_pass@localhost:6030?group.id=1823&bearer_token={token}"
        ))?;
        let mut consumer = tmq.build().await?;
        consumer.subscribe(["topic_1772590919"]).await?;
        consumer.unsubscribe().await;

        tokio::time::sleep(Duration::from_secs(3)).await;

        taos.exec_many([
            "drop token if exists token_1772590919",
            "drop topic if exists topic_1772590919",
            "drop database if exists test_1772590919",
        ])
        .await?;

        Ok(())
    }
}
