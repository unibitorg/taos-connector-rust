mod cases {
    use super::super::*;

    #[cfg(feature = "test-enterprise")]
    #[tokio::test]
    async fn test_connect_with_td_connect_token() -> anyhow::Result<()> {
        use taos_query::prelude::*;
        use taos_query::util::test_utils::test_username;

        let taos = TaosBuilder::from_dsn("ws://localhost:6041")?
            .build()
            .await?;

        taos.exec_many([
            "drop token if exists token_1772264645",
            "drop topic if exists topic_1772264645",
            "drop database if exists test_1772264645",
            "create database test_1772264645",
            "create topic topic_1772264645 as database test_1772264645",
            "use test_1772264645",
            "create table t0 (ts timestamp, c1 int)",
        ])
        .await?;

        let mut rs = taos
            .query(format!(
                "create token token_1772264645 from user {}",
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
                    while let Some(block) = data.fetch_block().await? {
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
                "ws://invalid_user:invalid_pass@localhost:6041?group.id=3749&auto.offset.reset=earliest&td.connect.token={token}"
            ))?;
            let mut consumer = tmq.build().await?;
            consumer.subscribe(["topic_1772264645"]).await?;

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
            "drop token if exists token_1772264645",
            "drop topic if exists topic_1772264645",
            "drop database if exists test_1772264645",
        ])
        .await?;

        Ok(())
    }

    #[cfg(feature = "test-enterprise")]
    #[tokio::test]
    async fn test_connect_with_bearer_token() -> anyhow::Result<()> {
        use taos_query::prelude::*;
        use taos_query::util::test_utils::test_username;

        let taos = TaosBuilder::from_dsn("ws://localhost:6041")?
            .build()
            .await?;

        taos.exec_many([
            "drop token if exists token_1772505637",
            "drop topic if exists topic_1772505637",
            "drop database if exists test_1772505637",
            "create database test_1772505637",
            "create topic topic_1772505637 as database test_1772505637",
            "use test_1772505637",
            "create table t0 (ts timestamp, c1 int)",
        ])
        .await?;

        let mut rs = taos
            .query(format!(
                "create token token_1772505637 from user {}",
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
                    while let Some(block) = data.fetch_block().await? {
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
                "ws://invalid_user:invalid_pass@localhost:6041?group.id=8463&auto.offset.reset=earliest&bearer_token={token}"
            ))?;
            let mut consumer = tmq.build().await?;
            consumer.subscribe(["topic_1772505637"]).await?;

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
            "drop token if exists token_1772505637",
            "drop topic if exists topic_1772505637",
            "drop database if exists test_1772505637",
        ])
        .await?;

        Ok(())
    }

    #[cfg(feature = "test-enterprise")]
    #[tokio::test]
    async fn test_connect_with_invalid_token() -> anyhow::Result<()> {
        use taos_query::prelude::*;

        let taos = TaosBuilder::from_dsn("ws://localhost:6041")?
            .build()
            .await?;

        taos.exec_many([
            "drop topic if exists topic_1772507246",
            "drop database if exists test_1772507246",
            "create database test_1772507246",
            "create topic topic_1772507246 as database test_1772507246",
            "use test_1772507246",
            "create table t0 (ts timestamp, c1 int)",
        ])
        .await?;

        let tmq = TmqBuilder::from_dsn(
            "ws://invalid_user:invalid_pass@localhost:6041?group.id=8367&td.connect.token=invalid_token"
        )?;
        let mut consumer = tmq.build().await?;
        let err = consumer.subscribe(["topic_1772507246"]).await.unwrap_err();
        assert!(err.to_string().contains("Invalid token"));

        let tmq = TmqBuilder::from_dsn(
            "ws://invalid_user:invalid_pass@localhost:6041?group.id=8367&bearer_token=invalid_token"
        )?;
        let mut consumer = tmq.build().await?;
        let err = consumer.subscribe(["topic_1772507246"]).await.unwrap_err();
        assert!(err.to_string().contains("Invalid token"));

        let tmq = TmqBuilder::from_dsn(
            "ws://invalid_user:invalid_pass@localhost:6041?group.id=8367&bearer_token=",
        )?;
        let mut consumer = tmq.build().await?;
        let err = consumer.subscribe(["topic_1772507246"]).await.unwrap_err();
        assert!(err.to_string().contains("Invalid token"));

        tokio::time::sleep(Duration::from_secs(3)).await;

        taos.exec_many([
            "drop topic if exists topic_1772507246",
            "drop database if exists test_1772507246",
        ])
        .await?;

        Ok(())
    }

    #[cfg(feature = "test-enterprise")]
    #[tokio::test]
    async fn test_token_priority() -> anyhow::Result<()> {
        use taos_query::prelude::*;
        use taos_query::util::test_utils::test_username;

        let taos = TaosBuilder::from_dsn("ws://localhost:6041")?
            .build()
            .await?;

        taos.exec_many([
            "drop token if exists token_1772595214",
            "drop topic if exists topic_1772595214",
            "drop database if exists test_1772595214",
            "create database test_1772595214",
            "create topic topic_1772595214 as database test_1772595214",
            "use test_1772595214",
            "create table t0 (ts timestamp, c1 int)",
        ])
        .await?;

        let mut rs = taos
            .query(format!(
                "create token token_1772595214 from user {}",
                test_username()
            ))
            .await?;
        let mut rows: Vec<String> = rs.deserialize().try_collect().await?;
        assert_eq!(rows.len(), 1);
        let token = rows.remove(0);

        let tmq = TmqBuilder::from_dsn(format!(
            "ws://invalid_user:invalid_pass@localhost:6041?group.id=8367&td.connect.token={token}&bearer_token=invalid_token"
        ))?;
        let mut consumer = tmq.build().await?;
        consumer.subscribe(["topic_1772595214"]).await?;
        consumer.unsubscribe().await;

        let tmq = TmqBuilder::from_dsn(format!(
            "ws://invalid_user:invalid_pass@localhost:6041?group.id=8367&td.connect.token={token}"
        ))?;
        let mut consumer = tmq.build().await?;
        consumer.subscribe(["topic_1772595214"]).await?;
        consumer.unsubscribe().await;

        let tmq = TmqBuilder::from_dsn(format!(
            "ws://invalid_user:invalid_pass@localhost:6041?group.id=8367&bearer_token={token}"
        ))?;
        let mut consumer = tmq.build().await?;
        consumer.subscribe(["topic_1772595214"]).await?;
        consumer.unsubscribe().await;

        tokio::time::sleep(Duration::from_secs(3)).await;

        taos.exec_many([
            "drop token if exists token_1772595214",
            "drop topic if exists topic_1772595214",
            "drop database if exists test_1772595214",
        ])
        .await?;

        Ok(())
    }
}
