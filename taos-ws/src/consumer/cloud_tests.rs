mod cases {
    use super::*;

    use std::time::Duration;

    use taos_query::prelude::*;
    use tokio::sync::{mpsc, oneshot};

    use crate::consumer::{Data, Meta};
    use crate::{TaosBuilder, TmqBuilder};

    #[tokio::test]
    async fn test_poll() -> anyhow::Result<()> {
        let _ = tracing_subscriber::fmt()
            .with_file(true)
            .with_line_number(true)
            .with_max_level(tracing::Level::INFO)
            .compact()
            .try_init();

        let url = std::env::var("TDENGINE_CLOUD_URL");
        if url.is_err() {
            tracing::warn!("TDENGINE_CLOUD_URL is not set, skip test_poll");
            return Ok(());
        }

        let token = std::env::var("TDENGINE_CLOUD_TOKEN");
        if token.is_err() {
            tracing::warn!("TDENGINE_CLOUD_TOKEN is not set, skip test_poll");
            return Ok(());
        }

        let url = url.unwrap();
        let token = token.unwrap();

        let group_id = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();

        let dsn = format!("{url}?token={token}&group.id={group_id}&auto.offset.reset=earliest",);

        let (msg_tx, mut msg_rx) =
            mpsc::channel::<(MessageSet<Meta, Data>, oneshot::Sender<()>)>(64);

        let cnt_handle: tokio::task::JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            let mut cnt = 0;
            while let Some((mut msg, done_tx)) = msg_rx.recv().await {
                if let Some(data) = msg.data() {
                    while let Some(block) = data.fetch_block().await? {
                        cnt += block.nrows();
                    }
                }
                let _ = done_tx.send(());
            }
            assert_eq!(cnt, 100);
            Ok(())
        });

        let poll_handle: tokio::task::JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            let tmq = TmqBuilder::from_dsn(dsn)?;
            let mut consumer = tmq.build().await?;
            consumer.subscribe(["rust_tmq_test_topic"]).await?;

            let timeout = Timeout::Duration(Duration::from_secs(5));

            loop {
                let res = consumer.recv_timeout(timeout).await;
                if let Some((offset, message)) = res? {
                    let (done_tx, done_rx) = oneshot::channel();
                    msg_tx.send((message, done_tx)).await?;
                    let _ = done_rx.await;
                    consumer.commit(offset).await?;
                } else {
                    break;
                }
            }

            consumer.unsubscribe().await;

            Ok(())
        });

        poll_handle.await??;
        cnt_handle.await??;

        let taos = TaosBuilder::from_dsn(format!("{url}/rust_test?token={token}"))?
            .build()
            .await?;

        taos.exec(format!(
            "drop consumer group `{group_id}` on rust_tmq_test_topic"
        ))
        .await?;

        Ok(())
    }
}
