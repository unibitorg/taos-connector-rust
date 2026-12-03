mod cases {
    use super::*;

    use futures::{SinkExt, StreamExt};

    use crate::query::messages::{ToMessage, WsRecv, WsRecvData, WsSend};
    use crate::*;

    #[tokio::test]
    async fn test_conncet() -> Result<(), anyhow::Error> {
        let _ = tracing_subscriber::fmt()
            .with_file(true)
            .with_line_number(true)
            .with_max_level(tracing::Level::INFO)
            .compact()
            .try_init();

        let url = std::env::var("TDENGINE_CLOUD_URL");
        if url.is_err() {
            tracing::warn!("TDENGINE_CLOUD_URL is not set, skip test_conncet");
            return Ok(());
        }

        let token = std::env::var("TDENGINE_CLOUD_TOKEN");
        if token.is_err() {
            tracing::warn!("TDENGINE_CLOUD_TOKEN is not set, skip test_conncet");
            return Ok(());
        }

        let dsn = format!("{}/rust_test?token={}", url.unwrap(), token.unwrap());
        let builder = TaosBuilder::from_dsn(dsn)?;
        let (ws, _) = builder.connect().await?;
        let (mut sender, mut reader) = ws.split();

        sender.send(WsSend::Version.to_msg()).await?;

        loop {
            if let Some(Ok(message)) = reader.next().await {
                let text = message.to_text().unwrap();
                let recv: WsRecv = serde_json::from_str(text).unwrap();
                assert_eq!(recv.code, 0);
                if let WsRecvData::Version { version, .. } = recv.data {
                    tracing::info!("server version: {version}");
                    break;
                }
            }
        }

        Ok(())
    }
}
