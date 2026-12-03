mod cases {
    use super::super::*;

    #[tokio::test]
    async fn test_connect() -> Result<(), anyhow::Error> {
        let _ = tracing_subscriber::fmt()
            .with_file(true)
            .with_line_number(true)
            .with_max_level(tracing::Level::INFO)
            .compact()
            .try_init();

        let builder = TaosBuilder::from_dsn("ws://localhost:6041")?;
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

    #[tokio::test]
    async fn test_connect_enable_tcp_nodelay() -> Result<(), anyhow::Error> {
        let _ = tracing_subscriber::fmt()
            .with_file(true)
            .with_line_number(true)
            .with_max_level(tracing::Level::INFO)
            .compact()
            .try_init();

        let cases = ["true", "false", ""];
        for tcp_nodelay_val in cases {
            let dsn = format!("ws://localhost:6041?tcp_nodelay={tcp_nodelay_val}");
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
        }

        Ok(())
    }

    #[test]
    fn test_conn_timeout() -> Result<(), anyhow::Error> {
        let builder = TaosBuilder::from_dsn("ws://localhost:6041?conn_timeout=20")?;
        assert_eq!(builder.conn_timeout, Duration::from_secs(20));

        let builder = TaosBuilder::from_dsn("ws://localhost:6041")?;
        assert_eq!(builder.conn_timeout, Duration::from_secs(10));

        let builder = TaosBuilder::from_dsn("ws://localhost:6041?conn_timeout=2x")?;
        assert_eq!(builder.conn_timeout, Duration::from_secs(10));

        Ok(())
    }

    #[test]
    fn test_version_prefer() -> Result<(), anyhow::Error> {
        let builder = TaosBuilder::from_dsn("ws://localhost:6041")?;
        assert_eq!(builder.version_prefer, "2.x");

        let builder = TaosBuilder::from_dsn("ws://localhost:6041?version_prefer=2.x")?;
        assert_eq!(builder.version_prefer, "2.x");

        let builder = TaosBuilder::from_dsn("ws://localhost:6041?version_prefer=3.x")?;
        assert_eq!(builder.version_prefer, "3.x");

        let err = TaosBuilder::from_dsn("ws://localhost:6041?version_prefer=4.x").unwrap_err();
        assert!(err
            .message()
            .contains("invalid parameter for version_prefer: 4.x"),);

        Ok(())
    }

    #[test]
    fn test_taos_builder_available_params() {
        use taos_query::TBuilder;

        assert_eq!(TaosBuilder::available_params(), ["token", "adapter_ha"]);
    }

    #[tokio::test]
    async fn test_report_user_ip_and_app() -> anyhow::Result<()> {
        #[derive(Debug, serde::Deserialize)]
        struct Record {
            user_ip: String,
            user_app: String,
        }

        {
            let taos = TaosBuilder::from_dsn(
                "ws://localhost:6041?user_ip=192.168.1.1&user_app=rust_test",
            )?
            .build()
            .await?;

            tokio::time::sleep(Duration::from_secs(2)).await;

            let mut rs = taos.query("show connections").await?;
            let records: Vec<Record> = rs.deserialize().try_collect().await?;
            let found = records
                .iter()
                .any(|record| record.user_ip == "192.168.1.1" && record.user_app == "rust_test");
            assert!(found);
        }

        {
            let taos = TaosBuilder::from_dsn(
                "ws://localhost:6041?user_ip=  192.168.1.2  &user_app=  rust_test  ",
            )?
            .build()
            .await?;

            tokio::time::sleep(Duration::from_secs(2)).await;

            let mut rs = taos.query("show connections").await?;
            let records: Vec<Record> = rs.deserialize().try_collect().await?;
            let found = records
                .iter()
                .any(|record| record.user_ip == "192.168.1.2" && record.user_app == "rust_test");
            assert!(found);
        }

        Ok(())
    }

    #[cfg(feature = "test-new-feat")]
    #[tokio::test]
    async fn test_report_connector_info() -> anyhow::Result<()> {
        #[derive(Debug, serde::Deserialize)]
        struct Record {
            connector_info: String,
        }

        {
            let taos = TaosBuilder::from_dsn("ws://localhost:6041")?
                .build()
                .await?;

            tokio::time::sleep(Duration::from_secs(2)).await;

            let mut rs = taos.query("show connections").await?;
            let records: Vec<Record> = rs.deserialize().try_collect().await?;
            let found = records
                .iter()
                .any(|record| record.connector_info == CONNECTOR_INFO);
            assert!(found);
        }

        {
            let taos = TaosBuilder::from_dsn("ws://localhost:6041?connector_info=rust-0.0.1")?
                .build()
                .await?;

            tokio::time::sleep(Duration::from_secs(2)).await;

            let mut rs = taos.query("show connections").await?;
            let records: Vec<Record> = rs.deserialize().try_collect().await?;
            let found = records
                .iter()
                .any(|record| record.connector_info == "rust-0.0.1");
            assert!(found);
        }

        Ok(())
    }
}
