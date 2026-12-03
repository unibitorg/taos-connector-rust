mod cases {
    use super::super::*;

    #[cfg(feature = "test-enterprise")]
    #[tokio::test]
    async fn test_connect_with_totp() -> anyhow::Result<()> {
        use taos_query::util::totp::*;

        let taos = TaosBuilder::from_dsn("ws://localhost:6041")?
            .build()
            .await?;

        taos.exec("drop user totp_user").await.ok();

        let totp_seed = generate_totp_seed(64);
        taos.exec(format!(
            "create user totp_user pass 'totp_pass_1' totpseed '{totp_seed}'"
        ))
        .await?;

        let totp_secret = generate_totp_secret(totp_seed.as_bytes());
        let totp_code = generate_totp_code(&totp_secret);

        let taost = TaosBuilder::from_dsn(format!(
            "ws://totp_user:totp_pass_1@localhost:6041?totp_code={totp_code}"
        ))?
        .build()
        .await?;

        let mut rs = taost.query("select 1").await?;
        let rows: Vec<String> = rs.deserialize().try_collect().await?;
        assert_eq!(rows, vec!["1".to_string()]);

        taos.exec("drop user totp_user").await?;

        Ok(())
    }

    #[cfg(feature = "test-enterprise")]
    #[tokio::test]
    async fn test_connect_with_totp_twice() -> anyhow::Result<()> {
        use taos_query::util::totp::*;

        let taos = TaosBuilder::from_dsn("ws://localhost:6041")?
            .build()
            .await?;

        taos.exec("drop user tw_totp_user").await.ok();

        let totp_seed = generate_totp_seed(64);
        taos.exec(format!(
            "create user tw_totp_user pass 'totp_pass_1' totpseed '{totp_seed}'"
        ))
        .await?;

        let totp_secret = generate_totp_secret(totp_seed.as_bytes());
        let totp_code = generate_totp_code(&totp_secret);

        let taost = TaosBuilder::from_dsn(format!(
            "ws://tw_totp_user:totp_pass_1@localhost:6041?totp_code={totp_code}"
        ))?
        .build()
        .await?;

        let mut rs = taost.query("select 1").await?;
        let rows: Vec<String> = rs.deserialize().try_collect().await?;
        assert_eq!(rows, vec!["1".to_string()]);

        let taost = TaosBuilder::from_dsn(format!(
            "ws://tw_totp_user:totp_pass_1@localhost:6041?totp_code={totp_code}"
        ))?
        .build()
        .await?;

        let mut rs = taost.query("select 1").await?;
        let rows: Vec<String> = rs.deserialize().try_collect().await?;
        assert_eq!(rows, vec!["1".to_string()]);

        taos.exec("drop user tw_totp_user").await?;

        Ok(())
    }

    #[cfg(feature = "test-enterprise")]
    #[tokio::test]
    async fn test_connect_with_invalid_totp_code() -> anyhow::Result<()> {
        let err = TaosBuilder::from_dsn("ws://localhost:6041?totp_code=xxx")?
            .build()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Invalid TOTP code"));
        Ok(())
    }

    #[cfg(feature = "test-enterprise")]
    #[tokio::test]
    async fn test_connect_with_token() -> anyhow::Result<()> {
        let taos = TaosBuilder::from_dsn("ws://localhost:6041")?
            .build()
            .await?;

        taos.exec("drop user token_user").await.ok();
        taos.exec("create user token_user pass 'token_pass_1'")
            .await?;

        let mut rs = taos
            .query("create token test_bearer_token from user token_user")
            .await?;
        let rows: Vec<String> = rs.deserialize().try_collect().await?;
        assert_eq!(rows.len(), 1);
        let token = &rows[0];

        let taost = TaosBuilder::from_dsn(format!("ws://localhost:6041?bearer_token={token}"))?
            .build()
            .await?;

        let mut rs = taost.query("select 1").await?;
        let rows: Vec<String> = rs.deserialize().try_collect().await?;
        assert_eq!(rows, vec!["1".to_string()]);

        let taost = TaosBuilder::from_dsn(format!("ws://localhost:6041?bearer_token={token}"))?
            .build()
            .await?;

        let mut rs = taost.query("select 1").await?;
        let rows: Vec<String> = rs.deserialize().try_collect().await?;
        assert_eq!(rows, vec!["1".to_string()]);

        taos.exec("drop user token_user").await?;

        Ok(())
    }

    #[cfg(feature = "test-enterprise")]
    #[tokio::test]
    async fn test_connect_with_invalid_token() -> anyhow::Result<()> {
        let err = TaosBuilder::from_dsn("ws://localhost:6041?bearer_token=xxx")?
            .build()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Invalid token"));
        Ok(())
    }

    #[cfg(feature = "test-enterprise")]
    #[tokio::test]
    async fn test_connect_with_totp_and_token() -> anyhow::Result<()> {
        use taos_query::util::totp::*;

        let taos = TaosBuilder::from_dsn("ws://localhost:6041")?
            .build()
            .await?;

        taos.exec("drop user tt_totp_user").await.ok();

        let totp_seed = generate_totp_seed(255);
        taos.exec(format!(
            "create user tt_totp_user pass 'totp_pass_1' totpseed '{totp_seed}'"
        ))
        .await?;

        let totp_secret = generate_totp_secret(totp_seed.as_bytes());
        let totp_code = generate_totp_code(&totp_secret);

        let taost = TaosBuilder::from_dsn(format!(
            "ws://tt_totp_user:totp_pass_1@localhost:6041?totp_code={totp_code}"
        ))?
        .build()
        .await?;

        let mut rs = taost.query("select 1").await?;
        let rows: Vec<String> = rs.deserialize().try_collect().await?;
        assert_eq!(rows, vec!["1".to_string()]);

        taos.exec("drop user tt_token_user").await.ok();
        taos.exec("create user tt_token_user pass 'token_pass_1'")
            .await?;

        let mut rs = taos
            .query("create token test_tt_bearer_token from user tt_token_user")
            .await?;
        let rows: Vec<String> = rs.deserialize().try_collect().await?;
        assert_eq!(rows.len(), 1);
        let token = &rows[0];

        let taost = TaosBuilder::from_dsn(format!("ws://localhost:6041?bearer_token={token}"))?
            .build()
            .await?;

        let mut rs = taost.query("select 1").await?;
        let rows: Vec<String> = rs.deserialize().try_collect().await?;
        assert_eq!(rows, vec!["1".to_string()]);

        let taost = TaosBuilder::from_dsn(format!(
            "ws://tt_token_user:token_pass_1@localhost:6041?totp_code={totp_code}"
        ))?
        .build()
        .await?;

        let mut rs = taost.query("select 1").await?;
        let rows: Vec<String> = rs.deserialize().try_collect().await?;
        assert_eq!(rows, vec!["1".to_string()]);

        let taost = TaosBuilder::from_dsn(format!(
            "ws://tt_totp_user:totp_pass_1@localhost:6041?bearer_token={token}"
        ))?
        .build()
        .await?;

        let mut rs = taost.query("select 1").await?;
        let rows: Vec<String> = rs.deserialize().try_collect().await?;
        assert_eq!(rows, vec!["1".to_string()]);

        let taost = TaosBuilder::from_dsn(format!(
             "ws://tt_totp_user:totp_pass_1@localhost:6041?totp_code={totp_code}&bearer_token={token}"
        ))?
        .build()
        .await?;

        let mut rs = taost.query("select 1").await?;
        let rows: Vec<String> = rs.deserialize().try_collect().await?;
        assert_eq!(rows, vec!["1".to_string()]);

        taos.exec_many(["drop user tt_totp_user", "drop user tt_token_user"])
            .await?;

        Ok(())
    }
}
