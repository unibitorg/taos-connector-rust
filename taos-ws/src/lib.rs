#![recursion_limit = "256"]
use std::fmt::{Debug, Display};

use log::warn;
use once_cell::sync::OnceCell;

use taos_query::prelude::Code;
use taos_query::util::Edition;
use taos_query::{DsnError, IntoDsn, RawResult};

pub mod stmt;
pub use stmt::Stmt;

// pub mod tmq;
pub mod consumer;
pub use consumer::{Consumer, Offset, TmqBuilder};

pub mod query;
pub use query::ResultSet;
pub use query::Taos;

pub mod schemaless;

pub(crate) use taos_query::block_in_place_or_global;
mod connection;
use connection::ConnectionOptions;

pub mod client;
pub use client::ClientConfig;

#[derive(Debug, Clone)]
pub struct TaosBuilder {
    options: ConnectionOptions,
    server_version: OnceCell<String>,
}

#[derive(Debug, thiserror::Error)]
pub struct Error {
    code: Code,
    source: anyhow::Error,
}

impl Error {
    pub const fn errno(&self) -> Code {
        self.code
    }
    pub fn errstr(&self) -> String {
        self.source.to_string()
    }
}

impl Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.source.to_string())
    }
}

impl From<DsnError> for Error {
    fn from(err: DsnError) -> Self {
        Error {
            code: Code::FAILED,
            source: err.into(),
        }
    }
}
impl From<query::asyn::Error> for Error {
    fn from(err: query::asyn::Error) -> Self {
        Error {
            code: Code::FAILED,
            source: err.into(),
        }
    }
}

impl taos_query::TBuilder for TaosBuilder {
    type Target = Taos;

    fn available_params() -> &'static [&'static str] {
        &["token"]
    }

    fn from_dsn<D: IntoDsn>(dsn: D) -> RawResult<Self> {
        Self::from_dsn(dsn.into_dsn()?)
    }

    fn client_version() -> &'static str {
        "0"
    }
    fn ping(&self, taos: &mut Self::Target) -> RawResult<()> {
        taos_query::Queryable::exec(taos, "select server_status()").map(|_| ())
    }

    fn ready(&self) -> bool {
        true
    }

    fn build(&self) -> RawResult<Self::Target> {
        Ok(Taos::new(self.options.clone()))
    }

    fn server_version(&self) -> RawResult<&str> {
        if let Some(v) = self.server_version.get() {
            Ok(v.as_str())
        } else {
            let conn = self.build()?;
            use taos_query::prelude::sync::Queryable;
            let v: String = Queryable::query_one(&conn, "select server_version()")?.unwrap();
            Ok(match self.server_version.try_insert(v) {
                Ok(v) => v.as_str(),
                Err((v, _)) => v.as_str(),
            })
        }
    }
    fn is_enterprise_edition(&self) -> RawResult<bool> {
        if self.options.is_cloud() {
            return Ok(true);
        }

        let taos = self.build()?;

        use taos_query::prelude::sync::Queryable;
        let grant: RawResult<Option<(String, bool)>> = Queryable::query_one(
            &taos,
            "select version, (expire_time < now) from information_schema.ins_cluster",
        );

        let edition = if let Ok(Some((edition, expired))) = grant {
            Edition::new(edition, expired)
        } else {
            let grant: RawResult<Option<(String, (), String)>> =
                Queryable::query_one(&taos, "show grants");

            if let Ok(Some((edition, _, expired))) = grant {
                Edition::new(
                    edition.trim(),
                    expired.trim() == "false" || expired.trim() == "unlimited",
                )
            } else {
                warn!("Can't check enterprise edition with either \"show cluster\" or \"show grants\"");
                Edition::new("unknown", true)
            }
        };
        Ok(edition.is_enterprise_edition())
    }

    fn get_edition(&self) -> RawResult<Edition> {
        if self.options.is_cloud() {
            let edition = Edition::new("cloud", false);
            return Ok(edition);
        }

        let taos = self.build()?;

        use taos_query::prelude::sync::Queryable;
        let grant: RawResult<Option<(String, bool)>> = Queryable::query_one(
            &taos,
            "select version, (expire_time < now) from information_schema.ins_cluster",
        );

        let edition = if let Ok(Some((edition, expired))) = grant {
            Edition::new(edition, expired)
        } else {
            let grant: RawResult<Option<(String, (), String)>> =
                Queryable::query_one(&taos, "show grants");

            if let Ok(Some((edition, _, expired))) = grant {
                Edition::new(
                    edition.trim(),
                    expired.trim() == "false" || expired.trim() == "unlimited",
                )
            } else {
                warn!("Can't check enterprise edition with either \"show cluster\" or \"show grants\"");
                Edition::new("unknown", true)
            }
        };
        Ok(edition)
    }
}

#[async_trait::async_trait]
impl taos_query::AsyncTBuilder for TaosBuilder {
    type Target = Taos;

    fn from_dsn<D: IntoDsn>(dsn: D) -> RawResult<Self> {
        Self::from_dsn(dsn.into_dsn()?)
    }

    fn client_version() -> &'static str {
        "0"
    }
    async fn ping(&self, taos: &mut Self::Target) -> RawResult<()> {
        taos_query::AsyncQueryable::exec(taos, "select server_status()")
            .await
            .map(|_| ())
    }

    async fn ready(&self) -> bool {
        true
    }

    async fn build(&self) -> RawResult<Self::Target> {
        Ok(Taos::new(self.options.clone()))
    }

    async fn server_version(&self) -> RawResult<&str> {
        if let Some(v) = self.server_version.get() {
            Ok(v.as_str())
        } else {
            let conn = <Self as taos_query::AsyncTBuilder>::build(self).await?;
            use taos_query::prelude::AsyncQueryable;
            let v: String = AsyncQueryable::query_one(&conn, "select server_version()")
                .await?
                .unwrap();
            Ok(match self.server_version.try_insert(v) {
                Ok(v) => v.as_str(),
                Err((v, _)) => v.as_str(),
            })
        }
    }
    async fn is_enterprise_edition(&self) -> RawResult<bool> {
        use taos_query::prelude::AsyncQueryable;

        let taos = self.build().await?;
        // Ensue server is ready.
        taos.exec("select server_status()").await?;

        match self.options.is_cloud() {
            true => return Ok(true),
            false => (),
        }

        let grant: RawResult<Option<(String, bool)>> = AsyncQueryable::query_one(
            &taos,
            "select version, (expire_time < now) from information_schema.ins_cluster",
        )
        .await;

        let edition = if let Ok(Some((edition, expired))) = grant {
            Edition::new(edition, expired)
        } else {
            let grant: RawResult<Option<(String, (), String)>> =
                AsyncQueryable::query_one(&taos, "show grants").await;

            if let Ok(Some((edition, _, expired))) = grant {
                Edition::new(
                    edition.trim(),
                    expired.trim() == "false" || expired.trim() == "unlimited",
                )
            } else {
                warn!("Can't check enterprise edition with either \"show cluster\" or \"show grants\"");
                Edition::new("unknown", true)
            }
        };
        Ok(edition.is_enterprise_edition())
    }

    async fn get_edition(&self) -> RawResult<Edition> {
        use taos_query::prelude::AsyncQueryable;

        let taos = self.build().await?;
        // Ensure server is ready.
        taos.exec("select server_status()").await?;

        match self.options.is_cloud() {
            true => {
                let edition = Edition::new("cloud", false);
                return Ok(edition);
            }
            false => (),
        }

        let grant: RawResult<Option<(String, bool)>> = AsyncQueryable::query_one(
            &taos,
            "select version, (expire_time < now) from information_schema.ins_cluster",
        )
        .await;

        let edition = if let Ok(Some((edition, expired))) = grant {
            Edition::new(edition, expired)
        } else {
            let grant: RawResult<Option<(String, (), String)>> =
                AsyncQueryable::query_one(&taos, "show grants").await;

            if let Ok(Some((edition, _, expired))) = grant {
                Edition::new(
                    edition.trim(),
                    expired.trim() == "false" || expired.trim() == "unlimited",
                )
            } else {
                warn!("Can't check enterprise edition with either \"show cluster\" or \"show grants\"");
                Edition::new("unknown", true)
            }
        };
        Ok(edition)
    }
}

impl TaosBuilder {
    pub fn from_dsn(dsn: impl IntoDsn) -> RawResult<Self> {
        Ok(Self::from_options(ConnectionOptions::from_dsn(dsn)?))
    }

    fn from_options(options: ConnectionOptions) -> Self {
        Self {
            options,
            server_version: OnceCell::new(),
        }
    }
}

#[cfg(feature = "rustls")]
#[cfg(test)]
mod lib_tests {

    use crate::{
        query::infra::{ToMessage, WsRecv, WsSend},
        *,
    };
    use futures::{SinkExt, StreamExt};
    use std::time::Duration;
    use tracing::*;
    use tracing_subscriber::util::SubscriberInitExt;
    use ws_tool::frame::OpCode;

    #[cfg(feature = "rustls")]
    #[tokio::test]
    async fn test_build_stream() -> Result<(), anyhow::Error> {
        let _subscriber = tracing_subscriber::fmt::fmt()
            .with_max_level(Level::INFO)
            .with_file(true)
            .with_line_number(true)
            .finish();
        let _ = _subscriber.try_init();

        let dsn = std::env::var("TEST_CLOUD_DSN").unwrap_or("http://localhost:6041".to_string());
        let builder = ConnectionOptions::from_dsn(dsn).unwrap();
        let url = builder.to_query_url();
        let ws = builder.build_stream(url).await.unwrap();

        let (mut sender, mut reader) = ws.split();

        let version = WsSend::Version;
        sender.send(version.to_tungstenite_msg()).await?;

        let message = tokio::time::timeout(Duration::from_secs(5), reader.next())
            .await?
            .ok_or_else(|| anyhow::anyhow!("connection closed before version response"))??;
        let recv: WsRecv = serde_json::from_str(message.to_text()?)?;
        assert_eq!(recv.code, 0);
        assert!(matches!(
            recv.data,
            crate::query::infra::WsRecvData::Version { .. }
        ));
        sender.close().await?;

        Ok(())
    }

    #[cfg(feature = "rustls")]
    #[tokio::test]
    async fn test_ws_tool_build_stream() -> Result<(), anyhow::Error> {
        let _subscriber = tracing_subscriber::fmt::fmt()
            .with_max_level(Level::DEBUG)
            .with_file(true)
            .with_line_number(true)
            .finish();
        let _ = _subscriber.try_init();

        let dsn = std::env::var("TEST_CLOUD_DSN").unwrap_or("http://localhost:6041".to_string());

        let builder = ConnectionOptions::from_dsn(dsn).unwrap();
        let url = builder.to_query_url();
        let ws = builder.ws_tool_build_stream(url).await.unwrap();

        let (mut sink, mut source) = ws.split();

        let version = WsSend::Version;
        source
            .send(OpCode::Text, &serde_json::to_vec(&version)?)
            .await?;

        let (header, payload) =
            tokio::time::timeout(Duration::from_secs(5), sink.receive()).await??;
        assert_eq!(header.code, OpCode::Text);
        let recv: WsRecv = serde_json::from_slice(&payload)?;
        assert_eq!(recv.code, 0);
        assert!(matches!(
            recv.data,
            crate::query::infra::WsRecvData::Version { .. }
        ));
        source.send(OpCode::Close, &[]).await?;

        Ok(())
    }
}

#[cfg(feature = "deflate")]
#[cfg(test)]
mod lib_deflate_tests {

    use crate::{
        query::infra::{WsRecv, WsSend},
        *,
    };
    use std::time::Duration;
    use tracing::*;
    use tracing_subscriber::util::SubscriberInitExt;
    use ws_tool::frame::OpCode;

    #[cfg(feature = "deflate")]
    #[tokio::test]
    async fn test_ws_tool_build_stream_with_deflate() -> Result<(), anyhow::Error> {
        let _subscriber = tracing_subscriber::fmt::fmt()
            .with_max_level(Level::DEBUG)
            .with_file(true)
            .with_line_number(true)
            .finish();
        let _ = _subscriber.try_init();

        let dsn = std::env::var("TEST_CLOUD_DSN").unwrap_or("http://localhost:6041".to_string());

        let builder = ConnectionOptions::from_dsn(dsn).unwrap();
        let url = builder.to_query_url();
        let ws = builder.ws_tool_build_stream(url).await.unwrap();

        let (mut sink, mut source) = ws.split();

        let version = WsSend::Version;
        source
            .send(OpCode::Text, &serde_json::to_vec(&version)?)
            .await?;

        let (header, payload) =
            tokio::time::timeout(Duration::from_secs(5), sink.receive()).await??;
        assert_eq!(header.code, OpCode::Text);
        let recv: WsRecv = serde_json::from_slice(&payload)?;
        assert_eq!(recv.code, 0);
        assert!(matches!(
            recv.data,
            crate::query::infra::WsRecvData::Version { .. }
        ));
        source.send(OpCode::Close, &[]).await?;

        Ok(())
    }
}
