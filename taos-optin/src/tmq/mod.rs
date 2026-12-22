// pub(crate) mod ffi;

use std::{str::FromStr, sync::Arc, time::Duration};

// pub(crate) use ffi::*;

use anyhow::Context;
use taos_query::{
    prelude::{tokio::time, RawError, RawResult},
    tmq::Timeout,
    util::Edition,
    Dsn, IntoDsn,
};

use crate::{raw::ApiEntry, TaosBuilder};

// use taos_error::Error;

mod consumer;
mod message;
mod topics;

pub use consumer::{Consumer, Messages};
pub use message::{Data, Meta, Offset};

use crate::raw::tmq_config::TmqConfig;

#[derive(Debug)]
pub struct TmqBuilder {
    dsn: Dsn,
    builder: TaosBuilder,
    lib: Arc<ApiEntry>,
    conf: TmqConfig,
    timeout: Timeout,
}

unsafe impl Send for TmqBuilder {}
unsafe impl Sync for TmqBuilder {}

impl taos_query::TBuilder for TmqBuilder {
    type Target = Consumer;

    fn available_params() -> &'static [&'static str] {
        &["group.id", "client.id", "timeout", "enable.auto.commit"]
    }

    fn from_dsn<D: IntoDsn>(dsn: D) -> RawResult<Self> {
        let mut dsn = dsn
            .into_dsn()
            .map_err(|e| RawError::from_string(format!("Parse dsn error: {}", e)))?;
        let lib = if let Some(path) = dsn.params.remove("libraryPath") {
            ApiEntry::dlopen(path).map_err(|err| taos_query::RawError::any(err))?
        } else {
            ApiEntry::open_default().map_err(|err| taos_query::RawError::any(err))?
        };
        let conf = lib.configure_tmq(&dsn)?;
        let timeout = if let Some(timeout) = dsn.params.remove("timeout") {
            Timeout::from_str(&timeout).map_err(RawError::from_any)?
        } else {
            Timeout::from_millis(500)
        };
        Ok(Self {
            builder: TaosBuilder::from_dsn(&dsn).map_err(RawError::from_any)?,
            dsn,
            lib: Arc::new(lib),
            conf,
            timeout,
        })
    }

    fn client_version() -> &'static str {
        ""
    }

    fn ping(&self, _: &mut Self::Target) -> RawResult<()> {
        self.build().map(|_| ())
    }

    fn ready(&self) -> bool {
        true
    }

    fn build(&self) -> RawResult<Self::Target> {
        Consumer::connect(&self.lib, &self.conf, self.timeout, &self.dsn)
    }

    fn server_version(&self) -> RawResult<&str> {
        self.builder.server_version().map_err(RawError::from_any)
    }

    fn get_edition(&self) -> RawResult<taos_query::util::Edition> {
        let taos = self.builder.inner_connection()?;
        use taos_query::prelude::sync::Queryable;
        let grant: RawResult<Option<(String, bool)>> = Queryable::query_one(
            taos,
            "select version, (expire_time < now) as valid from information_schema.ins_cluster",
        );

        let edition = if let Ok(Some((edition, expired))) = grant {
            Edition::new(edition, expired)
        } else {
            let grant: RawResult<Option<(String, (), String)>> =
                Queryable::query_one(taos, "show grants");

            if let Ok(Some((edition, _, expired))) = grant {
                Edition::new(
                    edition.trim(),
                    expired.trim() == "false" || expired.trim() == "unlimited",
                )
            } else {
                tracing::warn!("Can't check enterprise edition with either \"show cluster\" or \"show grants\"");
                Edition::new("unknown", true)
            }
        };
        Ok(edition)
    }
}

#[async_trait::async_trait]
impl taos_query::AsyncTBuilder for TmqBuilder {
    type Target = Consumer;

    fn from_dsn<D: IntoDsn>(dsn: D) -> RawResult<Self> {
        let mut dsn = dsn
            .into_dsn()
            .map_err(|e| RawError::from_string(format!("Parse dsn error: {}", e)))?;
        let lib = if let Some(path) = dsn.params.remove("libraryPath") {
            ApiEntry::dlopen(path).map_err(|err| taos_query::RawError::any(err))?
        } else {
            ApiEntry::open_default().map_err(|err| taos_query::RawError::any(err))?
        };
        let conf = lib.configure_tmq(&dsn)?;
        let timeout = if let Some(timeout) = dsn.params.remove("timeout") {
            Timeout::from_str(&timeout).map_err(RawError::from_any)?
        } else {
            Timeout::from_millis(500)
        };
        Ok(Self {
            builder: TaosBuilder::from_dsn(&dsn).map_err(RawError::from_any)?,
            dsn,
            lib: Arc::new(lib),
            conf,
            timeout,
        })
    }

    fn client_version() -> &'static str {
        ""
    }

    async fn ping(&self, _: &mut Self::Target) -> RawResult<()> {
        self.build().await.map(|_| ())
    }

    async fn ready(&self) -> bool {
        true
    }

    async fn build(&self) -> RawResult<Self::Target> {
        Consumer::connect(&self.lib, &self.conf, self.timeout, &self.dsn)
    }

    async fn server_version(&self) -> RawResult<&str> {
        self.builder
            .server_version()
            .await
            .map_err(RawError::from_any)
    }

    async fn get_edition(&self) -> RawResult<taos_query::util::Edition> {
        let taos = self.builder.inner_connection()?;
        use taos_query::prelude::AsyncQueryable;

        // the latest version of 3.x should work
        let grant: RawResult<Option<(String, bool)>> = time::timeout(
            Duration::from_secs(60),
            AsyncQueryable::query_one(
                taos,
                "select version, (expire_time < now) as valid from information_schema.ins_cluster",
            ),
        )
        .await
        .context("Check cluster edition timeout")?;

        let edition = if let Ok(Some((edition, expired))) = grant {
            Edition::new(edition, expired)
        } else {
            let grant: RawResult<Option<(String, (), String)>> = time::timeout(
                Duration::from_secs(60),
                AsyncQueryable::query_one(taos, "show grants"),
            )
            .await
            .context("Check legacy grants timeout")?;

            if let Ok(Some((edition, _, expired))) = grant {
                Edition::new(
                    edition.trim(),
                    expired.trim() == "false" || expired.trim() == "unlimited",
                )
            } else {
                tracing::warn!("Can't check enterprise edition with either \"show cluster\" or \"show grants\"");
                Edition::new("unknown", true)
            }
        };
        Ok(edition)
    }
}

// pub enum MessageSet {
//     Meta(Meta),
//     Data(Data),
// }

// impl Iterator for MessageSet {
//     type Item = RawBlock;

//     fn next(&mut self) -> Option<Self::Item> {
//         match self {
//             MessageSet::Meta(data) => None,
//             MessageSet::Data(data) => data.raw.fetch_raw_message(data.precision),
//         }
//     }
// }

// impl AsyncOnSync for Consumer {}
