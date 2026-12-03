#![recursion_limit = "256"]

use std::cmp;
use std::collections::HashSet;
use std::fmt::{Debug, Display};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use chrono_tz::Tz;
use dashmap::DashMap;
use futures::stream::{SplitSink, SplitStream};
use futures::StreamExt;
use futures_util::SinkExt;
use once_cell::sync::OnceCell;
use query::Error as QueryError;
use rand::seq::SliceRandom;
use rand::Rng;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::WebPkiServerVerifier;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct};
use taos_query::prelude::Code;
use taos_query::util::{generate_req_id, Edition};
use taos_query::{DsnError, IntoDsn, RawError, RawResult};
use tokio::time;
use tokio_tungstenite::tungstenite::error::ProtocolError;
use tokio_tungstenite::tungstenite::extensions::DeflateConfig;
use tokio_tungstenite::tungstenite::Error as WsError;
use tokio_tungstenite::tungstenite::Message;

pub mod stmt;
pub use stmt::Stmt;

pub mod stmt2;
pub use stmt2::Stmt2;
pub(crate) use stmt2::Stmt2Inner;

pub mod consumer;
pub use consumer::{Consumer, Offset, TmqBuilder};

pub mod query;
use query::WsConnReq;
pub use query::{ResultSet, Taos};
pub(crate) use taos_query::block_in_place_or_global;
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{
    connect_async_tls_with_config, Connector, MaybeTlsStream, WebSocketStream,
};

pub(crate) mod cluster;

use crate::query::asyn::WS_ERROR_NO;
use crate::query::messages::{ToMessage, WsRecv, WsRecvData, WsSend};
use crate::query::{send_conn_request, ConnOption};

type Version = String;

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;
type WsStreamReader = SplitStream<WsStream>;
type WsStreamSender = SplitSink<WsStream, Message>;

type WsConnectCallbackFuture<'a> =
    Pin<Box<dyn Future<Output = RawResult<Option<Vec<String>>>> + Send + 'a>>;

const CONNECTOR_INFO: &str = concat!(
    "rust-ws-v",
    env!("CARGO_PKG_VERSION"),
    "-",
    env!("GIT_COMMIT_ID")
);

#[derive(Debug, Clone)]
pub enum WsAuth {
    Token(String),
    Plain(String, String),
}

const DEFAULT_RETRY_RETRIES: u32 = 5;
const DEFAULT_RETRY_BACKOFF_MS: u64 = 200;
const DEFAULT_RETRY_BACKOFF_MAX_MS: u64 = 2000;

#[derive(Debug, Clone)]
struct RetryPolicy {
    retries: u32,
    backoff_ms: u64,
    backoff_max_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TlsMode {
    VerifyCa,
    VerifyIdentity,
}

impl std::str::FromStr for TlsMode {
    type Err = DsnError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "verify_ca" => Ok(TlsMode::VerifyCa),
            "verify_identity" => Ok(TlsMode::VerifyIdentity),
            _ => Err(DsnError::InvalidParam("tls_mode".into(), s.into())),
        }
    }
}

#[derive(Debug, Clone)]
enum TlsVersion {
    TLSv1_2,
    TLSv1_3,
}

impl std::str::FromStr for TlsVersion {
    type Err = DsnError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "tlsv1.2" => Ok(TlsVersion::TLSv1_2),
            "tlsv1.3" => Ok(TlsVersion::TLSv1_3),
            _ => Err(DsnError::InvalidParam("tls_version".into(), s.into())),
        }
    }
}

#[derive(Debug, Clone)]
struct TlsConfig {
    mode: Option<TlsMode>,
    versions: Option<Vec<TlsVersion>>,
    certs: Option<Vec<CertificateDer<'static>>>,
}

#[derive(Debug, Clone)]
pub struct TaosBuilder {
    https: Arc<AtomicBool>,
    addrs: Arc<RwLock<Vec<String>>>,
    adapter_ha: bool,
    instances_fetched: Arc<AtomicBool>,
    current_addr_index: Arc<AtomicUsize>,
    auth: WsAuth,
    database: Option<String>,
    server_version: OnceCell<String>,
    conn_mode: Option<u32>,
    compression: bool,
    retry_policy: RetryPolicy,
    tz: Option<Tz>,
    conn_options: DashMap<i32, Option<String>>,
    tcp_nodelay: bool,
    read_timeout: Duration,
    conn_timeout: Duration,
    version_prefer: String,
    user_ip: Option<String>,
    user_app: Option<String>,
    tls_config: Option<TlsConfig>,
    connector_info: String,
    totp_code: Option<String>,
    bearer_token: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EndpointType {
    Ws,
    Stmt,
    Tmq,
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

fn is_valid_host_port(s: &str) -> bool {
    let Some((host, port)) = s.rsplit_once(':') else {
        return false;
    };

    if host.is_empty() || !port.parse::<u16>().is_ok_and(|p| p > 0) {
        return false;
    }

    if host.chars().any(|c| c.is_whitespace()) || host.contains(['/', '\\', '?', '#', '@']) {
        return false;
    }

    if host.starts_with('[') || host.ends_with(']') {
        return host
            .strip_prefix('[')
            .and_then(|h| h.strip_suffix(']'))
            .is_some_and(|h| h.contains(':'));
    }

    !host.contains(':')
}

async fn send_request_with_timeout(
    ws_stream: &mut WsStream,
    message: Message,
    timeout: Duration,
) -> RawResult<()> {
    tracing::trace!("sending request, message: {message:?}");

    time::timeout(timeout, ws_stream.send(message))
        .await
        .map_err(|_| {
            RawError::from_code(WS_ERROR_NO::SEND_MESSAGE_TIMEOUT.as_code())
                .context("timeout sending request")
        })?
        .map_err(handle_disconnect_error)
}

#[inline]
fn handle_disconnect_error(err: WsError) -> RawError {
    match err {
        WsError::ConnectionClosed
        | WsError::AlreadyClosed
        | WsError::Io(_)
        | WsError::Tls(_)
        | WsError::Protocol(_) => {
            RawError::from_code(WS_ERROR_NO::WEBSOCKET_DISCONNECTED.as_code())
                .context("WebSocket connection disconnected")
        }
        _ => RawError::any(err)
            .with_code(WS_ERROR_NO::WEBSOCKET_ERROR.as_code())
            .context("WebSocket error"),
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod tls_tests;

#[cfg(feature = "rustls-ring-crypto-provider")]
#[cfg(test)]
mod cloud_tests;

mod builder;
mod builder_traits;
pub mod tls;
use tls::{parse_ca_to_certs, NoCertificateVerification, NoServerNameVerification};
