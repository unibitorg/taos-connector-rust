use maplit::hashmap;
use serde::Serialize;
use serde_with::{serde_as, NoneAsEmptyString};
use taos_query::{DsnError, IntoDsn, RawError, RawResult};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{connect_async_with_config, MaybeTlsStream, WebSocketStream};
use ws_tool::codec::AsyncDeflateCodec;
#[cfg(feature = "deflate")]
use ws_tool::codec::WindowBit;

use crate::client::ClientConfig;

pub(crate) const WEBSOCKET_ERROR: u32 = 0xE001;
pub(crate) const UNAUTHORIZED: u32 = 0xE006;

#[derive(Debug, thiserror::Error)]
enum ConnectError {
    #[error("Authentication failure: \"{0}\"")]
    Unauthorized(String),
    #[error("WebSocket internal[ws-tool] error: {0}")]
    WsTool(#[from] ws_tool::errors::WsError),
    #[error("WebSocket internal error: {0}")]
    Tungstenite(#[from] tokio_tungstenite::tungstenite::Error),
}

impl From<ConnectError> for RawError {
    fn from(error: ConnectError) -> Self {
        let code = match &error {
            ConnectError::Unauthorized(_) => UNAUTHORIZED,
            ConnectError::WsTool(_) => WEBSOCKET_ERROR,
            ConnectError::Tungstenite(_) => return RawError::from_any(error),
        };
        RawError::new(code, error.to_string())
    }
}

#[derive(Debug, Clone)]
enum WsAuth {
    Token(String),
    Plain(String, String),
}

#[derive(Debug, Clone)]
pub(crate) struct ConnectionOptions {
    scheme: &'static str,
    addr: String,
    auth: WsAuth,
    database: Option<String>,
    conn_mode: Option<u32>,
}

#[serde_as]
#[derive(Debug, Serialize, Default, Clone)]
pub struct WsConnReq {
    pub(crate) user: Option<String>,
    pub(crate) password: Option<String>,
    #[serde_as(as = "NoneAsEmptyString")]
    pub(crate) db: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) mode: Option<u32>,
}

impl WsConnReq {
    #[cfg(test)]
    pub fn new(user: impl Into<String>, password: impl Into<String>) -> Self {
        Self {
            user: Some(user.into()),
            password: Some(password.into()),
            db: None,
            mode: None,
        }
    }
}

impl ConnectionOptions {
    pub(crate) fn is_cloud(&self) -> bool {
        self.addr.contains(".cloud.tdengine.com") || self.addr.contains(".cloud.taosdata.com")
    }

    pub(crate) fn for_database(&self, database: Option<String>) -> Self {
        Self {
            database,
            ..self.clone()
        }
    }

    pub(crate) fn from_dsn(dsn: impl IntoDsn) -> RawResult<Self> {
        let mut dsn = dsn.into_dsn()?;
        let scheme = match (dsn.driver.as_str(), dsn.protocol.as_deref()) {
            ("ws" | "http", _) => "ws",
            ("wss" | "https", _) => "wss",
            ("taos" | "taosws" | "tmq", Some("ws" | "http") | None) => "ws",
            ("taos" | "taosws" | "tmq", Some("wss" | "https")) => "wss",
            _ => Err(DsnError::InvalidDriver(dsn.to_string()))?,
        };

        let conn_mode = match dsn.params.get("conn_mode") {
            Some(s) => match s.parse::<u32>() {
                Ok(num) => Some(num),
                Err(_) => Err(DsnError::InvalidDriver(dsn.to_string()))?,
            },
            None => None,
        };

        let token = dsn.params.remove("token");

        let addr = match dsn.addresses.first() {
            Some(addr) => {
                if addr.port.is_none() && addr.host.as_deref() == Some("localhost") {
                    "localhost:6041".to_string()
                } else {
                    addr.to_string()
                }
            }
            None => "localhost:6041".to_string(),
        };

        if let Some(token) = token {
            Ok(Self {
                scheme,
                addr,
                auth: WsAuth::Token(token),
                database: dsn.subject,
                conn_mode,
            })
        } else {
            let username = dsn.username.unwrap_or_else(|| "root".to_string());
            let password = dsn.password.unwrap_or_else(|| "taosdata".to_string());
            Ok(Self {
                scheme,
                addr,
                auth: WsAuth::Plain(username, password),
                database: dsn.subject,
                conn_mode,
            })
        }
    }
    pub(crate) fn to_query_url(&self) -> String {
        match &self.auth {
            WsAuth::Token(token) => {
                format!("{}://{}/rest/ws?token={}", self.scheme, self.addr, token)
            }
            WsAuth::Plain(_, _) => format!("{}://{}/rest/ws", self.scheme, self.addr),
        }
    }

    pub(crate) fn to_stmt_url(&self) -> String {
        match &self.auth {
            WsAuth::Token(token) => {
                format!("{}://{}/rest/stmt?token={}", self.scheme, self.addr, token)
            }
            WsAuth::Plain(_, _) => format!("{}://{}/rest/stmt", self.scheme, self.addr),
        }
    }

    pub(crate) fn to_tmq_url(&self) -> String {
        match &self.auth {
            WsAuth::Token(token) => {
                format!("{}://{}/rest/tmq?token={}", self.scheme, self.addr, token)
            }
            WsAuth::Plain(_, _) => format!("{}://{}/rest/tmq", self.scheme, self.addr),
        }
    }

    pub(crate) fn to_schemaless_url(&self) -> String {
        match &self.auth {
            WsAuth::Token(token) => {
                format!(
                    "{}://{}/rest/schemaless?token={}",
                    self.scheme, self.addr, token
                )
            }
            WsAuth::Plain(_, _) => format!("{}://{}/rest/schemaless", self.scheme, self.addr),
        }
    }

    pub(crate) fn to_ws_url(&self) -> String {
        match &self.auth {
            WsAuth::Token(token) => {
                format!("{}://{}/ws?token={}", self.scheme, self.addr, token)
            }
            WsAuth::Plain(_, _) => format!("{}://{}/ws", self.scheme, self.addr),
        }
    }

    pub(crate) fn to_conn_request(&self) -> WsConnReq {
        let mode = match self.conn_mode {
            Some(1) => Some(0), //for adapter, 0 is bi mode
            _ => None,
        };

        match &self.auth {
            WsAuth::Token(_token) => WsConnReq {
                user: Some("root".to_string()),
                password: Some("taosdata".to_string()),
                db: self.database.as_ref().map(Clone::clone),
                mode,
            },
            WsAuth::Plain(user, pass) => WsConnReq {
                user: Some(user.to_string()),
                password: Some(pass.to_string()),
                db: self.database.as_ref().map(Clone::clone),
                mode,
            },
        }
    }

    pub(crate) async fn build_stream(
        &self,
        url: String,
    ) -> RawResult<WebSocketStream<MaybeTlsStream<TcpStream>>> {
        let mut config = WebSocketConfig::default();
        config.max_frame_size = None;

        let res = connect_async_with_config(self.to_ws_url(), Some(config), false)
            .await
            .map_err(|err| {
                let err_string = err.to_string();
                if err_string.contains("401 Unauthorized") {
                    ConnectError::Unauthorized(self.to_ws_url())
                } else {
                    err.into()
                }
            });

        let (ws, _) = match res {
            Ok(res) => res,
            Err(err) => {
                if err.to_string().contains("404 Not Found") || err.to_string().contains("400") {
                    connect_async_with_config(&url, Some(config), false)
                        .await
                        .map_err(|err| {
                            let err_string = err.to_string();
                            if err_string.contains("401 Unauthorized") {
                                ConnectError::Unauthorized(url)
                            } else {
                                err.into()
                            }
                        })?
                } else {
                    return Err(err.into());
                }
            }
        };
        Ok(ws)
    }

    pub(crate) async fn ws_tool_build_stream(
        &self,
        url: String,
    ) -> RawResult<AsyncDeflateCodec<tokio::io::BufStream<ws_tool::stream::AsyncStream>>> {
        let mut config = ClientConfig::default();

        #[cfg(feature = "deflate")]
        {
            config.window = Some(WindowBit::Fifteen);
            config.extra_headers = hashmap! {
                "Accept-Encoding".to_string() => "gzip, deflate".to_string(),
            };
        }
        #[cfg(not(feature = "deflate"))]
        {
            config.window = None;
            config.extra_headers = hashmap! {
                "Accept-Encoding".to_string() => "gzip".to_string(),
            };
        }

        log::trace!(
            "ws_tool config window: {:?}, headers: {:?}",
            &config.window,
            &config.extra_headers
        );

        let res: Result<
            AsyncDeflateCodec<tokio::io::BufStream<ws_tool::stream::AsyncStream>>,
            ConnectError,
        > = config
            .async_connect_with(self.to_ws_url(), AsyncDeflateCodec::check_fn)
            .await
            .map_err(|err| {
                let err_string = err.to_string();
                if err_string.contains("401 Unauthorized") {
                    ConnectError::Unauthorized(self.to_ws_url())
                } else {
                    err.into()
                }
            });

        let ws: AsyncDeflateCodec<tokio::io::BufStream<ws_tool::stream::AsyncStream>> = match res {
            Ok(res) => res,
            Err(err) => {
                let uri = url.clone();
                if err.to_string().contains("404 Not Found") || err.to_string().contains("400") {
                    config
                        .async_connect_with(uri, AsyncDeflateCodec::check_fn)
                        .await
                        .map_err(|err| {
                            let err_string = err.to_string();
                            if err_string.contains("401 Unauthorized") {
                                ConnectError::Unauthorized(url)
                            } else {
                                err.into()
                            }
                        })?
                } else {
                    return Err(err.into());
                }
            }
        };

        Ok(ws)
    }

    pub(crate) async fn build_tmq_stream(
        &self,
        url: String,
    ) -> RawResult<AsyncDeflateCodec<tokio::io::BufStream<ws_tool::stream::AsyncStream>>> {
        let mut config = ClientConfig::default();

        #[cfg(feature = "deflate")]
        {
            config.window = Some(WindowBit::Fifteen);
            config.extra_headers = hashmap! {
                "Accept-Encoding".to_string() => "gzip, deflate".to_string(),
            };
        }
        #[cfg(not(feature = "deflate"))]
        {
            config.window = None;
            config.extra_headers = hashmap! {
                "Accept-Encoding".to_string() => "gzip".to_string(),
            };
        }

        log::trace!(
            "ws_tool config window: {:?}, headers: {:?}",
            &config.window,
            &config.extra_headers
        );

        let ws: Result<
            AsyncDeflateCodec<tokio::io::BufStream<ws_tool::stream::AsyncStream>>,
            ConnectError,
        > = config
            .async_connect_with(url.clone(), AsyncDeflateCodec::check_fn)
            .await
            .map_err(|err| {
                let err_string = err.to_string();
                if err_string.contains("401 Unauthorized") {
                    ConnectError::Unauthorized(url)
                } else {
                    err.into()
                }
            });

        Ok(ws?)
    }
}

#[cfg(test)]
mod tests;
