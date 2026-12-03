//! M-DSN: A Multi-address DSN(Data Source Name) parser.
//!
//! M-DSN support two kind of DSN format:
//!
//! 1. `<driver>[+<protocol>]://<username>:<password>@<addresses>/<database>?<params>`
//! 2. `<driver>[+<protocol>]://<username>:<password>@<fragment>?<params>`
//! 3. `<driver>://<username>:<password>@<protocol>(<addresses>)/<database>?<params>`
//!
//! All the items will be parsed into struct [Dsn](crate::Dsn).
//!
//! ## Parser
//!
//! ```rust
//! use mdsn::Dsn;
//! use std::str::FromStr;
//!
//! # fn main() -> Result<(), mdsn::DsnError> {
//! // The two styles are equivalent.
//! let dsn = Dsn::from_str("taos://root:taosdata@host1:6030,host2:6030/db")?;
//! let dsn: Dsn = "taos://root:taosdata@host1:6030,host2:6030/db".parse()?;
//!
//! assert_eq!(dsn.driver, "taos");
//! assert_eq!(dsn.username.unwrap(), "root");
//! assert_eq!(dsn.password.unwrap(), "taosdata");
//! assert_eq!(dsn.subject.unwrap(), "db");
//! assert_eq!(dsn.addresses.len(), 2);
//! assert_eq!(dsn.addresses, vec![
//!     mdsn::Address::new("host1", 6030),
//!     mdsn::Address::new("host2", 6030),
//! ]);
//! # Ok(())
//! # }
//! ```
//!
//! ## DSN Examples
//!
//! A DSN for [TDengine](https://taosdata.com) driver [taos](https://docs.rs/taos).
//!
//! ```dsn
//! taos://root:taosdata@localhost:6030/db?timezone=Asia/Shanghai&asyncLog=1
//! ```
//!
//! With multi-address:
//!
//! ```dsn
//! taos://root:taosdata@host1:6030,host2:6030/db?timezone=Asia/Shanghai
//! ```
//!
//! A DSN for unix socket:
//!
//! ```dsn
//! unix:///path/to/unix.sock?param1=value
//! ```
//!
//! A DSN for postgresql with url-encoded socket directory path.
//!
//! ```dsn
//! postgresql://%2Fvar%2Flib%2Fpostgresql/db
//! ```
//!
//! A DSN for sqlite db file, note that you must use prefix `./` for a relative path file.
//!
//! ```dsn
//! sqlite://./file.db
//! ```
//!
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt::Display;
use std::num::ParseIntError;
use std::str::FromStr;
use std::string::FromUtf8Error;

use itertools::Itertools;
#[cfg(feature = "pest")]
use pest::Parser;
#[cfg(feature = "pest")]
use pest_derive::Parser;
use regex::Regex;
use thiserror::Error;
use urlencoding::{decode, encode};

#[cfg(feature = "pest")]
#[derive(Parser)]
#[grammar = "dsn.pest"]
struct DsnParser;

/// Error caused by [pest](https://docs.rs/pest) DSN parser.
#[derive(Debug, Error)]
pub enum DsnError {
    #[cfg(feature = "pest")]
    #[error("{0}")]
    ParseErr(#[from] pest::error::Error<Rule>),
    #[error("unable to parse port from {0}")]
    PortErr(#[from] ParseIntError),
    #[error("invalid dsn format: {0}, use either path:/path or driver://user:pass@host:port?k=v")]
    InvalidFormat(String),
    #[error("No `:` found in {0}, use either path:/path or driver://user:pass@host:port?k=v")]
    NoColonFound(String),
    #[error("dsn contains '@' character({0}), please use full DSN format: <driver>://<username>:<password>@<addresses>/<database>?<params>")]
    InvalidSpecialCharacterFormat(String),
    #[error("invalid driver {0}")]
    InvalidDriver(String),
    #[error("invalid protocol {0}")]
    InvalidProtocol(String),
    #[error("invalid password {0}: {1}")]
    InvalidPassword(String, FromUtf8Error),
    #[error("invalid connection {0}")]
    InvalidConnection(String),
    #[error("invalid addresses: {0}, error: {1}")]
    InvalidAddresses(String, String),
    #[error("requires database: {0}")]
    RequireDatabase(String),
    #[error("requires parameter: {0}")]
    RequireParam(String),
    #[error("invalid parameter for {0}: {1}")]
    InvalidParam(String, String),
    #[error("non utf8 character: {0}")]
    NonUtf8Character(#[from] FromUtf8Error),
}

/// A simple struct to represent a server address, with host:port or socket path.
#[derive(Debug, Default, PartialEq, Eq, Clone)]
pub struct Address {
    /// Host or ip address of the server.
    pub host: Option<String>,
    /// Port to connect to the server.
    pub port: Option<u16>,
    /// Use unix socket path to connect.
    pub path: Option<String>,
}

impl Address {
    /// Construct server address with host and port.
    #[inline]
    pub fn new<T: Into<String>>(host: T, port: u16) -> Self {
        let host = host.into();
        let host = if host.is_empty() { None } else { Some(host) };
        Self {
            host,
            port: Some(port),
            ..Default::default()
        }
    }

    /// Construct server address with host or ip address only.
    #[inline]
    pub fn from_host<T: Into<String>>(host: T) -> Self {
        let host = host.into();
        let host = if host.is_empty() { None } else { Some(host) };
        Self {
            host,
            ..Default::default()
        }
    }

    /// Construct server address with unix socket path.
    #[inline]
    pub fn from_path<T: Into<String>>(path: T) -> Self {
        Self {
            path: Some(path.into()),
            ..Default::default()
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.host.is_none() && self.port.is_none() && self.path.is_none()
    }
}

impl FromStr for Address {
    type Err = DsnError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        #[cfg(feature = "pest")]
        {
            let mut addr = Self::default();
            if let Some(dsn) = DsnParser::parse(Rule::address, &s)?.next() {
                for inner in dsn.into_inner() {
                    match inner.as_rule() {
                        Rule::host => addr.host = Some(inner.as_str().to_string()),
                        Rule::port => addr.port = Some(inner.as_str().parse()?),
                        Rule::path => {
                            addr.path = Some(
                                urlencoding::decode(inner.as_str())
                                    .expect("UTF-8")
                                    .to_string(),
                            )
                        }
                        _ => unreachable!(),
                    }
                }
            }
            Ok(addr)
        }
        #[cfg(not(feature = "pest"))]
        {
            if s.is_empty() {
                Ok(Self::default())
            } else if let Some((host, port)) = s.split_once(':') {
                Ok(Address::new(host, port.parse().unwrap()))
            } else if s.contains('%') {
                Ok(Address::from_path(urlencoding::decode(s).unwrap()))
            } else {
                Ok(Address::from_host(s))
            }
        }
    }
}

impl Display for Address {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match (&self.host, self.port, &self.path) {
            (Some(host), None, None) => write!(f, "{host}"),
            (Some(host), Some(port), None) => write!(f, "{host}:{port}"),
            (None, Some(port), None) => write!(f, ":{port}"),
            (None, None, Some(path)) => write!(f, "{}", urlencoding::encode(path)),
            (None, None, None) => Ok(()),
            _ => unreachable!("path will be conflict with host/port"),
        }
    }
}

#[test]
#[cfg(feature = "pest")]
fn addr_parse() {
    let s = "taosdata:6030";
    let addr = Address::from_str(s).unwrap();
    assert_eq!(addr.to_string(), s);
    assert!(!addr.is_empty());

    let s = "/var/lib/taos";
    let addr = Address::from_str(&urlencoding::encode(s)).unwrap();
    assert_eq!(addr.path.as_ref().unwrap(), s);
    assert_eq!(addr.to_string(), urlencoding::encode(s));

    assert_eq!(
        Address::new("localhost", 6030).to_string(),
        "localhost:6030"
    );
    assert_eq!(Address::from_host("localhost").to_string(), "localhost");
    assert_eq!(
        Address::from_path("/path/unix.sock").to_string(),
        "%2Fpath%2Funix.sock"
    );

    let none = Address {
        host: None,
        port: None,
        path: None,
    };
    assert!(none.is_empty());
    assert_eq!(none.to_string(), "");
}

/// A DSN(**Data Source Name**) parser.
#[derive(Debug, Default, PartialEq, Eq, Clone)]
pub struct Dsn {
    pub driver: String,
    pub protocol: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub addresses: Vec<Address>,
    pub path: Option<String>,
    pub subject: Option<String>,
    pub params: BTreeMap<String, String>,
}

pub trait IntoDsn: Send {
    fn into_dsn(self) -> Result<Dsn, DsnError>;
}

impl IntoDsn for &str {
    fn into_dsn(self) -> Result<Dsn, DsnError> {
        self.parse()
    }
}

impl IntoDsn for String {
    fn into_dsn(self) -> Result<Dsn, DsnError> {
        self.as_str().into_dsn()
    }
}

impl IntoDsn for &String {
    fn into_dsn(self) -> Result<Dsn, DsnError> {
        self.as_str().into_dsn()
    }
}

impl IntoDsn for &Dsn {
    fn into_dsn(self) -> Result<Dsn, DsnError> {
        Ok(self.clone())
    }
}

impl IntoDsn for Dsn {
    fn into_dsn(self) -> Result<Dsn, DsnError> {
        Ok(self)
    }
}

impl Display for Dsn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.driver)?;
        if let Some(protocol) = &self.protocol {
            write!(f, "+{protocol}")?;
        }

        if self.is_path_like() {
            write!(f, ":")?;
        } else {
            write!(f, "://")?;
        }

        match (&self.username, &self.password) {
            (Some(username), Some(password)) => {
                write!(f, "{}:{}@", encode(username), encode(password))?;
            }
            (Some(username), None) => write!(f, "{}@", encode(username))?,
            (None, Some(password)) => write!(f, ":{}@", encode(password))?,
            (None, None) => {}
        }

        if !self.addresses.is_empty() {
            write!(
                f,
                "{}",
                self.addresses.iter().map(ToString::to_string).join(",")
            )?;
        }
        if let Some(database) = &self.subject {
            write!(f, "/{database}")?;
        } else if let Some(path) = &self.path {
            write!(f, "{path}")?;
        }

        if !self.params.is_empty() {
            write!(
                f,
                "?{}",
                self.params
                    .iter()
                    .map(|(k, v)| format!(
                        "{}={}",
                        percent_encode_or_not(k),
                        percent_encode_or_not(v)
                    ))
                    .join("&")
            )?;
        }
        Ok(())
    }
}

/// A wrapper around `&Dsn` that implements `Display` with sensitive fields redacted.
///
/// Use this type when you need to log or display a DSN without exposing passwords
/// or sensitive params such as tokens, secrets, API keys, access keys, and private keys.
pub struct RedactedDsn<'a>(pub &'a Dsn);

impl<'a> Display for RedactedDsn<'a> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt_redacted_dsn(self.0, f, is_sensitive_dsn_param)
    }
}

/// A wrapper around `&Dsn` that implements `Display` with caller-provided
/// query parameter redaction policy.
pub struct RedactedDsnWith<'a, F> {
    dsn: &'a Dsn,
    is_sensitive_param: F,
}

impl<F> Display for RedactedDsnWith<'_, F>
where
    F: Fn(&str) -> bool,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt_redacted_dsn(self.dsn, f, |key| (self.is_sensitive_param)(key))
    }
}

fn fmt_redacted_dsn<F>(
    dsn: &Dsn,
    f: &mut std::fmt::Formatter<'_>,
    is_sensitive_param: F,
) -> std::fmt::Result
where
    F: Fn(&str) -> bool,
{
    write!(f, "{}", dsn.driver)?;
    if let Some(protocol) = &dsn.protocol {
        write!(f, "+{protocol}")?;
    }

    if dsn.is_path_like() {
        write!(f, ":")?;
    } else {
        write!(f, "://")?;
    }

    match (&dsn.username, &dsn.password) {
        (Some(username), Some(_)) => {
            write!(f, "{}:[REDACTED]@", encode(username))?;
        }
        (Some(username), None) => write!(f, "{}@", encode(username))?,
        (None, Some(_)) => write!(f, ":[REDACTED]@")?,
        (None, None) => {}
    }

    if !dsn.addresses.is_empty() {
        write!(
            f,
            "{}",
            dsn.addresses.iter().map(ToString::to_string).join(",")
        )?;
    }

    if let Some(database) = &dsn.subject {
        write!(f, "/{database}")?;
    } else if let Some(path) = &dsn.path {
        write!(f, "{path}")?;
    }

    if !dsn.params.is_empty() {
        write!(
            f,
            "?{}",
            dsn.params
                .iter()
                .map(|(k, v)| {
                    let value = if is_sensitive_param(k) {
                        "[REDACTED]"
                    } else {
                        v.as_str()
                    };

                    format!(
                        "{}={}",
                        percent_encode_or_not(k),
                        percent_encode_or_not(value)
                    )
                })
                .join("&")
        )?;
    }
    Ok(())
}

fn is_sensitive_dsn_param(key: &str) -> bool {
    let compact: String = key
        .chars()
        .filter(|&c| !matches!(c, '_' | '-' | '.'))
        .map(|c| c.to_ascii_lowercase())
        .collect();

    compact.contains("password")
        || compact.contains("passwd")
        || compact.contains("secret")
        || compact.contains("apikey")
        || compact.contains("accesskey")
        || compact.contains("privatekey")
        || compact.contains("totpcode")
        || compact.ends_with("token")
}

/// Convenience function to redact a DSN string.
///
/// Parses the input and returns a redacted string representation.
/// Returns `"<invalid dsn>"` if the input cannot be parsed.
pub fn redact_dsn(dsn: &str) -> String {
    match Dsn::from_str(dsn) {
        Ok(dsn) => format!("{}", dsn.redacted()),
        Err(_) => "<invalid dsn>".to_string(),
    }
}

fn percent_encode_or_not(v: &str) -> Cow<'_, str> {
    if v.contains(['=', '&', '#', '@']) {
        urlencoding::encode(v)
    } else {
        v.into()
    }
}

impl TryFrom<&str> for Dsn {
    type Error = DsnError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Dsn::from_str(value)
    }
}

impl TryFrom<&String> for Dsn {
    type Error = DsnError;

    fn try_from(value: &String) -> Result<Self, Self::Error> {
        Dsn::from_str(value)
    }
}

impl TryFrom<String> for Dsn {
    type Error = DsnError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Dsn::from_str(&value)
    }
}

impl TryFrom<&Dsn> for Dsn {
    type Error = DsnError;

    fn try_from(value: &Dsn) -> Result<Self, Self::Error> {
        Ok(value.clone())
    }
}

impl FromStr for Dsn {
    type Err = DsnError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        #[cfg(feature = "pest")]
        return Self::from_pest(s);
        #[cfg(not(feature = "pest"))]
        return Self::from_regex(s);
    }
}

/// Returns if a dsn param value is true or false.
///
/// - Empty means true.
/// - 1/t/true/yes/on/enable/enabled are true.
/// - All others are false.
///
/// # Examples
///
/// ```rust
/// use mdsn::value_is_true;
///
/// for s in ["", "1", "true", "t", "yes", "y", "on", "enable", "enabled"] {
///     assert_eq!(value_is_true(s), true);
/// }
/// for s in ["0", "false", "f", "no", "n", "disable", "disabled", "any-other-str"] {
///     assert_eq!(value_is_true(s), false);
/// }
/// ```
pub fn value_is_true<T: AsRef<str>>(s: T) -> bool {
    matches!(
        s.as_ref(),
        "" | "1"
            | "true"
            | "t"
            | "yes"
            | "y"
            | "on"
            | "enable"
            | "enabled"
            | "T"
            | "YES"
            | "TRUE"
            | "ON"
            | "ENABLE"
            | "ENABLED"
    )
}

#[cfg(test)]
mod tests;

mod parser;
