//! Server version parsing and the `version` handshake payload.

use taos_query::prelude::{RawError, RawResult};

use super::WS_ERROR_NO;
use crate::query::infra::{WsRecv, WsRecvData};

/// Parse a dot-separated TDengine version into its leading numeric components.
///
/// Returns a typed [`RawError`] when a component is missing or not a valid
/// `u32`, so a malformed version can never panic the client.
fn parse_version_components(version: &str) -> RawResult<Vec<u32>> {
    version
        .split('.')
        .take(4)
        .map(|component| {
            component.parse::<u32>().map_err(|err| {
                RawError::from_string(format!(
                    "invalid TDengine version `{version}`: cannot parse component `{component}`: {err}"
                ))
            })
        })
        .collect()
}

pub fn compare_versions(v1: &str, v2: &str) -> RawResult<std::cmp::Ordering> {
    Ok(parse_version_components(v1)?.cmp(&parse_version_components(v2)?))
}

pub fn is_greater_than_or_equal_to(v1: &str, v2: &str) -> RawResult<bool> {
    Ok(!matches!(
        compare_versions(v1, v2)?,
        std::cmp::Ordering::Less
    ))
}

pub fn is_support_binary_sql(v1: &str) -> RawResult<bool> {
    is_greater_than_or_equal_to(v1, "3.3.0.8")
}

/// Interpret the payload of the first frame of the `version` handshake.
///
/// Only a well-formed `version` response carrying a numeric version is
/// accepted. Malformed JSON, a declared protocol error, an unexpected action or
/// an unparsable version are reported as explicit errors instead of
/// synthesising a `2.x` fallback or panicking.
pub(super) fn version_from_handshake_payload(payload: &[u8]) -> RawResult<String> {
    let v: WsRecv = serde_json::from_slice(payload).map_err(|err| {
        RawError::new(
            WS_ERROR_NO::WEBSOCKET_ERROR.as_code(),
            format!("decode version handshake response failed: {err}"),
        )
    })?;
    let (_req_id, data, ok) = v.ok();
    match data {
        WsRecvData::Version { version } => {
            ok?;
            // Validate now so capability selection can never panic later.
            parse_version_components(&version)?;
            Ok(version)
        }
        data => Err(RawError::new(
            WS_ERROR_NO::WEBSOCKET_ERROR.as_code(),
            format!("unexpected version handshake frame: {data:?}"),
        )),
    }
}
