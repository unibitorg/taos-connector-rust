#![allow(unused_variables)]

use std::collections::HashMap;
use std::ffi::{c_char, c_int, c_void, CStr};
use std::ptr;
use std::sync::OnceLock;
use std::time::Duration;

use error::{set_err_and_get_code, TaosError};
use faststr::FastStr;
use query::QueryResultSet;
use sml::SchemalessResultSet;
use taos_error::Code;
use taos_log::QidManager;
use taos_query::common::{Field, Precision, Ty};
use taos_query::util::generate_req_id;
use taos_query::{redact_dsn, TBuilder};
use taos_ws::query::{ConnOption, Error};
use taos_ws::{Offset, Taos, TaosBuilder};
use tmq::TmqResultSet;
use tracing::{debug, error, instrument, trace, warn};

use crate::ws::config::WsTlsMode;

mod config;
pub mod error;
pub mod query;
pub mod sml;
pub mod stmt;
pub mod stmt2;
pub mod stub;
pub mod tmq;
pub mod util;

pub type TAOS = c_void;

#[allow(non_camel_case_types)]
pub type TAOS_RES = c_void;

#[allow(non_camel_case_types)]
pub type TAOS_ROW = *mut *mut c_void;

#[allow(non_camel_case_types)]
pub type __taos_async_fn_t = extern "C" fn(param: *mut c_void, res: *mut TAOS_RES, code: c_int);

const DEFAULT_DSN: &str = "ws://localhost:6041";
const DEFAULT_HOST: &str = "localhost";
const DEFAULT_PORT: u16 = 6041;
const DEFAULT_CLOUD_PORT: u16 = 443;
const DEFAULT_USER: &str = "root";
const DEFAULT_PASS: &str = "taosdata";
const DEFAULT_DB: &str = "";

#[repr(C)]
#[derive(Debug, PartialEq, Eq)]
#[allow(non_camel_case_types)]
pub enum TSDB_OPTION {
    TSDB_OPTION_LOCALE,
    TSDB_OPTION_CHARSET,
    TSDB_OPTION_TIMEZONE,
    TSDB_OPTION_CONFIGDIR,
    TSDB_OPTION_SHELL_ACTIVITY_TIMER,
    TSDB_OPTION_USE_ADAPTER,
    TSDB_OPTION_DRIVER,
    TSDB_MAX_OPTIONS,
}

#[repr(C)]
#[derive(Debug, PartialEq, Eq)]
#[allow(non_camel_case_types)]
pub enum TSDB_OPTION_CONNECTION {
    TSDB_OPTION_CONNECTION_CLEAR = -1,
    TSDB_OPTION_CONNECTION_CHARSET,
    TSDB_OPTION_CONNECTION_TIMEZONE,
    TSDB_OPTION_CONNECTION_USER_IP,
    TSDB_OPTION_CONNECTION_USER_APP,
    TSDB_MAX_OPTIONS_CONNECTION,
}

type TaosResult<T> = Result<T, TaosError>;

#[derive(Debug, Clone)]
pub struct SafePtr<T>(pub T);

unsafe impl<T> Send for SafePtr<T> {}
unsafe impl<T> Sync for SafePtr<T> {}

#[repr(C)]
#[derive(Debug)]
#[allow(non_camel_case_types)]
pub struct TAOS_FIELD_E {
    pub name: [c_char; 65],
    pub r#type: i8,
    pub precision: u8,
    pub scale: u8,
    pub bytes: i32,
}

impl TAOS_FIELD_E {
    pub fn new(field: &Field, precision: u8, scale: u8) -> Self {
        let mut name = [0 as c_char; 65];
        let field_name = field.name();
        unsafe {
            ptr::copy_nonoverlapping(
                field_name.as_ptr(),
                name.as_mut_ptr() as _,
                field_name.len(),
            );
        };

        Self {
            name,
            r#type: field.ty() as _,
            precision,
            scale,
            bytes: field.bytes() as _,
        }
    }
}

#[repr(C)]
#[derive(Debug)]
#[allow(non_camel_case_types)]
pub struct TAOS_FIELD {
    pub name: [c_char; 65],
    pub r#type: i8,
    pub bytes: i32,
}

impl From<&Field> for TAOS_FIELD {
    fn from(field: &Field) -> Self {
        let mut name = [0 as c_char; 65];
        let field_name = field.name();
        unsafe {
            ptr::copy_nonoverlapping(
                field_name.as_ptr(),
                name.as_mut_ptr() as _,
                field_name.len(),
            );
        };

        Self {
            name,
            r#type: field.ty() as i8,
            bytes: field.bytes() as i32,
        }
    }
}

#[no_mangle]
#[instrument(level = "debug", ret)]
pub unsafe extern "C" fn taos_connect(
    ip: *const c_char,
    user: *const c_char,
    pass: *const c_char,
    db: *const c_char,
    port: u16,
) -> *mut TAOS {
    taos_init();
    match connect(ip, user, pass, db, port, ptr::null(), ptr::null()) {
        Ok(taos) => Box::into_raw(Box::new(taos)) as _,
        Err(err) => {
            error!("taos_connect failed, err: {err:?}");
            handle_connect_error(err)
        }
    }
}

unsafe fn connect(
    ip: *const c_char,
    user: *const c_char,
    pass: *const c_char,
    db: *const c_char,
    port: u16,
    totp_code: *const c_char,
    bearer_token: *const c_char,
) -> TaosResult<Taos> {
    let addr = if !ip.is_null() {
        let ip = CStr::from_ptr(ip).to_str()?;
        let port = util::resolve_port(ip, port);
        format!("{ip}:{port}")
    } else if let Some(addr) = config::adapter_list() {
        addr.to_string()
    } else {
        let host = DEFAULT_HOST;
        let port = util::resolve_port(host, port);
        format!("{host}:{port}")
    };

    let user = util::c_char_to_str(user)?;
    let pass = util::c_char_to_str(pass)?;
    let db = util::c_char_to_str(db)?;
    let totp_code = util::c_char_to_str(totp_code)?;
    let bearer_token = util::c_char_to_str(bearer_token)?;

    let dsn = util::DsnBuilder::new()
        .addr(Some(&addr))
        .user(user)
        .pass(pass)
        .db(db)
        .totp_code(totp_code)
        .bearer_token(bearer_token)
        .build();

    connect_from_dsn(&dsn)
}

fn handle_connect_error(mut err: TaosError) -> *mut TAOS {
    use taos_ws::query::asyn::WS_ERROR_NO;
    if err.code() == WS_ERROR_NO::WEBSOCKET_ERROR.as_code() {
        err = TaosError::new(Code::new(0x000B), "Unable to establish connection");
    }
    set_err_and_get_code(err);
    ptr::null_mut()
}

#[no_mangle]
#[instrument(level = "debug", ret)]
pub unsafe extern "C" fn taos_connect_with_dsn(dsn: *const c_char) -> *mut TAOS {
    taos_init();
    match connect_with_dsn(dsn) {
        Ok(taos) => Box::into_raw(Box::new(taos)) as _,
        Err(err) => {
            error!("taos_connect_with_dsn failed, err: {err:?}");
            handle_connect_error(err)
        }
    }
}

unsafe fn connect_with_dsn(dsn: *const c_char) -> TaosResult<Taos> {
    let dsn = if !dsn.is_null() {
        CStr::from_ptr(dsn).to_str()?
    } else {
        DEFAULT_DSN
    };
    connect_from_dsn(dsn)
}

fn connect_from_dsn(dsn: &str) -> TaosResult<Taos> {
    debug!("Connecting with dsn: {}", redact_dsn(dsn));
    let builder = TaosBuilder::from_dsn(dsn)?;

    #[cfg(all(windows, target_pointer_width = "32"))]
    {
        tracing::debug!("Spawning thread to avoid stack overflow on 32-bit Windows");
        const STACK_SIZE: usize = 4 * 1024 * 1024;
        let handle = std::thread::Builder::new()
            .stack_size(STACK_SIZE)
            .spawn(move || {
                builder.build().and_then(|mut taos| {
                    builder.ping(&mut taos)?;
                    Ok(taos)
                })
            })
            .map_err(|e| TaosError::new(Code::FAILED, &format!("spawn thread failed: {e}")))?;
        match handle.join() {
            Ok(Ok(taos)) => Ok(taos),
            Ok(Err(e)) => Err(e.into()),
            Err(_) => Err(TaosError::new(Code::FAILED, "connect thread panicked")),
        }
    }

    #[cfg(not(all(windows, target_pointer_width = "32")))]
    {
        let mut taos = builder.build()?;
        builder.ping(&mut taos)?;
        Ok(taos)
    }
}

#[no_mangle]
#[instrument(level = "debug", ret)]
pub unsafe extern "C" fn taos_close(taos: *mut TAOS) {
    if taos.is_null() {
        set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "taos is null"));
        return;
    }
    let _ = Box::from_raw(taos as *mut Taos);
}

#[no_mangle]
#[instrument(level = "debug", ret)]
pub unsafe extern "C" fn taos_options(option: TSDB_OPTION, arg: *const c_void, _: ...) -> c_int {
    match option {
        TSDB_OPTION::TSDB_OPTION_CONFIGDIR => {
            if arg.is_null() {
                return set_err_and_get_code(TaosError::new(
                    Code::INVALID_PARA,
                    "taos cfg dir is null",
                ));
            }
            let dir = CStr::from_ptr(arg as _);
            if let Ok(dir) = dir.to_str() {
                config::set_config_dir(FastStr::new(dir));
                0
            } else {
                return set_err_and_get_code(TaosError::new(
                    Code::INVALID_PARA,
                    "taos cfg dir is invalid CStr",
                ));
            }
        }
        TSDB_OPTION::TSDB_OPTION_TIMEZONE => {
            if arg.is_null() {
                return set_err_and_get_code(TaosError::new(
                    Code::INVALID_PARA,
                    "taos timezone is null",
                ));
            }
            let tz = CStr::from_ptr(arg as _);
            if let Ok(tz) = tz.to_str() {
                config::set_timezone(FastStr::new(tz));
                0
            } else {
                return set_err_and_get_code(TaosError::new(
                    Code::INVALID_PARA,
                    "taos timezone is invalid CStr",
                ));
            }
        }
        _ => 0,
    }
}

#[no_mangle]
#[instrument(level = "debug", ret)]
pub unsafe extern "C" fn taos_options_connection(
    taos: *mut TAOS,
    option: TSDB_OPTION_CONNECTION,
    arg: *const c_void,
) -> c_int {
    if taos.is_null() {
        error!("taos_options_connection failed, taos is null");
        return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "taos is null"));
    }

    let value = if !arg.is_null() {
        Some(match CStr::from_ptr(arg as *const c_char).to_str() {
            Ok(s) => s.to_string(),
            Err(_) => {
                error!("taos_options_connection failed, arg is invalid utf-8");
                return set_err_and_get_code(TaosError::new(
                    Code::INVALID_PARA,
                    "arg is invalid utf-8",
                ));
            }
        })
    } else {
        None
    };

    if option == TSDB_OPTION_CONNECTION::TSDB_OPTION_CONNECTION_CHARSET {
        let valid = value
            .as_deref()
            .is_none_or(|v| v.eq_ignore_ascii_case("utf-8"));

        if !valid {
            let charset = value.unwrap();
            error!("taos_options_connection failed, unsupported charset: {charset}",);
            return set_err_and_get_code(TaosError::new(
                Code::INVALID_PARA,
                &format!("unsupported charset: {charset}"),
            ));
        }
        return 0;
    }

    let taos = &mut *(taos as *mut Taos);
    let option = ConnOption {
        option: option as i32,
        value,
    };

    match taos_query::block_in_place_or_global(taos.client().options_connection(&[option])) {
        Ok(()) => {
            debug!("taos_options_connection succ");
            0
        }
        Err(err) => {
            error!("taos_options_connection failed, err: {err:?}");
            set_err_and_get_code(err.into())
        }
    }
}

#[derive(Clone)]
struct Qid(u64);

impl QidManager for Qid {
    fn init() -> Self {
        Self(generate_req_id())
    }

    fn get(&self) -> u64 {
        self.0
    }
}

impl From<u64> for Qid {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

#[no_mangle]
#[instrument(level = "debug", ret)]
pub extern "C" fn taos_init() -> c_int {
    static ONCE: OnceLock<c_int> = OnceLock::new();
    *ONCE.get_or_init(|| {
        if let Err(e) = taos_init_impl() {
            error!("taos_init failed, err: {e:?}");
            eprintln!("taos_init failed, err: {e:?}");
        }
        0
    })
}

fn taos_init_impl() -> Result<(), Box<dyn std::error::Error>> {
    use taos_log::layer::TaosLayer;
    use taos_log::writer::RollingFileAppender;
    use tracing_log::LogTracer;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    use tracing_subscriber::Layer;

    unsafe {
        let locale = util::get_system_locale();
        let locale = std::ffi::CString::new(locale).unwrap();
        let locale_ptr = libc::setlocale(libc::LC_CTYPE, locale.as_ptr());
        if locale_ptr.is_null() {
            return Err(TaosError::new(Code::FAILED, "setlocale failed").into());
        }
    }

    if let Err(err) = config::init() {
        return Err(TaosError::new(Code::FAILED, &err).into());
    }

    util::set_tz_env(config::timezone().as_str());

    let mut layers = Vec::new();
    let log_dir = config::log_dir();

    let appender = RollingFileAppender::builder(log_dir.as_str())
        .keep_days(config::log_keep_days())
        .rotation_size(&config::rotation_size())
        .build()?;

    layers.push(
        TaosLayer::<Qid>::new(appender)
            .with_location()
            .with_filter(config::log_level())
            .boxed(),
    );

    if config::log_output_to_screen() {
        layers.push(
            TaosLayer::<Qid, _, _>::new(std::io::stdout)
                .with_location()
                .with_filter(config::log_level())
                .boxed(),
        );
    }

    tracing_subscriber::registry().with(layers).init();
    LogTracer::init()?;
    debug!("taos_init, config: {:?}", config::config());
    config::print();
    Ok(())
}

#[repr(C)]
pub struct OPTIONS {
    pub keys: [*const c_char; 256],
    pub values: [*const c_char; 256],
    pub count: u16,
}

#[no_mangle]
#[instrument(level = "debug", ret)]
pub unsafe extern "C" fn taos_set_option(
    options: *mut OPTIONS,
    key: *const c_char,
    value: *const c_char,
) {
    if options.is_null() || key.is_null() || value.is_null() {
        let _ = set_err_and_get_code(TaosError::new(
            Code::INVALID_PARA,
            "options, key or value is null",
        ));
        return;
    }

    let opts = &mut *options;
    let count = opts.count as usize;
    if count >= opts.keys.len() {
        warn!(
            "taos_set_option overflow, count: {}, capacity: {}",
            opts.count,
            opts.keys.len()
        );
        let _ = set_err_and_get_code(TaosError::new(
            Code::INVALID_PARA,
            "options capacity exceeded",
        ));
        return;
    }

    trace!(
        "taos_set_option insert, index: {count}, key: {}",
        CStr::from_ptr(key).to_string_lossy(),
    );

    opts.keys[opts.count as usize] = key;
    opts.values[opts.count as usize] = value;
    opts.count += 1;
}

const IP: &str = "ip";
const PORT: &str = "port";
const USER: &str = "user";
const PASS: &str = "pass";
const DB: &str = "db";

const COMPRESSION: &str = "compression";
const ADAPTER_LIST: &str = "adapterList";
const ADAPTER_HA: &str = "adapterHa";
const CONN_RETRIES: &str = "connRetries";
const RETRY_BACKOFF_MS: &str = "retryBackoffMs";
const RETRY_BACKOFF_MAX_MS: &str = "retryBackoffMaxMs";
const WS_TLS_MODE: &str = "wsTlsMode";
const WS_TLS_VERSION: &str = "wsTlsVersion";
const WS_TLS_CA: &str = "wsTlsCa";
const TOKEN: &str = "token";

#[no_mangle]
#[instrument(level = "debug", ret)]
pub unsafe extern "C" fn taos_connect_with(options: *const OPTIONS) -> *mut TAOS {
    taos_init();
    match connect_with(options) {
        Ok(taos) => Box::into_raw(Box::new(taos)) as _,
        Err(err) => {
            error!("taos_connect_with failed, err: {err:?}");
            handle_connect_error(err)
        }
    }
}

unsafe fn connect_with(options: *const OPTIONS) -> TaosResult<Taos> {
    let dsn = build_dsn_from_options(options)?;
    connect_from_dsn(&dsn)
}

unsafe fn build_dsn_from_options(options: *const OPTIONS) -> TaosResult<String> {
    if options.is_null() {
        let dsn = util::DsnBuilder::new().build();
        debug!(
            "build_dsn_from_options, options is null, use default dsn: {}",
            redact_dsn(&dsn)
        );
        return Ok(dsn);
    }

    let opts = &*options;
    let count = opts.count as usize;
    if count > opts.keys.len() || count > opts.values.len() {
        error!(
            "build_dsn_from_options, invalid count: {count}, exceeds arrays len: {}",
            opts.keys.len()
        );
        return Err(TaosError::new(
            Code::INVALID_PARA,
            "options count out of range",
        ));
    }

    let mut map = HashMap::with_capacity(count);
    for i in 0..count {
        if opts.keys[i].is_null() || opts.values[i].is_null() {
            warn!("build_dsn_from_options, index {i} has null key/value, skip");
            continue;
        }
        let key = CStr::from_ptr(opts.keys[i]).to_str()?;
        let value = CStr::from_ptr(opts.values[i]).to_str()?;
        if let Some(value) = map.insert(key, value) {
            debug!("build_dsn_from_options, duplicate key: {key}, overwrite previous value");
        }
    }
    trace!("build_dsn_from_options, raw options: {:?}", SecretMap(&map));

    let user = map.remove(USER).unwrap_or(DEFAULT_USER);
    let pass = map.remove(PASS).unwrap_or(DEFAULT_PASS);
    let db = map.remove(DB).unwrap_or(DEFAULT_DB);

    let port = map
        .remove(PORT)
        .map_or(0, |s| s.parse::<u16>().unwrap_or(0));

    let addr = match map.remove(ADAPTER_LIST) {
        Some(addr) => {
            debug!("build_dsn_from_options, use adapterList option: {addr}");
            addr.to_string()
        }
        None => {
            match map.remove(IP) {
                Some(host) => {
                    let port = util::resolve_port(host, port);
                    let addr = format!("{host}:{port}");
                    debug!("build_dsn_from_options, use host: {host}, address: {addr}");
                    addr
                }
                None => match config::adapter_list() {
                    Some(addr) => {
                        debug!("build_dsn_from_options, use adapterList config: {addr}");
                        addr.to_string()
                    }
                    None => {
                        let host = DEFAULT_HOST;
                        let port = util::resolve_port(host, port);
                        let addr = format!("{host}:{port}");
                        debug!("build_dsn_from_options, fallback default host: {host}, address: {addr}");
                        addr
                    }
                },
            }
        }
    };

    let conn_retries = config::conn_retries().to_string();
    let retry_backoff_ms = config::retry_backoff_ms().to_string();
    let retry_backoff_max_ms = config::retry_backoff_max_ms().to_string();

    if !map.contains_key(CONN_RETRIES) {
        map.insert(CONN_RETRIES, &conn_retries);
    }
    if !map.contains_key(RETRY_BACKOFF_MS) {
        map.insert(RETRY_BACKOFF_MS, &retry_backoff_ms);
    }
    if !map.contains_key(RETRY_BACKOFF_MAX_MS) {
        map.insert(RETRY_BACKOFF_MAX_MS, &retry_backoff_max_ms);
    }

    if config::adapter_ha() && !map.contains_key(ADAPTER_HA) {
        map.insert(ADAPTER_HA, "true");
    }

    let compression = match map.remove(COMPRESSION) {
        Some(s) => match s.trim() {
            "1" => "true".to_string(),
            "0" => "false".to_string(),
            _ => {
                return Err(TaosError::new(
                    Code::INVALID_PARA,
                    &format!("invalid value for {COMPRESSION}: {s}"),
                ))
            }
        },
        None => config::compression().to_string(),
    };
    map.insert(COMPRESSION, &compression);

    let ws_tls_mode = map
        .remove(WS_TLS_MODE)
        .map(|s| s.parse::<WsTlsMode>())
        .transpose()?
        .unwrap_or(config::ws_tls_mode());

    let protocol = match ws_tls_mode {
        WsTlsMode::Disabled => "ws",
        _ => "wss",
    };

    if ws_tls_mode == WsTlsMode::VerifyCa {
        map.insert("tls_mode", "verify_ca");
    } else if ws_tls_mode == WsTlsMode::VerifyIdentity {
        map.insert("tls_mode", "verify_identity");
    };

    let tls_version = map
        .remove(WS_TLS_VERSION)
        .map_or_else(|| config::ws_tls_version().to_string(), |s| s.to_string());
    map.insert("tls_version", &tls_version);

    let tls_ca = match map.remove(WS_TLS_CA) {
        Some(ca) => Some(ca.to_string()),
        None => config::ws_tls_ca().map(|ca| ca.to_string()),
    };
    if let Some(ca) = &tls_ca {
        map.insert("tls_ca", ca);
    }

    let mut params = String::with_capacity(64);
    for (i, (&key, &value)) in map.iter().enumerate() {
        let key = util::camel_to_snake(key);
        if i > 0 {
            params.push('&');
        }
        params.push_str(&key);
        params.push('=');
        params.push_str(value);
    }

    Ok(format!("{protocol}://{user}:{pass}@{addr}/{db}?{params}"))
}

struct SecretMap<'a>(&'a HashMap<&'a str, &'a str>);

impl<'a> std::fmt::Debug for SecretMap<'a> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut dbg = f.debug_map();
        for (k, v) in self.0.iter() {
            if matches!(*k, PASS | TOKEN) {
                dbg.entry(k, &"[REDACTED]");
            } else {
                dbg.entry(k, v);
            }
        }
        dbg.finish()
    }
}

#[no_mangle]
#[instrument(level = "debug", ret)]
pub unsafe extern "C" fn taos_connect_totp(
    ip: *const c_char,
    user: *const c_char,
    pass: *const c_char,
    totp: *const c_char,
    db: *const c_char,
    port: u16,
) -> *mut TAOS {
    taos_init();
    match connect(ip, user, pass, db, port, totp, ptr::null()) {
        Ok(taos) => Box::into_raw(Box::new(taos)) as _,
        Err(err) => {
            error!("taos_connect_totp failed, err: {err:?}");
            handle_connect_error(err)
        }
    }
}

#[no_mangle]
#[instrument(level = "debug", ret)]
pub unsafe extern "C" fn taos_connect_test(
    ip: *const c_char,
    user: *const c_char,
    pass: *const c_char,
    totp: *const c_char,
    db: *const c_char,
    port: u16,
) -> c_int {
    let taos = taos_connect_totp(ip, user, pass, totp, db, port);
    if taos.is_null() {
        return error::errno();
    }
    taos_close(taos);
    0
}

#[no_mangle]
#[instrument(level = "debug", ret)]
pub unsafe extern "C" fn taos_connect_token(
    ip: *const c_char,
    token: *const c_char,
    db: *const c_char,
    port: u16,
) -> *mut TAOS {
    taos_init();
    match connect(ip, ptr::null(), ptr::null(), db, port, ptr::null(), token) {
        Ok(taos) => Box::into_raw(Box::new(taos)) as _,
        Err(err) => {
            error!("taos_connect_token failed, err: {err:?}");
            handle_connect_error(err)
        }
    }
}

#[derive(Debug)]
struct Row {
    data: Vec<*const c_void>,
    current_row: usize,
}

impl Row {
    fn new(data: Vec<*const c_void>, current_row: usize) -> Self {
        Self { data, current_row }
    }
}

pub trait ResultSetOperations {
    fn tmq_get_topic_name(&self) -> *const c_char;

    fn tmq_get_db_name(&self) -> *const c_char;

    fn tmq_get_table_name(&self) -> *const c_char;

    fn tmq_get_vgroup_offset(&self) -> i64;

    fn tmq_get_vgroup_id(&self) -> i32;

    fn tmq_get_offset(&self) -> Offset;

    fn precision(&self) -> Precision;

    fn affected_rows(&self) -> i32;

    fn affected_rows64(&self) -> i64;

    fn num_of_fields(&self) -> i32;

    fn get_fields(&mut self) -> *mut TAOS_FIELD;

    fn get_fields_e(&mut self) -> *mut TAOS_FIELD_E;

    unsafe fn fetch_raw_block(
        &mut self,
        ptr: *mut *mut c_void,
        rows: *mut i32,
    ) -> Result<(), Error>;

    unsafe fn fetch_block(&mut self, rows: *mut TAOS_ROW, num: *mut c_int) -> Result<(), Error>;

    unsafe fn fetch_row(&mut self) -> Result<TAOS_ROW, Error>;

    unsafe fn get_raw_value(&mut self, row: usize, col: usize) -> (Ty, u32, *const c_void);

    fn take_timing(&mut self) -> Duration;

    fn stop_query(&mut self);

    unsafe fn is_null_by_column(
        &mut self,
        column_index: usize,
        result: *mut bool,
        rows: *mut c_int,
    ) -> Result<(), TaosError>;

    fn get_column_data_offset(&mut self, column_index: usize) -> Result<*mut c_int, TaosError>;
}

#[derive(Debug)]
pub enum ResultSet {
    Query(QueryResultSet),
    Schemaless(SchemalessResultSet),
    Tmq(TmqResultSet),
}

#[cfg(test)]
pub fn test_connect() -> *mut TAOS {
    unsafe {
        let taos = taos_connect(
            c"localhost".as_ptr(),
            ptr::null(),
            ptr::null(),
            ptr::null(),
            6041,
        );
        assert!(!taos.is_null());
        taos
    }
}

#[cfg(test)]
pub fn test_exec<S: AsRef<str>>(taos: *mut TAOS, sql: S) {
    unsafe {
        let sql = std::ffi::CString::new(sql.as_ref()).unwrap();
        let res = query::taos_query(taos, sql.as_ptr());
        if res.is_null() {
            let code = error::taos_errno(res);
            let err = error::taos_errstr(res);
            println!("code: {}, err: {:?}", code, CStr::from_ptr(err));
        }
        assert!(!res.is_null());
        query::taos_free_result(res);
    }
}

#[cfg(test)]
pub fn test_exec_many<T, S>(taos: *mut TAOS, sqls: S)
where
    T: AsRef<str>,
    S: IntoIterator<Item = T>,
{
    for sql in sqls {
        test_exec(taos, sql);
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod cloud_tests;

mod result_set;
