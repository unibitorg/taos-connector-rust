use std::collections::HashMap;
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::ptr;
use std::str::FromStr;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use once_cell::sync::Lazy;
use taos_error::Code;
use taos_query::common::{Precision, RawBlock as Block, Ty};
use taos_query::tmq::{self, AsConsumer, IsData, IsOffset};
use taos_query::{global_tokio_runtime, Dsn, TBuilder};
use taos_ws::consumer::Data;
use taos_ws::query::Error;
use taos_ws::{Consumer, Offset, TmqBuilder};
use tracing::{debug, error, warn, Instrument};

use crate::ws::error::{
    errno, errstr, format_errno, set_err_and_get_code, TaosError, TaosMaybeError, EMPTY,
};
use crate::ws::{
    self, config, util, ResultSet, ResultSetOperations, Row, SafePtr, TaosResult, TAOS_FIELD,
    TAOS_FIELD_E, TAOS_RES, TAOS_ROW,
};

#[allow(non_camel_case_types)]
pub type tmq_t = c_void;

#[allow(non_camel_case_types)]
pub type tmq_conf_t = c_void;

#[allow(non_camel_case_types)]
pub type tmq_list_t = c_void;

#[allow(non_camel_case_types)]
pub type tmq_commit_cb = extern "C" fn(tmq: *mut tmq_t, code: i32, param: *mut c_void);

#[repr(C)]
#[allow(non_camel_case_types)]
#[derive(Debug, PartialEq, Eq)]
pub enum tmq_conf_res_t {
    TMQ_CONF_UNKNOWN = -2,
    TMQ_CONF_INVALID = -1,
    TMQ_CONF_OK = 0,
}

#[repr(C)]
#[allow(non_snake_case)]
#[allow(non_camel_case_types)]
#[derive(Debug)]
pub struct tmq_topic_assignment {
    pub vgId: i32,
    pub currentOffset: i64,
    pub begin: i64,
    pub end: i64,
}

#[repr(C)]
#[allow(non_camel_case_types)]
#[derive(Debug, PartialEq, Eq)]
pub enum tmq_res_t {
    TMQ_RES_INVALID = -1,
    TMQ_RES_DATA = 1,
    TMQ_RES_TABLE_META = 2,
    TMQ_RES_METADATA = 3,
}

#[repr(C)]
#[derive(Debug)]
#[allow(non_camel_case_types)]
pub struct tmq_raw_data {
    pub raw: *mut c_void,
    pub raw_len: u32,
    pub raw_type: u16,
}

pub const TSDB_CLIENT_ID_LEN: usize = 256;
pub const TSDB_CGROUP_LEN: usize = 193;
pub const TSDB_USER_LEN: usize = 24;
pub const TSDB_FQDN_LEN: usize = 128;
pub const TSDB_PASSWORD_LEN: usize = 32;
pub const TSDB_VERSION_LEN: usize = 32;

pub const TSDB_ACCT_ID_LEN: usize = 11;
pub const TSDB_DB_NAME_LEN: usize = 65;
pub const TSDB_NAME_DELIMITER_LEN: usize = 1;
pub const TSDB_DB_FNAME_LEN: usize = TSDB_ACCT_ID_LEN + TSDB_DB_NAME_LEN + TSDB_NAME_DELIMITER_LEN;

pub const TSDB_MAX_REPLICA: usize = 5;

#[no_mangle]
pub extern "C" fn tmq_conf_new() -> *mut tmq_conf_t {
    let tmq_conf: TaosMaybeError<TmqConf> = TmqConf::new().into();
    let tmq_conf = Box::into_raw(Box::new(tmq_conf)) as _;
    debug!("tmq_conf_new, tmq_conf: {tmq_conf:?}");
    tmq_conf
}

#[no_mangle]
pub unsafe extern "C" fn tmq_conf_set(
    conf: *mut tmq_conf_t,
    key: *const c_char,
    value: *const c_char,
) -> tmq_conf_res_t {
    debug!("tmq_conf_set start, conf: {conf:?}, key: {key:?}, value: {value:?}");

    if conf.is_null() || key.is_null() || value.is_null() {
        error!("tmq_conf_set failed, err: invalid params");
        return tmq_conf_res_t::TMQ_CONF_INVALID;
    }

    match conf_set(conf, key, value) {
        Ok(_) => {
            debug!("tmq_conf_set succ");
            tmq_conf_res_t::TMQ_CONF_OK
        }
        Err(err) => {
            error!("tmq_conf_set failed, err: {err:?}");
            match err.code() {
                Code::INVALID_PARA => tmq_conf_res_t::TMQ_CONF_INVALID,
                _ => tmq_conf_res_t::TMQ_CONF_UNKNOWN,
            }
        }
    }
}

unsafe fn conf_set(
    conf: *mut tmq_conf_t,
    key: *const c_char,
    value: *const c_char,
) -> TaosResult<()> {
    let key = CStr::from_ptr(key).to_str()?.to_string();
    let val = CStr::from_ptr(value).to_str()?.to_string();

    debug!("conf_set, key: {key}, val: {val}");

    match (conf as *mut TaosMaybeError<TmqConf>)
        .as_mut()
        .and_then(|maybe_err| maybe_err.deref_mut())
    {
        Some(conf) => {
            match key.to_lowercase().as_str() {
                // TODO: TmqInit add user and pass
                // "td.connect.ip" | "td.connect.user" | "td.connect.pass" | "td.connect.db"
                // | "group.id" | "client.id" => {}
                "enable.auto.commit" | "msg.with.table.name" | "enable.replay" => {
                    match val.to_lowercase().as_str() {
                        "true" | "false" => {}
                        _ => {
                            error!("tmq_conf_set failed, err: invalid bool value");
                            return Err(TaosError::new(Code::INVALID_PARA, "invalid bool value"));
                        }
                    }
                }
                "td.connect.port" | "auto.commit.interval.ms" | "session.timeout.ms" => {
                    match u32::from_str(&val) {
                        Ok(_) => {}
                        Err(_) => {
                            error!("tmq_conf_set failed, err: invalid integer value");
                            return Err(TaosError::new(
                                Code::INVALID_PARA,
                                "invalid integer value",
                            ));
                        }
                    }
                }
                // "session.timeout.ms" => match u32::from_str(&val) {
                //     Ok(val) => {
                //         if !(6000..=1800000).contains(&val) {
                //             error!("tmq_conf_set failed, err: session.timeout.ms out of range");
                //             return Err(TaosError::new(
                //                 Code::INVALID_PARA,
                //                 "session.timeout.ms out of range",
                //             ));
                //         }
                //     }
                //     Err(_) => {
                //         error!("tmq_conf_set failed, err: session.timeout.ms is invalid");
                //         return Err(TaosError::new(
                //             Code::INVALID_PARA,
                //             "session.timeout.ms is invalid",
                //         ));
                //     }
                // },
                "max.poll.interval.ms" => match i32::from_str(&val) {
                    Ok(val) => {
                        if val < 1000 {
                            error!("tmq_conf_set failed, err: max.poll.interval.ms out of range");
                            return Err(TaosError::new(
                                Code::INVALID_PARA,
                                "max.poll.interval.ms out of range",
                            ));
                        }
                    }
                    Err(_) => {
                        error!("tmq_conf_set failed, err: max.poll.interval.ms is invalid");
                        return Err(TaosError::new(
                            Code::INVALID_PARA,
                            "max.poll.interval.ms is invalid",
                        ));
                    }
                },
                "auto.offset.reset" => match val.to_lowercase().as_str() {
                    "none" | "earliest" | "latest" => {}
                    _ => {
                        error!("tmq_conf_set failed, err: auto.offset.reset is invalid");
                        return Err(TaosError::new(
                            Code::INVALID_PARA,
                            "auto.offset.reset is invalid",
                        ));
                    }
                },
                "ws.tls.mode" => {
                    let _ = val.parse::<config::WsTlsMode>()?;
                }
                _ => {}
            }
            conf.map.insert(key, val);
            Ok(())
        }
        None => Err(TaosError::new(Code::INVALID_PARA, "conf is null")),
    }
}

#[no_mangle]
pub extern "C" fn tmq_conf_destroy(conf: *mut tmq_conf_t) {
    debug!("tmq_conf_destroy, conf: {conf:?}");
    if !conf.is_null() {
        let _ = unsafe { Box::from_raw(conf as *mut TaosMaybeError<TmqConf>) };
    }
}

#[no_mangle]
pub unsafe extern "C" fn tmq_conf_set_auto_commit_cb(
    conf: *mut tmq_conf_t,
    cb: tmq_commit_cb,
    param: *mut c_void,
) {
    debug!("tmq_conf_set_auto_commit_cb start, conf: {conf:?}, cb: {cb:?}, param: {param:?}");

    let fp = cb as *const ();
    if fp.is_null() {
        debug!("tmq_conf_set_auto_commit_cb succ, cb is null");
        return;
    }

    match (conf as *mut TaosMaybeError<TmqConf>)
        .as_mut()
        .and_then(|maybe_err| maybe_err.deref_mut())
    {
        Some(conf) => {
            conf.auto_commit_cb = Some((cb, param));
            debug!("tmq_conf_set_auto_commit_cb succ");
        }
        None => {
            error!("tmq_conf_set_auto_commit_cb failed, err: conf is null");
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "conf is null"));
        }
    }
}

#[no_mangle]
pub extern "C" fn tmq_list_new() -> *mut tmq_list_t {
    let tmq_list: TaosMaybeError<TmqList> = TmqList::new().into();
    let tmq = Box::into_raw(Box::new(tmq_list)) as _;
    debug!("tmq_list_new, tmq: {tmq:?}");
    tmq
}

#[no_mangle]
pub unsafe extern "C" fn tmq_list_append(list: *mut tmq_list_t, value: *const c_char) -> i32 {
    debug!("tmq_list_append start, list: {list:?}, value: {value:?}");

    if list.is_null() || value.is_null() {
        return format_errno(Code::OBJECT_IS_NULL.into());
    }

    debug!("tmq_list_append, value: {:?}", CStr::from_ptr(value));

    match list_append(list, value) {
        Ok(_) => {
            debug!("tmq_list_append succ");
            0
        }
        Err(err) => {
            error!("tmq_list_append failed, err: {err:?}");
            set_err_and_get_code(err)
        }
    }
}

unsafe fn list_append(list: *mut tmq_list_t, value: *const c_char) -> TaosResult<()> {
    let topic = CStr::from_ptr(value).to_str()?.to_string();
    match (list as *mut TaosMaybeError<TmqList>)
        .as_mut()
        .and_then(|list| list.deref_mut())
    {
        Some(list) => {
            list.topics.push(topic);
            Ok(())
        }
        None => Err(TaosError::new(Code::FAILED, "conf is null")),
    }
}

#[no_mangle]
pub extern "C" fn tmq_list_destroy(list: *mut tmq_list_t) {
    debug!("tmq_list_destroy start, list: {list:?}");
    if !list.is_null() {
        let list = unsafe { Box::from_raw(list as *mut TaosMaybeError<TmqList>) };
        debug!("tmq_list_destroy succ");
    }
}

#[no_mangle]
pub unsafe extern "C" fn tmq_list_get_size(list: *const tmq_list_t) -> i32 {
    debug!("tmq_list_get_size start, list: {list:?}");
    match (list as *mut TaosMaybeError<TmqList>)
        .as_mut()
        .and_then(|list| list.deref_mut())
    {
        Some(list) => {
            let size = list.topics.len() as i32;
            debug!("tmq_list_get_size succ, size: {size}");
            size
        }
        None => {
            error!("tmq_list_get_size failed, err: list is null");
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "list is null"))
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn tmq_list_to_c_array(list: *const tmq_list_t) -> *mut *mut c_char {
    debug!("tmq_list_to_c_array start, list: {list:?}");

    match (list as *const TaosMaybeError<TmqList>)
        .as_ref()
        .and_then(|list| list.deref_mut())
    {
        Some(list) => {
            if !list.topics.is_empty() {
                let arr = list
                    .topics
                    .iter()
                    .map(|s| CString::new(&**s).unwrap().into_raw())
                    .collect::<Vec<_>>();
                debug!("tmq_list_to_c_array succ, arr: {:?}", list.topics);
                list.set_c_array(arr);
                list.c_array.as_mut().unwrap().as_mut_ptr()
            } else {
                debug!("tmq_list_to_c_array succ, topics is empty");
                ptr::null_mut()
            }
        }
        None => {
            error!("tmq_list_to_c_array failed, err: list is null");
            ptr::null_mut()
        }
    }
}

#[no_mangle]
#[allow(non_snake_case)]
pub unsafe extern "C" fn tmq_consumer_new(
    conf: *mut tmq_conf_t,
    errstr: *mut c_char,
    errstrLen: i32,
) -> *mut tmq_t {
    debug!("tmq_consumer_new start, conf: {conf:?}, errstr: {errstr:?}, errstr_len: {errstrLen}");
    ws::taos_init();
    match consumer_new(conf) {
        Ok(tmq) => {
            let tmq: TaosMaybeError<Tmq> = tmq.into();
            let tmq = Box::into_raw(Box::new(tmq)) as _;
            debug!("tmq_consumer_new succ, tmq: {tmq:?}");
            tmq
        }
        Err(err) => {
            error!("tmq_consumer_new failed, err: {err:?}");
            if errstrLen > 0 && !errstr.is_null() {
                let message = CString::new(err.to_string()).unwrap();
                let count = message.to_bytes().len().min(errstrLen as usize - 1);
                ptr::copy(message.as_ptr(), errstr, count);
                *errstr.add(count) = 0;
            }
            set_err_and_get_code(err);
            ptr::null_mut()
        }
    }
}

unsafe fn consumer_new(conf: *mut tmq_conf_t) -> TaosResult<Tmq> {
    match (conf as *mut TaosMaybeError<TmqConf>)
        .as_mut()
        .and_then(|conf| conf.deref_mut())
    {
        Some(conf) => {
            debug!("consumer_new, conf: {conf:?}");

            let mut dsn = build_consumer_dsn(conf)?;

            let mut auto_commit = false;
            let mut auto_commit_interval_ms = 5000;

            for (key, val) in conf.map.iter() {
                match key.as_str() {
                    "enable.auto.commit" => {
                        auto_commit = val.to_lowercase().parse().unwrap_or(false);
                        dsn.params.insert(key.clone(), "false".to_string());
                    }
                    "auto.commit.interval.ms" => {
                        auto_commit_interval_ms = val.parse().unwrap_or(5000);
                    }
                    _ => {
                        dsn.params.insert(key.clone(), val.clone());
                    }
                }
            }

            debug!("consumer_new, dsn: {}", dsn.redacted());

            let consumer = TmqBuilder::from_dsn(&dsn)?.build()?;

            Ok(Tmq::new(
                consumer,
                auto_commit,
                auto_commit_interval_ms,
                conf.auto_commit_cb,
            ))
        }
        None => Err(TaosError::new(Code::INVALID_PARA, "conf is null")),
    }
}

fn build_consumer_dsn(conf: &TmqConf) -> TaosResult<Dsn> {
    let ip = conf.map.get("td.connect.ip");

    let port = conf
        .map
        .get("td.connect.port")
        .map_or(0, |s| s.parse().unwrap());

    let user = conf.map.get("td.connect.user");
    let pass = conf.map.get("td.connect.pass");

    let addr = if let Some(ip) = ip {
        let port = util::resolve_port(ip, port);
        format!("{ip}:{port}")
    } else if let Some(addr) = config::adapter_list() {
        addr.to_string()
    } else {
        let host = ws::DEFAULT_HOST;
        let port = util::resolve_port(host, port);
        format!("{host}:{port}")
    };

    let ws_tls_mode = conf
        .map
        .get("ws.tls.mode")
        .map(|s| s.parse::<config::WsTlsMode>())
        .transpose()?;
    let ws_tls_version = conf.map.get("ws.tls.version");
    let ws_tls_ca = conf.map.get("ws.tls.ca");

    let adapter_ha = match conf.map.get("ws.adapter.ha").map(String::as_str) {
        Some("true") => Some(true),
        Some(_) => Some(false),
        None => None,
    };

    let dsn = util::DsnBuilder::new()
        .addr(Some(&addr))
        .user(user.map(|s| s.as_str()))
        .pass(pass.map(|s| s.as_str()))
        .adapter_ha(adapter_ha)
        .ws_tls_mode(ws_tls_mode)
        .ws_tls_version(ws_tls_version.map(|s| s.as_str()))
        .ws_tls_ca(ws_tls_ca.map(|s| s.as_str()))
        .build()
        .parse::<Dsn>()?;

    Ok(dsn)
}

#[no_mangle]
pub unsafe extern "C" fn tmq_subscribe(tmq: *mut tmq_t, topic_list: *const tmq_list_t) -> i32 {
    debug!("tmq_subscribe start, tmq: {tmq:?}, topic_list: {topic_list:?}");

    let tmq_list = match (topic_list as *const TaosMaybeError<TmqList>)
        .as_ref()
        .and_then(|list| list.deref())
    {
        Some(tmq_list) => tmq_list,
        None => {
            error!("tmq_subscribe failed, err: topic_list is null");
            return format_errno(Code::INVALID_PARA.into());
        }
    };

    match (tmq as *mut TaosMaybeError<Tmq>)
        .as_mut()
        .and_then(|tmq| tmq.deref_mut())
    {
        Some(tmq) => {
            if let Some(consumer) = &mut tmq.consumer {
                match consumer.subscribe(&tmq_list.topics) {
                    Ok(_) => {
                        debug!("tmq_subscribe succ");
                        0
                    }
                    Err(err) => {
                        error!("tmq_subscribe failed, err: {err:?}");
                        set_err_and_get_code(TaosError::new(Code::FAILED, &err.message()))
                    }
                }
            } else {
                error!("tmq_subscribe failed, err: consumer is none");
                set_err_and_get_code(TaosError::new(Code::FAILED, "consumer is none"))
            }
        }
        None => {
            error!("tmq_subscribe failed, err: tmq is null");
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "tmq is null"))
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn tmq_unsubscribe(tmq: *mut tmq_t) -> i32 {
    debug!("tmq_unsubscribe start, tmq: {tmq:?}");

    match (tmq as *mut TaosMaybeError<Tmq>)
        .as_mut()
        .and_then(|tmq| tmq.deref_mut())
    {
        Some(tmq) => {
            if let Some(consumer) = tmq.consumer.take() {
                consumer.unsubscribe();
            }
            debug!("tmq_unsubscribe succ");
            0
        }
        None => {
            error!("tmq_unsubscribe failed, err: tmq is null");
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "tmq is null"))
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn tmq_subscription(tmq: *mut tmq_t, topics: *mut *mut tmq_list_t) -> i32 {
    debug!("tmq_subscription start, tmq: {tmq:?}, topics: {topics:?}");

    if topics.is_null() {
        error!("tmq_subscription failed, err: topics is null");
        return format_errno(Code::INVALID_PARA.into());
    }

    if (*topics).is_null() {
        *topics = tmq_list_new();
    }

    match (tmq as *mut TaosMaybeError<Tmq>)
        .as_mut()
        .and_then(|tmq| tmq.deref_mut())
    {
        Some(tmq) => {
            if let Some(consumer) = &mut tmq.consumer {
                let topic_list = consumer.list_topics().unwrap();
                for topic in topic_list {
                    let value = CString::new(topic).unwrap();
                    let code = tmq_list_append(*topics, value.as_ptr());
                    if code != 0 {
                        error!(
                            "tmq_subscription failed, err: tmq_list_append failed, code: {code}"
                        );
                        return code;
                    }
                }
                debug!("tmq_subscription succ");
                0
            } else {
                error!("tmq_subscription failed, err: consumer is none");
                set_err_and_get_code(TaosError::new(Code::FAILED, "consumer is none"))
            }
        }
        None => {
            error!("tmq_subscription failed, err: tmq is null");
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "tmq is null"))
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn tmq_consumer_poll(tmq: *mut tmq_t, timeout: i64) -> *mut TAOS_RES {
    debug!("tmq_consumer_poll start, tmq: {tmq:?}, timeout: {timeout}");

    if tmq.is_null() {
        error!("tmq_consumer_poll failed, err: tmq is null");
        set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "tmq is null"));
        return ptr::null_mut();
    }

    match consumer_poll(tmq, timeout) {
        Ok(Some(rs)) => {
            let rs: TaosMaybeError<ResultSet> = rs.into();
            debug!("tmq_consumer_poll succ, rs: {rs:?}");
            Box::into_raw(Box::new(rs)) as _
        }
        Ok(None) => {
            debug!("tmq_consumer_poll succ, rs is none");
            ptr::null_mut()
        }
        Err(err) => {
            error!("tmq_consumer_poll failed, err: {err:?}");
            set_err_and_get_code(err);
            ptr::null_mut()
        }
    }
}

unsafe fn consumer_poll(tmq_ptr: *mut tmq_t, timeout: i64) -> TaosResult<Option<ResultSet>> {
    let timeout = match timeout {
        0 => tmq::Timeout::Never,
        n if n < 0 => tmq::Timeout::from_millis(1000),
        _ => tmq::Timeout::from_millis(timeout as u64),
    };

    match (tmq_ptr as *mut TaosMaybeError<Tmq>)
        .as_mut()
        .and_then(|tmq| tmq.deref_mut())
    {
        Some(tmq) => match &tmq.consumer {
            Some(consumer) => {
                if tmq.auto_commit {
                    if let Some(offset) = tmq.auto_commit_offset.0.take() {
                        let now = Instant::now();
                        if now - tmq.auto_commit_offset.1
                            > Duration::from_millis(tmq.auto_commit_interval_ms)
                        {
                            tmq.auto_commit_offset.1 = now;
                            debug!("poll auto commit, commit offset: {offset:?}");
                            if let Err(err) = consumer.commit(offset) {
                                error!("poll auto commit failed, err: {err:?}");

                                if let Some((cb, param)) = tmq.auto_commit_cb {
                                    debug!("poll auto commit failed, callback");
                                    cb(tmq_ptr, format_errno(err.code().into()), param);
                                }
                            } else if let Some((cb, param)) = tmq.auto_commit_cb {
                                debug!("poll auto commit succ, callback");
                                cb(tmq_ptr, 0, param);
                            }
                        }
                    }
                }

                let res = consumer.recv_timeout(timeout)?;
                match res {
                    Some((offset, message_set)) => {
                        if tmq.auto_commit {
                            debug!("poll auto commit, set offset: {offset:?}");
                            tmq.auto_commit_offset.0 = Some(offset.clone());
                        }

                        if message_set.has_meta() {
                            return Err(TaosError::new(
                                Code::FAILED,
                                "message has meta, only support topic created with select sql",
                            ));
                        }

                        let data = message_set.into_data().unwrap();
                        match data.fetch_raw_block()? {
                            Some(block) => {
                                Ok(Some(ResultSet::Tmq(TmqResultSet::new(block, offset, data))))
                            }
                            None => Ok(None),
                        }
                    }
                    None => Ok(None),
                }
            }
            None => Err(TaosError::new(Code::FAILED, "consumer is none")),
        },
        None => Err(TaosError::new(Code::INVALID_PARA, "tmq is null")),
    }
}

#[no_mangle]
pub extern "C" fn tmq_consumer_close(tmq: *mut tmq_t) -> i32 {
    debug!("tmq_consumer_close, tmq: {tmq:?}");
    if tmq.is_null() {
        error!("tmq_consumer_close failed, err: tmq is null");
        return format_errno(Code::INVALID_PARA.into());
    }
    let _ = unsafe { Box::from_raw(tmq as *mut TaosMaybeError<Tmq>) };
    0
}

#[no_mangle]
pub unsafe extern "C" fn tmq_get_table_name(res: *mut TAOS_RES) -> *const c_char {
    debug!("tmq_get_table_name start, res: {res:?}");
    match (res as *const TaosMaybeError<ResultSet>)
        .as_ref()
        .and_then(|rs| rs.deref())
    {
        Some(rs) => {
            debug!("tmq_get_table_name succ, rs: {rs:?}");
            rs.tmq_get_table_name()
        }
        None => {
            warn!("tmq_get_table_name failed, err: res is null");
            ptr::null()
        }
    }
}

#[no_mangle]
pub extern "C" fn tmq_get_res_type(res: *mut TAOS_RES) -> tmq_res_t {
    debug!("tmq_get_res_type start, res: {res:?}");
    if res.is_null() {
        debug!("tmq_get_res_type succ, res is null");
        return tmq_res_t::TMQ_RES_INVALID;
    }
    debug!("tmq_get_res_type succ");
    tmq_res_t::TMQ_RES_DATA
}

#[no_mangle]
pub unsafe extern "C" fn tmq_get_topic_name(res: *mut TAOS_RES) -> *const c_char {
    debug!("tmq_get_topic_name start, res: {res:?}");
    match (res as *const TaosMaybeError<ResultSet>)
        .as_ref()
        .and_then(|rs| rs.deref())
    {
        Some(rs) => {
            debug!("tmq_get_topic_name succ, rs: {rs:?}");
            rs.tmq_get_topic_name()
        }
        None => {
            error!("tmq_get_topic_name failed, err: res is null");
            ptr::null()
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn tmq_get_db_name(res: *mut TAOS_RES) -> *const c_char {
    debug!("tmq_get_db_name start, res: {res:?}");
    match (res as *const TaosMaybeError<ResultSet>)
        .as_ref()
        .and_then(|rs| rs.deref())
    {
        Some(rs) => {
            debug!("tmq_get_db_name succ, rs: {rs:?}");
            rs.tmq_get_db_name()
        }
        None => {
            error!("tmq_get_db_name failed, err: res is null");
            ptr::null()
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn tmq_get_vgroup_id(res: *mut TAOS_RES) -> i32 {
    debug!("tmq_get_vgroup_id start, res: {res:?}");
    match (res as *const TaosMaybeError<ResultSet>)
        .as_ref()
        .and_then(|rs| rs.deref())
    {
        Some(rs) => {
            debug!("tmq_get_vgroup_id succ, rs: {rs:?}");
            rs.tmq_get_vgroup_id()
        }
        None => {
            error!("tmq_get_vgroup_id failed, err: res is null");
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "res is null"))
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn tmq_get_vgroup_offset(res: *mut TAOS_RES) -> i64 {
    debug!("tmq_get_vgroup_offset start, res: {res:?}");
    match (res as *const TaosMaybeError<ResultSet>)
        .as_ref()
        .and_then(|rs| rs.deref())
    {
        Some(rs) => {
            debug!("tmq_get_vgroup_offset succ, rs: {rs:?}");
            rs.tmq_get_vgroup_offset()
        }
        None => {
            error!("tmq_get_vgroup_offset failed, err: res is null");
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "res is null")) as _
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn tmq_err2str(code: i32) -> *const c_char {
    debug!("tmq_err2str, code: {code}");

    let err = match code {
        0 => TaosError::new(Code::SUCCESS, "success"),
        -1 => TaosError::new(Code::FAILED, "fail"),
        _ if code == format_errno(errno()) => return errstr(),
        _ => return EMPTY.as_ptr(),
    };

    set_err_and_get_code(err);
    errstr()
}

#[derive(Debug)]
pub struct TmqResultSet {
    block: Option<Block>,
    fields: Vec<TAOS_FIELD>,
    num_of_fields: i32,
    precision: Precision,
    offset: Offset,
    row: Row,
    data: Data,
    table_name: Option<CString>,
    topic_name: Option<CString>,
    db_name: Option<CString>,
    rows: Vec<*const c_void>,
    offsets: Option<Vec<i32>>,
}

#[derive(Debug)]
struct TmqConf {
    map: HashMap<String, String>,
    auto_commit_cb: Option<(tmq_commit_cb, *mut c_void)>,
}

impl TmqConf {
    fn new() -> Self {
        Self {
            map: HashMap::new(),
            auto_commit_cb: None,
        }
    }
}

#[derive(Debug)]
struct TmqList {
    topics: Vec<String>,
    c_array: Option<Vec<*mut c_char>>,
}

impl Drop for TmqList {
    fn drop(&mut self) {
        self.free_c_array();
    }
}

impl TmqList {
    fn new() -> Self {
        Self {
            topics: Vec::new(),
            c_array: None,
        }
    }

    fn free_c_array(&mut self) {
        if let Some(arr) = self.c_array.take() {
            for ch in arr {
                let _ = unsafe { CString::from_raw(ch) };
            }
        }
    }

    fn set_c_array(&mut self, arr: Vec<*mut c_char>) {
        self.free_c_array();
        self.c_array = Some(arr);
    }
}

struct Tmq {
    consumer: Option<Consumer>,
    auto_commit: bool,
    auto_commit_interval_ms: u64,
    auto_commit_offset: (Option<Offset>, Instant),
    auto_commit_cb: Option<(tmq_commit_cb, *mut c_void)>,
}

impl Tmq {
    fn new(
        consumer: Consumer,
        auto_commit: bool,
        auto_commit_interval_ms: u64,
        auto_commit_cb: Option<(tmq_commit_cb, *mut c_void)>,
    ) -> Self {
        Self {
            consumer: Some(consumer),
            auto_commit,
            auto_commit_interval_ms,
            auto_commit_offset: (None, Instant::now()),
            auto_commit_cb,
        }
    }
}

impl Drop for Tmq {
    fn drop(&mut self) {
        if self.consumer.is_some() {
            let _ = self.consumer.take();
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod cloud_tests;

pub mod offsets;
mod result_set;
