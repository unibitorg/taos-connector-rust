use super::*;

#[no_mangle]
pub unsafe extern "C" fn tmq_commit_sync(tmq: *mut tmq_t, msg: *const TAOS_RES) -> i32 {
    debug!("tmq_commit_sync start, tmq: {tmq:?}, msg: {msg:?}");

    if tmq.is_null() {
        error!("tmq_commit_sync failed, err: tmq is null");
        return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "tmq is null"));
    }

    match commit_sync(tmq, msg) {
        Ok(_) => {
            debug!("tmq_commit_sync succ");
            0
        }
        Err(err) => {
            error!("tmq_commit_sync failed, err: {err:?}");
            set_err_and_get_code(err)
        }
    }
}

unsafe fn commit_sync(tmq: *mut tmq_t, res: *const TAOS_RES) -> TaosResult<()> {
    let offset = (res as *const TaosMaybeError<ResultSet>)
        .as_ref()
        .and_then(|rs| rs.deref())
        .map(ResultSetOperations::tmq_get_offset);

    debug!("commit_sync, offset: {offset:?}");

    let tmq = match (tmq as *mut TaosMaybeError<Tmq>)
        .as_mut()
        .and_then(|tmq| tmq.deref_mut())
    {
        Some(tmq) => tmq,
        None => return Err(TaosError::new(Code::INVALID_PARA, "tmq is null")),
    };

    if tmq.consumer.is_none() {
        return Err(TaosError::new(Code::FAILED, "consumer is none"));
    }

    let consumer = tmq.consumer.as_mut().unwrap();

    match offset {
        Some(offset) => match consumer.commit(offset) {
            Ok(_) => Ok(()),
            Err(err) => Err(TaosError::new(err.code(), &err.message())),
        },
        None => match consumer.commit_all() {
            Ok(_) => Ok(()),
            Err(err) => Err(TaosError::new(err.code(), &err.message())),
        },
    }
}

#[no_mangle]
pub unsafe extern "C" fn tmq_commit_async(
    tmq: *mut tmq_t,
    msg: *const TAOS_RES,
    cb: tmq_commit_cb,
    param: *mut c_void,
) {
    debug!("tmq_commit_async start, tmq: {tmq:?}, msg: {msg:?}, cb: {cb:?}, param: {param:?}");

    if tmq.is_null() {
        error!("tmq_commit_async failed, err: tmq is null");
        set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "tmq is null"));
        return;
    }

    let tmq = SafePtr(tmq);
    let res = SafePtr(msg);
    let param = SafePtr(param);

    global_tokio_runtime().spawn(
        async move {
            let tmq = tmq;
            let res = res;
            let param = param;

            let offset = (res.0 as *const TaosMaybeError<ResultSet>)
                .as_ref()
                .and_then(|rs| rs.deref())
                .map(ResultSetOperations::tmq_get_offset);

            debug!("tmq_commit_async, offset: {offset:?}");

            let maybe_err = (tmq.0 as *mut TaosMaybeError<Tmq>).as_mut().unwrap();

            let tmq1 = match maybe_err.deref_mut() {
                Some(tmq) => tmq,
                None => {
                    error!("tmq_commit_async failed, err: tmq is invalid");
                    maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "tmq is invalid")));
                    let code = format_errno(Code::INVALID_PARA.into());
                    cb(tmq.0, code, param.0);
                    return;
                }
            };

            let consumer = match &mut tmq1.consumer {
                Some(consumer) => consumer,
                None => {
                    error!("tmq_commit_async failed, err: consumer is none");
                    maybe_err.with_err(Some(TaosError::new(Code::FAILED, "consumer is none")));
                    let code = format_errno(Code::FAILED.into());
                    cb(tmq.0, code, param.0);
                    return;
                }
            };

            match offset {
                Some(offset) => {
                    match taos_query::tmq::AsAsyncConsumer::commit(consumer, offset).await {
                        Ok(_) => {
                            debug!("tmq_commit_async commit callback");
                            cb(tmq.0, 0, param.0);
                        }
                        Err(err) => {
                            error!("tmq_commit_async commit failed, err: {err:?}");
                            let code = format_errno(err.code().into());
                            cb(tmq.0, code, param.0);
                        }
                    }
                }
                None => match taos_query::tmq::AsAsyncConsumer::commit_all(consumer).await {
                    Ok(_) => {
                        debug!("tmq_commit_async commit all callback, commit all succ");
                        cb(tmq.0, 0, param.0);
                    }
                    Err(err) => {
                        error!("tmq_commit_async commit all failed, err: {err:?}");
                        let code = format_errno(err.code().into());
                        cb(tmq.0, code, param.0);
                    }
                },
            }
        }
        .in_current_span(),
    );

    debug!("tmq_commit_async succ");
}

#[no_mangle]
#[allow(non_snake_case)]
pub unsafe extern "C" fn tmq_commit_offset_sync(
    tmq: *mut tmq_t,
    pTopicName: *const c_char,
    vgId: i32,
    offset: i64,
) -> i32 {
    debug!("tmq_commit_offset_sync start, tmq: {tmq:?}, p_topic_name: {pTopicName:?}, vg_id: {vgId}, offset: {offset}");

    let may_err = match (tmq as *mut TaosMaybeError<Tmq>).as_mut() {
        Some(may_err) => may_err,
        None => {
            error!("tmq_commit_offset_sync failed, err: tmq is null");
            return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "tmq is null"));
        }
    };

    let tmq = match may_err.deref_mut() {
        Some(tmq) => tmq,
        None => {
            error!("tmq_commit_offset_sync failed, err: tmq is invalid");
            return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "tmq is invalid"));
        }
    };

    let consumer = match &mut tmq.consumer {
        Some(consumer) => consumer,
        None => {
            error!("tmq_commit_offset_sync failed, err: consumer is none");
            return set_err_and_get_code(TaosError::new(Code::FAILED, "consumer is none"));
        }
    };

    let topic_name = match CStr::from_ptr(pTopicName).to_str() {
        Ok(name) => name,
        Err(_) => {
            error!("tmq_commit_offset_sync failed, err: topic name is invalid");
            return set_err_and_get_code(TaosError::new(
                Code::INVALID_PARA,
                "topic name is invalid",
            ));
        }
    };

    match consumer.commit_offset(topic_name, vgId, offset) {
        Ok(_) => {
            debug!("tmq_commit_offset_sync succ");
            0
        }
        Err(err) => {
            error!("tmq_commit_offset_sync failed, err: {err:?}");
            may_err.with_err(Some(TaosError::new(err.code(), &err.to_string())));
            set_err_and_get_code(TaosError::new(err.code(), &err.message()))
        }
    }
}

#[no_mangle]
#[allow(non_snake_case)]
pub unsafe extern "C" fn tmq_commit_offset_async(
    tmq: *mut tmq_t,
    pTopicName: *const c_char,
    vgId: i32,
    offset: i64,
    cb: tmq_commit_cb,
    param: *mut c_void,
) {
    debug!(
        "tmq_commit_offset_async start, tmq: {tmq:?}, p_topic_name: {pTopicName:?}, vg_id: {vgId}, offset: {offset}, cb: {cb:?}, param: {param:?}"
    );

    if tmq.is_null() {
        error!("tmq_commit_offset_async failed, err: tmq is null");
        return;
    }

    if pTopicName.is_null() {
        error!("tmq_commit_offset_async failed, err: p_topic_name is null");
        return;
    }

    let tmq = SafePtr(tmq);
    let p_topic_name = SafePtr(pTopicName);
    let param = SafePtr(param);

    global_tokio_runtime().spawn(
        async move {
            let tmq = tmq;
            let p_topic_name = p_topic_name;
            let param = param;

            let maybe_err = (tmq.0 as *mut TaosMaybeError<Tmq>).as_mut().unwrap();

            let tmq1 = match maybe_err.deref_mut() {
                Some(tmq) => tmq,
                None => {
                    error!("tmq_commit_offset_async failed, err: tmq is invalid");
                    maybe_err.with_err(Some(TaosError::new(Code::INVALID_PARA, "tmq is invalid")));
                    let code = format_errno(Code::INVALID_PARA.into());
                    cb(tmq.0, code, param.0);
                    return;
                }
            };

            let consumer = match &mut tmq1.consumer {
                Some(consumer) => consumer,
                None => {
                    error!("tmq_commit_offset_async failed, err: consumer is none");
                    maybe_err.with_err(Some(TaosError::new(Code::FAILED, "consumer is none")));
                    let code = format_errno(Code::FAILED.into());
                    cb(tmq.0, code, param.0);
                    return;
                }
            };

            let topic = match CStr::from_ptr(p_topic_name.0).to_str() {
                Ok(topic) => topic,
                Err(_) => {
                    error!("tmq_commit_offset_async failed, err: p_topic_name is invalid utf-8");
                    maybe_err.with_err(Some(TaosError::new(
                        Code::INVALID_PARA,
                        "pTopicName is invalid utf-8",
                    )));
                    let code = format_errno(Code::INVALID_PARA.into());
                    cb(tmq.0, code, param.0);
                    return;
                }
            };

            match taos_query::tmq::AsAsyncConsumer::commit_offset(consumer, topic, vgId, offset)
                .await
            {
                Ok(_) => {
                    debug!("tmq_commit_offset_async callback");
                    cb(tmq.0, 0, param.0);
                }
                Err(err) => {
                    error!("tmq_commit_offset_async failed, err: {err:?}");
                    maybe_err.with_err(Some(TaosError::new(err.code(), &err.to_string())));
                    let code = format_errno(err.code().into());
                    cb(tmq.0, code, param.0);
                }
            }
        }
        .in_current_span(),
    );

    debug!("tmq_commit_offset_async succ");
}

pub(super) static TOPIC_ASSIGNMETN_MAP: Lazy<DashMap<usize, usize>> = Lazy::new(DashMap::new);

#[no_mangle]
#[allow(non_snake_case)]
pub unsafe extern "C" fn tmq_get_topic_assignment(
    tmq: *mut tmq_t,
    pTopicName: *const c_char,
    assignment: *mut *mut tmq_topic_assignment,
    numOfAssignment: *mut i32,
) -> i32 {
    debug!("tmq_get_topic_assignment start, tmq: {tmq:?}, p_topic_name: {pTopicName:?}, assignment: {assignment:?}, num_of_assignment: {numOfAssignment:?}");

    match (tmq as *mut TaosMaybeError<Tmq>)
        .as_mut()
        .and_then(|tmq| tmq.deref_mut())
    {
        Some(tmq) => match &mut tmq.consumer {
            Some(consumer) => match consumer.assignments() {
                Some(assigns) => {
                    if assigns.is_empty() {
                        *assignment = ptr::null_mut();
                        *numOfAssignment = 0;
                    } else {
                        let (_, assigns) = assigns.first().unwrap().clone();
                        let len = assigns.len();
                        debug!("tmq_get_topic_assignment, assigns: {assigns:?}, len: {len}");
                        *numOfAssignment = len as _;
                        *assignment = Box::into_raw(assigns.into_boxed_slice()) as _;
                        TOPIC_ASSIGNMETN_MAP.insert(*assignment as usize, len);
                    }
                    debug!("tmq_get_topic_assignment succ",);
                    0
                }
                None => {
                    *assignment = ptr::null_mut();
                    *numOfAssignment = 0;
                    debug!("tmq_get_topic_assignment succ, no assignment");
                    0
                }
            },
            None => {
                error!("tmq_get_topic_assignment failed, err: consumer is none");
                set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "consumer is none"))
            }
        },
        None => {
            error!("tmq_get_topic_assignment failed, err: tmq is null");
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "tmq is null"))
        }
    }
}

#[no_mangle]
#[allow(non_snake_case)]
pub unsafe extern "C" fn tmq_free_assignment(pAssignment: *mut tmq_topic_assignment) {
    debug!("tmq_free_assignment start, p_assignment: {pAssignment:?}");
    if pAssignment.is_null() {
        error!("tmq_free_assignment failed, p_assignment is null");
        return;
    }

    if let Some((_, len)) = TOPIC_ASSIGNMETN_MAP.remove(&(pAssignment as usize)) {
        let assigns = Vec::from_raw_parts(pAssignment, len, len);
        debug!("tmq_free_assignment succ, assigns: {assigns:?}, len: {len}");
    } else {
        error!("tmq_free_assignment failed, err: p_assignment is invalid");
    }
}

#[no_mangle]
#[allow(non_snake_case)]
pub unsafe extern "C" fn tmq_offset_seek(
    tmq: *mut tmq_t,
    pTopicName: *const c_char,
    vgId: i32,
    offset: i64,
) -> i32 {
    debug!(
        "tmq_offset_seek start, tmq: {:?}, p_topic_name: {:?}, vg_id: {}, offset: {}",
        tmq,
        CStr::from_ptr(pTopicName),
        vgId,
        offset
    );

    let may_err = match (tmq as *mut TaosMaybeError<Tmq>).as_mut() {
        Some(may_err) => may_err,
        None => {
            error!("tmq_offset_seek failed, err: tmq is null");
            return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "tmq is null"));
        }
    };

    let tmq = match may_err.deref_mut() {
        Some(tmq) => tmq,
        None => {
            error!("tmq_offset_seek failed, err: tmq is invalid");
            return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "tmq is invalid"));
        }
    };

    let consumer = match &mut tmq.consumer {
        Some(consumer) => consumer,
        None => {
            error!("tmq_offset_seek failed, err: consumer is none");
            return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "consumer is none"));
        }
    };

    let topic_name = match CStr::from_ptr(pTopicName).to_str() {
        Ok(name) => name,
        Err(_) => {
            error!("tmq_offset_seek failed, err: topic name is invalid");
            return set_err_and_get_code(TaosError::new(
                Code::INVALID_PARA,
                "topic name is invalid",
            ));
        }
    };

    match consumer.offset_seek(topic_name, vgId, offset) {
        Ok(_) => {
            debug!("tmq_offset_seek succ");
            0
        }
        Err(err) => {
            error!("tmq_offset_seek failed, err: {err:?}");
            may_err.with_err(Some(TaosError::new(err.code(), &err.to_string())));
            set_err_and_get_code(TaosError::new(err.code(), &err.message()))
        }
    }
}

#[no_mangle]
#[allow(non_snake_case)]
pub unsafe extern "C" fn tmq_position(
    tmq: *mut tmq_t,
    pTopicName: *const c_char,
    vgId: i32,
) -> i64 {
    debug!(
        "tmq_position start, tmq: {:?}, p_topic_name: {:?}, vg_id: {}",
        tmq,
        CStr::from_ptr(pTopicName),
        vgId
    );

    let may_err = match (tmq as *mut TaosMaybeError<Tmq>).as_mut() {
        Some(may_err) => may_err,
        None => {
            error!("tmq_position failed, err: tmq is null");
            return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "tmq is null")) as _;
        }
    };

    let tmq = match may_err.deref_mut() {
        Some(tmq) => tmq,
        None => {
            error!("tmq_position failed, err: tmq is invalid");
            return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "tmq is invalid")) as _;
        }
    };

    let consumer = match &mut tmq.consumer {
        Some(consumer) => consumer,
        None => {
            error!("tmq_position failed, err: consumer is none");
            return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "consumer is none"))
                as _;
        }
    };

    let topic_name = match CStr::from_ptr(pTopicName).to_str() {
        Ok(name) => name,
        Err(_) => {
            error!("tmq_position failed, err: topic name is invalid");
            return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "topic name is invalid"))
                as _;
        }
    };

    match consumer.position(topic_name, vgId) {
        Ok(offset) => {
            debug!("tmq_position succ, offset: {offset}");
            offset
        }
        Err(err) => {
            error!("tmq_position failed, err: {err:?}");
            may_err.with_err(Some(TaosError::new(err.code(), &err.to_string())));
            set_err_and_get_code(TaosError::new(err.code(), &err.message())) as _
        }
    }
}

#[no_mangle]
#[allow(non_snake_case)]
pub unsafe extern "C" fn tmq_committed(
    tmq: *mut tmq_t,
    pTopicName: *const c_char,
    vgId: i32,
) -> i64 {
    debug!(
        "tmq_committed start, tmq: {:?}, p_topic_name: {:?}, vg_id: {}",
        tmq,
        CStr::from_ptr(pTopicName),
        vgId
    );

    let may_err = match (tmq as *mut TaosMaybeError<Tmq>).as_mut() {
        Some(may_err) => may_err,
        None => {
            error!("tmq_committed failed, err: tmq is null");
            return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "tmq is null")) as _;
        }
    };

    let tmq = match may_err.deref_mut() {
        Some(tmq) => tmq,
        None => {
            error!("tmq_committed failed, err: tmq is invalid");
            return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "tmq is invalid")) as _;
        }
    };

    let consumer = match &mut tmq.consumer {
        Some(consumer) => consumer,
        None => {
            error!("tmq_committed failed, err: consumer is none");
            return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "consumer is none"))
                as _;
        }
    };

    let topic_name = match CStr::from_ptr(pTopicName).to_str() {
        Ok(name) => name,
        Err(_) => {
            error!("tmq_committed failed, err: topic name is invalid");
            return set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "topic name is invalid"))
                as _;
        }
    };

    match consumer.committed(topic_name, vgId) {
        Ok(offset) => {
            debug!("tmq_committed succ, offset: {offset}");
            offset
        }
        Err(err) => {
            error!("tmq_committed failed, err: {err:?}");
            may_err.with_err(Some(TaosError::new(err.code(), &err.to_string())));
            set_err_and_get_code(TaosError::new(err.code(), &err.message())) as _
        }
    }
}
