use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use taos_query::tmq::Timeout;
use tokio::sync::{mpsc, oneshot, watch, Mutex, RwLock};

use super::{Consumer, TaosBuilder, TmqBuilder, WsTmqAgent, WsTmqSender};
use crate::consumer::messages::{TmqInit, TmqRecvData, WsMessage};
use crate::consumer::{Data, Meta};

fn tmq_conf(enable_batch_meta: Option<&str>) -> TmqInit {
    TmqInit {
        group_id: "test_group".to_string(),
        snapshot_enable: "false".to_string(),
        with_table_name: "false".to_string(),
        auto_commit: "true".to_string(),
        enable_batch_meta: enable_batch_meta.map(str::to_string),
        ..Default::default()
    }
}

fn build_mock_consumer(
    builder: TaosBuilder,
    tmq_conf: TmqInit,
    scripted_responses: Vec<taos_query::RawResult<TmqRecvData>>,
) -> Consumer {
    let (sender, receiver) = flume::unbounded::<WsMessage>();
    let queries: WsTmqAgent = Arc::new(dashmap::DashMap::new());
    let tmq_sender = WsTmqSender {
        req_id: Arc::new(AtomicU64::new(1)),
        sender,
        queries: queries.clone(),
    };

    let scripted_responses = Arc::new(Mutex::new(VecDeque::from(scripted_responses)));
    tokio::spawn({
        let scripted_responses = scripted_responses.clone();
        async move {
            while let Ok(message) = receiver.recv_async().await {
                let req_id = message.req_id();
                let response = {
                    let mut scripted_responses = scripted_responses.lock().await;
                    scripted_responses.pop_front().unwrap_or_else(|| {
                        Ok(TmqRecvData::Subscribe {
                            list_instances: None,
                        })
                    })
                };
                if let Some((_, tx)) = queries.remove(&req_id) {
                    let _ = tx.send(response).await;
                }
            }
        }
    });

    let (close_signal, _) = watch::channel(false);
    let (cache_sender, cache_reader) = mpsc::channel(1);
    let auto_commit = tmq_conf.auto_commit == "true";

    Consumer {
        conn: builder.build_conn_request(),
        builder,
        conn_id: 1,
        tmq_conf,
        sender: tmq_sender,
        close_signal,
        timeout: Timeout::Duration(Duration::from_secs(1)),
        topics: Arc::new(RwLock::new(Vec::new())),
        support_fetch_raw: Arc::new(AtomicBool::new(false)),
        auto_commit,
        auto_commit_interval_ms: None,
        auto_commit_offset: (None, Instant::now()),
        message_id: AtomicU64::new(0),
        cache_sender,
        cache_reader: Mutex::new(cache_reader),
        last_poll_time: AtomicU64::new(0),
        tz: None,
    }
}

mod authentication;
mod commit;
mod configuration;
mod metadata;
mod polling;
mod reporting;
mod subscription;
