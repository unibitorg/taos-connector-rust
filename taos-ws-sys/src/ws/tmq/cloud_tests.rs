use crate::ws::tmq::offsets::*;
mod cases {
    use super::*;

    use std::ffi::CString;

    use super::super::*;
    use crate::ws::{
        query::{
            taos_fetch_fields, taos_fetch_row, taos_free_result, taos_num_fields, taos_print_row,
        },
        taos_close, taos_connect, test_exec,
    };

    #[test]
    fn test_tmq_poll() {
        let url = std::env::var("TDENGINE_CLOUD_URL");
        if url.is_err() {
            tracing::warn!("TDENGINE_CLOUD_URL is not set, skip test_tmq_poll");
            return;
        }

        let token = std::env::var("TDENGINE_CLOUD_TOKEN");
        if token.is_err() {
            tracing::warn!("TDENGINE_CLOUD_TOKEN is not set, skip test_tmq_poll");
            return;
        }

        let url = url.unwrap().strip_prefix("https://").unwrap().to_string();
        let url = CString::new(url).unwrap();
        let token = CString::new(token.unwrap()).unwrap();

        unsafe {
            let conf = tmq_conf_new();
            assert!(!conf.is_null());

            let group_id = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();

            let key = c"group.id".as_ptr();
            let value = CString::new(group_id.to_string()).unwrap();
            let res = tmq_conf_set(conf, key, value.as_ptr());
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"auto.offset.reset".as_ptr();
            let value = c"earliest".as_ptr();
            let res = tmq_conf_set(conf, key, value);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"td.connect.ip".as_ptr();
            let res = tmq_conf_set(conf, key, url.as_ptr());
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"td.connect.port".as_ptr();
            let value = c"0".as_ptr();
            let res = tmq_conf_set(conf, key, value);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"td.connect.user".as_ptr();
            let value = c"token".as_ptr();
            let res = tmq_conf_set(conf, key, value);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"td.connect.pass".as_ptr();
            let res = tmq_conf_set(conf, key, token.as_ptr());
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let mut errstr = [0; 256];
            let consumer = tmq_consumer_new(conf, errstr.as_mut_ptr(), errstr.len() as _);
            assert!(!consumer.is_null());

            let list = tmq_list_new();
            assert!(!list.is_null());

            let topic = c"rust_tmq_test_topic";
            let code = tmq_list_append(list, topic.as_ptr());
            assert_eq!(code, 0);

            let code = tmq_subscribe(consumer, list);
            assert_eq!(code, 0);

            tmq_conf_destroy(conf);
            tmq_list_destroy(list);

            loop {
                let res = tmq_consumer_poll(consumer, 1000);
                tracing::debug!("poll res: {res:?}");
                if res.is_null() {
                    break;
                }

                if !res.is_null() {
                    let fields = taos_fetch_fields(res);
                    assert!(!fields.is_null());

                    let num_fields = taos_num_fields(res);
                    assert_eq!(num_fields, 2);

                    let mut cnt = 0;

                    loop {
                        let row = taos_fetch_row(res);
                        if row.is_null() {
                            break;
                        }

                        cnt += 1;

                        let mut str = vec![0 as c_char; 1024];
                        let _ = taos_print_row(str.as_mut_ptr(), row, fields, num_fields);
                        tracing::debug!("{:?}", CStr::from_ptr(str.as_ptr()).to_str().unwrap());
                    }

                    assert_eq!(cnt, 100);

                    let code = tmq_commit_sync(consumer, res);
                    assert_eq!(code, 0);

                    taos_free_result(res);
                }
            }

            let code = tmq_unsubscribe(consumer);
            assert_eq!(code, 0);

            let code = tmq_consumer_close(consumer);
            assert_eq!(code, 0);

            let taos = taos_connect(
                url.as_ptr(),
                c"token".as_ptr(),
                token.as_ptr(),
                ptr::null(),
                0,
            );
            assert!(!taos.is_null());

            test_exec(
                taos,
                format!("drop consumer group `{group_id}` on rust_tmq_test_topic"),
            );

            taos_close(taos);
        }
    }
}
