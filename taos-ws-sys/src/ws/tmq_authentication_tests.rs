mod cases {
    use super::super::*;

    #[test]
    fn test_tmq_consumer_new_wss() {
        unsafe {
            let conf = tmq_conf_new();
            assert!(!conf.is_null());

            let key = c"group.id".as_ptr();
            let value = c"10".as_ptr();
            let res = tmq_conf_set(conf, key, value);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"td.connect.ip".as_ptr();
            let value = c"localhost".as_ptr();
            let res = tmq_conf_set(conf, key, value);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"td.connect.port".as_ptr();
            let value = c"6445".as_ptr();
            let res = tmq_conf_set(conf, key, value);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"ws.tls.mode".as_ptr();
            let value = c"1".as_ptr();
            let res = tmq_conf_set(conf, key, value);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let mut errstr = [0; 256];
            let consumer = tmq_consumer_new(conf, errstr.as_mut_ptr(), errstr.len() as _);
            assert!(!consumer.is_null());

            tmq_conf_destroy(conf);
            let code = tmq_consumer_close(consumer);
            assert_eq!(code, 0);
        }
    }

    #[test]
    fn test_tmq_consumer_new_wss_verify_ca() {
        unsafe {
            let ca_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/certs/ca_verify_ca.crt");
            let tls_ca_path = ca_path.to_str().unwrap();

            let cases = [
                include_str!("../../tests/certs/ca_verify_ca.crt"),
                tls_ca_path,
            ];

            for tls_ca in cases {
                let conf = tmq_conf_new();
                assert!(!conf.is_null());

                let key = c"group.id".as_ptr();
                let value = c"10".as_ptr();
                let res = tmq_conf_set(conf, key, value);
                assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

                let key = c"td.connect.ip".as_ptr();
                let value = c"localhost".as_ptr();
                let res = tmq_conf_set(conf, key, value);
                assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

                let key = c"td.connect.port".as_ptr();
                let value = c"6446".as_ptr();
                let res = tmq_conf_set(conf, key, value);
                assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

                let key = c"ws.tls.mode".as_ptr();
                let value = c"2".as_ptr();
                let res = tmq_conf_set(conf, key, value);
                assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

                let key = c"ws.tls.version".as_ptr();
                let value = c"TLSv1.3".as_ptr();
                let res = tmq_conf_set(conf, key, value);
                assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

                let key = c"ws.tls.ca".as_ptr();
                let value = CString::new(tls_ca).unwrap();
                let res = tmq_conf_set(conf, key, value.as_ptr());
                assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

                let mut errstr = [0; 256];
                let consumer = tmq_consumer_new(conf, errstr.as_mut_ptr(), errstr.len() as _);
                assert!(!consumer.is_null());

                tmq_conf_destroy(conf);
                let code = tmq_consumer_close(consumer);
                assert_eq!(code, 0);
            }
        }
    }

    #[test]
    fn test_tmq_consumer_new_wss_verify_identity() {
        unsafe {
            let ca_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/certs/ca_verify_identity.crt");
            let tls_ca_path = ca_path.to_str().unwrap();

            let cases = [
                include_str!("../../tests/certs/ca_verify_identity.crt"),
                tls_ca_path,
            ];

            for tls_ca in cases {
                let conf = tmq_conf_new();
                assert!(!conf.is_null());

                let key = c"group.id".as_ptr();
                let value = c"10".as_ptr();
                let res = tmq_conf_set(conf, key, value);
                assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

                let key = c"td.connect.ip".as_ptr();
                let value = c"localhost".as_ptr();
                let res = tmq_conf_set(conf, key, value);
                assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

                let key = c"td.connect.port".as_ptr();
                let value = c"6445".as_ptr();
                let res = tmq_conf_set(conf, key, value);
                assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

                let key = c"ws.tls.mode".as_ptr();
                let value = c"3".as_ptr();
                let res = tmq_conf_set(conf, key, value);
                assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

                let key = c"ws.tls.version".as_ptr();
                let value = c"TLSv1.3".as_ptr();
                let res = tmq_conf_set(conf, key, value);
                assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

                let key = c"ws.tls.ca".as_ptr();
                let value = CString::new(tls_ca).unwrap();
                let res = tmq_conf_set(conf, key, value.as_ptr());
                assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

                let mut errstr = [0; 256];
                let consumer = tmq_consumer_new(conf, errstr.as_mut_ptr(), errstr.len() as _);
                assert!(!consumer.is_null());

                tmq_conf_destroy(conf);
                let code = tmq_consumer_close(consumer);
                assert_eq!(code, 0);
            }
        }
    }

    #[cfg(feature = "test-enterprise")]
    #[test]
    fn test_tmq_connect_with_token() {
        use crate::ws::query;

        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop token if exists token_1772709156",
                    "drop topic if exists topic_1772709156",
                    "drop database if exists test_1772709156",
                    "create database test_1772709156",
                    "create topic topic_1772709156 as database test_1772709156",
                    "use test_1772709156",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (1726803356466, 1)",
                    "insert into t0 values (1726803357466, 2)",
                    "insert into t0 values (1726803358466, 3)",
                    "insert into t0 values (1726803359466, 4)",
                ],
            );

            let sql = CString::new(format!(
                "create token token_1772709156 from user {}",
                test_username()
            ))
            .unwrap();
            let res = query::taos_query(taos, sql.as_ptr());
            assert!(!res.is_null());

            let row = taos_fetch_row(res);
            assert!(!row.is_null());

            let fields = taos_fetch_fields(res);
            assert!(!fields.is_null());

            let num_fields = taos_num_fields(res);
            assert_eq!(num_fields, 1);

            let mut str = vec![0 as c_char; 1024];
            let _ = taos_print_row(str.as_mut_ptr(), row, fields, num_fields);
            let token = CStr::from_ptr(str.as_ptr()).to_str().unwrap();

            taos_free_result(res);

            let conf = tmq_conf_new();
            assert!(!conf.is_null());

            let key = c"group.id".as_ptr();
            let value = c"1005".as_ptr();
            let res = tmq_conf_set(conf, key, value);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"td.connect.user".as_ptr();
            let value = c"invalid_user".as_ptr();
            let res = tmq_conf_set(conf, key, value);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"td.connect.pass".as_ptr();
            let value = c"invalid_pass".as_ptr();
            let res = tmq_conf_set(conf, key, value);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"td.connect.token".as_ptr();
            let value = CString::new(token).unwrap();
            let res = tmq_conf_set(conf, key, value.as_ptr());
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"auto.offset.reset".as_ptr();
            let value = c"earliest".as_ptr();
            let res = tmq_conf_set(conf, key, value);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let mut errstr = [0; 256];
            let consumer = tmq_consumer_new(conf, errstr.as_mut_ptr(), errstr.len() as _);
            assert!(!consumer.is_null());

            let list = tmq_list_new();
            assert!(!list.is_null());

            let topic = CString::new("topic_1772709156").unwrap();
            let code = tmq_list_append(list, topic.as_ptr());
            assert_eq!(code, 0);

            let code = tmq_subscribe(consumer, list);
            assert_eq!(code, 0);

            tmq_conf_destroy(conf);
            tmq_list_destroy(list);

            let mut cnt = 0;

            loop {
                let res = tmq_consumer_poll(consumer, 1000);
                if res.is_null() {
                    break;
                }

                let fields = taos_fetch_fields(res);
                assert!(!fields.is_null());

                let num_fields = taos_num_fields(res);
                assert_eq!(num_fields, 2);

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

                taos_free_result(res);
            }

            assert_eq!(cnt, 4);

            let code = tmq_unsubscribe(consumer);
            assert_eq!(code, 0);
            let code = tmq_consumer_close(consumer);
            assert_eq!(code, 0);

            std::thread::sleep(std::time::Duration::from_secs(3));

            test_exec_many(
                taos,
                &[
                    "drop token if exists token_1772709156",
                    "drop topic if exists topic_1772709156",
                    "drop database if exists test_1772709156",
                ],
            );
            taos_close(taos);
        }
    }

    #[cfg(feature = "test-enterprise")]
    #[test]
    fn test_tmq_connect_with_invalid_token() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop topic if exists topic_1772704812",
                    "drop database if exists test_1772704812",
                    "create database test_1772704812",
                    "create topic topic_1772704812 as database test_1772704812",
                ],
            );

            let conf = tmq_conf_new();
            assert!(!conf.is_null());

            let key = c"group.id".as_ptr();
            let value = c"10".as_ptr();
            let res = tmq_conf_set(conf, key, value);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"td.connect.user".as_ptr();
            let value = c"invalid_user".as_ptr();
            let res = tmq_conf_set(conf, key, value);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"td.connect.pass".as_ptr();
            let value = c"invalid_pass".as_ptr();
            let res = tmq_conf_set(conf, key, value);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"td.connect.token".as_ptr();
            let value = c"invalid_token".as_ptr();
            let res = tmq_conf_set(conf, key, value);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let mut errstr = [0; 256];
            let consumer = tmq_consumer_new(conf, errstr.as_mut_ptr(), errstr.len() as _);
            assert!(!consumer.is_null());

            let list = tmq_list_new();
            assert!(!list.is_null());

            let topic = CString::new("topic_1772704812").unwrap();
            let code = tmq_list_append(list, topic.as_ptr());
            assert_eq!(code, 0);

            let code = tmq_subscribe(consumer, list);
            assert_ne!(code, 0);

            let errstr = tmq_err2str(code);
            let errstr = CStr::from_ptr(errstr).to_str().unwrap();
            assert!(errstr.contains("Invalid token"));

            tmq_conf_destroy(conf);
            tmq_list_destroy(list);

            let code = tmq_consumer_close(consumer);
            assert_eq!(code, 0);

            test_exec_many(
                taos,
                &[
                    "drop topic if exists topic_1772704812",
                    "drop database if exists test_1772704812",
                ],
            );
            taos_close(taos);
        }
    }
}
