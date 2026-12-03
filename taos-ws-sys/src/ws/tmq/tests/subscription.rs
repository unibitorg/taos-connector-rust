mod cases {
    use super::super::*;

    #[test]
    fn test_tmq_subscribe() {
        unsafe {
            let db = "test_1737357513";
            let topic = "topic_1737357513";

            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    &format!("drop topic if exists {topic}"),
                    &format!("drop database if exists {db}"),
                    &format!("create database {db}"),
                    &format!("use {db}"),
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 1)",
                    &format!("create topic {topic} as select * from t0"),
                ],
            );

            let conf = tmq_conf_new();
            assert!(!conf.is_null());

            let key = c"group.id".as_ptr();
            let value = c"1".as_ptr();
            let res = tmq_conf_set(conf, key, value);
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

            let value = CString::from_str(topic).unwrap();
            let errno = tmq_list_append(list, value.as_ptr());
            assert_eq!(errno, 0);

            let errno = tmq_subscribe(consumer, list);
            assert_eq!(errno, 0);

            tmq_conf_destroy(conf);
            tmq_list_destroy(list);

            let res = tmq_consumer_poll(consumer, 1000);
            let errno = tmq_commit_sync(consumer, res);
            assert_eq!(errno, 0);

            taos_free_result(res);

            let errno = tmq_unsubscribe(consumer);
            assert_eq!(errno, 0);

            let errno = tmq_consumer_close(consumer);
            assert_eq!(errno, 0);

            test_exec_many(
                taos,
                &[format!("drop topic {topic}"), format!("drop database {db}")],
            );

            taos_close(taos);
        }
    }

    #[test]
    fn test_tmq_subscription() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop topic if exists topic_1741260674",
                    "drop database if exists test_1741260674",
                    "create database test_1741260674",
                    "use test_1741260674",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 1)",
                    "insert into t0 values (now+1s, 2)",
                    "insert into t0 values (now+2s, 3)",
                    "insert into t0 values (now+3s, 4)",
                    "create topic topic_1741260674 as database test_1741260674",
                ],
            );

            let conf = tmq_conf_new();
            assert!(!conf.is_null());

            let key = c"group.id".as_ptr();
            let val = c"10".as_ptr();
            let res = tmq_conf_set(conf, key, val);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"auto.offset.reset".as_ptr();
            let val = c"earliest".as_ptr();
            let res = tmq_conf_set(conf, key, val);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let mut errstr = [0; 256];
            let tmq = tmq_consumer_new(conf, errstr.as_mut_ptr(), errstr.len() as _);
            assert!(!tmq.is_null());

            let list = tmq_list_new();
            assert!(!list.is_null());

            let topic = "topic_1741260674";
            let val = CString::from_str(topic).unwrap();
            let errno = tmq_list_append(list, val.as_ptr());
            assert_eq!(errno, 0);

            let errno = tmq_subscribe(tmq, list);
            assert_eq!(errno, 0);

            let mut topics = ptr::null_mut();
            let code = tmq_subscription(tmq, &mut topics);
            assert_eq!(code, 0);
            assert!(!topics.is_null());

            let size = tmq_list_get_size(topics);
            assert_eq!(size, 1);

            let arr = tmq_list_to_c_array(topics);
            assert!(!arr.is_null());

            let slice = std::slice::from_raw_parts(arr, size as usize);
            assert_eq!(CStr::from_ptr(slice[0]), c"topic_1741260674");

            tmq_list_destroy(topics);

            tmq_conf_destroy(conf);
            tmq_list_destroy(list);

            sleep(Duration::from_secs(3));

            let errno = tmq_unsubscribe(tmq);
            assert_eq!(errno, 0);

            let errno = tmq_consumer_close(tmq);
            assert_eq!(errno, 0);

            test_exec_many(
                taos,
                &[
                    "drop topic topic_1741260674",
                    "drop database test_1741260674",
                ],
            );

            taos_close(taos);
        }

        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop topic if exists topic_1765179197",
                    "drop database if exists test_1765179197",
                    "create database test_1765179197",
                    "use test_1765179197",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 1)",
                    "insert into t0 values (now+1s, 2)",
                    "insert into t0 values (now+2s, 3)",
                    "insert into t0 values (now+3s, 4)",
                    "create topic topic_1765179197 as database test_1765179197",
                ],
            );

            let conf = tmq_conf_new();
            assert!(!conf.is_null());

            let key = c"group.id".as_ptr();
            let val = c"10".as_ptr();
            let res = tmq_conf_set(conf, key, val);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"auto.offset.reset".as_ptr();
            let val = c"earliest".as_ptr();
            let res = tmq_conf_set(conf, key, val);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let mut errstr = [0; 256];
            let tmq = tmq_consumer_new(conf, errstr.as_mut_ptr(), errstr.len() as _);
            assert!(!tmq.is_null());

            let list = tmq_list_new();
            assert!(!list.is_null());

            let topic = "topic_1765179197";
            let val = CString::from_str(topic).unwrap();
            let errno = tmq_list_append(list, val.as_ptr());
            assert_eq!(errno, 0);

            let errno = tmq_subscribe(tmq, list);
            assert_eq!(errno, 0);

            let mut topics = ptr::null_mut();
            let code = tmq_subscription(tmq, &mut topics);
            assert_eq!(code, 0);
            assert!(!topics.is_null());

            let size = tmq_list_get_size(topics);
            assert_eq!(size, 1);

            let arr = tmq_list_to_c_array(topics);
            assert!(!arr.is_null());

            let slice = std::slice::from_raw_parts(arr, size as usize);
            assert_eq!(CStr::from_ptr(slice[0]), c"topic_1765179197");

            tmq_list_destroy(topics);

            let mut topics = ptr::null_mut();
            let code = tmq_subscription(tmq, &mut topics);
            assert_eq!(code, 0);
            assert!(!topics.is_null());

            let size = tmq_list_get_size(topics);
            assert_eq!(size, 1);

            let arr = tmq_list_to_c_array(topics);
            assert!(!arr.is_null());

            let slice = std::slice::from_raw_parts(arr, size as usize);
            assert_eq!(CStr::from_ptr(slice[0]), c"topic_1765179197");

            tmq_list_destroy(topics);

            tmq_conf_destroy(conf);
            tmq_list_destroy(list);

            sleep(Duration::from_secs(3));

            let errno = tmq_unsubscribe(tmq);
            assert_eq!(errno, 0);

            let errno = tmq_consumer_close(tmq);
            assert_eq!(errno, 0);

            test_exec_many(
                taos,
                &[
                    "drop topic topic_1765179197",
                    "drop database test_1765179197",
                ],
            );

            taos_close(taos);
        }

        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop topic if exists topic_1742281773",
                    "drop database if exists test_1742281773",
                    "create database test_1742281773",
                    "use test_1742281773",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 1)",
                    "insert into t0 values (now+1s, 2)",
                    "insert into t0 values (now+2s, 3)",
                    "insert into t0 values (now+3s, 4)",
                    "create topic topic_1742281773 as database test_1742281773",
                ],
            );

            let conf = tmq_conf_new();
            assert!(!conf.is_null());

            let key = c"group.id".as_ptr();
            let val = c"10".as_ptr();
            let res = tmq_conf_set(conf, key, val);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"auto.offset.reset".as_ptr();
            let val = c"earliest".as_ptr();
            let res = tmq_conf_set(conf, key, val);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let mut errstr = [0; 256];
            let tmq = tmq_consumer_new(conf, errstr.as_mut_ptr(), errstr.len() as _);
            assert!(!tmq.is_null());

            let list = tmq_list_new();
            assert!(!list.is_null());

            let topic = c"topic_1742281773";
            let errno = tmq_list_append(list, topic.as_ptr());
            assert_eq!(errno, 0);

            let errno = tmq_subscribe(tmq, list);
            assert_eq!(errno, 0);

            let mut topics = tmq_list_new();
            let code = tmq_subscription(tmq, &mut topics);
            assert_eq!(code, 0);
            assert!(!topics.is_null());

            let size = tmq_list_get_size(topics);
            assert_eq!(size, 1);

            let arr = tmq_list_to_c_array(topics);
            assert!(!arr.is_null());

            let slice = std::slice::from_raw_parts(arr, size as usize);
            assert_eq!(CStr::from_ptr(slice[0]), c"topic_1742281773");

            tmq_list_destroy(topics);

            tmq_conf_destroy(conf);
            tmq_list_destroy(list);

            sleep(Duration::from_secs(3));

            let errno = tmq_unsubscribe(tmq);
            assert_eq!(errno, 0);

            let errno = tmq_consumer_close(tmq);
            assert_eq!(errno, 0);

            test_exec_many(
                taos,
                &[
                    "drop topic topic_1742281773",
                    "drop database test_1742281773",
                ],
            );

            taos_close(taos);
        }

        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop topic if exists topic_1765179295",
                    "drop database if exists test_1765179295",
                    "create database test_1765179295",
                    "use test_1765179295",
                    "create table t0 (ts timestamp, c1 int)",
                    "insert into t0 values (now, 1)",
                    "insert into t0 values (now+1s, 2)",
                    "insert into t0 values (now+2s, 3)",
                    "insert into t0 values (now+3s, 4)",
                    "create topic topic_1765179295 as database test_1765179295",
                ],
            );

            let conf = tmq_conf_new();
            assert!(!conf.is_null());

            let key = c"group.id".as_ptr();
            let val = c"10".as_ptr();
            let res = tmq_conf_set(conf, key, val);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"auto.offset.reset".as_ptr();
            let val = c"earliest".as_ptr();
            let res = tmq_conf_set(conf, key, val);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let mut errstr = [0; 256];
            let tmq = tmq_consumer_new(conf, errstr.as_mut_ptr(), errstr.len() as _);
            assert!(!tmq.is_null());

            let list = tmq_list_new();
            assert!(!list.is_null());

            let topic = c"topic_1765179295";
            let errno = tmq_list_append(list, topic.as_ptr());
            assert_eq!(errno, 0);

            let errno = tmq_subscribe(tmq, list);
            assert_eq!(errno, 0);

            let mut topics = tmq_list_new();
            let code = tmq_subscription(tmq, &mut topics);
            assert_eq!(code, 0);
            assert!(!topics.is_null());

            let size = tmq_list_get_size(topics);
            assert_eq!(size, 1);

            let arr = tmq_list_to_c_array(topics);
            assert!(!arr.is_null());

            let slice = std::slice::from_raw_parts(arr, size as usize);
            assert_eq!(CStr::from_ptr(slice[0]), c"topic_1765179295");

            tmq_list_destroy(topics);

            let mut topics = tmq_list_new();
            let code = tmq_subscription(tmq, &mut topics);
            assert_eq!(code, 0);
            assert!(!topics.is_null());

            let size = tmq_list_get_size(topics);
            assert_eq!(size, 1);

            let arr = tmq_list_to_c_array(topics);
            assert!(!arr.is_null());

            let slice = std::slice::from_raw_parts(arr, size as usize);
            assert_eq!(CStr::from_ptr(slice[0]), c"topic_1765179295");

            tmq_list_destroy(topics);

            tmq_conf_destroy(conf);
            tmq_list_destroy(list);

            sleep(Duration::from_secs(3));

            let errno = tmq_unsubscribe(tmq);
            assert_eq!(errno, 0);

            let errno = tmq_consumer_close(tmq);
            assert_eq!(errno, 0);

            test_exec_many(
                taos,
                &[
                    "drop topic topic_1765179295",
                    "drop database test_1765179295",
                ],
            );

            taos_close(taos);
        }
    }

    #[test]
    fn test_show_consumers() {
        unsafe {
            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    "drop topic if exists topic_1744006630",
                    "drop topic if exists topic_1744008820",
                    "drop database if exists test_1744006630",
                    "create database test_1744006630 wal_retention_period 3600",
                    "create topic topic_1744006630 with meta as database test_1744006630",
                    "create topic topic_1744008820 with meta as database test_1744006630",
                    "use test_1744006630",
                    "create table t0(ts timestamp, c1 int)",
                    "insert into t0 values(now, 1)",
                    "insert into t0 values(now+1s, 1)",
                    "insert into t0 values(now+2s, 1)",
                    "insert into t0 values(now+3s, 1)",
                ],
            );

            let conf = tmq_conf_new();
            assert!(!conf.is_null());

            let key = c"group.id".as_ptr();
            let value = c"1".as_ptr();
            let res = tmq_conf_set(conf, key, value);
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

            let topic = c"topic_1744006630";
            let errno = tmq_list_append(list, topic.as_ptr());
            assert_eq!(errno, 0);

            let topic = c"topic_1744008820";
            let errno = tmq_list_append(list, topic.as_ptr());
            assert_eq!(errno, 0);

            let errno = tmq_subscribe(consumer, list);
            assert_eq!(errno, 0);

            tmq_conf_destroy(conf);
            tmq_list_destroy(list);

            loop {
                let res = tmq_consumer_poll(consumer, 1000);
                tracing::debug!("poll res: {res:?}");
                if res.is_null() {
                    break;
                }

                if !res.is_null() {
                    let errno = tmq_commit_sync(consumer, res);
                    assert_eq!(errno, 0);

                    taos_free_result(res);
                }
            }

            let errno = tmq_unsubscribe(consumer);
            assert_eq!(errno, 0);

            let errno = tmq_consumer_close(consumer);
            assert_eq!(errno, 0);

            test_exec_many(
                taos,
                &[
                    "drop topic topic_1744006630",
                    "drop topic topic_1744008820",
                    "drop database test_1744006630",
                ],
            );

            taos_close(taos);
        }
    }
}
