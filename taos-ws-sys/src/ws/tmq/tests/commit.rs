mod cases {
    use super::super::*;

    #[test]
    fn test_tmq_commit_async() {
        unsafe {
            extern "C" fn cb(tmq: *mut tmq_t, code: i32, param: *mut c_void) {
                unsafe {
                    assert!(!tmq.is_null());
                    assert_eq!(code, 0);

                    assert!(!param.is_null());
                    assert_eq!("hello", CStr::from_ptr(param as *const _).to_str().unwrap());
                }
            }

            let db = "test_1741264926";
            let topic = "topic_1741264926";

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

            let param = c"hello";
            tmq_commit_async(consumer, res, cb, param.as_ptr() as _);

            sleep(Duration::from_secs(1));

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
    fn test_tmq_commit_offset_async() {
        unsafe {
            extern "C" fn cb(tmq: *mut tmq_t, code: i32, param: *mut c_void) {
                unsafe {
                    assert!(!tmq.is_null());
                    assert_eq!(code, 0);

                    assert!(!param.is_null());
                    assert_eq!("hello", CStr::from_ptr(param as *const _).to_str().unwrap());
                }
            }

            let db = "test_1741271535";
            let topic = "topic_1741271535";
            let table = "t0";

            let taos = test_connect();
            test_exec_many(
                taos,
                &[
                    &format!("drop topic if exists {topic}"),
                    &format!("drop database if exists {db}"),
                    &format!("create database {db}"),
                    &format!("use {db}"),
                    &format!("create table {table} (ts timestamp, c1 int)"),
                    &format!("insert into {table} values (now, 1)"),
                    &format!("insert into {table} values (now, 2)"),
                    &format!("create topic {topic} as database {db}"),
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

            let topic_name = CString::from_str(topic).unwrap();
            let mut assignment = ptr::null_mut();
            let mut num_of_assignment = 0;

            let errno = tmq_get_topic_assignment(
                consumer,
                topic_name.as_ptr(),
                &mut assignment,
                &mut num_of_assignment,
            );
            assert_eq!(errno, 0);

            let (_, len) = TOPIC_ASSIGNMETN_MAP.remove(&(assignment as usize)).unwrap();
            let assigns = Vec::from_raw_parts(assignment, len, len);

            let mut vg_ids = Vec::new();
            for assign in &assigns {
                vg_ids.push(assign.vgId);
            }

            loop {
                let res = tmq_consumer_poll(consumer, 1000);
                if res.is_null() {
                    break;
                }

                let topic_name = tmq_get_topic_name(res);
                assert!(!topic_name.is_null());
                assert_eq!(
                    CStr::from_ptr(topic_name),
                    CString::new(topic).unwrap().as_c_str()
                );

                let vg_id = tmq_get_vgroup_id(res);
                assert!(vg_ids.contains(&vg_id));

                let mut current_offset = 0;
                for assign in &assigns {
                    if assign.vgId == vg_id {
                        current_offset = assign.currentOffset;
                        println!("current_offset: {current_offset}");
                        break;
                    }
                }

                let param = c"hello";
                tmq_commit_offset_async(
                    consumer,
                    topic_name,
                    vg_id,
                    current_offset,
                    cb,
                    param.as_ptr() as _,
                );

                sleep(Duration::from_secs(1));

                let committed_offset = tmq_committed(consumer, topic_name, vg_id);
                assert_eq!(committed_offset, current_offset);

                taos_free_result(res);
            }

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
    fn test_poll_auto_commit() {
        unsafe {
            extern "C" fn cb(tmq: *mut tmq_t, code: i32, param: *mut c_void) {
                unsafe {
                    println!("call auto commit callback");

                    assert!(!tmq.is_null());
                    assert_eq!(code, 0);

                    assert!(!param.is_null());
                    assert_eq!("hello", CStr::from_ptr(param as *const _).to_str().unwrap());
                }
            }

            let taos = test_connect();
            test_exec_many(
                taos,
                [
                    "drop topic if exists topic_1741333066",
                    "drop database if exists test_1741333066",
                    "create database test_1741333066 wal_retention_period 3600",
                    "use test_1741333066",
                    "create table t0 (ts timestamp, c1 int)",
                    "create topic topic_1741333066 as select * from t0",
                ],
            );

            let num = 9000;
            let ts = 1741336467000i64;
            for i in 0..num {
                test_exec(taos, format!("insert into t0 values ({}, 1)", ts + i));
            }

            test_exec_many(
                taos,
                [
                    "drop database if exists test_1741333142",
                    "create database test_1741333142 wal_retention_period 3600",
                    "use test_1741333142",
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

            let key = c"enable.auto.commit".as_ptr();
            let val = c"true".as_ptr();
            let res = tmq_conf_set(conf, key, val);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"auto.commit.interval.ms".as_ptr();
            let val = c"1".as_ptr();
            let res = tmq_conf_set(conf, key, val);
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let param = c"hello";
            tmq_conf_set_auto_commit_cb(conf, cb, param.as_ptr() as _);

            let mut errstr = [0; 256];
            let tmq = tmq_consumer_new(conf, errstr.as_mut_ptr(), errstr.len() as _);
            assert!(!tmq.is_null());

            let list = tmq_list_new();
            assert!(!list.is_null());

            let value = CString::from_str("topic_1741333066").unwrap();
            let code = tmq_list_append(list, value.as_ptr());
            assert_eq!(code, 0);

            let code = tmq_subscribe(tmq, list);
            assert_eq!(code, 0);

            tmq_conf_destroy(conf);
            tmq_list_destroy(list);

            let topic = CString::from_str("topic_1741333066").unwrap();
            let mut assignment = ptr::null_mut();
            let mut num_of_assignment = 0;

            let code = tmq_get_topic_assignment(
                tmq,
                topic.as_ptr(),
                &mut assignment,
                &mut num_of_assignment,
            );
            assert_eq!(code, 0);

            let (_, len) = TOPIC_ASSIGNMETN_MAP.remove(&(assignment as usize)).unwrap();
            let assigns = Vec::from_raw_parts(assignment, len, len);

            let mut vg_ids = Vec::new();
            for assign in &assigns {
                vg_ids.push(assign.vgId);
            }

            let topic = topic.as_ptr();
            let mut pre_vg_id = None;
            let mut pre_offset = 0;

            loop {
                let res = tmq_consumer_poll(tmq, 1000);
                println!("poll res: {res:?}");
                if res.is_null() {
                    break;
                }

                let vg_id = tmq_get_vgroup_id(res);
                assert!(vg_ids.contains(&vg_id));

                if let Some(pre_vg_id) = pre_vg_id {
                    let offset = tmq_committed(tmq, topic, pre_vg_id);
                    assert!(offset >= pre_offset);
                }

                pre_vg_id = Some(vg_id);
                pre_offset = tmq_get_vgroup_offset(res);

                taos_free_result(res);
            }

            let code = tmq_unsubscribe(tmq);
            assert_eq!(code, 0);

            let code = tmq_consumer_close(tmq);
            assert_eq!(code, 0);

            sleep(Duration::from_secs(3));

            test_exec_many(
                taos,
                [
                    "drop topic topic_1741333066",
                    "drop database test_1741333066",
                ],
            );

            taos_close(taos);
        }
    }
}
