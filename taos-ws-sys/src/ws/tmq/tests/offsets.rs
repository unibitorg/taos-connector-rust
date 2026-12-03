mod cases {
    use super::super::*;

    #[test]
    fn test_tmq_get_topic_assignment() {
        unsafe {
            let db = "test_1737423043";
            let topic = "topic_1737423043";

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
            println!("assignment: {assignment:?}, num_of_assignment: {num_of_assignment}");

            tmq_free_assignment(assignment);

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
    fn test_tmq_offset_seek() {
        unsafe {
            let db = "test_1737440249";
            let topic = "topic_1737440249";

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

            for assign in assigns {
                let offset = tmq_position(consumer, topic_name.as_ptr(), assign.vgId);
                assert!(offset >= 0);

                let errno =
                    tmq_offset_seek(consumer, topic_name.as_ptr(), assign.vgId, assign.begin);
                assert_eq!(errno, 0);
            }

            loop {
                let res = tmq_consumer_poll(consumer, 1000);
                if res.is_null() {
                    break;
                }

                let row = taos_fetch_row(res);
                assert!(!row.is_null());

                let fields = taos_fetch_fields(res);
                assert!(!fields.is_null());

                let num_fields = taos_num_fields(res);
                assert_eq!(num_fields, 2);

                let mut str = vec![0 as c_char; 1024];
                let len = taos_print_row(str.as_mut_ptr(), row, fields, num_fields);
                println!("str: {:?}, len: {}", CStr::from_ptr(str.as_ptr()), len);

                let errno = tmq_commit_sync(consumer, res);
                assert_eq!(errno, 0);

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
    fn test_tmq_commit_offset_sync() {
        unsafe {
            let db = "test_1737444552";
            let topic = "topic_1737444552";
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

                let table_name = tmq_get_table_name(res);
                assert!(!table_name.is_null());
                assert_eq!(
                    CStr::from_ptr(table_name),
                    CString::new(table).unwrap().as_c_str()
                );

                let db_name = tmq_get_db_name(res);
                assert!(!db_name.is_null());
                assert_eq!(
                    CStr::from_ptr(db_name),
                    CString::new(db).unwrap().as_c_str()
                );

                let res_type = tmq_get_res_type(res);
                assert_eq!(res_type, tmq_res_t::TMQ_RES_DATA);

                let topic_name = tmq_get_topic_name(res);
                assert!(!topic_name.is_null());
                assert_eq!(
                    CStr::from_ptr(topic_name),
                    CString::new(topic).unwrap().as_c_str()
                );

                let vg_id = tmq_get_vgroup_id(res);
                assert!(vg_ids.contains(&vg_id));

                let offset = tmq_get_vgroup_offset(res);
                assert_eq!(offset, 0);

                let mut current_offset = 0;
                for assign in &assigns {
                    if assign.vgId == vg_id {
                        current_offset = assign.currentOffset;
                        println!("current_offset: {current_offset}");
                        break;
                    }
                }

                let errno = tmq_commit_offset_sync(consumer, topic_name, vg_id, current_offset);
                assert_eq!(errno, 0);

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
}
