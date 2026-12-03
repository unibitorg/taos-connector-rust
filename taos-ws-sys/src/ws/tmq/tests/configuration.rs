mod cases {
    use super::super::*;

    #[test]
    fn test_tmq_conf() {
        unsafe {
            let conf = tmq_conf_new();
            assert!(!conf.is_null());

            let key = c"td.connect.ip";
            let val = c"localhost";
            let res = tmq_conf_set(conf, key.as_ptr(), val.as_ptr());
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"td.connect.user";
            let val = CString::new(test_username()).unwrap();
            let res = tmq_conf_set(conf, key.as_ptr(), val.as_ptr());
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"td.connect.pass";
            let val = CString::new(test_password()).unwrap();
            let res = tmq_conf_set(conf, key.as_ptr(), val.as_ptr());
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"group.id";
            let val = c"1";
            let res = tmq_conf_set(conf, key.as_ptr(), val.as_ptr());
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"client.id";
            let val = c"1";
            let res = tmq_conf_set(conf, key.as_ptr(), val.as_ptr());
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"enable.auto.commit";
            let val = c"true";
            let res = tmq_conf_set(conf, key.as_ptr(), val.as_ptr());
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"msg.with.table.name";
            let val = c"true";
            let res = tmq_conf_set(conf, key.as_ptr(), val.as_ptr());
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"enable.replay";
            let val = c"true";
            let res = tmq_conf_set(conf, key.as_ptr(), val.as_ptr());
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"td.connect.port";
            let val = c"6041";
            let res = tmq_conf_set(conf, key.as_ptr(), val.as_ptr());
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"auto.commit.interval.ms";
            let val = c"5000";
            let res = tmq_conf_set(conf, key.as_ptr(), val.as_ptr());
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"session.timeout.ms";
            let val = c"10000";
            let res = tmq_conf_set(conf, key.as_ptr(), val.as_ptr());
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"max.poll.interval.ms";
            let val = c"10000";
            let res = tmq_conf_set(conf, key.as_ptr(), val.as_ptr());
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let key = c"auto.offset.reset";
            let val = c"earliest";
            let res = tmq_conf_set(conf, key.as_ptr(), val.as_ptr());
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let mut errstr = [0; 256];
            let tmq = tmq_consumer_new(conf, errstr.as_mut_ptr(), errstr.len() as _);
            assert!(!tmq.is_null());

            tmq_consumer_close(tmq);
            tmq_conf_destroy(conf);
        }

        unsafe {
            let conf = tmq_conf_new();
            assert!(!conf.is_null());

            let key = c"group.id";
            let val = c"10";
            let res = tmq_conf_set(conf, key.as_ptr(), val.as_ptr());
            assert_eq!(res, tmq_conf_res_t::TMQ_CONF_OK);

            let mut errstr = [0; 256];
            let tmq = tmq_consumer_new(conf, errstr.as_mut_ptr(), errstr.len() as _);
            assert!(!tmq.is_null());

            tmq_consumer_close(tmq);
            tmq_conf_destroy(conf);
        }
    }

    #[test]
    fn test_build_consumer_dsn_passes_adapter_ha_conf_override() {
        let mut conf = TmqConf::new();
        conf.map
            .insert("td.connect.ip".to_string(), "localhost".to_string());
        conf.map
            .insert("td.connect.port".to_string(), "6041".to_string());
        conf.map
            .insert("ws.adapter.ha".to_string(), "true".to_string());

        let dsn = build_consumer_dsn(&conf).unwrap();

        assert_eq!(
            dsn.params.get("adapter_ha").map(String::as_str),
            Some("true")
        );
    }

    #[test]
    fn test_tmq_list() {
        unsafe {
            let list = tmq_list_new();
            assert!(!list.is_null());

            let val = c"topic".as_ptr();
            let res = tmq_list_append(list, val);
            assert_eq!(res, 0);

            let size = tmq_list_get_size(list);
            assert_eq!(size, 1);

            let arr = tmq_list_to_c_array(list);
            assert!(!arr.is_null());

            let arr = tmq_list_to_c_array(list);
            assert!(!arr.is_null());

            tmq_list_destroy(list);
        }
    }

    #[test]
    fn test_tmq_err2str() {
        unsafe {
            let errstr = tmq_err2str(0);
            assert_eq!(CStr::from_ptr(errstr).to_str().unwrap(), "success");
        }

        unsafe {
            let errstr = tmq_err2str(-1);
            assert_eq!(CStr::from_ptr(errstr).to_str().unwrap(), "fail");
        }

        unsafe {
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "invalid para"));
            let errstr = tmq_err2str(format_errno(Code::INVALID_PARA.into()));
            assert_eq!(CStr::from_ptr(errstr).to_str().unwrap(), "invalid para");
        }

        unsafe {
            set_err_and_get_code(TaosError::new(Code::INVALID_PARA, "invalid para"));
            let errstr = tmq_err2str(format_errno(Code::COLUMN_EXISTS.into()));
            assert_eq!(CStr::from_ptr(errstr).to_str().unwrap(), "");
        }
    }
}
