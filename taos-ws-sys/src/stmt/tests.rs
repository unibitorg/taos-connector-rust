use std::ffi::CString;

use super::*;

#[test]
fn stmt_common() {
    use crate::*;
    init_env();
    unsafe {
        let taos = ws_connect_with_dsn(b"ws://localhost:6041\0" as *const u8 as _);
        if taos.is_null() {
            let code = ws_errno(taos);
            assert!(code != 0);
            let str = ws_errstr(taos);
            dbg!(CStr::from_ptr(str));
        }
        assert!(!taos.is_null());

        macro_rules! query {
            ($sql:expr) => {
                let sql = $sql as *const u8 as _;
                let rs = ws_query(taos, sql);
                let code = ws_errno(rs);
                assert!(code == 0, "{:?}", CStr::from_ptr(ws_errstr(rs)));
                ws_free_result(rs);
            };
        }

        query!(b"drop database if exists ws_stmt_i\0");
        query!(b"create database ws_stmt_i keep 36500\0");
        query!(b"create table ws_stmt_i.s1 (ts timestamp, v int, b binary(100))\0");

        let stmt = ws_stmt_init(taos);

        let sql = "insert into ? values(?, ?, ?)";
        let code = ws_stmt_prepare(stmt, sql.as_ptr() as _, sql.len() as _);
        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
            panic!()
        }

        let code = ws_stmt_set_tbname(stmt, b"ws_stmt_i.`s1`\0".as_ptr() as _);

        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
            panic!()
        }
        let params = vec![
            TaosMultiBind::from_raw_timestamps(vec![false, false], &[0, 1]),
            TaosMultiBind::from_primitives(vec![false, false], &[2, 3]),
            TaosMultiBind::from_binary_vec(&[None, Some("涛思数据")]),
        ];
        let code = ws_stmt_bind_param_batch(stmt, params.as_ptr(), params.len() as _);
        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
            panic!()
        }

        ws_stmt_add_batch(stmt);
        let mut rows = 0;
        ws_stmt_execute(stmt, &mut rows);
        assert_eq!(rows, 2);

        assert_eq!(rows, 2);
        ws_stmt_close(stmt);
        query!(b"drop database ws_stmt_i\0");
    }
}

#[test]
fn stmt_child() {
    use crate::*;
    init_env();
    unsafe {
        let taos = ws_connect_with_dsn(b"ws://localhost:6041\0" as *const u8 as _);
        if taos.is_null() {
            let code = ws_errno(taos);
            assert!(code != 0);
            let str = ws_errstr(taos);
            dbg!(CStr::from_ptr(str));
        }
        assert!(!taos.is_null());

        macro_rules! query {
            ($sql:expr) => {
                let sql = $sql as *const u8 as _;
                let rs = ws_query(taos, sql);
                let code = ws_errno(rs);
                assert!(code == 0, "{:?}", CStr::from_ptr(ws_errstr(rs)));
                ws_free_result(rs);
            };
        }

        query!(b"drop database if exists ws_stmt_i_child\0");
        query!(b"create database ws_stmt_i_child keep 36500\0");
        query!(b"use ws_stmt_i_child\0");
        query!(b"CREATE STABLE `meters` (`ts` TIMESTAMP, `current` FLOAT, `voltage` INT, `phase` FLOAT) TAGS (`groupid` INT, `location` VARCHAR(16))\0");
        query!(b"CREATE TABLE `d0` USING `meters` (`groupid`, `location`) TAGS (7, \"San Francisco\")\0");

        let stmt = ws_stmt_init(taos);

        let sql = "insert into ? values(?, ?, ?, ?)";
        let code = ws_stmt_prepare(stmt, sql.as_ptr() as _, sql.len() as _);
        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
            panic!()
        }

        let code = ws_stmt_set_tbname(stmt, b"ws_stmt_i_child.`d0`\0".as_ptr() as _);

        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
            panic!()
        }
        let params = vec![
            TaosMultiBind::from_raw_timestamps(vec![false, false], &[0, 1]),
            TaosMultiBind::from_primitives(vec![false, false], &[0.0f32, 0.1f32]),
            TaosMultiBind::from_primitives(vec![false, false], &[0, 0]),
            TaosMultiBind::from_primitives(vec![false, false], &[0.0f32, 0.1f32]),
            // TaosMultiBind::from_binary_vec(&vec![None, Some("涛思数据")]),
        ];
        let code = ws_stmt_bind_param_batch(stmt, params.as_ptr(), params.len() as _);
        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
            panic!()
        }

        ws_stmt_add_batch(stmt);
        let mut rows = 0;
        ws_stmt_execute(stmt, &mut rows);
        assert_eq!(rows, 2);

        assert_eq!(rows, 2);
        ws_stmt_close(stmt);
        // query!(b"drop database ws_stmt_i\0");
    }
}

#[test]
fn stmt_tiny_int_null() {
    use crate::*;
    init_env();
    unsafe {
        let taos = ws_connect_with_dsn(b"ws://localhost:6041\0" as *const u8 as _);
        if taos.is_null() {
            let code = ws_errno(taos);
            assert!(code != 0);
            let str = ws_errstr(taos);
            dbg!(CStr::from_ptr(str));
        }
        assert!(!taos.is_null());

        macro_rules! query {
            ($sql:expr) => {
                let sql = $sql as *const u8 as _;
                let rs = ws_query(taos, sql);
                let code = ws_errno(rs);
                assert!(code == 0, "{:?}", CStr::from_ptr(ws_errstr(rs)));
                ws_free_result(rs);
            };
        }

        query!(b"drop database if exists ws_stmt_i_null\0");
        query!(b"create database ws_stmt_i_null keep 36500\0");
        query!(b"use ws_stmt_i_null\0");
        query!(
            b"create table st(ts timestamp, c1 TINYINT UNSIGNED) tags(utntag TINYINT UNSIGNED)\0"
        );
        query!(b"create table t1 using st tags(0)\0");
        query!(b"create table t2 using st tags(255)\0");
        query!(b"create table t3 using st tags(NULL)\0");

        let stmt = ws_stmt_init(taos);

        let sql = "insert into ? values(?,?)";
        let code = ws_stmt_prepare(stmt, sql.as_ptr() as _, sql.len() as _);
        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
            panic!()
        }

        for tbname in ["t1", "t2", "t3"] {
            let name = format!("ws_stmt_i_null.`{}`\0", tbname);
            let code = ws_stmt_set_tbname(stmt, name.as_ptr() as _);

            if code != 0 {
                dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
                panic!()
            }
            let params = vec![
                TaosMultiBind::from_raw_timestamps(vec![false], &[0]),
                TaosMultiBind::from_primitives(vec![true], &[0u8]),
            ];
            let code = ws_stmt_bind_param_batch(stmt, params.as_ptr(), params.len() as _);
            if code != 0 {
                dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
                panic!()
            }

            ws_stmt_add_batch(stmt);
            let mut rows = 0;
            ws_stmt_execute(stmt, &mut rows);
            assert_eq!(rows, 1);

            let sql = format!("select * from st where tbname = '{tbname}'\0");
            let rs = ws_query(taos, sql.as_bytes().as_ptr() as _);
            let code = ws_errno(rs);
            assert!(code == 0);
            loop {
                let mut ptr = std::ptr::null();
                let mut rows = 0;
                ws_fetch_block(rs, &mut ptr, &mut rows);
                if rows == 0 {
                    break;
                }
                for row in 0..rows {
                    print!("{tbname} row {row}: ");
                    for col in 0..3 {
                        let mut ty = Ty::Null;
                        let mut len = 0;
                        let v =
                            ws_get_value_in_block(rs, row, col, &mut ty as *mut _ as _, &mut len);
                        if v.is_null() {
                            print!(",NULL");
                        } else {
                            match ty {
                                Ty::Timestamp => print!("ts: {}", *(v as *const i64)),
                                _ => print!(",{}", *(v as *const u8)),
                            }
                        }
                    }
                    println!();
                }
            }
        }

        ws_stmt_close(stmt);
        // query!(b"drop database ws_stmt_i_null\0");
    }
}

#[test]
fn stmt_with_tags() {
    use crate::*;
    init_env();
    unsafe {
        let taos = ws_connect_with_dsn(b"ws://localhost:6041\0" as *const u8 as _);
        if taos.is_null() {
            let code = ws_errno(taos);
            assert!(code != 0);
            let str = ws_errstr(taos);
            dbg!(CStr::from_ptr(str));
        }
        assert!(!taos.is_null());

        macro_rules! execute {
            ($sql:expr) => {
                let sql = $sql as *const u8 as _;
                let rs = ws_query(taos, sql);
                let code = ws_errno(rs);
                assert!(code == 0, "{:?}", CStr::from_ptr(ws_errstr(rs)));
                ws_free_result(rs);
            };
        }

        execute!(b"drop database if exists ws_stmt_with_tags\0");
        execute!(b"create database ws_stmt_with_tags keep 36500\0");
        execute!(
            b"create table ws_stmt_with_tags.s1 (ts timestamp, v int, b binary(100)) tags(jt json)\0"
        );

        let stmt = ws_stmt_init(taos);
        let sql = "insert into ? using ws_stmt_with_tags.s1 tags(?) values(?, ?, ?)";
        let code = ws_stmt_prepare(stmt, sql.as_ptr() as _, sql.len() as _);
        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
        }
        ws_stmt_set_tbname(stmt, b"ws_stmt_with_tags.t1\0".as_ptr() as _);

        let tags = vec![TaosMultiBind::from_string_vec(&[Some(
            r#"{"name":"姓名"}"#.to_string(),
        )])];

        ws_stmt_set_tags(stmt, tags.as_ptr(), tags.len() as _);

        let params = vec![
            TaosMultiBind::from_raw_timestamps(vec![false, false], &[0, 1]),
            TaosMultiBind::from_primitives(vec![false, false], &[2, 3]),
            TaosMultiBind::from_binary_vec(&[None, Some("涛思数据")]),
        ];
        let code = ws_stmt_bind_param_batch(stmt, params.as_ptr(), params.len() as _);
        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
        }

        ws_stmt_add_batch(stmt);
        let mut rows = 0;
        ws_stmt_execute(stmt, &mut rows);

        assert_eq!(rows, 2);
        ws_stmt_close(stmt);

        execute!(b"drop database if exists ws_stmt_with_tags\0");

        ws_close(taos)
    }
}

#[test]
fn test_stmt_affected_rows() {
    use crate::*;
    init_env();
    unsafe {
        let taos = ws_connect_with_dsn(b"ws://localhost:6041\0" as *const u8 as _);
        if taos.is_null() {
            let code = ws_errno(taos);
            assert!(code != 0);
            let str = ws_errstr(taos);
            dbg!(CStr::from_ptr(str));
        }
        assert!(!taos.is_null());

        macro_rules! execute {
            ($sql:expr) => {
                let c_string = CString::new($sql).expect("CString conversion failed");
                let c_string_ptr = c_string.as_ptr();
                let rs = ws_query(taos, c_string_ptr);
                let code = ws_errno(rs);
                assert!(code == 0, "{:?}", CStr::from_ptr(ws_errstr(rs)));
                ws_free_result(rs);
            };
        }
        let db = "ws_stmt_affected_rows";
        execute!(format!("drop database if exists {db}"));
        execute!(format!("create database {db} keep 36500"));
        execute!(format!("use {db}"));
        execute!("create STABLE s1 (ts timestamp, v int, b binary(100)) tags(jt json)");

        let stmt = ws_stmt_init(taos);
        let sql = "insert into ? using s1 tags(?) values(?, ?, ?)";
        let code = ws_stmt_prepare(stmt, sql.as_ptr() as _, sql.len() as _);
        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
        }
        ws_stmt_set_tbname(stmt, b"t1\0".as_ptr() as _);

        let tags = vec![TaosMultiBind::from_string_vec(&[Some(
            r#"{"name":"姓名"}"#.to_string(),
        )])];

        ws_stmt_set_tags(stmt, tags.as_ptr(), tags.len() as _);

        let params = vec![
            TaosMultiBind::from_raw_timestamps(vec![false, false], &[0, 1]),
            TaosMultiBind::from_primitives(vec![false, false], &[2, 3]),
            TaosMultiBind::from_binary_vec(&[None, Some("涛思数据")]),
        ];
        let code = ws_stmt_bind_param_batch(stmt, params.as_ptr(), params.len() as _);
        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
        }

        ws_stmt_add_batch(stmt);
        let mut rows = 0;
        ws_stmt_execute(stmt, &mut rows);

        assert_eq!(rows, 2);

        let affected_rows_once = ws_stmt_affected_rows_once(stmt);

        assert_eq!(affected_rows_once, 2);
        let affected_rows = ws_stmt_affected_rows(stmt);

        assert_eq!(affected_rows, 2);

        // add batch again, affected_rows_once should be 2, affected_rows should be 4

        let params = vec![
            TaosMultiBind::from_raw_timestamps(vec![false, false], &[2, 3]),
            TaosMultiBind::from_primitives(vec![false, false], &[4, 5]),
            TaosMultiBind::from_binary_vec(&[None, Some("涛思数据")]),
        ];
        let code = ws_stmt_bind_param_batch(stmt, params.as_ptr(), params.len() as _);
        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
        }

        ws_stmt_add_batch(stmt);
        let mut rows = 0;
        ws_stmt_execute(stmt, &mut rows);

        assert_eq!(rows, 2);

        let affected_rows_once = ws_stmt_affected_rows_once(stmt);

        assert_eq!(affected_rows_once, 2);

        let affected_rows = ws_stmt_affected_rows(stmt);

        assert_eq!(affected_rows, 4);

        // add batch again, affected_rows_once should be 2, affected_rows should be 6

        let params = vec![
            TaosMultiBind::from_raw_timestamps(vec![false, false], &[4, 5]),
            TaosMultiBind::from_primitives(vec![false, false], &[6, 7]),
            TaosMultiBind::from_binary_vec(&[None, Some("涛思数据")]),
        ];

        let code = ws_stmt_bind_param_batch(stmt, params.as_ptr(), params.len() as _);

        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
        }

        ws_stmt_add_batch(stmt);
        let mut rows = 0;
        ws_stmt_execute(stmt, &mut rows);

        assert_eq!(rows, 2);

        let affected_rows_once = ws_stmt_affected_rows_once(stmt);

        assert_eq!(affected_rows_once, 2);

        let affected_rows = ws_stmt_affected_rows(stmt);

        assert_eq!(affected_rows, 6);

        ws_stmt_close(stmt);

        // execute!(format!("drop database if exists {db}"));

        ws_close(taos)
    }
}

#[test]
fn stmt_with_sub_table() {
    use crate::*;
    init_env();
    unsafe {
        let taos = ws_connect_with_dsn(b"ws://localhost:6041\0" as *const u8 as _);
        if taos.is_null() {
            let code = ws_errno(taos);
            assert!(code != 0);
            let str = ws_errstr(taos);
            dbg!(CStr::from_ptr(str));
        }
        assert!(!taos.is_null());

        macro_rules! execute {
            ($sql:expr) => {
                let sql = $sql as *const u8 as _;
                let rs = ws_query(taos, sql);
                let code = ws_errno(rs);
                assert!(code == 0, "{:?}", CStr::from_ptr(ws_errstr(rs)));
                ws_free_result(rs);
            };
        }

        execute!(b"drop database if exists ws_stmt_with_sub_table\0");
        execute!(b"create database ws_stmt_with_sub_table keep 36500\0");
        execute!(b"use ws_stmt_with_sub_table\0");
        execute!(b"create STABLE s1 (ts timestamp, v int, b binary(100)) tags(jt json)\0");

        let stmt = ws_stmt_init(taos);
        let sql = "insert into ? using s1 tags(?) values(?, ?, ?)";
        let code = ws_stmt_prepare(stmt, sql.as_ptr() as _, sql.len() as _);
        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
        }
        ws_stmt_set_sub_tbname(stmt, b"sub_t1\0".as_ptr() as _);

        let tags = vec![TaosMultiBind::from_string_vec(&[Some(
            r#"{"name":"姓名"}"#.to_string(),
        )])];

        ws_stmt_set_tags(stmt, tags.as_ptr(), tags.len() as _);

        let params = vec![
            TaosMultiBind::from_raw_timestamps(vec![false, false], &[0, 1]),
            TaosMultiBind::from_primitives(vec![false, false], &[2, 3]),
            TaosMultiBind::from_binary_vec(&[None, Some("涛思数据")]),
        ];
        let code = ws_stmt_bind_param_batch(stmt, params.as_ptr(), params.len() as _);
        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
        }

        ws_stmt_add_batch(stmt);
        let mut rows = 0;
        ws_stmt_execute(stmt, &mut rows);

        assert_eq!(rows, 2);
        ws_stmt_close(stmt);

        execute!(b"drop database if exists ws_stmt_with_sub_table\0");

        ws_close(taos)
    }
}

#[test]
fn get_tag_and_col_fields() {
    use crate::*;
    // init_env();
    unsafe {
        let taos = ws_connect_with_dsn(b"ws://localhost:6041\0" as *const u8 as _);
        if taos.is_null() {
            let code = ws_errno(taos);
            assert!(code != 0);
            let str = ws_errstr(taos);
            dbg!(CStr::from_ptr(str));
        }
        assert!(!taos.is_null());

        macro_rules! execute {
            ($sql:expr) => {
                let sql = $sql as *const u8 as _;
                let rs = ws_query(taos, sql);
                let code = ws_errno(rs);
                assert!(code == 0, "{:?}", CStr::from_ptr(ws_errstr(rs)));
                ws_free_result(rs);
            };
        }

        execute!(b"drop database if exists ws_stmt_tag_and_col\0");
        execute!(b"create database ws_stmt_tag_and_col keep 36500\0");
        execute!(
            b"create table ws_stmt_tag_and_col.s1 (ts timestamp, v int, b binary(100)) tags(jt json)\0"
        );

        let stmt = ws_stmt_init(taos);
        let sql = "insert into ? using ws_stmt_tag_and_col.s1 tags(?) values(?, ?, ?)";
        let code = ws_stmt_prepare(stmt, sql.as_ptr() as _, sql.len() as _);
        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
        }

        // get tag fields before set tbname
        let mut tag_fields_before = std::ptr::null_mut();
        let mut tag_fields_len_before = 0;
        let code = ws_stmt_get_tag_fields(stmt, &mut tag_fields_before, &mut tag_fields_len_before);
        log::debug!("tag_fields_before code: {}", code);
        if code != 0 {
            log::debug!(
                "tag_fields_before errstr: {}",
                CStr::from_ptr(ws_stmt_errstr(stmt)).to_str().unwrap()
            );
        } else {
            let tag_fields_before_rs =
                std::slice::from_raw_parts(tag_fields_before, tag_fields_len_before as _);
            log::debug!("tag_fields_before: {:?}", tag_fields_before_rs);
            ws_stmt_reclaim_fields(&mut tag_fields_before, tag_fields_len_before);
            log::trace!(
                "tag_fields_before after reclaim: {:?}",
                tag_fields_before_rs
            );
        }

        // get col fields before set tbname
        let mut col_fields_before = std::ptr::null_mut();
        let mut col_fields_len_before = 0;
        let code = ws_stmt_get_col_fields(stmt, &mut col_fields_before, &mut col_fields_len_before);
        log::debug!("col_fields_before code: {}", code);
        if code != 0 {
            log::debug!(
                "col_fields_before errstr: {}",
                CStr::from_ptr(ws_stmt_errstr(stmt)).to_str().unwrap()
            );
        } else {
            let col_fields_before_rs =
                std::slice::from_raw_parts(col_fields_before, col_fields_len_before as _);
            log::trace!("col_fields_before: {:?}", col_fields_before_rs);
            ws_stmt_reclaim_fields(&mut col_fields_before, col_fields_len_before);
            log::trace!(
                "col_fields_before after reclaim: {:?}",
                col_fields_before_rs
            );
        }

        ws_stmt_set_tbname(stmt, b"ws_stmt_tag_and_col.t1\0".as_ptr() as _);

        // get tag fields after set tbname
        let mut tag_fields_after = std::ptr::null_mut();
        let mut tag_fields_len_after = 0;
        let code = ws_stmt_get_tag_fields(stmt, &mut tag_fields_after, &mut tag_fields_len_after);
        log::debug!("tag_fields_after code: {}", code);
        if code != 0 {
            log::error!(
                "tag_fields_after errstr: {}",
                CStr::from_ptr(ws_stmt_errstr(stmt)).to_str().unwrap()
            );
        } else {
            let tag_fields_after_rs =
                std::slice::from_raw_parts(tag_fields_after, tag_fields_len_after as _);
            log::debug!("tag_fields_after: {:?}", tag_fields_after_rs);
            ws_stmt_reclaim_fields(&mut tag_fields_after, tag_fields_len_after);
            log::trace!("tag_fields_after after reclaim: {:?}", tag_fields_after_rs);
        }

        let tags = vec![TaosMultiBind::from_string_vec(&[Some(
            r#"{"name":"姓名"}"#.to_string(),
        )])];

        ws_stmt_set_tags(stmt, tags.as_ptr(), tags.len() as _);

        let params = vec![
            TaosMultiBind::from_raw_timestamps(vec![false, false], &[0, 1]),
            TaosMultiBind::from_primitives(vec![false, false], &[2, 3]),
            TaosMultiBind::from_binary_vec(&[None, Some("涛思数据")]),
        ];
        let code = ws_stmt_bind_param_batch(stmt, params.as_ptr(), params.len() as _);
        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
        }

        ws_stmt_add_batch(stmt);
        let mut rows = 0;
        ws_stmt_execute(stmt, &mut rows);

        assert_eq!(rows, 2);

        // get stmt tag fields
        let mut tag_fields = std::ptr::null_mut();
        let mut tag_fields_len = 0;
        let code = ws_stmt_get_tag_fields(stmt, &mut tag_fields, &mut tag_fields_len);
        if code != 0 {
            log::debug!(
                "tag_fields errstr: {}",
                CStr::from_ptr(ws_stmt_errstr(stmt)).to_str().unwrap()
            );
        } else {
            let tag_fields_rs = std::slice::from_raw_parts(tag_fields, tag_fields_len as _);
            log::debug!("tag_fields: {:?}", tag_fields_rs);
            ws_stmt_reclaim_fields(&mut tag_fields, tag_fields_len);
            log::trace!("tag_fields after reclaim: {:?}", tag_fields_rs);
        }

        // get stmt column fields
        let mut col_fields = std::ptr::null_mut();
        let mut col_fields_len = 0;
        let code = ws_stmt_get_col_fields(stmt, &mut col_fields, &mut col_fields_len);
        if code != 0 {
            log::debug!(
                "col_fields errstr: {}",
                CStr::from_ptr(ws_stmt_errstr(stmt)).to_str().unwrap()
            );
        } else {
            let col_fields_rs = std::slice::from_raw_parts(col_fields, col_fields_len as _);
            log::debug!("col_fields: {:?}", col_fields_rs);
            ws_stmt_reclaim_fields(&mut col_fields, col_fields_len);
            log::debug!("col_fields after reclaim: {:?}", col_fields_rs);
        }

        ws_stmt_close(stmt);

        ws_close(taos)
    }
}
#[test]
fn stmt_num_params_and_get_param() {
    use crate::*;
    init_env();
    unsafe {
        let taos = ws_connect_with_dsn(b"ws://localhost:6041\0" as *const u8 as _);
        if taos.is_null() {
            let code = ws_errno(taos);
            assert!(code != 0);
            let str = ws_errstr(taos);
            dbg!(CStr::from_ptr(str));
        }
        assert!(!taos.is_null());

        macro_rules! execute {
            ($sql:expr) => {
                let sql = $sql as *const u8 as _;
                let rs = ws_query(taos, sql);
                let code = ws_errno(rs);
                assert!(code == 0, "{:?}", CStr::from_ptr(ws_errstr(rs)));
                ws_free_result(rs);
            };
        }

        macro_rules! exec_string {
            ($s:expr) => {
                let sql = CString::new($s).expect("CString conversion failed");
                execute!(sql.as_ptr());
            };
        }

        let db = "ws_stmt_num_params";

        exec_string!(format!("drop database if exists {db}"));

        exec_string!(format!("create database {db} keep 36500"));
        exec_string!(format!(
            "create table {db}.s1 (ts timestamp, v int, b binary(100)) tags(jt json)"
        ));

        let stmt = ws_stmt_init(taos);
        let sql = format!("insert into ? using {db}.s1 tags(?) values(?, ?, ?)");
        let code = ws_stmt_prepare(stmt, sql.as_ptr() as _, sql.len() as _);
        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
        }

        let table_name = format!("{db}.t1");
        ws_stmt_set_tbname(stmt, table_name.as_ptr() as _);

        let tags = vec![TaosMultiBind::from_string_vec(&[Some(
            r#"{"name":"姓名"}"#.to_string(),
        )])];

        ws_stmt_set_tags(stmt, tags.as_ptr(), tags.len() as _);

        let params = vec![
            TaosMultiBind::from_raw_timestamps(vec![false, false], &[0, 1]),
            TaosMultiBind::from_primitives(vec![false, false], &[2, 3]),
            TaosMultiBind::from_binary_vec(&[None, Some("涛思数据")]),
        ];
        let code = ws_stmt_bind_param_batch(stmt, params.as_ptr(), params.len() as _);
        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
        }

        ws_stmt_add_batch(stmt);
        let mut rows = 0;
        ws_stmt_execute(stmt, &mut rows);

        assert_eq!(rows, 2);

        // get num_params
        let mut num_params = 0;
        let code = ws_stmt_num_params(stmt, &mut num_params);
        if code != 0 {
            log::debug!(
                "num_params errstr: {}",
                CStr::from_ptr(ws_stmt_errstr(stmt)).to_str().unwrap()
            );
        } else {
            log::debug!("num_params: {}", num_params);
        }

        // for each param
        for i in 0..num_params {
            // get param
            let mut r#type = 0;
            let mut bytes = 0;
            let code = ws_stmt_get_param(stmt, i, &mut r#type, &mut bytes);
            if code != 0 {
                log::debug!(
                    "param errstr: {}",
                    CStr::from_ptr(ws_stmt_errstr(stmt)).to_str().unwrap()
                );
            } else {
                log::debug!("param type: {} bytes: {}", r#type, bytes);
            }
        }

        ws_stmt_close(stmt);

        ws_close(taos)
    }
}

#[test]
#[should_panic]
fn test_stmt_api_false_usage() {
    use crate::*;
    // init_env();
    unsafe {
        let taos = ws_connect_with_dsn(b"ws://localhost:6041\0" as *const u8 as _);
        if taos.is_null() {
            let code = ws_errno(taos);
            assert!(code != 0);
            let str = ws_errstr(taos);
            dbg!(CStr::from_ptr(str));
        }
        assert!(!taos.is_null());

        macro_rules! execute {
            ($sql:expr) => {
                let sql = $sql as *const u8 as _;
                let rs = ws_query(taos, sql);
                let code = ws_errno(rs);
                assert!(code == 0, "{:?}", CStr::from_ptr(ws_errstr(rs)));
                ws_free_result(rs);
            };
        }

        execute!(b"drop database if exists ws_stmt_false_usage\0");
        execute!(b"create database ws_stmt_false_usage keep 36500\0");
        execute!(b"create table ws_stmt_false_usage.s1 (ts timestamp, v int, b binary(100))\0");

        let stmt = ws_stmt_init(taos);
        let sql = "insert into ws_stmt_false_usage.s1 (ts, v, b) values(?, ?, ?)";
        let code = ws_stmt_prepare(stmt, sql.as_ptr() as _, sql.len() as _);
        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
        }

        // get tag fields before set tbname
        let mut tag_fields_before = std::ptr::null_mut();
        let mut tag_fields_len_before = 0;
        let code = ws_stmt_get_tag_fields(stmt, &mut tag_fields_before, &mut tag_fields_len_before);
        log::debug!("tag_fields_before code: {}", code);
        if code != 0 {
            log::error!(
                "tag_fields_before errstr: {}",
                CStr::from_ptr(ws_stmt_errstr(stmt)).to_str().unwrap()
            );
        } else {
            let tag_fields_before_rs =
                std::slice::from_raw_parts(tag_fields_before, tag_fields_len_before as _);
            log::debug!("tag_fields_before: {:?}", tag_fields_before_rs);
            ws_stmt_reclaim_fields(&mut tag_fields_before, tag_fields_len_before);
            log::trace!(
                "tag_fields_before after reclaim: {:?}",
                tag_fields_before_rs
            );
        }

        // get col fields before set tbname
        let mut col_fields_before = std::ptr::null_mut();
        let mut col_fields_len_before = 0;
        let code = ws_stmt_get_col_fields(stmt, &mut col_fields_before, &mut col_fields_len_before);
        log::debug!("col_fields_before code: {}", code);
        if code != 0 {
            log::error!(
                "col_fields_before errstr: {}",
                CStr::from_ptr(ws_stmt_errstr(stmt)).to_str().unwrap()
            );
        } else {
            let col_fields_before_rs =
                std::slice::from_raw_parts(col_fields_before, col_fields_len_before as _);
            log::trace!("col_fields_before: {:?}", col_fields_before_rs);
            ws_stmt_reclaim_fields(&mut col_fields_before, col_fields_len_before);
            log::trace!(
                "col_fields_before after reclaim: {:?}",
                col_fields_before_rs
            );
        }

        ws_stmt_set_tbname(stmt, b"ws_stmt_false_usage.t1\0".as_ptr() as _);

        // get tag fields after set tbname
        let mut tag_fields_after = std::ptr::null_mut();
        let mut tag_fields_len_after = 0;
        let code = ws_stmt_get_tag_fields(stmt, &mut tag_fields_after, &mut tag_fields_len_after);
        log::debug!("tag_fields_after code: {}", code);
        if code != 0 {
            log::error!(
                "tag_fields_after errstr: {}",
                CStr::from_ptr(ws_stmt_errstr(stmt)).to_str().unwrap()
            );
        } else {
            let tag_fields_after_rs =
                std::slice::from_raw_parts(tag_fields_after, tag_fields_len_after as _);
            log::debug!("tag_fields_after: {:?}", tag_fields_after_rs);
            ws_stmt_reclaim_fields(&mut tag_fields_after, tag_fields_len_after);
            log::trace!("tag_fields_after after reclaim: {:?}", tag_fields_after_rs);
        }

        let tags = vec![TaosMultiBind::from_string_vec(&[Some(
            r#"{"name":"姓名"}"#.to_string(),
        )])];

        ws_stmt_set_tags(stmt, tags.as_ptr(), tags.len() as _);

        let params = vec![
            TaosMultiBind::from_raw_timestamps(vec![false, false], &[0, 1]),
            TaosMultiBind::from_primitives(vec![false, false], &[2, 3]),
            TaosMultiBind::from_binary_vec(&[None, Some("涛思数据")]),
        ];
        let code = ws_stmt_bind_param_batch(stmt, params.as_ptr(), params.len() as _);
        if code != 0 {
            dbg!(CStr::from_ptr(ws_errstr(stmt)).to_str().unwrap());
        }

        ws_stmt_add_batch(stmt);
        let mut rows = 0;
        ws_stmt_execute(stmt, &mut rows);

        assert_eq!(rows, 2);

        // get stmt tag fields
        let mut tag_fields = std::ptr::null_mut();
        let mut tag_fields_len = 0;
        let code = ws_stmt_get_tag_fields(stmt, &mut tag_fields, &mut tag_fields_len);
        if code != 0 {
            log::debug!(
                "tag_fields errstr: {}",
                CStr::from_ptr(ws_stmt_errstr(stmt)).to_str().unwrap()
            );
        } else {
            let tag_fields_rs = std::slice::from_raw_parts(tag_fields, tag_fields_len as _);
            log::debug!("tag_fields: {:?}", tag_fields_rs);
            ws_stmt_reclaim_fields(&mut tag_fields, tag_fields_len);
            log::trace!("tag_fields after reclaim: {:?}", tag_fields_rs);
        }

        // get stmt column fields
        let mut col_fields = std::ptr::null_mut();
        let mut col_fields_len = 0;
        let code = ws_stmt_get_col_fields(stmt, &mut col_fields, &mut col_fields_len);
        if code != 0 {
            log::debug!(
                "col_fields errstr: {}",
                CStr::from_ptr(ws_stmt_errstr(stmt)).to_str().unwrap()
            );
        } else {
            let col_fields_rs = std::slice::from_raw_parts(col_fields, col_fields_len as _);
            log::debug!("col_fields: {:?}", col_fields_rs);
            ws_stmt_reclaim_fields(&mut col_fields, col_fields_len);
            log::trace!("col_fields after reclaim: {:?}", col_fields_rs);
        }

        ws_stmt_close(stmt);

        ws_close(taos)
    }
}

#[test]
fn json_test() {
    use serde_json::json;

    let s = json!(vec![Option::<u8>::None]);
    assert_eq!(dbg!(serde_json::to_string(&s).unwrap()), "[null]");
}
