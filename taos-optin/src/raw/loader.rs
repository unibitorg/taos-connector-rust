//! Locates `libtaos` and resolves its symbols into an [ApiEntry].

use std::{
    collections::HashMap,
    ffi::{c_char, CStr},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use dlopen2::raw::Library;

use super::{ApiEntry, StmtApi, TmqApi, TmqConfApi, TmqListApi};

lazy_static::lazy_static! {
    static ref RAW_LIBRARIES: Mutex<HashMap<PathBuf, Arc<Library>>> = Mutex::new(HashMap::new());
}

const fn default_lib_name() -> &'static str {
    if cfg!(target_os = "windows") {
        "taos.dll"
    } else if cfg!(target_os = "linux") {
        "libtaos.so"
    } else if cfg!(target_os = "macos") {
        "libtaos.dylib"
    } else {
        panic!("current os is not supported")
    }
}

impl ApiEntry {
    pub fn open_default() -> Result<Self, dlopen2::Error> {
        let lib_env = "TAOS_LIBRARY_PATH";
        let path = if let Some(path) = std::env::var_os(lib_env) {
            PathBuf::from(path)
        } else {
            PathBuf::from(default_lib_name())
        };
        Self::dlopen(path)
    }

    #[allow(non_snake_case)]
    pub fn dlopen<S>(path: S) -> Result<Self, dlopen2::Error>
    where
        S: AsRef<Path>,
    {
        let path = path.as_ref();
        let path = if path.is_file() {
            path.to_owned()
        } else if path.is_dir() {
            path.join(default_lib_name())
        } else if path.as_os_str().is_empty() {
            PathBuf::from(default_lib_name())
        } else {
            path.to_path_buf()
        };
        // let path =
        let mut guard = RAW_LIBRARIES.lock().unwrap();
        let lib = if let Some(lib) = guard.get(&path) {
            lib.clone()
        } else {
            let lib = Library::open(path.as_os_str())?;

            let lib = Arc::new(lib);
            guard.insert(path, lib.clone());
            lib
        };

        macro_rules! symbol {
            ($($name:ident),*) => {
                $(let $name = lib.symbol(stringify!($name))?;)*
            };
        }
        macro_rules! optional_symbol {
            ($($name:ident),*) => {
                $(let $name = lib.symbol(stringify!($name)).ok();)*
            };
        }
        unsafe {
            let taos_get_client_info: extern "C" fn() -> *const c_char =
                lib.symbol("taos_get_client_info")?;
            let version = CStr::from_ptr(taos_get_client_info()).to_str().unwrap();
            symbol!(
                taos_cleanup,
                taos_options,
                taos_connect,
                taos_close,
                taos_errno,
                taos_errstr,
                taos_fetch_rows_a,
                taos_query_a,
                taos_query,
                taos_free_result,
                taos_result_precision,
                taos_field_count,
                taos_affected_rows,
                taos_fetch_fields,
                taos_fetch_lengths,
                taos_fetch_block
            );
            optional_symbol!(
                taos_fetch_block_s,
                taos_fetch_raw_block,
                taos_fetch_raw_block_a,
                tmq_write_raw,
                taos_write_raw_block,
                taos_write_raw_block_with_reqid,
                taos_query_with_reqid,
                taos_schemaless_insert_raw,
                taos_schemaless_insert_raw_with_reqid,
                taos_schemaless_insert_raw_ttl,
                taos_schemaless_insert_raw_ttl_with_reqid,
                taos_write_raw_block_with_fields,
                taos_write_raw_block_with_fields_with_reqid,
                taos_get_raw_block,
                taos_result_block,
                taos_get_table_vgId,
                taos_get_tables_vgId
            );

            // stmt
            symbol!(
                taos_stmt_init,
                taos_stmt_prepare,
                taos_stmt_set_tbname_tags,
                taos_stmt_set_tbname,
                taos_stmt_set_sub_tbname,
                taos_stmt_is_insert,
                taos_stmt_num_params,
                taos_stmt_get_param,
                taos_stmt_bind_param,
                taos_stmt_bind_param_batch,
                taos_stmt_bind_single_param_batch,
                taos_stmt_add_batch,
                taos_stmt_execute,
                taos_stmt_affected_rows,
                taos_stmt_use_result,
                taos_stmt_close,
                taos_stmt_errstr
            );
            optional_symbol!(taos_stmt_set_tags, taos_stmt_init_with_reqid);

            let stmt = StmtApi {
                taos_stmt_init,
                taos_stmt_init_with_reqid,
                taos_stmt_prepare,
                taos_stmt_set_tbname_tags,
                taos_stmt_set_tbname,
                taos_stmt_set_tags,
                taos_stmt_set_sub_tbname,
                taos_stmt_is_insert,
                taos_stmt_num_params,
                taos_stmt_get_param,
                taos_stmt_bind_param,
                taos_stmt_bind_param_batch,
                taos_stmt_bind_single_param_batch,
                taos_stmt_add_batch,
                taos_stmt_execute,
                taos_stmt_affected_rows,
                taos_stmt_use_result,
                taos_stmt_close,
                taos_stmt_errstr,
            };

            let tmq = if version.starts_with('3') {
                symbol!(
                    tmq_get_res_type,
                    tmq_get_table_name,
                    tmq_get_db_name,
                    tmq_get_json_meta,
                    tmq_free_json_meta,
                    tmq_get_topic_name,
                    tmq_get_vgroup_id,
                    tmq_get_raw,
                    tmq_free_raw,
                    tmq_conf_new,
                    tmq_conf_destroy,
                    tmq_conf_set,
                    tmq_conf_set_auto_commit_cb,
                    tmq_list_new,
                    tmq_list_append,
                    tmq_list_destroy,
                    tmq_list_get_size,
                    tmq_list_to_c_array,
                    tmq_subscribe,
                    tmq_unsubscribe,
                    tmq_subscription,
                    tmq_consumer_poll,
                    tmq_consumer_close,
                    tmq_commit_sync,
                    tmq_commit_async,
                    tmq_err2str,
                    tmq_consumer_new
                );
                optional_symbol!(
                    tmq_get_topic_assignment,
                    tmq_offset_seek,
                    tmq_commit_offset_sync,
                    tmq_commit_offset_async,
                    tmq_committed,
                    tmq_position
                );

                let conf_api = TmqConfApi {
                    tmq_conf_new,
                    tmq_conf_destroy,
                    tmq_conf_set,
                    tmq_conf_set_auto_commit_cb,
                    tmq_consumer_new,
                };

                let list_api = TmqListApi {
                    tmq_list_new,
                    tmq_list_append,
                    tmq_list_destroy,
                    tmq_list_get_size,
                    tmq_list_to_c_array,
                };
                Some(TmqApi {
                    tmq_get_res_type,
                    tmq_get_table_name,
                    tmq_get_db_name,
                    tmq_get_json_meta,
                    tmq_free_json_meta,
                    tmq_get_topic_name,
                    tmq_get_vgroup_id,
                    tmq_get_raw,
                    tmq_free_raw,
                    tmq_subscribe,
                    tmq_unsubscribe,
                    tmq_subscription,
                    tmq_consumer_poll,
                    tmq_consumer_close,
                    tmq_commit_sync,
                    tmq_commit_async,
                    tmq_commit_offset_sync,
                    tmq_commit_offset_async,
                    tmq_get_topic_assignment,
                    tmq_offset_seek,
                    tmq_committed,
                    tmq_position,
                    tmq_err2str,

                    conf_api,
                    list_api,
                })
            } else {
                None
            };

            Ok(Self {
                lib,
                version: version.to_string(),
                taos_cleanup,
                taos_get_client_info,
                taos_options,
                taos_connect,
                taos_close,

                taos_errno,
                taos_errstr,

                taos_fetch_rows_a,
                taos_query_a,
                taos_query,
                taos_query_with_reqid,
                tmq_write_raw,
                taos_write_raw_block,
                taos_write_raw_block_with_reqid,
                taos_write_raw_block_with_fields,
                taos_write_raw_block_with_fields_with_reqid,
                taos_result_block,

                taos_free_result,
                taos_result_precision,
                taos_field_count,
                taos_affected_rows,
                taos_fetch_fields,
                taos_fetch_lengths,
                taos_fetch_block,
                taos_fetch_block_s,
                taos_fetch_raw_block,
                taos_fetch_raw_block_a,
                taos_get_raw_block,

                taos_get_table_vgId,
                taos_get_tables_vgId,

                stmt,
                tmq,

                taos_schemaless_insert_raw,
                taos_schemaless_insert_raw_with_reqid,
                taos_schemaless_insert_raw_ttl,
                taos_schemaless_insert_raw_ttl_with_reqid,
            })
        }
    }
}
