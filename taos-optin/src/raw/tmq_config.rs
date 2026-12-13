use crate::{
    raw::TmqConfApi,
    types::{tmq_conf_t, tmq_t},
};
use taos_query::{Dsn, RawResult};

/* tmq conf */
#[derive(Debug)]
pub(crate) struct TmqConfig {
    api: TmqConfApi,
    ptr: *mut tmq_conf_t,
}

impl TmqConfig {
    fn as_ptr(&self) -> *mut tmq_conf_t {
        self.ptr
    }
    fn new(api: TmqConfApi) -> Self {
        Self {
            api,
            ptr: unsafe { api.new() },
        }
        .disable_auto_commit()
        .enable_heartbeat_background()
        .disable_snapshot()
        .with_table_name()
    }

    pub(super) fn from_dsn(dsn: &Dsn, api: TmqConfApi) -> RawResult<Self> {
        let mut conf = Self::new(api);
        macro_rules! _set_opt {
            ($f:ident, $c:literal) => {
                if let Some($f) = &dsn.$f {
                    conf.set(format!("td.connect.{}", $c), format!("{}", $f))?;
                }
            };
            ($f:ident) => {
                if let Some($f) = &dsn.$f {
                    conf.set(format!("td.connect.{}", stringify!($c)), format!("{}", $f))?;
                }
            };
        }

        _set_opt!(username, "user");
        _set_opt!(password, "pass");
        _set_opt!(subject, "db");

        if let Some(addr) = dsn.addresses.first() {
            if let Some(host) = addr.host.as_ref() {
                conf.set("td.connect.ip", host)?;
            }
            if let Some(port) = addr.port.as_ref() {
                conf.set("td.connect.port", format!("{port}"))?;
            }
        }

        // todo: do explicitly param name filter.
        conf.with(dsn.params.iter().filter(|(k, _)| k.contains('.')))
    }

    fn disable_auto_commit(mut self) -> Self {
        self.set("enable.auto.commit", "false")
            .expect("set group.id should always be ok");
        self
    }

    fn enable_heartbeat_background(mut self) -> Self {
        tracing::trace!("[tmq-conf] enable heartbeat in the background");
        let _ = self.set("enable.heartbeat.background", "true");
        self
    }

    #[allow(dead_code)]
    fn enable_snapshot(mut self) -> Self {
        tracing::trace!("[tmq-conf] enable snapshot");
        self.set("experimental.snapshot.enable", "true")
            .expect("enable experimental snapshot");
        self
    }

    fn disable_snapshot(mut self) -> Self {
        self.set("experimental.snapshot.enable", "false")
            .expect("disable experimental snapshot");
        self
    }

    fn with_table_name(mut self) -> Self {
        tracing::trace!("set msg.with.table.name as true");
        self.set("msg.with.table.name", "true")
            .expect("set group.id should always be ok");
        self
    }
    // pub fn without_table_name(mut self) -> Self {
    //     self.set("msg.with.table.name", "false")
    //         .expect("set group.id should always be ok");
    //     self
    // }

    fn with<K: AsRef<str>, V: AsRef<str>>(
        mut self,
        iter: impl Iterator<Item = (K, V)>,
    ) -> RawResult<Self> {
        for (k, v) in iter {
            self.set(k, v)?;
        }
        Ok(self)
    }

    fn set<K: AsRef<str>, V: AsRef<str>>(&mut self, key: K, value: V) -> RawResult<&mut Self> {
        unsafe { self.api.set(self.as_ptr(), key.as_ref(), value.as_ref()) }.map(|_| self)
    }

    // fn with_auto_commit_cb(&mut self, cb: tmq_commit_cb, param: *mut c_void) {
    //     unsafe {
    //         self.api.auto_commit_cb(self.as_ptr(), cb, param);
    //     }
    // }

    pub(super) fn build(&self) -> RawResult<*mut tmq_t> {
        unsafe { self.api.consumer(self.as_ptr()) }
    }
}

impl Drop for TmqConfig {
    fn drop(&mut self) {
        unsafe { self.api.destroy(self.as_ptr()) };
    }
}
