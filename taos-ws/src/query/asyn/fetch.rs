//! Block fetching for [ResultSet].

use std::mem::transmute;
use std::task::Poll;
use std::time::Duration;

use futures::FutureExt;
use taos_query::common::{Field, RawBlock};
use taos_query::prelude::{RawError, RawResult};
use taos_query::util::InlinableWrite;
use taos_query::AsyncFetchable;

use super::{Error, ResultSet};
use crate::query::infra::{WsRecvData, WsResArgs, WsSend};

impl ResultSet {
    async fn fetch(&mut self) -> RawResult<Option<RawBlock>> {
        if self.sender.version.is_support_binary_sql {
            self.fetch_new().await
        } else {
            self.fetch_old().await
        }
    }
    async fn fetch_new(&mut self) -> RawResult<Option<RawBlock>> {
        let mut req_vec = Vec::with_capacity(26);
        req_vec
            .write_u64_le(self.sender.req_id())
            .map_err(Error::from)?;
        req_vec.write_u64_le(self.args.id).map_err(Error::from)?; //ResultID
        req_vec.write_u64_le(7).map_err(Error::from)?; //ActionID, 7 for fetch
        req_vec.write_u16_le(1).map_err(Error::from)?; //Version

        match self.sender.send_recv(WsSend::Binary(req_vec)).await? {
            WsRecvData::BlockNew {
                block_code,
                block_message,
                timing,
                finished,
                raw,
                ..
            } => {
                if block_code != 0 {
                    return Err(RawError::new(block_code, block_message));
                }

                if finished {
                    self.timing = timing;
                    self.completed = true;
                    return Ok(None);
                }
                let mut raw = RawBlock::parse_from_raw_block(raw, self.precision);
                raw.with_field_names(self.fields.as_ref().unwrap().iter().map(Field::name));
                Ok(Some(raw))
            }
            _ => unreachable!(),
        }
    }

    async fn fetch_old(&mut self) -> RawResult<Option<RawBlock>> {
        let args = WsResArgs {
            req_id: self.sender.req_id(),
            id: self.args.id,
        };
        let fetch = WsSend::Fetch(args);
        let fetch = self.sender.send_recv(fetch).await?;

        let fetch_resp = match fetch {
            WsRecvData::Fetch(fetch) => fetch,
            data => panic!("unexpected result {data:?}"),
        };

        if fetch_resp.completed {
            self.timing = fetch_resp.timing;
            self.completed = true;
            return Ok(None);
        }

        let args = WsResArgs {
            req_id: self.sender.req_id(),
            id: self.args.id,
        };

        let fetch_block = WsSend::FetchBlock(args);

        match self.sender.send_recv(fetch_block).await? {
            WsRecvData::Block { timing, raw } => {
                let mut raw = RawBlock::parse_from_raw_block(raw, self.precision);

                raw.with_field_names(self.fields.as_ref().unwrap().iter().map(Field::name));
                self.timing = timing + fetch_resp.timing;
                Ok(Some(raw))
            }
            WsRecvData::BlockV2 { timing, raw } => {
                let mut raw = RawBlock::parse_from_raw_block_v2(
                    raw,
                    self.fields.as_ref().unwrap(),
                    fetch_resp.lengths.as_ref().unwrap(),
                    fetch_resp.rows,
                    self.precision,
                );

                raw.with_field_names(self.fields.as_ref().unwrap().iter().map(Field::name));
                self.timing = timing + fetch_resp.timing;
                Ok(Some(raw))
            }
            _ => unreachable!(),
        }
    }

    pub fn take_timing(&self) -> Duration {
        self.timing
    }

    pub async fn stop(&self) {
        if let Some((_, req_id)) = self.sender.results.remove(&self.args.id) {
            self.sender.queries.remove(&req_id);
        }

        let _ = self.sender.send_only(WsSend::FreeResult(self.args)).await;
    }

    pub fn affected_rows64(&self) -> i64 {
        self.affected_rows as _
    }
}

impl AsyncFetchable for ResultSet {
    fn affected_rows(&self) -> i32 {
        self.affected_rows as i32
    }

    fn precision(&self) -> taos_query::common::Precision {
        self.precision
    }

    fn fields(&self) -> &[Field] {
        static EMPTY_FIELDS: Vec<Field> = Vec::new();
        self.fields.as_ref().unwrap_or(&EMPTY_FIELDS)
    }

    fn summary(&self) -> (usize, usize) {
        self.summary
    }

    fn update_summary(&mut self, nrows: usize) {
        self.summary.0 += 1;
        self.summary.1 += nrows;
    }

    fn fetch_raw_block(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<RawResult<Option<RawBlock>>> {
        if let Some(mut f) = self.block_future.take() {
            // let mut f = self.block_future.take().unwrap();
            let res = f.poll_unpin(cx);
            match res {
                std::task::Poll::Ready(v) => Poll::Ready(v),
                std::task::Poll::Pending => {
                    self.block_future = Some(f);
                    Poll::Pending
                }
            }
        } else {
            let mut f = self.fetch().boxed();
            let res = f.poll_unpin(cx);
            match res {
                std::task::Poll::Ready(v) => Poll::Ready(v),
                std::task::Poll::Pending => {
                    self.block_future = Some(unsafe { transmute(f) });
                    Poll::Pending
                }
            }
        }
        // let future = self.fetch().boxed();
        // // .poll_unpin(cx)
        // todo!()
    }
}

impl taos_query::Fetchable for ResultSet {
    fn affected_rows(&self) -> i32 {
        self.affected_rows as i32
    }

    fn precision(&self) -> taos_query::common::Precision {
        self.precision
    }

    fn fields(&self) -> &[Field] {
        static EMPTY: Vec<Field> = Vec::new();
        self.fields.as_deref().unwrap_or(EMPTY.as_slice())
    }

    fn summary(&self) -> (usize, usize) {
        self.summary
    }

    fn update_summary(&mut self, nrows: usize) {
        self.summary.0 += 1;
        self.summary.1 += nrows;
    }

    fn fetch_raw_block(&mut self) -> RawResult<Option<RawBlock>> {
        taos_query::block_in_place_or_global(self.fetch())
    }
}
