use std::time::Duration;

use bytes::Bytes;

use super::TmqBuilder;

async fn prepare(taos: crate::Taos) -> anyhow::Result<()> {
    use taos_query::prelude::*;

    let inserted = taos.exec_many([
            // create child table
            "CREATE TABLE `d0` USING `meters` TAGS(0, 'California.LosAngles')",
            // insert into child table
            "INSERT INTO `d0` values(now - 10s, 10, 116, 0.32, '\\x123456')",
            // insert with NULL values
            //"INSERT INTO `d0` values(now - 8s, NULL, NULL, NULL, NULL)",
            // insert and automatically create table with tags if not exists
            "INSERT INTO `d1` USING `meters` TAGS(1, 'California.SanFrancisco') values(now - 9s, 10.1, 119, 0.33, '\\x123456')",
            // insert many records in a single sql
            "INSERT INTO `d1` values (now-8s, 10, 120, 0.33, '\\x123456') (now - 6s, 10, 119, 0.34, '\\x123456') (now - 4s, 11.2, 118, 0.322, '\\x123456')",
        ]).await?;
    assert_eq!(inserted, 5);
    Ok(())
}

// Query options 2, use deserialization with serde.
#[derive(Debug, serde::Deserialize)]
#[allow(dead_code)]
struct Record {
    // deserialize timestamp to String
    ts: String,
    // float to f32
    current: Option<f32>,
    // int to i32
    voltage: Option<i32>,
    phase: Option<f32>,
    cvb1: Option<Bytes>,
}

mod authentication;
mod commit;
mod consumer;
mod metadata;
mod offsets;
mod polling;
mod records;
