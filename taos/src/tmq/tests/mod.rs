mod delivery;
mod metadata;
mod offsets;
mod snapshot;

#[cfg(feature = "deflate")]
mod deflate;

use crate::TmqBuilder;

#[test]
fn builder() -> taos_query::RawResult<()> {
    use taos_query::prelude::*;
    let mut dsn: Dsn = "taos://".parse()?;
    dsn.set("group.id", "group1");
    dsn.set("client.id", "test");
    dsn.set("auto.offset.reset", "earliest");

    let _tmq = TmqBuilder::from_dsn(dsn)?;
    Ok(())
}
