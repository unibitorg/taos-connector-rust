use taos_optin::{TaosBuilder, TmqBuilder};

#[test]
fn metadata() -> anyhow::Result<()> {
    use taos_query::prelude::sync::*;

    let taos = TaosBuilder::from_dsn("taos:///")?.build()?;
    let db = "tmq_metadata";
    taos.query(format!("drop topic if exists {db}"))?;
    taos.query(format!("drop database if exists {db}"))?;
    taos.query(format!("create database {db} keep 36500 vgroups 1"))?;
    taos.query(format!("use {db}"))?;
    taos.query(
        // "create stable if not exists st1(ts timestamp, v int) tags(jt json)"
        "create stable stb1(ts timestamp, v int) tags(jt int, t1 float)",
    )?;
    taos.query(
        // "create stable if not exists st1(ts timestamp, v int) tags(jt json)"
        "insert into tb2 using stb1 tags(2, 2.2) values(now, 0) (now + 1s, 0) tb3 using stb1 tags (3, 3.3) values (now, 3) (now +1s, 3)",
    )?;

    taos.query(format!("create topic {db} with meta as database {db}"))?;

    taos.query(format!("drop database if exists {db}2"))?;
    taos.query(format!("create database {db}2"))?;
    taos.query(format!("use {db}2"))?;

    let builder =
        TmqBuilder::from_dsn("taos://localhost:6030/db?group.id=5&auto.offset.reset=earliest")?;
    let mut consumer = builder.build()?;

    consumer.subscribe([db])?;

    for message in consumer.iter_with_timeout(Timeout::from_secs(1)) {
        let (offset, msg) = message?;
        tracing::debug!("offset: {:?}", offset);

        match msg {
            MessageSet::Meta(meta) => {
                let json = meta.to_json();
                tracing::debug!("json: {:?}", json);
                taos.write_raw_meta(&meta.as_raw_meta()?)?;
                // taos.w
            }
            MessageSet::Data(data) => {
                for raw in data {
                    let raw = raw?;
                    dbg!(raw.table_name().unwrap());
                    let (_nrows, _ncols) = (raw.nrows(), raw.ncols());
                    for col in raw.columns() {
                        for value in col {
                            print!("{}\t", value);
                        }
                    }
                    println!();
                    taos.write_raw_block(&raw)?;
                }
            }
            MessageSet::MetaData(meta, data) => {
                // meta
                let json = meta.to_json();
                tracing::debug!("json: {:?}", json);
                taos.write_raw_meta(&meta.as_raw_meta()?)?;

                // data
                for raw in data {
                    let raw = raw?;
                    tracing::debug!("raw: {:?}", raw);
                    let (_nrows, _ncols) = (raw.nrows(), raw.ncols());
                    for col in raw.columns() {
                        for value in col {
                            tracing::debug!("value in col {}\n", value);
                        }
                    }
                    println!();
                    taos.write_raw_block(&raw)?;
                }
            }
        }

        let _ = consumer.commit(offset);
    }

    consumer.unsubscribe();

    let mut query = taos.query("describe stb1")?;
    for row in query.rows() {
        let raw = row?;
        tracing::debug!("raw: {:?}", raw);
    }
    let mut query = taos.query("select count(*) from stb1")?;
    for row in query.rows() {
        let raw = row?;
        tracing::debug!("raw: {:?}", raw);
    }

    taos.query(format!("drop database {db}2"))?;
    taos.query(format!("drop topic {db}")).unwrap();
    taos.query(format!("drop database {db}"))?;
    Ok(())
}

#[test]
fn meta() -> anyhow::Result<()> {
    use taos_query::prelude::sync::*;
    // let _ = pretty_env_logger::formatted_timed_builder().try_init();

    let taos = TaosBuilder::from_dsn("taos:///")?.build()?;
    let db = "tmq_meta";
    taos.query(format!("drop topic if exists {db}"))?;
    taos.query(format!("drop database if exists {db}"))?;
    taos.query(format!("create database {db} keep 36500"))?;
    taos.query(format!("use {db}"))?;
    taos.query(
        // "create stable if not exists st1(ts timestamp, v int) tags(jt json)"
        "create stable stb1(ts timestamp, v int) tags(jt int, t1 float)",
    )?;
    taos.query(
        // "create stable if not exists st1(ts timestamp, v int) tags(jt json)"
        "create table tb1 using stb1 tags(1, 1.1)",
    )?;
    taos.query(
        // "create stable if not exists st1(ts timestamp, v int) tags(jt json)"
        "create table cb1 (ts timestamp, v int, c2 bool, c3 varchar(10))",
    )?;
    taos.query(
        // "create stable if not exists st1(ts timestamp, v int) tags(jt json)"
        "alter table cb1 add column c4 nchar(10)",
    )?;
    taos.query(
        // "create stable if not exists st1(ts timestamp, v int) tags(jt json)"
        "alter table cb1 drop column c4",
    )?;

    taos.query("alter table cb1 modify column c3 varchar(100)")?;
    taos.query("alter table cb1 rename column c2 n2")?;

    taos.query(format!("create topic {db} with meta as database {db}"))?;

    taos.query(format!("drop database if exists {db}2"))?;
    taos.query(format!("create database {db}2"))?;
    taos.query(format!("use {db}2"))?;

    let builder =
        TmqBuilder::from_dsn("taos://localhost:6030/db?group.id=5&auto.offset.reset=earliest")?;
    let mut consumer = builder.build()?;

    consumer.subscribe([db])?;

    tracing::trace!("polling start");

    for message in consumer.iter_with_timeout(Timeout::from_secs(1)) {
        let (offset, msg) = message?;
        tracing::debug!("offset: {:?}", offset);

        match msg {
            MessageSet::Meta(meta) => {
                let json = meta.to_json();
                tracing::debug!("json: {:?}", json);
                taos.write_raw_meta(&meta.as_raw_meta()?)?;
                // taos.w
            }
            MessageSet::Data(data) => {
                for raw in data {
                    let raw = raw?;
                    let (_nrows, _ncols) = (raw.nrows(), raw.ncols());
                    for col in raw.columns() {
                        for value in col {
                            print!("{}\t", value);
                        }
                    }
                    println!();
                }
            }
            MessageSet::MetaData(meta, data) => {
                let json = meta.to_json();
                dbg!(json);
                taos.write_raw_meta(&meta.as_raw_meta()?)?;
                for raw in data {
                    let raw = raw?;
                    let (_nrows, _ncols) = (raw.nrows(), raw.ncols());
                    for col in raw.columns() {
                        for value in col {
                            print!("{}\t", value);
                        }
                    }
                    println!();
                }
            }
        }

        let _ = consumer.commit(offset);
    }

    consumer.unsubscribe();

    let mut query = taos.query("describe stb1")?;
    for row in query.rows() {
        let raw = row?;
        tracing::debug!("raw: {:?}", raw);
    }

    taos.query("drop database tmq_meta2")?;
    taos.query("drop topic tmq_meta").unwrap();
    taos.query("drop database tmq_meta")?;
    Ok(())
}

#[test]
fn test_tmq_meta_sync() -> anyhow::Result<()> {
    use taos_query::prelude::sync::*;
    // pretty_env_logger::formatted_builder()
    //     .filter_level(tracing::log::LevelFilter::Debug)
    //     .init();

    let taos = taos_optin::TaosBuilder::from_dsn("taos:///")?.build()?;
    taos.exec_many([
        "drop topic if exists sys_tmq_meta_sync",
        "drop database if exists sys_tmq_meta_sync",
        "create database sys_tmq_meta_sync vgroups 1",
        "use sys_tmq_meta_sync",
        "show databases",
        "select database()",
        // kind 1: create super table using all types
        "create table stb1(ts timestamp, c1 bool, c2 tinyint, c3 smallint, c4 int, c5 bigint,\
        c6 timestamp, c7 float, c8 double, c9 varchar(10), c10 nchar(16),\
        c11 tinyint unsigned, c12 smallint unsigned, c13 int unsigned, c14 bigint unsigned)\
        tags(t1 json)",
        "describe stb1",
        // kind 2: create child table with json tag
        "create table tb0 using stb1 tags('{\"name\":\"value\"}')",
        "create table tb1 using stb1 tags(NULL)",
        "insert into tb0 values(now, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL)
        tb1 values(now, true, -2, -3, -4, -5, \
        '2022-02-02 02:02:02.222', -0.1, -0.12345678910, 'abc 和我', 'Unicode + 涛思',\
        254, 65534, 1, 1)",
        // kind 3: create super table with all types except json (especially for tags)
        "create table stb2(ts timestamp, c1 bool, c2 tinyint, c3 smallint, c4 int, c5 bigint,\
        c6 timestamp, c7 float, c8 double, c9 varchar(10), c10 nchar(10),\
        c11 tinyint unsigned, c12 smallint unsigned, c13 int unsigned, c14 bigint unsigned)\
        tags(t1 bool, t2 tinyint, t3 smallint, t4 int, t5 bigint,\
        t6 timestamp, t7 float, t8 double, t9 varchar(10), t10 nchar(16),\
        t11 tinyint unsigned, t12 smallint unsigned, t13 int unsigned, t14 bigint unsigned)",
        // kind 4: create child table with all types except json
        "create table tb2 using stb2 tags(true, -2, -3, -4, -5, \
        '2022-02-02 02:02:02.222', -0.1, -0.12345678910, 'abc 和我', 'Unicode + 涛思',\
        254, 65534, 1, 1)",
        "create table tb3 using stb2 tags( NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL)",
        // kind 5: create common table
        "create table `table` (ts timestamp, v int)",
        // kind 6: column in super table
        "alter table stb1 add column new1 bool",
        "alter table stb1 add column new2 tinyint",
        "alter table stb1 add column new10 nchar(16)",
        "alter table stb1 modify column new10 nchar(32)",
        "alter table stb1 drop column new10",
        "alter table stb1 drop column new2",
        "alter table stb1 drop column new1",
        // kind 7: add tag in super table
        "alter table `stb2` add tag new1 bool",
        "alter table `stb2` rename tag new1 new1_new",
        "alter table `stb2` modify tag t10 nchar(32)",
        "alter table `stb2` drop tag new1_new",
        // kind 8: column in common table
        "alter table `table` add column new1 bool",
        "alter table `table` add column new2 tinyint",
        "alter table `table` add column new10 nchar(16)",
        "alter table `table` modify column new10 nchar(32)",
        "alter table `table` rename column new10 new10_new",
        "alter table `table` drop column new10_new",
        "alter table `table` drop column new2",
        "alter table `table` drop column new1",
        // kind 9: drop normal table
        "drop table `table`",
        // kind 10: drop child table
        "drop table `tb2`, `tb1`",
        // kind 11: drop super table
        "drop table `stb2`",
        "drop table `stb1`",
        "create topic if not exists sys_tmq_meta_sync with meta as database sys_tmq_meta_sync",
    ])?;

    taos.exec_many([
        "drop database if exists sys_tmq_meta_sync2",
        "create database if not exists sys_tmq_meta_sync2",
        "use sys_tmq_meta_sync2",
    ])?;

    let builder = TmqBuilder::from_dsn(
        "taos://localhost:6030?group.id=10&timeout=1000ms&auto.offset.reset=earliest",
    )?;
    let mut consumer = builder.build()?;
    consumer.subscribe(["sys_tmq_meta_sync"])?;

    let iter = consumer.iter_with_timeout(Timeout::from_millis(500));

    for msg in iter {
        let (offset, message) = msg?;
        // Offset contains information for topic name, database name and vgroup id,
        //  similar to kafka topic/partition/offset.
        let _ = offset.topic();
        let _ = offset.database();
        let _ = offset.vgroup_id();

        // Different to kafka message, TDengine consumer would consume two kind of messages.
        //
        // 1. meta
        // 2. data
        match message {
            MessageSet::Meta(meta) => {
                let raw = meta.as_raw_meta()?;
                taos.write_raw_meta(&raw)?;

                let json = meta.as_json_meta()?;
                for json in json {
                    match &json {
                        taos_query::common::MetaUnit::Create(m) => match m {
                            taos_query::common::MetaCreate::Super {
                                table_name,
                                columns: _,
                                tags: _,
                            } => {
                                let _desc = taos.describe(table_name.as_str())?;
                                // dbg!(_desc);
                            }
                            taos_query::common::MetaCreate::Child {
                                table_name,
                                using: _,
                                tags: _,
                                tag_num: _,
                            } => {
                                let _desc = taos.describe(table_name.as_str())?;
                                // dbg!(_desc);
                            }
                            taos_query::common::MetaCreate::Normal {
                                table_name,
                                columns: _,
                            } => {
                                let _desc = taos.describe(table_name.as_str())?;
                                // dbg!(_desc);
                            }
                        },
                        _ => (),
                    }

                    // meta data can be write to an database seamlessly by raw or json (to sql).
                    let sql = json.to_string();
                    tracing::debug!("sql: {}", sql);
                    if let Err(err) = taos.exec(sql) {
                        match err.code() {
                            Code::TAG_ALREADY_EXIST => tracing::trace!("tag already exists"),
                            Code::TAG_NOT_EXIST => tracing::trace!("tag not exist"),
                            Code::COLUMN_EXISTS => tracing::trace!("column already exists"),
                            Code::COLUMN_NOT_EXIST => tracing::trace!("column not exists"),
                            Code::INVALID_COLUMN_NAME => tracing::trace!("invalid column name"),
                            Code::MODIFIED_ALREADY => tracing::trace!("modified already done"),
                            Code::TABLE_NOT_EXIST => tracing::trace!("table does not exists"),
                            Code::STABLE_NOT_EXIST => tracing::trace!("stable does not exists"),
                            Code::INVALID_ROW_BYTES => tracing::trace!("invalid row bytes"),
                            Code::DUPLICATED_COLUMN_NAMES => {
                                tracing::trace!("duplicated column names")
                            }
                            Code::NO_COLUMN_CAN_BE_DROPPED => {
                                tracing::trace!("no column can be dropped")
                            }
                            _ => {
                                tracing::error!("{}", err);
                            }
                        }
                    }
                }
            }
            MessageSet::Data(data) => {
                // data message may have more than one data block for various tables.
                for block in data {
                    let block = block?;
                    // let block = block?;
                    dbg!(block.table_name());
                    dbg!(block);
                }
            }
            _ => (),
        }
        consumer.commit(offset)?;
    }

    consumer.unsubscribe();

    taos.exec_many([
        "drop database sys_tmq_meta_sync2",
        "drop topic sys_tmq_meta_sync",
        "drop database sys_tmq_meta_sync",
    ])?;
    Ok(())
}

#[tokio::test]
async fn test_tmq_meta() -> anyhow::Result<()> {
    // use futures::TryStreamExt;
    use taos_query::prelude::*;

    // pretty_env_logger::formatted_builder()
    //     .filter_level(tracing::log::LevelFilter::Debug)
    //     .init();

    let taos = taos_optin::TaosBuilder::from_dsn("taos:///")?
        .build()
        .await?;
    taos.exec_many([
        "drop topic if exists sys_tmq_meta",
        "drop database if exists sys_tmq_meta",
        "create database sys_tmq_meta",
        "use sys_tmq_meta",
        // kind 1: create super table using all types
        "create table stb1(ts timestamp, c1 bool, c2 tinyint, c3 smallint, c4 int, c5 bigint,\
        c6 timestamp, c7 float, c8 double, c9 varchar(10), c10 nchar(16),\
        c11 tinyint unsigned, c12 smallint unsigned, c13 int unsigned, c14 bigint unsigned)\
        tags(t1 json)",
        // kind 2: create child table with json tag
        "create table tb0 using stb1 tags('{\"name\":\"value\"}')",
        "create table tb1 using stb1 tags(NULL)",
        "insert into tb0 values(now, NULL, NULL, NULL, NULL, NULL, \
        NULL, NULL, NULL, NULL, NULL, \
        NULL, NULL, NULL, NULL) \
        tb1 values(now, true, -2, -3, -4, -5, \
        '2022-02-02 02:02:02.222', -0.1, -0.12345678910, 'abc 和我', 'Unicode + 涛思',\
        254, 65534, 1, 1)",
        // kind 3: create super table with all types except json (especially for tags)
        "create table stb2(ts timestamp, c1 bool, c2 tinyint, c3 smallint, c4 int, c5 bigint,\
        c6 timestamp, c7 float, c8 double, c9 varchar(10), c10 nchar(10),\
        c11 tinyint unsigned, c12 smallint unsigned, c13 int unsigned, c14 bigint unsigned)\
        tags(t1 bool, t2 tinyint, t3 smallint, t4 int, t5 bigint,\
        t6 timestamp, t7 float, t8 double, t9 varchar(10), t10 nchar(16),\
        t11 tinyint unsigned, t12 smallint unsigned, t13 int unsigned, t14 bigint unsigned)",
        // kind 4: create child table with all types except json
        "create table tb2 using stb2 tags(true, -2, -3, -4, -5, \
        '2022-02-02 02:02:02.222', -0.1, -0.12345678910, 'abc 和我', 'Unicode + 涛思',\
        254, 65534, 1, 1)",
        "create table tb3 using stb2 tags( NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL)",
        "insert into tb4 using stb2 tags(false, -2, -3, -4, -5, \
        '2022-02-02 02:02:02.222', -0.1, -0.12345678910, 'abc 和我', 'Unicode + 涛思',\
        254, 65534, 1, 1)  (ts, c1) values (now, false)",
        // kind 5: create common table
        "create table `table` (ts timestamp, v int)",
        // kind 6: column in super table
        "alter table stb1 add column new1 bool",
        "alter table stb1 add column new2 tinyint",
        "alter table stb1 add column new10 nchar(16)",
        "alter table stb1 modify column new10 nchar(32)",
        "alter table stb1 drop column new10",
        "alter table stb1 drop column new2",
        "alter table stb1 drop column new1",
        // kind 7: add tag in super table
        "alter table `stb2` add tag new1 bool",
        "alter table `stb2` rename tag new1 new1_new",
        "alter table `stb2` modify tag t10 nchar(32)",
        "alter table `stb2` drop tag new1_new",
        // kind 8: column in common table
        "alter table `table` add column new1 bool",
        "alter table `table` add column new2 tinyint",
        "alter table `table` add column new10 nchar(16)",
        "alter table `table` modify column new10 nchar(32)",
        "alter table `table` rename column new10 new10_new",
        "alter table `table` drop column new10_new",
        "alter table `table` drop column new2",
        "alter table `table` drop column new1",
        // kind 9: drop normal table
        "drop table `table`",
        // kind 10: drop child table
        "drop table `tb2`,`tb1`",
        // kind 11: drop super table
        // "drop table `stb2`",
        // "drop table `stb1`",
        "create topic if not exists sys_tmq_meta with meta as database sys_tmq_meta",
    ])
    .await?;

    taos.exec_many([
        "drop database if exists sys_tmq_meta2",
        "create database if not exists sys_tmq_meta2",
        "use sys_tmq_meta2",
    ])
    .await?;

    let builder =
        TmqBuilder::from_dsn("taos:///?group.id=10&timeout=1000ms&auto.offset.reset=earliest")?;
    let mut consumer = builder.build().await?;
    consumer.subscribe(["sys_tmq_meta"]).await?;

    consumer
        .stream_with_timeout(Timeout::from_millis(500))
        .try_for_each(|(offset, message)| async {
            // Offset contains information for topic name, database name and vgroup id,
            //  similar to kafka topic/partition/offset.
            let _ = offset.topic();
            let _ = offset.database();
            let _ = offset.vgroup_id();

            // Different to kafka message, TDengine consumer would consume two kind of messages.
            //
            // 1. meta
            // 2. data
            match message {
                MessageSet::Meta(meta) => {
                    let raw = meta.as_raw_meta().await?;
                    taos.write_raw_meta(&raw).await?;

                    // meta data can be write to an database seamlessly by raw or json (to sql).
                    let json = meta.as_json_meta().await?;
                    // dbg!(json);
                    for meta in json {
                        let sql = meta.to_string();
                        tracing::debug!("sql: {}", &sql);
                        if let Err(err) = taos.exec(sql).await {
                            match err.code() {
                                Code::TAG_ALREADY_EXIST => {
                                    tracing::trace!("tag already exists")
                                }
                                Code::TAG_NOT_EXIST => tracing::trace!("tag not exist"),
                                Code::COLUMN_EXISTS => tracing::trace!("column already exists"),
                                Code::COLUMN_NOT_EXIST => tracing::trace!("column not exists"),
                                Code::INVALID_COLUMN_NAME => {
                                    tracing::trace!("invalid column name")
                                }
                                Code::MODIFIED_ALREADY => {
                                    tracing::trace!("modified already done")
                                }
                                Code::TABLE_NOT_EXIST => {
                                    tracing::trace!("table does not exists")
                                }
                                Code::STABLE_NOT_EXIST => {
                                    tracing::trace!("stable does not exists")
                                }
                                Code::INVALID_ROW_BYTES => tracing::trace!("invalid row bytes"),
                                Code::DUPLICATED_COLUMN_NAMES => {
                                    tracing::trace!("duplicated column names")
                                }
                                Code::NO_COLUMN_CAN_BE_DROPPED => {
                                    tracing::trace!("no column can be dropped")
                                }
                                _ => {
                                    tracing::error!("{}", err);
                                }
                            }
                        }
                    }
                }
                MessageSet::Data(mut data) => {
                    // data message may have more than one data block for various tables.
                    while let Some(_data) = data.next().transpose()? {
                        // dbg!(data.table_name());
                        // dbg!(data);
                    }
                }
                _ => (),
            }
            consumer.commit(offset).await?;
            Ok(())
        })
        .await?;

    consumer.unsubscribe().await;

    taos.exec_many([
        "drop database sys_tmq_meta2",
        "drop topic sys_tmq_meta",
        "drop database sys_tmq_meta",
    ])
    .await?;
    Ok(())
}
