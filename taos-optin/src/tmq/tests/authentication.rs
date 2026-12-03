mod cases {
    use super::super::*;

    #[cfg(feature = "test-enterprise")]
    #[test]
    fn test_connect_with_token() -> anyhow::Result<()> {
        use crate::tmq::{Data, Meta};
        use std::sync::mpsc;
        use std::thread;
        use taos_query::prelude::sync::*;
        use taos_query::util::test_utils::test_username;

        let taos = crate::TaosBuilder::from_dsn("taos://localhost:6030")?.build()?;
        taos.exec_many([
            "drop token if exists token_1772592400",
            "drop topic if exists topic_1772592400",
            "drop database if exists test_1772592400",
            "create database test_1772592400",
            "create topic topic_1772592400 as database test_1772592400",
            "use test_1772592400",
            "create table t0 (ts timestamp, c1 int)",
        ])?;

        let mut rs = taos.query(format!(
            "create token token_1772592400 from user {}",
            test_username()
        ))?;
        let mut rows: Vec<String> = rs.deserialize().try_collect()?;
        assert_eq!(rows.len(), 1);
        let token = rows.remove(0);

        let num = 100;
        let (msg_tx, msg_rx) = mpsc::channel::<(MessageSet<Meta, Data>, mpsc::Sender<bool>)>();

        let cnt_handle = thread::spawn(move || -> anyhow::Result<()> {
            let mut cnt = 0;
            while let Ok((mut msg, done_tx)) = msg_rx.recv() {
                if let Some(data) = msg.data() {
                    while let Some(block) = data.fetch_raw_block()? {
                        cnt += block.nrows();
                    }
                }
                if cnt >= num {
                    let _ = done_tx.send(true);
                    break;
                } else {
                    let _ = done_tx.send(false);
                }
            }
            assert_eq!(cnt, num);
            Ok(())
        });

        let poll_handle = thread::spawn(move || -> anyhow::Result<()> {
            let tmq = TmqBuilder::from_dsn(format!(
                "taos://invalid_user:invalid_pass@localhost:6030?group.id=3836&auto.offset.reset=earliest&bearer_token={token}"
            ))?;
            let mut consumer = tmq.build()?;
            consumer.subscribe(["topic_1772592400"])?;

            let timeout = Timeout::from_secs(5);

            loop {
                if let Some((offset, message)) = consumer.recv_timeout(timeout)? {
                    let (done_tx, done_rx) = mpsc::channel();
                    msg_tx.send((message, done_tx))?;
                    if done_rx.recv()? {
                        break;
                    }
                    consumer.commit(offset)?;
                }
            }

            consumer.unsubscribe();

            Ok(())
        });

        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;

        let mut sql = "insert into t0 values ".to_string();
        for i in 0..num {
            sql.push_str(&format!("({}, {}), ", ts + i as i64, i));
        }

        taos.exec(sql)?;

        poll_handle.join().unwrap()?;
        cnt_handle.join().unwrap()?;

        std::thread::sleep(std::time::Duration::from_secs(3));

        taos.exec_many([
            "drop token if exists token_1772592400",
            "drop topic if exists topic_1772592400",
            "drop database if exists test_1772592400",
        ])?;

        Ok(())
    }

    #[cfg(feature = "test-enterprise")]
    #[test]
    fn test_connect_with_invalid_token() -> anyhow::Result<()> {
        use taos_query::prelude::sync::*;

        let taos = crate::TaosBuilder::from_dsn("taos://localhost:6030")?.build()?;
        taos.exec_many([
            "drop topic if exists topic_1772593323",
            "drop database if exists test_1772593323",
            "create database test_1772593323",
            "create topic topic_1772593323 as database test_1772593323",
        ])?;

        let tmq = TmqBuilder::from_dsn(
            "taos://invalid_user:invalid_pass@localhost:6030?group.id=1512&td.connect.token=invalid_token"
        )?;
        let err = tmq.build().unwrap_err();
        assert!(err.to_string().contains("Invalid token"));

        let tmq = TmqBuilder::from_dsn(
            "taos://invalid_user:invalid_pass@localhost:6030?group.id=7265&bearer_token=invalid_token"
        )?;
        let err = tmq.build().unwrap_err();
        assert!(err.to_string().contains("Invalid token"));

        let tmq = TmqBuilder::from_dsn(
            "taos://invalid_user:invalid_pass@localhost:6030?group.id=7363&bearerToken=invalid_token"
        )?;
        let err = tmq.build().unwrap_err();
        assert!(err.to_string().contains("Invalid token"));

        let tmq = TmqBuilder::from_dsn(
            "taos://invalid_user:invalid_pass@localhost:6030?group.id=7363&bearerToken=",
        )?;
        let err = tmq.build().unwrap_err();
        assert!(err.to_string().contains("Invalid token"));

        std::thread::sleep(std::time::Duration::from_secs(3));

        taos.exec_many([
            "drop topic if exists topic_1772593323",
            "drop database if exists test_1772593323",
        ])?;

        Ok(())
    }

    #[cfg(feature = "test-enterprise")]
    #[test]
    fn test_token_priority() -> anyhow::Result<()> {
        use taos_query::prelude::sync::*;
        use taos_query::util::test_utils::test_username;

        let taos = crate::TaosBuilder::from_dsn("taos://localhost:6030")?.build()?;
        taos.exec_many([
            "drop token if exists token_1772593616",
            "drop topic if exists topic_1772593616",
            "drop database if exists test_1772593616",
            "create database test_1772593616",
            "create topic topic_1772593616 as database test_1772593616",
        ])?;

        let mut rs = taos.query(format!(
            "create token token_1772593616 from user {}",
            test_username()
        ))?;
        let mut rows: Vec<String> = rs.deserialize().try_collect()?;
        assert_eq!(rows.len(), 1);
        let token = rows.remove(0);

        let tmq = TmqBuilder::from_dsn(format!(
            "taos://invalid_user:invalid_pass@localhost:6030?group.id=3731&td.connect.token={token}&bearer_token=invalid_token"
        ))?;
        let mut consumer = tmq.build()?;
        consumer.subscribe(["topic_1772593616"])?;
        consumer.unsubscribe();

        let tmq = TmqBuilder::from_dsn(format!(
            "taos://invalid_user:invalid_pass@localhost:6030?group.id=9823&td.connect.token={token}&bearerToken=invalid_token"
        ))?;
        let mut consumer = tmq.build()?;
        consumer.subscribe(["topic_1772593616"])?;
        consumer.unsubscribe();

        let tmq = TmqBuilder::from_dsn(format!(
            "taos://invalid_user:invalid_pass@localhost:6030?group.id=8222&bearerToken={token}&bearer_token=invalid_token"
        ))?;
        let mut consumer = tmq.build()?;
        consumer.subscribe(["topic_1772593616"])?;
        consumer.unsubscribe();

        let tmq = TmqBuilder::from_dsn(format!(
            "taos://invalid_user:invalid_pass@localhost:6030?group.id=9827&bearerToken={token}"
        ))?;
        let mut consumer = tmq.build()?;
        consumer.subscribe(["topic_1772593616"])?;
        consumer.unsubscribe();

        let tmq = TmqBuilder::from_dsn(format!(
            "taos://invalid_user:invalid_pass@localhost:6030?group.id=8371&bearer_token={token}"
        ))?;
        let mut consumer = tmq.build()?;
        consumer.subscribe(["topic_1772593616"])?;
        consumer.unsubscribe();

        std::thread::sleep(std::time::Duration::from_secs(3));

        taos.exec_many([
            "drop token if exists token_1772593616",
            "drop topic if exists topic_1772593616",
            "drop database if exists test_1772593616",
        ])?;

        Ok(())
    }
}
