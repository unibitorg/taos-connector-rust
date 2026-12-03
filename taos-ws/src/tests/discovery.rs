mod cases {
    use super::super::*;

    #[test]
    fn test_adapter_ha_build_conn_request_list_instances() -> Result<(), anyhow::Error> {
        let builder = TaosBuilder::from_dsn("ws://localhost:6041")?;
        assert_eq!(builder.build_conn_request().list_instances, None);

        let builder = TaosBuilder::from_dsn("ws://localhost:6041?adapter_ha=false")?;
        assert_eq!(builder.build_conn_request().list_instances, None);

        let builder = TaosBuilder::from_dsn("ws://localhost:6041?adapter_ha=")?;
        assert_eq!(builder.build_conn_request().list_instances, None);

        let builder = TaosBuilder::from_dsn("ws://localhost:6041?adapter_ha=invalid")?;
        assert_eq!(builder.build_conn_request().list_instances, None);

        let builder = TaosBuilder::from_dsn("ws://localhost:6041?adapter_ha=true")?;
        assert_eq!(builder.build_conn_request().list_instances, Some(true));

        builder.instances_fetched.store(true, Ordering::Release);
        assert_eq!(builder.build_conn_request().list_instances, Some(false));

        Ok(())
    }

    #[test]
    fn test_adapter_ha_from_dsn_inherits_global_cluster_instances() -> Result<(), anyhow::Error> {
        let registry = ClusterRegistry::global();
        registry.update_cluster(&[
            "ha-builder-inherit-a.example:6041".to_string(),
            "ha-builder-inherit-b.example:6041".to_string(),
            "ha-builder-inherit-c.example:6041".to_string(),
        ]);

        let builder =
            TaosBuilder::from_dsn("ws://ha-builder-inherit-b.example:6041?adapter_ha=true")?;
        let addrs = builder.addrs.read().unwrap().clone();

        assert_eq!(addrs.len(), 3);
        assert!(addrs.contains(&"ha-builder-inherit-a.example:6041".to_string()));
        assert!(addrs.contains(&"ha-builder-inherit-b.example:6041".to_string()));
        assert!(addrs.contains(&"ha-builder-inherit-c.example:6041".to_string()));

        Ok(())
    }

    #[test]
    fn test_adapter_ha_false_does_not_read_global_cluster_instances() -> Result<(), anyhow::Error> {
        let registry = ClusterRegistry::global();
        registry.update_cluster(&[
            "ha-builder-disabled-a.example:6041".to_string(),
            "ha-builder-disabled-b.example:6041".to_string(),
        ]);

        let builder = TaosBuilder::from_dsn("ws://ha-builder-disabled-b.example:6041")?;
        assert_eq!(
            builder.addrs.read().unwrap().as_slice(),
            ["ha-builder-disabled-b.example:6041"]
        );

        Ok(())
    }

    #[test]
    fn test_adapter_ha_merge_instances_updates_global_cluster() -> Result<(), anyhow::Error> {
        let builder =
            TaosBuilder::from_dsn("ws://ha-builder-merge-a.example:6041?adapter_ha=true")?;

        builder.merge_instances(vec![
            "ha-builder-merge-a.example:6041".to_string(),
            "ha-builder-merge-b.example:6041".to_string(),
        ]);

        let second = TaosBuilder::from_dsn("ws://ha-builder-merge-b.example:6041?adapter_ha=true")?;
        let addrs = second.addrs.read().unwrap().clone();

        assert_eq!(addrs.len(), 2);
        assert!(addrs.contains(&"ha-builder-merge-a.example:6041".to_string()));
        assert!(addrs.contains(&"ha-builder-merge-b.example:6041".to_string()));

        Ok(())
    }

    #[test]
    fn test_adapter_ha_merge_instances_uses_discovered_instances_without_active_addr_anchor(
    ) -> Result<(), anyhow::Error> {
        let builder =
            TaosBuilder::from_dsn("ws://ha-builder-anchor-a.example:6041?adapter_ha=true")?;

        builder.merge_instances(vec!["ha-builder-anchor-b.example:6041".to_string()]);
        let discovered_seed =
            TaosBuilder::from_dsn("ws://ha-builder-anchor-b.example:6041?adapter_ha=true")?;
        let original_seed =
            TaosBuilder::from_dsn("ws://ha-builder-anchor-a.example:6041?adapter_ha=true")?;
        let discovered_addrs = discovered_seed.addrs.read().unwrap().clone();
        let original_addrs = original_seed.addrs.read().unwrap().clone();

        assert_eq!(
            discovered_addrs,
            ["ha-builder-anchor-b.example:6041".to_string()]
        );
        assert_eq!(
            original_addrs,
            ["ha-builder-anchor-a.example:6041".to_string()]
        );

        Ok(())
    }

    #[test]
    fn test_adapter_ha_from_dsn_dead_seed_does_not_pollute_registry() -> Result<(), anyhow::Error> {
        let registry = ClusterRegistry::global();
        registry.update_cluster(&[
            "ha-builder-degrade-real-a.example:6041".to_string(),
            "ha-builder-degrade-real-b.example:6041".to_string(),
        ]);

        let dead_only =
            TaosBuilder::from_dsn("ws://ha-builder-degrade-dead.example:6041?adapter_ha=true")?;
        assert_eq!(
            dead_only.addrs.read().unwrap().as_slice(),
            ["ha-builder-degrade-dead.example:6041"]
        );

        let builder = TaosBuilder::from_dsn(
            "ws://ha-builder-degrade-dead.example:6041,ha-builder-degrade-real-a.example:6041?adapter_ha=true",
        )?;
        let addrs = builder.addrs.read().unwrap().clone();
        assert_eq!(addrs.len(), 3);
        assert!(addrs.contains(&"ha-builder-degrade-dead.example:6041".to_string()));
        assert!(addrs.contains(&"ha-builder-degrade-real-a.example:6041".to_string()));
        assert!(addrs.contains(&"ha-builder-degrade-real-b.example:6041".to_string()));
        assert_eq!(
            registry.expand_endpoints(&[
                "ha-builder-degrade-dead.example:6041".to_string(),
                "ha-builder-degrade-real-a.example:6041".to_string()
            ]),
            [
                "ha-builder-degrade-dead.example:6041".to_string(),
                "ha-builder-degrade-real-a.example:6041".to_string(),
                "ha-builder-degrade-real-b.example:6041".to_string(),
            ]
        );

        Ok(())
    }

    #[test]
    fn test_adapter_ha_concurrent_first_merges_from_different_seeds_do_not_split_registry(
    ) -> Result<(), anyhow::Error> {
        let builders = Arc::new([
            TaosBuilder::from_dsn("ws://ha-builder-concurrent-a.example:6041?adapter_ha=true")?,
            TaosBuilder::from_dsn("ws://ha-builder-concurrent-b.example:6041?adapter_ha=true")?,
        ]);

        let handles: Vec<_> = (0..2)
            .map(|idx| {
                let builders = Arc::clone(&builders);
                thread::spawn(move || {
                    builders[idx].merge_instances(vec![
                        "ha-builder-concurrent-a.example:6041".to_string(),
                        "ha-builder-concurrent-b.example:6041".to_string(),
                        "ha-builder-concurrent-c.example:6041".to_string(),
                    ]);
                })
            })
            .collect();

        for handle in handles {
            handle.join().unwrap();
        }

        let inherited =
            TaosBuilder::from_dsn("ws://ha-builder-concurrent-c.example:6041?adapter_ha=true")?;
        let addrs = inherited.addrs.read().unwrap().clone();

        assert_eq!(addrs.len(), 3);
        assert!(addrs.contains(&"ha-builder-concurrent-a.example:6041".to_string()));
        assert!(addrs.contains(&"ha-builder-concurrent-b.example:6041".to_string()));
        assert!(addrs.contains(&"ha-builder-concurrent-c.example:6041".to_string()));

        Ok(())
    }

    #[test]
    fn test_adapter_ha_from_dsn_multi_cluster_seed_degrades_to_original_seeds(
    ) -> Result<(), anyhow::Error> {
        let registry = ClusterRegistry::global();
        registry.update_cluster(&["ha-builder-multi-a.example:6041".to_string()]);
        registry.update_cluster(&["ha-builder-multi-b.example:6041".to_string()]);

        let builder = TaosBuilder::from_dsn(
            "ws://ha-builder-multi-a.example:6041,ha-builder-multi-b.example:6041?adapter_ha=true",
        )?;
        let mut addrs = builder.addrs.read().unwrap().clone();
        addrs.sort();

        assert_eq!(
            addrs,
            [
                "ha-builder-multi-a.example:6041".to_string(),
                "ha-builder-multi-b.example:6041".to_string(),
            ]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_adapter_ha_connect_and_disable_next_fetch() -> Result<(), anyhow::Error> {
        let builder = TaosBuilder::from_dsn("ws://localhost:6041?adapter_ha=true")?;

        let taos = builder.build().await?;
        taos.exec("select server_version()").await?;

        assert!(builder.instances_fetched.load(Ordering::Acquire));
        assert_eq!(builder.build_conn_request().list_instances, Some(false));

        let addrs_after_first = builder.addrs.read().unwrap().clone();
        assert!(!addrs_after_first.is_empty());
        assert!(addrs_after_first
            .iter()
            .all(|addr| is_valid_host_port(addr)));

        let mut deduped = addrs_after_first.clone();
        deduped.sort_unstable();
        deduped.dedup();
        assert_eq!(deduped.len(), addrs_after_first.len());

        let discovered_addrs: Vec<String> = addrs_after_first
            .iter()
            .filter(|addr| addr.as_str() != "localhost:6041")
            .cloned()
            .collect();
        let registry_expected = if discovered_addrs.is_empty() {
            addrs_after_first.clone()
        } else {
            discovered_addrs
        };
        let registry_seed = registry_expected[0].clone();
        let registry_addrs =
            ClusterRegistry::global().expand_endpoints(std::slice::from_ref(&registry_seed));
        for addr in &registry_expected {
            assert!(registry_addrs.contains(addr));
        }

        let inherited_builder =
            TaosBuilder::from_dsn(format!("ws://{registry_seed}?adapter_ha=true"))?;
        let inherited_addrs = inherited_builder.addrs.read().unwrap().clone();
        for addr in &registry_expected {
            assert!(inherited_addrs.contains(addr));
        }

        let _ = builder.build().await?;
        let addrs_after_second = builder.addrs.read().unwrap().clone();
        assert_eq!(addrs_after_second, addrs_after_first);

        Ok(())
    }

    #[test]
    fn test_merge_instances_no_new_entries_keeps_addresses() -> Result<(), anyhow::Error> {
        let builder = TaosBuilder::from_dsn("ws://ha-merge-no-new-a.example:6041?adapter_ha=true")?;
        let before = builder.addrs.read().unwrap().clone();

        builder.merge_instances(vec![
            before[0].clone(),
            "ha-merge-no-new-invalid".to_string(),
            "ha-merge-no-new-zero.example:0".to_string(),
            "invalid:port".to_string(),
        ]);

        let after = builder.addrs.read().unwrap().clone();
        assert_eq!(after, before);

        Ok(())
    }

    #[tokio::test]
    async fn test_merge_instances_filters_invalid_and_duplicates() -> Result<(), anyhow::Error> {
        let builder = TaosBuilder::from_dsn("ws://ha-merge-filter-a.example:6041?adapter_ha=true")?;
        let initial_addrs = builder.addrs.read().unwrap().clone();

        builder.merge_instances(vec![
            initial_addrs[0].clone(),
            "ha-merge-filter-b.example:6041".to_string(),
            "ha-merge-filter-b.example:6041".to_string(),
            "127.0.0.1".to_string(),
            ":6041".to_string(),
            "localhost:abc".to_string(),
            "localhost:0".to_string(),
            "localhost:65536".to_string(),
            "evil.com/path:6041".to_string(),
            "evil.com?x=1:6041".to_string(),
            "user@evil.com:6041".to_string(),
            "a b:6041".to_string(),
            "::1:6041".to_string(),
            "[::1:6041".to_string(),
            "ha-merge-filter-c.example:6041".to_string(),
            "[::1]:6041".to_string(),
        ]);

        let addrs = builder.addrs.read().unwrap().clone();
        assert!(addrs.contains(&initial_addrs[0]));
        assert!(addrs.contains(&"ha-merge-filter-b.example:6041".to_string()));
        assert!(addrs.contains(&"ha-merge-filter-c.example:6041".to_string()));
        assert!(addrs.contains(&"[::1]:6041".to_string()));
        assert_eq!(
            addrs
                .iter()
                .filter(|addr| addr.as_str() == "ha-merge-filter-b.example:6041")
                .count(),
            1
        );
        assert!(!addrs.iter().any(|addr| addr == "127.0.0.1"));
        assert!(!addrs.iter().any(|addr| addr == ":6041"));
        assert!(!addrs.iter().any(|addr| addr == "localhost:abc"));
        assert!(!addrs.iter().any(|addr| addr == "localhost:0"));
        assert!(!addrs.iter().any(|addr| addr == "localhost:65536"));
        assert!(!addrs.iter().any(|addr| addr == "evil.com/path:6041"));
        assert!(!addrs.iter().any(|addr| addr == "evil.com?x=1:6041"));
        assert!(!addrs.iter().any(|addr| addr == "user@evil.com:6041"));
        assert!(!addrs.iter().any(|addr| addr == "a b:6041"));
        assert!(!addrs.iter().any(|addr| addr == "::1:6041"));
        assert!(!addrs.iter().any(|addr| addr == "[::1:6041"));

        Ok(())
    }

    #[test]
    fn test_is_valid_host_port_cases() {
        assert!(is_valid_host_port("localhost:6041"));
        assert!(is_valid_host_port("127.0.0.1:1"));
        assert!(is_valid_host_port("[::1]:6041"));
        assert!(!is_valid_host_port("localhost"));
        assert!(!is_valid_host_port(":6041"));
        assert!(!is_valid_host_port("localhost:0"));
        assert!(!is_valid_host_port("localhost:65536"));
        assert!(!is_valid_host_port("localhost:abc"));
        assert!(!is_valid_host_port("evil.com/path:6041"));
        assert!(!is_valid_host_port("evil.com?x=1:6041"));
        assert!(!is_valid_host_port("user@evil.com:6041"));
        assert!(!is_valid_host_port("a b:6041"));
        assert!(!is_valid_host_port("::1:6041"));
        assert!(!is_valid_host_port("[::1:6041"));
    }
}
