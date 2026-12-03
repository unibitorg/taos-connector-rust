mod cases {
    use super::super::*;

    #[test]
    fn protocol() {
        let s = "taos://root@tcp(host1:6030,host2:6031)/db1";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                username: Some("root".to_string()),
                subject: Some("db1".to_string()),
                protocol: Some("tcp".to_string()),
                addresses: vec![Address::new("host1", 6030), Address::new("host2", 6031)],
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), "taos+tcp://root@host1:6030,host2:6031/db1");

        let s = "taos+tcp://root@host1:6030,host2:6031/db1";
        let dsn = Dsn::from_str(s).unwrap();
        assert_eq!(
            dsn,
            Dsn {
                driver: "taos".to_string(),
                username: Some("root".to_string()),
                subject: Some("db1".to_string()),
                protocol: Some("tcp".to_string()),
                addresses: vec![Address::new("host1", 6030), Address::new("host2", 6031)],
                ..Default::default()
            }
        );
        assert_eq!(dsn.to_string(), "taos+tcp://root@host1:6030,host2:6031/db1");
    }

    #[test]
    fn parse_taos_tmq() {
        let s = "taos://root:taosdata@localhost/aa23d04011eca42cf7d8c1dd05a37985?topics=aa23d04011eca42cf7d8c1dd05a37985&group.id=tg2";
        let _ = Dsn::from_str(s).unwrap();
    }

    #[test]
    fn tmq_ws_driver() {
        let dsn = Dsn::from_str("tmq+ws:///abc1?group.id=abc3&timeout=50ms").unwrap();
        assert_eq!(dsn.driver, "tmq");
        assert_eq!(dsn.to_string(), "tmq+ws:///abc1?group.id=abc3&timeout=50ms");
    }

    #[test]
    fn tmq_offset() {
        let dsn = Dsn::from_str("tmq+ws:///abc1?offset=10:20,11:40").unwrap();
        let offset = dsn.get("offset").unwrap();
        dbg!(&dsn);
        dbg!(&offset);
    }

    #[test]
    fn taosx_dsn_opc() {
        let dsn = format!(
            "opcua://{}?node_id_pattern={}&browse_name_pattern={}",
            "192.168.2.16:53530/OPCUA/SimulationServer", "^(?!.*_Error).+$", "^(?!.*_Error).+$"
        )
        .into_dsn()
        .unwrap();
        assert_eq!(dsn.driver, "opcua");
        assert_eq!(dsn.addresses.len(), 1);
        assert_eq!(dsn.addresses[0].host.as_deref().unwrap(), "192.168.2.16");
        assert_eq!(dsn.addresses[0].port.unwrap(), 53530);
        assert_eq!(dsn.subject.as_deref().unwrap(), "OPCUA/SimulationServer");
        assert_eq!(
            dsn.params.get("node_id_pattern").unwrap(),
            "^(?!.*_Error).+$"
        );
        assert_eq!(
            dsn.params.get("browse_name_pattern").unwrap(),
            "^(?!.*_Error).+$"
        );

        let dsn = "opcua://?certificate=@./tests/opc/certificate.crt"
            .into_dsn()
            .unwrap();
        assert!(dsn.subject.is_none());
        assert_eq!(
            dsn.get("certificate").unwrap(),
            "@./tests/opc/certificate.crt"
        );

        let dsn = "opcua://?certificate=@abc".into_dsn().unwrap();
        dbg!(&dsn);
        assert!(dsn.subject.is_none());
        assert!(dsn.addresses.is_empty());
        assert_eq!(dsn.get("certificate").unwrap(), "@abc");

        let dsn = "opcua://192.168.1.13:9092/abc/path?certificate=@abc"
            .into_dsn()
            .unwrap();
        dbg!(&dsn);
        assert_eq!(dsn.addresses[0].host.as_deref().unwrap(), "192.168.1.13");
        assert_eq!(dsn.addresses[0].port.unwrap(), 9092);
        assert_eq!(dsn.subject.as_deref().unwrap(), "abc/path");
        assert_eq!(dsn.get("certificate").unwrap(), "@abc");
    }

    #[test]
    fn taosx_dsn_kafka() {
        let dsn = Dsn::from_str("kafka://localhost:9092").unwrap();
        assert_eq!(dsn.addresses.len(), 1);
        assert_eq!(dsn.addresses[0].host.as_deref().unwrap(), "localhost");
        let dsn = Dsn::from_str("kafka://localhost:9092,192.168.1.92:9092").unwrap();
        assert_eq!(dsn.addresses.len(), 2);
        assert_eq!(dsn.addresses[0].host.as_deref().unwrap(), "localhost");
        assert_eq!(dsn.addresses[1].host.as_deref().unwrap(), "192.168.1.92");
        let dsn = Dsn::from_str("kafka://:9092,:9092").unwrap();
        assert_eq!(dsn.addresses.len(), 2);
        assert_eq!(dsn.addresses[0].port.unwrap(), 9092);
        assert_eq!(dsn.addresses[1].port.unwrap(), 9092);
        let dsn = Dsn::from_str("kafka://:9092").unwrap();
        assert_eq!(dsn.addresses.len(), 1);
        assert_eq!(dsn.addresses[0].port.unwrap(), 9092);

        let dsn = Dsn::from_str("kafka://:?topics=tp1,tp2").unwrap();
        assert_eq!(dsn.get("topics").unwrap(), "tp1,tp2");
        assert!(dsn.addresses.is_empty());
        assert!(dsn.subject.is_none());
        let dsn = Dsn::from_str("kafka://").unwrap();
        assert!(dsn.addresses.is_empty());
        assert!(dsn.subject.is_none());
    }
    #[test]
    fn taosx_dsn_mqtt() {
        let dsn = Dsn::from_str("mqtt://127.0.0.1:1884").unwrap();
        assert_eq!(dsn.addresses[0].host.as_deref().unwrap(), "127.0.0.1");
        assert_eq!(dsn.addresses[0].port.unwrap(), 1884);

        let dsn = Dsn::from_str("mqtt://127.0.0.1:").unwrap();
        assert_eq!(dsn.addresses[0].host.as_deref().unwrap(), "127.0.0.1");
        assert!(dsn.addresses[0].port.is_none());

        let dsn = Dsn::from_str("mqtt://:1883").unwrap();
        assert!(dsn.addresses[0].host.is_none());
        assert_eq!(dsn.addresses[0].port.unwrap(), 1883);

        let dsn = Dsn::from_str("mqtt://:").unwrap();
        assert!(dsn.addresses.is_empty());
    }

    #[test]
    fn taosx_csv_dsn() {
        let dsn = r#"csv:/data/test-csv?skip=0&has_header=true&new_file_notify=false&file_pattern=^\\?\\-\\*\\-\\[\\-\\]\\-[ab]\\-[^ef]\\-.\\-.*\\.csv$"#;
        let dsn = Dsn::from_str(dsn).unwrap();
        dbg!(&dsn);
        assert_eq!(dsn.driver, "csv");
        assert_eq!(dsn.path.as_deref().unwrap(), "/data/test-csv");
        assert_eq!(dsn.get("skip").unwrap(), "0");
        assert_eq!(dsn.get("has_header").unwrap(), "true");
        assert_eq!(dsn.get("new_file_notify").unwrap(), "false");
        assert_eq!(
            dsn.get("file_pattern").unwrap(),
            r#"^\\?\\-\\*\\-\\[\\-\\]\\-[ab]\\-[^ef]\\-.\\-.*\\.csv$"#,
        );
    }

    #[test]
    fn test_tls() {
        const TEST_CERT: &str = r"-----BEGIN CERTIFICATE-----
MIIDvTCCAqWgAwIBAgIUfQjwmIKn4dhLRrmlfu7lmVTVUQkwDQYJKoZIhvcNAQEL
BQAwbjELMAkGA1UEBhMCQ04xEjAQBgNVBAgMCVlvdXJTdGF0ZTERMA8GA1UEBwwI
WW91ckNpdHkxEDAOBgNVBAoMB1lvdXJPcmcxETAPBgNVBAsMCFlvdXJVbml0MRMw
EQYDVQQDDApZb3VyUm9vdENBMB4XDTI1MTExNDA4MDk1N1oXDTM1MTExMjA4MDk1
N1owbjELMAkGA1UEBhMCQ04xEjAQBgNVBAgMCVlvdXJTdGF0ZTERMA8GA1UEBwwI
WW91ckNpdHkxEDAOBgNVBAoMB1lvdXJPcmcxETAPBgNVBAsMCFlvdXJVbml0MRMw
EQYDVQQDDApZb3VyUm9vdENBMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKC
AQEA1LFgg8JWCzFPlYWcMl7J3HsX1uzoURCFG4//KOpAgTb4zTw5+FmOV2fk8uj9
quD91IFZz0hGgSW3FstEdfsQh/4v2IHMvMjL6+TFu5E46jg5SlIMSaqaW1/cWKyB
vyWe7pyHJtQxo2btFioZFqYBw2Xv4q9fXBbMSI0iD/UG7ssgi1xP7e0AAXqOK1BV
QmEA7kaxvKY1ZXYVHrGZM7+f1PFzHkClU8CnpdRY2vMTmYoc2deNnHUWaa1tEWvC
8cyLLcXdElM0hn3ZI7nrb3/SCiBOHvXZo8hlundKVVigChpGhiG21WRrXDohhKnu
cjUoa5bAdEEfsNJc7fnHfRG0WQIDAQABo1MwUTAdBgNVHQ4EFgQUJIS7MbM5ZV+U
IxW9a7hjSsb6O3IwHwYDVR0jBBgwFoAUJIS7MbM5ZV+UIxW9a7hjSsb6O3IwDwYD
VR0TAQH/BAUwAwEB/zANBgkqhkiG9w0BAQsFAAOCAQEAjs2RZ898QnJgwVYRFO/t
pimfluY6xIMs7NfePQyuJdrVgJ6mEUKjrrGTVAUrTtDBKm5AvImhywX7CV4s9c/L
YBDdS6+aAmPJW1TQsRpQxSoFUxd/bzbiisaUmXcFDsqrM9K2YTj1KjgpLG0H7ENJ
5oIMZzoyF9DkYqVaDzaotpJJqTcqAd8pYxT9TzKLLCjWWgVjfRfthIZaNZkfC+Hr
bdPwUC/7TgGTiEVXLm/jAGKhN0kRIrbIzro0MZqJuDW5tmr570lcE4PMUq2/4g2u
j/p1+4zmwB7F4u64uwBzwcZN5qCcAkfYYxjPbGARED4pA8YVpMx2DqmeYdR5pTj8
8Q==
-----END CERTIFICATE-----";

        let dsn = Dsn::from_str(
            &format!("wss://localhost:6041?tls_mode=verify_ca&tls_version=TLSv1.3,TLSv1.2&tls_ca={TEST_CERT}"),
        )
        .unwrap();
        assert_eq!(dsn.driver, "wss");
        assert_eq!(dsn.addresses[0].host.as_deref().unwrap(), "localhost");
        assert_eq!(dsn.addresses[0].port.unwrap(), 6041);
        assert_eq!(dsn.get("tls_mode").unwrap(), "verify_ca");
        assert_eq!(dsn.get("tls_version").unwrap(), "TLSv1.3,TLSv1.2");
        assert_eq!(dsn.get("tls_ca").unwrap(), TEST_CERT);

        let dsn = Dsn::from_str(&format!(
            "wss://127.0.0.1:6041?tls_ca={TEST_CERT}&tls_mode=verify_identity&tls_version=tlsv1.3"
        ))
        .unwrap();
        assert_eq!(dsn.driver, "wss");
        assert_eq!(dsn.addresses[0].host.as_deref().unwrap(), "127.0.0.1");
        assert_eq!(dsn.addresses[0].port.unwrap(), 6041);
        assert_eq!(dsn.get("tls_mode").unwrap(), "verify_identity");
        assert_eq!(dsn.get("tls_version").unwrap(), "tlsv1.3");
        assert_eq!(dsn.get("tls_ca").unwrap(), TEST_CERT);

        let dsn = Dsn::from_str(&format!(
            "wss://[::1]:6041?tls_mode=verify_ca&tls_ca={TEST_CERT}&tls_version=tlsv1.3,tlsv1.2"
        ))
        .unwrap();
        assert_eq!(dsn.driver, "wss");
        assert_eq!(dsn.addresses[0].host.as_deref().unwrap(), "[::1]");
        assert_eq!(dsn.addresses[0].port.unwrap(), 6041);
        assert_eq!(dsn.get("tls_mode").unwrap(), "verify_ca");
        assert_eq!(dsn.get("tls_version").unwrap(), "tlsv1.3,tlsv1.2");
        assert_eq!(dsn.get("tls_ca").unwrap(), TEST_CERT);
    }
}
