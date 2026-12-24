use volts_broker::BrokerConfig;
use volts_policy::RuntimeProfile;

#[test]
fn wave10_validate_startup_rejects_same_bind() {
    let addr: std::net::SocketAddr = "127.0.0.1:9000".parse().unwrap();
    let config = BrokerConfig {
        ws_bind: addr,
        admin_bind: addr,
        ..Default::default()
    }
    .with_profile(RuntimeProfile::Dev);
    let errs = volts_broker::startup_banner::validate_startup(&config).unwrap_err();
    assert!(errs.iter().any(|e| e.contains("different addresses")));
}

#[test]
fn wave10_parse_listen_addr_rejects_garbage() {
    let err = volts_broker::startup_banner::parse_listen_addr("ws_bind", "not-a-port").unwrap_err();
    assert!(err.to_string().contains("ws_bind"));
}
