//! Matched-message stage tracing (issue #150).

use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use tokio::net::TcpListener;
use volts_broker::stage_trace::StageTraceHub;
use volts_broker::{BrokerConfig, BrokerRuntime};

async fn fetch_admin_stats(port: u16) -> serde_json::Value {
    let admin_addr = format!("127.0.0.1:{port}");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        if let Ok(mut stream) = tokio::net::TcpStream::connect(&admin_addr).await {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let req =
                "GET /admin/v1/stats HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
            if stream.write_all(req.as_bytes()).await.is_ok() {
                let mut raw = String::new();
                if stream.read_to_string(&mut raw).await.is_ok() {
                    if let Some(json) = raw.split("\r\n\r\n").nth(1) {
                        if let Ok(v) = serde_json::from_str::<serde_json::Value>(json) {
                            return v;
                        }
                    }
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    serde_json::Value::Null
}

#[tokio::test]
async fn admin_stats_include_matched_stage_trace() {
    let admin_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let admin_port = admin_listener.local_addr().unwrap().port();
    drop(admin_listener);

    let config = BrokerConfig {
        admin_bind: format!("127.0.0.1:{admin_port}").parse().unwrap(),
        ..Default::default()
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let ready = Arc::new(AtomicBool::new(true));
    let admin_state = rt.app_state(ready, None);
    tokio::spawn(async move { rt.run_admin(admin_state).await });

    let body = fetch_admin_stats(admin_port).await;
    assert!(body.get("matchedStageTrace").is_some());
    assert_eq!(
        body["matchedStageTrace"]["perStage"]
            .as_array()
            .map(|a| a.len()),
        Some(6)
    );
}

#[test]
fn hub_disabled_without_env() {
    std::env::remove_var("VOLTS_STAGE_TRACE");
    std::env::remove_var("VOLTS_STAGE_TRACE_SAMPLE_EVERY");
    let hub = StageTraceHub::from_env();
    assert!(!hub.enabled());
}
