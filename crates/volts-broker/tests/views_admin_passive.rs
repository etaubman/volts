//! Passive admin view status must not activate live view maintenance.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use serde_json::Value;
use tokio::net::TcpListener;
use volts_broker::{BrokerConfig, BrokerRuntime};

fn admin_get(port: u16, path: &str) -> Value {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}")).expect("connect admin");
    let req = format!(
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).unwrap();
    let text = String::from_utf8_lossy(&buf);
    let body = text.split("\r\n\r\n").nth(1).unwrap_or("");
    serde_json::from_str(body.trim()).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn views_status_is_passive_until_views_endpoint() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = listener.local_addr().unwrap().port();
    drop(listener);
    let admin_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let admin_port = admin_listener.local_addr().unwrap().port();
    drop(admin_listener);
    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{ws_port}").parse().unwrap(),
        admin_bind: format!("127.0.0.1:{admin_port}").parse().unwrap(),
        ..Default::default()
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let ready = Arc::new(AtomicBool::new(true));
    let ws_state = rt.app_state(ready.clone(), None);
    let admin_state = rt.app_state(ready, None);
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_ws(ws_state).await }
    });
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_admin(admin_state).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;

    let engine = rt.topics.engine_for(Some("orders")).await.unwrap();
    for i in 0..50u64 {
        let doc = serde_json::json!({
            "desk": "Rates",
            "currency": "USD",
            "instrument_id": format!("INS{i}"),
            "quantity": 1,
        });
        engine
            .write()
            .await
            .publish(format!("k{i}"), Some(doc), false, None, "p")
            .unwrap();
    }
    assert!(!engine.read().await.live_views_active());

    let status = admin_get(admin_port, "/admin/v1/views/status?topic=orders");
    assert_eq!(status["maintenance"], "inactive");
    assert!(!engine.read().await.live_views_active());

    let _full = admin_get(admin_port, "/admin/v1/views?topic=orders&joinedLimit=10");
    assert!(engine.read().await.live_views_active());
}