//! Demo-mode cold start: readyz, seeded AI SOW topics, reset_demo, graceful stop.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use volts_broker::demo::{ai_sow_topic_names, DemoConfig, DemoState};
use volts_broker::{BrokerConfig, BrokerRuntime};

fn free_addr() -> std::net::SocketAddr {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap()
}

async fn http_get(addr: std::net::SocketAddr, path: &str) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(addr).await.ok()?;
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.ok()?;
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.ok()?;
    let text = String::from_utf8_lossy(&buf).into_owned();
    let status = text
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let body = text.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
    Some((status, body))
}

async fn http_post(
    addr: std::net::SocketAddr,
    path: &str,
    json_body: &str,
) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(addr).await.ok()?;
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{json_body}",
        json_body.len()
    );
    stream.write_all(req.as_bytes()).await.ok()?;
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.ok()?;
    let text = String::from_utf8_lossy(&buf).into_owned();
    let status = text
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let body = text.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
    Some((status, body))
}

async fn poll_ready(admin: std::net::SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Some((200, _)) = http_get(admin, "/readyz").await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("readyz never returned 200");
}

#[tokio::test]
async fn demo_mode_readyz_seed_reset_and_shutdown() {
    let ws_addr = free_addr();
    let admin_addr = free_addr();

    let demo_cfg = DemoConfig {
        seed: DemoConfig::DEFAULT_SEED,
    };
    let config = BrokerConfig {
        ws_bind: ws_addr,
        admin_bind: admin_addr,
        demo: Some(demo_cfg),
        generation: "demo-e2e".into(),
        ..Default::default()
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let demo = DemoState::new(demo_cfg);
    volts_broker::demo::seed_demo_showcase(&rt.topics, &rt.counters, &demo)
        .await
        .unwrap();

    let ready = Arc::new(AtomicBool::new(true));
    let admin_state = rt.app_state(ready.clone(), Some(demo.clone()));
    let ws_state = rt.app_state(ready.clone(), Some(demo));
    let admin_task = tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_admin(admin_state).await }
    });
    let ws_task = tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_ws(ws_state).await }
    });

    poll_ready(admin_addr).await;

    let (code, body) = http_get(admin_addr, "/readyz").await.expect("readyz body");
    assert_eq!(code, 200);
    let readyz: Value = serde_json::from_str(&body).expect("readyz json");
    assert_eq!(readyz["status"], "ready");
    assert!(readyz["sowTopicCount"].as_u64().unwrap_or(0) >= 5);

    for topic in ai_sow_topic_names() {
        let path = format!("/admin/v1/sow?topic={topic}&limit=10");
        let (c, b) = http_get(admin_addr, &path).await.expect("sow http");
        assert_eq!(c, 200, "sow query {topic}");
        let v: Value = serde_json::from_str(&b).unwrap();
        assert!(
            v["rows"].as_array().map(|a| !a.is_empty()).unwrap_or(false),
            "topic {topic} must have seeded rows"
        );
    }

    let (code, _) = http_post(admin_addr, "/admin/v1/demo/reset_demo", "{}")
        .await
        .expect("reset");
    assert_eq!(code, 200);

    ready.store(false, Ordering::Relaxed);
    rt.mark_shutting_down();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let not_ready = http_get(admin_addr, "/readyz").await;
    assert!(
        matches!(not_ready, Some((503, _)) | None),
        "readyz should drain after shutdown flag"
    );

    admin_task.abort();
    ws_task.abort();
}
