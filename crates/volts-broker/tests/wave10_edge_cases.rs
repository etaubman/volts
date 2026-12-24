//! Wave 10 edge cases: connect storms, cold SOW queries, concurrent admin during boot.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use common::demo_broker::spawn_demo;
use common::http::{http_request, poll_probe};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::demo::{DemoConfig, DemoState};
use volts_broker::{BrokerConfig, BrokerRuntime};

#[tokio::test]
async fn wave10_rapid_ws_connect_disconnect() {
    let broker = spawn_demo().await;
    poll_probe(broker.admin_addr, "/readyz", 200, Duration::from_secs(5)).await;
    let url = format!("ws://{}/v1/ws", broker.ws_addr);

    for i in 0..24 {
        let (mut ws, _) = connect_async(&url).await.unwrap();
        ws.send(Message::Text(
            json!({"op":"HELLO","rid":format!("h-{i}"),"versions":[1]}).to_string(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await;
        drop(ws);
    }

    let ready = http_request(broker.admin_addr, "GET", "/readyz", None)
        .await
        .expect("ready after storm");
    assert_eq!(ready.0, 200);
}

#[tokio::test]
async fn wave10_cold_sow_filter_on_empty_topic() {
    let broker = spawn_demo().await;
    poll_probe(broker.admin_addr, "/readyz", 200, Duration::from_secs(5)).await;

    let path = "/admin/v1/sow?topic=cold.unseeded.topic&where=/region%20%3D%20%27EMEA%27&limit=10";
    let (code, body) = http_request(broker.admin_addr, "GET", path, None)
        .await
        .expect("cold sow");
    assert_eq!(code, 200);
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["coldTopic"], true);
    assert_eq!(v["rowCount"], 0);
    assert!(v["rows"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn wave10_concurrent_admin_during_startup() {
    let ws_addr = common::http::free_addr();
    let admin_addr = common::http::free_addr();
    let demo_cfg = DemoConfig {
        seed: DemoConfig::DEFAULT_SEED,
    };
    let config = BrokerConfig {
        ws_bind: ws_addr,
        admin_bind: admin_addr,
        demo: Some(demo_cfg),
        generation: "wave10-edge".into(),
        ..Default::default()
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let demo = DemoState::new(demo_cfg);
    let demo_for_seed = demo.clone();
    let ready = Arc::new(AtomicBool::new(false));
    let admin_state = rt.app_state(ready.clone(), Some(demo.clone()));
    let ws_state = rt.app_state(ready.clone(), Some(demo));
    let admin_task = tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_admin(admin_state).await }
    });
    let _ws_task = tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_ws(ws_state).await }
    });

    let admin = admin_addr;
    let barrier = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();
    for _ in 0..8 {
        let b = barrier.clone();
        handles.push(tokio::spawn(async move {
            b.store(true, Ordering::Relaxed);
            for path in ["/healthz", "/startupz", "/admin/v1/topics", "/metrics"] {
                let _ = http_request(admin, "GET", path, None).await;
            }
        }));
    }
    while !barrier.load(Ordering::Relaxed) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    for h in handles {
        let _ = h.await;
    }

    volts_broker::demo::seed_demo_showcase(&rt.topics, &rt.counters, &demo_for_seed)
        .await
        .unwrap();
    ready.store(true, Ordering::Relaxed);
    poll_probe(admin_addr, "/readyz", 200, Duration::from_secs(5)).await;
    admin_task.abort();
}
