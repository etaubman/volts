//! V01: `/metrics` must not hold the default engine guard while locking other engines.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

static METRICS_HOOK_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio::time::timeout;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::metrics_scrape::{
    collect_counter_snapshot, metrics_scrape_loop_barrier, METRICS_SCRAPE_PAUSE_BEFORE_ENGINE_LOOP,
};
use volts_broker::{BrokerConfig, BrokerRuntime};

async fn spawn_broker() -> (Arc<BrokerRuntime>, Arc<volts_broker::Counters>, u16) {
    let ws_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = ws_listener.local_addr().unwrap().port();
    drop(ws_listener);
    let admin_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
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
        async move { rt.run_admin(admin_state.clone()).await }
    });
    let admin_addr = format!("127.0.0.1:{admin_port}");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        if tokio::net::TcpStream::connect(&admin_addr).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    (rt.clone(), rt.counters.clone(), ws_port)
}

#[tokio::test]
async fn metrics_scrape_resumes_after_barrier_with_writer_queued() {
    let _hook = METRICS_HOOK_LOCK.lock().await;
    METRICS_SCRAPE_PAUSE_BEFORE_ENGINE_LOOP.store(false, Ordering::SeqCst);
    let (rt, _counters, _) = spawn_broker().await;
    let state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
    METRICS_SCRAPE_PAUSE_BEFORE_ENGINE_LOOP.store(true, Ordering::SeqCst);
    let engine = rt.engine.clone();
    let holder = tokio::spawn(async move {
        metrics_scrape_loop_barrier().wait().await;
        let _w = engine.write().await;
        tokio::time::sleep(Duration::from_millis(30)).await;
    });
    let scrape = timeout(Duration::from_secs(2), collect_counter_snapshot(&state))
        .await
        .expect("metrics scrape timed out");
    holder.await.unwrap();
    METRICS_SCRAPE_PAUSE_BEFORE_ENGINE_LOOP.store(false, Ordering::SeqCst);
    assert!(!scrape.generation.is_empty());
}

#[tokio::test]
async fn metrics_scrape_repeated_under_live_publish() {
    let _hook = METRICS_HOOK_LOCK.lock().await;
    METRICS_SCRAPE_PAUSE_BEFORE_ENGINE_LOOP.store(false, Ordering::SeqCst);
    let (rt, _counters, ws_port) = spawn_broker().await;
    let state = rt.app_state(Arc::new(AtomicBool::new(true)), None);
    let ws_addr = format!("127.0.0.1:{ws_port}");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        if tokio::net::TcpStream::connect(&ws_addr).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let url = format!("ws://{ws_addr}/v1/ws");
    let (mut ws, _) = connect_async(&url).await.unwrap();
    ws.send(Message::Text(
        json!({"op":"HELLO","rid":"h","versions":[1],"client":"metrics-lock-order"}).to_string(),
    ))
    .await
    .unwrap();
    let _ = ws.next().await;

    let publish = tokio::spawn(async move {
        for i in 0..120 {
            let _ = ws
                .send(Message::Text(
                    json!({
                        "op":"PUBLISH","rid":format!("p-{i}"),
                        "topic":"orders","key":format!("K{i}"),
                        "data":{"n":i}
                    })
                    .to_string(),
                ))
                .await;
        }
    });

    for _ in 0..20 {
        timeout(Duration::from_secs(5), collect_counter_snapshot(&state))
            .await
            .expect("scrape timed out");
    }
    publish.await.unwrap();
}
