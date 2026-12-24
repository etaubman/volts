//! Slow-consumer policy under many stalled subscribers: bounded queues and telemetry.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::{BrokerConfig, BrokerRuntime};

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn spawn_broker() -> (Arc<BrokerRuntime>, String, u16) {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = ws_listener.local_addr().unwrap().port();
    drop(ws_listener);
    let admin_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let admin_port = admin_listener.local_addr().unwrap().port();
    drop(admin_listener);
    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{port}").parse().unwrap(),
        admin_bind: format!("127.0.0.1:{admin_port}").parse().unwrap(),
        slow_client: volts_broker::SlowClientPolicy::new(
            volts_broker::SlowClientAction::DropNewest,
            Some(8),
        ),
        ..Default::default()
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let ready = Arc::new(AtomicBool::new(true));
    let admin_state = rt.app_state(ready.clone(), None);
    let ws_state = rt.app_state(ready, None);
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_admin(admin_state).await }
    });
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_ws(ws_state).await }
    });
    let admin_addr: std::net::SocketAddr = format!("127.0.0.1:{admin_port}").parse().unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        if tokio::net::TcpStream::connect(admin_addr).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    (rt, format!("ws://127.0.0.1:{port}/v1/ws"), admin_port)
}

async fn hello(url: &str, client: &str) -> Ws {
    let (mut ws, _) = connect_async(url).await.unwrap();
    ws.send(Message::Text(
        json!({"op":"HELLO","rid":"h","versions":[1],"client":client}).to_string(),
    ))
    .await
    .unwrap();
    let _ = ws.next().await.unwrap().unwrap();
    ws
}

async fn subscribe_orders(ws: &mut Ws, sid: &str) {
    ws.send(Message::Text(
        json!({"op":"SUBSCRIBE","rid":"sub","sid":sid,"topic":"orders","mode":"snapshot_live"})
            .to_string(),
    ))
    .await
    .unwrap();
    loop {
        let text = ws.next().await.unwrap().unwrap().into_text().unwrap();
        if text.contains("SNAPSHOT_END") {
            break;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn hundred_stalled_subscribers_stay_bounded_and_emit_telemetry() {
    let (_rt, url, admin_port) = spawn_broker().await;
    let stalled = 100usize;
    let url = Arc::new(url);
    let mut join = tokio::task::JoinSet::new();
    for i in 0..stalled {
        let url = url.clone();
        join.spawn(async move {
            let mut ws = hello(url.as_str(), &format!("c-{i}")).await;
            subscribe_orders(&mut ws, &format!("s-{i}")).await;
            ws
        });
    }
    let mut sockets = Vec::with_capacity(stalled);
    while let Some(res) = join.join_next().await {
        sockets.push(res.expect("subscribe task"));
    }

    let mut pub_ws = hello(url.as_str(), "publisher").await;
    let pad = "x".repeat(2048);
    for n in 0..2_000u64 {
        pub_ws
            .send(Message::Text(
                json!({"op":"PUBLISH","rid":format!("p{n}"),"topic":"orders",
                    "key":format!("K{}", n % 50),
                    "data":{"n":n,"pad":pad}})
                .to_string(),
            ))
            .await
            .unwrap();
        if let Ok(Some(Ok(_))) = tokio::time::timeout(Duration::from_millis(5), pub_ws.next()).await
        {
        }
    }
    let stats = admin_json(admin_port, "/admin/v1/stats?topic=orders");
    let subs = stats["topics"][0]["subscriptions"]
        .as_array()
        .expect("subscriptions");
    assert!(subs.len() >= stalled);
    let slow_hits = |s: &serde_json::Value| {
        let sc = &s["slowClient"];
        sc["coalesced"].as_u64().unwrap_or(0) > 0
            || sc["droppedNewest"].as_u64().unwrap_or(0) > 0
            || sc["droppedOldest"].as_u64().unwrap_or(0) > 0
            || sc["queueWatermark"].as_u64().unwrap_or(0) > 0
    };
    assert!(
        subs.iter().any(slow_hits),
        "expected slow-client counters on stalled subscriptions"
    );
    for s in subs {
        let depth = s["queueDepth"].as_u64().unwrap_or(0);
        let cap = s["queueCapacity"].as_u64().unwrap_or(1);
        assert!(depth <= cap.saturating_add(64));
    }
    let metrics = admin_json(admin_port, "/metrics");
    let sc = &metrics["slow_clients"];
    assert!(
        sc["coalesced"].as_u64().unwrap_or(0) > 0
            || sc["dropped_newest"].as_u64().unwrap_or(0) > 0
            || sc["backlogged"].as_u64().unwrap_or(0) > 0
    );
    assert!(metrics["gauges"]["sowRowCount"].as_u64().unwrap_or(0) > 0);
    drop(sockets);
    drop(pub_ws);
}

fn admin_json(port: u16, path: &str) -> serde_json::Value {
    use std::io::{Read, Write};
    let addr = format!("127.0.0.1:{port}");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let mut stream = loop {
        match std::net::TcpStream::connect(&addr) {
            Ok(s) => break s,
            Err(_) if std::time::Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(e) => panic!("admin connect {addr}: {e}"),
        }
    };
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .unwrap();
    let mut buf = String::new();
    stream.read_to_string(&mut buf).unwrap();
    let body = buf.split("\r\n\r\n").nth(1).unwrap_or("{}");
    serde_json::from_str(body).unwrap_or(serde_json::Value::Null)
}
