//! Live shadow comparison and exact shared-plan switchover.
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::{BrokerConfig, BrokerRuntime, DeskPerformanceConfig};

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn with_settings(settings: BrokerConfig) -> (Arc<BrokerRuntime>, String, u16) {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = ws_listener.local_addr().unwrap().port();
    drop(ws_listener);
    let admin_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let admin_port = admin_listener.local_addr().unwrap().port();
    drop(admin_listener);
    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{port}").parse().unwrap(),
        admin_bind: format!("127.0.0.1:{admin_port}").parse().unwrap(),
        ..settings
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let ready = Arc::new(AtomicBool::new(true));
    tokio::spawn({
        let rt = rt.clone();
        let state = rt.app_state(ready.clone(), None);
        async move { rt.run_ws(state).await }
    });
    tokio::spawn({
        let rt = rt.clone();
        let state = rt.app_state(ready, None);
        async move { rt.run_admin(state).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    (rt, format!("ws://127.0.0.1:{port}/v1/ws"), admin_port)
}

async fn call(ws: &mut Ws, req: Value) -> Value {
    ws.send(Message::Text(req.to_string())).await.unwrap();
    next_frame(ws).await
}

async fn next_frame(ws: &mut Ws) -> Value {
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
            let v: Value = serde_json::from_str(&frame).unwrap();
            if v["op"] != "HEARTBEAT" {
                return v;
            }
        }
    })
    .await
    .unwrap()
}

async fn snapshot_keys(ws: &mut Ws) -> Vec<String> {
    let mut keys = Vec::new();
    loop {
        let frame = next_frame(ws).await;
        if frame["op"] == "ROWS" {
            keys.push(frame["rows"][0]["key"].as_str().unwrap().to_string());
        }
        if frame["op"] == "SNAPSHOT_END" {
            return keys;
        }
    }
}

async fn connect(url: &str) -> Ws {
    let (mut ws, _) = connect_async(url).await.unwrap();
    let welcome = call(
        &mut ws,
        json!({"op":"HELLO","rid":"h","versions":[1],"client":"p16","capabilities":["dx_extensions_v1","dx_live_query_v1"]}),
    )
    .await;
    assert_eq!(welcome["op"], "WELCOME", "{welcome}");
    ws
}

async fn diagnostics(admin_port: u16) -> Value {
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", admin_port))
        .await
        .unwrap();
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    stream
        .write_all(
            format!(
                "GET /admin/v1/diagnostics HTTP/1.1\r\nHost: 127.0.0.1:{admin_port}\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf);
    serde_json::from_str(text.split("\r\n\r\n").nth(1).unwrap()).unwrap()
}

fn query(sid: &str) -> Value {
    json!({
        "op":"SUBSCRIBE_QUERY","rid":sid,"sid":sid,"topic":"events",
        "plan":{"limit":10,"sort":[{"field":"/qty","dir":"asc"}]}
    })
}

#[tokio::test]
async fn shadow_compare_matches_private_order_after_updates() {
    let (rt, url, admin) = with_settings(BrokerConfig {
        desk_performance: DeskPerformanceConfig {
            dx_commit_wake: true,
            dx_share_plans: true,
            dx_plan_shadow: true,
            ..DeskPerformanceConfig::default()
        },
        ..BrokerConfig::default()
    })
    .await;
    {
        let mut engine = rt.engine.write().await;
        engine
            .publish("B".into(), Some(json!({"qty":2})), false, None, "s")
            .unwrap();
        engine
            .publish("A".into(), Some(json!({"qty":1})), false, None, "s")
            .unwrap();
    }
    let mut first = connect(&url).await;
    let mut second = connect(&url).await;
    assert_eq!(call(&mut first, query("a")).await["op"], "ACCEPTED");
    assert_eq!(snapshot_keys(&mut first).await, vec!["A", "B"]);
    assert_eq!(call(&mut second, query("b")).await["op"], "ACCEPTED");
    assert_eq!(snapshot_keys(&mut second).await, vec!["A", "B"]);
    rt.engine
        .write()
        .await
        .publish("A".into(), Some(json!({"qty":3})), false, None, "u")
        .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    let registry = diagnostics(admin).await["deskPerformance"]["planRegistry"].clone();
    assert!(
        registry["shadowComparisons"].as_u64().unwrap() >= 1,
        "{registry}"
    );
    assert_eq!(registry["shadowMismatches"], 0, "{registry}");
}

#[tokio::test]
async fn authoritative_share_keeps_identical_ranked_snapshots() {
    let (rt, url, admin) = with_settings(BrokerConfig {
        desk_performance: DeskPerformanceConfig {
            dx_commit_wake: true,
            dx_share_plans: true,
            dx_plan_shadow: false,
            ..DeskPerformanceConfig::default()
        },
        ..BrokerConfig::default()
    })
    .await;
    {
        let mut engine = rt.engine.write().await;
        engine
            .publish("B".into(), Some(json!({"qty":2})), false, None, "s")
            .unwrap();
        engine
            .publish("A".into(), Some(json!({"qty":1})), false, None, "s")
            .unwrap();
    }
    let mut first = connect(&url).await;
    let mut second = connect(&url).await;
    assert_eq!(call(&mut first, query("a")).await["op"], "ACCEPTED");
    let first_keys = snapshot_keys(&mut first).await;
    assert_eq!(call(&mut second, query("b")).await["op"], "ACCEPTED");
    let second_keys = snapshot_keys(&mut second).await;
    assert_eq!(first_keys, vec!["A", "B"]);
    assert_eq!(second_keys, first_keys);
    let registry = diagnostics(admin).await["deskPerformance"]["planRegistry"].clone();
    assert_eq!(registry["builds"], 1, "{registry}");
    assert!(registry["joins"].as_u64().unwrap() >= 1, "{registry}");
    rt.engine
        .write()
        .await
        .publish("A".into(), Some(json!({"qty":3})), false, None, "u")
        .unwrap();
    let begin = next_frame(&mut first).await;
    assert_eq!(begin["op"], "QUERY_DIFF_BEGIN", "{begin}");
    let mut saw_a = false;
    loop {
        let frame = next_frame(&mut first).await;
        if frame["op"] == "UPSERT" && frame["key"] == "A" {
            saw_a = true;
        }
        if frame["op"] == "QUERY_DIFF_END" {
            break;
        }
    }
    assert!(saw_a);
}
