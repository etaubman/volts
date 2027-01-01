//! P03 behavior-preserving publish preparation and ordered release.
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::{BrokerConfig, BrokerRuntime};

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn start(config: BrokerConfig) -> (Arc<BrokerRuntime>, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{port}").parse().unwrap(),
        admin_bind: format!("127.0.0.1:{}", port + 1).parse().unwrap(),
        ..config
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
    tokio::time::sleep(Duration::from_millis(200)).await;
    (rt, format!("ws://127.0.0.1:{port}/v1/ws"))
}

async fn hello(url: &str, caps: Vec<&str>) -> Ws {
    let (mut ws, _) = connect_async(url).await.unwrap();
    ws.send(Message::Text(
        json!({"op":"HELLO","rid":"h","versions":[1],"client":"p03","capabilities":caps})
            .to_string(),
    ))
    .await
    .unwrap();
    loop {
        let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
        let v: Value = serde_json::from_str(&frame).unwrap();
        if v["op"] == "WELCOME" {
            return ws;
        }
    }
}

async fn send(ws: &mut Ws, req: Value) {
    ws.send(Message::Text(req.to_string())).await.unwrap();
}

async fn recv_ops(ws: &mut Ws, n: usize) -> Vec<Value> {
    let mut out = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while out.len() < n {
            let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
            let v: Value = serde_json::from_str(&frame).unwrap();
            if v["op"] != "HEARTBEAT" {
                out.push(v);
            }
        }
    })
    .await
    .expect("replies");
    out
}

fn publish(rid: &str, key: &str, data: Option<Value>) -> Value {
    let mut body = json!({"op":"PUBLISH","rid":rid,"topic":"events","key":key});
    if let Some(data) = data {
        body["data"] = data;
    }
    body
}

#[tokio::test]
async fn split_run_keeps_prepared_error_positions_and_versions() {
    let (_rt, url) = start(BrokerConfig::default()).await;
    let mut ws = hello(&url, vec![]).await;
    // Positions 2 and 5 omit data, which fails preparation and stays in the run.
    let keys = ["k0", "k1", "k2", "k3", "k4", "k5"];
    for (i, key) in keys.iter().enumerate() {
        let data = if i == 1 || i == 4 {
            None
        } else {
            Some(json!({"qty": i + 1}))
        };
        send(&mut ws, publish(&format!("r{i}"), key, data)).await;
    }
    let replies = recv_ops(&mut ws, 6).await;
    let rids: Vec<_> = replies
        .iter()
        .map(|v| v["rid"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(rids, ["r0", "r1", "r2", "r3", "r4", "r5"]);
    assert_eq!(replies[0]["op"], "ACK");
    assert_eq!(replies[0]["offset"], "1");
    assert_eq!(replies[1]["op"], "ERROR");
    assert_eq!(replies[1]["code"], "BAD_SCHEMA");
    assert_eq!(replies[2]["offset"], "2");
    assert_eq!(replies[3]["offset"], "3");
    assert_eq!(replies[4]["op"], "ERROR");
    assert_eq!(replies[4]["code"], "BAD_SCHEMA");
    assert_eq!(replies[5]["offset"], "4");
}

#[tokio::test]
async fn default_single_topic_publish_keeps_fifo_versions() {
    let (_rt, url) = start(BrokerConfig::default()).await;
    let mut ws = hello(&url, vec![]).await;
    send(&mut ws, publish("a", "same", Some(json!({"qty": 1})))).await;
    send(&mut ws, publish("b", "same", Some(json!({"qty": 2})))).await;
    let replies = recv_ops(&mut ws, 2).await;
    assert_eq!(replies[0]["rid"], "a");
    assert_eq!(replies[0]["offset"], "1");
    assert_eq!(replies[1]["rid"], "b");
    assert_eq!(replies[1]["offset"], "2");
}

#[tokio::test]
async fn disconnect_after_handoff_keeps_accepted_write() {
    let (_rt, url) = start(BrokerConfig::default()).await;
    let mut writer = hello(&url, vec![]).await;
    send(&mut writer, publish("w", "kept", Some(json!({"qty": 9})))).await;
    let ack = recv_ops(&mut writer, 1).await;
    assert_eq!(ack[0]["op"], "ACK");
    drop(writer);

    let mut reader = hello(&url, vec!["dx_extensions_v1", "dx_read_v1"]).await;
    send(
        &mut reader,
        json!({"op":"GET","rid":"g","topic":"events","key":"kept"}),
    )
    .await;
    let got = recv_ops(&mut reader, 1).await;
    assert_eq!(got[0]["found"], true, "{:?}", got[0]);
    let qty = got[0]["data"]["qty"]
        .as_i64()
        .or_else(|| got[0]["row"]["data"]["qty"].as_i64())
        .or_else(|| got[0]["value"]["qty"].as_i64());
    assert_eq!(qty, Some(9), "{:?}", got[0]);
}

#[tokio::test]
async fn disconnect_before_hello_does_not_apply_a_write() {
    let (_rt, url) = start(BrokerConfig::default()).await;
    let (mut ws, _) = connect_async(&url).await.unwrap();
    send(&mut ws, publish("early", "nope", Some(json!({"qty": 1})))).await;
    drop(ws);
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut reader = hello(&url, vec!["dx_extensions_v1", "dx_read_v1"]).await;
    send(
        &mut reader,
        json!({"op":"GET","rid":"g","topic":"events","key":"nope"}),
    )
    .await;
    let got = recv_ops(&mut reader, 1).await;
    assert_eq!(got[0]["found"], false, "{:?}", got[0]);
}

#[tokio::test]
async fn enabled_idle_and_strict_receipt_paths_stay_serial() {
    let data = tempfile::tempdir().unwrap();
    let (_rt, url) = start(BrokerConfig {
        data_dir: Some(data.path().to_path_buf()),
        desk_performance: volts_broker::DeskPerformanceConfig {
            multi_topic_publish: true,
            ..Default::default()
        },
        ..BrokerConfig::default()
    })
    .await;
    let mut idle = hello(&url, vec!["dx_extensions_v1", "dx_multi_topic_publish_v1"]).await;
    send(&mut idle, publish("p", "idle", Some(json!({"qty": 1})))).await;
    let ack = recv_ops(&mut idle, 1).await;
    assert_eq!(ack[0]["level"], "APPLIED");

    let mut strict = hello(&url, vec!["strict_receipt", "dx_extensions_v1"]).await;
    send(
        &mut strict,
        json!({"op":"PUBLISH","rid":"s","topic":"events","key":"strict","data":{"qty":1},"receipt":"DURABLE"}),
    )
    .await;
    let durable = recv_ops(&mut strict, 1).await;
    assert_eq!(durable[0]["op"], "ACK", "{:?}", durable[0]);
    assert_eq!(durable[0]["achieved"], "DURABLE");
}
