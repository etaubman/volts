//! P11 live latest-state conflation at a complete cut.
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

async fn broker() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{port}").parse().unwrap(),
        admin_bind: format!("127.0.0.1:{}", port + 1).parse().unwrap(),
        desk_performance: DeskPerformanceConfig {
            dx_commit_wake: true,
            dx_view_batches: true,
            replaceable_topics: vec!["orders".into()],
            ..DeskPerformanceConfig::default()
        },
        ..BrokerConfig::default()
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let ready = Arc::new(AtomicBool::new(true));
    let ws_state = rt.app_state(ready.clone(), None);
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_ws(ws_state).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    format!("ws://127.0.0.1:{port}/v1/ws")
}

async fn connect(url: &str) -> Ws {
    let (mut ws, _) = connect_async(url).await.unwrap();
    let welcome = call(
        &mut ws,
        json!({
            "op":"HELLO","rid":"h","versions":[1],"client":"p11",
            "capabilities":["dx_extensions_v1","dx_live_query_v1","dx_view_batch_v1","dx_rank_updates_v1"]
        }),
    )
    .await;
    assert_eq!(welcome["extensions"]["dx_view_batch_v1"]["version"], 1);
    ws
}

async fn call(ws: &mut Ws, req: Value) -> Value {
    ws.send(Message::Text(req.to_string())).await.unwrap();
    next_matching(ws, |v| v.get("rid") == req.get("rid")).await
}

async fn next_matching(ws: &mut Ws, mut pred: impl FnMut(&Value) -> bool) -> Value {
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
            let v: Value = serde_json::from_str(&frame).unwrap();
            if v["op"] != "HEARTBEAT" && pred(&v) {
                return v;
            }
        }
    })
    .await
    .unwrap()
}

async fn publish(ws: &mut Ws, key: &str, data: Value) {
    let ack = call(
        ws,
        json!({"op":"PUBLISH","rid":format!("p-{key}-{}", data),"topic":"orders","key":key,"data":data}),
    )
    .await;
    assert_eq!(ack["op"], "ACK", "{ack}");
}

async fn subscribe_latest(ws: &mut Ws, sid: &str, limit: u64) -> Value {
    let accepted = call(
        ws,
        json!({
            "op":"SUBSCRIBE_QUERY","rid":sid,"sid":sid,"topic":"orders",
            "plan":{"limit":limit,"sort":[{"field":"/qty","dir":"desc"}]},
            "delivery":"latest","scope":"replaceable_state","periodMs":50
        }),
    )
    .await;
    assert_eq!(accepted["op"], "ACCEPTED", "{accepted}");
    assert_eq!(accepted["delivery"], "latest");
    loop {
        let frame = next_matching(ws, |_| true).await;
        if frame["op"] == "SNAPSHOT_END" {
            return accepted;
        }
    }
}

async fn next_batch(ws: &mut Ws) -> Value {
    next_matching(ws, |v| v["op"] == "QUERY_DIFF_BATCH").await
}

#[tokio::test]
async fn p11_ac1_repeated_quote_emits_only_the_final_version() {
    let url = broker().await;
    let mut writer = connect(&url).await;
    publish(&mut writer, "A", json!({"qty": 10})).await;
    publish(&mut writer, "B", json!({"qty": 9})).await;
    let mut reader = connect(&url).await;
    subscribe_latest(&mut reader, "market", 2).await;
    publish(&mut writer, "A", json!({"qty": 11})).await;
    publish(&mut writer, "A", json!({"qty": 12})).await;
    publish(&mut writer, "A", json!({"qty": 13})).await;
    let batch = next_batch(&mut reader).await;
    let upserts = batch["upserts"].as_array().unwrap();
    assert_eq!(upserts.len(), 1, "{batch}");
    assert_eq!(upserts[0]["key"], "A");
    assert_eq!(upserts[0]["data"]["qty"], 13);
    assert!(upserts.iter().all(|row| row["key"] != "B"), "{batch}");
}

#[tokio::test]
async fn p11_ac2_fences_stay_observable_and_do_not_resurrect_stale_quotes() {
    let url = broker().await;
    let mut writer = connect(&url).await;
    publish(&mut writer, "A", json!({"qty": 10, "status": "WORKING"})).await;
    publish(&mut writer, "B", json!({"qty": 9, "status": "WORKING"})).await;
    let mut reader = connect(&url).await;
    subscribe_latest(&mut reader, "market", 2).await;
    publish(&mut writer, "A", json!({"qty": 15, "status": "WORKING"})).await;
    let deleted = call(
        &mut writer,
        json!({"op":"PUBLISH","rid":"d","topic":"orders","key":"A","delete":true}),
    )
    .await;
    assert_eq!(deleted["op"], "ACK", "{deleted}");
    let mut saw_delete = false;
    for _ in 0..4 {
        let batch = next_batch(&mut reader).await;
        if batch["removes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["key"] == "A")
        {
            saw_delete = true;
            break;
        }
    }
    assert!(saw_delete);
    publish(&mut writer, "A", json!({"qty": 16, "status": "WORKING"})).await;
    publish(&mut writer, "A", json!({"qty": 16, "status": "FILLED"})).await;
    let mut saw_fill = false;
    for _ in 0..4 {
        let batch = next_batch(&mut reader).await;
        if batch["upserts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["key"] == "A" && row["data"]["status"] == "FILLED")
        {
            saw_fill = true;
            break;
        }
    }
    assert!(saw_fill);
}

#[tokio::test]
async fn p11_ac3_invisible_row_crossing_rank_backfills_the_window() {
    let url = broker().await;
    let mut writer = connect(&url).await;
    publish(&mut writer, "A", json!({"qty": 30})).await;
    publish(&mut writer, "B", json!({"qty": 20})).await;
    publish(&mut writer, "C", json!({"qty": 10})).await;
    let mut reader = connect(&url).await;
    subscribe_latest(&mut reader, "market", 2).await;
    publish(&mut writer, "C", json!({"qty": 40})).await;
    let batch = next_batch(&mut reader).await;
    assert!(
        batch["upserts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["key"] == "C"),
        "{batch}"
    );
    assert!(
        batch["removes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["key"] == "B"),
        "{batch}"
    );
}

#[tokio::test]
async fn exact_query_on_the_same_broker_still_sees_every_quote() {
    let url = broker().await;
    let mut writer = connect(&url).await;
    publish(&mut writer, "A", json!({"qty": 1})).await;
    let mut exact = connect(&url).await;
    let accepted = call(
        &mut exact,
        json!({"op":"SUBSCRIBE_QUERY","rid":"exact","sid":"exact","topic":"orders","plan":{"limit":2}}),
    )
    .await;
    assert_eq!(accepted["op"], "ACCEPTED", "{accepted}");
    loop {
        let frame = next_matching(&mut exact, |_| true).await;
        if frame["op"] == "SNAPSHOT_END" {
            break;
        }
    }
    publish(&mut writer, "A", json!({"qty": 2})).await;
    publish(&mut writer, "A", json!({"qty": 3})).await;
    let mut diffs = 0;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while diffs < 2 && tokio::time::Instant::now() < deadline {
        let frame = next_matching(&mut exact, |_| true).await;
        if frame["op"] == "QUERY_DIFF_BEGIN" {
            diffs += 1;
        }
        assert_ne!(frame["op"], "QUERY_DIFF_BATCH");
    }
    assert_eq!(diffs, 2);
}
