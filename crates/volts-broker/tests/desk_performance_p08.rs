//! P08 event-driven exact DX drain. Default brokers keep the 20 ms poll.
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

async fn with_settings(settings: BrokerConfig) -> (Arc<BrokerRuntime>, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{port}").parse().unwrap(),
        admin_bind: format!("127.0.0.1:{}", port + 1).parse().unwrap(),
        ..settings
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let ready = Arc::new(AtomicBool::new(true));
    let ws_state = rt.app_state(ready.clone(), None);
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_ws(ws_state).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    (rt, format!("ws://127.0.0.1:{port}/v1/ws"))
}

async fn wake_broker() -> (Arc<BrokerRuntime>, String) {
    with_settings(BrokerConfig {
        desk_performance: DeskPerformanceConfig {
            dx_commit_wake: true,
            ..DeskPerformanceConfig::default()
        },
        ..BrokerConfig::default()
    })
    .await
}

async fn call(ws: &mut Ws, req: Value) -> Value {
    ws.send(Message::Text(req.to_string())).await.unwrap();
    next_matching(ws, |v| v["rid"] == req["rid"]).await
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

async fn connect(url: &str, caps: Vec<&str>) -> Ws {
    let (mut ws, _) = connect_async(url).await.unwrap();
    let welcome = call(
        &mut ws,
        json!({"op":"HELLO","rid":"h","versions":[1],"client":"p08","capabilities":caps}),
    )
    .await;
    assert_eq!(welcome["op"], "WELCOME", "{welcome}");
    ws
}

async fn drain_snapshot(ws: &mut Ws) {
    loop {
        let frame = next_matching(ws, |_| true).await;
        if frame["op"] == "SNAPSHOT_END" {
            return;
        }
        if frame["op"] == "ACCEPTED" {
            continue;
        }
    }
}

#[tokio::test]
async fn default_broker_keeps_polling_and_wake_switch_stays_off() {
    let config = BrokerConfig::default();
    assert!(!config.desk_performance.dx_commit_wake);
}

#[tokio::test]
async fn p08_ac1_backlog_drains_without_another_commit_or_timer() {
    let (_rt, url) = wake_broker().await;
    let mut writer = connect(&url, vec![]).await;
    let mut feed = connect(&url, vec!["dx_extensions_v1", "dx_changefeed_v1"]).await;
    let accepted = call(
        &mut feed,
        json!({"op":"SUBSCRIBE_CHANGES","rid":"c","sid":"audit","topic":"orders","includeAfter":true}),
    )
    .await;
    assert_eq!(accepted["op"], "ACCEPTED", "{accepted}");
    tokio::time::pause();
    for n in 1..=129 {
        let ack = call(
            &mut writer,
            json!({"op":"PUBLISH","rid":format!("w{n}"),"topic":"orders","key":format!("k{n}"),"data":{"qty":n}}),
        )
        .await;
        assert_eq!(ack["level"], "APPLIED", "{ack}");
    }
    let mut seen = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(5);
    while seen.len() < 129 {
        let frame =
            tokio::time::timeout_at(deadline, next_matching(&mut feed, |v| v["op"] == "CHANGE"))
                .await
                .expect("drain stalled without a timer or later commit");
        seen.push(frame["key"].as_str().unwrap().to_string());
    }
    seen.sort();
    seen.dedup();
    assert_eq!(seen.len(), 129);
}

#[tokio::test]
async fn p08_ac2_final_update_arrives_with_virtual_time_frozen() {
    let (_rt, url) = wake_broker().await;
    let mut writer = connect(&url, vec![]).await;
    let mut feed = connect(&url, vec!["dx_extensions_v1", "dx_changefeed_v1"]).await;
    assert_eq!(
        call(
            &mut feed,
            json!({"op":"SUBSCRIBE_CHANGES","rid":"c","sid":"audit","topic":"orders","includeAfter":true}),
        )
        .await["op"],
        "ACCEPTED"
    );
    tokio::time::pause();
    let ack = call(
        &mut writer,
        json!({"op":"PUBLISH","rid":"w","topic":"orders","key":"last","data":{"qty":1}}),
    )
    .await;
    assert_eq!(ack["level"], "APPLIED", "{ack}");
    let change = tokio::time::timeout(
        Duration::from_millis(5),
        next_matching(&mut feed, |v| v["op"] == "CHANGE"),
    )
    .await
    .expect("last event waited on the 20 ms clock");
    assert_eq!(change["key"], "last");
    let extra =
        tokio::time::timeout(Duration::from_millis(5), next_matching(&mut feed, |_| true)).await;
    assert!(extra.is_err(), "duplicate or unexpected frame {extra:?}");
}

#[tokio::test]
async fn p08_ac3_retention_gap_does_not_skip_a_missing_before_image() {
    let (_rt, url) = with_settings(BrokerConfig {
        volatile_retention_entries: 8,
        sow_max_keys: 8,
        desk_performance: DeskPerformanceConfig {
            dx_commit_wake: true,
            ..DeskPerformanceConfig::default()
        },
        ..BrokerConfig::default()
    })
    .await;
    let mut writer = connect(&url, vec!["dx_extensions_v1", "dx_read_v1"]).await;
    let first = call(
        &mut writer,
        json!({"op":"PUBLISH","rid":"w1","topic":"orders","key":"k","data":{"qty":1}}),
    )
    .await;
    assert_eq!(first["level"], "APPLIED", "{first}");
    let at = call(
        &mut writer,
        json!({"op":"GET","rid":"g","topic":"orders","key":"k"}),
    )
    .await;
    for n in 2..=24 {
        let ack = call(
            &mut writer,
            json!({"op":"PUBLISH","rid":format!("w{n}"),"topic":"orders","key":"k","data":{"qty":n}}),
        )
        .await;
        assert_eq!(ack["level"], "APPLIED", "{ack}");
    }
    let mut feed = connect(&url, vec!["dx_extensions_v1", "dx_changefeed_v1"]).await;
    let reply = call(
        &mut feed,
        json!({"op":"SUBSCRIBE_CHANGES","rid":"c","sid":"audit","topic":"orders","after":at["cut"],"includeBefore":true,"includeAfter":true}),
    )
    .await;
    let code = reply["code"]
        .as_str()
        .or(reply["reason"].as_str())
        .unwrap_or("");
    assert!(
        reply["op"] == "ERROR" || reply["op"] == "END",
        "expected history failure, got {reply}"
    );
    assert!(
        matches!(
            code,
            "HISTORY_UNAVAILABLE" | "CURSOR_EXPIRED" | "CLOSED" | ""
        ),
        "{reply}"
    );
    assert_ne!(reply["op"], "ACCEPTED", "{reply}");
}

#[tokio::test]
async fn wake_query_edit_still_completes() {
    let (_rt, url) = wake_broker().await;
    let mut writer = connect(&url, vec![]).await;
    for (k, n) in [("A", 1), ("B", 2)] {
        call(
            &mut writer,
            json!({"op":"PUBLISH","rid":k,"topic":"orders","key":k,"data":{"qty":n}}),
        )
        .await;
    }
    let mut app = connect(
        &url,
        vec!["dx_extensions_v1", "dx_live_query_v1", "dx_viewport_v1"],
    )
    .await;
    let accepted = call(
        &mut app,
        json!({"op":"SUBSCRIBE_QUERY","rid":"q","sid":"desk","topic":"orders","plan":{"limit":2}}),
    )
    .await;
    assert_eq!(accepted["op"], "ACCEPTED", "{accepted}");
    drain_snapshot(&mut app).await;
    let edit = call(
        &mut app,
        json!({"op":"MODIFY_VIEWPORT","rid":"w","subId":"desk","expectedRevision":1,"offset":1,"limit":1}),
    )
    .await;
    assert_eq!(edit["op"], "ACK", "{edit}");
}
