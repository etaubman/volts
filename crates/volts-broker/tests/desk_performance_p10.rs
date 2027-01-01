//! P10 latest-state protocol: echo is not proof, unsupported streams stay exact.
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

async fn with_settings(settings: BrokerConfig) -> String {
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
    format!("ws://127.0.0.1:{port}/v1/ws")
}

async fn call(ws: &mut Ws, req: Value) -> Value {
    ws.send(Message::Text(req.to_string())).await.unwrap();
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

async fn connect(url: &str, caps: Vec<&str>) -> (Ws, Value) {
    let (mut ws, _) = connect_async(url).await.unwrap();
    let welcome = call(
        &mut ws,
        json!({"op":"HELLO","rid":"h","versions":[1],"client":"p10","capabilities":caps}),
    )
    .await;
    (ws, welcome)
}

fn enabled() -> BrokerConfig {
    BrokerConfig {
        desk_performance: DeskPerformanceConfig {
            dx_commit_wake: true,
            dx_view_batches: true,
            replaceable_topics: vec!["book0".into()],
            ..DeskPerformanceConfig::default()
        },
        ..BrokerConfig::default()
    }
}

#[tokio::test]
async fn echoed_capability_without_extensions_sends_no_optimized_data() {
    let url = with_settings(enabled()).await;
    let (mut ws, welcome) = connect(&url, vec!["dx_view_batch_v1", "dx_live_query_v1"]).await;
    assert!(welcome.get("extensions").is_none(), "{welcome}");
    assert!(welcome["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .any(|v| v == "dx_view_batch_v1"));
    let denied = call(
        &mut ws,
        json!({
            "op":"SUBSCRIBE_QUERY","rid":"q","sid":"market","topic":"events",
            "plan":{"limit":2},"delivery":"latest","scope":"replaceable_state","periodMs":250
        }),
    )
    .await;
    assert_eq!(denied["code"], "UNSUPPORTED_CAPABILITY", "{denied}");
    assert_ne!(denied["op"], "QUERY_DIFF_BATCH");
}

#[tokio::test]
async fn switch_on_still_omits_unready_capability() {
    let url = with_settings(enabled()).await;
    let (_ws, welcome) = connect(
        &url,
        vec!["dx_extensions_v1", "dx_live_query_v1", "dx_view_batch_v1"],
    )
    .await;
    assert!(
        welcome["extensions"].get("dx_view_batch_v1").is_none(),
        "{welcome}"
    );
}

#[tokio::test]
async fn latest_on_changefeed_or_unapproved_topic_is_refused() {
    let url = with_settings(enabled()).await;
    let (mut feed, _) = connect(
        &url,
        vec!["dx_extensions_v1", "dx_changefeed_v1", "dx_view_batch_v1"],
    )
    .await;
    let refused_feed = call(
        &mut feed,
        json!({
            "op":"SUBSCRIBE_CHANGES","rid":"c","sid":"fills","topic":"events",
            "includeBefore":false,"includeAfter":true,"delivery":"latest"
        }),
    )
    .await;
    assert_eq!(refused_feed["code"], "UNSUPPORTED", "{refused_feed}");

    let (mut query, _) = connect(
        &url,
        vec!["dx_extensions_v1", "dx_live_query_v1", "dx_view_batch_v1"],
    )
    .await;
    let refused_topic = call(
        &mut query,
        json!({
            "op":"SUBSCRIBE_QUERY","rid":"q","sid":"market","topic":"events",
            "plan":{"limit":2},"delivery":"latest","scope":"replaceable_state","periodMs":250
        }),
    )
    .await;
    assert_eq!(
        refused_topic["code"], "UNSUPPORTED_CAPABILITY",
        "{refused_topic}"
    );

    let ack = call(
        &mut query,
        json!({"op":"PUBLISH","rid":"p","topic":"events","key":"A","data":{"qty":1}}),
    )
    .await;
    assert_eq!(ack["op"], "ACK", "{ack}");

    let (mut exact, accepted) = connect(&url, vec!["dx_extensions_v1", "dx_live_query_v1"]).await;
    assert!(accepted.get("extensions").is_some());
    let live = call(
        &mut exact,
        json!({
            "op":"SUBSCRIBE_QUERY","rid":"q2","sid":"exact","topic":"events",
            "plan":{"limit":2}
        }),
    )
    .await;
    assert_eq!(live["op"], "ACCEPTED", "{live}");
}
