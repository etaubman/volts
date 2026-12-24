//! Wave 10 turnkey E2E: demo lifecycle, probes, WS delta + reconnect, admin monitor, shutdown.

mod common;

use std::time::Duration;

use common::demo_broker::spawn_demo;
use common::http::{http_request, poll_probe};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::demo::golden::{expected_seeded_topic_manifest, verify_seeded_sow};

#[tokio::test]
async fn wave10_demo_turnkey_lifecycle() {
    let broker = spawn_demo().await;

    let health = poll_probe(broker.admin_addr, "/healthz", 200, Duration::from_secs(5)).await;
    assert_eq!(health["status"], "ok");

    let live = poll_probe(broker.admin_addr, "/livez", 200, Duration::from_secs(5)).await;
    assert_eq!(live["status"], "up");

    let ready = poll_probe(broker.admin_addr, "/readyz", 200, Duration::from_secs(5)).await;
    assert_eq!(ready["status"], "ready");
    assert!(ready["sowTopicCount"].as_u64().unwrap_or(0) >= 5);

    let startup = poll_probe(broker.admin_addr, "/startupz", 200, Duration::from_secs(5)).await;
    assert_eq!(startup["status"], "started");
    assert!(startup["demo"].as_bool().unwrap_or(false));

    let mut sow_payloads = Vec::new();
    for topic in expected_seeded_topic_manifest() {
        let path = format!("/admin/v1/sow?topic={topic}&limit=32");
        let (code, body) = http_request(broker.admin_addr, "GET", &path, None)
            .await
            .expect("sow");
        assert_eq!(code, 200, "sow for {topic}");
        let v: Value = serde_json::from_str(&body).unwrap();
        assert!(
            v["coldTopic"].as_bool() == Some(false),
            "seeded topic {topic} should not be cold"
        );
        let rows: Vec<Value> = v["rows"].as_array().cloned().unwrap_or_default();
        sow_payloads.push((topic, rows));
    }
    let refs: Vec<(&str, &[Value])> = sow_payloads
        .iter()
        .map(|(t, rows)| (*t, rows.as_slice()))
        .collect();
    verify_seeded_sow(&refs).expect("golden SOW verification");

    let url = format!("ws://{}/v1/ws", broker.ws_addr);
    let (mut ws, _) = connect_async(&url).await.expect("ws connect");
    ws.send(Message::Text(
        json!({"op":"HELLO","rid":"w10","versions":[1],"client":"wave10"}).to_string(),
    ))
    .await
    .unwrap();
    let _ = ws.next().await;

    ws.send(Message::Text(
        json!({
            "op":"SUBSCRIBE",
            "rid":"sub-q",
            "sid":"sub-q",
            "topic":"td.quotes",
            "mode":"snapshot_live",
        })
        .to_string(),
    ))
    .await
    .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        let msg = tokio::time::timeout(Duration::from_secs(1), ws.next())
            .await
            .ok()
            .flatten();
        let Some(Ok(Message::Text(text))) = msg else {
            continue;
        };
        let frame: Value = serde_json::from_str(&text).unwrap();
        if frame["op"] == "SNAPSHOT_END" {
            break;
        }
    }

    ws.send(Message::Text(
        json!({
            "op":"PUBLISH",
            "rid":"live-1",
            "topic":"td.quotes",
            "key":"AAPL",
            "data":{"region":"DEMO","status":"WORKING","symbol":"AAPL","price":190.0},
        })
        .to_string(),
    ))
    .await
    .unwrap();

    let (code, metrics_body) = http_request(broker.admin_addr, "GET", "/metrics", None)
        .await
        .expect("metrics");
    assert_eq!(code, 200);
    let metrics: Value = serde_json::from_str(&metrics_body).unwrap();
    assert!(metrics["committed"].as_u64().unwrap_or(0) > 0);

    let (code, monitor_body) = http_request(broker.admin_addr, "GET", "/admin/v1/monitor", None)
        .await
        .expect("monitor");
    assert_eq!(code, 200);
    let monitor: Value = serde_json::from_str(&monitor_body).unwrap();
    assert!(monitor["sowTopicCount"].as_u64().unwrap_or(0) >= 5);
    assert!(monitor["safety"].is_object());
    assert!(monitor["multiAgent"].is_object());

    let (code, safety_body) = http_request(broker.admin_addr, "GET", "/admin/v1/safety", None)
        .await
        .expect("safety");
    assert_eq!(code, 200);
    let _safety: Value = serde_json::from_str(&safety_body).unwrap();

    let (code, _) = http_request(
        broker.admin_addr,
        "GET",
        "/admin/v1/multi-agent/monitor",
        None,
    )
    .await
    .expect("multi-agent");
    assert_eq!(code, 200);

    drop(ws);

    let (mut ws2, _) = connect_async(&url).await.expect("reconnect");
    ws2.send(Message::Text(
        json!({"op":"HELLO","rid":"w10b","versions":[1]}).to_string(),
    ))
    .await
    .unwrap();
    let _ = ws2.next().await;
    ws2.send(Message::Text(
        json!({
            "op":"SUBSCRIBE",
            "rid":"sub2",
            "sid":"sub2",
            "topic":"td.quotes",
            "mode":"snapshot_live",
        })
        .to_string(),
    ))
    .await
    .unwrap();
    let mut saw_snapshot_end = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        let msg = tokio::time::timeout(Duration::from_millis(500), ws2.next())
            .await
            .ok()
            .flatten();
        let Some(Ok(Message::Text(text))) = msg else {
            continue;
        };
        let frame: Value = serde_json::from_str(&text).unwrap();
        if frame["op"] == "SNAPSHOT_END" {
            saw_snapshot_end = true;
            break;
        }
    }
    assert!(
        saw_snapshot_end,
        "reconnect subscriber must replay snapshot"
    );

    broker
        .ready
        .store(false, std::sync::atomic::Ordering::Relaxed);
    broker.rt.mark_shutting_down();
    tokio::time::sleep(Duration::from_millis(80)).await;
    let not_ready = http_request(broker.admin_addr, "GET", "/readyz", None).await;
    assert!(
        matches!(not_ready, Some((503, _)) | None),
        "readyz should drain after shutdown (503 or admin listener gone)"
    );
}
