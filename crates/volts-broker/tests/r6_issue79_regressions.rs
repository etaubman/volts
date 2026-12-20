//! Issue #79 regression tests (correctness blockers).

use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use volts_broker::{BrokerConfig, BrokerRuntime};
use volts_model::{DeliveryMode, Filter};

async fn next_ack(
    read: &mut (impl StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin),
) {
    loop {
        let msg = read
            .next()
            .await
            .expect("ws frame")
            .expect("ws ok")
            .into_text()
            .expect("text");
        if msg.contains("\"op\":\"ACK\"") {
            return;
        }
    }
}

async fn spawn_broker(data_dir: Option<std::path::PathBuf>) -> (Arc<BrokerRuntime>, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{port}").parse().unwrap(),
        admin_bind: format!("127.0.0.1:{}", port + 1).parse().unwrap(),
        data_dir,
        ..Default::default()
    };
    let rt = Arc::new(BrokerRuntime::new(config).unwrap());
    let ready = Arc::new(AtomicBool::new(true));
    let ws_state = rt.app_state(ready.clone());
    let admin_state = rt.app_state(ready);
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_ws(ws_state).await }
    });
    tokio::spawn({
        let rt = rt.clone();
        async move { rt.run_admin(admin_state).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    (rt, format!("ws://127.0.0.1:{port}/v1/ws"))
}

#[tokio::test]
async fn durable_two_publish_restart_restores_sow() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().to_path_buf();
    let (_rt, url) = spawn_broker(Some(data_dir.clone())).await;

    let (mut write, mut read) = {
        let (ws, _) = connect_async(&url).await.unwrap();
        ws.split()
    };
    write
        .send(Message::Text(
            json!({"op":"HELLO","rid":"h1","versions":[1]}).to_string(),
        ))
        .await
        .unwrap();
    let _ = read.next().await.unwrap().unwrap();

    for (rid, key, val) in [("p1", "k-a", "alpha"), ("p2", "k-b", "beta")] {
        write
            .send(Message::Text(
                json!({
                    "op":"PUBLISH",
                    "rid": rid,
                    "topic":"orders",
                    "key": key,
                    "data": {
                        "region":"EMEA",
                        "status":"WORKING",
                        "filled":"1",
                        "marker": val
                    }
                })
                .to_string(),
            ))
            .await
            .unwrap();
        next_ack(&mut read).await;
    }

    drop(write);
    drop(read);
    drop(_rt);

    let (_rt2, url2) = spawn_broker(Some(data_dir)).await;
    let (mut sub_w, mut sub_r) = {
        let (ws, _) = connect_async(&url2).await.unwrap();
        ws.split()
    };
    sub_w
        .send(Message::Text(
            json!({"op":"HELLO","rid":"h2","versions":[1]}).to_string(),
        ))
        .await
        .unwrap();
    let _ = sub_r.next().await.unwrap().unwrap();
    sub_w
        .send(Message::Text(
            json!({
                "op":"SUBSCRIBE",
                "rid":"s1",
                "sid":"all",
                "topic":"orders",
                "mode":"snapshot_live"
            })
            .to_string(),
        ))
        .await
        .unwrap();

    let mut keys = std::collections::HashSet::new();
    while keys.len() < 2 {
        let msg = tokio::time::timeout(std::time::Duration::from_secs(5), sub_r.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_text()
            .unwrap();
        if msg.contains("k-a") {
            keys.insert("k-a");
        }
        if msg.contains("k-b") {
            keys.insert("k-b");
        }
        if msg.contains("SNAPSHOT_END") && keys.len() == 2 {
            break;
        }
    }
    assert_eq!(keys.len(), 2);
}

#[test]
fn filter_exit_emits_oof_and_matches_snapshot() {
    let counters = Arc::new(volts_broker::Counters::default());
    let mut engine = volts_broker::Engine::new(
        "g".into(),
        "orders".into(),
        "t".into(),
        counters,
        10_000,
        32,
    );
    let emea = Filter::parse("/region = 'EMEA'").unwrap();
    let amer = Filter::parse("/region = 'AMER'").unwrap();
    let (tx_e, mut rx_e) = mpsc::channel(64);
    let (tx_a, mut rx_a) = mpsc::channel(64);
    engine
        .add_subscription(
            "s-emea".into(),
            emea.clone(),
            DeliveryMode::EveryEvent,
            "r1",
        )
        .unwrap();
    engine
        .add_subscription(
            "s-amer".into(),
            amer.clone(),
            DeliveryMode::EveryEvent,
            "r2",
        )
        .unwrap();
    engine.register_delivery("s-emea", tx_e);
    engine.register_delivery("s-amer", tx_a);

    let row_emea = json!({"region":"EMEA","status":"WORKING","filled":"42"});
    engine
        .publish("42".into(), Some(row_emea), false, None, "p1")
        .unwrap();
    let mut emea_remove = 0usize;
    let mut amer_upsert = 0usize;
    while let Ok(msg) = rx_e.try_recv() {
        let _ = msg;
    }
    while let Ok(msg) = rx_a.try_recv() {
        let _ = msg;
    }
    let row_amer = json!({"region":"AMER","status":"WORKING","filled":"42"});
    engine
        .publish("42".into(), Some(row_amer), false, None, "p2")
        .unwrap();
    while let Ok(msg) = rx_e.try_recv() {
        if msg.get("op").and_then(|v| v.as_str()) == Some("REMOVE")
            && msg.get("reason").and_then(|v| v.as_str()) == Some("FILTER_EXIT")
        {
            emea_remove += 1;
        }
    }
    while let Ok(msg) = rx_a.try_recv() {
        if msg.get("op").and_then(|v| v.as_str()) == Some("UPSERT") {
            amer_upsert += 1;
        }
    }
    assert_eq!(emea_remove, 1, "filter exit must emit REMOVE on EMEA");
    assert_eq!(amer_upsert, 1, "filter entry must UPSERT on AMER");

    let snap_emea = engine
        .state
        .visible_rows(&emea)
        .into_iter()
        .map(|r| r.key)
        .collect::<std::collections::BTreeSet<_>>();
    let snap_amer = engine
        .state
        .visible_rows(&amer)
        .into_iter()
        .map(|r| r.key)
        .collect::<std::collections::BTreeSet<_>>();
    assert!(snap_emea.is_empty());
    assert_eq!(snap_amer.len(), 1);
}

#[tokio::test]
async fn topic_isolation_orders_vs_trades() {
    let rt = Arc::new(BrokerRuntime::new(BrokerConfig::default()).unwrap());
    let orders = rt.topics.engine_for(Some("orders")).await;
    let trades = rt.topics.engine_for(Some("trades")).await;

    let ord_data = json!({"region":"EMEA","status":"WORKING","filled":"7"});
    let trd_data = json!({"region":"EMEA","status":"WORKING","filled":"9"});
    {
        let mut e = orders.write().await;
        e.publish("shared-key".into(), Some(ord_data), false, None, "p1")
            .unwrap();
    }
    {
        let mut e = trades.write().await;
        e.publish("shared-key".into(), Some(trd_data), false, None, "p2")
            .unwrap();
    }

    let ord_filled = orders.read().await.state.row("shared-key").unwrap().filled;
    let trd_filled = trades.read().await.state.row("shared-key").unwrap().filled;
    assert_eq!(ord_filled, Some(7));
    assert_eq!(trd_filled, Some(9));

    {
        let mut e = orders.write().await;
        e.publish("shared-key".into(), None, true, None, "del")
            .unwrap();
    }
    assert!(orders.read().await.state.row("shared-key").is_none());
    assert!(trades.read().await.state.row("shared-key").is_some());
}
