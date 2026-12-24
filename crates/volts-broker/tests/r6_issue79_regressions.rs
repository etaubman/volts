//! Issue #79 regression tests (correctness blockers).

use std::sync::Arc;

use serde_json::json;
use tempfile::TempDir;
use tokio::sync::mpsc;
use volts_broker::{BrokerConfig, BrokerRuntime};
use volts_model::{DeliveryMode, Filter};

#[path = "support/node.rs"]
mod node;

use node::{publish, session, Broker, Rows};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_two_publish_restart_restores_sow() {
    let tmp = TempDir::new().unwrap();
    let start = || Broker::start("broker", 38710, 38810, Some(tmp.path()), &[]);
    let mut rows = Rows::new();

    let broker = start();
    let mut ws = session(&broker.ws_url()).await;
    for (key, marker) in [("k-a", "alpha"), ("k-b", "beta")] {
        let doc = json!({"region": "EMEA", "status": "WORKING", "filled": "1", "marker": marker});
        let ack = publish(&mut ws, "orders", key, &doc).await;
        assert_eq!(ack["level"], "APPLIED", "{ack}");
        rows.insert(key.into(), doc);
    }
    broker.stop();

    let broker = start();
    broker.assert_rows("orders", &rows).await;
    broker.crash();

    let broker = start();
    broker.assert_rows("orders", &rows).await;
    broker.stop();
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
        512,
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
    let orders = rt.topics.engine_for(Some("orders")).await.unwrap();
    let trades = rt.topics.engine_for(Some("trades")).await.unwrap();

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
