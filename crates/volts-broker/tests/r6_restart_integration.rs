//! R6 end-to-end restart: durable SOW, views, policy epochs, and work queues.

use std::sync::Arc;

use serde_json::json;
use tempfile::TempDir;
use volts_broker::{load_service_snapshot, persist_service_snapshot};
use volts_model::Filter;
use volts_policy::AuthEpoch;

#[path = "support/node.rs"]
mod node;

use node::{publish, session, Broker, Rows};

fn publish_sample(engine: &mut volts_broker::Engine) {
    let rid = "r1";
    let data = serde_json::json!({
        "region": "EMEA",
        "status": "WORKING",
        "filled": "10",
        "desk": "d1",
        "currency": "USD",
        "instrument_id": "INS1",
        "quantity": 100
    });
    engine
        .publish("o-1".into(), Some(data), false, None, rid)
        .expect("publish");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r6_restart_preserves_durable_sow_views_policy_queue() {
    let tmp = TempDir::new().expect("tmpdir");
    let start = || Broker::start("broker", 38700, 38800, Some(tmp.path()), &[]);
    let doc = json!({
        "region": "EMEA",
        "status": "WORKING",
        "filled": "10",
        "desk": "d1",
        "currency": "USD",
        "instrument_id": "INS1",
        "quantity": 100
    });
    let rows = Rows::from([("o-1".to_string(), doc.clone())]);

    let broker = start();
    let ack = publish(&mut session(&broker.ws_url()).await, "orders", "o-1", &doc).await;
    assert_eq!(ack["level"], "APPLIED", "{ack}");
    let views = broker.get("/admin/v1/views?topic=orders");
    assert_ne!(views["grouped"], json!([]), "{views}");
    broker.stop();

    // No admin call changes the policy bundle or enqueues work, so put them in the state
    // the stopped process left; the next one has to load them and write them out again.
    let mut state = load_service_snapshot(tmp.path());
    state.policy.revision = 2;
    state.policy.epoch = AuthEpoch(2);
    state.queue.stats.enqueued = 1;
    let path = tmp.path().join("service_snapshot.json");
    persist_service_snapshot(&path, &state).expect("persist");

    for _ in 0..2 {
        let broker = start();
        assert_eq!(broker.committed("orders"), 1, "SOW offset after restart");
        broker.assert_rows("orders", &rows).await;
        assert_eq!(broker.get("/admin/v1/views?topic=orders"), views);
        let policy = broker.get("/admin/v1/policy");
        assert_eq!(policy["epoch"], 2, "{policy}");
        assert_eq!(policy["revision"], 2, "{policy}");
        let queues = broker.get("/admin/v1/queues");
        assert_eq!(queues["stats"]["enqueued"], 1, "{queues}");
        assert_eq!(broker.get("/admin/v1/audit")["chainValid"], true);
        let written = std::fs::metadata(&path).unwrap().modified().unwrap();
        broker.stop();
        // Without SIGTERM the process is killed and cannot write it.
        let rewritten = std::fs::metadata(&path).unwrap().modified().unwrap() > written;
        assert!(
            rewritten || !cfg!(unix),
            "shutdown writes the service state"
        );
    }
}

#[test]
fn r6_indexed_fanout_and_view_subscriptions() {
    let mut engine = volts_broker::Engine::new(
        "g1".into(),
        "orders".into(),
        "t1".into(),
        Arc::new(volts_broker::Counters::default()),
        10_000,
        8,
        512,
    );
    let filter = Filter::parse("/region = 'EMEA'").expect("filter");
    let frames = engine
        .add_subscription(
            "s-emea".into(),
            filter,
            volts_model::DeliveryMode::EveryEvent,
            "r1",
        )
        .expect("sub");
    assert!(frames
        .iter()
        .any(|f| f.get("op").and_then(|v| v.as_str()) == Some("SNAPSHOT_END")));

    let _ = engine.add_subscription(
        "view:join".into(),
        Filter::match_all(),
        volts_model::DeliveryMode::EveryEvent,
        "r2",
    );

    publish_sample(&mut engine);
    assert_eq!(engine.committed_offset(), 1);
    assert!(engine.live_views.join.source_watermark() >= 1);
}
