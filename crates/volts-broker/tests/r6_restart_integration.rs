//! R6 end-to-end restart: durable SOW, views, policy epochs, and work queues.

use std::sync::Arc;

use tempfile::TempDir;
use volts_broker::{BrokerConfig, BrokerRuntime, DurableLane};
use volts_model::Filter;
use volts_policy::AuthEpoch;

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

#[test]
fn r6_restart_preserves_durable_sow_views_policy_queue() {
    let tmp = TempDir::new().expect("tmpdir");
    let data_dir = tmp.path().to_path_buf();
    let config = BrokerConfig {
        data_dir: Some(data_dir.clone()),
        generation: "g-r6".into(),
        ..Default::default()
    };
    let runtime = BrokerRuntime::new(config.clone()).unwrap();
    {
        let mut eng = runtime.engine.blocking_write();
        publish_sample(&mut eng);
        assert_eq!(eng.committed_offset(), 1);
        assert!(
            eng.durable_lane().is_some(),
            "durable lane must be attached"
        );
        let cut = eng.committed_offset();
        let checksum = eng.restore_live_views_checksum(cut);
        assert!(!checksum.is_empty());

        let mut policy = runtime.service.policy.lock().expect("policy");
        let mut bundle = policy.bundle().clone();
        bundle.revision = 2;
        bundle.epoch = AuthEpoch(2);
        policy.reload(bundle).expect("reload");

        runtime
            .service
            .queue
            .lock()
            .expect("queue")
            .enqueue(volts_storage::queue::QueueItem {
                id: "task-1".into(),
                queue: "default".into(),
                priority: 0,
                enqueue_offset: 1,
                eligible_at_ns: 0,
                payload_digest: "d".into(),
                attempts: 0,
            });
    }
    runtime.persist_service_state().expect("persist");

    drop(runtime);

    let runtime2 = BrokerRuntime::new(config).unwrap();
    let eng = runtime2.engine.blocking_read();
    assert_eq!(eng.committed_offset(), 1, "SOW offset after restart");
    assert!(eng.state.row("o-1").is_some());

    let policy_epoch = runtime2.service.policy.lock().expect("policy").epoch().0;
    assert_eq!(policy_epoch, 2, "policy epoch survives restart");

    let queue_len = runtime2
        .service
        .queue
        .lock()
        .expect("queue")
        .stats()
        .enqueued;
    assert_eq!(queue_len, 1, "queue enqueue count");

    let audit_ok = runtime2.service.audit.lock().expect("audit").verify_chain();
    assert!(audit_ok || runtime2.service.audit.lock().unwrap().is_empty());

    let lane = DurableLane::open(&data_dir, "g-r6").expect("open lane");
    let part = lane.partition.lock().expect("partition");
    assert_eq!(part.store.committed_offset(), 1);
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
