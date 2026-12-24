//! Regression: per-publish full checkpoints must not run on the hot path.

use std::sync::Arc;

use tempfile::TempDir;
use volts_broker::{BrokerConfig, BrokerRuntime, CheckpointPolicy};
use volts_storage::count_checkpoints;

fn publish_many(engine: &mut volts_broker::Engine, n: usize) {
    for i in 0..n {
        let data = serde_json::json!({
            "region": "EMEA",
            "status": "WORKING",
            "filled": i,
            "desk": "d1",
            "currency": "USD",
            "instrument_id": "INS1",
            "quantity": 100
        });
        engine
            .publish(format!("k-{i}"), Some(data), false, None, "rid")
            .expect("publish");
    }
}

#[test]
fn thousand_publishes_do_not_create_thousand_checkpoints() {
    let tmp = TempDir::new().expect("tmpdir");
    let data_dir = tmp.path().to_path_buf();
    let config = BrokerConfig {
        data_dir: Some(data_dir.clone()),
        generation: "g-cp".into(),
        checkpoint_policy: CheckpointPolicy {
            interval_secs: 3600,
            every_commits: 100_000,
            retain: 2,
        },
        ..Default::default()
    };
    let runtime = BrokerRuntime::new(config).unwrap();
    {
        let mut eng = runtime.engine.blocking_write();
        publish_many(&mut eng, 1200);
        assert_eq!(eng.committed_offset(), 1200);
    }

    let part_dir = data_dir.join("partition");
    let snaps = count_checkpoints(&part_dir).expect("count");
    assert_eq!(
        snaps, 0,
        "journal-only hot path must not create checkpoint snapshots"
    );
}

#[test]
fn broker_restart_recovers_after_journal_only_publishes() {
    let tmp = TempDir::new().expect("tmpdir");
    let data_dir = tmp.path().to_path_buf();
    let config = BrokerConfig {
        data_dir: Some(data_dir.clone()),
        generation: "g-restart".into(),
        checkpoint_policy: CheckpointPolicy {
            interval_secs: 3600,
            every_commits: 100_000,
            retain: 2,
        },
        ..Default::default()
    };
    let runtime = BrokerRuntime::new(config.clone()).unwrap();
    {
        let mut eng = runtime.engine.blocking_write();
        publish_many(&mut eng, 50);
    }
    runtime.persist_service_state().expect("persist");
    drop(runtime);

    let runtime2 = BrokerRuntime::new(config).unwrap();
    let eng = runtime2.engine.blocking_read();
    assert_eq!(eng.committed_offset(), 50);
    assert!(eng.state.row("k-0").is_some());
    assert!(eng.state.row("k-49").is_some());
}

#[tokio::test]
async fn topic_partition_checkpoints_are_throttled() {
    let tmp = TempDir::new().expect("tmpdir");
    let data_dir = tmp.path().to_path_buf();
    let config = BrokerConfig {
        data_dir: Some(data_dir.clone()),
        generation: "g-topic".into(),
        checkpoint_policy: CheckpointPolicy {
            interval_secs: 3600,
            every_commits: 100_000,
            retain: 2,
        },
        ..Default::default()
    };
    let runtime = Arc::new(BrokerRuntime::new(config).unwrap());
    let topics = runtime.topics.clone();
    let quotes = topics.engine_for(Some("quotes")).await.unwrap();
    {
        let mut eng = quotes.write().await;
        publish_many(&mut eng, 800);
    }

    let quotes_part = data_dir.join("topics").join("quotes").join("partition");
    let snaps = count_checkpoints(&quotes_part).expect("count");
    assert_eq!(
        snaps, 0,
        "quotes topic must not checkpoint on every publish"
    );
}
