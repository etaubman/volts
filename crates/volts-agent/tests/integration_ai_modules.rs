//! Integration coverage across AI-native VOLTS modules.

use volts_agent::{
    advise_slow_consumers, build_query_snapshot, diff_time_slice, explain_broker_health,
    explain_replication, topics, validate_agent_publish, verify_agent_bus_schema,
    AgentAuditPublisher, AgentPublishDraft, ApprovalStatus, BrokerHealthInput, GuardrailConfig,
    QuerySnapshotOptions, ReplicationProbe, SowDiffOptions, SubscriberProbe, TimedMutation,
    TopicAnomalyDetector, TopicSample,
};
use volts_instrument::{AllocationSnapshot, QueueSnapshot};

#[test]
fn integration_schema_and_guardrail() {
    verify_agent_bus_schema().expect("schema gate");

    let draft = AgentPublishDraft {
        topic: topics::PROPOSALS.into(),
        sow_key: "agent:proposal:fleet-1:req-9".into(),
        correlation_id: "corr".into(),
        agent_id: "fleet-1".into(),
        payload_json: r#"{"intent":"amend"}"#.into(),
        allow_trading_topics: false,
    };
    validate_agent_publish(&draft, &GuardrailConfig::default()).expect("valid publish");
}

#[test]
fn integration_end_to_end_diagnostics() {
    let health = explain_broker_health(&BrokerHealthInput {
        received: 1,
        committed: 1,
        enqueued: 1,
        transmitted: 1,
        rejected: 0,
        snapshot_overruns: 0,
        queues: QueueSnapshot {
            ingress_depth: 0,
            ingress_delay_ns: 0,
            delivery_depth: 0,
            delivery_delay_ns: 0,
            credits_returned: 0,
            enqueue_rejected: 0,
        },
        allocation: AllocationSnapshot {
            allocations: 0,
            bytes_allocated: 0,
            pool_hits: 0,
            pool_misses: 0,
            retained_bytes: 0,
            high_water_bytes: 1,
            rejected_reservations: 0,
        },
        slow_backlogged: 0,
        slow_dropped_newest: 0,
        slow_dropped_oldest: 0,
        slow_disconnects: 0,
        wal_fenced_lanes: 0,
        wal_inline_syncs: 0,
        recovery_status: "ready".into(),
    });
    assert!(!health.summary.is_empty());

    let ha = explain_replication(&ReplicationProbe {
        role: "primary".into(),
        epoch: 1,
        leader_node: Some("n1".into()),
        leader_admin: None,
        replica_lag_ms: None,
        fenced: false,
        fence_epoch: None,
        history_epochs: vec![1],
        reseed_topics: Default::default(),
        last_promotion_ms: None,
        split_brain_prevented: false,
    });
    assert!(!ha.trader_narrative.is_empty());

    let advisories = advise_slow_consumers(
        &[SubscriberProbe {
            subscription_id: "s".into(),
            consumer_label: "analytics".into(),
            topic: "orders".into(),
            lag_records: 900,
            backlog_bytes: 0,
            idle_ms: 100,
            policy: "conflate".into(),
            disconnect_eligible: true,
            critical_path: false,
        }],
        10_000.0,
    );
    assert_eq!(advisories.len(), 1);

    let snapshot = build_query_snapshot(0, "g", &[], QuerySnapshotOptions::default());
    assert_eq!(snapshot.topic_count, 0);

    let diff = diff_time_slice(
        10_000,
        Some("orders"),
        &[TimedMutation {
            wall_ms: 9_000,
            offset: 1,
            topic: "orders".into(),
            key: "k".into(),
            kind: "replace".into(),
            before_summary: None,
            after_summary: None,
        }],
        SowDiffOptions::default(),
    );
    assert_eq!(diff.changes.len(), 1);

    let mut audit = AgentAuditPublisher::new();
    let _ = audit.record(
        "a",
        "c",
        1,
        "test",
        None,
        None,
        None,
        None,
        ApprovalStatus::NotRequired,
    );
    assert_eq!(audit.seq(), 1);

    let mut anomaly = TopicAnomalyDetector::default();
    for i in 0..5 {
        let _ = anomaly.observe(
            TopicSample {
                topic: "orders".into(),
                wall_ms: i,
                messages: 10,
                bytes: 50,
                newest_staleness_ms: 10,
            },
            "agent",
            "corr",
        );
    }
}
