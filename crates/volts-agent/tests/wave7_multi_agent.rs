//! Wave 7: multi-agent handoffs, copilot queries, QoS lanes, and demo replay.

use volts_agent::{
    apply_copilot_query, build_backend_monitor_payload, build_copilot_read_model,
    collaboration_topics, default_multi_agent_incident, is_collaboration_topic, lane_for_topic,
    partitioned_sow_key, replay_multi_agent_incident, scenario_lane_plan, sort_topics_by_qos,
    validate_agent_publish, ActivityFeedBuffer, ActivityKind, AgentPublishDraft, AgentRole,
    CopilotQueryPreset, CopilotReadModelInput, CopilotSowRow, GuardrailConfig, HandoffEnvelope,
    HandoffIntent, HandoffParties, QosLane, ACTIVITY_TOPIC,
};
use volts_agent::{ActivityFeedEvent, AgentHeaders};

#[test]
fn handoff_publish_passes_guardrails() {
    let handoff = HandoffEnvelope::new(
        AgentHeaders {
            agent_id: "risk-1".into(),
            correlation_id: "wave7".into(),
            emitted_at_ms: 1,
            schema_version: 1,
            ..Default::default()
        },
        HandoffParties {
            from_agent_id: "risk-1".into(),
            from_role: AgentRole::Risk,
            to_agent_id: "algo-2".into(),
            to_role: AgentRole::Algo,
            suffix: "deleg-1".into(),
            intent: HandoffIntent::Delegate,
            payload: serde_json::json!({"symbol": "NVDA"}),
        },
    );
    let payload_json = serde_json::to_string(&handoff).unwrap();
    let draft = AgentPublishDraft {
        topic: collaboration_topics::HANDOFFS.into(),
        sow_key: handoff.sow_key,
        correlation_id: "wave7".into(),
        agent_id: "risk-1".into(),
        payload_json,
        allow_trading_topics: false,
    };
    validate_agent_publish(&draft, &GuardrailConfig::default()).expect("handoff valid");
    assert!(is_collaboration_topic(collaboration_topics::HANDOFFS));
}

#[test]
fn qos_lane_sort_matches_incident_replay() {
    let pubs = replay_multi_agent_incident(10_000, "inc-1");
    let topic_names: Vec<String> = pubs.iter().map(|p| p.draft.topic.clone()).collect();
    let sorted = sort_topics_by_qos(&topic_names);
    let lanes: Vec<_> = sorted.iter().map(|t| lane_for_topic(t)).collect();
    assert!(lanes.windows(2).all(|w| w[0] <= w[1]));
    let plan = scenario_lane_plan(&pubs);
    assert!(plan.iter().any(|(t, _)| t == "agent.alerts"));
}

#[test]
fn activity_feed_and_copilot_read_model() {
    let mut feed = ActivityFeedBuffer::default();
    feed.push(ActivityFeedEvent::new(
        0,
        ActivityKind::Proposal,
        AgentHeaders {
            correlation_id: "c".into(),
            emitted_at_ms: 50,
            ..Default::default()
        },
        "act:1",
        "proposal opened",
    ));

    let rows = vec![CopilotSowRow {
        topic: "agent.alerts".into(),
        sow_key: "k".into(),
        emitted_at_ms: 40,
        agent_id: Some("risk-1".into()),
        agent_role: Some(AgentRole::Risk),
        symbol: Some("SPY".into()),
        severity: Some("high".into()),
        payload_json: r#"{"headline":"test"}"#.into(),
    }];

    let model = build_copilot_read_model(CopilotReadModelInput {
        generated_at_ms: 100,
        broker_generation: "gen",
        sow_rows: &rows,
        advisories: &[],
        activity: feed.events(),
        topic_probes: &[],
        max_highlights: 5,
        max_activity: 5,
    });
    assert_eq!(model.active_alert_count, 1);
    assert!(!model.activity_tail.is_empty());

    let monitor =
        build_backend_monitor_payload(100, "gen", &[], &[], &[], &[(QosLane::Interactive, 100)]);
    assert!(!monitor.lag_budgets.is_empty());
}

#[test]
fn copilot_query_preset_symbol_scoped() {
    let q = CopilotQueryPreset::SymbolScoped.build(1_000, Some("AAPL"));
    let rows = vec![
        CopilotSowRow {
            topic: "agent.alerts".into(),
            sow_key: "a".into(),
            emitted_at_ms: 900,
            agent_id: None,
            agent_role: None,
            symbol: Some("AAPL".into()),
            severity: None,
            payload_json: "{}".into(),
        },
        CopilotSowRow {
            topic: "agent.alerts".into(),
            sow_key: "b".into(),
            emitted_at_ms: 900,
            agent_id: None,
            agent_role: None,
            symbol: Some("MSFT".into()),
            severity: None,
            payload_json: "{}".into(),
        },
    ];
    let out = apply_copilot_query(&q, &rows);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].symbol.as_deref(), Some("AAPL"));
}

#[test]
fn partition_keys_differ_by_role() {
    let a = partitioned_sow_key(AgentRole::Risk, "a1", "x");
    let b = partitioned_sow_key(AgentRole::Algo, "a1", "x");
    assert_ne!(a, b);
    assert!(default_multi_agent_incident().len() >= 5);
    assert_eq!(ACTIVITY_TOPIC, "agent.activity");
}
