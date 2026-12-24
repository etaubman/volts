//! Wave 6 integration: SOW stream, query slice, schema, provenance, replay, metrics.

use serde_json::json;
use volts_agent::{
    apply_stream_frame, attach_provenance_to_envelope_json, build_snapshot_stream,
    classify_fanout_lane, default_ai_telemetry_slow_policy, extract_provenance,
    generate_offline_replay, is_ai_telemetry_topic, query_sow_slice, validate_live_ai_publish,
    verify_agent_bus_schema, wave6, AiFanoutLane, AiProvenance, AiQueryableRow, AiSlowAction,
    AiTopicCounters, AiTopicFilter, OfflineReplayConfig, SowHydratedState, SowRow,
};

#[test]
fn wave6_schema_gate_and_topics() {
    verify_agent_bus_schema().expect("schema");
    assert!(is_ai_telemetry_topic(wave6::SAFETY_TELEMETRY));
    assert_eq!(
        classify_fanout_lane(wave6::COPILOT_QUERY),
        AiFanoutLane::AiTelemetry
    );
    assert_eq!(
        default_ai_telemetry_slow_policy().action,
        AiSlowAction::Conflate
    );
}

#[test]
fn wave6_sow_snapshot_delta_and_query() {
    let rows = vec![SowRow {
        key: "k".into(),
        version: 1,
        payload: json!({"severity":"high","symbol":"AAPL"}),
    }];
    let frames = build_snapshot_stream(wave6::ALERT_TRIAGE, &rows, 1, 5);
    let mut hydrated = SowHydratedState::default();
    for f in &frames {
        apply_stream_frame(&mut hydrated, f);
    }
    assert_eq!(hydrated.resume_offset, 5);

    let slice = query_sow_slice(
        &AiTopicFilter {
            topic: wave6::ALERT_TRIAGE.into(),
            ..Default::default()
        },
        &[AiQueryableRow {
            topic: wave6::ALERT_TRIAGE.into(),
            key: "k".into(),
            payload: rows[0].payload.clone(),
        }],
    );
    assert_eq!(slice.matched_rows, 1);
}

#[test]
fn wave6_provenance_schema_and_replay() {
    let replay = generate_offline_replay(&OfflineReplayConfig::default(), 3);
    assert_eq!(replay.len(), 3);
    for ev in &replay {
        validate_live_ai_publish(&ev.topic, &ev.payload_json).expect("valid");
        let prov = extract_provenance(&serde_json::from_str(&ev.payload_json).unwrap())
            .expect("provenance");
        assert!(!prov.correlation_id.is_empty());
    }

    let body = json!({
        "kind":"alert","topic":"agent.alerts","sowKey":"k","headers":{},"body":{}
    });
    let stamped = attach_provenance_to_envelope_json(
        &body.to_string(),
        &AiProvenance {
            agent_id: "a".into(),
            correlation_id: "c".into(),
            request_id: None,
            emitted_at_ms: 1,
            publisher_instance: None,
        },
    )
    .expect("stamp");
    validate_live_ai_publish("agent.alerts", &stamped).expect("typed");
}

#[test]
fn wave6_metrics_accumulate() {
    let m = AiTopicCounters::default();
    m.record_publish(50, 2);
    m.record_slow_drop(1);
    let snap = m.snapshot();
    assert_eq!(snap.publishes, 1);
    assert_eq!(snap.sow_row_count, 2);
}
