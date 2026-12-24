//! Golden agent SOW v2 fixtures (W12-08 / G03).

use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{json, Value};
use volts_agent::{
    decode_agent_sow_v2, parse_agent_sow_document, AgentSowDocumentV2, AgentSowKindV2,
    AgentSowVersionStats, ParsedAgentSow, AGENT_SOW_SCHEMA_V2,
};

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../..")
        .canonicalize()
        .expect("workspace root")
}

fn golden_path(name: &str) -> PathBuf {
    workspace_root()
        .join("qualification/contracts/golden")
        .join(name)
}

fn load_golden(name: &str) -> String {
    fs::read_to_string(golden_path(name)).unwrap_or_else(|e| panic!("read {name}: {e}"))
}

fn assert_round_trip_golden(name: &str) {
    let golden = load_golden(name);
    let golden_v: Value = serde_json::from_str(&golden).expect("golden json");
    let doc = decode_agent_sow_v2(&golden).unwrap_or_else(|e| panic!("decode {name}: {e}"));
    assert_eq!(doc.schema, AGENT_SOW_SCHEMA_V2);
    let round: Value = serde_json::to_value(&doc).expect("encode");
    assert_eq!(round, golden_v, "logical mismatch for {name}");
    let parsed = parse_agent_sow_document(&doc.topic, &golden).expect("parse");
    assert!(matches!(parsed, ParsedAgentSow::V2(_)));
    let mut stats = AgentSowVersionStats::default();
    stats.record(&parsed, &doc.topic);
    assert_eq!(stats.v2_total(), 1);
}

#[test]
fn golden_agent_proposal() {
    assert_round_trip_golden("agent-proposal.json");
}

#[test]
fn golden_agent_decision() {
    assert_round_trip_golden("agent-decision.json");
}

#[test]
fn golden_agent_alert() {
    assert_round_trip_golden("agent-alert.json");
}

#[test]
fn golden_agent_heartbeat() {
    assert_round_trip_golden("agent-heartbeat.json");
}

#[test]
fn golden_agent_debate() {
    assert_round_trip_golden("agent-debate.json");
}

#[test]
fn golden_agent_remove() {
    assert_round_trip_golden("agent-remove.json");
}

#[test]
fn golden_agent_new_generation() {
    assert_round_trip_golden("agent-new-generation.json");
}

#[test]
fn encode_proposal_matches_golden() {
    let doc = AgentSowDocumentV2 {
        schema: AGENT_SOW_SCHEMA_V2,
        topic: "agent.proposals".into(),
        key: "ACCT-1:prop-42".into(),
        generation: "01JFEXAMPLE".into(),
        seq: 12,
        kind: AgentSowKindV2::Upsert,
        emitted_at_ms: 1_796_000_000_456,
        agent_id: "venue-triage".into(),
        audit_seq: 88,
        watermark_seq: None,
        data: json!({
            "accountId": "ACCT-1",
            "proposalId": "prop-42",
            "revision": 3,
            "payloadDigest": "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "actionClass": "dark_sweep_reroute",
            "expiresAtMs": 1_796_000_300_000_u64,
        }),
    };
    let golden_v: Value = serde_json::from_str(&load_golden("agent-proposal.json")).unwrap();
    let wire: Value = serde_json::to_value(&doc).unwrap();
    assert_eq!(wire, golden_v);
}

#[test]
fn v1_envelope_is_counted_separately() {
    let body = r#"{"topic":"agent.proposals","seq":1,"kind":"sow","emitted_at_ms":1,"data":{}}"#;
    let parsed = parse_agent_sow_document("agent.proposals", body).unwrap();
    assert!(matches!(parsed, ParsedAgentSow::V1(_)));
    let mut stats = AgentSowVersionStats::default();
    stats.record(&parsed, "agent.proposals");
    assert_eq!(stats.v1_total(), 1);
    assert_eq!(stats.v2_total(), 0);
}

#[test]
fn unknown_schema_is_isolated_not_decoded_as_v2() {
    let raw = fs::read_to_string(
        workspace_root().join("qualification/contracts/invalid/agent-unknown-schema.json"),
    )
    .expect("invalid golden");
    let parsed = parse_agent_sow_document("agent.proposals", &raw).unwrap();
    assert!(matches!(parsed, ParsedAgentSow::UnknownVersion { .. }));
    let mut stats = AgentSowVersionStats::default();
    stats.record(&parsed, "agent.proposals");
    assert_eq!(stats.unknown_total(), 1);
    decode_agent_sow_v2(&raw).expect_err("must not decode unknown schema with defaults");
}

#[test]
fn corrupt_schema_field_fails_negative_control() {
    let mut v: Value = serde_json::from_str(&load_golden("agent-proposal.json")).unwrap();
    if let Some(obj) = v.as_object_mut() {
        obj.remove("agentId");
    }
    let broken = v.to_string();
    decode_agent_sow_v2(&broken).expect_err("missing field");
}
