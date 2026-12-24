//! Topic contracts, publish checks and diagnostics for Volts agent traffic.
//!
//! * [`bus_schema`] and [`live_ai_topics`] define shared envelopes and topic names.
//! * [`guardrail`], [`adversarial`] and [`agent_quota`] provide checks used by
//!   the broker's agent publish gate. The broker separately authenticates
//!   sessions and decides which actions and topics each principal may use.
//! * [`sow_introspection`] and [`copilot_read_model`] summarize supplied state.
//!   Apply access rules before passing records into these helpers.
//! * [`offline_replay`] and [`demo_scenario`] generate synthetic events for
//!   repeatable exercises. Use broker offsets and stored records when
//!   investigating a real incident.
//!
//! Classifiers and diagnostic reports describe suggested actions. Queue
//! management, replication and administrative changes belong to the caller.

pub mod activity_feed;
pub mod adversarial;
pub mod agent_quota;
pub mod wave9;

pub mod ai_fanout;
pub mod ai_metrics;
pub mod ai_query;
pub mod async_guard;
pub mod audit_publisher;
pub mod backend_monitor;
pub mod bus_schema;
pub mod copilot_query;
pub mod copilot_read_model;
pub mod demo_scenario;
pub mod guardrail;
pub mod health_backpressure;
pub mod live_ai_schema;
pub mod live_ai_topics;
pub mod multi_agent_channels;
pub mod offline_replay;
pub mod priority_qos;
pub mod provenance;
pub mod replay_diff;
pub mod replication_explainer;
pub mod safety_telemetry;
pub mod slow_consumer;
pub mod sow_introspection;
pub mod sow_live_stream;
pub mod sow_resilience;
pub mod topic_anomaly;
pub mod topic_wildcard;

pub use activity_feed::{ActivityFeedBuffer, ActivityFeedEvent, ActivityKind, ACTIVITY_TOPIC};
pub use adversarial::{
    is_escalation_topic, sanitize_text_field, validate_adversarial_agent_publish,
    validate_copilot_query_publish, validate_copilot_response_publish, AdversarialAuditLog,
    AdversarialError, BlockedAdversarialAttempt, CopilotQueryEnvelope, MAX_COPILOT_TEXT_BYTES,
    MAX_HANDLER_JSON_BYTES,
};
pub use agent_quota::{
    AgentQuotaConfig, AgentQuotaRegistry, DestructiveAdminAction, DualControlError,
    DualControlTicket, QuotaError, QuotaSnapshot,
};
pub use ai_fanout::{
    classify_fanout_lane, default_ai_telemetry_slow_policy, slow_policy_for_topic, AiFanoutLane,
    AiSlowAction, AiSlowClientPolicy, DEFAULT_AI_TELEMETRY_CONFLATE_KEYS,
};
pub use ai_metrics::{AiTopicCounters, AiTopicMetricsSnapshot};
pub use ai_query::{query_sow_slice, AiQueryableRow, AiSowSlice, AiTopicFilter, FieldPredicate};
pub use async_guard::{run_with_cancel, AsyncTaskRegistry, AsyncTaskSnapshot};
pub use audit_publisher::{AgentAuditBody, AgentAuditPublisher, ApprovalStatus};
pub use backend_monitor::{
    build_backend_monitor_payload, infer_agent_role, subscription_probe, AgentPublishRateProbe,
    AgentSubscriptionProbe, BackendMonitorPayload, LagBudgetStatus, TopicSowCardinality,
};
pub use bus_schema::{
    canonical_agent_sow_v2_json, decode_agent_sow_v2, envelope_from_json, envelope_to_json,
    is_agent_bus_topic, parse_agent_sow_document, topics, AgentEnvelope, AgentHeaders,
    AgentMessageKind, AgentSowDocumentV2, AgentSowKindV2, AgentSowV2Error, AgentSowVersionStats,
    AgentSowWireV1, HeartbeatBody, ParsedAgentSow, SowKeyConvention, AGENT_SOW_SCHEMA_V2,
};
pub use copilot_query::{apply_copilot_query, CopilotQuery, CopilotQueryPreset, CopilotSowRow};
pub use copilot_read_model::{
    build_copilot_read_model, CopilotHighlight, CopilotReadModel, CopilotReadModelInput,
};
pub use demo_scenario::{
    default_multi_agent_incident, replay_multi_agent_incident, scenario_lane_plan, IncidentStep,
    IncidentStepKind, ScenarioPublish,
};
pub use guardrail::{
    validate_agent_publish, AgentPublishDraft, CorrelationHeaders, GuardrailConfig, GuardrailError,
};
pub use health_backpressure::{
    copilot_isolation_finding, explain_broker_health, BrokerHealthInput, HealthFinding,
    HealthReport, Severity,
};
pub use live_ai_schema::{validate_live_ai_publish, AgentSowWireEnvelope, LiveAiSchemaError};
pub use live_ai_topics::{
    is_ai_telemetry_topic, is_core_trading_hot_topic, is_live_ai_topic, wave6,
    WAVE6_SCHEMA_VERSION, WAVE6_SCHEMA_VERSION_MIN,
};
pub use multi_agent_channels::{
    collaboration_topics, default_coordination_topics_for_kind, is_collaboration_topic,
    partitioned_sow_key, AgentRole, CoordinationAction, CoordinationMessage, HandoffEnvelope,
    HandoffIntent, HandoffParties,
};
pub use offline_replay::{generate_offline_replay, OfflineReplayConfig, ReplayEvent};
pub use priority_qos::{
    compare_delivery_tasks, lane_for_topic, sort_topics_by_qos, LaneLagBudget, QosLane,
};
pub use provenance::{attach_provenance_to_envelope_json, extract_provenance, AiProvenance};
pub use replay_diff::{
    diff_sequence_window, diff_time_slice, SowDiffEntry, SowDiffOptions, SowDiffReport,
    TimedMutation,
};
pub use replication_explainer::{explain_replication, HaExplanation, HaSeverity, ReplicationProbe};
pub use safety_telemetry::{
    build_safety_telemetry, SafetyCountersSnapshot, SafetyTelemetryReport, SafetyViolationCounters,
};
pub use slow_consumer::{
    advise_slow_consumers, MitigationRecommendation, SlowConsumerAdvisory, SlowConsumerCause,
    SubscriberProbe,
};
pub use sow_introspection::{
    build_query_snapshot, QuerySnapshotOptions, SowQuerySnapshot, SowTopicProbe, SowTopicSummary,
    TopicHealthHint,
};
pub use sow_live_stream::{
    apply_stream_frame, build_snapshot_stream, SowHydratedState, SowRow, SowStreamFrame,
};
pub use sow_resilience::{
    apply_catch_up_frames, merge_split_brain, SowCatchUpReport, SowCatchUpState, SowResilienceError,
};
pub use topic_anomaly::{
    AnomalyDetectorConfig, AnomalyKind, TopicAnomalyBody, TopicAnomalyDetector, TopicSample,
};
pub use topic_wildcard::{sanitize_topic_label, topic_grant_matches, TopicMatchError};

/// Lightweight gate for CI smoke: library constructs and schema constants are coherent.
///
/// # Examples
///
/// ```
/// volts_agent::verify_agent_bus_schema().expect("agent bus schema");
/// ```
pub fn verify_agent_bus_schema() -> anyhow::Result<()> {
    anyhow::ensure!(
        is_agent_bus_topic(topics::HEARTBEAT),
        "heartbeat topic missing"
    );
    anyhow::ensure!(topics::ALL.len() == 5, "expected five agent topics");
    anyhow::ensure!(wave6::ALL.len() >= 5, "wave6 topic catalog too small");
    anyhow::ensure!(
        is_ai_telemetry_topic(wave6::COPILOT_RESPONSE),
        "copilot response must be telemetry class"
    );
    anyhow::ensure!(
        MAX_HANDLER_JSON_BYTES >= MAX_COPILOT_TEXT_BYTES,
        "wave8 size constants"
    );
    Ok(())
}
