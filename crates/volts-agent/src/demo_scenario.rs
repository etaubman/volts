//! Multi-agent demo scenario emitter: coordinated incident replay for live showcases (Wave 7).

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::activity_feed::{ActivityFeedEvent, ActivityKind, ACTIVITY_TOPIC};
use crate::bus_schema::AgentHeaders;
use crate::guardrail::AgentPublishDraft;
use crate::multi_agent_channels::{
    collaboration_topics, AgentRole, HandoffEnvelope, HandoffIntent, HandoffParties,
};
use crate::priority_qos::lane_for_topic;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IncidentStep {
    pub offset_ms: u64,
    pub label: &'static str,
    pub kind: IncidentStepKind,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IncidentStepKind {
    MarketDataSpike,
    RiskAlert,
    AlgoUrgencyAdvisory,
    TraderApproval,
    ActivityNote,
}

/// Fixed timeline for demo replay (deterministic across hosts).
pub fn default_multi_agent_incident() -> Vec<IncidentStep> {
    vec![
        IncidentStep {
            offset_ms: 0,
            label: "md_spike",
            kind: IncidentStepKind::MarketDataSpike,
        },
        IncidentStep {
            offset_ms: 120,
            label: "risk_alert",
            kind: IncidentStepKind::RiskAlert,
        },
        IncidentStep {
            offset_ms: 350,
            label: "algo_advisory",
            kind: IncidentStepKind::AlgoUrgencyAdvisory,
        },
        IncidentStep {
            offset_ms: 800,
            label: "trader_approval",
            kind: IncidentStepKind::TraderApproval,
        },
        IncidentStep {
            offset_ms: 900,
            label: "activity_close",
            kind: IncidentStepKind::ActivityNote,
        },
    ]
}

#[derive(Debug, Clone)]
pub struct ScenarioPublish {
    pub emitted_at_ms: u64,
    pub draft: AgentPublishDraft,
}

/// Expand incident steps into publish drafts suitable for Volts tooling / demo bridges.
pub fn replay_multi_agent_incident(base_ms: u64, correlation_id: &str) -> Vec<ScenarioPublish> {
    let steps = default_multi_agent_incident();
    let mut out = Vec::with_capacity(steps.len() * 2);
    for step in steps {
        let emitted = base_ms.saturating_add(step.offset_ms);
        let headers = AgentHeaders {
            agent_id: agent_for_step(&step.kind).into(),
            correlation_id: correlation_id.to_string(),
            session_id: Some("wave7-demo".into()),
            emitted_at_ms: emitted,
            schema_version: 1,
        };
        match step.kind {
            IncidentStepKind::MarketDataSpike => {
                out.push(publish_draft(
                    "td.quotes",
                    "SPY",
                    emitted,
                    correlation_id,
                    "analytics-md",
                    json_payload(json!({
                        "symbol": "SPY",
                        "price": 501.25,
                        "msgRate": 48_000,
                        "spike": true
                    })),
                ));
            }
            IncidentStepKind::RiskAlert => {
                let key = format!("agent:alert:risk-1:{}", step.label);
                out.push(publish_draft(
                    "agent.alerts",
                    &key,
                    emitted,
                    correlation_id,
                    "risk-1",
                    json_payload(json!({
                        "alert_id": "risk-spy-spike",
                        "severity": "high",
                        "headline": "SPY quote rate exceeds policy",
                        "symbol": "SPY"
                    })),
                ));
                let handoff = HandoffEnvelope::new(
                    headers.clone(),
                    HandoffParties {
                        from_agent_id: "risk-1".into(),
                        from_role: AgentRole::Risk,
                        to_agent_id: "trader-desk".into(),
                        to_role: AgentRole::Trader,
                        suffix: "approval-spy-spike".into(),
                        intent: HandoffIntent::RequestApproval,
                        payload: json!({"symbol": "SPY"}),
                    },
                );
                out.push(publish_draft(
                    collaboration_topics::HANDOFFS,
                    &handoff.sow_key,
                    emitted,
                    correlation_id,
                    "risk-1",
                    serde_json::to_string(&handoff).unwrap_or_default(),
                ));
            }
            IncidentStepKind::AlgoUrgencyAdvisory => {
                out.push(publish_draft(
                    "agent.proposals",
                    "agent:proposal:algo-2:urgency-spy",
                    emitted,
                    correlation_id,
                    "algo-2",
                    json_payload(json!({
                        "proposal_id": "urgency-spy",
                        "action": "widen_spread",
                        "autonomy": "hitl_required",
                        "symbol": "SPY"
                    })),
                ));
            }
            IncidentStepKind::TraderApproval => {
                out.push(publish_draft(
                    "agent.decisions",
                    "agent:decision:trader-desk:approve-spy",
                    emitted,
                    correlation_id,
                    "trader-desk",
                    json_payload(json!({
                        "decision_id": "approve-spy",
                        "state": "approved",
                        "counterfactual_bps": -3.2
                    })),
                ));
            }
            IncidentStepKind::ActivityNote => {
                let mut ev = ActivityFeedEvent::new(
                    0,
                    ActivityKind::Approval,
                    headers,
                    format!("{ACTIVITY_TOPIC}:close"),
                    "Incident closed: trader approved algo urgency",
                );
                ev.symbol = Some("SPY".into());
                out.push(publish_draft(
                    ACTIVITY_TOPIC,
                    &ev.sow_key,
                    emitted,
                    correlation_id,
                    "trader-desk",
                    serde_json::to_string(&ev).unwrap_or_default(),
                ));
            }
        }
    }
    out.sort_by(|a, b| a.emitted_at_ms.cmp(&b.emitted_at_ms));
    out
}

fn agent_for_step(kind: &IncidentStepKind) -> &'static str {
    match kind {
        IncidentStepKind::MarketDataSpike => "analytics-md",
        IncidentStepKind::RiskAlert => "risk-1",
        IncidentStepKind::AlgoUrgencyAdvisory => "algo-2",
        IncidentStepKind::TraderApproval => "trader-desk",
        IncidentStepKind::ActivityNote => "trader-desk",
    }
}

fn json_payload(v: serde_json::Value) -> String {
    serde_json::to_string(&v).unwrap_or_else(|_| "{}".into())
}

fn publish_draft(
    topic: &str,
    sow_key: &str,
    _emitted_ms: u64,
    correlation_id: &str,
    agent_id: &str,
    payload_json: String,
) -> ScenarioPublish {
    ScenarioPublish {
        emitted_at_ms: _emitted_ms,
        draft: AgentPublishDraft {
            topic: topic.to_string(),
            sow_key: sow_key.to_string(),
            correlation_id: correlation_id.to_string(),
            agent_id: agent_id.to_string(),
            payload_json,
            allow_trading_topics: topic.starts_with("td."),
        },
    }
}

/// Returns QoS lane per publish (for schedulers verifying priority).
pub fn scenario_lane_plan(
    publishes: &[ScenarioPublish],
) -> Vec<(String, crate::priority_qos::QosLane)> {
    publishes
        .iter()
        .map(|p| (p.draft.topic.clone(), lane_for_topic(&p.draft.topic)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_is_deterministic_length() {
        let a = replay_multi_agent_incident(1_000, "corr");
        let b = replay_multi_agent_incident(1_000, "corr");
        assert_eq!(a.len(), b.len());
        assert!(a.len() >= 5);
    }

    #[test]
    fn critical_topics_precede_background_in_plan() {
        let pubs = replay_multi_agent_incident(0, "x");
        let lanes = scenario_lane_plan(&pubs);
        let md = lanes.iter().find(|(t, _)| t == "td.quotes").unwrap().1;
        let roi = lanes
            .iter()
            .find(|(t, _)| t == "agent.roi")
            .map(|(_, l)| *l);
        assert!(md < crate::priority_qos::QosLane::Background);
        assert!(roi.is_none());
    }
}
