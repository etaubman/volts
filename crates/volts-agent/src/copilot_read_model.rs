//! Copilot read-model aggregations: join alerts, advisories, and topic health (Wave 7).

use serde::{Deserialize, Serialize};

use crate::activity_feed::ActivityFeedEvent;
use crate::copilot_query::{apply_copilot_query, CopilotQueryPreset, CopilotSowRow};
use crate::slow_consumer::SlowConsumerAdvisory;
use crate::sow_introspection::{build_query_snapshot, QuerySnapshotOptions, SowTopicProbe};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CopilotReadModel {
    pub generated_at_ms: u64,
    pub broker_generation: String,
    pub active_alert_count: usize,
    pub pending_proposal_count: usize,
    pub advisory_count: usize,
    pub activity_tail: Vec<ActivityFeedEvent>,
    pub topic_health: serde_json::Value,
    pub joined_highlights: Vec<CopilotHighlight>,
    pub truncated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CopilotHighlight {
    pub kind: String,
    pub headline: String,
    pub topic: String,
    pub sow_key: String,
    pub emitted_at_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct CopilotReadModelInput<'a> {
    pub generated_at_ms: u64,
    pub broker_generation: &'a str,
    pub sow_rows: &'a [CopilotSowRow],
    pub advisories: &'a [SlowConsumerAdvisory],
    pub activity: &'a [ActivityFeedEvent],
    pub topic_probes: &'a [SowTopicProbe],
    pub max_highlights: usize,
    pub max_activity: usize,
}

/// Build a single JSON snapshot for Trader Desktop copilot and Backend Monitor.
pub fn build_copilot_read_model(input: CopilotReadModelInput<'_>) -> CopilotReadModel {
    let alerts_q = CopilotQueryPreset::ActiveRiskAlerts.build(input.generated_at_ms, None);
    let proposals_q = CopilotQueryPreset::PendingProposals.build(input.generated_at_ms, None);

    let alerts = apply_copilot_query(&alerts_q, input.sow_rows);
    let proposals = apply_copilot_query(&proposals_q, input.sow_rows);

    let topic_snap = build_query_snapshot(
        input.generated_at_ms,
        input.broker_generation,
        input.topic_probes,
        QuerySnapshotOptions {
            max_topics: 32,
            max_json_bytes: 16_384,
        },
    );

    let mut highlights = Vec::new();
    for r in alerts.iter().take(input.max_highlights / 2) {
        highlights.push(CopilotHighlight {
            kind: "alert".into(),
            headline: headline_from_payload(&r.payload_json),
            topic: r.topic.clone(),
            sow_key: r.sow_key.clone(),
            emitted_at_ms: r.emitted_at_ms,
            symbol: r.symbol.clone(),
        });
    }
    for r in proposals.iter().take(input.max_highlights / 2) {
        highlights.push(CopilotHighlight {
            kind: "proposal".into(),
            headline: headline_from_payload(&r.payload_json),
            topic: r.topic.clone(),
            sow_key: r.sow_key.clone(),
            emitted_at_ms: r.emitted_at_ms,
            symbol: r.symbol.clone(),
        });
    }
    highlights.sort_by(|a, b| b.emitted_at_ms.cmp(&a.emitted_at_ms));

    let activity_tail: Vec<_> = input
        .activity
        .iter()
        .rev()
        .take(input.max_activity)
        .cloned()
        .collect();

    let truncated = alerts.len() + proposals.len() > input.max_highlights
        || input.activity.len() > input.max_activity
        || topic_snap.truncated;

    CopilotReadModel {
        generated_at_ms: input.generated_at_ms,
        broker_generation: input.broker_generation.to_string(),
        active_alert_count: alerts.len(),
        pending_proposal_count: proposals.len(),
        advisory_count: input.advisories.len(),
        activity_tail,
        topic_health: serde_json::to_value(&topic_snap).unwrap_or_default(),
        joined_highlights: highlights,
        truncated,
    }
}

fn headline_from_payload(payload_json: &str) -> String {
    let Ok(v) = serde_json::from_str::<serde_json::Value>(payload_json) else {
        return "update".into();
    };
    for key in ["headline", "summary", "action", "intent"] {
        if let Some(s) = v.get(key).and_then(|x| x.as_str()) {
            return s.to_string();
        }
    }
    "update".into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::copilot_query::CopilotSowRow;

    #[test]
    fn read_model_joins_alerts_and_proposals() {
        let rows = vec![
            CopilotSowRow {
                topic: "agent.alerts".into(),
                sow_key: "a1".into(),
                emitted_at_ms: 100,
                agent_id: None,
                agent_role: None,
                symbol: Some("SPY".into()),
                severity: Some("high".into()),
                payload_json: r#"{"headline":"vol spike"}"#.into(),
            },
            CopilotSowRow {
                topic: "agent.proposals".into(),
                sow_key: "p1".into(),
                emitted_at_ms: 90,
                agent_id: None,
                agent_role: None,
                symbol: None,
                severity: None,
                payload_json: r#"{"action":"reduce"}"#.into(),
            },
        ];
        let model = build_copilot_read_model(CopilotReadModelInput {
            generated_at_ms: 200,
            broker_generation: "g",
            sow_rows: &rows,
            advisories: &[],
            activity: &[],
            topic_probes: &[],
            max_highlights: 10,
            max_activity: 5,
        });
        assert_eq!(model.active_alert_count, 1);
        assert_eq!(model.pending_proposal_count, 1);
        assert_eq!(model.joined_highlights.len(), 2);
    }
}
