//! Copilot query DSL and filter presets over Volts SOW rows (Wave 7).

use serde::{Deserialize, Serialize};

use crate::multi_agent_channels::AgentRole;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CopilotSowRow {
    pub topic: String,
    pub sow_key: String,
    pub emitted_at_ms: u64,
    pub agent_id: Option<String>,
    pub agent_role: Option<AgentRole>,
    pub symbol: Option<String>,
    pub severity: Option<String>,
    pub payload_json: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CopilotQuery {
    pub topics: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub severity: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_role: Option<AgentRole>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_window_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub anchor_ms: Option<u64>,
    pub top_n: usize,
    pub sort_newest_first: bool,
}

impl Default for CopilotQuery {
    fn default() -> Self {
        Self {
            topics: vec!["agent.alerts".into(), "agent.proposals".into()],
            symbol: None,
            severity: None,
            agent_role: None,
            agent_id: None,
            time_window_ms: None,
            anchor_ms: None,
            top_n: 50,
            sort_newest_first: true,
        }
    }
}

/// Named presets for operations console / Backend Monitor copilot panels.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopilotQueryPreset {
    ActiveRiskAlerts,
    PendingProposals,
    RecentApprovals,
    SymbolScoped,
}

impl CopilotQueryPreset {
    pub fn build(self, anchor_ms: u64, symbol: Option<&str>) -> CopilotQuery {
        match self {
            Self::ActiveRiskAlerts => CopilotQuery {
                topics: vec!["agent.alerts".into()],
                severity: Some("high".into()),
                time_window_ms: Some(300_000),
                anchor_ms: Some(anchor_ms),
                top_n: 25,
                ..Default::default()
            },
            Self::PendingProposals => CopilotQuery {
                topics: vec!["agent.proposals".into()],
                time_window_ms: Some(86_400_000),
                anchor_ms: Some(anchor_ms),
                top_n: 40,
                ..Default::default()
            },
            Self::RecentApprovals => CopilotQuery {
                topics: vec!["agent.decisions".into(), "agent.activity".into()],
                time_window_ms: Some(3_600_000),
                anchor_ms: Some(anchor_ms),
                agent_role: Some(AgentRole::Trader),
                top_n: 30,
                ..Default::default()
            },
            Self::SymbolScoped => CopilotQuery {
                topics: vec![
                    "agent.alerts".into(),
                    "agent.proposals".into(),
                    "td.quotes".into(),
                ],
                symbol: symbol.map(str::to_string),
                time_window_ms: Some(900_000),
                anchor_ms: Some(anchor_ms),
                top_n: 20,
                ..Default::default()
            },
        }
    }
}

/// Deterministic filter + sort + top-N over in-memory rows (broker admin / copilot use).
pub fn apply_copilot_query(query: &CopilotQuery, rows: &[CopilotSowRow]) -> Vec<CopilotSowRow> {
    let anchor = query.anchor_ms.unwrap_or(u64::MAX);
    let mut matched: Vec<CopilotSowRow> = rows
        .iter()
        .filter(|r| query.topics.is_empty() || query.topics.iter().any(|t| t == &r.topic))
        .filter(|r| match &query.symbol {
            Some(s) => r.symbol.as_deref() == Some(s.as_str()),
            None => true,
        })
        .filter(|r| match &query.severity {
            Some(sev) => r
                .severity
                .as_deref()
                .map(|s| s.eq_ignore_ascii_case(sev))
                .unwrap_or(false),
            None => true,
        })
        .filter(|r| match &query.agent_role {
            Some(role) => r.agent_role == Some(*role),
            None => true,
        })
        .filter(|r| match &query.agent_id {
            Some(id) => r.agent_id.as_deref() == Some(id.as_str()),
            None => true,
        })
        .filter(|r| {
            query
                .time_window_ms
                .is_none_or(|win| anchor.saturating_sub(r.emitted_at_ms) <= win)
        })
        .cloned()
        .collect();

    matched.sort_by(|a, b| {
        let ord = a.emitted_at_ms.cmp(&b.emitted_at_ms);
        if query.sort_newest_first {
            ord.reverse()
        } else {
            ord
        }
        .then_with(|| a.sow_key.cmp(&b.sow_key))
    });

    matched.truncate(query.top_n.min(matched.len()));
    matched
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(topic: &str, key: &str, ms: u64, sev: Option<&str>) -> CopilotSowRow {
        CopilotSowRow {
            topic: topic.into(),
            sow_key: key.into(),
            emitted_at_ms: ms,
            agent_id: None,
            agent_role: None,
            symbol: None,
            severity: sev.map(str::to_string),
            payload_json: "{}".into(),
        }
    }

    #[test]
    fn preset_filters_severity_and_window() {
        let q = CopilotQueryPreset::ActiveRiskAlerts.build(10_000, None);
        let rows = vec![
            row("agent.alerts", "a1", 9_500, Some("high")),
            row("agent.alerts", "a2", 1_000, Some("low")),
            row("agent.proposals", "p1", 9_900, None),
        ];
        let out = apply_copilot_query(&q, &rows);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].sow_key, "a1");
    }

    #[test]
    fn top_n_newest_first_is_deterministic() {
        let q = CopilotQuery {
            topics: vec!["agent.alerts".into()],
            top_n: 2,
            sort_newest_first: true,
            ..Default::default()
        };
        let rows = vec![
            row("agent.alerts", "k1", 1, None),
            row("agent.alerts", "k2", 3, None),
            row("agent.alerts", "k3", 2, None),
        ];
        let out = apply_copilot_query(&q, &rows);
        assert_eq!(out[0].sow_key, "k2");
        assert_eq!(out[1].sow_key, "k3");
    }
}
