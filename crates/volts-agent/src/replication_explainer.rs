//! Explain a caller-provided replication sample for incident triage.
//!
//! Check the active broker's current role, offsets and fencing state before
//! acting. A report cannot establish exclusive writer ownership or promote a node.

use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplicationProbe {
    pub role: String,
    pub epoch: u64,
    pub leader_node: Option<String>,
    pub leader_admin: Option<String>,
    /// Milliseconds behind primary commit point (replicas only).
    pub replica_lag_ms: Option<u64>,
    pub fenced: bool,
    pub fence_epoch: Option<u64>,
    pub history_epochs: Vec<u64>,
    pub reseed_topics: BTreeSet<String>,
    pub last_promotion_ms: Option<u64>,
    pub split_brain_prevented: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HaSeverity {
    Info,
    Warning,
    Critical,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HaExplanation {
    pub severity: HaSeverity,
    pub headline: String,
    pub bullets: Vec<String>,
    pub trader_narrative: String,
}

/// Explain replication lag, epoch transitions, fencing, and split-brain prevention.
pub fn explain_replication(probe: &ReplicationProbe) -> HaExplanation {
    let mut bullets = Vec::new();
    let mut severity = HaSeverity::Info;

    if probe.fenced {
        severity = HaSeverity::Critical;
        bullets.push(format!(
            "This node is fenced at epoch {} and must not accept writes until promotion or rejoin.",
            probe.fence_epoch.unwrap_or(probe.epoch)
        ));
        if let Some(admin) = &probe.leader_admin {
            bullets.push(format!("Current leader admin endpoint: {admin}."));
        }
    }

    if let Some(lag) = probe.replica_lag_ms {
        if lag > 30_000 {
            severity = HaSeverity::Critical;
            bullets.push(format!(
                "Replica is {lag} ms behind the primary; traders may see stale SOW on this site."
            ));
        } else if lag > 5_000 {
            severity = bump(severity, HaSeverity::Warning);
            bullets.push(format!(
                "Replica lag is {lag} ms; monitor for growing backlog."
            ));
        }
    }

    if probe.history_epochs.windows(2).any(|w| w[1] <= w[0]) {
        severity = HaSeverity::Critical;
        bullets.push(
            "Epoch history is not strictly increasing; leader ownership is unreliable.".into(),
        );
    }

    if !probe.reseed_topics.is_empty() {
        severity = bump(severity, HaSeverity::Warning);
        bullets.push(format!(
            "Topics awaiting snapshot re-seed after divergence: {}.",
            probe
                .reseed_topics
                .iter()
                .cloned()
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }

    if probe.split_brain_prevented {
        severity = bump(severity, HaSeverity::Warning);
        bullets.push(
            "Split-brain prevention rejected a stale leader write; only the highest epoch may commit."
                .into(),
        );
    }

    if let Some(ms) = probe.last_promotion_ms {
        bullets.push(format!("Last promotion event recorded {ms} ms ago."));
    }

    if bullets.is_empty() {
        bullets.push(format!(
            "Node is acting as {} at epoch {} with nominal replication signals.",
            probe.role, probe.epoch
        ));
    }

    let headline = if probe.fenced {
        "Failover: this broker is fenced".into()
    } else if probe.replica_lag_ms.unwrap_or(0) > 5_000 {
        "Replication lag detected".into()
    } else {
        "High availability nominal".into()
    };

    let trader_narrative = format!("{} {}", headline, bullets.join(" "));

    HaExplanation {
        severity,
        headline,
        bullets,
        trader_narrative,
    }
}

fn bump(current: HaSeverity, next: HaSeverity) -> HaSeverity {
    match (current, next) {
        (HaSeverity::Critical, _) | (_, HaSeverity::Critical) => HaSeverity::Critical,
        (HaSeverity::Warning, _) | (_, HaSeverity::Warning) => HaSeverity::Warning,
        _ => HaSeverity::Info,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fenced_is_critical() {
        let probe = ReplicationProbe {
            role: "replica".into(),
            epoch: 3,
            leader_node: Some("node-a".into()),
            leader_admin: Some("ws://primary:9100".into()),
            replica_lag_ms: Some(1_000),
            fenced: true,
            fence_epoch: Some(4),
            history_epochs: vec![1, 2, 3],
            reseed_topics: BTreeSet::new(),
            last_promotion_ms: None,
            split_brain_prevented: false,
        };
        let ex = explain_replication(&probe);
        assert_eq!(ex.severity, HaSeverity::Critical);
    }
}
