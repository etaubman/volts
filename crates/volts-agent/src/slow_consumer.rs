//! Slow-consumer triage and mitigation recommendations (no auto-disconnect).

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubscriberProbe {
    pub subscription_id: String,
    pub consumer_label: String,
    pub topic: String,
    pub lag_records: u64,
    pub backlog_bytes: u64,
    pub idle_ms: u64,
    pub policy: String,
    pub disconnect_eligible: bool,
    pub critical_path: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SlowConsumerCause {
    PublishBurst,
    StalledReader,
    Mixed,
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MitigationRecommendation {
    pub action: String,
    pub rationale: String,
    pub auto_safe: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlowConsumerAdvisory {
    pub subscription_id: String,
    pub cause: SlowConsumerCause,
    pub recommendations: Vec<MitigationRecommendation>,
}

/// Classify lagging subscribers and emit structured mitigations without disconnecting critical paths.
pub fn advise_slow_consumers(
    probes: &[SubscriberProbe],
    recent_publish_rate_per_sec: f64,
) -> Vec<SlowConsumerAdvisory> {
    probes
        .iter()
        .filter(|p| p.lag_records > 0 || p.backlog_bytes > 0)
        .map(|p| advise_one(p, recent_publish_rate_per_sec))
        .collect()
}

fn advise_one(probe: &SubscriberProbe, publish_rate: f64) -> SlowConsumerAdvisory {
    let cause = classify_cause(probe, publish_rate);
    let mut recommendations = Vec::new();

    match cause {
        SlowConsumerCause::PublishBurst => {
            recommendations.push(MitigationRecommendation {
                action: "enable_conflation".into(),
                rationale: "Temporary publish burst; conflate duplicate keys for this subscription.".into(),
                auto_safe: !probe.critical_path,
            });
            recommendations.push(MitigationRecommendation {
                action: "scale_consumer".into(),
                rationale: "Add another reader or move heavy analytics off the UI session.".into(),
                auto_safe: true,
            });
        }
        SlowConsumerCause::StalledReader => {
            recommendations.push(MitigationRecommendation {
                action: "inspect_client_loop".into(),
                rationale: format!(
                    "Reader idle {} ms with {} records lag; UI thread or socket read may be blocked.",
                    probe.idle_ms, probe.lag_records
                ),
                auto_safe: true,
            });
            if !probe.critical_path && probe.disconnect_eligible {
                recommendations.push(MitigationRecommendation {
                    action: "schedule_disconnect".into(),
                    rationale: "Non-critical subscription may be disconnected during maintenance window only.".into(),
                    auto_safe: false,
                });
            }
        }
        SlowConsumerCause::Mixed | SlowConsumerCause::Unknown => {
            recommendations.push(MitigationRecommendation {
                action: "capture_trace".into(),
                rationale:
                    "Compare delivery metrics with client receive times to distinguish a burst from a stall."
                        .into(),
                auto_safe: true,
            });
        }
    }

    if probe.critical_path {
        recommendations.retain(|r| r.action != "schedule_disconnect");
        recommendations.push(MitigationRecommendation {
            action: "protect_critical_path".into(),
            rationale: "Marked critical; do not auto-disconnect—prefer conflation and operator acknowledgment.".into(),
            auto_safe: true,
        });
    }

    SlowConsumerAdvisory {
        subscription_id: probe.subscription_id.clone(),
        cause,
        recommendations,
    }
}

fn classify_cause(probe: &SubscriberProbe, publish_rate: f64) -> SlowConsumerCause {
    let burst = publish_rate > 5_000.0 && probe.lag_records > 500;
    let stalled = probe.idle_ms > 2_000 && probe.lag_records > 100;
    match (burst, stalled) {
        (true, true) => SlowConsumerCause::Mixed,
        (true, false) => SlowConsumerCause::PublishBurst,
        (false, true) => SlowConsumerCause::StalledReader,
        (false, false) => SlowConsumerCause::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn critical_path_never_auto_disconnect() {
        let probe = SubscriberProbe {
            subscription_id: "s1".into(),
            consumer_label: "ui".into(),
            topic: "orders".into(),
            lag_records: 10_000,
            backlog_bytes: 1,
            idle_ms: 9_000,
            policy: "disconnect".into(),
            disconnect_eligible: true,
            critical_path: true,
        };
        let adv = advise_one(&probe, 100.0);
        assert!(adv
            .recommendations
            .iter()
            .all(|r| r.action != "schedule_disconnect"));
    }
}
