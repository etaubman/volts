//! Rolling-window topic anomaly detection publishing structured `agent.alerts` events.

use crate::bus_schema::{AgentEnvelope, AgentHeaders, AgentMessageKind, SowKeyConvention};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopicSample {
    pub topic: String,
    pub wall_ms: u64,
    pub messages: u64,
    pub bytes: u64,
    pub newest_staleness_ms: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AnomalyDetectorConfig {
    pub window_ms: u64,
    pub min_samples: usize,
    pub rate_sigma: f64,
    pub size_sigma: f64,
    pub staleness_jump_ms: u64,
}

impl Default for AnomalyDetectorConfig {
    fn default() -> Self {
        Self {
            window_ms: 60_000,
            min_samples: 5,
            rate_sigma: 3.0,
            size_sigma: 3.0,
            staleness_jump_ms: 15_000,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AnomalyKind {
    RateSpike,
    PayloadSpike,
    StalenessSpike,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopicAnomalyBody {
    pub topic: String,
    pub kind: AnomalyKind,
    pub observed: f64,
    pub baseline: f64,
    pub window_ms: u64,
    pub narrative: String,
}

#[derive(Debug)]
struct Window {
    samples: VecDeque<(u64, u64, u64, u64)>,
}

impl Window {
    fn new() -> Self {
        Self {
            samples: VecDeque::new(),
        }
    }

    fn push(&mut self, wall_ms: u64, messages: u64, bytes: u64, staleness_ms: u64, window_ms: u64) {
        self.samples
            .push_back((wall_ms, messages, bytes, staleness_ms));
        while let Some((t, _, _, _)) = self.samples.front() {
            if wall_ms.saturating_sub(*t) > window_ms {
                self.samples.pop_front();
            } else {
                break;
            }
        }
    }
}

/// Per-topic rolling statistics; not on the publish hot path.
#[derive(Debug)]
pub struct TopicAnomalyDetector {
    config: AnomalyDetectorConfig,
    windows: HashMap<String, Window>,
}

impl Default for TopicAnomalyDetector {
    fn default() -> Self {
        Self::new(AnomalyDetectorConfig::default())
    }
}

impl TopicAnomalyDetector {
    pub fn new(config: AnomalyDetectorConfig) -> Self {
        Self {
            config,
            windows: HashMap::new(),
        }
    }

    /// Observe a topic sample; returns an alert envelope when deviation exceeds thresholds.
    pub fn observe(
        &mut self,
        sample: TopicSample,
        agent_id: &str,
        correlation_id: &str,
    ) -> Option<AgentEnvelope<TopicAnomalyBody>> {
        let window = self
            .windows
            .entry(sample.topic.clone())
            .or_insert_with(Window::new);
        window.push(
            sample.wall_ms,
            sample.messages,
            sample.bytes,
            sample.newest_staleness_ms,
            self.config.window_ms,
        );

        if window.samples.len() < self.config.min_samples {
            return None;
        }

        let rates: Vec<f64> = window
            .samples
            .iter()
            .map(|(_, m, _, _)| *m as f64)
            .collect();
        let sizes: Vec<f64> = window
            .samples
            .iter()
            .map(|(_, _, b, _)| *b as f64)
            .collect();

        let rate_mean = mean(&rates);
        let rate_std = std_dev(&rates, rate_mean);
        let size_mean = mean(&sizes);
        let size_std = std_dev(&sizes, size_mean);

        let last_rate = *rates.last().unwrap_or(&0.0);
        let last_size = *sizes.last().unwrap_or(&0.0);
        let last_staleness = window.samples.back().map(|s| s.3).unwrap_or(0);

        let (kind, observed, baseline, narrative) =
            if rate_std > 0.0 && last_rate > rate_mean + self.config.rate_sigma * rate_std {
                (
                    AnomalyKind::RateSpike,
                    last_rate,
                    rate_mean,
                    format!(
                        "Message cadence on '{}' spiked to {:.0} msgs/window vs baseline {:.0}.",
                        sample.topic, last_rate, rate_mean
                    ),
                )
            } else if size_std > 0.0 && last_size > size_mean + self.config.size_sigma * size_std {
                (
                    AnomalyKind::PayloadSpike,
                    last_size,
                    size_mean,
                    format!(
                        "Payload volume on '{}' spiked to {:.0} bytes/window vs baseline {:.0}.",
                        sample.topic, last_size, size_mean
                    ),
                )
            } else if last_staleness > self.config.staleness_jump_ms {
                (
                    AnomalyKind::StalenessSpike,
                    last_staleness as f64,
                    self.config.staleness_jump_ms as f64,
                    format!(
                        "Newest record on '{}' is {} ms stale, above the {} ms jump threshold.",
                        sample.topic, last_staleness, self.config.staleness_jump_ms
                    ),
                )
            } else {
                return None;
            };
        let key = SowKeyConvention {
            prefix: AgentMessageKind::Alert.key_prefix().into(),
            agent_id: agent_id.to_string(),
            suffix: format!("{}-{}", sample.topic, sample.wall_ms),
            target_sow_topic: Some(sample.topic.clone()),
        }
        .encode();

        Some(AgentEnvelope::new(
            AgentMessageKind::Alert,
            AgentHeaders {
                agent_id: agent_id.to_string(),
                correlation_id: correlation_id.to_string(),
                session_id: None,
                emitted_at_ms: sample.wall_ms,
                schema_version: 1,
            },
            key,
            TopicAnomalyBody {
                topic: sample.topic,
                kind,
                observed,
                baseline,
                window_ms: self.config.window_ms,
                narrative,
            },
        ))
    }
}

fn mean(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.iter().sum::<f64>() / values.len() as f64
}

fn std_dev(values: &[f64], mean: f64) -> f64 {
    if values.len() < 2 {
        return 0.0;
    }
    let var = values
        .iter()
        .map(|v| {
            let d = v - mean;
            d * d
        })
        .sum::<f64>()
        / (values.len() - 1) as f64;
    var.sqrt()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_staleness_spike() {
        let mut det = TopicAnomalyDetector::new(AnomalyDetectorConfig {
            window_ms: 60_000,
            min_samples: 3,
            rate_sigma: 10.0,
            size_sigma: 10.0,
            staleness_jump_ms: 1_000,
        });
        for i in 0..3 {
            let _ = det.observe(
                TopicSample {
                    topic: "orders".into(),
                    wall_ms: i * 1_000,
                    messages: 10,
                    bytes: 100,
                    newest_staleness_ms: 100,
                },
                "agent-a",
                "corr-1",
            );
        }
        let alert = det
            .observe(
                TopicSample {
                    topic: "orders".into(),
                    wall_ms: 4_000,
                    messages: 10,
                    bytes: 100,
                    newest_staleness_ms: 50_000,
                },
                "agent-a",
                "corr-1",
            )
            .expect("staleness alert");
        assert_eq!(alert.body.kind, AnomalyKind::StalenessSpike);
    }
}
