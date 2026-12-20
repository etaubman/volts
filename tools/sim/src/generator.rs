use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use volts_types::TopicKind;

/// Generator configuration (V02: seed drives all variation).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct SynthConfig {
    pub seed: u64,
    pub state_topic: &'static str,
    pub stream_topic: &'static str,
}

impl Default for SynthConfig {
    fn default() -> Self {
        Self {
            seed: 42,
            state_topic: "orders-state",
            stream_topic: "market-stream",
        }
    }
}

/// Canonical logical record emitted by the synthetic workload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogicalRecord {
    pub seq: u64,
    pub topic_kind: TopicKind,
    pub topic: String,
    pub key: String,
    pub payload_digest: String,
}

pub(crate) fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn payload_for(seq: u64, seed: u64, stream: bool) -> String {
    let mut hasher = Sha256::new();
    hasher.update(seed.to_be_bytes());
    hasher.update(seq.to_be_bytes());
    hasher.update(if stream {
        &b"stream"[..]
    } else {
        &b"state"[..]
    });
    hex::encode(hasher.finalize())
}

/// Generate `count` logical records deterministically from `config.seed`.
pub fn generate_logical_records(config: &SynthConfig, count: usize) -> Vec<LogicalRecord> {
    let mut state = config.seed;
    let mut out = Vec::with_capacity(count);
    for seq in 1..=count as u64 {
        state = splitmix64(state);
        let stream = state % 3 == 0;
        let topic = if stream {
            config.stream_topic.to_string()
        } else {
            config.state_topic.to_string()
        };
        let key = format!("K{}", state % 10_000);
        let payload_digest = payload_for(seq, config.seed, stream);
        out.push(LogicalRecord {
            seq,
            topic_kind: if stream {
                TopicKind::Stream
            } else {
                TopicKind::State
            },
            topic,
            key,
            payload_digest,
        });
    }
    out
}

/// Canonical JSON-lines digest for V02 comparison.
pub fn canonical_logical_digest(records: &[LogicalRecord]) -> String {
    let mut hasher = Sha256::new();
    for rec in records {
        let line = serde_json::to_string(rec).expect("serialize logical record");
        hasher.update(line.as_bytes());
        hasher.update(b"\n");
    }
    hex::encode(hasher.finalize())
}

/// First `n` golden rows (stable subset for V02).
pub fn golden_rows(records: &[LogicalRecord], n: usize) -> Vec<LogicalRecord> {
    records.iter().take(n).cloned().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_seed_same_digest() {
        let cfg = SynthConfig::default();
        let a = generate_logical_records(&cfg, 1000);
        let b = generate_logical_records(&cfg, 1000);
        assert_eq!(canonical_logical_digest(&a), canonical_logical_digest(&b));
    }

    #[test]
    fn different_seed_different_digest() {
        let a = generate_logical_records(
            &SynthConfig {
                seed: 42,
                ..Default::default()
            },
            1000,
        );
        let b = generate_logical_records(
            &SynthConfig {
                seed: 43,
                ..Default::default()
            },
            1000,
        );
        assert_ne!(canonical_logical_digest(&a), canonical_logical_digest(&b));
    }
}
