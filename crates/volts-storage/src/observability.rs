//! Observability and reproducible operations (X06).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct StageHistogram {
    pub buckets_ms: BTreeMap<u64, u64>,
    pub count: u64,
}

impl StageHistogram {
    pub fn record(&mut self, ms: u64) {
        self.count += 1;
        *self.buckets_ms.entry(ms).or_default() += 1;
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct OpsMetrics {
    pub correlation_id: String,
    pub journal_wait_ms: StageHistogram,
    pub match_ms: StageHistogram,
    pub outbound_queue_ms: StageHistogram,
    pub discarded_telemetry: u64,
    pub retention_floor: u64,
    pub ready: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiagnosticBundle {
    pub format_version: u32,
    pub effective_config_hash: String,
    pub metrics: OpsMetrics,
    pub recovery_status: String,
    pub generation: String,
}

pub fn hash_config(config: &serde_json::Value) -> String {
    use sha2::Digest;
    let bytes = serde_json::to_vec(config).unwrap_or_default();
    hex::encode(sha2::Sha256::digest(bytes))
}

pub fn validate_config(
    candidate: &serde_json::Value,
    schema: &serde_json::Value,
) -> Result<(), String> {
    if candidate.get("broker").is_none() {
        return Err("missing broker section".into());
    }
    if schema.get("required").and_then(|r| r.as_array()).is_some() {
        for key in ["generation", "topic"] {
            if candidate.get(key).is_none() {
                return Err(format!("missing required {key}"));
            }
        }
    }
    Ok(())
}

pub fn dry_run_diff(current: &serde_json::Value, next: &serde_json::Value) -> Vec<String> {
    let mut lines = Vec::new();
    for key in ["generation", "topic", "retention_floor"] {
        let a = current.get(key);
        let b = next.get(key);
        if a != b {
            lines.push(format!("{key}: {a:?} -> {b:?}"));
        }
    }
    lines
}

pub fn prometheus_text(metrics: &OpsMetrics) -> String {
    let mut out = String::new();
    out.push_str("# HELP volts_journal_wait_ms Journal wait histogram\n");
    out.push_str("# TYPE volts_journal_wait_ms counter\n");
    for (bucket, count) in &metrics.journal_wait_ms.buckets_ms {
        out.push_str(&format!(
            "volts_journal_wait_ms_bucket{{le=\"{bucket}\"}} {count}\n"
        ));
    }
    out.push_str(&format!(
        "volts_retention_floor {}\nvolts_ready {}\nvolts_discarded_telemetry {}\n",
        metrics.retention_floor,
        if metrics.ready { 1 } else { 0 },
        metrics.discarded_telemetry
    ));
    out
}
