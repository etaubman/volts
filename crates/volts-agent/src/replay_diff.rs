//! Bounded replay / time-slice diff over recent SOW mutations.

use serde::{Deserialize, Serialize};
use volts_model::{EventKind, OwnerStore};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimedMutation {
    pub wall_ms: u64,
    pub offset: u64,
    pub topic: String,
    pub key: String,
    pub kind: String,
    pub before_summary: Option<String>,
    pub after_summary: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SowDiffOptions {
    pub window_secs: u64,
    pub max_changes: usize,
}

impl Default for SowDiffOptions {
    fn default() -> Self {
        Self {
            window_secs: 60,
            max_changes: 256,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SowDiffReport {
    pub now_ms: u64,
    pub window_secs: u64,
    pub topic_filter: Option<String>,
    pub changes: Vec<SowDiffEntry>,
    pub truncated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SowDiffEntry {
    pub wall_ms: u64,
    pub offset: u64,
    pub topic: String,
    pub key: String,
    pub kind: String,
    pub before_summary: Option<String>,
    pub after_summary: Option<String>,
}

/// Diff keyed mutations recorded with wall-clock timestamps (collected off the hot path).
pub fn diff_time_slice(
    now_ms: u64,
    topic_filter: Option<&str>,
    mutations: &[TimedMutation],
    options: SowDiffOptions,
) -> SowDiffReport {
    let cutoff = now_ms.saturating_sub(options.window_secs.saturating_mul(1_000));
    let mut changes: Vec<SowDiffEntry> = mutations
        .iter()
        .filter(|m| m.wall_ms >= cutoff)
        .filter(|m| topic_filter.is_none_or(|t| m.topic == t))
        .map(|m| SowDiffEntry {
            wall_ms: m.wall_ms,
            offset: m.offset,
            topic: m.topic.clone(),
            key: m.key.clone(),
            kind: m.kind.clone(),
            before_summary: m.before_summary.clone(),
            after_summary: m.after_summary.clone(),
        })
        .collect();
    changes.sort_by(|a, b| b.offset.cmp(&a.offset));

    let truncated = changes.len() > options.max_changes;
    changes.truncate(options.max_changes);

    SowDiffReport {
        now_ms,
        window_secs: options.window_secs,
        topic_filter: topic_filter.map(str::to_string),
        changes,
        truncated,
    }
}

/// Sequence-window diff using the oracle `OwnerStore` event log.
pub fn diff_sequence_window(
    store: &OwnerStore,
    topic: &str,
    end_offset: u64,
    window_records: usize,
    max_changes: usize,
) -> SowDiffReport {
    let start = end_offset.saturating_sub(window_records as u64);
    let mut changes = Vec::new();
    for rec in store.event_log.iter() {
        if rec.offset < start || rec.offset > end_offset {
            continue;
        }
        changes.push(SowDiffEntry {
            wall_ms: 0,
            offset: rec.offset,
            topic: topic.to_string(),
            key: rec.key.clone(),
            kind: event_kind_name(&rec.kind).into(),
            before_summary: None,
            after_summary: None,
        });
        if changes.len() >= max_changes {
            break;
        }
    }
    let truncated = changes.len() >= max_changes;
    SowDiffReport {
        now_ms: 0,
        window_secs: 0,
        topic_filter: Some(topic.to_string()),
        changes,
        truncated,
    }
}

fn event_kind_name(kind: &EventKind) -> &'static str {
    match kind {
        EventKind::Replace => "replace",
        EventKind::Delete => "delete",
        EventKind::Expire => "expire",
        EventKind::Evict => "evict",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use volts_model::{EventKind, EventRecord, OwnerStore};

    #[test]
    fn time_slice_filters_topic() {
        let mutations = vec![
            TimedMutation {
                wall_ms: 1_000,
                offset: 1,
                topic: "orders".into(),
                key: "k1".into(),
                kind: "replace".into(),
                before_summary: None,
                after_summary: Some("a".into()),
            },
            TimedMutation {
                wall_ms: 1_000,
                offset: 2,
                topic: "risk".into(),
                key: "k2".into(),
                kind: "replace".into(),
                before_summary: None,
                after_summary: None,
            },
        ];
        let report = diff_time_slice(
            65_000,
            Some("orders"),
            &mutations,
            SowDiffOptions {
                window_secs: 120,
                max_changes: 10,
            },
        );
        assert_eq!(report.changes.len(), 1);
        assert_eq!(report.changes[0].topic, "orders");
    }

    #[test]
    fn sequence_window_reads_event_log() {
        let mut store = OwnerStore::default();
        store.event_log.push_back(EventRecord {
            offset: 5,
            kind: EventKind::Replace,
            key: "ord:1".into(),
        });
        let report = diff_sequence_window(&store, "orders", 5, 10, 10);
        assert_eq!(report.changes.len(), 1);
    }
}
