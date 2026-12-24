//! Per-key mutation timeline.

use volts_model::{EventKind, OwnerStore};

#[derive(Debug, Clone, serde::Serialize)]
pub struct KeyHistoryEntry {
    pub offset: u64,
    pub kind: String,
}

pub fn key_history(store: &OwnerStore, key: &str) -> Vec<KeyHistoryEntry> {
    store
        .event_log
        .iter()
        .filter(|e| e.key == key)
        .map(|e| KeyHistoryEntry {
            offset: e.offset,
            kind: kind_name(&e.kind).into(),
        })
        .collect()
}

fn kind_name(kind: &EventKind) -> &'static str {
    match kind {
        EventKind::Replace => "replace",
        EventKind::Delete => "delete",
        EventKind::Expire => "expire",
        EventKind::Evict => "evict",
    }
}
