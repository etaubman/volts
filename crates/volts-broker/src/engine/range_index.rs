//! In-memory range index for replay (lazy population only; no per-commit live ingest).

use std::collections::VecDeque;
use std::sync::Arc;

use volts_model::{RetainedEntry, StateMutation};

use super::memory_replay::entry_memory_fast_eligible;
use crate::frame::{json_string, remove_body, upsert_body_raw};

pub(crate) const RANGE_BLOCK_MAX_ENTRIES: usize = 256;
pub(crate) const RANGE_BLOCK_MAX_BYTES: usize = 128 * 1024;

#[derive(Debug, Clone)]
pub(crate) struct IndexedReplayBody {
    pub offset: u64,
    pub op: &'static str,
    pub body: Arc<str>,
    pub key: Arc<str>,
    pub is_remove: bool,
}

#[derive(Debug)]
pub(crate) struct ReplayBlock {
    pub first_offset: u64,
    pub last_offset: u64,
    pub items: Vec<IndexedReplayBody>,
}

#[derive(Debug, Default)]
pub(crate) struct MemoryRangeIndex {
    blocks: VecDeque<Arc<ReplayBlock>>,
    open: Vec<IndexedReplayBody>,
    open_bytes: usize,
    retention_floor: u64,
}

impl MemoryRangeIndex {
    pub(crate) fn clear(&mut self) {
        self.blocks.clear();
        self.open.clear();
        self.open_bytes = 0;
        self.retention_floor = 0;
    }

    pub(crate) fn trim_to_floor(&mut self, floor: u64) {
        if floor <= self.retention_floor {
            return;
        }
        self.retention_floor = floor;
        while self.blocks.front().is_some_and(|b| b.last_offset < floor) {
            self.blocks.pop_front();
        }
        if floor == 0 || self.open.is_empty() {
            return;
        }
        if self.open[0].offset >= floor {
            return;
        }
        let mut drained_bytes = 0usize;
        let mut split = 0usize;
        for (i, e) in self.open.iter().enumerate() {
            if e.offset >= floor {
                break;
            }
            drained_bytes = drained_bytes.saturating_add(e.body.len());
            split = i + 1;
        }
        if split > 0 {
            self.open.drain(0..split);
            self.open_bytes = self.open_bytes.saturating_sub(drained_bytes);
        }
    }

    pub(crate) fn ingest_retained(&mut self, entry: &RetainedEntry) {
        if !entry_memory_fast_eligible(entry) {
            return;
        }
        let Some(key) = entry.mutation.key() else {
            return;
        };
        let key_arc = Arc::from(key);
        let (op, body, is_remove) = if entry.mutation.is_removal() {
            let reason = removal_reason(&entry.mutation);
            let key_json = json_string(key);
            ("REMOVE", remove_body(entry.offset, &key_json, reason), true)
        } else {
            let payload = entry.payload.as_deref().expect("eligible replace");
            let key_json = json_string(key);
            (
                "UPSERT",
                upsert_body_raw(entry.offset, &key_json, payload, false),
                false,
            )
        };
        self.push_body(IndexedReplayBody {
            offset: entry.offset,
            op,
            body,
            key: key_arc,
            is_remove,
        });
    }

    fn push_body(&mut self, item: IndexedReplayBody) {
        let item_bytes = item.body.len();
        let need_seal = !self.open.is_empty()
            && (self.open.len() >= RANGE_BLOCK_MAX_ENTRIES
                || self.open_bytes.saturating_add(item_bytes) > RANGE_BLOCK_MAX_BYTES);
        if need_seal {
            self.seal_open();
        }
        self.open_bytes = self.open_bytes.saturating_add(item_bytes);
        self.open.push(item);
    }

    fn seal_open(&mut self) {
        if self.open.is_empty() {
            return;
        }
        let first_offset = self.open[0].offset;
        let last_offset = self.open[self.open.len() - 1].offset;
        let items = std::mem::take(&mut self.open);
        self.open_bytes = 0;
        self.blocks.push_back(Arc::new(ReplayBlock {
            first_offset,
            last_offset,
            items,
        }));
    }

    /// Bodies with offsets in `(after, through]`, bounded by `max_entries`.
    pub(crate) fn range_bodies(
        &self,
        after: u64,
        through: u64,
        max_entries: usize,
    ) -> Vec<&IndexedReplayBody> {
        if max_entries == 0 || after >= through {
            return Vec::new();
        }
        let mut out = Vec::new();
        for block in &self.blocks {
            if block.last_offset <= after {
                continue;
            }
            if block.first_offset > through {
                break;
            }
            for item in &block.items {
                if item.offset <= after {
                    continue;
                }
                if item.offset > through {
                    return out;
                }
                out.push(item);
                if out.len() >= max_entries {
                    return out;
                }
            }
        }
        for item in &self.open {
            if item.offset <= after {
                continue;
            }
            if item.offset > through {
                break;
            }
            out.push(item);
            if out.len() >= max_entries {
                break;
            }
        }
        out
    }
}

fn removal_reason(mutation: &StateMutation) -> &'static str {
    match mutation {
        StateMutation::Expire { .. } => "EXPIRE",
        StateMutation::Evict { .. } => "EVICT",
        _ => "DELETE",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use volts_model::{OrderRow, RetainedEntry};

    fn replace_entry(off: u64) -> RetainedEntry {
        RetainedEntry {
            offset: off,
            mutation: StateMutation::Replace(OrderRow {
                key: format!("k{off}"),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(0),
            }),
            payload: Some(Arc::from(format!(r#"{{"i":{off}}}"#))),
            prev_version: 0,
        }
    }

    #[test]
    fn trim_to_floor_skips_open_scan_when_all_entries_newer() {
        let mut index = MemoryRangeIndex::default();
        for off in 100..110 {
            index.ingest_retained(&replace_entry(off));
        }
        assert_eq!(index.open.len(), 10);
        let bytes_before = index.open_bytes;
        index.trim_to_floor(50);
        assert_eq!(index.open.len(), 10);
        assert_eq!(index.open_bytes, bytes_before);
        index.trim_to_floor(105);
        assert_eq!(index.open.len(), 5);
        assert!(index.open.iter().all(|e| e.offset >= 105));
    }
}
