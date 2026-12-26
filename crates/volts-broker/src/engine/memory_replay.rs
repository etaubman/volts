//! Bounded in-memory bookmark replay for match-all, unprojected subscriptions (#130).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use volts_model::{Filter, RetainedEntry, StateMutation, VolatilePartitionLog};

use crate::frame::{json_string, remove_body, upsert_body_raw};

/// Keys touched per volatile-log scan before yielding the engine lock.
pub(crate) const MEMORY_REPLAY_SCAN_CHUNK: usize = 256;
/// Approximate payload bytes per memory scan chunk (`0`: row count only).
pub(crate) const MEMORY_REPLAY_CHUNK_BYTES: usize = 512 * 1024;

/// Filter membership while walking the replay window.
#[derive(Debug)]
pub(crate) enum ReplayMembership {
    /// Match-all: remember removals only; upserts clear a tombstone.
    All {
        removed: HashSet<Arc<str>>,
    },
    General(HashMap<Arc<str>, bool>),
}

impl Default for ReplayMembership {
    fn default() -> Self {
        Self::General(HashMap::new())
    }
}

impl ReplayMembership {
    pub(crate) fn for_subscription(match_all_fast: bool) -> Self {
        if match_all_fast {
            Self::All {
                removed: HashSet::new(),
            }
        } else {
            Self::General(HashMap::new())
        }
    }

    pub(crate) fn match_all_fast_active(&self) -> bool {
        matches!(self, Self::All { .. })
    }

    #[cfg(test)]
    pub(crate) fn general_len(&self) -> usize {
        match self {
            Self::All { removed } => removed.len(),
            Self::General(map) => map.len(),
        }
    }

    /// General-path membership update; allocates storage only on first touch.
    pub(crate) fn set_general(&mut self, key: &str, held: bool) -> Option<bool> {
        let Self::General(map) = self else {
            return None;
        };
        if let Some(previous) = map.get_mut(key) {
            return Some(std::mem::replace(previous, held));
        }
        map.insert(Arc::from(key), held);
        None
    }

    /// Match-all removal: first removal emits; duplicates suppress until reinsert.
    pub(crate) fn match_all_remove(&mut self, key: &str) -> bool {
        let Self::All { removed } = self else {
            return true;
        };
        removed.insert(Arc::from(key))
    }

    /// Match-all upsert clears any removal tombstone for the key.
    pub(crate) fn match_all_upsert(&mut self, key: &str) {
        if let Self::All { removed } = self {
            if !removed.is_empty() {
                removed.remove(key);
            }
        }
    }
}

/// One replayed row captured from the volatile log without pre-building wire bodies.
#[derive(Debug, Clone)]
pub(crate) enum MemoryReplayOp {
    Upsert {
        offset: u64,
        key: Arc<str>,
        payload: Arc<str>,
    },
    Remove {
        offset: u64,
        key: Arc<str>,
        reason: &'static str,
    },
}

#[derive(Debug, Default)]
pub(crate) struct MemoryReplayChunk {
    pub ops: Vec<MemoryReplayOp>,
    pub scanned: usize,
    pub source_bytes: usize,
    pub through: u64,
}

pub(crate) fn subscription_memory_replay_fast(filter: &Filter, delta: bool, select: bool) -> bool {
    filter.is_match_all() && !delta && !select
}

fn removal_reason(mutation: &StateMutation) -> &'static str {
    match mutation {
        StateMutation::Expire { .. } => "EXPIRE",
        StateMutation::Evict { .. } => "EVICT",
        _ => "DELETE",
    }
}

/// A volatile entry safe to expand as a stored full replacement without reparsing.
pub(crate) fn entry_memory_fast_eligible(entry: &RetainedEntry) -> bool {
    match &entry.mutation {
        StateMutation::Patch { .. } | StateMutation::PatchIf { .. } => false,
        StateMutation::Replace(_) | StateMutation::ReplaceIf { .. } => entry.payload.is_some(),
        _ if entry.mutation.is_removal() => true,
        _ => false,
    }
}

/// Scan up to `max_entries` / `max_bytes` from the volatile log into `chunk`.
pub(crate) fn capture_memory_chunk(
    membership: &mut ReplayMembership,
    log: &VolatilePartitionLog,
    cursor_through: u64,
    cut: u64,
    max_entries: usize,
    max_bytes: usize,
) -> MemoryReplayChunk {
    let mut chunk = MemoryReplayChunk::default();
    if max_entries == 0 {
        return chunk;
    }
    for entry in log.range_after(cursor_through, cut) {
        if chunk.scanned >= max_entries {
            break;
        }
        if max_bytes > 0 && chunk.source_bytes >= max_bytes && chunk.scanned > 0 {
            break;
        }
        if !entry_memory_fast_eligible(entry) {
            break;
        }
        chunk.through = entry.offset;
        chunk.scanned += 1;
        chunk.source_bytes +=
            entry.payload.as_deref().map_or(0, str::len) + entry.mutation.key().map_or(0, str::len);
        let Some(key) = entry.mutation.key() else {
            continue;
        };
        if entry.mutation.is_removal() {
            if membership.match_all_remove(key) {
                chunk.ops.push(MemoryReplayOp::Remove {
                    offset: entry.offset,
                    key: Arc::from(key),
                    reason: removal_reason(&entry.mutation),
                });
            }
            continue;
        }
        membership.match_all_upsert(key);
        let payload = entry.payload.clone().expect("checked eligible");
        chunk.ops.push(MemoryReplayOp::Upsert {
            offset: entry.offset,
            key: Arc::from(key),
            payload,
        });
    }
    chunk
}

pub(crate) fn build_memory_replay_frames(
    ops: impl IntoIterator<Item = MemoryReplayOp>,
) -> Vec<(&'static str, Arc<str>)> {
    ops.into_iter()
        .map(|op| match op {
            MemoryReplayOp::Upsert {
                offset,
                key,
                payload,
            } => {
                let key_json = json_string(key.as_ref());
                (
                    "UPSERT",
                    upsert_body_raw(offset, &key_json, payload.as_ref(), false),
                )
            }
            MemoryReplayOp::Remove {
                offset,
                key,
                reason,
            } => {
                let key_json = json_string(key.as_ref());
                ("REMOVE", remove_body(offset, &key_json, reason))
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use volts_model::OrderRow;

    fn replace_entry(off: u64, key: &str, payload: &str) -> RetainedEntry {
        RetainedEntry {
            offset: off,
            mutation: StateMutation::Replace(OrderRow {
                key: key.into(),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(0),
            }),
            payload: Some(Arc::from(payload)),
            prev_version: 0,
        }
    }

    #[test]
    fn match_all_membership_suppresses_duplicate_removals_until_reinsert() {
        let mut membership = ReplayMembership::for_subscription(true);
        assert!(membership.match_all_remove("k"));
        assert!(!membership.match_all_remove("k"));
        membership.match_all_upsert("k");
        assert!(membership.match_all_remove("k"));
    }

    #[test]
    fn memory_chunk_honors_entry_and_byte_limits() {
        let mut log = VolatilePartitionLog::with_capacity(10);
        for i in 1..=5u64 {
            let e = replace_entry(i, &format!("k{i}"), &format!(r#"{{"i":{i}}}"#));
            log.append_with_payload(e.offset, e.mutation, e.payload, e.prev_version);
        }
        let mut membership = ReplayMembership::for_subscription(true);
        let chunk = capture_memory_chunk(&mut membership, &log, 0, 5, 2, usize::MAX);
        assert_eq!(chunk.scanned, 2);
        assert_eq!(chunk.ops.len(), 2);
        assert_eq!(chunk.through, 2);
    }
}
