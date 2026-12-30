//! Server-side direct replay batches for match-all UPSERTs (issue F17.3 R2).

use std::ops::Range;
use std::sync::Arc;

use volts_model::VolatilePartitionLog;

use super::memory_replay::{entry_memory_fast_eligible, ReplayMembership};
use super::replay_trace;
use crate::frame::{json_string, remove_body, upsert_body_raw, SubscriptionWireIdentity};
use volts_model::StateMutation;

/// One captured volatile-log chunk: UPSERT batches plus reference-path REMOVE bodies.
#[derive(Debug, Default)]
pub(crate) struct DirectReplayChunk {
    pub items: Vec<DirectReplayItem>,
    pub scanned: usize,
    pub through: u64,
}

#[derive(Debug)]
pub(crate) enum DirectReplayItem {
    /// Contiguous UPSERT entries emitted straight into [`crate::ws_io::WsOut`].
    UpsertBatch(Arc<DirectReplayBatch>),
    /// Pre-built wire body (REMOVE and oversized UPSERT tails).
    Reference(&'static str, Arc<str>),
}

/// Immutable UPSERT rows captured under the topic lock.
#[derive(Debug)]
#[doc(hidden)]
pub struct DirectReplayBatch {
    pub entries: Vec<DirectReplayUpsert>,
    pub key_arena: Vec<u8>,
    pub pinned_bytes: usize,
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct DirectReplayUpsert {
    pub offset: u64,
    pub key: Range<usize>,
    pub payload: Arc<str>,
}

impl DirectReplayBatch {
    fn new(cap: usize) -> Self {
        Self {
            entries: Vec::with_capacity(cap),
            key_arena: Vec::with_capacity(12 * cap),
            pinned_bytes: 0,
        }
    }

    fn push_upsert(&mut self, offset: u64, key: &str, payload: &Arc<str>) {
        let key_start = self.key_arena.len();
        // Write directly into the batch. Each range includes its JSON quotes.
        if crate::frame::is_plain_json_string_key(key) {
            self.key_arena.push(b'"');
            self.key_arena.extend_from_slice(key.as_bytes());
            self.key_arena.push(b'"');
        } else {
            serde_json::to_writer(&mut self.key_arena, key).expect("writing a string into Vec");
        }
        self.entries.push(DirectReplayUpsert {
            offset,
            key: key_start..self.key_arena.len(),
            payload: Arc::clone(payload),
        });
        self.pinned_bytes = self.pinned_bytes.saturating_add(payload.len() + key.len());
    }
}

/// Walk the volatile log like [`super::direct_range_replay::capture_direct_chunk`], but retain
/// UPSERT payloads without building intermediate `Arc<str>` bodies.
pub(crate) fn capture_direct_chunk(
    log: &VolatilePartitionLog,
    membership: &mut ReplayMembership,
    cursor_through: u64,
    cut: u64,
    max_entries: usize,
) -> Option<DirectReplayChunk> {
    if max_entries == 0 {
        return Some(DirectReplayChunk::default());
    }
    let mut chunk = DirectReplayChunk::default();
    let mut batch = DirectReplayBatch::new(max_entries.min(256));
    let mut entries_emitted = 0usize;
    for entry in log.range_after(cursor_through, cut) {
        if chunk.scanned >= max_entries {
            break;
        }
        if !entry_memory_fast_eligible(entry) {
            if chunk.scanned > 0 {
                break;
            }
            replay_trace::note_index_miss();
            return None;
        }
        chunk.through = entry.offset;
        chunk.scanned += 1;
        let Some(key) = entry.mutation.key() else {
            continue;
        };
        if entry.mutation.is_removal() {
            flush_batch(&mut chunk, &mut batch);
            if membership.match_all_remove(key) {
                let key_json = json_string(key);
                let reason = removal_reason(&entry.mutation);
                chunk.items.push(DirectReplayItem::Reference(
                    "REMOVE",
                    remove_body(entry.offset, &key_json, reason),
                ));
                entries_emitted += 1;
            }
            continue;
        }
        membership.match_all_upsert(key);
        let payload = entry.payload.as_ref().expect("eligible replace");
        batch.push_upsert(entry.offset, key, payload);
        entries_emitted += 1;
    }
    flush_batch(&mut chunk, &mut batch);
    if chunk.scanned == 0 {
        let first = log.range_after(cursor_through, cut).next();
        if first.is_none() {
            return Some(DirectReplayChunk {
                through: cut,
                ..Default::default()
            });
        }
        if first.is_some_and(|e| !entry_memory_fast_eligible(e)) {
            replay_trace::note_index_miss();
            return None;
        }
    }
    replay_trace::note_index_hit(entries_emitted as u64);
    Some(chunk)
}

fn removal_reason(mutation: &StateMutation) -> &'static str {
    match mutation {
        StateMutation::Expire { .. } => "EXPIRE",
        StateMutation::Evict { .. } => "EVICT",
        _ => "DELETE",
    }
}

fn flush_batch(chunk: &mut DirectReplayChunk, batch: &mut DirectReplayBatch) {
    if batch.entries.is_empty() {
        return;
    }
    let taken = DirectReplayBatch {
        entries: std::mem::take(&mut batch.entries),
        key_arena: std::mem::take(&mut batch.key_arena),
        pinned_bytes: batch.pinned_bytes,
    };
    batch.pinned_bytes = 0;
    chunk
        .items
        .push(DirectReplayItem::UpsertBatch(Arc::new(taken)));
}

/// Queued direct replay work between volatile-log captures.
#[derive(Debug, Default)]
pub(crate) struct DirectReplayPending {
    items: Vec<DirectReplayItem>,
    item: usize,
    entry: usize,
}

impl DirectReplayPending {
    pub(crate) fn from_items(items: Vec<DirectReplayItem>) -> Self {
        Self {
            items,
            ..Default::default()
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.item >= self.items.len()
    }
}

/// One logical frame to emit on the session writer.
#[derive(Debug)]
pub(crate) enum DirectReplayDrainStep {
    Reference(&'static str, Arc<str>),
    UpsertSlice {
        batch: Arc<DirectReplayBatch>,
        entries: Range<usize>,
    },
}

impl DirectReplayPending {
    /// Take up to `budget` logical replay frames.
    pub(crate) fn drain(&mut self, budget: usize) -> Vec<DirectReplayDrainStep> {
        let mut out = Vec::new();
        let mut left = budget;
        while left > 0 && self.item < self.items.len() {
            match &self.items[self.item] {
                DirectReplayItem::Reference(op, body) => {
                    out.push(DirectReplayDrainStep::Reference(op, body.clone()));
                    self.item += 1;
                    self.entry = 0;
                    left -= 1;
                }
                DirectReplayItem::UpsertBatch(batch) => {
                    if self.entry >= batch.entries.len() {
                        self.item += 1;
                        self.entry = 0;
                        continue;
                    }
                    let take = left.min(batch.entries.len() - self.entry);
                    let start = self.entry;
                    let end = self.entry + take;
                    out.push(DirectReplayDrainStep::UpsertSlice {
                        batch: batch.clone(),
                        entries: start..end,
                    });
                    self.entry = end;
                    if self.entry >= batch.entries.len() {
                        self.item += 1;
                        self.entry = 0;
                    }
                    left -= take;
                }
            }
        }
        out
    }
}

/// Total pinned bytes still held in `items`.
pub(crate) fn pinned_bytes(items: &[DirectReplayItem]) -> usize {
    items.iter().map(DirectReplayItem::pinned_bytes).sum()
}

/// Fall back to reference-path wire bodies when the topic hold budget refuses a batch.
pub(crate) fn flatten_items_to_references(items: Vec<DirectReplayItem>) -> Vec<DirectReplayItem> {
    let mut out = Vec::new();
    for item in items {
        match item {
            DirectReplayItem::Reference(op, body) => {
                out.push(DirectReplayItem::Reference(op, body))
            }
            DirectReplayItem::UpsertBatch(batch) => {
                for u in &batch.entries {
                    let key_json =
                        std::str::from_utf8(&batch.key_arena[u.key.clone()]).unwrap_or("\"\"");
                    out.push(DirectReplayItem::Reference(
                        "UPSERT",
                        upsert_body_raw(u.offset, key_json, u.payload.as_ref(), false),
                    ));
                }
            }
        }
    }
    out
}

impl DirectReplayItem {
    pub(crate) fn pinned_bytes(&self) -> usize {
        match self {
            Self::UpsertBatch(b) => b.pinned_bytes,
            Self::Reference(_, body) => body.len(),
        }
    }
}

/// Reference encoder: build a spliced UPSERT body identical to legacy `upsert_body_raw`.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn reference_upsert_body(
    offset: u64,
    key_arena: &[u8],
    key: Range<usize>,
    payload: &str,
) -> Arc<str> {
    let key_json = std::str::from_utf8(&key_arena[key]).unwrap_or("\"\"");
    upsert_body_raw(offset, key_json, payload, false)
}

/// Write a slice of direct replay UPSERT rows into the session buffer.
#[inline]
pub(crate) fn emit_upsert_slice(
    out: &mut crate::ws_io::WsOut,
    wire: &Arc<SubscriptionWireIdentity>,
    mut start_dseq: u64,
    batch: &DirectReplayBatch,
    entries: Range<usize>,
) {
    for upsert in &batch.entries[entries] {
        let key_json = &batch.key_arena[upsert.key.clone()];
        out.push_direct_replay_upsert(
            wire,
            start_dseq,
            upsert.offset,
            key_json,
            upsert.payload.as_bytes(),
        );
        start_dseq += 1;
    }
}

/// Build oracle JSON via the shared tail writer (must match reference bodies).
#[cfg(test)]
pub(crate) fn oracle_tail_from_shared_writer(
    offset: u64,
    key_json: &[u8],
    payload: &[u8],
) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut digits = itoa::Buffer::new();
    crate::frame::append_upsert_change_tail(&mut buf, offset, key_json, payload, None, &mut digits);
    buf
}

#[cfg(test)]
mod tests {
    use super::super::memory_replay::{build_memory_replay_frames, capture_memory_chunk};
    use super::*;
    use crate::frame::upsert_change_tail_len;
    use volts_model::{OrderRow, RetainedEntry, StateMutation};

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
    fn replay_key_arena_matches_json_across_reallocations() {
        let mut batch = DirectReplayBatch::new(1);
        let long = "s".repeat(16_384);
        let keys = ["", "X.N", "注", "\"\\", "a\n\t\u{0}", &long, "last"];
        let payload: Arc<str> = Arc::from("{}");
        for (i, key) in keys.iter().enumerate() {
            batch.push_upsert(i as u64 + 1, key, &payload);
        }
        let mut end = 0;
        for (u, key) in batch.entries.iter().zip(keys) {
            assert_eq!(u.key.start, end);
            assert_eq!(
                &batch.key_arena[u.key.clone()],
                serde_json::to_vec(key).unwrap()
            );
            assert!(Arc::ptr_eq(&u.payload, &payload));
            end = u.key.end;
        }
        assert_eq!(batch.entries.len(), keys.len());
        assert_eq!(end, batch.key_arena.len());
        assert_eq!(
            batch.pinned_bytes,
            keys.iter().map(|k| k.len() + payload.len()).sum::<usize>()
        );
    }

    #[test]
    fn replay_shares_retained_text_after_log_eviction() {
        let mut log = VolatilePartitionLog::with_capacity(1);
        let first = replace_entry(1, "quoted\"key", r#"{"v":1}"#);
        let original = first.payload.unwrap();
        log.append_with_payload(1, first.mutation, Some(original.clone()), 0);
        let chunk =
            capture_direct_chunk(&log, &mut ReplayMembership::for_subscription(true), 0, 1, 1)
                .unwrap();
        let second = replace_entry(2, "other", "{}");
        log.append_with_payload(2, second.mutation, second.payload, 0);
        assert_eq!(log.earliest_retained(), Some(2));
        let DirectReplayItem::UpsertBatch(batch) = &chunk.items[0] else {
            panic!("missing batch")
        };
        assert!(Arc::ptr_eq(&batch.entries[0].payload, &original));
        drop(original);
        assert_eq!(batch.entries[0].payload.as_ref(), r#"{"v":1}"#);
    }

    #[test]
    fn shared_tail_writer_matches_upsert_body_raw() {
        let key = r#"k\"注"#;
        let payload = r#"{"n":1}"#;
        let key_json = json_string(key);
        let shared = oracle_tail_from_shared_writer(9, key_json.as_bytes(), payload.as_bytes());
        let pooled = upsert_body_raw(9, &key_json, payload, false);
        assert_eq!(shared.as_slice(), pooled.as_bytes());
        assert_eq!(
            upsert_change_tail_len(9, key_json.len(), payload.len(), None),
            shared.len()
        );
    }

    #[test]
    fn direct_batch_capture_matches_legacy_frames() {
        let mut log = VolatilePartitionLog::with_capacity(64);
        for i in 1..=40u64 {
            let e = replace_entry(i, &format!("k{i}"), &format!(r#"{{"i":{i}}}"#));
            log.append_with_payload(
                e.offset,
                e.mutation.clone(),
                e.payload.clone(),
                e.prev_version,
            );
        }
        let after = 10u64;
        let cut = 35u64;
        let mut m1 = ReplayMembership::for_subscription(true);
        let mut m2 = ReplayMembership::for_subscription(true);
        let legacy = capture_memory_chunk(&mut m1, &log, after, cut, 100, 0);
        let direct = capture_direct_chunk(&log, &mut m2, after, cut, 100).expect("direct");
        let legacy_ops: Vec<_> = build_memory_replay_frames(legacy.ops);
        let mut direct_ops = Vec::new();
        for item in direct.items {
            match item {
                DirectReplayItem::Reference(op, body) => direct_ops.push((op, body)),
                DirectReplayItem::UpsertBatch(batch) => {
                    for u in batch.entries.iter() {
                        let key_json =
                            std::str::from_utf8(&batch.key_arena[u.key.clone()]).unwrap();
                        direct_ops.push((
                            "UPSERT",
                            upsert_body_raw(u.offset, key_json, u.payload.as_ref(), false),
                        ));
                    }
                }
            }
        }
        assert_eq!(legacy_ops, direct_ops);
        assert_eq!(legacy.scanned, direct.scanned);
        assert_eq!(legacy.through, direct.through);
    }
}
