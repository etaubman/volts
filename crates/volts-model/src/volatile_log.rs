//! Bounded per-partition volatile retention log (R1 replay source).

use std::sync::Arc;

use crate::chunked::ChunkedDeque;
use crate::record::StateMutation;
use volts_types::{ErrorCode, VoltsError};

/// One retained committed entry in partition order.
#[derive(Debug, Clone, PartialEq)]
pub struct RetainedEntry {
    pub offset: u64,
    pub mutation: StateMutation,
    /// Compact JSON text of the document this entry produced, or for a removal the
    /// document it removed. Stored as text rather than a parsed `Value` (~5x smaller)
    /// because large profiles retain millions.
    pub payload: Option<Arc<str>>,
    /// The key's version before this entry (`0` when the key was absent), so replay can
    /// look up what a subscriber held before its bookmark.
    pub prev_version: u64,
}

/// Approximate heap and inline bytes of one entry beyond its key and payload text (the
/// entry itself, the mutation's row strings and allocator headers).
const ENTRY_OVERHEAD_BYTES: usize = 192;

/// In-memory ring bounded by entry count, and optionally by bytes, with an explicit
/// retention floor.
///
/// Append committed entries in contiguous offset order so an offset maps
/// directly to a position. One large append may displace several old entries.
/// Each entry is removed at most once, giving amortized constant-time eviction.
#[derive(Debug, Clone, Default)]
pub struct VolatilePartitionLog {
    entries: ChunkedDeque<RetainedEntry>,
    capacity: usize,
    /// Byte bound on retained entries (`0`: bounded by `capacity` only).
    max_bytes: usize,
    bytes: usize,
    retention_floor: u64,
}

fn entry_bytes(e: &RetainedEntry) -> usize {
    ENTRY_OVERHEAD_BYTES
        + e.mutation.key().map_or(0, str::len)
        + e.payload.as_deref().map_or(0, str::len)
}

impl VolatilePartitionLog {
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            entries: ChunkedDeque::new(),
            capacity,
            max_bytes: 0,
            bytes: 0,
            retention_floor: 0,
        }
    }

    /// Also bound the log by approximate retained bytes (`0`: entry count only). The
    /// newest entry is always kept.
    pub fn with_max_bytes(mut self, max_bytes: usize) -> Self {
        self.max_bytes = max_bytes;
        while self.evict_one().is_some() {}
        self
    }

    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    /// Approximate bytes held by retained entries.
    pub fn retained_bytes(&self) -> usize {
        self.bytes
    }

    pub fn retention_floor(&self) -> u64 {
        self.retention_floor
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn earliest_retained(&self) -> Option<u64> {
        self.entries.front().map(|e| e.offset)
    }

    pub fn entries(&self) -> impl DoubleEndedIterator<Item = &RetainedEntry> + '_ {
        self.entries.iter()
    }

    pub fn high_water(&self) -> u64 {
        self.entries.back().map(|e| e.offset).unwrap_or(0)
    }

    /// Append after commit; evict oldest when over capacity.
    /// Returns keys whose oldest retained mutation was evicted (for SOW cache pruning).
    pub fn append(&mut self, offset: u64, mutation: StateMutation) -> Vec<String> {
        self.push(offset, mutation, None, 0);
        let mut evicted_keys = Vec::new();
        while let Some(evicted) = self.evict_one() {
            if let Some(k) = evicted.mutation.key() {
                evicted_keys.push(k.to_string());
            }
        }
        evicted_keys
    }

    /// Hot-path append carrying the entry's document text (see [`RetainedEntry::payload`])
    /// and the key's previous version. Returns the number of entries evicted to stay
    /// within capacity.
    pub fn append_with_payload(
        &mut self,
        offset: u64,
        mutation: StateMutation,
        payload: Option<Arc<str>>,
        prev_version: u64,
    ) -> usize {
        self.push(offset, mutation, payload, prev_version);
        let mut evicted = 0;
        while self.evict_one().is_some() {
            evicted += 1;
        }
        evicted
    }

    fn push(
        &mut self,
        offset: u64,
        mutation: StateMutation,
        payload: Option<Arc<str>>,
        prev_version: u64,
    ) {
        if let Some(last) = self.entries.back() {
            debug_assert_eq!(last.offset + 1, offset);
        }
        let entry = RetainedEntry {
            offset,
            mutation,
            payload,
            prev_version,
        };
        self.bytes += entry_bytes(&entry);
        self.entries.push_back(entry);
    }

    /// The retained entry at `offset`, in O(1).
    pub fn get(&self, offset: u64) -> Option<&RetainedEntry> {
        let first = self.entries.front()?.offset;
        let idx = usize::try_from(offset.checked_sub(first)?).ok()?;
        self.entries
            .iter_from(idx)
            .next()
            .filter(|e| e.offset == offset)
    }

    fn evict_one(&mut self) -> Option<RetainedEntry> {
        let over_bytes =
            self.max_bytes > 0 && self.bytes > self.max_bytes && self.entries.len() > 1;
        if self.entries.len() <= self.capacity && !over_bytes {
            return None;
        }
        let evicted = self.pop_front()?;
        self.retention_floor = evicted.offset.saturating_add(1);
        Some(evicted)
    }

    fn pop_front(&mut self) -> Option<RetainedEntry> {
        let e = self.entries.pop_front()?;
        self.bytes = self.bytes.saturating_sub(entry_bytes(&e));
        Some(e)
    }

    /// Simulate a retention advance by discarding entries strictly below `floor`.
    /// Lowering the floor later cannot recover discarded entries.
    pub fn set_retention_floor(&mut self, floor: u64) {
        self.retention_floor = floor;
        while self.entries.front().is_some_and(|e| e.offset < floor) {
            self.pop_front();
        }
    }

    /// Entries with offsets in `(cursor, through]`, borrowed in partition order.
    pub fn range_after(
        &self,
        cursor: u64,
        through: u64,
    ) -> impl Iterator<Item = &RetainedEntry> + '_ {
        let start = match self.entries.front() {
            Some(first) if cursor >= first.offset => (cursor - first.offset + 1) as usize,
            _ => 0,
        };
        self.entries
            .iter_from(start)
            .take_while(move |e| e.offset <= through)
            .filter(move |e| e.offset > cursor)
    }

    /// Copy the interval `(cursor, need_through]`. The caller has already applied
    /// the entry at `cursor`. A cursor immediately before the retention floor
    /// is therefore still valid. Older positions need another replay source
    /// or a fresh snapshot.
    pub fn replay_after(
        &self,
        cursor: u64,
        need_through: u64,
    ) -> Result<Vec<RetainedEntry>, VoltsError> {
        if cursor > need_through {
            return Err(VoltsError::Coded {
                code: ErrorCode::BadSchema,
                message: "cursor ahead of target".into(),
                retryable: false,
            });
        }
        let start = cursor.saturating_add(1);
        if start < self.retention_floor {
            return Err(VoltsError::Coded {
                code: ErrorCode::CursorExpired,
                message: format!(
                    "missing offsets {}..{} (floor {})",
                    self.retention_floor,
                    start.saturating_sub(1),
                    self.retention_floor
                ),
                retryable: true,
            });
        }
        let span = need_through.saturating_sub(cursor).min(self.len() as u64) as usize;
        let mut out = Vec::with_capacity(span.max(64));
        out.extend(self.range_after(cursor, need_through).cloned());
        let last_expected = out.last().map(|e| e.offset).unwrap_or(cursor);
        if need_through > last_expected && self.high_water() < need_through {
            return Err(VoltsError::Coded {
                code: ErrorCode::CursorExpired,
                message: format!("high water {} below {}", self.high_water(), need_through),
                retryable: true,
            });
        }
        Ok(out)
    }
}

/// Client-side reducer cursor + deduplication (V08).
#[derive(Debug, Clone, Default)]
pub struct AppliedCursor {
    pub applied_offset: u64,
    pub applied_transitions: u64,
    pub duplicate_frames: u64,
    pub conflicting_stopped: bool,
}

impl AppliedCursor {
    pub fn apply_entry(&mut self, entry: &RetainedEntry) -> bool {
        if entry.offset <= self.applied_offset {
            self.duplicate_frames += 1;
            return false;
        }
        if entry.offset != self.applied_offset + 1 {
            return false;
        }
        self.applied_offset = entry.offset;
        self.applied_transitions += 1;
        true
    }

    pub fn apply_conflicting(&mut self, offset: u64, key_a: &str, key_b: &str) {
        if offset == self.applied_offset + 1 && key_a != key_b {
            self.conflicting_stopped = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::OrderRow;

    fn put(log: &mut VolatilePartitionLog, off: u64) {
        log.append(
            off,
            StateMutation::Replace(OrderRow {
                key: format!("K{off}"),
                ..OrderRow::default()
            }),
        );
    }

    #[test]
    fn ring_evicts_in_constant_time_and_tracks_floor() {
        let mut log = VolatilePartitionLog::with_capacity(3);
        for off in 1..=10 {
            put(&mut log, off);
        }
        assert_eq!(log.len(), 3);
        assert_eq!(log.retention_floor(), 8);
        assert_eq!(log.earliest_retained(), Some(8));
        let got: Vec<u64> = log.range_after(8, 10).map(|e| e.offset).collect();
        assert_eq!(got, vec![9, 10]);
        let all: Vec<u64> = log.range_after(0, 9).map(|e| e.offset).collect();
        assert_eq!(all, vec![8, 9]);
        assert_eq!(log.get(9).map(|e| e.offset), Some(9));
        assert!(log.get(7).is_none() && log.get(11).is_none());
        assert!(log.replay_after(5, 10).is_err());
    }

    #[test]
    fn byte_bound_evicts_oldest_and_keeps_the_newest() {
        let doc: Arc<str> = "x".repeat(1_000).into();
        let mut log = VolatilePartitionLog::with_capacity(1_000).with_max_bytes(4 * 1_300);
        for off in 1..=20u64 {
            log.append_with_payload(
                off,
                StateMutation::Delete { key: "k".into() },
                Some(doc.clone()),
                0,
            );
            assert!(log.retained_bytes() <= log.max_bytes(), "{off}");
        }
        assert_eq!(log.len(), 4);
        assert_eq!(log.retention_floor(), 17);
        assert_eq!(log.earliest_retained(), Some(17));
        let big: Arc<str> = "y".repeat(10_000).into();
        log.append_with_payload(21, StateMutation::Delete { key: "k".into() }, Some(big), 0);
        assert_eq!(
            (log.len(), log.high_water()),
            (1, 21),
            "newest entry is kept"
        );
        log.set_retention_floor(22);
        assert_eq!((log.len(), log.retained_bytes()), (0, 0));
    }
}
