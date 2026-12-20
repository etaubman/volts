//! Bounded per-partition volatile retention log (R1 replay source).

use crate::record::StateMutation;
use volts_types::{ErrorCode, VoltsError};

/// One retained committed entry in partition order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetainedEntry {
    pub offset: u64,
    pub mutation: StateMutation,
}

/// In-memory ring bounded by entry count (demo) with explicit retention floor.
#[derive(Debug, Clone, Default)]
pub struct VolatilePartitionLog {
    entries: Vec<RetainedEntry>,
    capacity: usize,
    retention_floor: u64,
}

impl VolatilePartitionLog {
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            entries: Vec::new(),
            capacity,
            retention_floor: 0,
        }
    }

    pub fn retention_floor(&self) -> u64 {
        self.retention_floor
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn earliest_retained(&self) -> Option<u64> {
        self.entries.first().map(|e| e.offset)
    }

    pub fn entries(&self) -> &[RetainedEntry] {
        &self.entries
    }

    pub fn high_water(&self) -> u64 {
        self.entries.last().map(|e| e.offset).unwrap_or(0)
    }

    /// Append after commit; evict oldest when over capacity.
    pub fn append(&mut self, offset: u64, mutation: StateMutation) {
        if let Some(last) = self.entries.last() {
            debug_assert_eq!(last.offset + 1, offset);
        }
        self.entries.push(RetainedEntry { offset, mutation });
        while self.entries.len() > self.capacity {
            if let Some(evicted) = self.entries.first() {
                self.retention_floor = evicted.offset.saturating_add(1);
            }
            self.entries.remove(0);
        }
    }

    /// Test helper: set retention floor without evicting (simulates byte/age eviction).
    pub fn set_retention_floor(&mut self, floor: u64) {
        self.retention_floor = floor;
        self.entries.retain(|e| e.offset >= floor);
    }

    /// Replay mutations with offsets strictly greater than `cursor` (inclusive applied cursor).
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
        let mut out = Vec::new();
        for e in &self.entries {
            if e.offset > cursor && e.offset <= need_through {
                out.push(e.clone());
            }
        }
        if need_through > self.high_water() && !self.entries.is_empty() {
            // Caller may request future H; entries only through high water.
        }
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
