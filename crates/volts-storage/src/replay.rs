//! Playback controls over an in-memory copy of a store's retained events.
//!
//! Use [`crate::journal::scan_entries_after`] for historical WAL payloads
//! or [`crate::DurablePartition::open`] to recover a writer.

use std::collections::BTreeMap;

use volts_model::{EventRecord, OwnerStore};

use crate::journal::replay_dir;

/// Last emitted position and playback controls for one reader. An offset
/// of zero starts before the first event. A pending step allows one batch
/// through while paused and leaves the pause setting in effect.
#[derive(Debug, Clone)]
pub struct ReplayCursor {
    pub offset: u64,
    pub ingest_ns: u64,
    pub paused: bool,
    pub speed: f64,
    pub pending_step: bool,
}

impl Default for ReplayCursor {
    fn default() -> Self {
        Self {
            offset: 0,
            paused: false,
            speed: 1.0,
            ingest_ns: 0,
            pending_step: false,
        }
    }
}

#[derive(Clone)]
pub struct ReplayEngine {
    pub events: Vec<TimestampedEvent>,
}

#[derive(Debug, Clone)]
pub struct TimestampedEvent {
    pub offset: u64,
    pub ingest_ns: u64,
    pub record: EventRecord,
}

impl ReplayEngine {
    /// Copy retained events in their existing order. When an offset has
    /// no ingest time in the supplied map, use the offset as a synthetic
    /// time. Preserve time order if the reader will seek by time.
    pub fn load_from_store(store: &OwnerStore, ingest_map: &BTreeMap<u64, u64>) -> Self {
        let events = store
            .event_log
            .iter()
            .map(|ev| TimestampedEvent {
                offset: ev.offset,
                ingest_ns: *ingest_map.get(&ev.offset).unwrap_or(&ev.offset),
                record: ev.clone(),
            })
            .collect();
        Self { events }
    }

    /// Position just before the first event at or after `target_ns`.
    /// Return the preceding offset, or zero at the start. Binary search
    /// requires nondecreasing ingest times, including synthetic values.
    pub fn seek_timestamp(&self, cursor: &mut ReplayCursor, target_ns: u64) -> u64 {
        let pos = self.events.partition_point(|e| e.ingest_ns < target_ns);
        if pos == 0 {
            cursor.offset = 0;
            cursor.ingest_ns = 0;
            return 0;
        }
        let ev = &self.events[pos.saturating_sub(1)];
        cursor.offset = ev.offset;
        cursor.ingest_ns = ev.ingest_ns;
        ev.offset
    }

    /// Read after the cursor using a positive batch size and a monotonic
    /// nanosecond clock. The pacing check compares scaled elapsed time with
    /// one millisecond. A pending step bypasses both pacing and pause.
    /// Keep `last_emit_ns` with the cursor across calls.
    pub fn next_batch(
        &mut self,
        cursor: &mut ReplayCursor,
        batch: usize,
        clock_ns: u64,
        last_emit_ns: &mut u64,
    ) -> Vec<EventRecord> {
        if cursor.paused && !cursor.pending_step {
            return vec![];
        }
        if cursor.speed > 0.0 && cursor.speed < f64::MAX {
            let gap = ((clock_ns - *last_emit_ns) as f64 * cursor.speed) as u64;
            if gap < 1_000_000 && !cursor.pending_step {
                return vec![];
            }
        }
        cursor.pending_step = false;
        *last_emit_ns = clock_ns;
        let mut out = Vec::new();
        let start = cursor.offset;
        for ev in self.events.iter().filter(|e| e.offset > start) {
            out.push(ev.record.clone());
            cursor.offset = ev.offset;
            cursor.ingest_ns = ev.ingest_ns;
            if out.len() >= batch {
                break;
            }
        }
        out
    }

    /// Reconstruct a model view through the inclusive cut. Replace events
    /// here refer to keys, so their values come from the current store or
    /// a fallback row. For exact historical values, replay original journal
    /// entries against a checkpoint at or before the cut.
    pub fn state_at_cut(store: &OwnerStore, cut: u64) -> OwnerStore {
        let mut replay = OwnerStore::default();
        for ev in &store.event_log {
            if ev.offset > cut {
                break;
            }
            let mutation = event_to_mutation(store, ev);
            if let Ok(Some(prepared)) = replay.try_prepare(&mutation) {
                replay.apply_prepared(ev.offset, prepared);
            }
        }
        replay
    }
}

fn event_to_mutation(store: &OwnerStore, ev: &EventRecord) -> volts_model::StateMutation {
    use volts_model::{EventKind, StateMutation};
    match ev.kind {
        EventKind::Replace => {
            StateMutation::Replace(store.row(&ev.key).cloned().unwrap_or_else(|| {
                volts_model::OrderRow {
                    key: ev.key.clone(),
                    region: "EMEA".into(),
                    status: "WORKING".into(),
                    filled: None,
                }
            }))
        }
        EventKind::Delete => StateMutation::Delete {
            key: ev.key.clone(),
        },
        EventKind::Expire => StateMutation::Expire {
            key: ev.key.clone(),
            scheduled_version: ev.offset,
        },
        EventKind::Evict => StateMutation::Evict {
            key: ev.key.clone(),
            version: ev.offset,
        },
    }
}

/// Map partition zero to the largest offset at or before the supplied
/// ingest time. Zero denotes an empty prefix.
pub fn synchronized_cut(events: &[TimestampedEvent], ingest_ns: u64) -> BTreeMap<u32, u64> {
    let mut out = BTreeMap::new();
    let off = events
        .iter()
        .filter(|e| e.ingest_ns <= ingest_ns)
        .map(|e| e.offset)
        .max()
        .unwrap_or(0);
    out.insert(0, off);
    out
}

/// Best-effort replay after `min_off` into an empty model store. This
/// helper discards scan errors. Use [`crate::journal::replay_dir`] when
/// the caller must check for missing or damaged records.
pub fn rebuild_engine_at_path(dir: &std::path::Path, min_off: u64) -> OwnerStore {
    let mut store = OwnerStore::default();
    replay_dir(dir, &mut store, min_off).ok();
    store
}
