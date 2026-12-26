//! Serve replay from pre-built range bodies (issue #171, R3–R4).

use std::sync::Arc;

use volts_model::VolatilePartitionLog;

use super::memory_replay::{entry_memory_fast_eligible, ReplayMembership};
use super::range_index::{IndexedReplayBody, MemoryRangeIndex};
use super::replay_trace;

#[derive(Debug, Default)]
pub(crate) struct DirectReplayChunk {
    pub frames: Vec<(&'static str, Arc<str>)>,
    pub scanned: usize,
    pub through: u64,
}

/// Walk the range index with the same membership rules as chunked memory replay.
pub(crate) fn capture_direct_chunk(
    index: &MemoryRangeIndex,
    log: &VolatilePartitionLog,
    membership: &mut ReplayMembership,
    cursor_through: u64,
    cut: u64,
    max_entries: usize,
) -> Option<DirectReplayChunk> {
    if max_entries == 0 {
        return Some(DirectReplayChunk::default());
    }
    let bodies = index.range_bodies(cursor_through, cut, max_entries);
    if bodies.is_empty() {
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
        replay_trace::note_index_miss();
        return None;
    }
    let mut chunk = DirectReplayChunk::default();
    for item in bodies {
        if !entry_coherent(log, item) {
            replay_trace::note_index_miss();
            return None;
        }
        chunk.through = item.offset;
        chunk.scanned += 1;
        if item.is_remove {
            if membership.match_all_remove(item.key.as_ref()) {
                chunk.frames.push((item.op, Arc::clone(&item.body)));
            }
            continue;
        }
        membership.match_all_upsert(item.key.as_ref());
        chunk.frames.push((item.op, Arc::clone(&item.body)));
    }
    replay_trace::note_index_hit(chunk.frames.len() as u64);
    Some(chunk)
}

fn entry_coherent(log: &VolatilePartitionLog, indexed: &IndexedReplayBody) -> bool {
    log.get(indexed.offset).is_some_and(|e| {
        entry_memory_fast_eligible(e) && e.mutation.key() == Some(indexed.key.as_ref())
    })
}

#[cfg(test)]
mod tests {
    use super::super::memory_replay::ReplayMembership;
    use super::*;
    use std::sync::Arc;
    use volts_model::{OrderRow, RetainedEntry, StateMutation, VolatilePartitionLog};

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
    fn direct_chunk_matches_legacy_for_match_all() {
        use super::super::memory_replay::{build_memory_replay_frames, capture_memory_chunk};
        let mut log = VolatilePartitionLog::with_capacity(64);
        let mut index = MemoryRangeIndex::default();
        for i in 1..=40u64 {
            let e = replace_entry(i, &format!("k{i}"), &format!(r#"{{"i":{i}}}"#));
            log.append_with_payload(
                e.offset,
                e.mutation.clone(),
                e.payload.clone(),
                e.prev_version,
            );
            index.ingest_retained(&e);
        }
        let after = 10u64;
        let cut = 35u64;
        let mut m1 = ReplayMembership::for_subscription(true);
        let mut m2 = ReplayMembership::for_subscription(true);
        let legacy = capture_memory_chunk(&mut m1, &log, after, cut, 100, 0);
        let direct =
            capture_direct_chunk(&index, &log, &mut m2, after, cut, 100).expect("direct coverage");
        let mut legacy_ops = Vec::new();
        for op in legacy.ops {
            legacy_ops.extend(build_memory_replay_frames([op]));
        }
        assert_eq!(legacy_ops, direct.frames);
        assert_eq!(legacy.scanned, direct.scanned);
        assert_eq!(legacy.through, direct.through);
    }
}
