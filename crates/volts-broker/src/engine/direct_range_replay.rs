//! Serve replay by scanning the volatile log and framing wire bodies on demand (issue #171).

use std::sync::Arc;

use volts_model::VolatilePartitionLog;

use super::memory_replay::{entry_memory_fast_eligible, ReplayMembership};
use super::replay_trace;
use crate::frame::{json_string, remove_body, upsert_body_raw};

#[derive(Debug, Default)]
pub(crate) struct DirectReplayChunk {
    pub frames: Vec<(&'static str, Arc<str>)>,
    pub scanned: usize,
    pub through: u64,
}

/// Walk retained log entries with the same membership rules as chunked memory replay,
/// building wire frames from stored payloads (no per-commit index).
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
    for entry in log.range_after(cursor_through, cut) {
        if chunk.scanned >= max_entries {
            break;
        }
        if !entry_memory_fast_eligible(entry) {
            // Membership already describes the scanned prefix. Return it so the
            // caller advances and drains it before retrying this entry.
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
            if membership.match_all_remove(key) {
                let key_json = json_string(key);
                let reason = removal_reason(&entry.mutation);
                chunk
                    .frames
                    .push(("REMOVE", remove_body(entry.offset, &key_json, reason)));
            }
            continue;
        }
        membership.match_all_upsert(key);
        let payload = entry.payload.as_deref().expect("eligible replace");
        let key_json = json_string(key);
        chunk.frames.push((
            "UPSERT",
            upsert_body_raw(entry.offset, &key_json, payload, false),
        ));
    }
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
    replay_trace::note_index_hit(chunk.frames.len() as u64);
    Some(chunk)
}

fn removal_reason(mutation: &volts_model::StateMutation) -> &'static str {
    match mutation {
        volts_model::StateMutation::Expire { .. } => "EXPIRE",
        volts_model::StateMutation::Evict { .. } => "EVICT",
        _ => "DELETE",
    }
}

#[cfg(test)]
mod tests {
    use super::super::memory_replay::{build_memory_replay_frames, ReplayMembership};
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
        use super::super::memory_replay::capture_memory_chunk;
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
        let direct = capture_direct_chunk(&log, &mut m2, after, cut, 100).expect("direct coverage");
        let mut legacy_ops = Vec::new();
        for op in legacy.ops {
            legacy_ops.extend(build_memory_replay_frames([op]));
        }
        assert_eq!(legacy_ops, direct.frames);
        assert_eq!(legacy.scanned, direct.scanned);
        assert_eq!(legacy.through, direct.through);
    }
}
