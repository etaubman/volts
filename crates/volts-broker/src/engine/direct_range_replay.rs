//! Serve replay by scanning the volatile log (issue #171); batch capture in `direct_replay_batch`.

#[cfg(test)]
mod tests {
    use super::super::direct_replay_batch::{capture_direct_chunk, DirectReplayItem};
    use super::super::memory_replay::{
        build_memory_replay_frames, capture_memory_chunk, ReplayMembership,
    };
    use crate::frame::{upsert_body_raw, JsonKeyEscapeBuf};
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
        let mut key_buf = JsonKeyEscapeBuf::new();
        let direct = capture_direct_chunk(&log, &mut m2, after, cut, 100, &mut key_buf)
            .expect("direct coverage");
        let mut legacy_ops = Vec::new();
        for op in legacy.ops {
            legacy_ops.extend(build_memory_replay_frames([op]));
        }
        let mut direct_ops = Vec::new();
        for item in direct.items {
            match item {
                DirectReplayItem::Reference(op, body) => direct_ops.push((op, body)),
                DirectReplayItem::UpsertBatch(batch) => {
                    for u in &batch.entries {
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
