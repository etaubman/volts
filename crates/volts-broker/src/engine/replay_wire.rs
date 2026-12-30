//! Wire parity tests for direct replay batch emission (F17.3 R2).

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::super::direct_replay_batch::{
        capture_direct_chunk, emit_upsert_slice, reference_upsert_body, DirectReplayBatch,
        DirectReplayItem, DirectReplayUpsert,
    };
    use super::super::memory_replay::{
        build_memory_replay_frames, capture_memory_chunk, ReplayMembership,
    };
    use crate::frame::{
        json_string, splice, upsert_body_raw, OutFrame, SubscriptionWireIdentity, WsChunk,
        OPCODE_TEXT,
    };
    use crate::ws_io::WsOut;
    use volts_model::{OrderRow, RetainedEntry, StateMutation, VolatilePartitionLog};

    fn ws_payload(bytes: &[u8]) -> Vec<u8> {
        let opcode = bytes[0] & 0x0f;
        assert_eq!(opcode, OPCODE_TEXT);
        let (header_len, len) = match bytes[1] {
            n @ 0..=125 => (2, n as usize),
            126 => (4, u16::from_be_bytes([bytes[2], bytes[3]]) as usize),
            127 => (
                10,
                u64::from_be_bytes(bytes[2..10].try_into().unwrap()) as usize,
            ),
            _ => panic!("bad ws header"),
        };
        bytes[header_len..header_len + len].to_vec()
    }

    fn encode_reference_upsert(
        wire: &Arc<SubscriptionWireIdentity>,
        _epoch: u32,
        dseq: u64,
        offset: u64,
        key_json: &str,
        payload: &str,
    ) -> Vec<u8> {
        let body = upsert_body_raw(offset, key_json, payload, false);
        let frame = OutFrame::spliced_wire("UPSERT", wire.clone(), dseq, body);
        let mut buf = Vec::new();
        match frame.write_ws(&mut buf, usize::MAX) {
            WsChunk::Copied => {}
            WsChunk::Shared(b) => buf.extend_from_slice(b.as_bytes()),
            WsChunk::Owned(t) => buf.extend_from_slice(t.as_bytes()),
        }
        buf
    }

    fn encode_direct_upsert(
        wire: &Arc<SubscriptionWireIdentity>,
        dseq: u64,
        batch: &DirectReplayBatch,
        entry: usize,
    ) -> Vec<u8> {
        let mut out = WsOut::default();
        emit_upsert_slice(&mut out, wire, dseq, batch, entry..entry + 1);
        out.test_wire_bytes()
    }

    fn sample_batch(offset: u64, key: &str, payload: &str) -> DirectReplayBatch {
        let key_json = json_string(key);
        DirectReplayBatch {
            entries: vec![DirectReplayUpsert {
                offset,
                key: 0..key_json.len(),
                payload: Arc::from(payload),
            }],
            key_arena: key_json.into_bytes(),
            pinned_bytes: 0,
        }
    }

    #[test]
    fn grouped_replay_resumes_with_exact_wire_and_sequence_at_each_flush() {
        use super::super::PendingFrame;
        let sid: Arc<str> = Arc::from("stream");
        let wire = SubscriptionWireIdentity::intern(&json_string(&sid).into(), &sid, 2);
        let mut batch = sample_batch(86, "quote\"字", "{}");
        for offset in 87..=125 {
            let mut u = batch.entries[0].clone();
            u.offset = offset;
            batch.entries.push(u);
        }
        let batch = Arc::new(batch);
        let keys = std::str::from_utf8(&batch.key_arena).unwrap();
        let expected: Vec<_> = (0..37)
            .flat_map(|i| encode_reference_upsert(&wire, 2, 99 + i, 88 + i, keys, "{}"))
            .collect();
        for budget in [1, 400, 1024, usize::MAX] {
            let mut staged = PendingFrame::DirectReplay {
                wire: wire.clone(),
                start_dseq: 99,
                batch: batch.clone(),
                entries: 2..39,
            };
            let mut actual = Vec::new();
            assert_eq!(staged.logical_frames(), 37);
            loop {
                let mut out = WsOut::default();
                let before = staged.logical_frames();
                let done = staged.write_pending(&mut out, budget);
                assert!(staged.logical_frames() < before);
                let chunk = out.test_wire_bytes();
                assert!(done || chunk.len() >= budget);
                actual.extend_from_slice(&chunk);
                if done {
                    break;
                }
            }
            assert_eq!(staged.logical_frames(), 0);
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn direct_emitter_matches_reference_ws_bytes() {
        let cases: [(&str, &str, &str); 4] = [
            (r#"k\"注"#, r#"{"a":1}"#, "escaped"),
            ("plain", r#"{"b":2}"#, "plain"),
            ("\u{0001}", r#"{"c":3}"#, "control"),
            (&"x".repeat(400), r#"{"d":4}"#, "long-key"),
        ];
        let sid_raw = r#"sub\🦀"note"#;
        let sid_json: Arc<str> = json_string(sid_raw).into();
        let delivery: Arc<str> = Arc::from(sid_raw);
        let wire = SubscriptionWireIdentity::intern(&sid_json, &delivery, 3);
        for (key, payload, label) in cases {
            let batch = sample_batch(42, key, payload);
            let key_json = std::str::from_utf8(&batch.key_arena).unwrap();
            let reference = encode_reference_upsert(&wire, 3, 9, 42, key_json, payload);
            let direct = encode_direct_upsert(&wire, 9, &batch, 0);
            assert_eq!(reference, direct, "{label}");
            assert_eq!(ws_payload(&reference), ws_payload(&direct));
        }
    }

    #[test]
    fn ws_payload_length_boundaries_match_reference() {
        let sid_json: Arc<str> = json_string("s").into();
        let delivery: Arc<str> = Arc::from("s");
        let wire = SubscriptionWireIdentity::intern(&sid_json, &delivery, 1);
        for pad in [100usize, 125, 126, 200, 65_535, 65_536, 70_000] {
            let payload = format!(r#"{{"pad":"{}"}}"#, "a".repeat(pad.saturating_sub(20)));
            let batch = sample_batch(1, "k", &payload);
            let key_json = std::str::from_utf8(&batch.key_arena).unwrap();
            let reference = encode_reference_upsert(&wire, 1, 1, 1, key_json, &payload);
            let direct = encode_direct_upsert(&wire, 1, &batch, 0);
            assert_eq!(reference.len(), direct.len(), "pad hint {pad}");
            assert_eq!(reference, direct, "pad hint {pad}");
        }
    }

    #[test]
    fn mixed_batch_retains_remove_on_reference_path() {
        let mut log = VolatilePartitionLog::with_capacity(16);
        for (off, key, removal) in [(1u64, "a", false), (2, "b", true), (3, "a", false)] {
            if removal {
                let e = RetainedEntry {
                    offset: off,
                    mutation: StateMutation::Delete { key: key.into() },
                    payload: None,
                    prev_version: 0,
                };
                log.append(off, e.mutation);
            } else {
                let e = RetainedEntry {
                    offset: off,
                    mutation: StateMutation::Replace(OrderRow {
                        key: key.into(),
                        region: "EMEA".into(),
                        status: "WORKING".into(),
                        filled: None,
                    }),
                    payload: Some(Arc::from(r#"{}"#)),
                    prev_version: 0,
                };
                log.append_with_payload(off, e.mutation.clone(), e.payload.clone(), e.prev_version);
            }
        }
        let mut membership = ReplayMembership::for_subscription(true);
        let chunk = capture_direct_chunk(&log, &mut membership, 0, 3, 8).unwrap();
        assert_eq!(chunk.items.len(), 3);
        assert!(matches!(
            chunk.items[1],
            DirectReplayItem::Reference("REMOVE", _)
        ));
    }

    #[test]
    fn reference_body_helper_matches_upsert_body_raw() {
        let key = json_string("k\"1");
        let batch = sample_batch(5, "k\"1", r#"{"z":1}"#);
        let u = &batch.entries[0];
        let built = reference_upsert_body(u.offset, &batch.key_arena, u.key.clone(), &u.payload);
        let expected = upsert_body_raw(5, &key, r#"{"z":1}"#, false);
        assert_eq!(built.as_ref(), expected.as_ref());
        let wire = SubscriptionWireIdentity::intern(&Arc::from("\"s\""), &Arc::from("s"), 1);
        assert_eq!(
            splice("UPSERT", wire.sid_json(), 1, 2, &built),
            splice("UPSERT", wire.sid_json(), 1, 2, &expected)
        );
    }

    #[test]
    fn capture_matches_memory_chunk_wire_digests() {
        let mut log = VolatilePartitionLog::with_capacity(32);
        for i in 1..=12u64 {
            let key = if i == 5 {
                "k\"\\u0001".to_string()
            } else {
                format!("k{i}")
            };
            let e = RetainedEntry {
                offset: i,
                mutation: StateMutation::Replace(OrderRow {
                    key: key.clone(),
                    region: "EMEA".into(),
                    status: "WORKING".into(),
                    filled: None,
                }),
                payload: Some(Arc::from(format!(r#"{{"i":{i}}}"#))),
                prev_version: 0,
            };
            log.append_with_payload(i, e.mutation, e.payload, 0);
        }
        let mut m1 = ReplayMembership::for_subscription(true);
        let mut m2 = ReplayMembership::for_subscription(true);
        let legacy = capture_memory_chunk(&mut m1, &log, 0, 12, 50, 0);
        let direct = capture_direct_chunk(&log, &mut m2, 0, 12, 50).expect("capture");
        let sid_json: Arc<str> = json_string("replay-wire").into();
        let delivery: Arc<str> = Arc::from("replay-wire");
        let wire = SubscriptionWireIdentity::intern(&sid_json, &delivery, 4);
        let mut dseq = 1u64;
        let mut legacy_ws = Vec::new();
        for (op, body) in build_memory_replay_frames(legacy.ops) {
            let frame = OutFrame::spliced_wire(op, wire.clone(), dseq, body);
            let mut buf = Vec::new();
            match frame.write_ws(&mut buf, usize::MAX) {
                WsChunk::Copied => {}
                WsChunk::Shared(b) => buf.extend_from_slice(b.as_bytes()),
                WsChunk::Owned(t) => buf.extend_from_slice(t.as_bytes()),
            }
            legacy_ws.push(buf);
            dseq += 1;
        }
        let mut direct_ws = Vec::new();
        dseq = 1;
        for item in direct.items {
            match item {
                DirectReplayItem::Reference(op, body) => {
                    let frame = OutFrame::spliced_wire(op, wire.clone(), dseq, body);
                    let mut buf = Vec::new();
                    match frame.write_ws(&mut buf, usize::MAX) {
                        WsChunk::Copied => {}
                        WsChunk::Shared(b) => buf.extend_from_slice(b.as_bytes()),
                        WsChunk::Owned(t) => buf.extend_from_slice(t.as_bytes()),
                    }
                    direct_ws.push(buf);
                    dseq += 1;
                }
                DirectReplayItem::UpsertBatch(batch) => {
                    for (i, _) in batch.entries.iter().enumerate() {
                        direct_ws.push(encode_direct_upsert(&wire, dseq, &batch, i));
                        dseq += 1;
                    }
                }
            }
        }
        assert_eq!(legacy_ws, direct_ws);
    }
}
