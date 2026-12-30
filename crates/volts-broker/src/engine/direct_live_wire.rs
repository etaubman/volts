//! Wire parity and lifecycle tests for live direct single-reader UPSERT frames (F17.3 D2).

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::super::direct_live_config::{
        clear_direct_single_reader_wire_test_override, force_direct_single_reader_wire_for_test,
    };
    use crate::frame::{
        json_string, upsert_body_raw, write_upsert_change_ws, OutFrame, SubscriptionWireIdentity,
        WsChunk, OPCODE_TEXT,
    };
    use crate::metrics::Counters;
    use crate::ws_io::WsOut;
    use serde_json::json;

    use crate::subscriber_delivery::{DeliverySink, SlowClientAction, SlowClientPolicy};
    use crate::{Engine, SubscribeOptions};
    use volts_model::Filter;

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

    fn encode_reference(
        wire: &Arc<SubscriptionWireIdentity>,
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

    fn encode_direct_live(
        wire: &Arc<SubscriptionWireIdentity>,
        dseq: u64,
        offset: u64,
        key: &str,
        payload: &str,
    ) -> Vec<u8> {
        let frame = OutFrame::direct_live_upsert(
            wire.clone(),
            dseq,
            offset,
            Arc::from(key),
            Arc::from(payload),
        );
        let mut out = WsOut::default();
        out.push(frame);
        out.test_wire_bytes()
    }

    #[test]
    fn out_frame_size_unchanged_with_direct_live_variant() {
        assert!(
            std::mem::size_of::<OutFrame>() <= 112,
            "OutFrame descriptor grew unexpectedly to {} bytes",
            std::mem::size_of::<OutFrame>()
        );
    }

    #[test]
    fn direct_live_exact_wire_boundaries_and_settle() {
        let sid: Arc<str> = Arc::from("s");
        let wire = SubscriptionWireIdentity::intern(&json_string(&sid).into(), &sid, 1);
        for key in ["abc", "", "注", "a\"b\\\n"] {
            let quoted = json_string(key);
            let base = upsert_body_raw(1, &quoted, "{}", false);
            let overhead = OutFrame::spliced_wire("UPSERT", wire.clone(), 1, base).len();
            for target in [125usize, 126, 65_535, 65_536] {
                let payload = format!("\"{}\"", "x".repeat(target - overhead));
                let direct = OutFrame::direct_live_upsert(
                    wire.clone(),
                    1,
                    1,
                    key.into(),
                    payload.as_str().into(),
                );
                assert_eq!(direct.len(), target);
                assert_eq!(direct.delivery_sid(), Some("s"));
                assert_eq!(direct.upsert_key().map(|k| &**k), Some(key));
                assert!(!direct.closes_session_batch());
                let reference = encode_reference(&wire, 1, 1, &quoted, &payload);
                let mut settled = direct.clone();
                settled.settle();
                assert_eq!(settled.clone().into_text(), direct.clone().into_text());
                assert_eq!(settled.delivery_sid(), Some("s"));
                let tail_len = upsert_body_raw(1, &quoted, &payload, false).len();
                for frame in [direct, settled] {
                    for threshold in [tail_len, tail_len + 1] {
                        let mut buf = Vec::new();
                        match frame.clone().write_ws(&mut buf, threshold) {
                            WsChunk::Shared(body) => {
                                assert_eq!(threshold, tail_len);
                                buf.extend_from_slice(body.as_bytes());
                            }
                            WsChunk::Copied => assert!(threshold > tail_len),
                            WsChunk::Owned(_) => panic!("unexpected owned text"),
                        }
                        assert_eq!(buf, reference);
                    }
                }
            }
        }
    }

    #[test]
    fn direct_live_matches_reference_bytes_across_boundaries() {
        let sid_json: Arc<str> = json_string("wire-d2").into();
        let delivery: Arc<str> = Arc::from("wire-d2");
        let wire = SubscriptionWireIdentity::intern(&sid_json, &delivery, 2);
        let mut cases: Vec<(&str, u64, u64, String)> = vec![
            ("plain", 1, 125, r#"{"a":1}"#.into()),
            (r#"k"x"#, 99_999, 126, r#"{"b":2}"#.into()),
            ("k\\\u{0001}", 0, 127, r#"{"c":3}"#.into()),
            ("注", 4_294_967_295, 65_535, r#"{"d":4}"#.into()),
            ("edge", 12, 1, r#"{"e":5}"#.into()),
            ("k2", 999, 200, r#"{"f":6}"#.into()),
            ("sym", 3, 300, r#"{"h":7}"#.into()),
            (r#"q"b"#, 5, 400, r#"{"i":8}"#.into()),
        ];
        cases.push((
            "pad",
            7,
            65_536,
            format!(r#"{{"pad":"{}"}}"#, "z".repeat(60_000)),
        ));
        cases.push((
            "long",
            2,
            70_000,
            format!(r#"{{"g":"{}"}}"#, "y".repeat(8_000)),
        ));
        for (key, offset, dseq, payload) in cases {
            let key_json = json_string(key);
            let reference = encode_reference(&wire, dseq, offset, &key_json, &payload);
            let direct = encode_direct_live(&wire, dseq, offset, key, &payload);
            assert_eq!(reference, direct, "key={key} offset={offset} dseq={dseq}");
            assert_eq!(ws_payload(&reference), ws_payload(&direct));
        }
    }

    #[test]
    fn settle_materializes_spliced_parity() {
        let key = "a\"b";
        let payload = r#"{"n":1}"#;
        let sid_json: Arc<str> = json_string("s").into();
        let wire = SubscriptionWireIdentity::intern(&sid_json, &Arc::from("s"), 1);
        let direct =
            OutFrame::direct_live_upsert(wire.clone(), 3, 9, Arc::from(key), Arc::from(payload));
        let mut settled = direct.clone();
        settled.settle();
        let reference = OutFrame::upsert_wire(
            &wire,
            3,
            upsert_body_raw(9, &json_string(key), payload, false),
            key.into(),
        );
        let direct_text = direct.into_text();
        let settled_text = settled.into_text();
        assert_eq!(direct_text, settled_text);
        assert_eq!(direct_text, reference.into_text());
    }

    #[test]
    fn replacement_after_enqueue_uses_commit_time_text() {
        force_direct_single_reader_wire_for_test(true);
        let mut eng = Engine::new(
            "g".into(),
            "orders".into(),
            "t".into(),
            Arc::new(Counters::default()),
            1024,
            1024,
            512,
        );
        let (lane, mut handoff) = crate::subscriber_delivery::WireQueueLane::pair(
            64,
            crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
        );
        let opts = SubscribeOptions {
            slow_client: SlowClientPolicy::new(SlowClientAction::Disconnect, Some(512)),
            ..SubscribeOptions::default()
        };
        eng.subscribe(
            "sub".into(),
            Filter::match_all(),
            opts,
            "r",
            Some(DeliverySink::WireQueue(lane.clone())),
            None,
        )
        .expect("subscribe");
        eng.publish("k".into(), Some(json!({"v": 1})), false, None, "p")
            .unwrap();
        DeliverySink::WireQueue(lane.clone()).flush_wire_queue();
        let first = handoff
            .try_recv()
            .expect("handoff")
            .expand_frames()
            .into_iter()
            .next()
            .expect("one upsert");
        eng.publish("k".into(), Some(json!({"v": 2})), false, None, "p2")
            .unwrap();
        let json = first.into_text();
        assert!(
            json.contains(r#""v":1"#),
            "queued direct-live frame must keep commit-time body: {json}"
        );
        clear_direct_single_reader_wire_test_override();
    }

    #[test]
    fn direct_live_json_tail_matches_upsert_body_raw() {
        let offset = 42u64;
        let key = "k\"\\";
        let payload = r#"{"z":1}"#;
        let sid_json: Arc<str> = json_string("s").into();
        let wire = SubscriptionWireIdentity::intern(&sid_json, &Arc::from("s"), 1);
        let frame =
            OutFrame::direct_live_upsert(wire, 2, offset, Arc::from(key), Arc::from(payload));
        let mut shared = Vec::new();
        frame.write_json(&mut shared);
        let pooled = upsert_body_raw(offset, &json_string(key), payload, false);
        let head = br#"{"op":"UPSERT","sid":"s","epoch":1,"dseq":"2","#;
        assert!(shared.starts_with(head));
        assert_eq!(&shared[head.len()..], pooled.as_bytes());
    }

    fn frame_to_ws(frame: OutFrame) -> Vec<u8> {
        let mut out = WsOut::default();
        out.push(frame);
        out.test_wire_bytes()
    }

    fn drain_upsert_ws(
        _eng: &mut Engine,
        lane: &Arc<crate::subscriber_delivery::WireQueueLane>,
        handoff: &mut crate::subscriber_delivery::WireQueueHandoffRx,
    ) -> Vec<u8> {
        DeliverySink::WireQueue(lane.clone()).flush_wire_queue();
        let frame = handoff
            .try_recv()
            .expect("handoff")
            .expand_frames()
            .into_iter()
            .next()
            .expect("one frame");
        frame_to_ws(frame)
    }

    fn subscribe_wire(
        eng: &mut Engine,
        sid: &str,
        opts: SubscribeOptions,
        lane: &Arc<crate::subscriber_delivery::WireQueueLane>,
    ) {
        eng.subscribe(
            sid.into(),
            Filter::match_all(),
            opts,
            "r",
            Some(DeliverySink::WireQueue(lane.clone())),
            None,
        )
        .expect("subscribe");
    }

    #[test]
    fn default_drop_newest_single_sub_emits_direct_with_wire_parity() {
        force_direct_single_reader_wire_for_test(true);
        let counters = Arc::new(Counters::default());
        let mut eng = Engine::new(
            "g".into(),
            "orders".into(),
            "t".into(),
            counters.clone(),
            1024,
            1024,
            512,
        );
        let (lane, mut handoff) = crate::subscriber_delivery::WireQueueLane::pair(
            64,
            crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
        );
        subscribe_wire(&mut eng, "sub", SubscribeOptions::default(), &lane);
        assert_eq!(eng.test_direct_wire_shape_count(), 1);
        eng.publish("k".into(), Some(json!({"v": 1})), false, None, "p")
            .unwrap();
        let snap_before_drain = counters.direct_single_reader.snapshot();
        assert_eq!(snap_before_drain.attempts, 1);
        assert_eq!(snap_before_drain.emitted, 1);
        let slot = eng.slots.iter().flatten().next().expect("slot");
        let wire = slot.wire.clone();
        let dseq = slot.dseq - 1;
        let offset = eng.committed_offset();
        let payload = eng.payloads.get("k").expect("stored").text.clone();
        let got = drain_upsert_ws(&mut eng, &lane, &mut handoff);
        let expect = encode_reference(&wire, dseq, offset, &json_string("k"), &payload);
        assert_eq!(got, expect);
        let snap = counters.direct_single_reader.snapshot();
        assert_eq!(snap.attempts, 1);
        assert_eq!(snap.emitted, 1);
        assert_eq!(snap.fallback.multi_subscriber, 0);
        clear_direct_single_reader_wire_test_override();
    }

    #[test]
    fn disconnect_backlog_single_sub_emits_direct_and_settle_parity() {
        force_direct_single_reader_wire_for_test(true);
        let counters = Arc::new(Counters::default());
        let mut eng = Engine::new(
            "g".into(),
            "orders".into(),
            "t".into(),
            counters.clone(),
            1024,
            1024,
            512,
        );
        let (lane, mut handoff) = crate::subscriber_delivery::WireQueueLane::pair(
            64,
            crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
        );
        subscribe_wire(
            &mut eng,
            "sub",
            SubscribeOptions {
                slow_client: SlowClientPolicy::new(SlowClientAction::Disconnect, Some(512)),
                ..SubscribeOptions::default()
            },
            &lane,
        );
        eng.publish("k".into(), Some(json!({"v": 1})), false, None, "p")
            .unwrap();
        let slot = eng.slots.iter().flatten().next().expect("slot");
        let reference = encode_reference(
            &slot.wire,
            slot.dseq - 1,
            eng.committed_offset(),
            &json_string("k"),
            &eng.payloads.get("k").expect("stored").text,
        );
        let got = drain_upsert_ws(&mut eng, &lane, &mut handoff);
        assert_eq!(counters.direct_single_reader.snapshot().emitted, 1);
        assert_eq!(got, reference);
        clear_direct_single_reader_wire_test_override();
    }

    #[test]
    fn multi_subscriber_o1_bypass_without_emission() {
        force_direct_single_reader_wire_for_test(true);
        let counters = Arc::new(Counters::default());
        let mut eng = Engine::new(
            "g".into(),
            "orders".into(),
            "t".into(),
            counters.clone(),
            1024,
            1024,
            512,
        );
        let (lane_a, _) = crate::subscriber_delivery::WireQueueLane::pair(
            64,
            crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
        );
        let (lane_b, _) = crate::subscriber_delivery::WireQueueLane::pair(
            64,
            crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
        );
        let sub_opts = SubscribeOptions {
            snapshot: false,
            ..SubscribeOptions::default()
        };
        subscribe_wire(&mut eng, "a", sub_opts.clone(), &lane_a);
        subscribe_wire(&mut eng, "b", sub_opts, &lane_b);
        assert_eq!(eng.test_direct_wire_shape_count(), 2);
        eng.publish("k".into(), Some(json!({"v": 1})), false, None, "p")
            .unwrap();
        let snap = counters.direct_single_reader.snapshot();
        assert_eq!(snap.emitted, 0);
        assert_eq!(snap.attempts, 0);
        assert_eq!(snap.fallback.multi_subscriber, 1);
        clear_direct_single_reader_wire_test_override();
    }

    #[test]
    fn flag_disabled_records_zero_activity() {
        force_direct_single_reader_wire_for_test(false);
        let counters = Arc::new(Counters::default());
        let mut eng = Engine::new(
            "g".into(),
            "orders".into(),
            "t".into(),
            counters.clone(),
            1024,
            1024,
            512,
        );
        let (lane, _) = crate::subscriber_delivery::WireQueueLane::pair(
            64,
            crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
        );
        subscribe_wire(
            &mut eng,
            "sub",
            SubscribeOptions {
                snapshot: false,
                ..SubscribeOptions::default()
            },
            &lane,
        );
        eng.publish("k".into(), Some(json!({"v": 1})), false, None, "p")
            .unwrap();
        let snap = counters.direct_single_reader.snapshot();
        assert_eq!(snap.attempts, 0);
        assert_eq!(snap.emitted, 0);
        assert_eq!(snap.fallback.multi_subscriber, 0);
        clear_direct_single_reader_wire_test_override();
    }

    #[test]
    fn lifecycle_one_to_two_and_back_maintains_shape_state() {
        force_direct_single_reader_wire_for_test(true);
        let counters = Arc::new(Counters::default());
        let mut eng = Engine::new(
            "g".into(),
            "orders".into(),
            "t".into(),
            counters.clone(),
            1024,
            1024,
            512,
        );
        let (lane_a, mut handoff_a) = crate::subscriber_delivery::WireQueueLane::pair(
            64,
            crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
        );
        let (lane_b, _) = crate::subscriber_delivery::WireQueueLane::pair(
            64,
            crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
        );
        let sub_opts = SubscribeOptions {
            snapshot: false,
            ..SubscribeOptions::default()
        };
        subscribe_wire(&mut eng, "a", sub_opts.clone(), &lane_a);
        assert_eq!(eng.test_direct_wire_shape_count(), 1);
        subscribe_wire(&mut eng, "b", sub_opts, &lane_b);
        assert_eq!(eng.test_direct_wire_shape_count(), 2);
        assert!(eng.test_direct_wire_shape_only().is_none());
        eng.publish("k".into(), Some(json!({"v": 1})), false, None, "p")
            .unwrap();
        assert_eq!(counters.direct_single_reader.snapshot().emitted, 0);
        let epoch_b = eng
            .slots
            .iter()
            .flatten()
            .find(|s| s.sid == "b")
            .unwrap()
            .epoch;
        eng.unsubscribe("b", epoch_b).unwrap();
        assert_eq!(eng.test_direct_wire_shape_count(), 1);
        assert_eq!(eng.test_direct_wire_shape_only(), Some(0));
        eng.publish("k2".into(), Some(json!({"v": 2})), false, None, "p2")
            .unwrap();
        let _ = drain_upsert_ws(&mut eng, &lane_a, &mut handoff_a);
        assert_eq!(counters.direct_single_reader.snapshot().emitted, 1);
        clear_direct_single_reader_wire_test_override();
    }

    #[test]
    fn queue_full_falls_back_without_direct_emission() {
        force_direct_single_reader_wire_for_test(true);
        let counters = Arc::new(Counters::default());
        let mut eng = Engine::new(
            "g".into(),
            "orders".into(),
            "t".into(),
            counters.clone(),
            1024,
            1024,
            1,
        );
        let (lane, _handoff) = crate::subscriber_delivery::WireQueueLane::pair(
            1,
            crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
        );
        subscribe_wire(
            &mut eng,
            "sub",
            SubscribeOptions {
                snapshot: false,
                ..SubscribeOptions::default()
            },
            &lane,
        );
        eng.publish("k1".into(), Some(json!({"v": 1})), false, None, "p1")
            .unwrap();
        DeliverySink::WireQueue(lane.clone()).flush_wire_queue();
        eng.publish("k2".into(), Some(json!({"v": 2})), false, None, "p2")
            .unwrap();
        let snap = counters.direct_single_reader.snapshot();
        assert_eq!(snap.emitted, 1);
        assert!(snap.fallback.queue_full >= 1);
        clear_direct_single_reader_wire_test_override();
    }

    #[test]
    fn large_body_uses_shared_chunk_like_reference() {
        let payload = format!(r#"{{"pad":"{}"}}"#, "x".repeat(20_000));
        let sid_json: Arc<str> = json_string("big").into();
        let wire = SubscriptionWireIdentity::intern(&sid_json, &Arc::from("big"), 1);
        let key_json = json_string("k");
        let threshold = 4 * 1024;
        let mut buf = Vec::new();
        match write_upsert_change_ws(
            &mut buf,
            threshold,
            &wire,
            1,
            1,
            key_json.as_bytes(),
            payload.as_bytes(),
        ) {
            WsChunk::Shared(body) => {
                assert_eq!(
                    body.len(),
                    upsert_body_raw(1, "\"k\"", &payload, false).len()
                );
            }
            WsChunk::Copied | WsChunk::Owned(_) => {
                panic!("expected shared body for large payload");
            }
        }
    }
}
