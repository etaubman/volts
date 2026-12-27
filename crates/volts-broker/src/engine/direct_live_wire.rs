//! Wire parity and lifecycle tests for live direct single-reader UPSERT frames (F17.3 D2).

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::super::direct_live_config::{
        clear_direct_single_reader_wire_test_override, force_direct_single_reader_wire_for_test,
    };
    use crate::frame::{
        json_string, key_json_wire, upsert_body_raw, write_upsert_change_ws, DirectLiveUpsert,
        JsonKeyEscapeBuf, OutFrame, SubscriptionWireIdentity, WsChunk, OPCODE_TEXT,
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
        let mut escape = JsonKeyEscapeBuf::new();
        let key_json = key_json_wire(key, &mut escape);
        let frame = OutFrame::direct_live_upsert(
            wire.clone(),
            dseq,
            offset,
            Arc::from(key),
            key_json,
            Arc::from(payload),
        );
        let mut out = WsOut::default();
        out.push(frame);
        out.test_wire_bytes()
    }

    #[test]
    fn out_frame_size_unchanged_with_direct_live_variant() {
        assert!(
            std::mem::size_of::<DirectLiveUpsert>()
                > std::mem::size_of::<Option<Box<DirectLiveUpsert>>>(),
            "DirectLiveUpsert must stay boxed behind OutFrame::direct_live"
        );
        assert!(
            std::mem::size_of::<OutFrame>() <= 128,
            "OutFrame descriptor grew unexpectedly to {} bytes",
            std::mem::size_of::<OutFrame>()
        );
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
        let mut escape = JsonKeyEscapeBuf::new();
        let key = "a\"b";
        let key_json = key_json_wire(key, &mut escape);
        let payload = r#"{"n":1}"#;
        let sid_json: Arc<str> = json_string("s").into();
        let wire = SubscriptionWireIdentity::intern(&sid_json, &Arc::from("s"), 1);
        let direct = OutFrame::direct_live_upsert(
            wire.clone(),
            3,
            9,
            Arc::from(key),
            key_json,
            Arc::from(payload),
        );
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
        let mut escape = JsonKeyEscapeBuf::new();
        let key_json = key_json_wire(key, &mut escape);
        let sid_json: Arc<str> = json_string("s").into();
        let wire = SubscriptionWireIdentity::intern(&sid_json, &Arc::from("s"), 1);
        let frame = OutFrame::direct_live_upsert(
            wire,
            2,
            offset,
            Arc::from(key),
            key_json,
            Arc::from(payload),
        );
        let mut shared = Vec::new();
        frame.write_json(&mut shared);
        let pooled = upsert_body_raw(offset, &json_string(key), payload, false);
        let head = br#"{"op":"UPSERT","sid":"s","epoch":1,"dseq":"2","#;
        assert!(shared.starts_with(head));
        assert_eq!(&shared[head.len()..], pooled.as_bytes());
    }

    #[test]
    fn large_body_uses_shared_chunk_like_reference() {
        let payload = format!(r#"{{"pad":"{}"}}"#, "x".repeat(20_000));
        let sid_json: Arc<str> = json_string("big").into();
        let wire = SubscriptionWireIdentity::intern(&sid_json, &Arc::from("big"), 1);
        let mut escape = JsonKeyEscapeBuf::new();
        let key_json = key_json_wire("k", &mut escape);
        let threshold = 4 * 1024;
        let mut buf = Vec::new();
        match write_upsert_change_ws(
            &mut buf,
            threshold,
            &wire,
            1,
            1,
            &key_json,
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
