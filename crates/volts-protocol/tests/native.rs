use volts_instrument::{measure_on_thread, MeasuredThreadAllocator};
use volts_protocol::{
    decode_binary_frame, golden_welcome_frame, native::*, wave9::parse_borrowed, BinaryError,
    DecodeOutcome, DEFAULT_LIMITS,
};

#[global_allocator]
static ALLOCATOR: MeasuredThreadAllocator = MeasuredThreadAllocator;

const MAX: usize = DEFAULT_LIMITS.max_frame_bytes;
const QUOTE: &[u8] = include_bytes!("../../../spec/sbe/v1/quote.sbe");
const PUBLISH: &[u8] = include_bytes!("../../../spec/sbe/v1/vectors/publish.bin");
const DELIVERY: &[u8] = include_bytes!("../../../spec/sbe/v1/vectors/delivery.bin");
const OFFSET: u64 = (1 << 53) + 1;

fn publish() -> Publish<'static> {
    Publish {
        topic_handle: 7,
        correlation: OFFSET,
        expected_version: Some(0),
        producer: Some(("p1", 1)),
        floor: Floor::Durable,
        key: "ACME",
        payload: QUOTE,
    }
}

fn delivery() -> Delivery<'static> {
    Delivery {
        topic_handle: 7,
        sub_handle: 19,
        offset: OFFSET,
        version: OFFSET,
        dseq: 1,
        epoch: 3,
        change: Change::Upsert,
        key: "ACME",
        payload: QUOTE,
    }
}

#[test]
fn vectors_and_full_width_fields() {
    assert_eq!(
        golden_welcome_frame(),
        include_bytes!("../../../fixtures/binary/golden-welcome.bin")
    );
    assert_eq!(publish().encode(MAX).unwrap(), PUBLISH);
    assert_eq!(delivery().encode(MAX).unwrap(), DELIVERY);
    assert_eq!(decode_publish(PUBLISH, MAX).unwrap(), publish());
    assert_eq!(decode_delivery(DELIVERY, MAX).unwrap(), delivery());
    assert!(decode_publish(DELIVERY, MAX).is_err());
    assert!(decode_delivery(PUBLISH, MAX).is_err());
    for floor in [Floor::Applied, Floor::Written, Floor::Durable] {
        for expected_version in [None, Some(0), Some(u64::MAX)] {
            let delete = Publish {
                payload: b"",
                producer: None,
                expected_version,
                floor,
                ..publish()
            };
            assert_eq!(
                decode_publish(&delete.encode(MAX).unwrap(), MAX).unwrap(),
                delete
            );
        }
    }
    for change in [
        Change::Snapshot,
        Change::Upsert,
        Change::Delete,
        Change::FilterExit,
    ] {
        let removal = matches!(change, Change::Delete | Change::FilterExit);
        let row = Delivery {
            change,
            offset: u64::MAX,
            version: u64::MAX,
            payload: if removal { b"" } else { QUOTE },
            ..delivery()
        };
        assert_eq!(
            decode_delivery(&row.encode(MAX).unwrap(), MAX).unwrap(),
            row
        );
        assert!(Delivery {
            payload: if removal { QUOTE } else { b"" },
            ..row
        }
        .encode(MAX)
        .is_err());
    }
}

#[test]
fn stream_prefixes_and_exact_websocket_consumption() {
    for frame in [PUBLISH, DELIVERY, golden_welcome_frame().as_slice()] {
        for end in 0..frame.len() {
            let prefix = &frame[..end];
            assert!(matches!(
                decode_binary_frame(prefix),
                DecodeOutcome::Need(_)
            ));
            assert!(parse_borrowed(prefix).is_err());
            assert!(decode_publish(prefix, MAX).is_err());
            assert!(decode_delivery(prefix, MAX).is_err());
        }
        let pair = [frame, frame].concat();
        assert!(decode_publish(&pair, MAX).is_err());
        assert!(decode_delivery(&pair, MAX).is_err());
        let mut rest = pair.as_slice();
        for _ in 0..2 {
            let DecodeOutcome::Complete(first) = decode_binary_frame(rest) else {
                panic!()
            };
            let borrowed = parse_borrowed(rest).unwrap();
            assert_eq!(borrowed.payload, first.payload);
            assert_eq!(borrowed.total_len, frame.len());
            rest = &rest[borrowed.total_len..];
        }
        assert!(rest.is_empty());
    }
    for total in [0_u32, 39, 40, 41, 42, 43, 44] {
        let mut bytes = [0; 44];
        bytes[..4].copy_from_slice(&total.to_be_bytes());
        bytes[4] = 1;
        bytes[5] = 10;
        let frame = &bytes[..total as usize];
        assert_eq!(parse_borrowed(frame).is_ok(), total == 44);
        assert_eq!(
            matches!(decode_binary_frame(frame), DecodeOutcome::Complete(_)),
            total == 44
        );
        assert!(decode_publish(frame, MAX).is_err());
        assert!(decode_publish(&bytes, MAX).is_err());
    }
}

fn with_extra(extra: &[u8]) -> Vec<u8> {
    let mut f = PUBLISH.to_vec();
    let mut ext_len = u32::from_be_bytes(f[40..44].try_into().unwrap());
    f.splice(44..44, extra.iter().copied());
    ext_len += extra.len() as u32;
    let total = f.len() as u32;
    f[..4].copy_from_slice(&total.to_be_bytes());
    f[40..44].copy_from_slice(&ext_len.to_be_bytes());
    f
}

#[test]
fn validate_all_tlvs_and_profile_fields() {
    assert_eq!(
        decode_publish(&with_extra(&[0, 5, 0, 2, 6, 7]), MAX).unwrap(),
        publish()
    );
    assert_eq!(
        decode_publish(&with_extra(&[0x80, 0x51, 0, 0]), MAX),
        Err(BinaryError::DuplicateExtension)
    );
    for tlv in [&[0x80, 0x52, 0, 0][..], &[0, 1, 255, 255], &[0], &[0; 1024]] {
        assert!(decode_publish(&with_extra(tlv), MAX).is_err());
    }
    for index in [
        4, 5, 6, 7, 12, 16, 24, 40, 44, 45, 46, 47, 48, 49, 50, 51, 52, 54, 72, 76,
    ] {
        let mut bytes = PUBLISH.to_vec();
        bytes[index] = 255;
        assert!(decode_publish(&bytes, MAX).is_err(), "byte {index}");
    }
    for index in [4, 5, 6, 7, 24, 40, 44, 45, 46, 47, 48, 49, 50, 68] {
        let mut bytes = DELIVERY.to_vec();
        bytes[index] = 255;
        assert!(decode_delivery(&bytes, MAX).is_err(), "byte {index}");
    }
    for range in [8..12, 32..40, 64..72] {
        let mut bytes = PUBLISH.to_vec();
        bytes[range].fill(0);
        assert!(decode_publish(&bytes, MAX).is_err());
    }
}

#[test]
fn bounded_output_and_no_steady_state_allocations() {
    let mut out = vec![0x5a; 10];
    let cap = out.capacity();
    assert!(publish().encode_into(&mut out, PUBLISH.len() - 1).is_err());
    assert_eq!(out.capacity(), cap);
    assert_eq!(out, [0x5a; 10]);
    assert!(decode_publish(PUBLISH, PUBLISH.len() - 1).is_err());
    let body = vec![1; MAX - PUBLISH.len() + QUOTE.len()];
    let big = Publish {
        payload: &body,
        ..publish()
    };
    big.encode_into(&mut out, MAX).unwrap();
    assert_eq!(out.len(), MAX);
    assert_eq!(decode_publish(&out, MAX).unwrap(), big);
    let (_, stats) = measure_on_thread(|| {
        for _ in 0..10_000 {
            publish().encode_into(&mut out, MAX).unwrap();
            assert_eq!(decode_publish(&out, MAX).unwrap(), publish());
            delivery().encode_into(&mut out, MAX).unwrap();
            assert_eq!(decode_delivery(&out, MAX).unwrap(), delivery());
            assert!(decode_delivery(&out[..40], MAX).is_err());
        }
    });
    assert!(stats.is_zero(), "{stats:?}");
}

#[test]
fn bounded_stream_declines_reservation_before_body_and_ignores_later_frames() {
    use volts_protocol::decode_binary_frame_bounded;
    assert!(matches!(
        decode_binary_frame_bounded(&u32::MAX.to_be_bytes(), MAX),
        DecodeOutcome::Error(BinaryError::InvalidLength)
    ));
    let frames = [PUBLISH, DELIVERY].concat();
    for n in 0..PUBLISH.len() {
        assert!(matches!(
            decode_binary_frame_bounded(&frames[..n], PUBLISH.len()),
            DecodeOutcome::Need(_)
        ));
    }
    assert!(matches!(
        decode_binary_frame_bounded(&frames, PUBLISH.len()),
        DecodeOutcome::Complete(_)
    ));
    for bad in [
        &include_bytes!("../../../spec/sbe/v1/vectors/invalid-40.bin")[..],
        include_bytes!("../../../spec/sbe/v1/vectors/invalid-41.bin"),
        include_bytes!("../../../spec/sbe/v1/vectors/invalid-42.bin"),
        include_bytes!("../../../spec/sbe/v1/vectors/invalid-43.bin"),
        include_bytes!("../../../spec/sbe/v1/vectors/invalid-flags.bin"),
        include_bytes!("../../../spec/sbe/v1/vectors/invalid-overrun.bin"),
        include_bytes!("../../../spec/sbe/v1/vectors/invalid-required.bin"),
    ] {
        assert!(decode_publish(bad, MAX).is_err());
    }
}

#[test]
fn supplied_fixed_sbe_corpus_preserves_envelope_and_body_boundaries() {
    use volts_protocol::sbe_fixed as fixed;
    let source: serde_json::Value = serde_json::from_str(include_str!(
        "../../../spec/sbe/v1/provisional/vectors.json"
    ))
    .unwrap();
    let body = include_bytes!("../../../spec/sbe/v1/provisional/quote.sbe");
    let frames = source["vectors"].as_array().unwrap();
    assert_eq!(frames.len(), 28);
    for case in frames {
        let id = case["id"].as_str().unwrap();
        let hex = case["hex"].as_str().unwrap();
        let bytes: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
        assert_eq!(bytes.len(), case["bytes"].as_u64().unwrap() as usize);
        assert!(decode_publish(&bytes, MAX).is_err());
        assert!(decode_delivery(&bytes, MAX).is_err());
        for n in 0..bytes.len().min(44) {
            assert!(fixed::decode_publish(&bytes[..n], MAX).is_err());
            assert!(fixed::decode_delivery(&bytes[..n], MAX).is_err());
        }
        let publication = fixed::decode_publish(&bytes, MAX);
        let event = fixed::decode_delivery(&bytes, MAX);
        match id {
            "replace" | "delete" | "conditional-producer" | "skip-optional" => {
                let p = publication.unwrap();
                assert!(event.is_err());
                assert_eq!((p.topic_handle, p.correlation, p.key), (7, 42, "AAPL"));
                assert_eq!(p.payload, if id == "delete" { &[][..] } else { body });
                let strict = id == "conditional-producer";
                assert_eq!(
                    p.floor,
                    if strict {
                        Floor::Durable
                    } else {
                        Floor::Applied
                    }
                );
                assert_eq!(p.expected_version, strict.then_some(10));
                assert_eq!(p.producer, strict.then_some(("pub", 1)));
                let canonical = fixed::encode_publish(&p, MAX).unwrap();
                if id == "skip-optional" {
                    assert_eq!(
                        canonical,
                        include_bytes!("../../../spec/sbe/v1/provisional/publish.bin")
                    );
                } else {
                    assert_eq!(canonical, bytes);
                }
            }
            "upsert" | "snapshot" | "remove" => {
                assert!(publication.is_err());
                let d = event.unwrap();
                let row = d.row;
                assert_eq!((row.topic_handle, row.sub_handle, row.key), (7, 9, "AAPL"));
                assert_eq!(
                    (row.epoch, row.dseq, row.offset, row.version),
                    (1, 2, 11, 11)
                );
                assert_eq!((d.previous_version, d.ingest_ns), (10, OFFSET + 1));
                assert_eq!(
                    row.change,
                    match id {
                        "upsert" => Change::Upsert,
                        "snapshot" => Change::Snapshot,
                        _ => Change::Delete,
                    }
                );
                assert_eq!(row.payload, if id == "remove" { &[][..] } else { body });
                assert_eq!(
                    fixed::encode_delivery(&row, 10, OFFSET + 1, MAX).unwrap(),
                    bytes
                );
            }
            // The frame is structurally valid. These cases must reach the
            // bound descriptor for body or key rejection before admission.
            "bad-key" | "bad-schema" | "bad-version" | "bad-block" | "padding" | "short-body"
            | "reserved-price" | "reserved-time" => {
                let p = publication.unwrap();
                assert!(p.key != "AAPL" || p.payload != body);
                assert!(event.is_err());
            }
            _ => {
                assert!(case["expected"].as_str().unwrap().starts_with("reject"));
                assert!(publication.is_err() && event.is_err(), "case {id}");
            }
        }
    }
}

#[test]
fn fixed_sbe_requires_exact_counts_and_reuses_storage() {
    use volts_protocol::sbe_fixed as fixed;
    let p = include_bytes!("../../../spec/sbe/v1/provisional/publish.bin");
    let d = include_bytes!("../../../spec/sbe/v1/provisional/upsert.bin");
    for bytes in [&p[..], &d[..]] {
        for n in 0..bytes.len() {
            assert!(fixed::decode_publish(&bytes[..n], MAX).is_err());
            assert!(fixed::decode_delivery(&bytes[..n], MAX).is_err());
        }
    }
    assert!(fixed::decode_publish(PUBLISH, MAX).is_err());
    assert!(fixed::decode_delivery(DELIVERY, MAX).is_err());
    let publish = fixed::decode_publish(p, MAX).unwrap();
    let row = fixed::decode_delivery(d, MAX).unwrap().row;
    assert!(fixed::encode_delivery(&row, 11, 0, MAX).is_err());
    assert!(fixed::encode_delivery(
        &Delivery {
            epoch: u64::MAX,
            ..row
        },
        0,
        0,
        MAX
    )
    .is_err());
    assert!(fixed::encode_publish(
        &Publish {
            floor: Floor::Written,
            ..publish
        },
        MAX
    )
    .is_err());
    let large = "a".repeat(129);
    assert!(fixed::encode_publish(
        &Publish {
            producer: Some((&large, 1)),
            ..publish
        },
        MAX
    )
    .is_err());
    let exit = Delivery {
        change: Change::FilterExit,
        payload: &[],
        ..row
    };
    let removal = fixed::encode_delivery(&exit, 3, 42, MAX).unwrap();
    assert_eq!(fixed::decode_delivery(&removal, MAX).unwrap().row, exit);
    let optional = |n: usize| {
        let mut f = p.to_vec();
        f.splice(44..44, [0u8; 4].repeat(n));
        let total = f.len() as u32;
        f[..4].copy_from_slice(&total.to_be_bytes());
        f[40..44].copy_from_slice(&(14 + n as u32 * 4).to_be_bytes());
        f
    };
    assert_eq!(fixed::decode_publish(&optional(15), MAX).unwrap(), publish);
    assert!(fixed::decode_publish(&optional(16), MAX).is_err());
    let mut out = Vec::with_capacity(d.len());
    let (_, stats) = measure_on_thread(|| {
        for _ in 0..10_000 {
            fixed::encode_publish_into(&mut out, &publish, MAX).unwrap();
            assert_eq!(fixed::decode_publish(&out, MAX).unwrap(), publish);
            fixed::encode_delivery_into(&mut out, &row, 10, 0, MAX).unwrap();
            assert_eq!(fixed::decode_delivery(&out, MAX).unwrap().row, row);
        }
    });
    assert!(stats.is_zero(), "{stats:?}");
}

#[test]
fn native_controls_are_bounded_unambiguous_objects() {
    use volts_protocol::FrameError;
    let valid = r#"{"op":"ACK","epoch":18446744073709551615,"more":[false,null,-2,4.5,"{}"]}"#;
    let parsed = parse_control(valid, valid.len()).unwrap();
    assert_eq!(parsed["epoch"], u64::MAX);
    assert_eq!(
        parsed["more"],
        serde_json::json!([false, null, -2, 4.5, "{}"])
    );
    assert_eq!(
        parse_control(valid, valid.len() - 1),
        Err(FrameError::TooLarge)
    );
    for bad in [
        r#"{"op":"HELLO","op":"BIND"}"#,
        r#"{"op":"ACK","extra":[{"floor":"WRITTEN","fl\u006for":"DURABLE"}]}"#,
        r#"{"op":"BIND"}{}"#,
        r#"{"op":"ACK"} garbage"#,
    ] {
        assert_eq!(parse_control(bad, MAX), Err(FrameError::Json));
    }
    for bad in [r#"{"op":123}"#, "null", "[]"] {
        assert_eq!(parse_control(bad, MAX), Err(FrameError::MissingOp));
    }
    let nested = |n: usize| {
        format!(
            r#"{{"op":"ACK","data":{}0{}}}"#,
            "[".repeat(n),
            "]".repeat(n)
        )
    };
    let depth = DEFAULT_LIMITS.max_nesting;
    assert!(parse_control(&nested(depth - 1), MAX).is_ok());
    assert_eq!(
        parse_control(&nested(depth), MAX),
        Err(FrameError::TooLarge)
    );
    let big = format!("{valid}{}", " ".repeat(MAX));
    assert_eq!(parse_control(&big, usize::MAX), Err(FrameError::TooLarge));
}
