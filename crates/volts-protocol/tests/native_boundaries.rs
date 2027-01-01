//! Q16. Structural decoding is independent of the business schema.
use volts_protocol::{
    decode_binary_frame_bounded,
    native::{decode_publish, Floor, Publish},
    BinaryError, DecodeOutcome, DEFAULT_LIMITS,
};

fn example(payload: &[u8]) -> Publish<'_> {
    Publish {
        topic_handle: 2,
        correlation: u64::MAX,
        producer: Some(("αβ😀", (1 << 53) + 1)),
        expected_version: Some(u64::MAX),
        key: "Yen-円",
        floor: Floor::Applied,
        payload,
    }
}

#[test]
fn incomplete_utf8_and_coalesced_prefixes_keep_the_next_message_intact() {
    let publish = example(b"body");
    let encoded = publish.encode(1024).unwrap();
    for split in 0..encoded.len() {
        let tail = &encoded[..split];
        assert!(matches!(
            decode_binary_frame_bounded(tail, 1024),
            DecodeOutcome::Need(_)
        ));
        assert!(decode_publish(tail, 1024).is_err());
        let joined = [&encoded[..], tail].concat();
        let DecodeOutcome::Complete(first) = decode_binary_frame_bounded(&joined, 1024) else {
            panic!("first message lost at {split}")
        };
        let (one, remainder) = joined.split_at(first.header.total_len as usize);
        assert_eq!(decode_publish(one, 1024).unwrap(), publish);
        assert_eq!(remainder, tail);
        if split > 0 {
            assert!(decode_publish(&joined, 1024).is_err());
        }
    }
}

#[test]
fn owned_and_native_borrowed_decoders_agree_at_the_transport_cap() {
    let cap = DEFAULT_LIMITS.max_frame_bytes;
    let header = example(&[0]).encode(cap).unwrap().len() - 1;
    for size in [cap - 1, cap, cap + 1] {
        let body = vec![17; size - header];
        let publish = example(&body);
        let encoded = publish.encode(cap + 1).unwrap();
        assert_eq!(encoded.len(), size);
        let owned = decode_binary_frame_bounded(&encoded, cap);
        let borrowed = decode_publish(&encoded, cap);
        if size > cap {
            assert!(matches!(
                owned,
                DecodeOutcome::Error(BinaryError::InvalidLength)
            ));
            assert!(borrowed.is_err());
            assert!(publish.encode(cap).is_err());
        } else {
            let DecodeOutcome::Complete(frame) = owned else {
                panic!("failed at {size}")
            };
            let view = borrowed.unwrap();
            assert_eq!(view, publish);
            assert_eq!(frame.payload, view.payload);
        }
    }
}
