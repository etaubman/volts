//! Differential tests: broker ingress fast path vs `volts_protocol::decode_message`.

use volts_protocol::{
    decode_message, parse_command_owned, Command, Decoded, FrameError, ProtocolLimits,
};

fn broker_decode(text: &str) -> Result<Decoded, FrameError> {
    let limits = ProtocolLimits::default();
    // Re-use the production entry through the same limits path as sessions.
    volts_broker::decode_inbound_message(&limits, text)
}

fn reference_decode(limits: &ProtocolLimits, text: &str) -> Result<Decoded, FrameError> {
    decode_message(limits, text)
}

fn assert_same(a: &Result<Decoded, FrameError>, b: &Result<Decoded, FrameError>, ctx: &str) {
    match (a, b) {
        (Ok(Decoded::Publish(x)), Ok(Decoded::Publish(y))) => {
            assert_eq!(x.as_ref(), y.as_ref(), "{ctx}")
        }
        (Ok(Decoded::Value(x)), Ok(Decoded::Value(y))) => assert_eq!(x, y, "{ctx}"),
        (Err(e1), Err(e2)) => assert_eq!(e1, e2, "{ctx}"),
        _ => panic!("parity mismatch for {ctx}: {a:?} vs {b:?}"),
    }
}

fn command_from(decoded: &Result<Decoded, FrameError>) -> Result<Command, FrameError> {
    match decoded {
        Ok(Decoded::Publish(p)) => {
            let expiration = p.expiration.clone().filter(|v| !v.is_null());
            parse_command_owned(serde_json::json!({
                "op": "PUBLISH",
                "rid": p.rid,
                "topic": p.topic,
                "key": p.key,
                "data": p.data,
                "delete": p.delete,
                "expectedVersion": p.expected_version,
                "producerId": p.producer_id,
                "producerSeq": p.producer_seq,
                "expiration": expiration,
            }))
        }
        Ok(Decoded::Value(v)) => parse_command_owned(v.clone()),
        Err(e) => Err(match e {
            FrameError::Utf8 => FrameError::Utf8,
            FrameError::Json => FrameError::Json,
            FrameError::TooLarge => FrameError::TooLarge,
            FrameError::MissingOp => FrameError::MissingOp,
            FrameError::UnsupportedOp => FrameError::UnsupportedOp,
        }),
    }
}

#[test]
fn publish_shapes_match_reference_decoder() {
    let limits = ProtocolLimits::default();
    let pad = |n: usize| "a".repeat(n);
    let mut corpus = vec![
        r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k"}"#.to_string(),
        format!(
            r#"{{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":"{}"}}"#,
            pad(125)
        ),
        format!(
            r#"{{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":"{}"}}"#,
            pad(4096)
        ),
        r#"{"op":"PUBLISH","rid":"","topic":"t","key":"k"}"#.into(),
        r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","delete":false}"#.into(),
        r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","receipt":"dur"}"#.into(),
        r#"{"key":"k","topic":"t","rid":"r","op":"PUBLISH"}"#.into(),
        r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":null}"#.into(),
        r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","expiration":1.5}"#.into(),
        r#"{"op":"BATCH","rid":"b","entries":[{"op":"PUBLISH","rid":"r","topic":"t","key":"k"}]}"#
            .into(),
    ];
    for n in [126, 127, 65535, 65536] {
        corpus.push(format!(
            r#"{{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":"{}"}}"#,
            pad(n)
        ));
    }
    for text in &corpus {
        let a = broker_decode(text);
        let b = reference_decode(&limits, text);
        assert_same(&a, &b, text);
        let ca = command_from(&a);
        let cb = command_from(&b);
        assert_eq!(ca.as_ref().map(|_| ()), cb.as_ref().map(|_| ()), "{text}");
        if let (Ok(a), Ok(b)) = (ca, cb) {
            assert_eq!(
                serde_json::to_value(a).unwrap(),
                serde_json::to_value(b).unwrap()
            );
        }
    }
}

#[test]
fn malformed_and_unicode_edges_match_reference() {
    let limits = ProtocolLimits::default();
    let edges = [
        r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":{"nested":1}}"#,
        r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","data":"\u2764"}"#,
        r#"{"op":"PUBLISH","rid":"a\"b","topic":"t","key":"k"}"#,
        r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","producerSeq":"not-a-number"}"#,
        r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k","unexpected":{}}"#,
        r#"{"op":"PUBLISH","rid":"r","topic":"t","key":"k"#,
        r#"{"notop":true}"#,
    ];
    for text in edges {
        assert_same(&broker_decode(text), &reference_decode(&limits, text), text);
    }
}
