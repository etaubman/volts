use std::io::Write;
use std::process::{Command, Stdio};

use connect_codecs::{
    decode_avro, decode_json, decode_protobuf, encode_avro, encode_protobuf, mutation_identity,
    order_schema, CodecError, Field, Registry,
};

const SAMPLE: &[u8] = br#"{"id":"o-1","price":"12.3450","status":"WORKING","currency":"USD"}"#;

#[test]
fn pinned_revision_is_identical_across_two_processes() {
    let schema = order_schema();
    let normalized = decode_json(&schema, SAMPLE).unwrap();
    let local = mutation_identity(&schema, &normalized, &["o-1"]);
    let first = run_child();
    let second = run_child();
    assert_eq!(first, second);
    assert_eq!(first, format!("{} {}", hex::encode(&local.0), local.1));
}

#[test]
fn unknown_schema_blocks_only_the_affected_lane() {
    let mut registry = Registry::default();
    let schema = order_schema();
    registry.insert("kafka-a", schema.clone());
    let ok = registry
        .decode_lane("lane-a", "kafka-a", &schema.hash, SAMPLE)
        .unwrap();
    assert_eq!(ok.fields.len(), 4);
    let err = registry
        .decode_lane("lane-b", "kafka-b", "missing", SAMPLE)
        .unwrap_err();
    assert_eq!(err, CodecError::LaneBlocked("lane-b".into()));
    registry
        .decode_lane("lane-a", "kafka-a", &schema.hash, SAMPLE)
        .unwrap();
}

#[test]
fn lossy_decimal_null_delete_and_missing_currency_fail() {
    let schema = order_schema();
    assert_eq!(
        decode_json(
            &schema,
            br#"{"id":"o-1","price":"12.345","status":"WORKING","currency":"USD"}"#
        )
        .unwrap_err(),
        CodecError::LossyDecimal
    );
    assert_eq!(
        decode_json(
            &schema,
            br#"{"id":"o-1","price":"12.3450","status":"WORKING","currency":"USD","delete":null}"#
        )
        .unwrap_err(),
        CodecError::NullNotDelete
    );
    assert_eq!(
        decode_json(
            &schema,
            br#"{"id":"o-1","price":"12.3450","status":"WORKING"}"#
        )
        .unwrap_err(),
        CodecError::MissingRequired("currency".into())
    );
}

#[test]
fn avro_and_protobuf_round_trip_preserve_scale() {
    let schema = order_schema();
    let normalized = decode_json(&schema, SAMPLE).unwrap();
    let avro = decode_avro(&schema, &encode_avro(&normalized)).unwrap();
    let proto = decode_protobuf(&schema, &encode_protobuf(&normalized)).unwrap();
    assert_eq!(avro.canonical_bytes(), normalized.canonical_bytes());
    match &proto.fields[1].1 {
        Field::Decimal(decimal) => assert_eq!(decimal.canonical(), "12.3450"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn cache_refresh_requires_authorization() {
    let mut registry = Registry::default();
    let err = registry
        .refresh("kafka-a", order_schema(), false)
        .unwrap_err();
    assert_eq!(err, CodecError::UnauthorizedRefresh);
}

#[test]
fn hundred_thousand_malformed_samples_stay_bounded() {
    let schema = order_schema();
    for i in 0..100_000u32 {
        let sample = match i % 5 {
            0 => format!("{{\"id\":\"o-{i}\",\"price\":12.3450"),
            1 => format!("{{\"id\":\"o-{i}\",\"price\":\"12.3450\",\"status\":\"WORKING\",\"currency\":\"USD\",\"extra\":{}}}", "[".repeat(40)),
            2 => format!("{{\"id\":\"o-{i}\",\"id\":\"dup\",\"price\":\"12.3450\",\"status\":\"WORKING\",\"currency\":\"USD\"}}"),
            3 => "null".into(),
            _ => format!("{{\"id\":\"o-{i}\",\"price\":null,\"status\":\"WORKING\",\"currency\":\"USD\"}}"),
        };
        let result = std::panic::catch_unwind(|| decode_json(&schema, sample.as_bytes()));
        assert!(result.is_ok(), "decoder panicked on sample {i}");
        assert!(result.unwrap().is_err());
    }
}

fn run_child() -> String {
    let mut child = Command::new(env!("CARGO_BIN_EXE_connect-codec"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.as_mut().unwrap().write_all(SAMPLE).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}
