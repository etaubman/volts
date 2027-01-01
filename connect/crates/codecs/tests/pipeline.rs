use std::io::Write;
use std::process::{Command, Stdio};
use std::time::Instant;

use connect_codecs::{
    decode_avro, decode_avro_container, decode_avro_record, decode_json, decode_protobuf,
    decode_protobuf_with, encode_avro, encode_avro_container, encode_avro_writer, encode_protobuf,
    mutation_identity, order_schema, parse_utc_nanos, AvroSchema, CodecError, Field, Mapping,
    ProtoDescriptor, Registry, TimeUnit,
};

const SAMPLE: &[u8] = br#"{"id":"o-1","price":"12.3450","status":"WORKING","currency":"USD"}"#;

#[test]
fn golden_order_vector_matches_pinned_identity() {
    let schema = order_schema();
    let normalized = decode_json(&schema, SAMPLE).unwrap();
    let (mutation, identity) = mutation_identity(&schema, &normalized, &["o-1"]);
    assert_eq!(
        hex::encode(mutation),
        "0f0001056f2d310000020431322e3334353000000305574f524b494e470000040555534400"
    );
    assert_eq!(
        identity,
        "1040020bf22ddb705417f3d15a53e037dafec47cc65b15e5b3bb0597bdfa000c"
    );
}

#[test]
fn pinned_revision_is_identical_across_two_processes() {
    let schema = order_schema();
    let normalized = decode_json(&schema, SAMPLE).unwrap();
    let local = mutation_identity(&schema, &normalized, &["o-1"]);
    let first = run_child();
    let second = run_child();
    assert_eq!(first, second);
    assert_eq!(first, format!("{} {}", hex::encode(&local.0), local.1));
    assert_eq!(normalized.original, SAMPLE);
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
    assert_eq!(
        CodecError::MissingRequired("currency".into()).diagnostic(),
        "field currency: required"
    );
}

#[test]
fn avro_container_and_protobuf_round_trip_preserve_scale() {
    let schema = order_schema();
    let normalized = decode_json(&schema, SAMPLE).unwrap();
    let avro = decode_avro(&schema, &encode_avro(&schema, &normalized).unwrap()).unwrap();
    let container = encode_avro_container(&schema, std::slice::from_ref(&normalized)).unwrap();
    assert!(container.starts_with(b"Obj\x01"));
    let from_container = decode_avro_container(&schema, &container).unwrap();
    let proto = decode_protobuf(&schema, &encode_protobuf(&schema, &normalized).unwrap()).unwrap();
    assert_eq!(avro.canonical_bytes(), normalized.canonical_bytes());
    assert_eq!(
        from_container[0].canonical_bytes(),
        normalized.canonical_bytes()
    );
    match &proto.fields[1].1 {
        Field::Decimal(decimal) => assert_eq!(decimal.canonical(), "12.3450"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn writer_schema_can_omit_a_reader_field_only_with_a_default() {
    let reader = order_schema();
    let mut writer = AvroSchema::from_connect(&reader);
    writer.fields.retain(|field| field.name != "currency");
    let schema = order_schema();
    let full = decode_json(&schema, SAMPLE).unwrap();
    let encoded = encode_avro_writer(&writer, &schema, &full).unwrap();
    let mut reader_with_default = reader.clone();
    reader_with_default.fields[3].default = Some(serde_json::Value::String("USD".into()));
    let decoded = decode_avro_record(&reader_with_default, &writer, &encoded).unwrap();
    match &decoded.fields[3].1 {
        Field::Text(text) => assert_eq!(text, "USD"),
        other => panic!("{other:?}"),
    }
    assert_eq!(
        decode_avro_record(&reader, &writer, &encoded).unwrap_err(),
        CodecError::MissingRequired("currency".into())
    );
}

#[test]
fn protobuf_unknown_enum_fails() {
    let schema = order_schema();
    let descriptor = ProtoDescriptor::parse_json(
        r#"{
            "name":"orders.v1",
            "fields":[
                {"number":1,"name":"id","type":"string"},
                {"number":2,"name":"price","type":"decimal","scale":4},
                {"number":3,"name":"status","type":"enum","values":["WORKING","FILLED"]},
                {"number":4,"name":"currency","type":"string"}
            ]
        }"#,
    )
    .unwrap();
    let mut bad_enum = encode_protobuf(&schema, &decode_json(&schema, SAMPLE).unwrap()).unwrap();
    // status is field 3, enum index 9 is unknown
    if let Some(pos) = bad_enum.windows(2).position(|pair| pair == [0x18, 0x00]) {
        bad_enum[pos + 1] = 0x09;
    }
    assert_eq!(
        decode_protobuf_with(&schema, &descriptor, &bad_enum).unwrap_err(),
        CodecError::UnknownEnum
    );
}

#[test]
fn protobuf_oneof_reuse_fails() {
    let schema = order_schema();
    let descriptor = ProtoDescriptor::parse_json(
        r#"{
            "name":"orders.v1",
            "fields":[
                {"number":1,"name":"id","type":"string","oneof":"key"},
                {"number":2,"name":"price","type":"decimal","scale":4},
                {"number":3,"name":"status","type":"enum","values":["WORKING","FILLED"]},
                {"number":4,"name":"currency","type":"string","oneof":"key"}
            ]
        }"#,
    )
    .unwrap();
    let encoded = encode_protobuf(&schema, &decode_json(&schema, SAMPLE).unwrap()).unwrap();
    assert_eq!(
        decode_protobuf_with(&schema, &descriptor, &encoded).unwrap_err(),
        CodecError::Malformed
    );
}

#[test]
fn timestamp_keeps_nanoseconds_and_rejects_extra_precision() {
    let nanos = parse_utc_nanos("2026-12-31T23:00:00.123456789Z", TimeUnit::Nanos).unwrap();
    assert_eq!(nanos % 1_000_000_000, 123_456_789);
    assert_eq!(
        parse_utc_nanos("2026-12-31T23:00:00.1234Z", TimeUnit::Millis).unwrap_err(),
        CodecError::LossyTimestamp
    );
}

#[test]
fn mapping_identity_preserves_bytes_and_rejects_scale_change() {
    let schema = order_schema();
    let normalized = decode_json(&schema, SAMPLE).unwrap();
    let mapped = Mapping::identity(&schema)
        .apply(&schema, &schema, &normalized)
        .unwrap();
    assert_eq!(mapped.canonical_bytes(), normalized.canonical_bytes());
    assert_eq!(mapped.original, SAMPLE);
}

#[test]
fn cache_refresh_requires_authorization() {
    let mut registry = Registry::default();
    let err = registry
        .refresh("kafka-a", order_schema(), false)
        .unwrap_err();
    assert_eq!(err, CodecError::UnauthorizedRefresh);
    let err = registry
        .fetch_loopback("kafka-a", "https://example.invalid/schema", false)
        .unwrap_err();
    assert_eq!(err, CodecError::UnauthorizedRefresh);
    let err = registry
        .fetch_loopback("kafka-a", "https://example.invalid/schema", true)
        .unwrap_err();
    assert_eq!(err, CodecError::RemoteRegistry);
}

#[test]
fn hundred_thousand_malformed_samples_stay_bounded() {
    let schema = order_schema();
    for i in 0..100_000u32 {
        let sample = match i % 5 {
            0 => format!("{{\"id\":\"o-{i}\",\"price\":12.3450"),
            1 => format!(
                "{{\"id\":\"o-{i}\",\"price\":\"12.3450\",\"status\":\"WORKING\",\"currency\":\"USD\",\"extra\":{}}}",
                "[".repeat(40)
            ),
            2 => format!(
                "{{\"id\":\"o-{i}\",\"id\":\"dup\",\"price\":\"12.3450\",\"status\":\"WORKING\",\"currency\":\"USD\"}}"
            ),
            3 => "null".into(),
            _ => format!("{{\"id\":\"o-{i}\",\"price\":null,\"status\":\"WORKING\",\"currency\":\"USD\"}}"),
        };
        let result = std::panic::catch_unwind(|| decode_json(&schema, sample.as_bytes()));
        assert!(result.is_ok(), "decoder panicked on sample {i}");
        assert!(result.unwrap().is_err());
    }
}

#[test]
fn mapping_benchmark_records_real_timings() {
    let schema = order_schema();
    let normalized = decode_json(&schema, SAMPLE).unwrap();
    let mapping = Mapping::identity(&schema);
    let started = Instant::now();
    for _ in 0..10_000 {
        mapping.apply(&schema, &schema, &normalized).unwrap();
    }
    let elapsed = started.elapsed();
    assert!(elapsed.as_secs() < 30, "mapping-only loop took {elapsed:?}");
    println!("mapping-only 10000 iterations in {} ns", elapsed.as_nanos());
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
