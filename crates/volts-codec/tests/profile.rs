use prost::Message;
use serde_json::{json, Value};
use std::{hint::black_box, sync::Arc};
use volts_codec::{
    Codec::{self, Json, Protobuf, Sbe},
    Error, Layout, Registry, Scalar,
};
use volts_instrument::{measure_on_thread, MeasuredThreadAllocator};
use volts_schema::manifest::Compiled;

#[global_allocator]
static HEAP: MeasuredThreadAllocator = MeasuredThreadAllocator;

const MANIFEST: &[u8] = include_bytes!("../../../spec/sbe/v1/quote.yaml");
const SIDECAR: &[u8] = include_bytes!("../../../spec/sbe/v1/quote.layout.json");
const JSON: &[u8] = include_bytes!("../../../spec/sbe/v1/quote.json");
const SBE: &[u8] = include_bytes!("../../../spec/sbe/v1/quote.sbe");
const PROTO: &[u8] = include_bytes!("../../../spec/sbe/v1/quote.pb");

fn layout() -> Layout {
    Layout::compile(Arc::new(Compiled::parse(MANIFEST).unwrap()), SIDECAR).unwrap()
}

#[test]
fn stable_profile_and_independent_reference_vectors() {
    let d = layout();
    assert_eq!(
        d.fingerprint(),
        "e02f84bc83c5a7d47e3e7fb73419cdf566cea2d5b54c9d750bd1b797def2ffc8"
    );
    let durable = Layout::compile(
        Arc::new(
            Compiled::parse(include_bytes!("../../../spec/sbe/v1/quote-durable.yaml")).unwrap(),
        ),
        include_bytes!("../../../spec/sbe/v1/quote-durable.layout.json"),
    )
    .unwrap();
    assert_eq!(
        durable.fingerprint(),
        "fb8ca7f83dd3c1358c75490fa11cfd94369910091c24ebe8d511aa2d87c6af6d"
    );
    assert_eq!(durable.proto().unwrap(), d.proto().unwrap());
    let document: Value = serde_json::from_slice(JSON).unwrap();
    for (codec, bytes) in [(Sbe, SBE), (Protobuf, PROTO)] {
        let v = d.decode(codec, bytes).unwrap();
        assert_eq!(v.key(), "ACME");
        assert_eq!(v.get("price"), Some(Scalar::Decimal(1234500, 4)));
        assert_eq!(v.get("size"), Some(Scalar::Uint(9_007_199_254_740_993)));
        assert_eq!(
            v.get("eventTime"),
            Some(Scalar::Int(1_710_000_000_123_456_789))
        );
        assert_eq!(v.get("status"), Some(Scalar::Text("OPEN")));
        assert_eq!(v.get("unknown"), None);
        assert_eq!(v.at(usize::MAX), None);
        assert_eq!(v.to_json(), document);
        assert_eq!(
            v.to_json_selected(&["symbol".into(), "price".into()].into()),
            json!({"symbol":"ACME","price":"123.4500"})
        );
        for (target, expected) in [(Sbe, SBE), (Protobuf, PROTO)] {
            assert_eq!(v.encode(target).unwrap(), expected);
            assert_eq!(d.from_json(target, "ACME", &document).unwrap(), expected);
            let mut out = [0xcc; 64];
            let n = v.encode_into(target, &mut out).unwrap();
            assert_eq!(&out[..n], expected);
            assert!(out[n..].iter().all(|&byte| byte == 0xcc));
            let mut short = vec![0xcc; expected.len() - 1];
            assert!(matches!(
                v.encode_into(target, &mut short),
                Err(Error::Capacity)
            ));
            assert!(matches!(
                d.from_json_into(target, "ACME", &document, &mut short),
                Err(Error::Capacity)
            ));
            assert!(short.iter().all(|&byte| byte == 0xcc));
        }
    }
}

// Independent wire implementation, deliberately not a dependency of the broker.
#[derive(Clone, PartialEq, Message)]
struct Quote {
    #[prost(string, required, tag = "1")]
    symbol: String,
    #[prost(sfixed64, required, tag = "2")]
    price: i64,
    #[prost(fixed64, required, tag = "3")]
    size: u64,
    #[prost(sfixed64, required, tag = "4")]
    event_time: i64,
    #[prost(enumeration = "Status", required, tag = "5")]
    status: i32,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
enum Status {
    Open = 1,
    Filled = 2,
    Canceled = 3,
    Rejected = 4,
}

#[test]
fn protobuf_is_independent_of_sbe_and_preserves_full_ranges() {
    let mut sidecar: Value = serde_json::from_slice(SIDECAR).unwrap();
    sidecar["codecs"] = json!(["protobuf"]);
    let d = Layout::compile(
        Arc::new(Compiled::parse(MANIFEST).unwrap()),
        sidecar.to_string().as_bytes(),
    )
    .unwrap();
    assert_eq!(d.canonical(), Protobuf);
    assert!(matches!(d.decode(Sbe, SBE), Err(Error::Reader)));
    assert!(matches!(
        d.decode(Protobuf, PROTO).unwrap().encode(Sbe),
        Err(Error::Reader)
    ));
    let mut q = Quote::decode(PROTO).unwrap();
    assert_eq!(q.encode_to_vec(), PROTO);
    q.price = -999_999_999_999_999_999;
    q.size = u64::MAX;
    q.event_time = i64::MIN;
    q.status = Status::Rejected as i32;
    let expected = json!({"symbol":"ACME","price":"-99999999999999.9999","size":u64::MAX.to_string(),"eventTime":i64::MIN.to_string(),"status":"REJECTED"});
    let bytes = d.from_json(Protobuf, "ACME", &expected).unwrap();
    assert_eq!(Quote::decode(bytes.as_slice()).unwrap(), q);
    assert_eq!(d.decode(Protobuf, &bytes).unwrap().to_json(), expected);
    for (key, price, status) in [
        ("", 0, 1),
        ("ACME", i64::MAX, 1),
        ("ACME", 0, 5),
        ("A\0", 0, 1),
        ("LONGSYMBOLTOOWIDE", 0, 1),
    ] {
        let invalid = Quote {
            symbol: key.to_owned(),
            price,
            status,
            ..q.clone()
        }
        .encode_to_vec();
        assert!(d.decode(Protobuf, &invalid).is_err());
    }
    let mut unknown_field = PROTO.to_vec();
    unknown_field.extend([0x30, 0]);
    let mut duplicate = PROTO.to_vec();
    duplicate.extend([0x28, 1]);
    let mut overlong = PROTO.to_vec();
    overlong.splice(1..2, [0x84, 0]);
    let mut wrong_wire = PROTO.to_vec();
    wrong_wire[0] = 0x08;
    let mut overlong_tag = PROTO.to_vec();
    overlong_tag.splice(..1, [0x8a, 0]);
    for invalid in [unknown_field, duplicate, overlong, wrong_wire, overlong_tag] {
        assert!(d.decode(Protobuf, &invalid).is_err());
    }
}

#[test]
fn malformed_prefixes_trailers_and_noncanonical_sbe_fail_before_key_access() {
    let d = layout();
    for (codec, bytes) in [(Sbe, SBE), (Protobuf, PROTO)] {
        for n in 0..bytes.len() {
            assert!(d.decode(codec, &bytes[..n]).is_err(), "prefix {n} accepted");
        }
        assert!(d.decode(codec, &[bytes, &[0][..]].concat()).is_err());
        assert!(d.decode(codec, &vec![0xff; 65536]).is_err());
    }
    for offset in [0, 2, 4, 6, 8, 17, 23, 48] {
        let mut bad = SBE.to_vec();
        bad[offset] = 0xff;
        assert!(
            d.decode(Sbe, &bad).is_err(),
            "invalid byte {offset} accepted"
        );
    }
    let mut bad = SBE.to_vec();
    bad[24..32].copy_from_slice(&i64::MIN.to_le_bytes());
    assert!(d.decode(Sbe, &bad).is_err());
    bad.copy_from_slice(SBE);
    bad[8..24].fill(0);
    assert!(d.decode(Sbe, &bad).is_err());
    assert!(d.decode(Json, JSON).is_err());
}

#[test]
fn exact_literals_match_the_manifest_and_preserve_filter_order() {
    let d = layout();
    let mut data: Value = serde_json::from_slice(JSON).unwrap();
    let field = d.field("price").unwrap();
    let mut last = None;
    for price in [
        "-99999999999999.9999",
        "-1.0101",
        "-0.0001",
        "0.0000",
        "0.0001",
        "9.0000",
        "10.0000",
        "99999999999999.9999",
    ] {
        data["price"] = json!(price);
        let literal = d.literal(field, &data["price"]).unwrap();
        assert_eq!(literal.to_json(), Some(json!(price)));
        if let Some(Scalar::Decimal(n, scale)) = last {
            assert!(literal > Scalar::Decimal(n, scale));
        }
        let Scalar::Decimal(n, scale) = literal else {
            panic!("decimal expected")
        };
        last = Some(Scalar::Decimal(n, scale));
        for codec in [Sbe, Protobuf] {
            let bytes = d.from_json(codec, "ACME", &data).unwrap();
            let v = d.decode(codec, &bytes).unwrap();
            assert_eq!(v.at(field).unwrap(), literal);
            assert_eq!(v.to_json(), data);
        }
    }
    assert_eq!(Scalar::Null.to_json(), Some(Value::Null));
    assert_eq!(Scalar::Missing.to_json(), None);
    assert_ne!(Scalar::Text(""), Scalar::Null);
    for (name, wrong) in [
        ("price", json!("1.0")),
        ("price", json!("-0.0000")),
        ("price", json!("+1.0000")),
        ("price", json!("1e2")),
        ("eventTime", json!("9223372036854775808")),
        ("size", json!(1)),
        ("size", json!("18446744073709551616")),
        ("status", Value::Null),
        ("status", json!("unknown")),
        ("symbol", json!("Ñ")),
        ("symbol", json!("A\0")),
    ] {
        let mut bad = data.clone();
        bad[name] = wrong;
        for codec in [Sbe, Protobuf] {
            assert!(d.from_json(codec, "ACME", &bad).is_err());
        }
    }
    assert!(d.from_json(Sbe, "XXX", &data).is_err());
    let old = d.decode(Sbe, SBE).unwrap();
    let retry = d.decode(Protobuf, PROTO).unwrap();
    retry.check_previous(old).unwrap();
    data["symbol"] = json!("B");
    let other = d.from_json(Sbe, "B", &data).unwrap();
    assert!(matches!(
        d.decode(Sbe, &other).unwrap().check_previous(old),
        Err(Error::Immutable)
    ));
}

#[test]
fn compiler_normalizes_order_and_rejects_ambiguous_or_unsupported_mappings() {
    let d = layout();
    let schema = Arc::new(Compiled::parse(MANIFEST).unwrap());
    let sidecar: Value = serde_json::from_slice(SIDECAR).unwrap();
    let compile = |raw: &Value| Layout::compile(schema.clone(), raw.to_string().as_bytes());
    let mut reordered = sidecar.clone();
    reordered["fields"][4]["codes"]
        .as_array_mut()
        .unwrap()
        .reverse();
    reordered["fields"].as_array_mut().unwrap().reverse();
    assert_eq!(compile(&reordered).unwrap().report(), d.report());
    for (pointer, bad) in [
        ("/schemaId", json!(0)),
        ("/profileVersion", json!(2)),
        ("/generation", json!(0)),
        ("/topic", json!("other")),
        ("/manifestHash", json!("wrong")),
        ("/message", json!("Quote<")),
        ("/byteOrder", json!("bigEndian")),
        ("/blockLength", json!(42)),
        ("/codecs", json!([])),
        ("/codecs", json!(["sbe", "sbe"])),
        ("/codecs", json!(["unknown"])),
        ("/fields/0/width", json!(15)),
        ("/fields/1/scale", json!(3)),
        ("/fields/1/id", json!(1)),
        ("/fields/1/name", json!("symbol")),
        ("/fields/2/offset", json!(16)),
        ("/fields/4/codes/1/code", json!(1)),
        ("/fields/4/codes/0/label", json!("UNKNOWN")),
    ] {
        let mut raw = sidecar.clone();
        *raw.pointer_mut(pointer).unwrap() = bad;
        assert!(compile(&raw).is_err(), "{pointer}");
    }
    let mut unknown = sidecar.clone();
    unknown["plugin"] = json!("unused");
    assert!(compile(&unknown).is_err());
    let orders = Arc::new(
        Compiled::parse(include_bytes!("../../../examples/manifests/orders.yaml")).unwrap(),
    );
    let mut alternate = sidecar.clone();
    alternate["topic"] = json!("desk.orders");
    alternate["manifestHash"] = json!(orders.hash());
    alternate["fields"]
        .as_array_mut()
        .unwrap()
        .push(json!({"id":6,"name":"eventTime","offset":41,"width":8}));
    let err = Layout::compile(orders, alternate.to_string().as_bytes())
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("fields.eventTime")
            && err.contains("fields.limitPrice")
            && err.contains("presence"),
        "{err}"
    );
}

#[test]
fn bindings_require_an_exact_active_identity_and_a_reader() {
    assert_eq!(Codec::default(), Json);
    assert!(Registry::default().is_empty());
    let d = Arc::new(layout());
    let registry = Registry::new([d.clone()]).unwrap();
    assert!(Registry::new([d.clone(), d.clone()]).is_err());
    let mut binding = d.binding(Sbe).unwrap();
    assert!(Arc::ptr_eq(registry.resolve(&binding).unwrap(), &d));
    binding.generation += 1;
    assert!(registry.resolve(&binding).is_err());
    binding.generation -= 1;
    binding.fingerprint.clear();
    assert!(registry.resolve(&binding).is_err());
    let mut changed: Value = serde_json::from_slice(SIDECAR).unwrap();
    changed["fields"][4]["codes"][0]["code"] = json!(10);
    let changed = Arc::new(
        Layout::compile(
            Arc::new(Compiled::parse(MANIFEST).unwrap()),
            changed.to_string().as_bytes(),
        )
        .unwrap(),
    );
    assert_ne!(d.fingerprint(), changed.fingerprint());
    assert!(registry.resolve(&changed.binding(Sbe).unwrap()).is_err());
    assert!(Registry::new([d, changed]).is_err());
}

#[test]
fn one_million_bound_reads_and_complete_validation_have_no_heap_traffic() {
    let d = layout();
    let field = d.field("price").unwrap();
    for (codec, body) in [(Sbe, SBE), (Protobuf, PROTO)] {
        let (view, validation) = measure_on_thread(|| d.decode(codec, black_box(body)).unwrap());
        assert!(validation.is_zero());
        let (_, reads) = measure_on_thread(|| {
            for _ in 0..1_000_000 {
                black_box(view.at(black_box(field)));
            }
        });
        assert!(reads.is_zero());
        let (owned, copy) = measure_on_thread(|| black_box(view.shared_bytes()));
        assert_eq!(&*owned, body);
        assert_eq!(copy.allocations, 1, "independent positive control");
        eprintln!(
            "{codec:?}: validation={validation:?} 1000000_reads={reads:?} shared_copy={copy:?}"
        );
    }
}

#[test]
fn source_generation_matches_the_frozen_language_schemas() {
    let d = layout();
    assert_eq!(
        d.sbe_xml().unwrap(),
        include_str!("../../../spec/sbe/v1/quote.xml")
    );
    assert_eq!(
        d.proto().unwrap(),
        include_str!("../../../spec/sbe/v1/quote.proto")
    );
}

#[test]
fn bounded_text_boolean_and_multi_byte_tags_retain_presence_and_domain() {
    let schema = Arc::new(
        Compiled::parse(
            br#"
manifestVersion: 1
topic: ticks
schemaId: feed.tick
schemaVersion: 1.0.0
mode: memory
key: name
fields:
  name: {type: string, required: true, immutable: true, maxLength: 4}
  note: {type: string, required: true, immutable: true, maxLength: 128}
  active: {type: boolean, required: true}
  delta: {type: int64, required: true, wire: decimal-string}
"#,
        )
        .unwrap(),
    );
    let sidecar = json!({"profileVersion":1,"topic":"ticks","generation":1,"manifestHash":schema.hash(),
        "schemaId":33,"templateId":5,"layoutVersion":2,"message":"Tick","byteOrder":"littleEndian",
        "blockLength":141,"codecs":["protobuf","sbe"],"fields":[
           {"name":"name","id":1,"offset":0,"width":4},
           {"name":"note","id":16,"offset":4,"width":128},
           {"name":"active","id":8192,"offset":132,"width":1},
           {"name":"delta","id":65534,"offset":133,"width":8}]});
    let d = Layout::compile(schema, sidecar.to_string().as_bytes()).unwrap();
    let old = json!({"name":"A","note":"","active":false,"delta":"0"});
    let prior = d.from_json(Sbe, "A", &old).unwrap();
    let prior = d.decode(Sbe, &prior).unwrap();
    assert_eq!(prior.get("note"), Some(Scalar::Text("")));
    assert_eq!(prior.get("delta"), Some(Scalar::Int(0)));
    assert_eq!(prior.get("active"), Some(Scalar::Bool(false)));
    for codec in [Protobuf, Sbe] {
        let mut data = old.clone();
        data["note"] = json!(" ".repeat(128));
        data["delta"] = json!(i64::MIN.to_string());
        let mut bytes = d.from_json(codec, "A", &data).unwrap();
        let view = d.decode(codec, &bytes).unwrap();
        assert_eq!(view.to_json(), data);
        assert!(matches!(view.check_previous(prior), Err(Error::Immutable)));
        // Malformed boolean, immediately preceding final signed field.
        let pos = if codec == Sbe {
            8 + 132
        } else {
            bytes.len() - 8 - 3 - 1
        };
        bytes[pos] = 2;
        assert!(d.decode(codec, &bytes).is_err());
        data["note"] = Value::Null;
        assert!(d.from_json(codec, "A", &data).is_err());
        data.as_object_mut().unwrap().remove("note");
        assert!(d.from_json(codec, "A", &data).is_err());
    }
}

#[test]
fn seeded_differential_uses_independent_numeric_and_wire_decoders() {
    let d = layout();
    let mut seed = 49239_u64;
    for i in 0..512 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let price = (seed % 1_999_999_999_999_999_999) as i64 - 999_999_999_999_999_999;
        let expected = Quote {
            symbol: format!("Q{i}"),
            price,
            size: seed,
            event_time: seed as i64,
            status: (i % 4) + 1,
        };
        let logical = json!({
            "symbol":expected.symbol,
            "price":format!("{}{}.{:04}",if price<0 {"-"} else {""}, price.abs()/10_000,price.abs()%10_000),
            "size":seed.to_string(), "eventTime":(seed as i64).to_string(),
            "status":(["OPEN","FILLED","CANCELED","REJECTED"][(i%4) as usize])
        });
        d.schema()
            .validate(&expected.symbol, &logical, None)
            .unwrap();
        let proto = expected.encode_to_vec();
        let bytes = d.from_json(Sbe, &expected.symbol, &logical).unwrap();
        assert_eq!(&bytes[..8], &[41, 0, 1, 0, 42, 0, 1, 0]);
        assert_eq!(
            &bytes[8..8 + expected.symbol.len()],
            expected.symbol.as_bytes()
        );
        assert!(bytes[8 + expected.symbol.len()..24].iter().all(|n| *n == 0));
        assert_eq!(i64::from_le_bytes(bytes[24..32].try_into().unwrap()), price);
        assert_eq!(u64::from_le_bytes(bytes[32..40].try_into().unwrap()), seed);
        assert_eq!(
            i64::from_le_bytes(bytes[40..48].try_into().unwrap()),
            seed as i64
        );
        assert_eq!(i32::from(bytes[48]), expected.status);
        let back = d.decode(Protobuf, &proto).unwrap();
        assert_eq!(back.to_json(), logical);
        assert_eq!(back.encode(Sbe).unwrap(), bytes);
        assert_eq!(
            d.decode(Sbe, &bytes).unwrap().encode(Protobuf).unwrap(),
            proto
        );
    }
}

#[test]
fn supplied_bid_ask_layout_matches_upstream_bytes_and_reserves_null_time() {
    let schema = Compiled::parse(include_bytes!(
        "../../../spec/sbe/v1/provisional/quote.yaml"
    ))
    .unwrap();
    let layout = Layout::compile(
        Arc::new(schema),
        include_bytes!("../../../spec/sbe/v1/aapl.layout.json"),
    )
    .unwrap();
    let bytes = include_bytes!("../../../spec/sbe/v1/provisional/quote.sbe");
    let vectors: Value = serde_json::from_slice(include_bytes!(
        "../../../spec/sbe/v1/provisional/vectors.json"
    ))
    .unwrap();
    let mut logical = vectors["logical"].clone();
    assert_eq!(layout.version(), 0);
    assert_eq!(layout.decode(Sbe, bytes).unwrap().to_json(), logical);
    assert_eq!(layout.from_json(Sbe, "AAPL", &logical).unwrap(), bytes);
    let pb = layout.from_json(Protobuf, "AAPL", &logical).unwrap();
    assert_eq!(
        layout.decode(Protobuf, &pb).unwrap().encode(Sbe).unwrap(),
        bytes
    );
    logical["eventTime"] = json!(i64::MIN.to_string());
    for (codec, mut data) in [(Sbe, bytes.to_vec()), (Protobuf, pb)] {
        let start = data.len() - 8;
        data[start..].copy_from_slice(&i64::MIN.to_le_bytes());
        assert!(layout.from_json(codec, "AAPL", &logical).is_err());
        assert!(layout.decode(codec, &data).is_err());
    }
}

#[test]
fn protobuf_packages_isolate_same_named_messages_and_generations() {
    let manifest = Arc::new(
        Compiled::parse(include_bytes!(
            "../../../spec/sbe/v1/provisional/quote.yaml"
        ))
        .unwrap(),
    );
    let mut sidecar: Value =
        serde_json::from_slice(include_bytes!("../../../spec/sbe/v1/aapl.layout.json")).unwrap();
    let pilot = Layout::compile(manifest.clone(), sidecar.to_string().as_bytes()).unwrap();
    sidecar["generation"] = json!(2);
    let next = Layout::compile(manifest, sidecar.to_string().as_bytes()).unwrap();
    let source = pilot.proto().unwrap();
    assert!(source.contains(&format!(
        "package org.volts.protobuf.layout_{};",
        pilot.fingerprint()
    )));
    assert!(source.contains("message Quote {"));
    assert!(source.contains("required sfixed64 bid = 2; // Scale 6"));
    assert_ne!(source, next.proto().unwrap());
    assert!(layout()
        .proto()
        .unwrap()
        .contains("package org.volts.protobuf;"));
    let body = include_bytes!("../../../spec/sbe/v1/provisional/quote.sbe");
    let pb = pilot.decode(Sbe, body).unwrap().encode(Protobuf).unwrap();
    assert_eq!(
        next.decode(Protobuf, &pb).unwrap().encode(Sbe).unwrap(),
        body
    );
}
