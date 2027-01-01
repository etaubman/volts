//! Exercise the owner with deliberately stopped readers. This avoids relying
//! on platform TCP send buffer sizes or scheduler delays to simulate a stall.
use super::*;
use volts_protocol::native::{Change, Floor};

fn topic() -> Topic {
    let manifest = include_bytes!("../../../../spec/sbe/v1/quote.yaml");
    let descriptor = include_bytes!("../../../../spec/sbe/v1/quote.layout.json");
    let config = BrokerConfig {
        topic_manifests: vec![Arc::new(
            volts_schema::manifest::Compiled::parse(manifest).unwrap(),
        )],
        codec_registry: true,
        codec_layouts: vec![descriptor.to_vec()],
        ..Default::default()
    };
    let rt = crate::BrokerRuntime::new(config).unwrap();
    rt.topics.native_topic("quotes").unwrap().clone()
}

fn watch(topic: &Topic, owner: &mut Owner, start: Start, limit: usize) -> Arc<Reader> {
    let reader = Reader::new(
        topic,
        Plan::bind(&topic.layout, None, None).unwrap(),
        Arc::default(),
        limit,
        owner.hold_limit(),
        None,
    );
    owner.subscribe(&reader, start).unwrap();
    reader
}
fn write(owner: &mut Owner, topic: &Topic, key: &str, status: Option<&str>) {
    let body = status.map(|s| {
        let mut data: Value =
            serde_json::from_str(include_str!("../../../../spec/sbe/v1/quote.json")).unwrap();
        data["symbol"] = json!(key);
        data["status"] = json!(s);
        topic
            .layout
            .from_json(Codec::Sbe, key, &data)
            .unwrap()
            .into()
    });
    owner
        .commit(
            Write {
                layout: topic.layout.clone(),
                key: key.into(),
                body,
                expected: None,
                floor: Floor::Applied,
                trace: None,
            },
            None,
            &Counters::default(),
        )
        .unwrap();
}
fn receive(reader: &Arc<Reader>, expected: Change, offset: u64) {
    let Some(Item::Row(change, row)) = reader.pop() else {
        panic!("missing event {offset}");
    };
    assert_eq!((change, row.offset), (expected, offset));
}

#[tokio::test]
async fn stalled_reader_expires_without_stealing_other_readers_capacity() {
    let topic = topic();
    let mut guard = topic.engine.write().await;
    let owner = guard.native.as_mut().unwrap();
    let readers: Vec<_> = (0..10)
        .map(|_| watch(&topic, owner, Start::Live, 2))
        .collect();
    for i in 1..=8 {
        write(owner, &topic, "ACME", Some("OPEN"));
        for reader in &readers[1..] {
            receive(reader, Change::Upsert, i);
        }
    }
    assert!(matches!(readers[0].pop(), Some(Item::Expired)));
    assert_eq!(topic.stats.expired.load(Relaxed), 1);
    assert_eq!(topic.stats.held_bytes.load(Relaxed), 0);
    let catchup = watch(&topic, owner, Start::After(0), 2);
    for i in 1..=8 {
        receive(&catchup, Change::Upsert, i);
    }
    assert!(matches!(catchup.pop(), Some(Item::End)));
    assert_eq!(topic.stats.held_bytes.load(Relaxed), 0);
}

#[tokio::test]
async fn paused_snapshot_keeps_original_versions_then_the_exact_suffix() {
    let topic = topic();
    let mut guard = topic.engine.write().await;
    let owner = guard.native.as_mut().unwrap();
    for i in 1..=513 {
        write(owner, &topic, &format!("K{i:04}"), Some("OPEN"));
    }
    let reader = watch(&topic, owner, Start::Snapshot, 2);
    for i in 1..=256 {
        receive(&reader, Change::Snapshot, i);
    }
    write(owner, &topic, "K0513", Some("FILLED"));
    write(owner, &topic, "K0513", None);
    for i in 257..=513 {
        receive(&reader, Change::Snapshot, i);
    }
    assert!(matches!(reader.pop(), Some(Item::End)));
    receive(&reader, Change::Upsert, 514);
    receive(&reader, Change::Delete, 515);
    assert!(reader.pop().is_none());
    assert_eq!(topic.stats.held_bytes.load(Relaxed), 0);
    let pins = watch(&topic, owner, Start::Snapshot, 1);
    assert!(topic.stats.held_bytes.load(Relaxed) > 0);
    drop(pins);
    assert_eq!(topic.stats.held_bytes.load(Relaxed), 0);
}

#[tokio::test]
async fn projection_reuse_is_bounded_and_revision_and_shape_specific() {
    let topic = topic();
    let mut guard = topic.engine.write().await;
    let o = guard.native.as_mut().unwrap();
    write(o, &topic, "ACME", Some("OPEN"));
    let row = &o.rows["ACME"];
    for _ in 0..10 {
        topic.projected(row, None, 1);
    }
    assert_eq!(topic.stats.cache_hits.load(Relaxed), 9);
    let names = ["symbol", "eventTime", "size", "price", "status"];
    for bits in 1..=10 {
        let fields: BTreeSet<_> = names
            .iter()
            .enumerate()
            .filter(|(i, _)| bits & (1 << i) != 0)
            .map(|(_, s)| s.to_string())
            .collect();
        let doc: Value = serde_json::from_str(&topic.projected(row, Some(&fields), 1)).unwrap();
        assert_eq!(
            doc.as_object()
                .unwrap()
                .keys()
                .cloned()
                .collect::<BTreeSet<_>>(),
            fields
        );
    }
    topic.projected(row, None, 2);
    assert_eq!(topic.stats.cache_hits.load(Relaxed), 9);
    for revision in 3..=500 {
        topic.projected(row, None, revision);
    }
    let cache = topic.cache.lock();
    assert!(cache.bytes <= 1 << 20);
    assert_eq!(cache.entries.len(), 256);
}

#[tokio::test]
async fn quoted_numeric_predicates_match_json_text_while_typed_predicates_order_exactly() {
    let topic = topic();
    let layout = &topic.layout;
    let mut data: Value =
        serde_json::from_str(include_str!("../../../../spec/sbe/v1/quote.json")).unwrap();
    data["size"] = json!(u64::MAX.to_string());
    data["eventTime"] = json!(i64::MIN.to_string());
    for price in ["10.0000", "-0.0001", "0.0000", "99999999999999.9999"] {
        data["price"] = json!(price);
        for codec in [Codec::Sbe, Codec::Protobuf] {
            let bytes = layout.from_json(codec, "ACME", &data).unwrap();
            let row = layout.decode(codec, &bytes).unwrap();
            for text in [
                "/price > '9.0000'",
                "/price < '-1.0000'",
                "/price = '10'",
                "/price IN ('10.0000', '000')",
                "/price >= '0.0000'",
                "/size < '9'",
                "/eventTime <= '-9223372036854775808'",
            ] {
                let expected =
                    volts_model::eval_expr(&volts_model::parse_expr(text).unwrap(), &data)
                        .is_true();
                let plan = Plan::bind(layout, Some(&json!(text)), None).unwrap();
                assert_eq!(
                    plan.matches(&row),
                    expected,
                    "{text} on {price} with {codec:?}"
                );
            }
            let typed = json!({"v":1,"op":"gt","field":"/price","value":{"type":"decimal","value":"9.0000"}});
            let greater = Plan::bind(layout, Some(&typed), None).unwrap();
            assert_eq!(
                greater.matches(&row),
                matches!(price, "10.0000" | "99999999999999.9999")
            );
            let canonical = Plan::bind(layout, Some(&json!("/price = '10.0000'")), None).unwrap();
            assert!(canonical.equality().is_some());
            assert_eq!(canonical.matches(&row), price == "10.0000");
        }
    }
}
