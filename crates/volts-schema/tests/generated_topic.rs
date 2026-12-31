//! Golden bindings must compile with public dependencies in a downstream crate.
#[rustfmt::skip]
#[path="../../../examples/generated/orders/topic.rs"]
mod generated;

use generated::*;
use serde_json::Value;
use volts_schema::{bindings, manifest::Compiled};

#[test]
fn deterministic_generation_and_round_trip() {
    let topic = Compiled::parse(include_bytes!("../../../examples/manifests/orders.yaml")).unwrap();
    let languages = bindings::LANGUAGES
        .iter()
        .map(|&lang| lang.to_owned())
        .collect::<Vec<_>>();
    let artifacts = bindings::generate(&topic, &languages).unwrap();
    let mut reversed = languages;
    reversed.reverse();
    assert_eq!(artifacts, bindings::generate(&topic, &reversed).unwrap());
    let folder =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/generated/orders");
    for (path, content) in &artifacts {
        assert_eq!(
            &std::fs::read_to_string(folder.join(path)).unwrap(),
            content,
            "{path}"
        );
    }
    let cases: Value = serde_json::from_str(&artifacts["fixtures.json"]).unwrap();
    assert_eq!(TopicRecord::bind(str::to_owned), cases["topic"]);
    assert_eq!(topic.hash(), SCHEMA_HASH);
    assert_eq!(VERSION, cases["schemaVersion"]);
    for v in cases["valid"].as_array().unwrap() {
        let row = TopicRecord::decode("A", v.clone()).unwrap();
        assert_eq!(row.encode().unwrap(), *v);
        assert_eq!(v[path::ORDERID], "A");
        assert_eq!(v[path::LEAVESQTY], "9007199254740993");
        assert!(!v[path::SYMBOL].is_null());
        assert!(!v[path::STATUS].is_null());
        if v.get(path::EVENTTIME).is_some() {
            assert_eq!(v[path::EVENTTIME], "1710000000123456789")
        }
        if v[path::LIMITPRICE].is_string() {
            assert_eq!(v[path::LIMITPRICE], "12.340000");
        }
        assert!(TopicRecord::decode("wrong", v.clone()).is_err());
    }
    for v in cases["invalid"].as_array().unwrap() {
        assert!(TopicRecord::decode("A", v.clone()).is_err(), "{v}");
    }
}
