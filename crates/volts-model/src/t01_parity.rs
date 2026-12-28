//! Byte-for-byte parity between reference and specialized document encoding (T01).

use serde_json::{json, Value};

use crate::prepared_doc::{encode_compact_json, encode_reference, is_flat_json_object};

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
    z ^ (z >> 31)
}

fn sample_value(seed: u64) -> Value {
    let pick = splitmix64(seed) % 11;
    match pick {
        0 => json!({}),
        1 => json!({"only": null}),
        2 => json!({"b": false, "a": true}),
        3 => json!({"n": (seed % 1000) as i64, "neg": -((seed % 17) as i64)}),
        4 => json!({
            "s": format!("k{seed}\\\"\u{e9}"),
            "orderId": format!("O{seed}"),
        }),
        5 => json!({"nested": {"x": seed}}),
        6 => json!({"arr": [seed, null], "z": 1}),
        7 => json!([seed, "x"]),
        8 => json!(seed as i64),
        9 => {
            let mut map = serde_json::Map::new();
            for i in 0..3 + (seed % 5) as usize {
                map.insert(format!("f{i}"), json!(format!("v{seed}_{i}")));
            }
            Value::Object(map)
        }
        _ => json!({
            "big": 1.23456789012345e20,
            "small": -0.0001,
            "plain": "text",
        }),
    }
}

#[test]
fn randomized_reference_matches_specialized() {
    for seed in 0..512u64 {
        let value = sample_value(seed);
        let reference = encode_reference(&value).unwrap();
        let specialized = encode_compact_json(&value, true).unwrap();
        assert_eq!(
            specialized,
            reference,
            "seed {seed} value {value} flat={}",
            is_flat_json_object(&value)
        );
        let generic = encode_compact_json(&value, false).unwrap();
        assert_eq!(generic, reference, "seed {seed} generic path");
    }
}
