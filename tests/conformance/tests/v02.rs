use std::fs;
use std::path::PathBuf;

use serde::Deserialize;
use volts_sim::{canonical_logical_digest, generate_logical_records, golden_rows, SynthConfig};

fn expected_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("expected/v1")
}

#[derive(Debug, Deserialize)]
struct V02Expected {
    fixture_version: u32,
    seed: u64,
    count: usize,
    golden_rows: usize,
    logical_digest: String,
    golden_digest: String,
    first_seq: u64,
    last_seq: u64,
    #[serde(default)]
    first_key: Option<String>,
}

fn load_v02_expected(seed: u64) -> V02Expected {
    let path = expected_root().join(format!("v02-seed{seed}.json"));
    let raw =
        fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    serde_json::from_str(&raw).expect("v02 expected json")
}

enum V02FieldMap {
    Identity,
    /// Compare logical runtime digest against the committed golden digest expectation.
    SwappedLogicalGolden,
}

fn compare_v02_run(
    records: &[volts_sim::LogicalRecord],
    expected: &V02Expected,
    map: V02FieldMap,
) -> Result<(), String> {
    if expected.fixture_version != 1 {
        return Err(format!(
            "unsupported fixture_version {}",
            expected.fixture_version
        ));
    }
    let logical = canonical_logical_digest(records);
    let golden = canonical_logical_digest(&golden_rows(records, expected.golden_rows));

    let (exp_logical, exp_golden) = match map {
        V02FieldMap::Identity => (&expected.logical_digest, &expected.golden_digest),
        V02FieldMap::SwappedLogicalGolden => (&expected.golden_digest, &expected.logical_digest),
    };

    if logical != *exp_logical {
        return Err(format!(
            "conformance mismatch: logical_digest expected {exp_logical} got {logical}"
        ));
    }
    if golden != *exp_golden {
        return Err(format!(
            "conformance mismatch: golden_digest expected {exp_golden} got {golden}"
        ));
    }
    if records.len() != expected.count {
        return Err(format!(
            "conformance mismatch: record count expected {} got {}",
            expected.count,
            records.len()
        ));
    }
    if let Some(first) = records.first() {
        if first.seq != expected.first_seq {
            return Err(format!(
                "conformance mismatch: first_seq expected {} got {}",
                expected.first_seq, first.seq
            ));
        }
        if let Some(ref key) = expected.first_key {
            if &first.key != key {
                return Err(format!(
                    "conformance mismatch: first_key expected {key} got {}",
                    first.key
                ));
            }
        }
    }
    if let Some(last) = records.last() {
        if last.seq != expected.last_seq {
            return Err(format!(
                "conformance mismatch: last_seq expected {} got {}",
                expected.last_seq, last.seq
            ));
        }
    }
    for (i, rec) in records.iter().enumerate() {
        if rec.seq != (i as u64) + expected.first_seq {
            return Err(format!(
                "conformance mismatch: non-contiguous seq at index {i}"
            ));
        }
    }
    Ok(())
}

#[test]
fn v02_deterministic_generator() {
    let expected = load_v02_expected(42);
    let cfg = SynthConfig {
        seed: expected.seed,
        ..Default::default()
    };
    let a = generate_logical_records(&cfg, expected.count);
    let b = generate_logical_records(&cfg, expected.count);
    compare_v02_run(&a, &expected, V02FieldMap::Identity).expect("seed 42 first run");
    compare_v02_run(&b, &expected, V02FieldMap::Identity).expect("seed 42 second run");

    let other_expected = load_v02_expected(99);
    let other = generate_logical_records(
        &SynthConfig {
            seed: other_expected.seed,
            ..Default::default()
        },
        other_expected.count,
    );
    compare_v02_run(&other, &other_expected, V02FieldMap::Identity).expect("seed 99 run");
    let digest_a = canonical_logical_digest(&a);
    let digest_other = canonical_logical_digest(&other);
    assert_ne!(digest_a, digest_other);
}

#[test]
fn v02_negative_control_detects_swapped_digest_mapping() {
    let expected = load_v02_expected(42);
    let cfg = SynthConfig {
        seed: expected.seed,
        ..Default::default()
    };
    let records = generate_logical_records(&cfg, expected.count);
    let err = compare_v02_run(&records, &expected, V02FieldMap::SwappedLogicalGolden);
    assert!(
        err.is_err(),
        "negative control must fail when logical/golden digests are cross-mapped"
    );
    let msg = err.unwrap_err();
    assert!(
        msg.contains("conformance mismatch"),
        "unexpected error text: {msg}"
    );
}