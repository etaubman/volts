use std::fs;
use std::path::PathBuf;

use serde::Deserialize;
use volts_model::{
    f0_mutations, run_hand_worked_f0_trace, Filter, OrderRow, PartitionOracle, StateMutation,
};

fn expected_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("expected/v1")
}

#[derive(Debug, Deserialize)]
struct HandWorkedExpected {
    fixture_version: u32,
    final_visible_count: usize,
    final_key: String,
    final_filled: i64,
    final_version: u64,
    cut_after_invalid: u64,
    idempotent_second_apply: usize,
    snapshot_cut: u64,
    snapshot_rows: usize,
    suffix_transition_count: usize,
    resume_suffix_offsets: Vec<u64>,
    committed_offset: u64,
    state_digest: String,
    f0_accepted_jsonl_sha256: String,
}

fn load_hand_worked_expected() -> HandWorkedExpected {
    let path = expected_root().join("hand-worked-summary.json");
    let raw = fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    serde_json::from_str(&raw).expect("hand-worked-summary json")
}

#[test]
fn section_21_hand_worked_trace() {
    let expected = load_hand_worked_expected();
    assert_eq!(expected.fixture_version, 1);

    let outcome = run_hand_worked_f0_trace();
    assert_eq!(outcome.final_visible.len(), expected.final_visible_count);
    assert_eq!(outcome.cut_after_invalid, expected.cut_after_invalid);
    assert_eq!(
        outcome.idempotent_second_apply,
        expected.idempotent_second_apply
    );
    assert_eq!(outcome.snapshot.rows.len(), expected.snapshot_rows);
    assert_eq!(
        outcome.suffix_transitions.len(),
        expected.suffix_transition_count
    );

    let row = outcome
        .final_visible
        .get(&expected.final_key)
        .unwrap_or_else(|| panic!("missing final key {}", expected.final_key));
    compare_hand_worked_summary(
        (row.filled, row.version),
        &expected,
        SummaryFieldMap::Identity,
    )
    .expect("summary scalars");

    let resume_offsets: Vec<u64> = outcome
        .resume_transitions
        .iter()
        .map(|t| match t {
            volts_model::AppliedTransition::Upsert { version, .. } => *version,
            volts_model::AppliedTransition::Remove { version, .. } => *version,
        })
        .collect();
    assert_eq!(resume_offsets, expected.resume_suffix_offsets);

    let filter = Filter::parse("/region = 'EMEA' AND /status = 'WORKING'").expect("filter");
    let mut oracle = PartitionOracle::new(filter);
    for (offset, mutation) in f0_mutations() {
        let _ = oracle.commit(offset, mutation).expect("commit");
    }
    let invalid = StateMutation::Replace(OrderRow {
        key: String::new(),
        region: "EMEA".into(),
        status: "WORKING".into(),
        filled: Some(1),
    });
    let _ = oracle.reject_without_advance(&invalid);
    assert_eq!(oracle.state().committed_offset(), expected.committed_offset);
    assert_eq!(oracle.state().state_digest(), expected.state_digest);

    let accepted = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/hand-worked/f0-accepted.jsonl");
    let digest = sha256_hex_file(&accepted);
    assert_eq!(digest, expected.f0_accepted_jsonl_sha256);
    assert_eq!(expected.snapshot_cut, 2);
}

fn sha256_hex_file(path: &PathBuf) -> String {
    use sha2::{Digest, Sha256};
    let bytes = fs::read(path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    hex::encode(Sha256::digest(bytes))
}

enum SummaryFieldMap {
    Identity,
    /// Maps runtime `filled` against expected `final_version` (deterministic wrong pairing).
    SwappedFilledVersion,
}

fn compare_hand_worked_summary(
    (filled, version): (i64, u64),
    expected: &HandWorkedExpected,
    map: SummaryFieldMap,
) -> Result<(), String> {
    let (exp_filled, exp_version) = match map {
        SummaryFieldMap::Identity => (expected.final_filled, expected.final_version),
        SummaryFieldMap::SwappedFilledVersion => {
            (expected.final_version as i64, expected.final_filled as u64)
        }
    };
    if filled != exp_filled {
        return Err(format!(
            "conformance mismatch: final_filled expected {exp_filled} got {filled}"
        ));
    }
    if version != exp_version {
        return Err(format!(
            "conformance mismatch: final_version expected {exp_version} got {version}"
        ));
    }
    Ok(())
}

#[test]
fn hand_worked_negative_control_rejects_swapped_summary_fields() {
    let expected = load_hand_worked_expected();
    let outcome = run_hand_worked_f0_trace();
    let row = outcome.final_visible.get(&expected.final_key).unwrap();
    let err = compare_hand_worked_summary(
        (row.filled, row.version),
        &expected,
        SummaryFieldMap::SwappedFilledVersion,
    );
    assert!(
        err.is_err(),
        "negative control must fail when field mapping swaps filled/version"
    );
    let msg = err.unwrap_err();
    assert!(
        msg.contains("conformance mismatch"),
        "unexpected error text: {msg}"
    );
}
