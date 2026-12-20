use std::collections::BTreeMap;

use crate::filter::Filter;
use crate::oracle::{
    AppliedTransition, MaterializedRow, PartitionOracle, SnapshotResult,
};
use crate::record::{OrderRow, StateMutation};

/// Section 21 hand-worked acceptance trace (F0).
pub fn f0_mutations() -> Vec<(u64, StateMutation)> {
    vec![
        (
            1,
            StateMutation::Replace(OrderRow {
                key: "A".into(),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(0),
            }),
        ),
        (
            2,
            StateMutation::Replace(OrderRow {
                key: "B".into(),
                region: "AMER".into(),
                status: "WORKING".into(),
                filled: Some(0),
            }),
        ),
        (
            3,
            StateMutation::Replace(OrderRow {
                key: "A".into(),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(10),
            }),
        ),
        (
            4,
            StateMutation::Replace(OrderRow {
                key: "B".into(),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(5),
            }),
        ),
        (
            5,
            StateMutation::Replace(OrderRow {
                key: "A".into(),
                region: "EMEA".into(),
                status: "FILLED".into(),
                filled: Some(20),
            }),
        ),
        (6, StateMutation::Delete { key: "B".into() }),
        (
            7,
            StateMutation::Replace(OrderRow {
                key: "A".into(),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(25),
            }),
        ),
    ]
}

#[derive(Debug)]
pub struct HandWorkedOutcome {
    pub snapshot: SnapshotResult,
    pub suffix_transitions: Vec<AppliedTransition>,
    pub final_visible: BTreeMap<String, MaterializedRow>,
    pub resume_transitions: Vec<AppliedTransition>,
    pub idempotent_second_apply: usize,
    pub cut_after_invalid: u64,
}

/// Execute the Section 21 scenario against the oracle.
pub fn run_hand_worked_f0_trace() -> HandWorkedOutcome {
    let filter = Filter::parse("/region = 'EMEA' AND /status = 'WORKING'").unwrap();
    let log = f0_mutations();

    let mut oracle = PartitionOracle::new(filter.clone());
    let mut suffix = Vec::new();

    for (offset, mutation) in &log {
        if *offset <= 2 {
            let _ = oracle.commit(*offset, mutation.clone()).unwrap();
        }
    }

    let snapshot = oracle.snapshot_visible_at_current(2);
    assert_eq!(snapshot.rows.len(), 1);
    assert_eq!(snapshot.rows[0].key, "A");
    assert_eq!(snapshot.rows[0].version, 1);
    assert_eq!(snapshot.rows[0].filled, 0);

    for (offset, mutation) in &log {
        if *offset >= 3 {
            let ts = oracle.commit(*offset, mutation.clone()).unwrap();
            suffix.extend(ts);
        }
    }

    let final_visible = oracle.materialized_visible();
    assert_eq!(final_visible.len(), 1);
    let a = final_visible.get("A").unwrap();
    assert_eq!(a.filled, 25);
    assert_eq!(a.version, 7);

    let mut resume_oracle = PartitionOracle::new(filter.clone());
    for (offset, mutation) in &log {
        if *offset <= 4 {
            let _ = resume_oracle.commit(*offset, mutation.clone()).unwrap();
        }
    }
    let replay = resume_oracle.replay_from(4, &log);
    let resume_offsets: Vec<u64> = replay
        .transitions
        .iter()
        .map(|t| match t {
            AppliedTransition::Upsert { version, .. } => *version,
            AppliedTransition::Remove { version, .. } => *version,
        })
        .collect();
    assert_eq!(resume_offsets, vec![5, 6, 7]);

    let idempotent_second = oracle.commit(7, log[6].1.clone()).unwrap();

    let invalid = StateMutation::Replace(OrderRow {
        key: String::new(),
        region: "EMEA".into(),
        status: "WORKING".into(),
        filled: Some(1),
    });
    let _ = oracle.reject_without_advance(&invalid);
    let cut_after = oracle.state().committed_offset();

    HandWorkedOutcome {
        snapshot,
        suffix_transitions: suffix,
        final_visible,
        resume_transitions: replay.transitions,
        idempotent_second_apply: idempotent_second.len(),
        cut_after_invalid: cut_after,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::oracle::RemovalReason;

    #[test]
    fn hand_worked_trace_matches_section_21() {
        let outcome = run_hand_worked_f0_trace();
        assert_eq!(outcome.snapshot.rows.len(), 1);
        assert_eq!(outcome.suffix_transitions.len(), 5);
        assert!(outcome.suffix_transitions.iter().any(|t| matches!(
            t,
            AppliedTransition::Remove {
                reason: RemovalReason::FilterExit,
                ..
            }
        )));
        assert_eq!(outcome.idempotent_second_apply, 0);
        assert_eq!(outcome.cut_after_invalid, 7);
        let a = outcome.final_visible.get("A").unwrap();
        assert_eq!(a.filled, 25);
    }
}
