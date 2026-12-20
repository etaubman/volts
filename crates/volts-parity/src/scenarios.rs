//! Vendor-neutral differential scenarios (setup, commits, replay barriers).

use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use volts_model::{
    f0_mutations, Filter, OrderRow, OwnerStore, PartitionOracle, PatchOp, StateMutation,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Scenario {
    pub id: String,
    pub capability_ids: Vec<String>,
    pub filter: String,
    pub steps: Vec<ScenarioStep>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ScenarioStep {
    Commit {
        offset: u64,
        mutation: StateMutation,
    },
    ReplayFrom {
        start_offset: u64,
        log: Vec<ReplayEntry>,
    },
    SnapshotBarrier {
        max_offset: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayEntry {
    pub offset: u64,
    pub mutation: StateMutation,
}

impl ScenarioStep {
    pub fn apply_volts(
        &self,
        store: &mut OwnerStore,
        filter: &Filter,
        transitions: &mut Vec<serde_json::Value>,
    ) -> Result<()> {
        match self {
            ScenarioStep::Commit { offset, mutation } => {
                let prepared = match store.try_prepare(mutation) {
                    Ok(Some(p)) => p,
                    Ok(None) => return Ok(()),
                    Err(_) => bail!("prepare failed"),
                };
                let ts =
                    volts_model::owner_transitions_for_mutation(store, filter, *offset, &prepared);
                store.apply_prepared(*offset, prepared);
                for t in ts {
                    transitions.push(serde_json::to_value(t)?);
                }
            }
            ScenarioStep::ReplayFrom { start_offset, log } => {
                let mut replay_store = OwnerStore::default();
                for entry in log {
                    if entry.offset <= *start_offset {
                        if let Ok(Some(p)) = replay_store.try_prepare(&entry.mutation) {
                            replay_store.apply_prepared(entry.offset, p);
                        }
                    }
                }
                let vec: Vec<(u64, StateMutation)> =
                    log.iter().map(|e| (e.offset, e.mutation.clone())).collect();
                for (offset, mutation) in vec {
                    if offset <= *start_offset {
                        continue;
                    }
                    if let Ok(Some(p)) = replay_store.try_prepare(&mutation) {
                        let ts = volts_model::owner_transitions_for_mutation(
                            &replay_store,
                            filter,
                            offset,
                            &p,
                        );
                        replay_store.apply_prepared(offset, p);
                        for t in ts {
                            transitions.push(serde_json::to_value(t)?);
                        }
                    }
                }
                *store = replay_store;
            }
            ScenarioStep::SnapshotBarrier { max_offset } => {
                transitions.push(serde_json::json!({
                    "kind": "snapshot_barrier",
                    "max_offset": max_offset,
                    "digest": store.state_digest(),
                }));
            }
        }
        Ok(())
    }

    pub fn apply_oracle(
        &self,
        oracle: &mut PartitionOracle,
        filter: &Filter,
        transitions: &mut Vec<serde_json::Value>,
    ) -> Result<()> {
        match self {
            ScenarioStep::Commit { offset, mutation } => {
                let ts = oracle.commit(*offset, mutation.clone())?;
                for t in ts {
                    transitions.push(serde_json::to_value(t)?);
                }
            }
            ScenarioStep::ReplayFrom { start_offset, log } => {
                let mut fresh = PartitionOracle::new(filter.clone());
                for entry in log {
                    if entry.offset <= *start_offset {
                        let _ = fresh.commit(entry.offset, entry.mutation.clone())?;
                    }
                }
                let vec: Vec<(u64, StateMutation)> =
                    log.iter().map(|e| (e.offset, e.mutation.clone())).collect();
                let replay = fresh.replay_from(*start_offset, &vec);
                *oracle = fresh;
                for t in replay.transitions {
                    transitions.push(serde_json::to_value(t)?);
                }
            }
            ScenarioStep::SnapshotBarrier { max_offset } => {
                let snap = oracle.snapshot_visible_at_current(*max_offset);
                transitions.push(serde_json::json!({
                    "kind": "snapshot_barrier",
                    "max_offset": max_offset,
                    "count": snap.rows.len(),
                }));
            }
        }
        Ok(())
    }
}

fn hand_worked_log() -> Vec<ReplayEntry> {
    f0_mutations()
        .into_iter()
        .map(|(offset, mutation)| ReplayEntry { offset, mutation })
        .collect()
}

pub fn builtin_scenarios() -> Vec<Scenario> {
    let filter = "/region = 'EMEA' AND /status = 'WORKING'".to_string();
    let hw = hand_worked_log();
    vec![
        Scenario {
            id: "sow_hand_worked_f0".into(),
            capability_ids: vec![
                "C01-SOW-001".into(),
                "C01-SOW-002".into(),
                "C01-DEL-001".into(),
            ],
            filter: filter.clone(),
            steps: hw
                .iter()
                .map(|e| ScenarioStep::Commit {
                    offset: e.offset,
                    mutation: e.mutation.clone(),
                })
                .collect(),
        },
        Scenario {
            id: "sow_resume_f0".into(),
            capability_ids: vec!["C01-DEL-001".into()],
            filter: filter.clone(),
            steps: vec![ScenarioStep::ReplayFrom {
                start_offset: 4,
                log: hw.clone(),
            }],
        },
        Scenario {
            id: "sow_cas_patch".into(),
            capability_ids: vec!["C01-SOW-003".into()],
            filter: filter.clone(),
            steps: vec![
                ScenarioStep::Commit {
                    offset: 1,
                    mutation: StateMutation::Replace(OrderRow {
                        key: "K1".into(),
                        region: "EMEA".into(),
                        status: "WORKING".into(),
                        filled: Some(1),
                    }),
                },
                ScenarioStep::Commit {
                    offset: 2,
                    mutation: StateMutation::Patch {
                        key: "K1".into(),
                        base_version: 1,
                        ops: vec![PatchOp::Increment {
                            field: "filled".into(),
                            delta: 4,
                        }],
                    },
                },
            ],
        },
        Scenario {
            id: "filter_oof_delete".into(),
            capability_ids: vec!["C01-SOW-002".into()],
            filter: filter.clone(),
            steps: vec![
                ScenarioStep::Commit {
                    offset: 1,
                    mutation: StateMutation::Replace(OrderRow {
                        key: "X".into(),
                        region: "EMEA".into(),
                        status: "WORKING".into(),
                        filled: Some(0),
                    }),
                },
                ScenarioStep::Commit {
                    offset: 2,
                    mutation: StateMutation::Replace(OrderRow {
                        key: "X".into(),
                        region: "EMEA".into(),
                        status: "FILLED".into(),
                        filled: Some(10),
                    }),
                },
            ],
        },
        Scenario {
            id: "conflation_latest".into(),
            capability_ids: vec!["C01-DEL-002".into()],
            filter: "/region = 'EMEA'".into(),
            steps: (1u64..=5)
                .map(|i| ScenarioStep::Commit {
                    offset: i,
                    mutation: StateMutation::Replace(OrderRow {
                        key: "HOT".into(),
                        region: "EMEA".into(),
                        status: "WORKING".into(),
                        filled: Some(i as i64),
                    }),
                })
                .collect(),
        },
    ]
}
