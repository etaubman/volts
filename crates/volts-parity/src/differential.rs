//! C02 differential harness: Volts vs independent oracle (reference hook explicit when configured).

use std::fs;
use std::path::Path;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use volts_model::{OrderRow, StateMutation};

use crate::adapter::{
    AdapterAttach, CanonicalTrace, ExternalReferenceAdapter, ParityAdapter, ReferenceOracleAdapter,
    VoltsAdapter,
};
use crate::scenarios::{builtin_scenarios, Scenario, ScenarioStep};

#[derive(Debug, Serialize, Deserialize)]
pub struct ScenarioResult {
    pub scenario_id: String,
    pub capability_ids: Vec<String>,
    pub volts: CanonicalTrace,
    pub oracle: CanonicalTrace,
    pub match_state: bool,
    pub match_transitions: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SeedTraceRecord {
    pub seed: u64,
    pub input: String,
    pub outcome: String,
    pub replay_command: String,
    pub matched: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DifferentialReport {
    pub id: String,
    pub status: &'static str,
    pub external_reference: &'static str,
    pub scenarios_run: usize,
    pub scenarios_matched: usize,
    pub seeds_tested: Vec<u64>,
    pub seed_records: Vec<SeedTraceRecord>,
    pub results: Vec<ScenarioResult>,
    pub manifest_path: String,
}

pub fn run_differential_suite() -> Result<DifferentialReport> {
    let scenarios = builtin_scenarios();
    let seeds = scenario_seeds();
    let mut volts = VoltsAdapter::new();
    let default_filter = volts_model::Filter::parse("/region = 'EMEA' AND /status = 'WORKING'")
        .context("default filter")?;
    let mut oracle = ReferenceOracleAdapter::new(default_filter);
    let mut external = ExternalReferenceAdapter::default();

    let mut results = Vec::new();
    let mut matched = 0usize;

    for scenario in &scenarios {
        let vtrace = volts.run_scenario(scenario)?;
        let otrace = oracle.run_scenario(scenario)?;
        let ms = vtrace.state_digest == otrace.state_digest;
        let mt = vtrace.transition_digest == otrace.transition_digest;
        if ms && mt {
            matched += 1;
        }
        results.push(ScenarioResult {
            scenario_id: scenario.id.clone(),
            capability_ids: scenario.capability_ids.clone(),
            volts: vtrace,
            oracle: otrace,
            match_state: ms,
            match_transitions: mt,
        });
    }

    // External reference hook must not fabricate results when unattached.
    let external_label = match external.attach_status() {
        AdapterAttach::ExternalUnattached => {
            if external.run_scenario(&scenarios[0]).is_ok() {
                bail!("C02 FAIL: external reference adapter produced data while unattached");
            }
            "EXTERNAL_UNATTACHED"
        }
        AdapterAttach::Attached => "CONFIGURED_NO_LICENSED_RUNNER",
    };

    let mut seed_records = Vec::with_capacity(seeds.len());
    for &seed in &seeds {
        let record = execute_seed_trace(seed, &mut volts, &mut oracle)
            .with_context(|| format!("seed {seed} trace"))?;
        seed_records.push(record);
    }
    validate_seed_records(&seed_records, &seeds)?;

    let seeds_tested: Vec<u64> = seed_records.iter().map(|r| r.seed).collect();

    let report = DifferentialReport {
        id: "C02".into(),
        status: if matched == scenarios.len() {
            "PASS"
        } else {
            "FAIL"
        },
        external_reference: external_label,
        scenarios_run: scenarios.len(),
        scenarios_matched: matched,
        seeds_tested,
        seed_records,
        results,
        manifest_path: "target/evidence/C02/manifest.json".into(),
    };
    Ok(report)
}

/// Every seed listed in parity reports must have a recorded input, outcome, and replay command.
pub fn validate_seed_records(records: &[SeedTraceRecord], seeds_tested: &[u64]) -> Result<()> {
    if records.len() != seeds_tested.len() {
        bail!(
            "parity seed validation FAIL: {} records for {} claimed seeds",
            records.len(),
            seeds_tested.len()
        );
    }
    for &seed in seeds_tested {
        let Some(rec) = records.iter().find(|r| r.seed == seed) else {
            bail!("parity seed validation FAIL: missing record for seed {seed}");
        };
        if rec.input.trim().is_empty() {
            bail!("parity seed validation FAIL: seed {seed} missing input");
        }
        if rec.outcome.trim().is_empty() {
            bail!("parity seed validation FAIL: seed {seed} missing outcome");
        }
        if rec.replay_command.trim().is_empty() {
            bail!("parity seed validation FAIL: seed {seed} missing replay_command");
        }
    }
    Ok(())
}

pub fn execute_seed_trace(
    seed: u64,
    volts: &mut VoltsAdapter,
    oracle: &mut ReferenceOracleAdapter,
) -> Result<SeedTraceRecord> {
    let scenario = scenario_for_seed(seed);
    let vtrace = volts.run_scenario(&scenario)?;
    let otrace = oracle.run_scenario(&scenario)?;
    let matched = vtrace.state_digest == otrace.state_digest
        && vtrace.transition_digest == otrace.transition_digest;
    let outcome = if matched { "PASS" } else { "FAIL" };
    if !matched {
        bail!(
            "C02 FAIL: seed {seed} state_digest match={} transition_digest match={}",
            vtrace.state_digest == otrace.state_digest,
            vtrace.transition_digest == otrace.transition_digest
        );
    }
    let replay_command = format!(
        "VOLTS_PARITY_SEED={seed} cargo test -p volts-parity replay_seed_trace -- --exact --nocapture"
    );
    Ok(SeedTraceRecord {
        seed,
        input: format!(
            "scenario_id={} filter={} steps={}",
            scenario.id,
            scenario.filter,
            scenario.steps.len()
        ),
        outcome: outcome.into(),
        replay_command,
        matched,
    })
}

fn scenario_for_seed(seed: u64) -> Scenario {
    const STEP_COUNT: u64 = 6;
    let filter = "/region = 'EMEA' AND /status = 'WORKING'".to_string();
    let mut state = seed;
    let mut steps = Vec::new();
    for offset in 1..=STEP_COUNT {
        state = splitmix64(state);
        let region = if state % 2 == 0 { "EMEA" } else { "AMER" };
        steps.push(ScenarioStep::Commit {
            offset,
            mutation: StateMutation::Replace(OrderRow {
                key: format!("seed{seed}-{offset}"),
                region: region.into(),
                status: "WORKING".into(),
                filled: Some((state % 100) as i64),
            }),
        });
    }
    Scenario {
        id: format!("synthetic_seed_{seed}"),
        capability_ids: vec!["C01-SOW-001".into()],
        filter,
        steps,
    }
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn scenario_seeds() -> Vec<u64> {
    if ci_mode() {
        (0..10).collect()
    } else {
        (0..100).collect()
    }
}

fn ci_mode() -> bool {
    std::env::var("GITHUB_ACTIONS").ok().as_deref() == Some("true")
        || std::env::var("VOLTS_CI").ok().as_deref() == Some("1")
}

pub fn verify_c02() -> Result<()> {
    let report = run_differential_suite()?;
    validate_seed_records(&report.seed_records, &report.seeds_tested)?;
    let dir = Path::new("target/evidence/C02");
    fs::create_dir_all(dir)?;
    fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec_pretty(&report).context("serialize C02 manifest")?,
    )?;
    for r in &report.results {
        if !r.match_state || !r.match_transitions {
            bail!(
                "C02 FAIL: scenario {} state={} transitions={}",
                r.scenario_id,
                r.match_state,
                r.match_transitions
            );
        }
    }
    if report.status != "PASS" {
        bail!("C02 FAIL: differential status {}", report.status);
    }
    println!(
        "C02 PASS scenarios={} seeds={}",
        report.scenarios_matched,
        report.seeds_tested.len()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use volts_model::Filter;

    #[test]
    fn execute_seed_trace_populates_required_fields() {
        let mut volts = VoltsAdapter::new();
        let filter = Filter::parse("/region = 'EMEA' AND /status = 'WORKING'").unwrap();
        let mut oracle = ReferenceOracleAdapter::new(filter);
        let rec = execute_seed_trace(7, &mut volts, &mut oracle).unwrap();
        assert!(!rec.input.is_empty());
        assert_eq!(rec.outcome, "PASS");
        assert!(rec.replay_command.contains("VOLTS_PARITY_SEED=7"));
        assert!(rec.matched);
    }

    #[test]
    fn validate_seed_records_rejects_incomplete_entry() {
        let records = vec![SeedTraceRecord {
            seed: 0,
            input: String::new(),
            outcome: "PASS".into(),
            replay_command: "cargo test -p volts-parity".into(),
            matched: true,
        }];
        let err = validate_seed_records(&records, &[0]).unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("missing input"),
            "unexpected validation error: {msg}"
        );
    }

    #[test]
    fn validate_seed_records_rejects_unexecuted_claimed_seed() {
        let records = vec![SeedTraceRecord {
            seed: 1,
            input: "scenario_id=synthetic_seed_1".into(),
            outcome: "PASS".into(),
            replay_command: "cargo test -p volts-parity".into(),
            matched: true,
        }];
        let err = validate_seed_records(&records, &[0, 1]).unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("missing record for seed 0") || msg.contains("1 records for 2 claimed"),
            "unexpected validation error: {msg}"
        );
    }

    #[test]
    fn replay_seed_trace() {
        let seed: u64 = std::env::var("VOLTS_PARITY_SEED")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        let mut volts = VoltsAdapter::new();
        let filter = Filter::parse("/region = 'EMEA' AND /status = 'WORKING'").unwrap();
        let mut oracle = ReferenceOracleAdapter::new(filter);
        let rec = execute_seed_trace(seed, &mut volts, &mut oracle).expect("seed replay");
        validate_seed_records(&[rec.clone()], &[seed]).expect("record complete");
        assert_eq!(rec.outcome, "PASS");
    }
}
