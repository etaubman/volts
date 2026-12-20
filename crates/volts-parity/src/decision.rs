//! C03 functional parity release decision (oracle-verified vs external reference broker).

use std::fs;
use std::path::Path;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::coverage::{load_coverage_matrix, CoverageRow};
use crate::differential::run_differential_suite;

pub const DECISION_MD: &str = "docs/PARITY-DECISION.md";
pub const MANIFEST_PATH: &str = "target/evidence/C03/manifest.json";

#[derive(Debug, Serialize, Deserialize)]
pub struct ParityDecision {
    pub id: String,
    pub status: &'static str,
    pub oracle_verified: bool,
    pub full_reference_parity_claim: bool,
    pub external_reference_attach: String,
    pub rows_total: usize,
    pub rows_oracle_verified: usize,
    pub rows_blocked_reference: usize,
    pub rows_intentional_gap: usize,
    pub gaps_closed: usize,
    pub c02_scenarios_matched: usize,
    pub c02_scenarios_run: usize,
    pub decision: String,
}

pub fn generate_parity_decision() -> Result<ParityDecision> {
    let matrix = load_coverage_matrix()?;
    let c02 = run_differential_suite()?;

    let mut oracle_verified = 0usize;
    let mut blocked_reference = 0usize;
    let mut intentional_gap = 0usize;

    for row in &matrix.rows {
        classify_row(
            row,
            &mut oracle_verified,
            &mut blocked_reference,
            &mut intentional_gap,
        );
    }

    let oracle_ok = c02.scenarios_matched == c02.scenarios_run
        && c02
            .results
            .iter()
            .all(|r| r.match_state && r.match_transitions);

    let full_reference = false;
    let decision = if oracle_ok {
        "ORACLE_VERIFIED_VOLTS: differential C02 matches independent oracle; external reference broker comparison remains EXTERNAL_UNATTACHED — full reference parity claim blocked.".into()
    } else {
        "FAIL: differential mismatch between Volts and oracle.".into()
    };

    let gaps_closed = matrix.gaps.iter().filter(|g| g.status == "CLOSED").count();

    Ok(ParityDecision {
        id: "C03".into(),
        status: if oracle_ok { "PASS" } else { "FAIL" },
        oracle_verified: oracle_ok,
        full_reference_parity_claim: full_reference,
        external_reference_attach: matrix.reference.attach_status.clone(),
        rows_total: matrix.rows.len(),
        rows_oracle_verified: oracle_verified,
        rows_blocked_reference: blocked_reference,
        rows_intentional_gap: intentional_gap,
        gaps_closed,
        c02_scenarios_matched: c02.scenarios_matched,
        c02_scenarios_run: c02.scenarios_run,
        decision,
    })
}

fn classify_row(
    row: &CoverageRow,
    oracle_verified: &mut usize,
    blocked_reference: &mut usize,
    intentional_gap: &mut usize,
) {
    match row.reference_verdict.as_str() {
        "ORACLE_VERIFIED" | "NATIVE_ORACLE_PASS" | "IMPLEMENTED" => *oracle_verified += 1,
        "BLOCKED_REFERENCE" | "BLOCKED" | "UNKNOWN" => *blocked_reference += 1,
        "INTENTIONAL_GAP" | "GAP" => *intentional_gap += 1,
        _ => *blocked_reference += 1,
    }
    if row.implementation_status.contains("GAP") {
        *intentional_gap += 1;
    }
}

pub fn verify_c03() -> Result<()> {
    let decision = generate_parity_decision()?;
    if decision.full_reference_parity_claim {
        bail!("C03 FAIL: full reference parity claim without licensed reference evidence");
    }
    if decision.external_reference_attach != "EXTERNAL_UNATTACHED" {
        bail!(
            "C03 FAIL: unexpected external attach {}",
            decision.external_reference_attach
        );
    }
    if decision.status != "PASS" {
        bail!("C03 FAIL: {}", decision.decision);
    }

    let dir = Path::new("target/evidence/C03");
    fs::create_dir_all(dir)?;
    fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec_pretty(&decision).context("C03 manifest")?,
    )?;

    let md = format!(
        "# PARITY-DECISION (C03)\n\n\
## Verdict\n\n- Status: **{}**\n\
- Oracle-verified Volts parity: **{}**\n\
- Full reference parity claim: **{}** (blocked without licensed reference runs)\n\
- External reference broker attach: `{}`\n\n\
## Coverage accounting\n\n| Metric | Count |\n|---|---|\n\
| Matrix rows | {} |\n| Oracle-verified rows | {} |\n| reference-broker-blocked / unknown rows | {} |\n| Closed gaps (G01–G06) | {} |\n| C02 scenarios matched | {} / {} |\n\n\
## Decision\n\n{}\n\n\
## Evidence\n\n- Matrix: `spec/v1/coverage-matrix.json`\n\
- Differential: `target/evidence/C02/manifest.json`\n\
- This manifest: `{MANIFEST_PATH}`\n",
        decision.status,
        decision.oracle_verified,
        decision.full_reference_parity_claim,
        decision.external_reference_attach,
        decision.rows_total,
        decision.rows_oracle_verified,
        decision.rows_blocked_reference,
        decision.gaps_closed,
        decision.c02_scenarios_matched,
        decision.c02_scenarios_run,
        decision.decision,
    );
    fs::write(DECISION_MD, md)?;

    println!("C03 PASS oracle_verified={}", decision.oracle_verified);
    Ok(())
}
