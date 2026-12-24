use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use serde::Serialize;
use volts_parity::coverage::MATRIX_MD_PATH;
use volts_parity::{load_coverage_matrix, ExternalReferenceAdapter, MATRIX_PATH};

#[derive(Debug, Serialize)]
struct InventoryReport {
    id: String,
    status: &'static str,
    reference_present: bool,
    capabilities_path: String,
    matrix_path: String,
    matrix_rows: usize,
    attach_status: String,
    verdict: &'static str,
    notes: String,
}

pub fn inventory(reference_path: &str) -> Result<()> {
    let reference_present = Path::new(reference_path).exists();
    let capabilities = Path::new("spec/parity/capabilities.yaml");
    if !capabilities.exists() {
        anyhow::bail!("missing spec/parity/capabilities.yaml");
    }
    let matrix = load_coverage_matrix().context("load reference coverage matrix")?;
    let status = if reference_present {
        "PARTIAL"
    } else {
        "ORACLE_ONLY"
    };
    let report = InventoryReport {
        id: "C01".into(),
        status,
        reference_present,
        capabilities_path: capabilities.display().to_string(),
        matrix_path: MATRIX_PATH.into(),
        matrix_rows: matrix.rows.len(),
        attach_status: matrix.reference.attach_status.clone(),
        verdict: if reference_present {
            "PROVISIONAL"
        } else {
            "ORACLE_VERIFIED_INVENTORY"
        },
        notes: if reference_present {
            "Reference manifest found. Qualification still requires an external runner.".into()
        } else {
            format!(
                "No reference manifest at {reference_path}. See the matrix for EXTERNAL_UNATTACHED rows."
            )
        },
    };
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

#[derive(Debug, Serialize)]
struct ComparisonReport {
    mode: &'static str,
    fail_closed: bool,
    reference_available: bool,
    external_attach: String,
    native_oracle: &'static str,
    rows_total: usize,
    rows_oracle_verified: usize,
    rows_blocked_reference: usize,
    verdict: &'static str,
}

pub fn report(formats: &[String]) -> Result<()> {
    let matrix = load_coverage_matrix().context("load coverage matrix")?;
    let rows_total = matrix.rows.len();
    let rows_oracle_verified = matrix
        .rows
        .iter()
        .filter(|r| r.reference_verdict == "ORACLE_VERIFIED")
        .count();
    let rows_blocked_reference = matrix
        .rows
        .iter()
        .filter(|r| r.reference_verdict == "BLOCKED_REFERENCE")
        .count();
    let reference_available = std::env::var(ExternalReferenceAdapter::HOOK_ENV)
        .ok()
        .filter(|s| !s.is_empty())
        .is_some();
    let report = ComparisonReport {
        mode: "fail_closed",
        fail_closed: true,
        reference_available,
        external_attach: matrix.reference.attach_status.clone(),
        native_oracle: "volts-model sequential oracle",
        rows_total,
        rows_oracle_verified,
        rows_blocked_reference,
        verdict: if reference_available {
            "BLOCKED_PENDING_LICENSED_RUNNER"
        } else {
            "ORACLE_ONLY_NO_REFERENCE_CLAIM"
        },
    };

    for fmt in formats {
        match fmt.as_str() {
            "json" => println!("{}", serde_json::to_string_pretty(&report)?),
            "markdown" => {
                let md = fs::read_to_string(MATRIX_MD_PATH)
                    .unwrap_or_else(|_| "# COVERAGE-MATRIX\n".into());
                println!(
                    "# C01 fail-closed comparison report\n\n- Verdict: {}\n- Matrix rows: {}\n- Oracle verified: {}\n- Rows awaiting reference results: {}\n- External attach: {}\n- Reference endpoint set: {}\n\n---\n\n{}",
                    report.verdict,
                    report.rows_total,
                    report.rows_oracle_verified,
                    report.rows_blocked_reference,
                    report.external_attach,
                    report.reference_available,
                    md
                );
            }
            other => anyhow::bail!("unsupported report format: {other}"),
        }
    }
    Ok(())
}

pub fn licenses_stub() -> Result<()> {
    println!("license_decision=UNRESOLVED (see docs/decisions/0002-license-unresolved.md)");
    println!("workspace_crates=UNLICENSED");
    Ok(())
}
