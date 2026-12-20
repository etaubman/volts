use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use serde::Serialize;

#[derive(Debug, Serialize)]
struct InventoryReport {
    id: String,
    status: &'static str,
    reference_present: bool,
    capabilities_path: String,
    verdict: &'static str,
    notes: String,
}

pub fn inventory(reference_path: &str) -> Result<()> {
    let reference_present = Path::new(reference_path).exists();
    let capabilities = Path::new("spec/parity/capabilities.yaml");
    if !capabilities.exists() {
        anyhow::bail!("missing spec/parity/capabilities.yaml");
    }
    let status = if reference_present {
        "PARTIAL"
    } else {
        "BLOCKED"
    };
    let report = InventoryReport {
        id: "C01".into(),
        status,
        reference_present,
        capabilities_path: capabilities.display().to_string(),
        verdict: if reference_present {
            "PROVISIONAL"
        } else {
            "BLOCKED"
        },
        notes: if reference_present {
            "Reference manifest found; qualification still requires authorized reference broker installation."
                .into()
        } else {
            "No reference broker reference manifest at expected path; inventory is documentation-only with UNKNOWN behaviors.".into()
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
    native_oracle: &'static str,
    rows_total: usize,
    rows_pass: usize,
    rows_blocked: usize,
    rows_unknown: usize,
    verdict: &'static str,
}

pub fn report(formats: &[String]) -> Result<()> {
    let cap_text = fs::read_to_string("spec/parity/capabilities.yaml")
        .context("read spec/parity/capabilities.yaml")?;
    let rows_total = cap_text
        .lines()
        .filter(|l| l.trim_start().starts_with("- id: C01-"))
        .count();
    let reference_available = Path::new("./private/reference.toml").exists();
    let report = ComparisonReport {
        mode: "fail_closed",
        fail_closed: true,
        reference_available,
        native_oracle: "volts-model sequential oracle",
        rows_total,
        rows_pass: 0,
        rows_blocked: rows_total,
        rows_unknown: 0,
        verdict: if reference_available {
            "BLOCKED_PENDING_REFERENCE_RUN"
        } else {
            "BLOCKED_NO_REFERENCE"
        },
    };

    for fmt in formats {
        match fmt.as_str() {
            "json" => println!("{}", serde_json::to_string_pretty(&report)?),
            "markdown" => {
                println!(
                    "# C01 fail-closed comparison report\n\n- Verdict: {}\n- Rows: {}\n- reference broker available: {}\n",
                    report.verdict, report.rows_total, report.reference_available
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
