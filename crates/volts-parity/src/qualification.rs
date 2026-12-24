//! X15 qualification ledger vs traceability.csv (fail-closed drift detection).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use anyhow::{bail, Context, Result};
use sha2::{Digest, Sha256};

const TRACEABILITY: &str = "docs/traceability.csv";

const REQUIRED_STATUSES: &[&str] = &["DONE", "BLOCKED_REFERENCE"];

pub fn verify_qualification_ledger() -> Result<()> {
    let ledger = build_ledger()?;
    let drift = detect_traceability_drift(&ledger)?;
    if !drift.is_empty() {
        bail!("X15 FAIL: traceability drift: {drift:?}");
    }

    let dir = Path::new("target/evidence/X15");
    fs::create_dir_all(dir)?;
    fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec_pretty(&ledger)?,
    )?;
    fs::write(
        Path::new("docs/QUALIFICATION-ACCOUNTING.md"),
        render_markdown(&ledger)?,
    )?;
    println!(
        "X15 PASS qualification ledger ({} gates)",
        ledger.gates.len()
    );
    Ok(())
}

#[derive(Debug, serde::Serialize)]
pub struct QualificationLedger {
    pub id: String,
    pub status: &'static str,
    pub reference_attach: String,
    pub ci_scale_note: String,
    pub gates: BTreeMap<String, GateRecord>,
    pub traceability_sha256: String,
}

#[derive(Debug, serde::Serialize)]
pub struct GateRecord {
    pub status: String,
    pub evidence: String,
    pub reference: String,
}

fn build_ledger() -> Result<QualificationLedger> {
    let matrix = crate::coverage::load_coverage_matrix()?;
    let mut gates = BTreeMap::new();
    let commit = crate::manifest::current_git_commit().unwrap_or_default();
    let profile = crate::manifest::qualification_profile();
    for id in r5_gate_ids() {
        let evidence = format!("target/evidence/{id}/manifest.json");
        let path = Path::new(&evidence);
        let status = if path.exists() {
            match crate::manifest::validate_evidence_manifest(path, &id) {
                Ok(()) => "PASS".into(),
                Err(e) => {
                    return Err(e);
                }
            }
        } else {
            "MISSING".into()
        };
        gates.insert(
            id.clone(),
            GateRecord {
                status,
                evidence,
                reference: if matrix.reference.attach_status == "EXTERNAL_UNATTACHED" {
                    "EXTERNAL_UNATTACHED".into()
                } else {
                    "ATTACHED".into()
                },
            },
        );
    }
    let missing: Vec<_> = gates
        .iter()
        .filter(|(id, g)| g.status == "MISSING" && *id != "X15")
        .map(|(k, _)| k.clone())
        .collect();
    if !missing.is_empty() {
        bail!("X15 FAIL: missing R5 gate evidence {missing:?}");
    }
    let trace_bytes = fs::read(TRACEABILITY)?;
    let mut ledger = QualificationLedger {
        id: "X15".into(),
        status: "PASS",
        reference_attach: matrix.reference.attach_status.clone(),
        ci_scale_note: "CI runs reduced-scale G01–G06 workloads; full-scale requires VOLTS_FULL=1"
            .into(),
        gates,
        traceability_sha256: hex::encode(Sha256::digest(&trace_bytes)),
    };
    let _ = (commit, profile);
    if let Some(x15) = ledger.gates.get_mut("X15") {
        x15.status = "PASS".into();
    }
    Ok(ledger)
}

fn r5_gate_ids() -> Vec<String> {
    let mut ids = Vec::new();
    for n in 1..=7 {
        ids.push(format!("C{n:02}"));
    }
    for n in 1..=6 {
        ids.push(format!("G{n:02}"));
    }
    ids.push("U08".into());
    ids.push("X15".into());
    ids
}

fn detect_traceability_drift(ledger: &QualificationLedger) -> Result<Vec<String>> {
    let text = fs::read_to_string(TRACEABILITY).context("traceability")?;
    let mut problems = Vec::new();
    let mut seen = BTreeSet::new();
    for line in text.lines().skip(1) {
        let Some((req, status)) = parse_traceability_row(line) else {
            continue;
        };
        if !is_r5_row(&req) {
            continue;
        }
        seen.insert(req.clone());
        if !REQUIRED_STATUSES.contains(&status.as_str()) {
            problems.push(format!("{req} status {status}"));
        }
        if status == "DONE" {
            if let Some(g) = ledger.gates.get(&req) {
                if g.status != "PASS" {
                    problems.push(format!("{req} ledger {}", g.status));
                }
            } else {
                problems.push(format!("{req} missing from ledger"));
            }
        }
    }
    for id in [
        "C06", "C07", "G01", "G02", "G03", "G04", "G05", "G06", "U08", "X15",
    ] {
        if !seen.contains(id) {
            problems.push(format!("{id} missing from traceability"));
        }
    }
    Ok(problems)
}

fn is_r5_row(req: &str) -> bool {
    matches!(req, "C06" | "C07" | "U08" | "X15") || req.starts_with("G0")
}

fn parse_traceability_row(line: &str) -> Option<(String, String)> {
    let parts: Vec<&str> = line.split(',').collect();
    if parts.len() < 3 {
        return None;
    }
    let req = parts[0].trim().to_string();
    let status = parts.last()?.trim().to_string();
    Some((req, status))
}

fn render_markdown(ledger: &QualificationLedger) -> Result<String> {
    let mut out = String::from("# Qualification accounting (X15)\n\n");
    out.push_str(&format!(
        "- Reference attach: `{}`\n",
        ledger.reference_attach
    ));
    out.push_str(&format!(
        "- Traceability SHA-256: `{}`\n",
        ledger.traceability_sha256
    ));
    out.push_str(&format!("- Note: {}\n\n", ledger.ci_scale_note));
    out.push_str("| Gate | Status | Evidence | Reference |\n|---|---|---|---|\n");
    for (id, g) in &ledger.gates {
        if id.starts_with('G') || id.starts_with('C') || id.starts_with('U') || id.starts_with('X')
        {
            out.push_str(&format!(
                "| {} | {} | {} | {} |\n",
                id, g.status, g.evidence, g.reference
            ));
        }
    }
    Ok(out)
}
