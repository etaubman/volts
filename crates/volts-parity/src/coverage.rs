//! C01 coverage matrix loader and verifier.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

pub const MATRIX_PATH: &str = "spec/v1/coverage-matrix.json";
pub const MATRIX_MD_PATH: &str = "docs/COVERAGE-MATRIX.md";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CoverageMatrix {
    pub version: String,
    pub generated_from: String,
    pub reference: ReferenceMeta,
    pub gaps: Vec<GapTicket>,
    pub rows: Vec<CoverageRow>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReferenceMeta {
    pub reference_build: String,
    pub attach_status: String,
    pub reference_endpoint_env: String,
    pub notes: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GapTicket {
    pub id: String,
    pub title: String,
    pub status: String,
    pub evidence: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CoverageRow {
    pub id: String,
    pub family: String,
    pub title: String,
    pub implementation_status: String,
    pub verification_gates: Vec<String>,
    pub oracle: String,
    pub reference_verdict: String,
    pub divergence: Option<String>,
    pub fixture: Option<String>,
}

pub fn load_coverage_matrix() -> Result<CoverageMatrix> {
    let text = fs::read_to_string(MATRIX_PATH).with_context(|| format!("read {MATRIX_PATH}"))?;
    serde_json::from_str(&text).context("parse coverage matrix JSON")
}

pub fn verify_c01() -> Result<()> {
    let matrix = load_coverage_matrix()?;
    let md =
        fs::read_to_string(MATRIX_MD_PATH).with_context(|| format!("read {MATRIX_MD_PATH}"))?;
    if !md.contains("COVERAGE-MATRIX") {
        bail!("C01 FAIL: {MATRIX_MD_PATH} missing header marker");
    }
    if matrix.rows.is_empty() {
        bail!("C01 FAIL: coverage matrix has zero rows");
    }
    let mandatory_families = [
        "Connections and framing",
        "Publish and subscribe",
        "Payloads",
        "SOW",
        "Delivery",
        "Journal",
        "Analytics",
        "Queues",
        "HA",
        "Operational surface",
        "Wire and filters",
    ];
    for family in mandatory_families {
        if !matrix.rows.iter().any(|r| r.family == family) {
            bail!("C01 FAIL: missing mandatory family {family}");
        }
    }
    if matrix.reference.attach_status != "EXTERNAL_UNATTACHED" {
        bail!("C01 FAIL: reference attach must be EXTERNAL_UNATTACHED without licensed reference broker");
    }
    let caps = Path::new("spec/parity/capabilities.yaml");
    if !caps.exists() {
        bail!("C01 FAIL: missing spec/parity/capabilities.yaml");
    }
    let dir = PathBuf::from("target/evidence/C01");
    fs::create_dir_all(&dir)?;
    let body = serde_json::json!({
        "id": "C01",
        "status": "PASS",
        "rows": matrix.rows.len(),
        "gaps": matrix.gaps.len(),
        "attach_status": matrix.reference.attach_status,
        "matrix_path": MATRIX_PATH,
        "markdown_path": MATRIX_MD_PATH,
    });
    fs::write(dir.join("manifest.json"), serde_json::to_vec_pretty(&body)?)?;
    println!("C01 PASS rows={}", matrix.rows.len());
    Ok(())
}
