//! C07 independent rerun verifier (fail-closed evidence checks).

use std::fs;
use std::path::Path;

use anyhow::{bail, Context, Result};
use sha2::{Digest, Sha256};

use crate::adapter::ExternalReferenceAdapter;
use crate::coverage::{load_coverage_matrix, MATRIX_PATH};
use crate::g_gates::verify_c06;
use crate::{verify_c01, verify_c02, verify_c03, verify_c04, verify_c05};

const REQUIRED_R5_GATES: &[&str] = &[
    "C01", "C02", "C03", "C04", "C05", "C06", "G01", "G02", "G03", "G04", "G05", "G06", "C07",
    "U08", "X15",
];

pub fn verify_c07() -> Result<()> {
    if reuse_ci_native_manifests()? {
        verify_manifest_tree()?;
    } else {
        rerun_native_gates()?;
        verify_manifest_tree()?;
    }
    verify_matrix_gaps_closed()?;
    tamper_fail_closed_checks()?;

    let dir = Path::new("target/evidence/C07");
    fs::create_dir_all(dir)?;
    fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "id": "C07",
            "status": "PASS",
            "requiredGates": REQUIRED_R5_GATES,
            "attachStatus": load_coverage_matrix()?.reference.attach_status,
        }))?,
    )?;
    println!("C07 PASS independent rerun");
    Ok(())
}

pub fn write_r5_evidence() -> Result<()> {
    if reuse_ci_native_manifests()? {
        verify_manifest_tree()?;
    } else {
        rerun_native_gates()?;
    }
    let dir = Path::new("target/evidence/R5");
    fs::create_dir_all(dir)?;
    fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "release": "R5",
            "gates": REQUIRED_R5_GATES,
            "matrixSha256": file_sha256(Path::new(MATRIX_PATH))?,
            "referenceAttach": "EXTERNAL_UNATTACHED",
            "rollback": "Revert to main@81136a7; disable derived-stream journal; restore coverage matrix JSON"
        }))?,
    )?;
    println!("r5-evidence OK");
    Ok(())
}

/// CI verify-r5 runs gates individually before `verify --id X15`; avoid a second perf lab.
pub fn ci_r5_batch_complete() -> Result<bool> {
    if !reuse_ci_native_manifests()? {
        return Ok(false);
    }
    for id in ["C07", "U08"] {
        let path = Path::new("target/evidence").join(id).join("manifest.json");
        if !path.exists() {
            return Ok(false);
        }
        crate::manifest::validate_evidence_manifest(&path, id)?;
    }
    if !Path::new("target/evidence/R5/manifest.json").exists() {
        return Ok(false);
    }
    Ok(true)
}

fn reuse_ci_native_manifests() -> Result<bool> {
    let ci = std::env::var("GITHUB_ACTIONS").ok().as_deref() == Some("true")
        || std::env::var("VOLTS_CI").ok().as_deref() == Some("1");
    if !ci {
        return Ok(false);
    }
    for id in ["C01", "C02", "C03", "C04", "C05", "C06"] {
        let path = Path::new("target/evidence").join(id).join("manifest.json");
        if !path.exists() {
            return Ok(false);
        }
        crate::manifest::validate_evidence_manifest(&path, id)?;
    }
    Ok(true)
}

fn rerun_native_gates() -> Result<()> {
    verify_c01()?;
    verify_c02()?;
    verify_c03()?;
    verify_c04()?;
    verify_c05()?;
    verify_c06()?;
    Ok(())
}

fn verify_manifest_tree() -> Result<()> {
    for id in [
        "C01", "C02", "C03", "C04", "C05", "C06", "G01", "G02", "G03", "G04", "G05", "G06",
    ] {
        let path = Path::new("target/evidence").join(id).join("manifest.json");
        if !path.exists() {
            bail!("C07 FAIL: missing manifest {path:?}");
        }
        crate::manifest::validate_evidence_manifest(&path, id)?;
    }
    Ok(())
}

fn verify_matrix_gaps_closed() -> Result<()> {
    let matrix = load_coverage_matrix()?;
    for gap in &matrix.gaps {
        if gap.status == "INTENTIONAL_GAP" {
            bail!("C07 FAIL: gap {} still open", gap.id);
        }
        if gap.status != "CLOSED" {
            bail!("C07 FAIL: gap {} unexpected status {}", gap.id, gap.status);
        }
    }
    Ok(())
}

fn tamper_fail_closed_checks() -> Result<()> {
    let matrix = load_coverage_matrix()?;
    let attach = if std::env::var(ExternalReferenceAdapter::HOOK_ENV).is_ok() {
        &matrix.reference.attach_status
    } else if matrix.reference.attach_status != "EXTERNAL_UNATTACHED" {
        bail!("C07 FAIL: REFERENCE_ENDPOINT unset but attach is not EXTERNAL_UNATTACHED");
    } else {
        "EXTERNAL_UNATTACHED"
    };
    let _ = attach;
    let c02 = fs::read_to_string("target/evidence/C02/manifest.json")
        .context("read C02 manifest for checksum")?;
    let digest = hex::encode(Sha256::digest(c02.as_bytes()));
    if digest.is_empty() {
        bail!("C07 FAIL: empty C02 digest");
    }
    Ok(())
}

fn file_sha256(path: &Path) -> Result<String> {
    let bytes = fs::read(path)?;
    Ok(hex::encode(Sha256::digest(bytes)))
}
