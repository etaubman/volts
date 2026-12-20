//! Fail-closed qualification manifest validation.

use std::path::Path;
use std::process::Command;

use anyhow::{bail, Context, Result};
use serde_json::Value;

pub fn current_git_commit() -> Result<String> {
    let out = Command::new("git")
        .args(["rev-parse", "HEAD"])
        .output()
        .context("git rev-parse HEAD")?;
    if !out.status.success() {
        bail!("git rev-parse failed");
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

pub fn qualification_profile() -> &'static str {
    if std::env::var("VOLTS_FULL").ok().as_deref() == Some("1") {
        "full"
    } else {
        "ci"
    }
}

pub fn manifest_verdict(v: &Value) -> Option<&str> {
    v.get("verdict")
        .or_else(|| v.get("status"))
        .and_then(|s| s.as_str())
}

pub fn validate_evidence_manifest(path: &Path, gate_id: &str) -> Result<()> {
    let raw =
        std::fs::read_to_string(path).with_context(|| format!("read manifest for {gate_id}"))?;
    let v: Value =
        serde_json::from_str(&raw).with_context(|| format!("parse manifest JSON for {gate_id}"))?;
    let verdict = manifest_verdict(&v).unwrap_or("UNKNOWN");
    if verdict != "PASS" {
        bail!("{gate_id} FAIL: manifest verdict {verdict} at {path:?}");
    }
    if let Some(commit) = v.get("commit").and_then(|c| c.as_str()) {
        if !commit.is_empty() {
            let head = current_git_commit()?;
            if commit != head {
                bail!("{gate_id} FAIL: manifest commit {commit} != HEAD {head}");
            }
        }
    }
    if let Some(profile) = v.get("profile").and_then(|p| p.as_str()) {
        if !profile.is_empty() {
            let expected = qualification_profile();
            if profile != expected {
                bail!("{gate_id} FAIL: manifest profile {profile} != expected {expected}");
            }
        }
    }
    Ok(())
}
