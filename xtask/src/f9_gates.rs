use std::path::Path;
use std::process::Command;

use anyhow::{bail, Context, Result};
use serde_json::json;

pub fn verify_gate(id: &str) -> Result<()> {
    match id {
        "V21" => volts_storage::verify_v21(),
        "V22" => volts_policy::verify_v22(),
        "U06" => verify_u06(),
        other => bail!("unknown f9 gate {other}"),
    }
}

pub fn write_r3_evidence() -> Result<()> {
    let ids = ["V20", "V21", "V22", "P06", "U06", "X09", "X10", "X11"];
    let dir = Path::new("target/evidence/R3");
    std::fs::create_dir_all(dir)?;
    std::fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec_pretty(&json!({
            "release": "R3",
            "gates": ids,
            "rollback": "Revert to main@89532d4; disable prod profile; restore prior policy revision"
        }))?,
    )?;
    Ok(())
}

fn verify_u06() -> Result<()> {
    let index = Path::new("apps/console/index.html");
    let html = std::fs::read_to_string(index)?;
    for needle in [
        "panel-queues",
        "panel-policy",
        "panel-sql",
        "panel-diagnostics",
        "DLQ",
        "auth epoch",
        "read-only SQL",
    ] {
        if !html.contains(needle) {
            bail!("U06 FAIL: console missing `{needle}`");
        }
    }

    let status = Command::new("cargo")
        .args([
            "run",
            "--quiet",
            "-p",
            "volts-cli",
            "--",
            "policy-check",
            "--tenant",
            "tenant-a",
        ])
        .status()
        .context("volts-cli policy-check")?;
    if !status.success() {
        bail!("U06 FAIL: CLI policy-check");
    }

    let dir = Path::new("target/evidence/U06");
    std::fs::create_dir_all(dir)?;
    std::fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec_pretty(&json!({ "status": "PASS", "consoleMarkers": 7 }))?,
    )?;
    println!("U06 PASS");
    Ok(())
}
