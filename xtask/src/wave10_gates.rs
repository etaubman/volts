//! Wave 10 turnkey release verification gate.

use std::path::Path;
use std::process::Command;

use anyhow::{bail, Context, Result};
use serde_json::json;

pub fn verify_wave10_turnkey() -> Result<()> {
    let filters = [
        "wave10_demo_turnkey",
        "wave10_rapid_ws",
        "wave10_cold_sow",
        "wave10_concurrent_admin",
        "wave10_validate_startup",
        "demo_mode_readyz",
    ];
    for filter in filters {
        let status = Command::new("cargo")
            .args([
                "test",
                "-p",
                "volts-broker",
                filter,
                "--locked",
                "--",
                "--nocapture",
                "--test-threads=4",
            ])
            .status()
            .with_context(|| format!("cargo test wave10 filter {filter}"))?;
        if !status.success() {
            bail!("W10_TURNKEY FAIL: tests matching `{filter}`");
        }
    }

    let dir = Path::new("target/evidence/W10_TURNKEY");
    std::fs::create_dir_all(dir)?;
    std::fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec_pretty(&json!({
            "gate": "W10_TURNKEY",
            "status": "PASS",
            "filters": filters,
        }))?,
    )?;
    println!("W10_TURNKEY PASS");
    Ok(())
}
