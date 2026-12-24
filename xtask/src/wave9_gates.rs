use std::path::Path;
use std::process::Command;

use anyhow::{bail, Context, Result};
use serde_json::json;

pub fn verify_wave9_hotpath() -> Result<()> {
    let filters = ["wave9_hotpath", "wave9_backpressure", "instrument_wave9"];
    for filter in filters {
        let status = Command::new("cargo")
            .args([
                "test",
                "--workspace",
                "--locked",
                filter,
                "--",
                "--nocapture",
            ])
            .status()
            .with_context(|| format!("cargo test wave9 filter {filter}"))?;
        if !status.success() {
            bail!("W9_HOTPATH FAIL: tests matching `{filter}`");
        }
    }

    let dir = Path::new("target/evidence/W9_HOTPATH");
    std::fs::create_dir_all(dir)?;
    std::fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec_pretty(&json!({
            "gate": "W9_HOTPATH",
            "status": "PASS",
            "filters": filters,
        }))?,
    )?;
    println!("W9_HOTPATH PASS");
    Ok(())
}
