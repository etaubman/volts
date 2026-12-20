//! U08 console parity / benchmark evidence viewer gate.

use std::fs;
use std::path::Path;

use anyhow::{bail, Result};

pub fn verify_u08() -> Result<()> {
    let index = Path::new("apps/console/index.html");
    let html = fs::read_to_string(index)?;
    for needle in [
        "panel-parity",
        "parity evidence",
        "EXTERNAL_UNATTACHED",
        "R5 verification",
    ] {
        if !html.contains(needle) {
            bail!("U08 FAIL: console missing `{needle}`");
        }
    }

    let r5 = Path::new("target/evidence/R5/manifest.json");
    if !r5.exists() {
        bail!("U08 FAIL: run r5-evidence before U08");
    }
    let manifest: serde_json::Value = serde_json::from_slice(&fs::read(r5)?)?;
    let gates = manifest
        .get("gates")
        .and_then(|g| g.as_array())
        .map(|a| a.len())
        .unwrap_or(0);
    if gates < 10 {
        bail!("U08 FAIL: R5 manifest gate count");
    }

    let dir = Path::new("target/evidence/U08");
    fs::create_dir_all(dir)?;
    fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "id": "U08",
            "status": "PASS",
            "r5GatesListed": gates,
            "viewer": "apps/console index parity tab",
        }))?,
    )?;
    println!("U08 PASS");
    Ok(())
}
