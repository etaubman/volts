use std::path::Path;

use anyhow::Result;
use serde_json::json;

pub fn write_r2_evidence() -> Result<()> {
    let ids = ["V17", "V18", "V19", "P05", "X06", "X08"];
    let dir = Path::new("target/evidence/R2");
    std::fs::create_dir_all(dir)?;
    let manifests: Vec<_> = ids
        .iter()
        .filter_map(|id| {
            let p = Path::new("target/evidence").join(id).join("manifest.json");
            p.exists()
                .then(|| std::fs::read_to_string(p).ok())
                .flatten()
        })
        .collect();
    std::fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec_pretty(&json!({
            "release": "R2",
            "gates": ids,
            "embeddedManifests": manifests.len(),
            "rollback": "Retain prior checkpoint+segments; use docs/runbooks/recovery.md"
        }))?,
    )?;
    Ok(())
}

pub fn verify_gate(id: &str) -> Result<()> {
    match id {
        "V17" => volts_storage::verify_v17(),
        "V18" => volts_storage::verify_v18(),
        "V19" => volts_storage::verify_v19(),
        "P05" => volts_storage::verify_p05(),
        _ => anyhow::bail!("unknown f6 gate {id}"),
    }
}
