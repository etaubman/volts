use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use sha2::{Digest, Sha256};
use walkdir::WalkDir;

/// Refresh `fixtures/binary/golden-welcome.bin` from the protocol golden frame.
pub fn write_golden_welcome_fixture() -> Result<()> {
    std::fs::create_dir_all("fixtures/binary")?;
    let golden = volts_protocol::golden_welcome_frame();
    std::fs::write("fixtures/binary/golden-welcome.bin", &golden)?;
    Ok(())
}

/// Print a deterministic manifest of JSONL traces, ordered by relative path.
/// Hash the bytes as checked in, including line endings. The binary welcome
/// fixture is generated and verified separately.
pub fn digest_all() -> Result<()> {
    let root = Path::new("fixtures");
    if !root.exists() {
        anyhow::bail!("fixtures/ directory missing");
    }
    let mut entries: Vec<(String, String)> = Vec::new();
    for entry in WalkDir::new(root).into_iter().filter_map(|e| e.ok()) {
        let path = entry.path();
        if path.is_file() && path.extension().is_some_and(|e| e == "jsonl") {
            let bytes = fs::read(path).with_context(|| format!("read {}", path.display()))?;
            let mut hasher = Sha256::new();
            hasher.update(&bytes);
            let digest = hex::encode(hasher.finalize());
            let rel = path
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .to_string();
            entries.push((rel, digest));
        }
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    for (path, digest) in &entries {
        println!("{path}\t{digest}");
    }
    Ok(())
}
