//! R4 release bundle, SBOM, and evidence (F11.2).

use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{bail, Context, Result};
use serde_json::json;
use sha2::{Digest, Sha256};
use walkdir::WalkDir;

/// npm, Python builds and the static site each ship from a subdirectory.
/// Keep their standalone notices in sync with the repository root.
pub fn verify_license() -> Result<()> {
    let notice = fs::read_to_string("LICENSE").context("read LICENSE")?;
    if env!("CARGO_PKG_LICENSE") != "MIT"
        || notice.lines().next() != Some("MIT License")
        || !notice.contains("Permission is hereby granted")
        || !notice.contains("WITHOUT WARRANTY OF ANY KIND")
    {
        bail!("expected the MIT license in Cargo.toml and LICENSE (ADR 0002)");
    }
    for path in [
        "clients/typescript/LICENSE",
        "clients/python/LICENSE",
        "website/LICENSE.txt",
    ] {
        let copy = fs::read_to_string(path).with_context(|| format!("read {path}"))?;
        if !notice.lines().eq(copy.lines()) {
            bail!("{path} differs from LICENSE");
        }
    }
    Ok(())
}

pub fn write_r4_evidence() -> Result<()> {
    let dir = Path::new("target/evidence/R4");
    fs::create_dir_all(dir)?;
    fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec_pretty(&json!({
            "release": "R4",
            "gates": ["V23", "V24", "P07", "X12", "X13", "X14"],
            "rollback": "Restore prior container image digest from bundle manifest; replay from checkpoint"
        }))?,
    )?;
    Ok(())
}

pub fn r4_release_bundle() -> Result<()> {
    verify_license()?;
    let bundle = Path::new("target/release-bundle");
    if bundle.exists() {
        fs::remove_dir_all(bundle)?;
    }
    fs::create_dir_all(bundle)?;

    build_release_bin("volts-broker")?;
    build_release_bin("volts-cli")?;

    let broker = latest_binary("volts-broker")?;
    let cli = latest_binary("volts-cli")?;
    fs::copy(&broker, bundle.join("volts-broker"))?;
    fs::copy(&cli, bundle.join("volts-cli"))?;
    fs::copy("LICENSE", bundle.join("LICENSE"))?;

    let sbom = generate_sbom()?;
    fs::write(
        bundle.join("sbom.cyclonedx.json"),
        serde_json::to_vec_pretty(&sbom)?,
    )?;

    let manifest = json!({
        "release": "R4",
        "brokerSha256": file_sha256(&bundle.join("volts-broker"))?,
        "cliSha256": file_sha256(&bundle.join("volts-cli"))?,
        "licenseSha256": file_sha256(&bundle.join("LICENSE"))?,
        "cargoLockSha256": file_sha256(Path::new("Cargo.lock"))?,
        "npmLocks": npm_lock_digests()?,
        "sbomComponents": sbom["components"].as_array().map(|a| a.len()).unwrap_or(0),
    });
    fs::write(
        bundle.join("manifest.json"),
        serde_json::to_vec_pretty(&manifest)?,
    )?;

    write_r4_evidence()?;
    println!("r4-release-bundle OK -> {}", bundle.display());
    Ok(())
}

fn build_release_bin(name: &str) -> Result<()> {
    let status = Command::new("cargo")
        .args(["build", "--locked", "-p", name, "--release"])
        .status()
        .with_context(|| format!("build {name}"))?;
    if !status.success() {
        bail!("failed to build {name}");
    }
    Ok(())
}

fn latest_binary(crate_name: &str) -> Result<PathBuf> {
    let path = Path::new("target/release").join(crate_name);
    if path.exists() {
        return Ok(path);
    }
    bail!("missing binary {crate_name} at {}", path.display())
}

fn file_sha256(path: &Path) -> Result<String> {
    let mut file = fs::File::open(path)?;
    let mut buf = Vec::new();
    file.read_to_end(&mut buf)?;
    Ok(hex::encode(Sha256::digest(&buf)))
}

fn npm_lock_digests() -> Result<serde_json::Value> {
    let mut locks = serde_json::Map::new();
    for rel in [
        "clients/typescript/package-lock.json",
        "apps/console/package-lock.json",
    ] {
        let p = Path::new(rel);
        if p.exists() {
            locks.insert(rel.into(), json!(file_sha256(p)?));
        }
    }
    Ok(json!(locks))
}

fn generate_sbom() -> Result<serde_json::Value> {
    let lock = fs::read_to_string("Cargo.lock").context("Cargo.lock")?;
    let mut components = Vec::new();
    let mut name = String::new();
    let mut version = String::new();
    for line in lock.lines() {
        if let Some(rest) = line.strip_prefix("name = ") {
            name = rest.trim_matches('"').to_string();
        } else if let Some(rest) = line.strip_prefix("version = ") {
            version = rest.trim_matches('"').to_string();
        } else if line == "[[package]]" && !name.is_empty() {
            components.push(json!({
                "type": "library",
                "name": name,
                "version": version,
                "purl": format!("pkg:cargo/{name}@{version}"),
            }));
            name.clear();
            version.clear();
        }
    }
    for entry in WalkDir::new("clients/typescript").into_iter().flatten() {
        if entry.file_name() == "package-lock.json" {
            components.push(json!({
                "type": "library",
                "name": "clients-typescript-lockfile",
                "version": "1",
                "purl": format!("pkg:npm/clients-typescript@lock"),
            }));
            break;
        }
    }
    Ok(json!({
        "bomFormat": "CycloneDX",
        "specVersion": "1.5",
        "version": 1,
        "metadata": {
            "component": {
                "type": "application",
                "name": "volts",
                "version": env!("CARGO_PKG_VERSION"),
            }
        },
        "components": components,
    }))
}
