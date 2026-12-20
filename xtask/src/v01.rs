use std::path::Path;
use std::process::Command;

use anyhow::{bail, Context, Result};

pub fn verify_v01() -> Result<()> {
    let required = [
        "docker-compose.yml",
        "Cargo.lock",
        "rust-toolchain.toml",
        "crates/volts-broker",
        "clients/typescript",
        "apps/console",
        "spec/v1/message.schema.json",
    ];
    for path in required {
        if !Path::new(path).exists() {
            bail!("V01 FAIL: missing required path {path}");
        }
    }
    if Path::new("LICENSE").exists() {
        bail!("V01 FAIL: LICENSE must not be present (ADR 0002)");
    }

    let compose_text = std::fs::read_to_string("docker-compose.yml")?;
    if !compose_text.contains("127.0.0.1:8080") || !compose_text.contains("127.0.0.1:9000") {
        bail!("V01 FAIL: compose must bind published ports to loopback");
    }

    if Command::new("docker")
        .arg("--version")
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
    {
        let compose = Command::new("docker")
            .args(["compose", "config", "--quiet"])
            .status()
            .context("docker compose config")?;
        if !compose.success() {
            bail!("V01 FAIL: docker compose config failed");
        }
    }

    println!("V01 PASS (config contract and compose validation)");
    Ok(())
}
