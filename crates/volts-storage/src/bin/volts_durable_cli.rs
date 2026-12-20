//! Backup/restore and separate-process recovery verification.

use std::path::PathBuf;

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use serde_json::Value;
use volts_storage::partition::{generation_from_str, DurablePartition};

#[derive(Parser)]
#[command(name = "volts-durable-cli")]
struct Cli {
    #[command(subcommand)]
    cmd: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Verify recovery digest against expected.json in the data directory.
    RecoverVerify { dir: PathBuf },
    /// Print state digest and committed offset for a partition directory.
    Digest { dir: PathBuf, generation: String },
    /// Hot backup directory copy metadata (source dest are prepared by xtask).
    BackupMeta { dir: PathBuf },
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Commands::RecoverVerify { dir } => {
            let expected_path = dir.join("expected.json");
            let expected: Value =
                serde_json::from_slice(&std::fs::read(expected_path).context("read expected")?)?;
            let gen = generation_from_str("v17-subprocess");
            let part = DurablePartition::open(&dir, gen)?;
            if part.state_digest() != expected["digest"].as_str().unwrap_or_default() {
                bail!("digest mismatch");
            }
            if part.store.committed_offset() != expected["offset"].as_u64().unwrap_or(0) {
                bail!("offset mismatch");
            }
            println!(
                "recover-verify PASS offset={}",
                part.store.committed_offset()
            );
        }
        Commands::Digest { dir, generation } => {
            let gen = generation_from_str(&generation);
            let part = DurablePartition::open(&dir, gen)?;
            println!(
                "{{\"digest\":\"{}\",\"offset\":{}}}",
                part.state_digest(),
                part.store.committed_offset()
            );
        }
        Commands::BackupMeta { dir } => {
            let manifest = dir.join("manifest.json");
            if !manifest.exists() {
                bail!("missing manifest");
            }
            println!("backup-ok {}", manifest.display());
        }
    }
    Ok(())
}
