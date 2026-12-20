use std::io::Write;

use anyhow::Result;
use clap::Parser;
use volts_sim::{canonical_logical_digest, generate_logical_records, golden_rows, SynthConfig};

#[derive(Parser)]
#[command(name = "volts-sim", about = "Deterministic synthetic generator (F0)")]
struct Cli {
    #[arg(long, default_value_t = 42)]
    seed: u64,
    #[arg(long, default_value_t = 1_000_000)]
    count: usize,
    #[arg(long, default_value_t = 100)]
    golden: usize,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let config = SynthConfig {
        seed: cli.seed,
        ..Default::default()
    };
    let records = generate_logical_records(&config, cli.count);
    let digest = canonical_logical_digest(&records);
    let golden = golden_rows(&records, cli.golden);
    let golden_digest = canonical_logical_digest(&golden);
    writeln!(
        std::io::stdout(),
        "seed={} count={} digest={} golden_digest={}",
        cli.seed,
        cli.count,
        digest,
        golden_digest
    )?;
    Ok(())
}
