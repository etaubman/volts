use std::io::Write;

use anyhow::Result;
use clap::{Parser, Subcommand};
use volts_sim::{
    canonical_logical_digest, generate_logical_records, golden_rows,
    stream::{run_stream, StreamConfig},
    SynthConfig,
};

#[derive(Parser)]
#[command(
    name = "volts-sim",
    about = "Deterministic synthetic generator (Volts)"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
    #[arg(long, default_value_t = 42)]
    seed: u64,
    #[arg(long, default_value_t = 1_000_000)]
    count: usize,
    #[arg(long, default_value_t = 100)]
    golden: usize,
}

#[derive(Subcommand)]
enum Command {
    /// Offline digest generation (F0 / V02).
    Digest,
    /// Offline seeded demo barrier digest (U02).
    DemoBarrier,
    /// Stream state mutations to a Volts broker over WebSocket.
    Stream {
        #[arg(long, default_value = "ws://127.0.0.1:9000/v1/ws")]
        url: String,
        #[arg(long, default_value_t = 1000.0)]
        rate: f64,
        #[arg(long, default_value_t = 10_000)]
        events: usize,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command.unwrap_or(Command::Digest) {
        Command::DemoBarrier => {
            use sha2::{Digest, Sha256};
            let m = volts_sim::generate_state_mutations(cli.seed, 100_000);
            let mut h = Sha256::new();
            for (i, row) in m.iter().enumerate() {
                h.update(format!("{}:{}", i + 1, row.key().unwrap_or("")).as_bytes());
            }
            writeln!(
                std::io::stdout(),
                "seed={} barrier={}",
                cli.seed,
                hex::encode(h.finalize())
            )?;
        }
        Command::Digest => {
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
        }
        Command::Stream { url, rate, events } => {
            run_stream(StreamConfig {
                url,
                seed: cli.seed,
                rate,
                count: events,
                ..Default::default()
            })
            .await?;
        }
    }
    Ok(())
}
