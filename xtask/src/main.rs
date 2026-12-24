//! Repository verification and evidence commands.
//!
//! Run from the checkout root so fixture paths and evidence directories
//! resolve consistently. The `verify` dispatcher maps one identifier to a
//! check. Release commands group checks and package their results.

mod c_gates;
mod desktop_accept;
mod f10_gates;
mod f11_gates;
mod f5_gates;
mod f6_gates;
mod f8_gates;
mod f9_gates;
mod fixtures;
mod lifecycle;
mod parity;
mod percentiles;
mod r1_gates;
mod r6_gates;
mod release;
mod v01;
mod verify;
mod wave10_gates;
mod wave9_gates;
mod x_cases;

use anyhow::Result;
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "volts-xtask",
    about = "Volts workspace tasks (verify, fixtures, parity)"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run a verification gate by ID (e.g. V02).
    Verify {
        #[arg(long)]
        id: String,
    },
    /// Compute SHA-256 digests for JSONL fixtures.
    Fixtures {
        #[command(subcommand)]
        action: FixtureAction,
    },
    /// C01 parity inventory and fail-closed reports.
    Parity {
        #[command(subcommand)]
        action: ParityAction,
    },
    /// Check the project notice and report the workspace license.
    Licenses,
    /// Emit R1 release evidence and refresh traceability.
    R1Evidence,
    /// Emit R2 durable single-node evidence package.
    R2Evidence,
    /// Emit R3 analytics and service-operation evidence package.
    R3Evidence,
    /// Emit R4 qualification evidence package.
    R4Evidence,
    /// Emit R5 parity and gap-closure evidence package.
    R5Evidence,
    /// Build R4 release binaries, SBOM, and bundle manifest.
    R4ReleaseBundle,
}

#[derive(Subcommand)]
enum FixtureAction {
    Digest,
}

#[derive(Subcommand)]
enum ParityAction {
    Inventory {
        #[arg(long, default_value = "./private/reference.toml")]
        reference: String,
    },
    Report {
        #[arg(long, value_delimiter = ',', default_value = "json,markdown")]
        formats: Vec<String>,
    },
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Commands::Verify { id } => verify::run(&id),
        Commands::Fixtures { action } => match action {
            FixtureAction::Digest => fixtures::digest_all(),
        },
        Commands::Parity { action } => match action {
            ParityAction::Inventory { reference } => parity::inventory(&reference),
            ParityAction::Report { formats } => parity::report(&formats),
        },
        Commands::Licenses => {
            release::verify_license()?;
            println!(
                "license_decision={} (see LICENSE)",
                env!("CARGO_PKG_LICENSE")
            );
            println!("workspace_crates={}", env!("CARGO_PKG_LICENSE"));
            Ok(())
        }
        Commands::R1Evidence => {
            r1_gates::write_r1_evidence()?;
            r1_gates::update_traceability()
        }
        Commands::R2Evidence => f6_gates::write_r2_evidence(),
        Commands::R3Evidence => f9_gates::write_r3_evidence(),
        Commands::R4Evidence => release::write_r4_evidence(),
        Commands::R5Evidence => volts_parity::write_r5_evidence(),
        Commands::R4ReleaseBundle => release::r4_release_bundle(),
    }
}
