//! Volts cluster coordination, fault harness, and V23 gates (F10).

pub mod fault;
pub mod gates;
pub mod metadata;
pub mod multisite;
pub mod sim;

pub use fault::{FaultStats, LinkFaultConfig, SeededRng, SimNetwork};
pub use metadata::ClusterMetadata;
pub use sim::ClusterSim;

pub fn verify_v23() -> anyhow::Result<()> {
    gates::verify_v23_full()
}

pub fn verify_x13() -> anyhow::Result<()> {
    multisite::verify_x13_lab()
}
