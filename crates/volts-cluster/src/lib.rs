//! In-process fault scenarios and versioned cluster metadata for Volts.
//!
//! [`ClusterSim`] drives three Raft models against a seeded message queue
//! and temporary partition directories. [`verify_v23`] checks fault and
//! membership scenarios. [`verify_x13`] runs a separate two-site model
//! with virtual time and an asynchronous backlog.
//!
//! These gates test the models. Broker log shipping, leadership fencing,
//! process recovery and deployment-specific failover need their own
//! integration checks.

pub mod fault;
pub mod gates;
pub mod metadata;
pub mod multisite;
pub mod persist;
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
