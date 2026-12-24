//! Storage upgrade rehearsal (V24) and scaled workload checks (P07).
//!
//! The gates produce separate evidence so a reader can distinguish
//! reopening durable state from processing a simulated workload. P07’s
//! virtual duration describes the input workload. Use the recorded elapsed
//! time when reporting actual run duration.

pub mod soak;
pub mod trace_audit;
pub mod upgrade;

pub use soak::verify_p07;
pub use upgrade::verify_v24;

/// Run the workload check only after the upgrade rehearsal succeeds.
pub fn verify_v24_with_p07() -> anyhow::Result<()> {
    verify_v24()?;
    verify_p07()?;
    Ok(())
}
