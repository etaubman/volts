//! F11 qualification gates: V24 and P07.

pub mod soak;
pub mod trace_audit;
pub mod upgrade;

pub use soak::verify_p07;
pub use upgrade::verify_v24;

pub fn verify_v24_with_p07() -> anyhow::Result<()> {
    verify_v24()?;
    verify_p07()?;
    Ok(())
}
