//! R5 C01–C05 verification gates.

use anyhow::Result;

pub fn verify_gate(id: &str) -> Result<()> {
    match id {
        "C01" => volts_parity::verify_c01(),
        "C02" => volts_parity::verify_c02(),
        "C03" => volts_parity::verify_c03(),
        "C04" => volts_parity::verify_c04(),
        "C05" => volts_parity::verify_c05(),
        other => anyhow::bail!("unknown C gate {other}"),
    }
}
