//! R5 C01–C07 verification gates.

use anyhow::Result;

pub fn verify_gate(id: &str) -> Result<()> {
    match id {
        "C01" => volts_parity::verify_c01(),
        "C02" => volts_parity::verify_c02(),
        "C03" => volts_parity::verify_c03(),
        "C04" => volts_parity::verify_c04(),
        "C05" => volts_parity::verify_c05(),
        "C06" => volts_parity::verify_c06(),
        "C07" => volts_parity::verify_c07(),
        other => anyhow::bail!("unknown C gate {other}"),
    }
}

pub fn verify_g_gate(id: &str) -> Result<()> {
    match id {
        "G01" => volts_parity::verify_g01(),
        "G02" => volts_parity::verify_g02(),
        "G03" => volts_parity::verify_g03(),
        "G04" => volts_parity::verify_g04(),
        "G05" => volts_parity::verify_g05(),
        "G06" => volts_parity::verify_g06(),
        other => anyhow::bail!("unknown G gate {other}"),
    }
}

pub fn verify_u08() -> Result<()> {
    volts_parity::verify_u08()
}
