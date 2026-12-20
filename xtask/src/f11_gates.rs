use anyhow::Result;

pub fn verify_gate(id: &str) -> Result<()> {
    match id {
        "V24" => volts_qualify::verify_v24(),
        "P07" => volts_qualify::verify_p07(),
        other => anyhow::bail!("unknown f11 gate {other}"),
    }
}
