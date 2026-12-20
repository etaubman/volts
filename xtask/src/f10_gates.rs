use anyhow::Result;

pub fn verify_gate(id: &str) -> Result<()> {
    match id {
        "V23" => volts_cluster::verify_v23(),
        _ => anyhow::bail!("unknown f10 gate {id}"),
    }
}
