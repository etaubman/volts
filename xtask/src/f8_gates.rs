use anyhow::bail;

pub fn verify_gate(id: &str) -> anyhow::Result<()> {
    match id {
        "V20" => volts_views::verify_v20().map_err(|e| anyhow::anyhow!(e)),
        "P06" => volts_views::verify_p06().map_err(|e| anyhow::anyhow!(e)),
        other => bail!("unknown f8 gate {other}"),
    }
}
