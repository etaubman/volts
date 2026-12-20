use anyhow::{bail, Result};
use volts_model::{Filter, PartitionOracle};
use volts_sim::generate_state_mutations;

/// V03 oracle reconciliation + wire delivery evidence via `tests/ws_smoke.rs`.
pub async fn verify_v03() -> Result<()> {
    let events = std::env::var("VOLTS_V03_EVENTS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(100_000);

    let mutations = generate_state_mutations(42, events);
    let filter = Filter::parse("/region = 'EMEA' AND /status = 'WORKING'")?;
    let mut full = PartitionOracle::new(Filter::match_all());
    let mut filtered = PartitionOracle::new(filter);
    let mut full_count = 0usize;
    let mut filtered_count = 0usize;
    for mutation in &mutations {
        let offset = full.state().committed_offset() + 1;
        full_count += full.commit(offset, mutation.clone())?.len();
        let offset = filtered.state().committed_offset() + 1;
        filtered_count += filtered.commit(offset, mutation.clone())?.len();
    }
    if full_count == 0 || filtered_count == 0 {
        bail!("V03 FAIL: oracle produced empty transition stream");
    }
    if full_count < filtered_count {
        bail!("V03 FAIL: filtered stream larger than full feed");
    }
    Ok(())
}
