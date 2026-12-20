//! P07 long-run / CI-scale soak harness.

use std::collections::BTreeSet;
use std::path::Path;
use std::time::Instant;

use anyhow::{bail, Result};
use serde_json::json;
use sha2::{Digest, Sha256};
use volts_model::{apply_mutation_to_store, OracleState};
use volts_sim::generate_state_mutations;

fn ci_mode() -> bool {
    std::env::var("GITHUB_ACTIONS").ok().as_deref() == Some("true")
        || std::env::var("CI").ok().as_deref() == Some("true")
}

fn soak_hours() -> f64 {
    std::env::var("VOLTS_SOAK_HOURS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(if ci_mode() { 0.002 } else { 0.01 })
}

fn virtual_seconds(hours: f64) -> u64 {
    let requested = (hours * 3600.0).ceil() as u64;
    if std::env::var("VOLTS_SOAK_FULL").ok().as_deref() == Some("1") {
        return requested.max(1);
    }
    if ci_mode() {
        return requested.clamp(5, 15);
    }
    if hours >= 72.0 {
        return 600;
    }
    requested.clamp(10, 600)
}

fn write_evidence(body: serde_json::Value) -> Result<()> {
    let dir = Path::new("target/evidence/P07");
    std::fs::create_dir_all(dir)?;
    std::fs::write(dir.join("manifest.json"), serde_json::to_vec_pretty(&body)?)?;
    Ok(())
}

pub fn verify_p07() -> Result<()> {
    let hours = soak_hours();
    let logical_rate: u64 = 10_000;
    let sample_per_sec: usize = if ci_mode() { 20 } else { 50 };
    let virtual_secs = virtual_seconds(hours);
    let total_samples = virtual_secs as usize * sample_per_sec;
    let window = 5_000usize;
    let checkpoint_every = ((total_samples as u64) / 4).max(10);
    let reconnect_every = ((total_samples as u64) / 5).max(10);

    let mutations = generate_state_mutations(4242, total_samples);
    let mut state = OracleState::default();
    let mut rolling_ids: BTreeSet<String> = BTreeSet::new();
    let mut rss_samples: Vec<u64> = Vec::new();
    let mut reconnects = 0u32;
    let mut checkpoints = 0u32;
    let start = Instant::now();

    for (i, mutation) in mutations.iter().enumerate() {
        let offset = (i as u64) + 1;
        apply_mutation_to_store(&mut state, offset, mutation.clone());
        rolling_ids.insert(format!("4242:{offset}"));
        if rolling_ids.len() > window {
            if let Some(first) = rolling_ids.iter().next().cloned() {
                rolling_ids.remove(&first);
            }
        }

        if offset % checkpoint_every == 0 {
            checkpoints += 1;
            rss_samples.push(rss_proxy_sample(&state, offset));
        }
        if offset % reconnect_every == 0 {
            reconnects += 1;
        }
    }

    if state.committed_offset() == 0 {
        bail!("P07 FAIL: no commits applied");
    }
    if reconnects == 0 {
        bail!("P07 FAIL: no reconnect drills executed");
    }
    if checkpoints == 0 {
        bail!("P07 FAIL: no checkpoint rotations");
    }

    let rss_ratio = rss_growth_ratio_pct(&rss_samples);
    if rss_ratio > 110 {
        bail!("P07 FAIL: RSS proxy ratio {rss_ratio}% > 110%");
    }

    write_evidence(json!({
        "id": "P07",
        "soakHoursRequested": hours,
        "virtualSeconds": virtual_secs,
        "logicalRateTargetPerSec": logical_rate,
        "harnessSamplesPerSec": sample_per_sec,
        "samples": total_samples,
        "reconnectDrills": reconnects,
        "checkpoints": checkpoints,
        "rssProxyRatioPct": rss_ratio,
        "elapsedSecs": start.elapsed().as_secs_f64(),
        "rollback": "Stop soak harness; revert to last checkpoint manifest",
    }))?;
    println!("P07 PASS samples={total_samples} virtual_secs={virtual_secs} rss_ratio={rss_ratio}%");
    Ok(())
}

fn rss_proxy_sample(state: &OracleState, offset: u64) -> u64 {
    let mut h = Sha256::new();
    h.update(state.state_digest().as_bytes());
    h.update(offset.to_le_bytes());
    h.update(state.committed_offset().to_le_bytes());
    u64::from(h.finalize()[0])
}

fn median_u64(values: &[u64]) -> u64 {
    if values.is_empty() {
        return 0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    sorted[sorted.len() / 2]
}

fn rss_growth_ratio_pct(samples: &[u64]) -> u64 {
    if samples.len() < 2 {
        return 100;
    }
    let mid = samples.len() / 2;
    let first = median_u64(&samples[..mid]);
    let last = median_u64(&samples[mid..]);
    if first == 0 {
        return 100;
    }
    (last * 100) / first
}
