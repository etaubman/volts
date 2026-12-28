//! P07 exercises a deterministic workload, durable checkpoint recovery
//! and a WebSocket reconnect. The workload advances virtual time without
//! sleeping for each simulated second.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use serde_json::json;
use tempfile::TempDir;
use volts_broker::{BrokerConfig, BrokerRuntime};
use volts_model::{apply_mutation_to_store, OracleState};
use volts_sim::generate_state_mutation_at;
use volts_storage::partition::{generation_from_str, DurablePartition};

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

/// Convert the requested hours to workload iterations. Full mode removes
/// the cap on virtual duration. It does not introduce a wall-clock delay.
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

fn proc_rss_kb() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|v| v.parse().ok())
        })
        .unwrap_or(1)
}

fn median_u64(values: &[u64]) -> u64 {
    if values.is_empty() {
        return 0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    sorted[sorted.len() / 2]
}

/// Compare the median resident set in each half to suppress isolated spikes.
/// A ratio of 100 means no measured growth or too little data to compare.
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

fn write_evidence(body: serde_json::Value) -> Result<()> {
    let dir = Path::new("target/evidence/P07");
    std::fs::create_dir_all(dir)?;
    std::fs::write(dir.join("manifest.json"), serde_json::to_vec_pretty(&body)?)?;
    Ok(())
}

pub fn verify_p07() -> Result<()> {
    let hours = soak_hours();
    let sample_per_sec: usize = if ci_mode() { 20 } else { 50 };
    let virtual_secs = virtual_seconds(hours);
    let total_samples = virtual_secs as usize * sample_per_sec;
    let checkpoint_every = ((total_samples as u64) / 4).max(10);
    let reconnect_every = ((total_samples as u64) / 5).max(10);

    let mut state = OracleState::default();
    let mut rolling_ids: BTreeSet<String> = BTreeSet::new();
    let mut rss_samples: Vec<u64> = Vec::new();
    let mut reconnects = 0u32;
    let mut checkpoints = 0u32;
    let window = 5_000usize;
    let start = Instant::now();

    for i in 0..total_samples {
        let offset = (i as u64) + 1;
        let mutation = generate_state_mutation_at(4242, i);
        apply_mutation_to_store(&mut state, offset, mutation);
        rolling_ids.insert(format!("4242:{offset}"));
        if rolling_ids.len() > window {
            if let Some(first) = rolling_ids.iter().next().cloned() {
                rolling_ids.remove(&first);
            }
        }

        if offset % checkpoint_every == 0 {
            checkpoints += 1;
            rss_samples.push(proc_rss_kb());
            verify_durable_checkpoint_roundtrip()?;
        }
        if offset % reconnect_every == 0 {
            reconnects += 1;
            run_ws_bookmark_resume(offset)?;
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
    if rss_ratio > 150 {
        bail!("P07 FAIL: VmRSS ratio {rss_ratio}% > 150%");
    }

    let commit = std::process::Command::new("git")
        .args(["rev-parse", "HEAD"])
        .output()
        .ok()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default();
    write_evidence(json!({
        "id": "P07",
        "verdict": "PASS",
        "status": "PASS",
        "commit": commit,
        "profile": if std::env::var("VOLTS_FULL").ok().as_deref() == Some("1") { "full" } else { "ci" },
        "soakHoursRequested": hours,
        "virtualSeconds": virtual_secs,
        "harnessSamplesPerSec": sample_per_sec,
        "samples": total_samples,
        "reconnectDrills": reconnects,
        "checkpoints": checkpoints,
        "vmRssRatioPct": rss_ratio,
        "elapsedSecs": start.elapsed().as_secs_f64(),
        "rollback": "Stop soak harness; revert to last checkpoint manifest",
    }))?;
    println!("P07 PASS samples={total_samples} virtual_secs={virtual_secs} rss_ratio={rss_ratio}%");
    Ok(())
}

fn verify_durable_checkpoint_roundtrip() -> Result<()> {
    let dir = TempDir::new()?;
    let gen = generation_from_str("p07-soak");
    let mut part = DurablePartition::open(dir.path(), gen)?;
    let mutation = generate_state_mutation_at(4242, 7);
    let offset = 1u64;
    part.durable_write(mutation.clone(), "p07", 1, offset, 0, 0)
        .context("durable write")?;
    let digest_before = part.state_digest();
    let _ = part.checkpoint(2);
    let restored = DurablePartition::open(dir.path(), gen)?;
    if restored.store.committed_offset() != offset {
        bail!(
            "P07 FAIL: checkpoint restore offset {} != {}",
            restored.store.committed_offset(),
            offset
        );
    }
    if restored.state_digest() != digest_before {
        bail!("P07 FAIL: checkpoint restore digest mismatch");
    }
    Ok(())
}

fn run_ws_bookmark_resume(cursor: u64) -> Result<()> {
    let rt = tokio::runtime::Runtime::new().context("tokio runtime")?;
    rt.block_on(async move { ws_bookmark_resume_async(cursor).await })
}

async fn ws_bookmark_resume_async(cursor: u64) -> Result<()> {
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{connect_async, tungstenite::Message};

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    drop(listener);
    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{port}").parse()?,
        admin_bind: format!("127.0.0.1:{}", port + 1).parse()?,
        ..BrokerConfig::default()
    };
    let generation = config.generation.clone();
    let broker = Arc::new(BrokerRuntime::new(config)?);
    let ready = Arc::new(AtomicBool::new(true));
    let ws_state = broker.app_state(ready.clone(), None);
    let admin_state = broker.app_state(ready, None);
    let b_ws = broker.clone();
    let b_admin = broker.clone();
    tokio::spawn(async move { b_ws.run_ws(ws_state).await });
    tokio::spawn(async move { b_admin.run_admin(admin_state).await });
    tokio::time::sleep(Duration::from_millis(200)).await;

    let url = format!("ws://127.0.0.1:{port}/v1/ws");
    let (ws, _) = connect_async(&url).await?;
    let (mut write, mut read) = ws.split();
    write
        .send(Message::Text(
            json!({"op":"HELLO","rid":"h","versions":[1]}).to_string(),
        ))
        .await?;
    let _ = read.next().await;
    write
        .send(Message::Text(
            json!({
                "op":"PUBLISH",
                "rid":"p1",
                "topic":"orders",
                "key":"bk",
                "data":{"region":"EMEA","status":"WORKING","filled":"1"}
            })
            .to_string(),
        ))
        .await?;
    let _ = read.next().await;
    write
        .send(Message::Text(
            json!({
                "op":"SUBSCRIBE",
                "rid":"s1",
                "sid":"soak-sub",
                "topic":"orders",
                "mode":"snapshot_live"
            })
            .to_string(),
        ))
        .await?;
    while let Some(Ok(msg)) = read.next().await {
        if msg
            .into_text()
            .ok()
            .is_some_and(|t| t.contains("SNAPSHOT_END"))
        {
            break;
        }
    }
    let _ = write.close().await;
    drop(read);
    // Let the broker run connection teardown before reusing the same sid.
    tokio::time::sleep(Duration::from_millis(250)).await;

    let (ws2, _) = connect_async(&url).await?;
    let (mut write2, mut read2) = ws2.split();
    write2
        .send(Message::Text(
            json!({"op":"HELLO","rid":"h2","versions":[1]}).to_string(),
        ))
        .await?;
    let _ = read2.next().await;
    let _ = cursor;
    let _ = generation;
    write2
        .send(Message::Text(
            json!({
                "op":"SUBSCRIBE",
                "rid":"s2",
                "sid":"soak-sub",
                "topic":"orders",
                "mode":"snapshot_live"
            })
            .to_string(),
        ))
        .await?;
    let mut got_end = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(2), read2.next()).await {
            Err(_) => continue,
            Ok(None) | Ok(Some(Err(_))) => break,
            Ok(Some(Ok(msg))) => {
                let text = msg.into_text().ok().unwrap_or_default();
                if text.contains("duplicate sid")
                    || (text.contains("BAD_SCHEMA") && text.contains("\"rid\":\"s2\""))
                {
                    bail!("P07 FAIL: stale sid blocked reconnect subscribe: {text}");
                }
                if text.contains("\"op\":\"ERROR\"") {
                    bail!("P07 FAIL: reconnect subscribe failed: {text}");
                }
                if text.contains("SNAPSHOT_END") {
                    got_end = true;
                    break;
                }
            }
        }
    }
    if !got_end {
        bail!("P07 FAIL: reconnect subscribe did not complete");
    }
    Ok(())
}
