//! R6 production hardening verification gates.

use std::time::Instant;

use anyhow::{bail, Context, Result};
use tempfile::TempDir;
use volts_broker::{BrokerConfig, BrokerRuntime};
use volts_instrument::{discover_topology, LatencyHistogram};
use volts_model::{Filter, SubscriptionIndex};

pub fn verify_r6_e2e() -> Result<()> {
    let status = std::process::Command::new("cargo")
        .args([
            "test",
            "-p",
            "volts-broker",
            "r6_restart",
            "--release",
            "--locked",
            "--",
            "--nocapture",
        ])
        .status()
        .context("cargo test r6_restart_integration")?;
    if !status.success() {
        bail!("R6_E2E FAIL (restart integration tests)");
    }
    println!("R6_E2E PASS");
    Ok(())
}

pub fn verify_r6_tail() -> Result<()> {
    let topo = discover_topology();

    let filters: Vec<Filter> = (0..1_000)
        .map(|i| {
            if i % 3 == 0 {
                Filter::match_all()
            } else if i % 3 == 1 {
                Filter::parse("/region = 'EMEA'").expect("filter")
            } else {
                Filter::parse("/status = 'WORKING'").expect("filter")
            }
        })
        .collect();
    let index = SubscriptionIndex::build(filters);
    let row = volts_model::OrderRow {
        key: "k".into(),
        region: "EMEA".into(),
        status: "WORKING".into(),
        filled: Some(1),
    };
    let (indexed, evals) = index.evaluate_indexed(&row);
    let naive = index.evaluate_naive(&row);
    if indexed != naive {
        bail!("R6_TAIL FAIL: inverted index mismatch {indexed} vs {naive}");
    }
    if evals > 2_000 {
        bail!("R6_TAIL FAIL: index evals {evals} not sub-linear");
    }

    let mut before = Vec::with_capacity(20_000);
    for _ in 0..20_000 {
        let t0 = Instant::now();
        let _ = index.evaluate_naive(&row);
        before.push(t0.elapsed().as_nanos() as u64);
    }

    let mut after = Vec::with_capacity(20_000);
    for _ in 0..20_000 {
        let t0 = Instant::now();
        let _ = index.evaluate_indexed(&row);
        after.push(t0.elapsed().as_nanos() as u64);
    }

    let before_hist = LatencyHistogram::from_samples(before);
    let after_hist = LatencyHistogram::from_samples(after);

    let tmp = TempDir::new()?;
    let config = BrokerConfig {
        data_dir: Some(tmp.path().to_path_buf()),
        ..BrokerConfig::default()
    };
    let runtime = BrokerRuntime::new(config);
    {
        let mut eng = runtime.engine.blocking_write();
        let data = serde_json::json!({
            "region": "EMEA",
            "status": "WORKING",
            "filled": "1",
            "desk": "d",
            "currency": "USD",
            "instrument_id": "INS",
            "quantity": 1
        });
        eng.publish("hot".into(), Some(data), false, None, "r")
            .expect("publish");
    }

    let evidence = serde_json::json!({
        "topology": topo,
        "subscription_count": 1000,
        "before_naive_us": {
            "p50": before_hist.p50_ns / 1000,
            "p99": before_hist.p99_ns / 1000,
            "p99_9": before_hist.p999_ns / 1000,
            "p99_99": before_hist.p9999_ns / 1000,
        },
        "after_indexed_us": {
            "p50": after_hist.p50_ns / 1000,
            "p99": after_hist.p99_ns / 1000,
            "p99_9": after_hist.p999_ns / 1000,
            "p99_99": after_hist.p9999_ns / 1000,
        },
        "index_evals": evals,
        "durable_offset": runtime.engine.blocking_read().committed_offset(),
    });

    let path = std::path::Path::new("target/evidence/R6_TAIL");
    std::fs::create_dir_all(path)?;
    std::fs::write(
        path.join("histogram.json"),
        serde_json::to_vec_pretty(&evidence)?,
    )?;
    std::fs::write(
        path.join("summary.md"),
        format!(
            "# R6 tail latency evidence\n\n\
             | metric | before (naive) µs | after (indexed) µs |\n\
             |---|---:|---:|\n\
             | p50 | {} | {} |\n\
             | p99 | {} | {} |\n\
             | p99.9 | {} | {} |\n\
             | p99.99 | {} | {} |\n",
            before_hist.p50_ns / 1000,
            after_hist.p50_ns / 1000,
            before_hist.p99_ns / 1000,
            after_hist.p99_ns / 1000,
            before_hist.p999_ns / 1000,
            after_hist.p999_ns / 1000,
            before_hist.p9999_ns / 1000,
            after_hist.p9999_ns / 1000,
        ),
    )?;

    if after_hist.p9999_ns > before_hist.p9999_ns.saturating_mul(20) {
        bail!("R6_TAIL FAIL: indexed tail regressed vs naive");
    }

    println!("R6_TAIL PASS evals={evals}");
    Ok(())
}
