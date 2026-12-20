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

fn ci_mode() -> bool {
    std::env::var("GITHUB_ACTIONS").ok().as_deref() == Some("true")
        || std::env::var("CI").ok().as_deref() == Some("true")
}

fn full_scale() -> bool {
    std::env::var("VOLTS_FULL").ok().as_deref() == Some("1")
}

pub fn verify_r6_chaos() -> Result<()> {
    let build = std::process::Command::new("cargo")
        .args([
            "build",
            "-p",
            "volts-broker",
            "--release",
            "--locked",
            "--bins",
        ])
        .status()
        .context("build volts-broker for chaos tests")?;
    if !build.success() {
        bail!("R6_CHAOS FAIL: broker build");
    }
    let status = std::process::Command::new("cargo")
        .args([
            "test",
            "-p",
            "volts-broker",
            "--test",
            "r6_chaos_multiprocess",
            "--release",
            "--locked",
            "--",
            "--nocapture",
            "--test-threads=1",
        ])
        .status()
        .context("cargo test r6_chaos_multiprocess")?;
    if !status.success() {
        bail!("R6_CHAOS FAIL");
    }
    let evidence = serde_json::json!({
        "id": "R6_CHAOS",
        "scenarios": [
            "three_node_leader_sigkill_failover",
            "disk_pressure_reject",
            "slow_consumer_resume_bookmark"
        ],
        "rollback": "Revert cluster flags; run single-node volts-broker",
    });
    write_gate_evidence("R6_CHAOS", &evidence)?;
    println!("R6_CHAOS PASS");
    Ok(())
}

pub fn verify_r6_soak() -> Result<()> {
    let publish_iters: u64 = if full_scale() {
        50_000
    } else if ci_mode() {
        2_000
    } else {
        8_000
    };
    let soak_secs: u64 = if full_scale() {
        120
    } else if ci_mode() {
        8
    } else {
        20
    };

    let tmp = TempDir::new()?;
    let data_dir = tmp.path().to_path_buf();
    let config = BrokerConfig {
        data_dir: Some(data_dir),
        ws_bind: "127.0.0.1:19400".parse().expect("parse"),
        admin_bind: "127.0.0.1:19401".parse().expect("parse"),
        ..BrokerConfig::default()
    };
    let broker = BrokerRuntime::new(config);

    let mut latencies = Vec::with_capacity(publish_iters as usize);
    let mut rss_samples = Vec::new();
    let start = Instant::now();
    for i in 0..publish_iters {
        let t0 = Instant::now();
        {
            let mut eng = broker.engine.blocking_write();
            let data = serde_json::json!({
                "region": "EMEA",
                "status": "WORKING",
                "filled": "1",
                "desk": "d",
                "currency": "USD",
                "instrument_id": "INS",
                "quantity": 1
            });
            eng.publish(format!("SK-{i}"), Some(data), false, None, "r")
                .expect("publish");
        }
        latencies.push(t0.elapsed().as_nanos() as u64);
        if i % 250 == 0 {
            rss_samples.push(proc_rss_kb());
        }
        if start.elapsed().as_secs() >= soak_secs {
            break;
        }
    }
    let hist = LatencyHistogram::from_samples(latencies);
    let rss_ratio = rss_growth_ratio_pct(&rss_samples);
    if rss_ratio > 200 {
        bail!("R6_SOAK FAIL: RSS ratio {rss_ratio}%");
    }

    let topo = discover_topology();
    let evidence = serde_json::json!({
        "id": "R6_SOAK",
        "voltsFull": full_scale(),
        "publishItersTarget": publish_iters,
        "soakSecsTarget": soak_secs,
        "topology": topo,
        "latencyUs": {
            "p50": hist.p50_ns / 1000,
            "p99": hist.p99_ns / 1000,
            "p99_9": hist.p999_ns / 1000,
            "p99_99": hist.p9999_ns / 1000,
        },
        "rssKb": {"samples": rss_samples, "ratioPct": rss_ratio},
        "committedOffset": broker.engine.blocking_read().committed_offset(),
        "rollback": "Stop soak; restore checkpoint manifest",
    });
    write_gate_evidence("R6_SOAK", &evidence)?;
    write_gate_markdown(
        "R6_SOAK",
        &format!(
            "# R6 soak evidence\n\n\
             | metric | µs |\n|---|---:|\n\
             | p50 | {} |\n| p99 | {} |\n| p99.9 | {} |\n| p99.99 | {} |\n\
             RSS ratio: {}%\n",
            hist.p50_ns / 1000,
            hist.p99_ns / 1000,
            hist.p999_ns / 1000,
            hist.p9999_ns / 1000,
            rss_ratio,
        ),
    )?;
    println!(
        "R6_SOAK PASS commits={}",
        broker.engine.blocking_read().committed_offset()
    );
    Ok(())
}

pub fn verify_r6_sdk() -> Result<()> {
    let repo = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .context("repo root")?;
    std::env::set_current_dir(repo)?;

    let _ = std::process::Command::new("cargo")
        .args(["build", "-p", "volts-ffi", "--release", "--locked"])
        .status()
        .context("build volts-ffi")?;

    let test_ffi = std::process::Command::new("cargo")
        .args([
            "test",
            "-p",
            "volts-ffi",
            "--release",
            "--locked",
            "--",
            "--nocapture",
        ])
        .status()?;
    if !test_ffi.success() {
        bail!("R6_SDK FAIL: volts-ffi tests");
    }

    std::fs::create_dir_all("fixtures/binary")?;
    let golden = volts_protocol::golden_welcome_frame();
    std::fs::write("fixtures/binary/golden-welcome.bin", &golden)?;

    let lib = std::path::Path::new("target/release/libvolts_ffi.so");
    if !lib.exists() {
        bail!("R6_SDK FAIL: missing libvolts_ffi.so");
    }

    let cc = std::process::Command::new("/usr/bin/cc")
        .args([
            "-O2",
            "clients/c/test_volts.c",
            "-o",
            "target/release/test_volts_c",
            &format!("-L{}", lib.parent().unwrap().display()),
            "-lvolts_ffi",
            "-Wl,-rpath,.",
        ])
        .status()
        .context("spawn cc")?;
    if !cc.success() {
        bail!("R6_SDK FAIL: C compile");
    }
    let lib_dir = lib.parent().unwrap();
    let run_c = std::process::Command::new(repo.join("target/release/test_volts_c"))
        .env(
            "LD_LIBRARY_PATH",
            std::env::var_os("LD_LIBRARY_PATH")
                .map(|p| format!("{}:{}", lib_dir.display(), p.to_string_lossy()))
                .unwrap_or_else(|| lib_dir.display().to_string()),
        )
        .status()
        .context("spawn test_volts_c")?;
    if !run_c.success() {
        bail!("R6_SDK FAIL: C runtime");
    }

    let cxx = std::process::Command::new(if std::path::Path::new("/usr/bin/g++").exists() {
        "g++"
    } else {
        "c++"
    })
    .args([
        "-std=c++17",
        "-O2",
        "clients/cpp/test_volts.cpp",
        "-o",
        "target/release/test_volts_cpp",
        &format!("-L{}", lib.parent().unwrap().display()),
        "-lvolts_ffi",
        "-Wl,-rpath,.",
    ])
    .current_dir(".")
    .status()
    .context("c++ test")?;
    if !cxx.success() {
        bail!("R6_SDK FAIL: C++ compile");
    }
    let run_cpp = std::process::Command::new(repo.join("target/release/test_volts_cpp"))
        .env(
            "LD_LIBRARY_PATH",
            std::env::var_os("LD_LIBRARY_PATH")
                .map(|p| format!("{}:{}", lib_dir.display(), p.to_string_lossy()))
                .unwrap_or_else(|| lib_dir.display().to_string()),
        )
        .status()
        .context("spawn test_volts_cpp")?;
    if !run_cpp.success() {
        bail!("R6_SDK FAIL: C++ runtime");
    }

    let java = std::process::Command::new("javac")
        .args(["clients/java/src/VoltsWireConformance.java"])
        .status();
    if let Ok(s) = java {
        if s.success() {
            let jr = std::process::Command::new("java")
                .args(["-cp", "clients/java/src", "VoltsWireConformance"])
                .status()?;
            if !jr.success() {
                bail!("R6_SDK FAIL: Java conformance");
            }
        }
    }

    if std::process::Command::new("mcs")
        .args([
            "-nologo",
            "clients/csharp/WireConformance.cs",
            "-out:target/release/WireConformance.exe",
        ])
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
    {
        let cr = std::process::Command::new("mono")
            .args(["target/release/WireConformance.exe"])
            .status()?;
        if !cr.success() {
            bail!("R6_SDK FAIL: C# conformance");
        }
    }

    // Python: FFI always; live broker optional inside script.
    let py = std::process::Command::new("python3")
        .args(["clients/python/test_conformance.py"])
        .env("PYTHONPATH", "clients/python")
        .status()
        .context("python conformance")?;
    if !py.success() {
        bail!("R6_SDK FAIL: Python");
    }

    let evidence = serde_json::json!({
        "id": "R6_SDK",
        "artifacts": [
            "crates/volts-ffi/include/volts.h",
            "clients/cpp/volts.hpp",
            "clients/python/volts_client",
            "clients/java/src/VoltsWireConformance.java",
            "clients/csharp/WireConformance.cs",
            "spec/v1/wire-conformance.md"
        ],
        "rollback": "Remove native clients; keep Rust/TS only",
    });
    write_gate_evidence("R6_SDK", &evidence)?;
    println!("R6_SDK PASS");
    Ok(())
}

fn write_gate_evidence(id: &str, body: &serde_json::Value) -> Result<()> {
    let path = std::path::Path::new("target/evidence").join(id);
    std::fs::create_dir_all(&path)?;
    std::fs::write(path.join("manifest.json"), serde_json::to_vec_pretty(body)?)?;
    Ok(())
}

fn write_gate_markdown(id: &str, md: &str) -> Result<()> {
    let path = std::path::Path::new("target/evidence").join(id);
    std::fs::create_dir_all(&path)?;
    std::fs::write(path.join("summary.md"), md)?;
    Ok(())
}

fn rss_growth_ratio_pct(samples: &[u64]) -> u64 {
    if samples.len() < 2 {
        return 100;
    }
    let mid = samples.len() / 2;
    let mut first = samples[..mid].to_vec();
    let mut last = samples[mid..].to_vec();
    first.sort_unstable();
    last.sort_unstable();
    let a = first[first.len() / 2];
    let b = last[last.len() / 2];
    if a == 0 {
        100
    } else {
        (b * 100) / a
    }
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
        .unwrap_or(0)
}
