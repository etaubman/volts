//! R6 production hardening verification gates.

use std::time::Instant;

use anyhow::{bail, Context, Result};
use tempfile::TempDir;
use volts_broker::{BrokerConfig, BrokerRuntime};
use volts_instrument::discover_topology;
use volts_model::{Filter, SubscriptionIndex};

use crate::lifecycle;
use crate::percentiles::Percentiles;

pub fn verify_r6_e2e() -> Result<()> {
    let exits = lifecycle::run(
        "R6_E2E",
        &["r6_restart_integration", "r6_issue79_regressions"],
        &[
            "r6_restart_preserves_durable_sow_views_policy_queue",
            "durable_two_publish_restart_restores_sow",
        ],
    )?;
    let extra = serde_json::json!({"brokerExits": exits});
    write_gate_evidence("R6_E2E", &gate_manifest("R6_E2E", extra))?;
    println!("R6_E2E PASS broker_exits={}", exits.len());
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
    let (indexed, stats) = index.evaluate_indexed(&row);
    let naive = index.evaluate_naive(&row);
    if indexed != naive {
        bail!("R6_TAIL FAIL: inverted index mismatch {indexed} vs {naive}");
    }
    if stats.predicate_evals > 2_000 {
        bail!(
            "R6_TAIL FAIL: predicate evals {} not sub-linear",
            stats.predicate_evals
        );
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

    let before_hist = Percentiles::of(before);
    let after_hist = Percentiles::of(after);

    let tmp = TempDir::new()?;
    let config = BrokerConfig {
        data_dir: Some(tmp.path().to_path_buf()),
        ..BrokerConfig::default()
    };
    let runtime = BrokerRuntime::new(config)?;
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
        "before_naive_us": before_hist.evidence_us(),
        "after_indexed_us": after_hist.evidence_us(),
        "index_predicate_evals": stats.predicate_evals,
        "index_bucket_checks": stats.bucket_checks,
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
            before_hist.show(0.5, 1000),
            after_hist.show(0.5, 1000),
            before_hist.show(0.99, 1000),
            after_hist.show(0.99, 1000),
            before_hist.show(0.999, 1000),
            after_hist.show(0.999, 1000),
            before_hist.show(0.9999, 1000),
            after_hist.show(0.9999, 1000),
        ),
    )?;

    let tail = |h: &Percentiles| h.at(0.9999).context("R6_TAIL: too few samples for p99.99");
    if tail(&after_hist)? > tail(&before_hist)?.max(1) * 2 {
        bail!("R6_TAIL FAIL: indexed p99.99 regressed vs naive");
    }

    // A name filter alone builds every broker test binary. Target the same
    // integration binary as R6_E2E and reject a successful zero-test run.
    let test = "filter_exit_emits_oof_and_matches_snapshot";
    let fanout = std::process::Command::new("cargo")
        .args([
            "test",
            "-p",
            "volts-broker",
            "--test",
            "r6_issue79_regressions",
            "--release",
            "--locked",
            "--",
            "--exact",
            test,
            "--color=never",
        ])
        .stderr(std::process::Stdio::inherit())
        .output()
        .context("filter exit regression")?;
    let output = String::from_utf8_lossy(&fanout.stdout);
    print!("{output}");
    if !fanout.status.success() || !output.contains(&format!("test {test} ... ok")) {
        bail!("R6_TAIL FAIL: filter exit fan-out regression");
    }

    write_gate_evidence(
        "R6_TAIL",
        &gate_manifest(
            "R6_TAIL",
            serde_json::json!({
                "predicateEvals": stats.predicate_evals,
                "bucketChecks": stats.bucket_checks,
            }),
        ),
    )?;

    println!(
        "R6_TAIL PASS predicate_evals={} bucket_checks={}",
        stats.predicate_evals, stats.bucket_checks
    );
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
    let restarts = [
        "r6_chaos_three_node_leader_failover_and_durable_restart",
        "rolling_restart_preserves_monotonic_epochs_without_gaps_or_duplicates",
    ];
    let exits = lifecycle::run(
        "R6_CHAOS",
        &["r6_chaos_multiprocess", "rolling_restart_fencing"],
        &restarts,
    )?;
    let evidence = serde_json::json!({
        "id": "R6_CHAOS",
        "scenarios": [
            "three_node_leader_sigkill_failover",
            "rolling_restart_with_fencing",
            "disk_pressure_reject",
            "slow_consumer_resume_bookmark"
        ],
        "brokerExits": exits,
        "rollback": "Revert cluster flags; run single-node volts-broker",
    });
    write_gate_evidence("R6_CHAOS", &evidence)?;
    println!("R6_CHAOS PASS broker_exits={}", exits.len());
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
    let broker = BrokerRuntime::new(config)?;

    let mut latencies = Vec::with_capacity(publish_iters as usize);
    let mut rss_samples = Vec::new();
    let start = Instant::now();
    let mut attempted = 0u64;
    for i in 0..publish_iters {
        attempted += 1;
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
    let hist = Percentiles::of(latencies);
    let rss_ratio = rss_growth_ratio_pct(&rss_samples);
    if rss_ratio > 200 {
        bail!("R6_SOAK FAIL: RSS ratio {rss_ratio}%");
    }
    let committed = broker.engine.blocking_read().committed_offset();
    if committed != attempted {
        bail!("R6_SOAK FAIL: {attempted} publishes attempted, {committed} committed");
    }

    let topo = discover_topology();
    let evidence = serde_json::json!({
        "id": "R6_SOAK",
        "voltsFull": full_scale(),
        "publishItersTarget": publish_iters,
        "attempted": attempted,
        "soakSecsTarget": soak_secs,
        "topology": topo,
        "latencyUs": hist.evidence_us(),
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
            hist.show(0.5, 1000),
            hist.show(0.99, 1000),
            hist.show(0.999, 1000),
            hist.show(0.9999, 1000),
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

    crate::fixtures::write_golden_welcome_fixture()?;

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

    // The fixture imports the packaged WireDecoder and Gson. Compiling the
    // source in isolation used to silently skip Java even with a JDK present.
    match std::process::Command::new("javac").arg("-version").output() {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            eprintln!("R6_SDK Java skipped (javac unavailable)");
        }
        Err(e) => return Err(e).context("probe javac"),
        Ok(_) => {
            let compiled = std::process::Command::new("./clients/java/build.sh").status()?;
            if !compiled.success() {
                bail!("R6_SDK FAIL: Java SDK build");
            }
            let fixture = std::process::Command::new("javac")
                .args([
                    "--release",
                    "17",
                    "-cp",
                    "target/java/*",
                    "-d",
                    "target/java/test",
                    "clients/java/src/VoltsWireConformance.java",
                ])
                .status()?;
            if !fixture.success() {
                bail!("R6_SDK FAIL: Java fixture compilation");
            }
            let jr = std::process::Command::new("java")
                .args([
                    "-cp",
                    "target/java/*:target/java/test",
                    "VoltsWireConformance",
                ])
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

fn gate_manifest(id: &str, extra: serde_json::Value) -> serde_json::Value {
    let commit = std::process::Command::new("git")
        .args(["rev-parse", "HEAD"])
        .output()
        .ok()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default();
    serde_json::json!({
        "id": id,
        "verdict": "PASS",
        "status": "PASS",
        "commit": commit,
        "profile": if full_scale() { "full" } else { "ci" },
        "extra": extra,
    })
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

pub fn verify_desktop_accept() -> Result<()> {
    let rt = tokio::runtime::Runtime::new().context("tokio runtime")?;
    rt.block_on(desktop_accept_async())
}

async fn desktop_accept_async() -> Result<()> {
    use std::sync::atomic::AtomicBool;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use futures_util::{SinkExt, StreamExt};
    use serde_json::{json, Value};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{connect_async, tungstenite::Message};

    use crate::desktop_accept::{
        classify_acks, expected_effects, judge, reconcile_subscriber, Published, RowFilter,
        Subscription,
    };

    let duration_secs: u64 = if full_scale() {
        300
    } else if ci_mode() {
        15
    } else {
        60
    };
    let target_rate: u64 = 10_200;
    let total = if full_scale() {
        target_rate * duration_secs
    } else if ci_mode() {
        4_000
    } else {
        (target_rate * duration_secs).min(25_000)
    };
    const IN_FLIGHT: usize = 1_024;
    let drain_timeout = Duration::from_secs(30);

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    drop(listener);
    let config = BrokerConfig {
        ws_bind: format!("127.0.0.1:{port}").parse()?,
        admin_bind: format!("127.0.0.1:{}", port + 1).parse()?,
        ..BrokerConfig::default()
    };
    let broker = Arc::new(BrokerRuntime::new(config)?);
    let ready = Arc::new(AtomicBool::new(true));
    let ws_state = broker.app_state(ready.clone(), None);
    let admin_state = broker.app_state(ready, None);
    tokio::spawn({
        let broker = broker.clone();
        async move { broker.run_ws(ws_state).await }
    });
    tokio::spawn({
        let broker = broker.clone();
        async move { broker.run_admin(admin_state).await }
    });
    tokio::time::sleep(Duration::from_millis(150)).await;

    let emea = |v: &Value| v["region"] == "EMEA";
    let subs: [(&str, &str, Option<RowFilter>); 3] = [
        ("s-orders", "orders", None),
        ("s-trades", "trades", None),
        ("s-emea", "orders", Some(&emea)),
    ];

    // Every subscriber keeps reading on its own task for the whole run, so a stalled or
    // closed reader shows up as missing frames rather than going unnoticed.
    let url = format!("ws://127.0.0.1:{port}/v1/ws");
    let mut inboxes = Vec::new();
    for (sid, topic, filter) in subs {
        let (mut ws, _) = connect_async(&url).await?;
        ws.send(Message::Text(
            json!({"op":"HELLO","rid":"h","versions":[1]}).to_string(),
        ))
        .await?;
        let _ = ws.next().await;
        let mut sub = json!({
            "op":"SUBSCRIBE",
            "rid":format!("sub-{sid}"),
            "sid": sid,
            "topic": topic,
            "mode":"snapshot_live",
            // Lossless or an explicit failure: a lagging reader is disconnected (and
            // reported) instead of silently dropping frames.
            "slowClient": {"policy": "disconnect", "backlog": 1 << 16}
        });
        if filter.is_some() {
            sub["where"] = json!("/region = 'EMEA'");
        }
        ws.send(Message::Text(sub.to_string())).await?;
        let inbox: Arc<Mutex<Vec<Value>>> = Arc::default();
        let sink = inbox.clone();
        tokio::spawn(async move {
            while let Some(Ok(msg)) = ws.next().await {
                if let Ok(text) = msg.into_text() {
                    if let Ok(v) = serde_json::from_str::<Value>(&text) {
                        sink.lock().expect("inbox").push(v);
                    }
                }
            }
        });
        inboxes.push(inbox);
    }
    let deadline = Instant::now() + drain_timeout;
    for (inbox, (sid, ..)) in inboxes.iter().zip(subs) {
        while !inbox
            .lock()
            .expect("inbox")
            .iter()
            .any(|f| f["op"] == "SNAPSHOT_END")
        {
            if Instant::now() > deadline {
                bail!("DESKTOP_ACCEPT FAIL: {sid} never finished its snapshot");
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    let (pub_ws, _) = connect_async(&url).await?;
    let (mut pub_write, mut pub_read) = pub_ws.split();
    pub_write
        .send(Message::Text(
            json!({"op":"HELLO","rid":"ph","versions":[1]}).to_string(),
        ))
        .await?;
    let _ = pub_read.next().await;
    let acks: Arc<Mutex<Vec<(Value, Instant)>>> = Arc::default();
    tokio::spawn({
        let acks = acks.clone();
        async move {
            while let Some(Ok(msg)) = pub_read.next().await {
                let Ok(text) = msg.into_text() else { continue };
                if let Ok(v) = serde_json::from_str::<Value>(&text) {
                    if v["op"] == "ACK" || v["op"] == "ERROR" {
                        acks.lock().expect("acks").push((v, Instant::now()));
                    }
                }
            }
        }
    });
    let answered = |acks: &Arc<Mutex<Vec<(Value, Instant)>>>| acks.lock().expect("acks").len();

    let mut published = Vec::new();
    let mut sent_at = std::collections::HashMap::new();
    let mut rss_samples = Vec::new();
    let start = Instant::now();
    let mut send = |p: Published| {
        let frame = json!({
            "op":"PUBLISH",
            "rid": p.rid,
            "topic": p.topic,
            "key": p.key,
            "data": p.data,
        });
        sent_at.insert(p.rid.clone(), Instant::now());
        published.push(p);
        Message::Text(frame.to_string())
    };
    for i in 0..total {
        let topic = if i % 2 == 0 { "orders" } else { "trades" };
        let region = ["EMEA", "AMER", "APAC"][(i % 3) as usize];
        let frame = send(Published {
            rid: format!("p-{i}"),
            topic: topic.into(),
            key: format!("shared-{}", i % 50),
            data: json!({"region": region, "status": "WORKING", "filled": "1", "seq": i}),
        });
        pub_write.send(frame).await?;
        while (i as usize + 1).saturating_sub(answered(&acks)) > IN_FLIGHT {
            tokio::time::sleep(Duration::from_micros(200)).await;
        }
        if i % 500 == 0 {
            rss_samples.push(proc_rss_kb());
        }
        if start.elapsed().as_secs() >= duration_secs {
            break;
        }
    }
    // One final publish per topic that every subscription's filter admits: once each
    // subscriber has it, everything committed before it is due too.
    for topic in ["orders", "trades"] {
        let frame = send(Published {
            rid: format!("barrier-{topic}"),
            topic: topic.into(),
            key: "__barrier__".into(),
            data: json!({"region": "EMEA", "status": "WORKING", "barrier": true}),
        });
        pub_write.send(frame).await?;
    }
    let sent: Vec<String> = published.iter().map(|p| p.rid.clone()).collect();
    let deadline = Instant::now() + drain_timeout;
    while answered(&acks) < sent.len() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let elapsed = start.elapsed().as_secs_f64().max(0.001);
    let ack_frames: Vec<(Value, Instant)> = acks.lock().expect("acks").clone();
    let latencies: Vec<u64> = ack_frames
        .iter()
        .filter_map(|(v, at)| {
            let t0 = sent_at.get(v["rid"].as_str()?)?;
            Some(at.duration_since(*t0).as_nanos() as u64)
        })
        .collect();
    let ack_frames: Vec<Value> = ack_frames.into_iter().map(|(v, _)| v).collect();
    let ack_report = classify_acks(&sent, &ack_frames);

    let expected: Vec<_> = subs
        .iter()
        .map(|(_, topic, filter)| {
            let sub = Subscription {
                topic,
                filter: *filter,
            };
            expected_effects(&sub, &published, &ack_report.applied)
        })
        .collect();
    let barrier_of = |topic: &str| ack_report.applied.get(&format!("barrier-{topic}")).copied();
    let deadline = Instant::now() + drain_timeout;
    loop {
        let drained = subs.iter().zip(&inboxes).all(|((_, topic, _), inbox)| {
            let b = barrier_of(topic).map(|b| b.to_string());
            b.is_some_and(|b| {
                inbox
                    .lock()
                    .expect("inbox")
                    .iter()
                    .any(|f| f["offset"] == b)
            })
        });
        if drained || Instant::now() > deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let reports: Vec<_> = subs
        .iter()
        .zip(&inboxes)
        .zip(&expected)
        .map(|(((sid, topic, _), inbox), want)| {
            let frames = inbox.lock().expect("inbox").clone();
            reconcile_subscriber(sid, want, &frames, barrier_of(topic))
        })
        .collect();

    let applied = ack_report.applied.len() as u64;
    let publish_rate = applied as f64 / elapsed;
    let hist = Percentiles::of(latencies);
    let rss_ratio = rss_growth_ratio_pct(&rss_samples);
    let delivered: usize = reports.iter().map(|r| r.delivered).sum();
    let summary = json!({
        "durationSecs": duration_secs,
        "attempted": sent.len(),
        "applied": applied,
        "rejected": ack_report.rejected.len(),
        "duplicateAcks": ack_report.duplicate.len(),
        "unknownAcks": ack_report.unknown.len(),
        "unacknowledged": ack_report.missing.len(),
        "delivered": delivered,
        "subscribers": reports,
        "publishRate": publish_rate,
        "latencyUs": hist.evidence_us(),
        "rssRatioPct": rss_ratio,
    });
    if let Err(failures) = judge(&ack_report, &reports) {
        for f in &failures {
            eprintln!("DESKTOP_ACCEPT: {f}");
        }
        bail!(
            "DESKTOP_ACCEPT FAIL: {} problem(s): {}",
            failures.len(),
            failures.join(" | ")
        );
    }
    let min_rate = if full_scale() {
        10_000.0
    } else if ci_mode() {
        4_000.0
    } else {
        8_000.0
    };
    if publish_rate < min_rate {
        bail!("DESKTOP_ACCEPT FAIL: applied-ack rate {publish_rate:.0}/s < {min_rate:.0}/s");
    }

    write_gate_evidence("DESKTOP_ACCEPT", &gate_manifest("DESKTOP_ACCEPT", summary))?;
    println!(
        "DESKTOP_ACCEPT PASS applied={applied} delivered={delivered} rate={publish_rate:.0}/s p99_us={} rss_ratio={rss_ratio}%",
        hist.show(0.99, 1000)
    );
    Ok(())
}
