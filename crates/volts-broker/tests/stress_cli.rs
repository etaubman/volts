//! Exercise the released reporting path with bounded, local workloads.
//! Throughput is machine-dependent. These assertions check the work and its accounting.
use serde_json::Value;
use std::fs;
use std::process::Command;
use std::sync::{Mutex, MutexGuard};

/// Ramp cases share one host. Serializing the bench launches keeps one
/// qualification run from inflating another run's p99 on a busy CI runner.
static BENCH_LOCK: Mutex<()> = Mutex::new(());

fn bench_guard() -> MutexGuard<'static, ()> {
    BENCH_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn benchmark() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_volts_stress_bench"));
    cmd.env_remove("BROKER_CPUS")
        .args(["--quick", "--broker", env!("CARGO_BIN_EXE_volts-broker")]);
    cmd
}

fn run(scenarios: &str) -> Value {
    let _guard = bench_guard();
    let dir = tempfile::tempdir().unwrap();
    let out = benchmark()
        .current_dir(dir.path())
        .args([
            "--scenarios",
            scenarios,
            "--data-root",
            ".",
            "--sow-records",
            "500",
            "--replay-messages",
            "300",
            "--step-secs",
            "0.25",
            "--fanout-rate",
            "250",
            "--soak-secs",
            "1",
            "--json",
            "results.json",
            "--markdown",
            "results.md",
            "--env-json",
            "environment.json",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let read = |path| -> Value {
        serde_json::from_slice(&fs::read(dir.path().join(path)).unwrap()).unwrap()
    };
    let report = read("results.json");
    assert_eq!(report["environment"], read("environment.json"));
    let md = fs::read_to_string(dir.path().join("results.md")).unwrap();
    assert_eq!(
        md,
        String::from_utf8(out.stdout)
            .unwrap()
            .trim_end_matches('\n')
            .to_owned()
            + "\n"
    );
    let cases = report["cases"].as_array().unwrap();
    assert!(!cases.is_empty());
    assert_eq!(report["casesPassed"], cases.len());
    for case in cases {
        assert_eq!(case["passed"], true);
        assert!(md.contains(case["id"].as_str().unwrap()));
    }
    report
}

#[test]
fn short_history_replays_from_the_first_available_offset() {
    // The configured in-memory window is larger than this entire history.
    let report = run("bookmark.replay.memory");
    assert_eq!(report["casesRun"], 1);
    let case = &report["cases"][0];
    assert_eq!(case["id"], "bookmark.replay.memory");
    assert_eq!(case["published"], 300);
    let replays = case["details"]["replays"].as_array().unwrap();
    assert!(!replays.is_empty());
    for replay in replays {
        assert_eq!(replay["frames"], 300);
        assert_eq!(replay["gaps"], 0);
        assert_eq!(replay["duplicates"], 0);
    }
}

#[test]
fn catalog_and_invalid_baselines_do_not_launch_a_workload() {
    let out = benchmark().arg("--list").output().unwrap();
    assert!(out.status.success());
    let catalog = String::from_utf8(out.stdout).unwrap();
    for name in [
        "bookmark.replay.memory",
        "transport.tls-token.handshake",
        "soak.mixed",
    ] {
        assert!(catalog.contains(name));
    }
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("bad.json"), b"{").unwrap();
    let out = benchmark()
        .current_dir(dir.path())
        .args(["--json-diff", "bad.json"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("json-diff"));
}

/// Regression: default four publishers must not serialize topic commit lanes into ~3k/s
/// stalls (views.join.churn) or bleed prior ramp epochs on the unthrottled max step.
#[test]
fn multi_publisher_views_and_ramp_max_are_lossless() {
    let _guard = bench_guard();
    let dir = tempfile::tempdir().unwrap();
    let out = benchmark()
        .current_dir(dir.path())
        .args([
            "--scenarios",
            "views.join.churn,ramp.volatile.1sub",
            "--publishers",
            "4",
            "--steps",
            "10000,0",
            "--step-secs",
            "0.5",
            "--data-root",
            ".",
            "--json",
            "results.json",
        ])
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    let report: Value = serde_json::from_slice(
        &fs::read(dir.path().join("results.json")).unwrap_or_else(|e| panic!("{e}: {stderr}")),
    )
    .unwrap();
    let cases = report["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 2, "{stderr}");
    let case = |id: &str| cases.iter().find(|c| c["id"] == id).unwrap();
    assert_eq!(case("views.join.churn")["passed"], true, "{stderr}");
    let ramp = case("ramp.volatile.1sub");

    // The CLI scores only the winning step. Check the actual quick profile,
    // including max, even when a lower rate wins the latency benchmark.
    let steps = report["legacy"]["ramp"][0]["steps"].as_array().unwrap();
    // The driver skips subsequent paced steps below 60% ingress, but
    // must always exercise the transition from paced to unthrottled.
    let rates: &[f64] = if steps[0]["achieved_in"].as_f64().unwrap() < 600.0 {
        &[1000.0, 0.0]
    } else {
        &[1000.0, 10000.0, 0.0]
    };
    assert_eq!(steps.len(), rates.len(), "{stderr}");
    let mut qualified = false;
    let mut timing = Vec::new();
    let mut unsent = Vec::new();
    for (index, (step, &rate)) in steps.iter().zip(rates).enumerate() {
        assert_eq!(step["offered_rate"].as_f64(), Some(rate));
        let published = step["published"].as_u64().unwrap();
        assert!(published > 0, "{step}");
        let audit = &step["receiptAudit"];
        assert_eq!(audit["applied"], published, "{step}");
        for field in [
            "written",
            "durable",
            "duplicateId",
            "invalidId",
            "malformed",
            "invalidReceipt",
            "brokerErrors",
            "probeErrors",
        ] {
            assert_eq!(audit[field], 0, "{field}: {step}");
        }
        assert_eq!(step["submitted"], step["published"], "{step}");
        assert_eq!(step["observed"], step["published"], "{step}");
        for field in [
            "drops",
            "gaps",
            "errors",
            "duplicates",
            "mismatched",
            "unresolved",
            "refused",
            "broker_rejected",
        ] {
            assert_eq!(step[field], 0, "{field}: {step}");
        }
        if rate > 0.0 {
            let achieved = step["achieved_in"].as_f64().unwrap();
            let offered = step["offered"].as_str().unwrap();
            // A paced publisher can run out of wall time before submitting
            // the scheduled arrivals. No submitted request may be missing.
            let intended = step["intended"].as_u64().unwrap();
            assert_eq!(intended, (rate * 0.5) as u64);
            assert!(published <= intended);
            if published < intended {
                unsent.push(format!("ramp step {}: intended={intended} submitted={published} acked={published} refused=0 unresolved=0 errors=0 audit=", index + 1));
            }

            let debt = step["drainDebt"].as_u64().unwrap();
            if achieved < 0.95 * rate {
                timing.push(format!("step {offered}: achieved ingress {achieved:.0}/s below 95% of offered {rate:.0}/s"));
            }
            if debt > 100 && debt as f64 > published as f64 * 0.005 {
                timing.push(format!(
                    "step {offered}: material drain debt {debt} before steady-state latency"
                ));
            }
            let p99 = step["latency"]["p99_ms"].as_f64().unwrap();
            qualified |= step["steadyStateHealthy"] == true && p99 < 5.0;
        }
    }
    // Only the dedicated paired job gates on wall-clock performance. Require
    // every reported failure to match a measured miss, including its value.
    if !qualified {
        timing.insert(0, "no fixed-rate step qualified (lossless, at least 95% of the offered rate, p99 under 5 ms)".into());
    }
    let failures = ramp["failures"].as_array().unwrap();
    for prefix in unsent {
        let failure = failures[timing.len()].as_str().unwrap();
        assert!(failure.starts_with(&prefix), "{stderr}");
        timing.push(failure.to_owned());
    }
    assert_eq!(ramp["failures"], serde_json::json!(timing), "{stderr}");
    assert_eq!(ramp["passed"], timing.is_empty(), "{stderr}");
    assert_eq!(
        out.status.code(),
        Some(i32::from(!timing.is_empty())),
        "{stderr}"
    );
}

#[test]
fn paced_ramp_steps_emit_paced_driver_and_submit_to_reader() {
    let _guard = bench_guard();
    let dir = tempfile::tempdir().unwrap();
    let out = benchmark()
        .current_dir(dir.path())
        .args([
            "--scenarios",
            "ramp.volatile.1sub",
            "--step-secs",
            "0.25",
            "--publishers",
            "1",
            "--data-root",
            ".",
            "--json",
            "results.json",
        ])
        .output()
        .unwrap();
    // `--quick` owns the ramp steps. Host latency can miss the 5 ms p99 gate;
    // this case checks that the paced-driver fields are present and lossless.
    let report_path = dir.path().join("results.json");
    assert!(
        report_path.exists(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report: Value = serde_json::from_slice(&fs::read(&report_path).unwrap()).unwrap();
    let ramp = report["legacy"]["ramp"].as_array().unwrap();
    assert_eq!(ramp.len(), 1);
    let step = ramp[0]["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["offered_rate"].as_f64() == Some(1_000.0))
        .or_else(|| ramp[0]["steps"].as_array().unwrap().first())
        .expect("ramp step");
    let paced = step["paced_driver"]
        .as_object()
        .expect("paced_driver on fixed-rate step");
    for key in [
        "deadlineErrorUs",
        "pacerDeadlineErrorUs",
        "sendLagUs",
        "oldestOutstandingUs",
        "initialPhase",
        "pacerMode",
    ] {
        assert!(paced.contains_key(key), "missing paced_driver.{key}");
    }
    assert_eq!(paced["pacerMode"], "stock");
    assert_eq!(paced["initialPhase"], "sync");
    assert!(step["submit_to_reader"].is_object());
    assert!(step["scheduled_to_reader"].is_object());
    assert_eq!(step["drops"].as_u64().unwrap_or(0), 0);
    assert_eq!(step["gaps"].as_u64().unwrap_or(0), 0);
    assert_eq!(step["errors"].as_u64().unwrap_or(0), 0);
    let env = &report["environment"];
    assert_eq!(env["pacer"]["mode"], "stock");
}

#[test]
fn pacer_cli_and_env_overrides_are_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let out = benchmark()
        .current_dir(dir.path())
        .env("VOLTS_BENCH_PACER_MODE", "deadline")
        .env("VOLTS_BENCH_PACER_SPIN_US", "2")
        .env("VOLTS_BENCH_PACER_PHASE", "staggered")
        .args([
            "--scenarios",
            "ramp.volatile.1sub",
            "--steps",
            "2000",
            "--step-secs",
            "0.2",
            "--publishers",
            "2",
            "--pacer-mode",
            "stock",
            "--data-root",
            ".",
            "--env-only",
            "--env-json",
            "environment.json",
        ])
        .output()
        .unwrap();
    assert!(out.status.success());
    let env: Value =
        serde_json::from_slice(&fs::read(dir.path().join("environment.json")).unwrap()).unwrap();
    assert_eq!(env["pacer"]["mode"], "deadline");
    assert_eq!(env["pacer"]["spinUs"], 2);
    assert_eq!(env["pacer"]["phase"], "staggered");
}

#[test]
#[ignore = "longer loopback workloads for extended coverage"]
fn extended_loopback_workloads() {
    let report = run("engine,fanout.volatile.1sub,payload.256b,query,delta,oof,views,bookmark,transport,wal.recovery.10k,wal.torn-tail.10k,soak.mixed");
    assert!(report["casesRun"].as_u64().unwrap() >= 30);
}
