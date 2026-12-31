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
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report: Value =
        serde_json::from_slice(&fs::read(dir.path().join("results.json")).unwrap()).unwrap();
    assert_eq!(report["casesPassed"], report["casesRun"]);
    for case in report["cases"].as_array().unwrap() {
        assert_eq!(case["passed"], true);
        assert_eq!(case["drops"].as_u64().unwrap(), 0);
        assert_eq!(case["gaps"].as_u64().unwrap_or(0), 0);
        assert_eq!(case["errors"].as_u64().unwrap(), 0);
    }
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
