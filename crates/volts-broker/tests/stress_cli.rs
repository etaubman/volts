//! Exercise the released reporting path with bounded, local workloads.
//! Throughput is machine-dependent. These assertions check the work and its accounting.
use serde_json::Value;
use std::fs;
use std::process::Command;

fn benchmark() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_volts_stress_bench"));
    cmd.env_remove("BROKER_CPUS")
        .args(["--quick", "--broker", env!("CARGO_BIN_EXE_volts-broker")]);
    cmd
}

fn run(scenarios: &str) -> Value {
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
#[ignore = "longer loopback workloads for extended coverage"]
fn extended_loopback_workloads() {
    let report = run("engine,fanout.volatile.1sub,payload.256b,query,delta,oof,views,bookmark,transport,wal.recovery.10k,wal.torn-tail.10k,soak.mixed");
    assert!(report["casesRun"].as_u64().unwrap() >= 30);
}
