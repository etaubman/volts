//! Run the public commands in clean workspaces. Existing evidence must never
//! turn a failing check into a pass, or be overwritten by a test.
use serde_json::{json, Value};
use std::{fs, path::Path, process::Command};
use tempfile::TempDir;

struct Workspace(TempDir);

impl Workspace {
    fn new(inputs: &[&str]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        for input in inputs {
            let dst = dir.path().join(input);
            fs::create_dir_all(dst.parent().unwrap()).unwrap();
            fs::copy(root.join(input), dst).unwrap();
        }
        Self(dir)
    }

    fn parity() -> Self {
        Self::new(&[
            "spec/v1/coverage-matrix.json",
            "spec/parity/capabilities.yaml",
            "docs/COVERAGE-MATRIX.md",
        ])
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_volts-xtask"));
        cmd.current_dir(self.0.path())
            .args(args)
            .env("CI", "true")
            .env("VOLTS_CI", "1")
            .env_remove("VOLTS_FULL")
            .env_remove("VOLTS_SOAK_FULL")
            .env_remove("VOLTS_SOAK_HOURS")
            .env_remove("VOLTS_FORCE_SHM_ONLY")
            .env_remove("REFERENCE_ENDPOINT");
        cmd
    }

    fn reject(&self, args: &[&str], reason: &str) {
        let out = self.command(args).output().unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && err.contains(reason),
            "{args:?}: {err}"
        );
    }

    fn read(&self, path: &str) -> Value {
        serde_json::from_slice(&fs::read(self.0.path().join(path)).unwrap()).unwrap()
    }

    fn verify(&self, id: &str) -> Value {
        let stdout = success(self.command(&["verify", "--id", id]));
        assert!(stdout.contains(&format!("{id} PASS")), "{stdout}");
        let manifest = self.read(&format!("target/evidence/{id}/manifest.json"));
        if let Some(status) = manifest.get("status") {
            assert_eq!(status, "PASS", "{id}: {manifest}");
        } else {
            assert_eq!(manifest["id"], id, "{id}: {manifest}");
        }
        manifest
    }
}

fn success(mut cmd: Command) -> String {
    let out = cmd.output().unwrap();
    assert!(
        out.status.success(),
        "{cmd:?}: {}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn oracle_agreement_preserves_external_gaps() {
    let w = Workspace::parity();
    let matrix = w.verify("C01");
    let scenarios = w.verify("C02");
    assert!(scenarios["scenarios_run"].as_u64().unwrap() > 0);
    assert_eq!(scenarios["scenarios_run"], scenarios["scenarios_matched"]);
    let decision = w.verify("C03");
    assert_eq!(decision["oracle_verified"], true);
    assert_eq!(decision["full_reference_parity_claim"], false);
    assert_eq!(decision["rows_total"], matrix["rows"]);
    assert_eq!(decision["rows_blocked_reference"], 3);
    assert!(w.0.path().join("docs/PARITY-DECISION.md").is_file());
}

#[test]
fn inventory_and_report_cannot_claim_results_from_configuration_alone() {
    let w = Workspace::parity();
    let inventory = || -> Value {
        serde_json::from_str(&success(w.command(&[
            "parity",
            "inventory",
            "--reference",
            "reference.toml",
        ])))
        .unwrap()
    };
    assert_eq!(inventory()["status"], "ORACLE_ONLY");
    fs::write(w.0.path().join("reference.toml"), "").unwrap();
    assert_eq!(inventory()["verdict"], "PROVISIONAL");

    let args = ["parity", "report", "--formats", "json"];
    let report: Value = serde_json::from_str(&success(w.command(&args))).unwrap();
    assert_eq!(report["fail_closed"], true);
    assert_eq!(report["reference_available"], false);
    assert_eq!(report["rows_total"], inventory()["matrix_rows"]);
    let mut with_endpoint = w.command(&args);
    with_endpoint.env("REFERENCE_ENDPOINT", "http://example.invalid");
    let configured: Value = serde_json::from_str(&success(with_endpoint)).unwrap();
    assert_eq!(configured["verdict"], "BLOCKED_PENDING_LICENSED_RUNNER");
    let md = success(w.command(&["parity", "report", "--formats", "markdown"]));
    assert!(md.contains("ORACLE_ONLY_NO_REFERENCE_CLAIM") && md.contains("# Coverage matrix"));
    w.reject(
        &["parity", "report", "--formats", "html"],
        "unsupported report format",
    );
}

#[test]
fn rejects_incomplete_or_mislabeled_matrix_without_writing_evidence() {
    let w = Workspace::parity();
    let path = "spec/v1/coverage-matrix.json";
    let original = w.read(path);
    for (rows, attach, message) in [
        (json!([]), "EXTERNAL_UNATTACHED", "zero rows"),
        (
            json!([original["rows"][0]]),
            "EXTERNAL_UNATTACHED",
            "missing mandatory family",
        ),
        (
            original["rows"].clone(),
            "ATTACHED",
            "attach must be EXTERNAL_UNATTACHED",
        ),
    ] {
        let mut bad = original.clone();
        bad["rows"] = rows;
        bad["reference"]["attach_status"] = json!(attach);
        fs::write(w.0.path().join(path), bad.to_string()).unwrap();
        w.reject(&["verify", "--id", "C01"], message);
        assert!(!w
            .0
            .path()
            .join("target/evidence/C01/manifest.json")
            .exists());
    }
    w.reject(&["verify", "--id", "unknown"], "is not implemented");
}

#[test]
fn generated_bindings_match_the_pinned_digest_and_validate_wire_quantities() {
    let digest = "fixtures/schema/x09-artifact.sha256";
    let fixture = "fixtures/schema/sample-order.json";
    let w = Workspace::new(&[digest, fixture, "spec/v1/trade-order.schema.json"]);
    let mut sample = w.read(fixture);
    let verify = ["verify", "--id", "X09"];
    for (quantity, error) in [
        (json!(42), "decimal string"),
        (json!("9223372036854775808"), "not i64"),
    ] {
        sample["quantity"] = quantity;
        fs::write(w.0.path().join(fixture), sample.to_string()).unwrap();
        w.reject(&verify, error);
    }
    fs::write(w.0.path().join(digest), "bad digest").unwrap();
    w.reject(&verify, "digest mismatch");
    let clean = Workspace::new(&[digest, fixture, "spec/v1/trade-order.schema.json"]);
    let generated = clean.verify("X09");
    assert_eq!(
        generated["digest"],
        fs::read_to_string(clean.0.path().join(digest))
            .unwrap()
            .trim()
    );
    for extension in ["rs", "ts", "h"] {
        let path = format!("target/schema-gen/x09/trade_order.{extension}");
        assert!(clean.0.path().join(path).metadata().unwrap().len() > 0);
    }
}

#[test]
fn storage_recovery_detects_torn_writes_and_restores_history() {
    let w = Workspace::new(&[]);
    let recovery = w.verify("V18");
    assert_eq!(recovery["quarantined"], true);
    assert_eq!(recovery["tornTail"], true);
    let history = w.verify("V19");
    assert_eq!(history["restoreOffset"], 500);
    let diagnostics = w.verify("X06");
    assert!(w
        .read(diagnostics["bundlePath"].as_str().unwrap())
        .is_object());
}

#[test]
fn queue_leases_and_policy_barriers() {
    let w = Workspace::new(&[]);
    let queue = w.verify("V21");
    assert_eq!(queue["dlqPoison"], 1);
    assert_eq!(queue["staleAcks"], 1);
    let schedule = w.verify("X08");
    assert_eq!(schedule["earlyDeliveries"], 0);
    assert!(schedule["scheduled"].as_u64().unwrap() > 0);
    let policy = w.verify("V22");
    assert_eq!(policy["sessionsInvalidated"], 2);
    assert_eq!(policy["rowsAfterBarrier"], 1);
}

#[test]
fn analytics_roundtrip_and_sandbox_limits() {
    let w = Workspace::new(&[]);
    let output = w.verify("X10");
    assert_eq!(output["rows"], 5000);
    assert_eq!(output["distinct"], 1000);
    for (key, magic) in [("arrowPath", "ARROW1"), ("parquetPath", "PAR1")] {
        let file = fs::read(w.0.path().join(output[key].as_str().unwrap())).unwrap();
        assert!(file.starts_with(magic.as_bytes()) && file.ends_with(magic.as_bytes()));
    }
    let wasm = w.verify("X11");
    let cases = wasm["cases"].as_array().unwrap();
    for case in [
        "valid",
        "trap",
        "import_denied",
        "infinite_loop",
        "alloc_hog",
        "output_cap",
    ] {
        assert!(cases.contains(&json!(case)));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn shared_memory_rejects_invalid_frames_and_stale_handles() {
    let shm = Workspace::new(&[]).verify("X12");
    for key in [
        "malformed_length_rejected",
        "stale_generation_rejected",
        "saturation",
    ] {
        assert_eq!(shm[key], true);
    }
    assert_eq!(shm["fallback_mode"], "WebSocketFallback");
}

#[test]
fn upgrade_trace_audit_and_disaster_recovery() {
    let w = Workspace::new(&[
        "fixtures/hand-worked/f0-accepted.jsonl",
        "fixtures/hand-worked/f0-rejected.jsonl",
    ]);
    let upgrade = w.verify("V24");
    for key in [
        "drRestore",
        "traceAudit",
        "metadataMigration",
        "protocolNegotiation",
    ] {
        assert_eq!(upgrade[key], true);
    }
    let archive = w.verify("X13");
    assert!(archive["archiveEvents"].as_u64().unwrap() > 0);
    assert!(archive["catchUpMs"].as_u64().unwrap() <= archive["rtoMs"].as_u64().unwrap());
    let ordering = w.verify("X14");
    assert_eq!(ordering["writes"], ordering["fullCount"]);
    assert_eq!(ordering["filteredCount"], 33334);
}

#[test]
fn cluster_recovers_after_each_leadership_failure() {
    let result = Workspace::new(&[]).verify("V23");
    assert!(result["leadership_failures"].as_u64().unwrap() > 0);
    assert_eq!(result["recovery_ok"], result["leadership_failures"]);
    assert!(result["replication_lag"]
        .as_object()
        .unwrap()
        .values()
        .all(|lag| lag == 0));
}

#[test]
fn replay_delivery_and_indexed_query_gates_run_from_a_clean_tree() {
    let w = Workspace::new(&[]);
    for id in [
        "V07", "V08", "V09", "V10", "V11", "V12", "V13", "V14", "V16",
    ] {
        let output = success(w.command(&["verify", "--id", id]));
        assert!(output.contains(&format!("{id} PASS")), "{output}");
    }
}

#[test]
fn benchmark_manifests_describe_nonempty_workloads() {
    let w = Workspace::new(&[]);
    for (id, counter) in [
        ("B01", "events"),
        ("B02", "inputEvents"),
        ("B03", "eventsPerPublisher"),
        ("B04", "keysUpdated"),
        ("B05", "subscriptionsEvaluated"),
        ("B06", "changedFields"),
        ("B07", "rows"),
        ("B08", "keys"),
    ] {
        let report = w.verify(id);
        assert_eq!(report["id"], id);
        assert!(report[counter].as_u64().unwrap() > 0);
        if id == "B02" {
            let expected =
                report["inputEvents"].as_u64().unwrap() * report["fanout"].as_u64().unwrap();
            assert_eq!(report["aggregateDeliveries"], expected);
        }
    }
}

#[test]
fn derived_stream_replay_resumes_after_the_saved_cut() {
    let w = Workspace::new(&[]);
    let journal = w.verify("G01");
    assert_eq!(journal["journalEvents"], 40);
    let resume = w.verify("G02");
    assert_eq!(resume["missedChanges"], 1000);
    assert_ne!(resume["groupDigest"], journal["groupDigest"]);
    let scan = w.verify("G03");
    assert_eq!(scan["explainPlan"], "AggregateScan");
    assert_eq!(scan["groups"], 5);
    let group = w.verify("V20");
    assert_eq!(group["events"], 20000);
    assert_eq!(group["hotDependents"], 2000);
    assert_ne!(group["joinDigest"], group["groupDigest"]);
}

#[test]
fn license_report_rejects_missing_or_inconsistent_notices() {
    let w = Workspace::new(&[
        "LICENSE",
        "clients/typescript/LICENSE",
        "clients/python/LICENSE",
        "website/LICENSE.txt",
    ]);
    let args = ["licenses"];
    let report = success(w.command(&args));
    assert!(report.contains("workspace_crates=MIT"));

    fs::write(w.0.path().join("website/LICENSE.txt"), "MIT License\n").unwrap();
    w.reject(&args, "website/LICENSE.txt differs from LICENSE");
    fs::write(w.0.path().join("LICENSE"), "MIT License\n").unwrap();
    w.reject(&args, "expected the MIT license");
    fs::remove_file(w.0.path().join("LICENSE")).unwrap();
    w.reject(&args, "read LICENSE");
}
