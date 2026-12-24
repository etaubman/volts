//! Exercise the installed command interface and decode its files independently.

use std::fs::{self, File};
use std::path::PathBuf;
use std::process::{Command, Output};

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::DataType;
use arrow::ipc::reader::FileReader;
use arrow::record_batch::RecordBatchReader;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{json, Value};

fn run(args: &[&str], code: i32) -> Output {
    let output = Command::new(env!("CARGO_BIN_EXE_volts-cli"))
        .args(args)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(code), "{args:?}: {output:?}");
    if code == 0 {
        assert!(output.stderr.is_empty(), "{output:?}");
    } else {
        assert!(output.stdout.is_empty(), "{output:?}");
    }
    output
}

fn stdout(args: &[&str]) -> String {
    String::from_utf8(run(args, 0).stdout).unwrap()
}

fn json_output(args: &[&str]) -> Value {
    serde_json::from_str(&stdout(args)).unwrap()
}

fn rejects(args: &[&str], code: i32, reason: &str) {
    let err = String::from_utf8(run(args, code).stderr).unwrap();
    assert!(err.contains(reason), "{args:?}: {err}");
}

#[test]
fn lists_topics_and_versioned_extensions() {
    assert_eq!(stdout(&["topics"]), "orders\nsecurities\ndesk_totals\n");
    assert_eq!(
        stdout(&["extensions"]).lines().collect::<Vec<_>>(),
        [
            "rolling_variance v1",
            "weighted_average v1",
            "rank v1",
            "distinct_count v1",
            "quantile_p50 v1",
        ]
    );
}

const GROUPED: &str = "SELECT desk, currency, SUM(quantity) FROM orders GROUP BY desk, currency";

#[test]
fn explain_prints_the_plan_without_running_the_query() {
    for (sql, plan, scan) in [
        ("SELECT COUNT(*)", "CountScan", "full_scan"),
        (GROUPED, "AggregateScan", "full_scan_grouped"),
    ] {
        assert_eq!(
            json_output(&["explain", sql]),
            json!({"plan": plan, "scan_kind": scan, "estimated_rows": 10, "residual": null})
        );
        assert_eq!(
            json_output(&["query", &format!("EXPLAIN {sql}")]),
            json!([{"values": {"plan": plan}}])
        );
    }
}

#[test]
fn query_supports_bare_and_explicit_authorization_flags() {
    for args in [
        vec!["query", GROUPED],
        vec!["query", "--authorized", GROUPED],
        vec!["query", GROUPED, "--authorized=true"],
    ] {
        assert_eq!(
            json_output(&args),
            json!([{"values": {"desk": "DESK_A", "currency": "USD", "sum_qty": 4950, "count": 100}}])
        );
    }
    run(&["query", GROUPED, "--authorized=false"], 3);
    rejects(&["query", GROUPED, "--authorized=maybe"], 2, "maybe");
}

#[test]
fn malformed_and_mutating_sql_fail_without_results() {
    for cmd in ["query", "explain"] {
        rejects(&[cmd, "nonsense"], 1, "unsupported SQL");
        rejects(&[cmd, "DELETE FROM orders"], 1, "mutating SQL rejected");
    }
    rejects(&["query"], 2, "<SQL>");
}

#[test]
fn only_configured_tenants_pass_the_redaction_check() {
    assert_eq!(
        stdout(&["policy-check", "--tenant", "tenant-a"]),
        "policy_ok tenant=tenant-a epoch=1\n"
    );
    rejects(&["policy-check", "--tenant", "unknown"], 1, "row denied");
    rejects(&["policy-check"], 2, "--tenant");
}

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("volts-cli-{}-{name}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn check_export(reader: impl RecordBatchReader, rows: usize) {
    let schema = reader.schema();
    assert_eq!(schema.fields().len(), 2);
    assert_eq!(schema.field(0).name(), "order_key");
    assert_eq!(schema.field(0).data_type(), &DataType::Utf8);
    assert_eq!(schema.field(1).name(), "quantity");
    assert_eq!(schema.field(1).data_type(), &DataType::Int64);
    let mut actual = Vec::new();
    for batch in reader {
        let batch = batch.unwrap();
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let quantities = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for (key, quantity) in keys.iter().zip(quantities.iter()) {
            actual.push((key.unwrap().to_owned(), quantity.unwrap()));
        }
    }
    let mut expected: Vec<_> = (0..rows).map(|i| (format!("K{i}"), i as i64)).collect();
    expected.sort();
    assert_eq!(actual, expected);
}

#[test]
fn arrow_and_parquet_preserve_schema_keys_and_quantities() {
    let dir = ScratchDir::new("exports");
    for format in ["arrow", "parquet"] {
        let path = dir.0.join(format!("demo orders.{format}"));
        let out = path.to_str().unwrap();
        // Reuse the file to verify that empty exports truncate earlier data.
        for rows in [1237, 0] {
            assert_eq!(
                stdout(&[
                    "export",
                    "--format",
                    format,
                    "--out",
                    out,
                    &rows.to_string()
                ]),
                format!("exported {out}\n")
            );
            let file = File::open(&path).unwrap();
            if format == "arrow" {
                check_export(FileReader::try_new(file, None).unwrap(), rows);
            } else {
                let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
                check_export(builder.with_batch_size(128).build().unwrap(), rows);
            }
        }
    }
}

#[test]
fn export_rejects_invalid_arguments_and_unwritable_destinations() {
    let dir = ScratchDir::new("invalid");
    let path = dir.0.join("output");
    let out = path.to_str().unwrap();
    rejects(&["export", "--format", "csv", "--out", out, "1"], 2, "csv");
    rejects(
        &["export", "--format", "arrow", "--out", out, "many"],
        2,
        "many",
    );
    assert!(!path.exists());
    for format in ["arrow", "parquet"] {
        rejects(
            &[
                "export",
                "--format",
                format,
                "--out",
                dir.0.to_str().unwrap(),
                "1",
            ],
            1,
            "Error:",
        );
    }
}
