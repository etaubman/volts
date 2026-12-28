//! Exercise the installed command interface and decode its files independently.

use std::fs::{self, File};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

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

fn assert_demo_header(text: &str) {
    assert!(
        text.starts_with("mode: demo\n"),
        "expected demo mode header, got: {text:?}"
    );
}

#[test]
fn lists_topics_and_versioned_extensions() {
    assert_demo_header(&stdout(&["topics"]));
    assert_eq!(
        stdout(&["topics"])
            .lines()
            .skip(1)
            .collect::<Vec<_>>()
            .join("\n"),
        "orders\nsecurities\ndesk_totals"
    );
    let ext = stdout(&["extensions"]);
    assert_demo_header(&ext);
    assert_eq!(
        ext.lines().skip(1).collect::<Vec<_>>(),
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
            json!({
                "mode": "demo",
                "plan": plan,
                "scan_kind": scan,
                "estimated_rows": 10,
                "residual": null
            })
        );
        assert_eq!(
            json_output(&["query", &format!("EXPLAIN {sql}")]),
            json!({
                "mode": "demo",
                "rows": [{"values": {"plan": plan}}]
            })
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
            json!({
                "mode": "demo",
                "rows": [{"values": {"desk": "DESK_A", "currency": "USD", "sum_qty": 4950, "count": 100}}]
            })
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
    let ok = stdout(&["policy-check", "--tenant", "tenant-a"]);
    assert_demo_header(&ok);
    assert_eq!(
        ok.lines().nth(1).unwrap(),
        "policy_ok tenant=tenant-a epoch=1"
    );
    rejects(&["policy-check", "--tenant", "unknown"], 1, "row denied");
    rejects(&["policy-check"], 2, "--tenant");
}

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("volts-cli-{}-{name}", std::process::id()));
        fs::create_dir_all(&path).unwrap();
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
        for rows in [1237, 0] {
            let text = stdout(&[
                "export",
                "--format",
                format,
                "--out",
                out,
                &rows.to_string(),
            ]);
            assert_demo_header(&text);
            assert!(text.contains(&format!("exported {out}")));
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

struct MockAdmin {
    addr: std::net::SocketAddr,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockAdmin {
    fn spawn() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = stop.clone();
        let handle = thread::spawn(move || {
            while !stop_flag.load(Ordering::Relaxed) {
                if let Ok((mut stream, _)) = listener.accept() {
                    serve_admin(&mut stream);
                } else {
                    thread::sleep(Duration::from_millis(5));
                }
            }
        });
        Self {
            addr,
            stop,
            handle: Some(handle),
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }
}

impl Drop for MockAdmin {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn serve_admin(stream: &mut TcpStream) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let mut buf = [0u8; 8192];
    let n = stream.read(&mut buf).unwrap_or(0);
    if n == 0 {
        return;
    }
    let req = String::from_utf8_lossy(&buf[..n]);
    let first = req.lines().next().unwrap_or("");
    let (status, body) = if first.contains("GET /admin/v1/topics") {
        (
            200,
            r#"{"topics":["broker_orders"],"default":"broker_orders"}"#,
        )
    } else if first.contains("POST /admin/v1/sql") {
        (
            200,
            r#"{"mode":"execute","plan":{"operator":"PrimaryKeyScan"},"rows":[{"key":"live-1","region":"EMEA"}],"rowCount":1}"#,
        )
    } else {
        (404, r#"{"error":"not found"}"#)
    };
    let response = format!(
        "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes());
}

#[test]
fn demo_mode_is_marked_in_json_and_human_outputs() {
    assert_eq!(json_output(&["--demo", "explain", "SELECT COUNT(*)"])["mode"], "demo");
    assert_eq!(json_output(&["query", GROUPED])["mode"], "demo");
    assert_demo_header(&stdout(&["--demo", "topics"]));
}

#[test]
fn broker_mode_reads_live_admin_routes() {
    let mock = MockAdmin::spawn();
    let base = mock.url();
    let topic_out = stdout(&["--admin-url", &base, "topics"]);
    assert!(
        topic_out.starts_with("mode: broker\n"),
        "{topic_out:?}"
    );
    assert!(topic_out.contains("broker_orders"));
    assert!(!topic_out.contains("desk_totals"));

    let query = json_output(&["--broker", &base, "query", "SELECT key FROM orders"]);
    assert_eq!(query["mode"], "broker");
    assert_eq!(query["adminUrl"], base);
    assert_eq!(query["sql"]["rowCount"], 1);
    assert_eq!(query["sql"]["rows"][0]["key"], "live-1");
}

#[test]
fn broker_mode_fails_cleanly_when_unreachable_without_sample_substitution() {
    rejects(
        &["--admin-url", "http://127.0.0.1:1", "topics"],
        1,
        "failed",
    );
    let err = String::from_utf8(
        Command::new(env!("CARGO_BIN_EXE_volts-cli"))
            .args([
                "--admin-url",
                "http://127.0.0.1:1",
                "query",
                GROUPED,
            ])
            .output()
            .unwrap()
            .stderr,
    )
    .unwrap();
    assert!(err.contains("failed") || err.contains("refused"), "{err}");
    assert!(!err.contains("DESK_A"));
    assert!(!err.contains("4950"));
}

#[test]
fn demo_and_broker_flags_are_mutually_exclusive() {
    rejects(
        &[
            "--demo",
            "--admin-url",
            "http://127.0.0.1:9100",
            "topics",
        ],
        2,
        "cannot be used",
    );
}