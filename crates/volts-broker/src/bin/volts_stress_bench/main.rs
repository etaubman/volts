//! Stress benchmark for the Volts broker over `flux.json.v1`.
//!
//! ```bash
//! cargo build --release -p volts-broker --bins
//! cargo run --release -p volts-broker --bin volts_stress_bench -- --markdown target/stress.md
//! # Quick smoke test
//! cargo run --release -p volts-broker --bin volts_stress_bench -- --quick
//! ```
//!
//! The suite is a fixed catalog of cases (`--list`), grouped as `engine`, `ramp`,
//! `fanout`, `payload`, `isolation`, `sow`, `query`, `delta`, `oof`, `qos`, `views`,
//! `bookmark`, `replication`, `transport`, `wal` and `soak`. Every case reports the same
//! record (p50/p90/p99/p99.9/max, ingress/egress rates, drops/gaps/duplicates/errors, broker
//! peak RSS) plus case-specific checks, and the run starts with an environment block
//! (CPU topology, pinning, OS/WSL2, filesystem, toolchain, commit). `--scenarios` takes
//! groups, case ids, `prefix*` patterns and the pre-expansion names (`sow`, `slow`, `replay`,
//! `conflation`, ...).

// Use the same allocator as the broker for socket buffers and cross-task frees.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream as StdTcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use clap::Parser;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

mod batch_socket;
mod cases_data;
mod cases_ha;
mod cases_stream;
mod driver;
mod env_info;
#[cfg(feature = "native-codecs")]
mod idle;
#[cfg(feature = "benchmark-idle-tests")]
mod idle_query;
mod latency;
mod load;
mod manifest;
mod pacer;
mod prepared;
mod publisher;
mod publisher_credit;
mod receipt_audit;
mod replay_client;
mod scoreboard;
mod suite;
mod trading_floor;

use latency::{latency_pct, LatencyAcc};
use load::{publish_all, run_load, run_plan, LatSink, LoadCfg, Loaded};
use manifest::{audit_rows, Plan, Sow, Verdict};
pub(crate) use prepared::{ramp_body, replay_body, sow_body, stream_body, VENUES};
use publisher::{now_ns, run_publishers, set_publisher_cpus, PubCfg, PubResult};
use publisher_credit::PublisherCredit;
use replay_client::{
    boundary_from_subscribe_extra, classify_post_end_frame, classify_subscribe_frame,
    validate_replay_end, PostEndFrame, ReplayBoundaryKind, SubscribeFrame,
};
use scoreboard::{analyze_ramp, rank, LoadStep, Pct, RampConfigResult, Tolerance};

/// Plain TCP or TLS client stream, boxed so one WebSocket type serves both.
trait Io: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> Io for T {}

type Ws = WebSocketStream<Box<dyn Io>>;
pub(crate) type WsWrite = SplitSink<batch_socket::Socket, Message>;
pub(crate) type WsRead = SplitStream<batch_socket::Socket>;

#[derive(Parser, Debug, Clone)]
#[command(name = "volts_stress_bench", about = "Volts broker stress benchmark")]
struct Cli {
    /// Path to the `volts-broker` binary (default: sibling of this executable).
    #[arg(long)]
    broker: Option<PathBuf>,
    /// Comma-separated groups, case ids or `prefix*` patterns (see `--list`), or `all`.
    #[arg(long, default_value = "all")]
    scenarios: String,
    /// Print the case catalog and exit.
    #[arg(long)]
    list: bool,
    /// Pin every spawned broker with `taskset -c <list>` (Linux), e.g. `0-7`
    /// (default: `$BROKER_CPUS`).
    #[arg(long)]
    broker_cpus: Option<String>,
    /// Pin load-generator pacer threads with `taskset`-style CPU list (Linux); default
    /// `$PUBLISHER_CPUS` or the inverse of `--broker-cpus` when set.
    #[arg(long)]
    publisher_cpus: Option<String>,
    /// Directory for broker data dirs and TLS/auth files (default: `$VOLTS_BENCH_DATA_DIR`,
    /// else the OS temp dir).
    #[arg(long)]
    data_root: Option<PathBuf>,
    /// Duration of the `soak.mixed` case (quick mode caps it at 5 s).
    #[arg(long, default_value_t = 300)]
    soak_secs: u64,
    /// Seconds a case may take before its group is abandoned and marked failed.
    #[arg(long, default_value_t = 900)]
    case_timeout_secs: u64,
    /// Total publish rate for the fanout cases (capped by `--fanout-egress-budget / subs`).
    #[arg(long, default_value_t = 20_000.0)]
    fanout_rate: f64,
    /// Egress frames/s budget that bounds the fanout publish rate at high subscriber counts.
    #[arg(long, default_value_t = 400_000.0)]
    fanout_egress_budget: f64,
    /// Write only the environment block (JSON) here.
    #[arg(long)]
    env_json: Option<PathBuf>,
    /// Write only the environment block (Markdown) here.
    #[arg(long)]
    env_markdown: Option<PathBuf>,
    /// Capture and write the environment block, then exit without running cases.
    #[arg(long)]
    env_only: bool,
    /// Offered publish rates (msg/s) for the ramp; `0` means unthrottled.
    #[arg(long, default_value = "1000,5000,10000,25000,50000,100000,200000,0")]
    steps: String,
    /// Subscriber counts for the ramp fanout matrix.
    #[arg(long, default_value = "1,10")]
    subs: String,
    /// Broker modes for the ramp: volatile,durable.
    #[arg(long, default_value = "volatile,durable")]
    modes: String,
    /// Seconds per ramp step.
    #[arg(long, default_value_t = 3.0)]
    step_secs: f64,
    /// Concurrent publisher connections.
    #[arg(long, default_value_t = 4)]
    publishers: usize,
    /// Outstanding replies per publisher when the offered rate is positive (paced steps).
    #[arg(long, default_value_t = 16_384)]
    publisher_window_paced: u64,
    /// Outstanding replies per publisher when the offered rate is unthrottled (`0` in `--steps`).
    #[arg(long, default_value_t = 2_048)]
    publisher_window_unthrottled: u64,
    /// WebSocket frames to queue before flushing the publisher sink (`0` = end of burst only).
    #[arg(long, default_value_t = 0)]
    publisher_send_batch_frames: usize,
    /// Encoded bytes to queue before flushing the publisher sink (`0` = disabled).
    #[arg(long, default_value_t = 0)]
    publisher_send_batch_bytes: usize,
    /// Flush queued publisher frames after this many microseconds (`0` = disabled).
    #[arg(long, default_value_t = 0)]
    publisher_send_batch_age_us: u64,
    /// Pacer algorithm for fixed-rate steps: `stock` (default) or lab `deadline`.
    #[arg(long, default_value = "stock", value_parser = ["stock", "deadline"])]
    pacer_mode: String,
    /// Final busy-wait budget in `deadline` pacer mode (microseconds; `0`, `2`, or `5` typical).
    #[arg(long, default_value_t = 0)]
    pacer_spin_us: u64,
    /// Whether paced publishers start together (`sync`) or with per-publisher stagger.
    #[arg(long, default_value = "sync", value_parser = ["sync", "staggered"])]
    pacer_phase: String,
    /// SOW records for the `query` cases.
    #[arg(long, default_value_t = 100_000)]
    sow_records: u64,
    /// Messages for the `bookmark` cases.
    #[arg(long, default_value_t = 50_000)]
    replay_messages: u64,
    /// Messages per phase for the `replication` scenario.
    #[arg(long, default_value_t = 200_000)]
    replication_messages: u64,
    /// Concurrent desktop users for the `trading_floor` scenario (25–40).
    #[arg(long, default_value_t = 30)]
    viewport_users: usize,
    /// Alias for `--viewport-users`.
    #[arg(long, hide = true)]
    users: Option<usize>,
    /// Broker memory profile passed as `--memory-profile`.
    #[arg(long, default_value = "desktop-8g")]
    memory_profile: String,
    /// Small CI-sized run.
    #[arg(long)]
    quick: bool,
    /// Label for this run (e.g. `baseline`, `upgraded`).
    #[arg(long, default_value = "run")]
    label: String,
    /// Write JSON results.
    #[arg(long)]
    json: Option<PathBuf>,
    /// Write Markdown tables.
    #[arg(long)]
    markdown: Option<PathBuf>,
    /// Compare with a saved baseline JSON; the run fails when the comparison finds a
    /// regression or cannot be made.
    #[arg(long)]
    json_diff: Option<PathBuf>,
    /// How much worse p99 or ingress may be than the baseline, in percent.
    #[arg(long, default_value_t = 25.0)]
    diff_tolerance_pct: f64,
    /// p99 increases smaller than this many milliseconds are never regressions.
    #[arg(long, default_value_t = 0.05)]
    diff_floor_ms: f64,
}

impl Cli {
    pub(crate) fn pacer_config(&self) -> pacer::PacerConfig {
        let mode = pacer::PacerMode::parse(&self.pacer_mode).unwrap_or(pacer::PacerMode::Stock);
        let phase = pacer::PacerPhase::parse(&self.pacer_phase).unwrap_or(pacer::PacerPhase::Sync);
        pacer::PacerConfig {
            mode,
            spin_us: self.pacer_spin_us,
            phase,
        }
    }

    pub(crate) fn publisher_credit(&self) -> PublisherCredit {
        PublisherCredit {
            window_paced: self.publisher_window_paced,
            window_unthrottled: self.publisher_window_unthrottled,
            send_batch_frames: self.publisher_send_batch_frames,
            send_batch_bytes: self.publisher_send_batch_bytes,
            send_batch_age: Duration::from_micros(self.publisher_send_batch_age_us),
        }
    }
}

fn parse_list<T: std::str::FromStr>(s: &str) -> Vec<T> {
    s.split(',')
        .filter_map(|p| p.trim().parse::<T>().ok())
        .collect()
}

fn find_after<'a>(text: &'a str, pat: &str) -> Option<&'a str> {
    let i = text.find(pat)?;
    Some(&text[i + pat.len()..])
}

fn find_u64(text: &str, pat: &str) -> Option<u64> {
    let rest = find_after(text, pat)?;
    let rest = rest.strip_prefix('"').unwrap_or(rest);
    let end = rest
        .as_bytes()
        .iter()
        .position(|b| !b.is_ascii_digit())
        .unwrap_or(rest.len());
    rest[..end].parse().ok()
}

fn find_str<'a>(text: &'a str, pat: &str) -> Option<&'a str> {
    let rest = find_after(text, pat)?;
    let rest = rest.strip_prefix('"')?;
    let end = rest.find('"')?;
    Some(&rest[..end])
}

// ---------------------------------------------------------------------------
// Broker process management
// ---------------------------------------------------------------------------

struct BrokerSpec {
    exe: PathBuf,
    ws_port: u16,
    admin_port: u16,
    data_dir: Option<PathBuf>,
    memory_profile: String,
    extra_env: Vec<(String, String)>,
    extra_args: Vec<String>,
}

/// `taskset -c` CPU list for every spawned broker (`--broker-cpus`); Linux only.
static BROKER_CPUS: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
/// Root for broker data directories (`--data-root`), so durable runs can target a chosen
/// filesystem (on WSL2: the ext4 VHD, never `/mnt/c`).
static DATA_ROOT: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
/// Every distinct broker command line this run launched, for the environment block.
static LAUNCHES: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn broker_cpus() -> Option<&'static str> {
    BROKER_CPUS.get().and_then(|c| c.as_deref())
}

fn data_root() -> PathBuf {
    DATA_ROOT.get().cloned().unwrap_or_else(std::env::temp_dir)
}

struct Broker {
    child: Child,
    ws_url: String,
    admin: String,
    spec: BrokerSpec,
    #[cfg(feature = "native-codecs")]
    idle: Option<idle::Sessions>,
    #[cfg(feature = "benchmark-idle-tests")]
    idle_query: Option<Mutex<idle_query::Session>>,
}

// Ask the kernel for two distinct ports and hold both until just before
// spawn. Releasing the first listener before the second bind can hand the
// same port back. The broker must still bind them after the handoff.
fn reserve_ports() -> std::io::Result<[std::net::TcpListener; 2]> {
    Ok([
        std::net::TcpListener::bind("127.0.0.1:0")?,
        std::net::TcpListener::bind("127.0.0.1:0")?,
    ])
}

#[test]
fn broker_ports_are_distinct_and_reserved_until_handoff() {
    let ports = reserve_ports().unwrap();
    let ws = ports[0].local_addr().unwrap();
    let admin = ports[1].local_addr().unwrap();
    assert_ne!(ws, admin);
    for addr in [ws, admin] {
        assert!(addr.ip().is_loopback());
        assert_ne!(addr.port(), 0);
        assert!(std::net::TcpListener::bind(addr).is_err());
    }
}

fn bench_tmp_dir(tag: &str) -> PathBuf {
    let dir = data_root().join(format!(
        "volts-stress-bench-{}-{tag}-{}",
        std::process::id(),
        now_ns() % 1_000_000_000
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("bench tmp dir");
    dir
}

impl Broker {
    fn spawn(
        exe: &Path,
        memory_profile: &str,
        data_dir: Option<PathBuf>,
        extra_env: Vec<(String, String)>,
    ) -> Self {
        Self::spawn_with(exe, memory_profile, data_dir, extra_env, vec![], false)
    }

    /// Like [`Self::spawn`] with extra CLI arguments; `tls` switches the URL to `wss://`.
    fn spawn_with(
        exe: &Path,
        memory_profile: &str,
        data_dir: Option<PathBuf>,
        extra_env: Vec<(String, String)>,
        extra_args: Vec<String>,
        tls: bool,
    ) -> Self {
        // Keep load-generator scheduling independent of the child broker.
        // Explicit per-scenario settings still take precedence.
        let mut extra_env = extra_env;
        if let Ok(value) = std::env::var("VOLTS_BENCH_BROKER_WORKERS") {
            let workers = value.parse::<usize>().expect("broker worker count");
            assert!(workers > 0, "broker worker count must be positive");
            if !extra_env.iter().any(|(k, _)| k == "TOKIO_WORKER_THREADS") {
                extra_env.push(("TOKIO_WORKER_THREADS".into(), workers.to_string()));
            }
        }
        let ports = reserve_ports().expect("reserve broker loopback ports");
        #[cfg(feature = "native-codecs")]
        let (extra_args, idle) = idle::configure(extra_args, tls, data_dir.is_some());
        let spec = BrokerSpec {
            exe: exe.to_path_buf(),
            ws_port: ports[0].local_addr().expect("WebSocket address").port(),
            admin_port: ports[1].local_addr().expect("admin address").port(),
            data_dir,
            memory_profile: memory_profile.to_string(),
            extra_env,
            extra_args,
        };
        drop(ports);
        let child = spec.launch();
        let scheme = if tls { "wss" } else { "ws" };
        let mut b = Self {
            child,
            ws_url: format!("{scheme}://127.0.0.1:{}/v1/ws", spec.ws_port),
            admin: format!("127.0.0.1:{}", spec.admin_port),
            spec,
            #[cfg(feature = "native-codecs")]
            idle: None,
            #[cfg(feature = "benchmark-idle-tests")]
            idle_query: None,
        };
        b.spec.wait_ready(&mut b.child);
        #[cfg(feature = "benchmark-idle-tests")]
        if std::env::var_os("VOLTS_BENCH_IDLE_QUERY").is_some() {
            b.idle_query = Some(Mutex::new(idle_query::open(&b)));
        }
        #[cfg(feature = "native-codecs")]
        if let Some(config) = idle {
            b.idle = Some(config.open(&b).expect("J2 authenticated idle bindings"));
        }
        b
    }

    fn pid(&self) -> u32 {
        self.child.id()
    }

    /// SIGKILL without restarting (the caller may damage files, then [`Self::restart`]).
    fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    /// Relaunch on the same ports and data dir; returns the time until both listeners accept.
    fn restart(&mut self) -> Duration {
        let start = Instant::now();
        self.child = self.spec.launch();
        self.spec.wait_ready(&mut self.child);
        start.elapsed()
    }

    /// Peak resident set of the broker process so far (`VmHWM`), in MB; 0 where unavailable.
    fn peak_rss_mb(&self) -> f64 {
        proc_status_kb(self.pid(), "VmHWM:") as f64 / 1024.0
    }

    /// SIGKILL (crash) then restart on the same ports and data dir.
    fn crash_and_restart(&mut self) -> Duration {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let start = Instant::now();
        self.child = self.spec.launch();
        self.spec.wait_ready(&mut self.child);
        start.elapsed()
    }

    fn metrics(&self) -> Value {
        http_get_json(&self.admin, "/metrics").unwrap_or(Value::Null)
    }

    fn enqueue_rejected(&self) -> u64 {
        self.metrics()
            .pointer("/instrumentation/queues/enqueue_rejected")
            .and_then(|v| v.as_u64())
            .unwrap_or(0)
    }
}

impl BrokerSpec {
    fn launch(&self) -> Child {
        let mut args: Vec<String> = vec![
            "--ws-bind".into(),
            format!("127.0.0.1:{}", self.ws_port),
            "--admin-bind".into(),
            format!("127.0.0.1:{}", self.admin_port),
            "--profile".into(),
            "dev".into(),
        ];
        if !self.memory_profile.is_empty() && self.memory_profile != "ci" {
            args.push("--memory-profile".into());
            args.push(self.memory_profile.clone());
        }
        if let Some(dir) = &self.data_dir {
            args.push("--data-dir".into());
            args.push(dir.display().to_string());
        }
        args.extend(self.extra_args.iter().cloned());
        let pinned = broker_cpus().filter(|_| cfg!(target_os = "linux"));
        let mut cmd = match pinned {
            Some(cpus) => {
                let mut c = Command::new("taskset");
                c.arg("-c").arg(cpus).arg(&self.exe);
                c
            }
            None => Command::new(&self.exe),
        };
        cmd.args(&args).env("RUST_LOG", "error");
        for (k, v) in &self.extra_env {
            cmd.env(k, v);
        }
        record_launch(pinned, &self.extra_env, &args);
        cmd.stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn volts-broker")
    }

    fn wait_ready(&self, child: &mut Child) {
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(30) {
            if let Some(status) = child.try_wait().expect("query broker process") {
                panic!(
                    "volts-broker exited before readiness ({status}, ws={}, admin={})",
                    self.ws_port, self.admin_port
                );
            }
            if StdTcpStream::connect(("127.0.0.1", self.ws_port)).is_ok()
                && StdTcpStream::connect(("127.0.0.1", self.admin_port)).is_ok()
            {
                return;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        panic!(
            "volts-broker did not become ready in 30s (pid={}, ws={}, admin={})",
            child.id(),
            self.ws_port,
            self.admin_port
        );
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(dir) = &self.spec.data_dir {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

fn http_get_json(addr: &str, path: &str) -> Option<Value> {
    let mut s = StdTcpStream::connect(addr).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(10))).ok()?;
    write!(
        s,
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
    )
    .ok()?;
    let mut buf = Vec::new();
    s.read_to_end(&mut buf).ok()?;
    let text = String::from_utf8_lossy(&buf);
    let (head, body) = text.split_once("\r\n\r\n")?;
    let body = if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        dechunk(body)
    } else {
        body.to_string()
    };
    serde_json::from_str(&body).ok()
}

fn dechunk(body: &str) -> String {
    let mut out = String::new();
    let mut rest = body;
    while let Some((len_line, tail)) = rest.split_once("\r\n") {
        let Ok(len) = usize::from_str_radix(len_line.trim(), 16) else {
            break;
        };
        if len == 0 || tail.len() < len {
            break;
        }
        out.push_str(&tail[..len]);
        rest = tail[len..].trim_start_matches("\r\n");
    }
    out
}

#[derive(Debug, Clone, Copy, Default)]
struct ProcSample {
    cpu_ticks: u64,
    rss_kb: u64,
    at: Option<Instant>,
}

fn proc_sample(pid: u32) -> ProcSample {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let cpu_ticks = stat
        .rsplit_once(')')
        .map(|(_, rest)| {
            let f: Vec<&str> = rest.split_whitespace().collect();
            let ut = f.get(11).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
            let st = f.get(12).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
            ut + st
        })
        .unwrap_or(0);
    let rss_kb = std::fs::read_to_string(format!("/proc/{pid}/statm"))
        .ok()
        .and_then(|s| {
            s.split_whitespace()
                .nth(1)
                .and_then(|p| p.parse::<u64>().ok())
        })
        .map(|pages| pages * 4)
        .unwrap_or(0);
    ProcSample {
        cpu_ticks,
        rss_kb,
        at: Some(Instant::now()),
    }
}

/// A `kB` field of `/proc/<pid>/status` (`VmHWM:`, `VmRSS:`); 0 where unavailable.
fn proc_status_kb(pid: u32, field: &str) -> u64 {
    std::fs::read_to_string(format!("/proc/{pid}/status"))
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with(field))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|v| v.parse().ok())
        })
        .unwrap_or(0)
}

/// Record a broker command line with ports and paths normalized, so repeats collapse.
fn record_launch(pinned: Option<&str>, env: &[(String, String)], args: &[String]) {
    let mut parts = Vec::new();
    for (k, v) in env {
        let v = if k == "VOLTS_REPLICATE_FROM" {
            "ws://<primary-admin>"
        } else {
            v.as_str()
        };
        parts.push(format!("{k}={v}"));
    }
    if let Some(c) = pinned {
        parts.push(format!("taskset -c {c}"));
    }
    parts.push("volts-broker".into());
    let mut it = args.iter();
    while let Some(a) = it.next() {
        parts.push(a.clone());
        match a.as_str() {
            "--ws-bind" | "--admin-bind" => {
                it.next();
                parts.push("127.0.0.1:<port>".into());
            }
            "--data-dir" | "--tls-cert" | "--tls-key" | "--auth-file" => {
                it.next();
                parts.push(format!("<{}>", &a[2..]));
            }
            _ => {}
        }
    }
    let line = parts.join(" ");
    let mut g = LAUNCHES.lock().expect("launches");
    if !g.contains(&line) {
        g.push(line);
    }
}

fn cpu_pct(a: ProcSample, b: ProcSample) -> f64 {
    let (Some(ta), Some(tb)) = (a.at, b.at) else {
        return 0.0;
    };
    let wall = tb.duration_since(ta).as_secs_f64().max(1e-6);
    (b.cpu_ticks.saturating_sub(a.cpu_ticks) as f64 / 100.0) / wall * 100.0
}

// ---------------------------------------------------------------------------
// WebSocket client helpers
// ---------------------------------------------------------------------------

/// How to reach a broker URL: TLS trust roots and the `HELLO` token, when it needs them.
#[derive(Clone, Default)]
struct EndpointAuth {
    tls: Option<Arc<tokio_rustls::rustls::ClientConfig>>,
    token: Option<String>,
}

/// Per-URL connection settings, so every helper works unchanged against TLS/auth brokers.
static ENDPOINTS: Mutex<Vec<(String, EndpointAuth)>> = Mutex::new(Vec::new());

fn register_endpoint(url: &str, auth: EndpointAuth) {
    let mut g = ENDPOINTS.lock().expect("endpoints");
    g.retain(|(u, _)| u != url);
    g.push((url.to_string(), auth));
}

fn endpoint(url: &str) -> EndpointAuth {
    ENDPOINTS
        .lock()
        .expect("endpoints")
        .iter()
        .find(|(u, _)| u == url)
        .map(|(_, a)| a.clone())
        .unwrap_or_default()
}

/// TCP (+ TLS) + WebSocket upgrade, without `HELLO`.
async fn ws_open(url: &str) -> Result<Ws, String> {
    let auth = endpoint(url);
    let mut request = url.into_client_request().map_err(|e| e.to_string())?;
    request.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        HeaderValue::from_static("flux.json.v1"),
    );
    let config = WebSocketConfig {
        max_message_size: Some(512 << 20),
        max_frame_size: Some(512 << 20),
        ..Default::default()
    };
    let authority = url
        .split("://")
        .nth(1)
        .and_then(|r| r.split('/').next())
        .ok_or("bad url")?;
    let tcp = TcpStream::connect(authority)
        .await
        .map_err(|e| e.to_string())?;
    tcp.set_nodelay(true).map_err(|e| e.to_string())?;
    let stream: Box<dyn Io> = match auth.tls {
        Some(cfg) => {
            let name = tokio_rustls::rustls::pki_types::ServerName::try_from("localhost")
                .map_err(|e| e.to_string())?;
            let tls = tokio_rustls::TlsConnector::from(cfg)
                .connect(name, tcp)
                .await
                .map_err(|e| e.to_string())?;
            Box::new(tls)
        }
        None => Box::new(tcp),
    };
    let (ws, _) = tokio_tungstenite::client_async_with_config(request, stream, Some(config))
        .await
        .map_err(|e| e.to_string())?;
    Ok(ws)
}

async fn ws_connect(url: &str, client: &str) -> (WsWrite, WsRead) {
    ws_connect_policy(url, client, false).await
}

async fn ws_connect_policy(url: &str, client: &str, strict: bool) -> (WsWrite, WsRead) {
    let ws = ws_open(url).await.expect("ws connect");
    let (mut write, mut read) = batch_socket::Socket::new(ws, url, client).split();
    let mut hello = json!({"op":"HELLO","rid":"h","versions":[1],"client":client,"capabilities":["snapshot","progress"]});
    if strict {
        hello["capabilities"] = json!(["snapshot", "progress", "strict_receipt"]);
    }
    if let Some(token) = endpoint(url).token {
        hello["token"] = json!(token);
    }
    write
        .send(Message::Text(hello.to_string()))
        .await
        .expect("hello");
    loop {
        let msg = read.next().await.expect("welcome").expect("welcome frame");
        if let Message::Text(t) = msg {
            if t.contains("WELCOME") {
                if strict {
                    let v: Value = serde_json::from_str(&t).expect("strict WELCOME JSON");
                    assert!(
                        v["op"] == "WELCOME"
                            && v["version"] == 1
                            && v["rid"] == "h"
                            && v["capabilities"].as_array().is_some_and(|caps| {
                                caps.iter().any(|c| c.as_str() == Some("strict_receipt"))
                            }),
                        "strict_receipt capability missing in WELCOME"
                    );
                }
                break;
            }
            if t.contains("\"ERROR\"") {
                panic!("HELLO rejected: {t}");
            }
        }
    }
    (write, read)
}

#[derive(Debug, Default, Clone, serde::Serialize)]
struct SnapshotStats {
    rows: u64,
    rows_frames: u64,
    max_frame_bytes: u64,
    total_bytes: u64,
    ms: f64,
    cut: u64,
    replay_frames: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    audit_end: Option<String>,
    error: Option<String>,
    /// The `ROWS` frames, to audit once the clock has stopped.
    #[serde(skip)]
    frames: Vec<String>,
}

/// SUBSCRIBE and consume through `SNAPSHOT_END` (or the replay boundary for bookmark subscribes).
pub(crate) async fn subscribe(
    write: &mut WsWrite,
    read: &mut WsRead,
    sid: &str,
    topic: &str,
    filter: Option<&str>,
    extra: Value,
    on_frame: &mut (dyn FnMut(String) + Send),
) -> SnapshotStats {
    subscribe_inner::<false>(write, read, sid, topic, filter, extra, on_frame).await
}

// Only replay_from stores and rechecks every buffered entry after the end marker.
// Other consumers keep their original synchronous classification semantics.
async fn subscribe_inner<const AUDIT_REPLAY: bool>(
    write: &mut WsWrite,
    read: &mut WsRead,
    sid: &str,
    topic: &str,
    filter: Option<&str>,
    extra: Value,
    on_frame: &mut (dyn FnMut(String) + Send),
) -> SnapshotStats {
    let boundary = boundary_from_subscribe_extra(&extra);
    let mut sub = json!({"op":"SUBSCRIBE","rid":format!("s-{sid}"),"sid":sid,"topic":topic,"mode":"SOW_AND_DELTAS"});
    if let Some(f) = filter {
        sub["where"] = json!(f);
    }
    if let Value::Object(extra) = extra {
        for (k, v) in extra {
            sub[k] = v;
        }
    }
    let prefix = if AUDIT_REPLAY && boundary == ReplayBoundaryKind::Replay {
        Some(format!(
            r#"{{"op":"UPSERT","sid":{},"epoch":"#,
            serde_json::to_string(sid).unwrap()
        ))
    } else {
        None
    };
    let start = Instant::now();
    write
        .send(Message::Text(sub.to_string()))
        .await
        .expect("subscribe");
    let mut stats = SnapshotStats::default();
    let end_label = match boundary {
        ReplayBoundaryKind::Snapshot => "SNAPSHOT_END",
        ReplayBoundaryKind::Replay => "REPLAY_END",
    };
    loop {
        // Poll buffered messages once before arming the inactivity timeout.
        // When the socket would block, await the same read with its deadline.
        let mut receive = read.next();
        let next = if AUDIT_REPLAY {
            match futures_util::poll!(&mut receive) {
                std::task::Poll::Ready(result) => Ok(result),
                std::task::Poll::Pending => {
                    tokio::time::timeout(Duration::from_secs(60), receive).await
                }
            }
        } else {
            tokio::time::timeout(Duration::from_secs(60), receive).await
        };
        let Ok(Some(Ok(msg))) = next else {
            stats.error = Some(format!("timeout waiting for {end_label}"));
            break;
        };
        let Message::Text(t) = msg else { continue };
        stats.total_bytes += t.len() as u64;
        if prefix.as_ref().is_some_and(|key| t.starts_with(key)) {
            stats.replay_frames += 1;
            on_frame(t);
            continue;
        }
        match classify_subscribe_frame(boundary, sid, t) {
            SubscribeFrame::Skip | SubscribeFrame::Heartbeat => {}
            SubscribeFrame::Error(e) => {
                stats.error = Some(e);
                break;
            }
            SubscribeFrame::Rows(frame) => {
                stats.rows_frames += 1;
                stats.max_frame_bytes = stats.max_frame_bytes.max(frame.len() as u64);
                stats.rows += frame.matches("\"version\":").count() as u64;
                stats.frames.push(frame);
            }
            SubscribeFrame::ReplayData(frame) => {
                stats.replay_frames += 1;
                on_frame(frame);
            }
            SubscribeFrame::End { frame, cut } => {
                stats.cut = cut;
                stats.audit_end = Some(frame);
                break;
            }
        }
    }
    stats.ms = start.elapsed().as_secs_f64() * 1e3;
    stats
}

fn spawn_reader<F>(mut read: WsRead, mut handler: F) -> tokio::task::JoinHandle<()>
where
    F: FnMut(&str) + Send + 'static,
{
    tokio::spawn(async move {
        while let Some(Ok(msg)) = read.next().await {
            if let Message::Text(t) = msg {
                handler(&t);
            }
        }
    })
}

// ---------------------------------------------------------------------------
// Scenario: step-ramp breakpoint
// ---------------------------------------------------------------------------

// Read only the spawned broker, after the case and its RSS sample.
fn save_bench_metrics(cli: &Cli, broker: &Broker, id: &str, topic: &str) {
    let Some(dir) = std::env::var_os("VOLTS_BENCH_METRICS_DIR").filter(|v| !v.is_empty()) else {
        return;
    };
    fn pick(src: &Value, keys: &str) -> Value {
        let mut out = json!({});
        for k in keys.split_whitespace() {
            out[k] = src[k].clone();
        }
        out
    }
    let m = broker.metrics();
    let stats = http_get_json(&broker.admin, &format!("/admin/v1/stats?topic={topic}"))
        .unwrap_or(Value::Null);
    let diag = http_get_json(&broker.admin, "/admin/v1/diagnostics").unwrap_or(Value::Null);
    let t = &stats["topics"][0];
    let d = &t["durable"];
    let sync = &d["walSync"];
    let mut metrics = pick(
        &m,
        "received rejected deduplicated committed eligible enqueued \
        transmitted expired evicted slow_clients snapshot_overruns wal checkpoints \
        checkpoint_failures egress egress_after_close_refused direct_single_reader",
    );
    metrics["instrumentation"] = pick(&m["instrumentation"], "queues");
    let mut state = pick(
        t,
        "committedOffset sowRecords sowKeyCap replayWindow held subscriptionCount",
    );
    state["durable"] = Value::Null;
    if d.is_object() {
        let mut lane = pick(
            d,
            "walSegments walBytes walEarliestOffset checkpointOffset \
            uncheckpointedEntries msSinceCheckpoint",
        );
        lane["walSync"] = pick(
            sync,
            "appendedThrough writtenThrough submittedThrough \
            syncedThrough inFlight oldestUnsyncedMs inlineSyncs backgroundSyncs syncFailures",
        );
        lane["walSync"]["isFenced"] = json!(sync.get("fenced").map(|v| !v.is_null()));
        state["durable"] = lane;
    }
    let complete = m["instrumentation"]["queues"]["enqueue_rejected"].is_u64()
        && t["topic"].as_str() == Some(topic)
        && t["committedOffset"].is_u64()
        && diag["topicOwnerWorkGrouping"].is_object()
        && (broker.spec.data_dir.is_none() || sync["syncedThrough"].is_u64());
    #[cfg(feature = "native-codecs")]
    if let Some(sessions) = &broker.idle {
        sessions.verify(broker).expect("J2 idle session audit");
    }
    #[cfg(feature = "benchmark-idle-tests")]
    if let Some(session) = &broker.idle_query {
        idle_query::verify(&mut session.lock().unwrap());
    }
    let payload = json!({
        "case": id, "brokerPid": broker.pid(), "topic": topic, "complete": complete,
        "metrics": metrics, "topicStats": state, "slowClientDefault": stats["slowClientDefault"],
        "diagnostics": pick(&diag, "topicOwnerWorkGrouping"),
    });
    let stem = cli
        .json
        .as_deref()
        .and_then(Path::file_stem)
        .and_then(|s| s.to_str())
        .unwrap_or(cli.label.as_str());
    let stem: String = stem
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || "-_.".contains(c) {
                c
            } else {
                '_'
            }
        })
        .collect();
    let path = PathBuf::from(dir).join(format!("{stem}.{id}.metrics.json"));
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap_or_else(|e| panic!("cannot create {}: {e}", path.display()));
    serde_json::to_writer_pretty(&mut file, &payload).expect("write benchmark counters");
    writeln!(file).expect("finish benchmark counters");
    eprintln!("[metrics] {} complete={complete}", path.display());
}

async fn run_ramp(
    cli: &Cli,
    exe: &Path,
    keep: &(dyn Fn(&str, usize) -> bool + Sync),
) -> Vec<RampConfigResult> {
    let steps: Vec<u64> = parse_list(&cli.steps);
    let subs_list: Vec<usize> = parse_list(&cli.subs);
    let modes: Vec<String> = cli.modes.split(',').map(|s| s.trim().to_string()).collect();
    let mut out = Vec::new();
    for mode in &modes {
        for &subs in &subs_list {
            if !keep(mode, subs) {
                continue;
            }
            let strict = receipt_audit::strict_requested();
            assert!(
                !strict || mode == "durable",
                "VOLTS_BENCH_STRICT=1 requires --modes durable"
            );
            let data_dir = (mode == "durable").then(|| bench_tmp_dir("ramp"));
            let broker = Broker::spawn(exe, &cli.memory_profile, data_dir, vec![]);
            let topic = "bench.ramp";
            let mut sinks = Vec::new();
            let mut readers = Vec::new();
            // Open the socket on its owning reactor. Keep abort + join at
            // teardown so an early EOF is still a failed workload.
            let count = std::env::var("VOLTS_BENCH_READ_LOOPS")
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(0)
                .min(10)
                .min(subs);
            let mut loops = Vec::new();
            for _ in 0..count {
                let (ready, started) = tokio::sync::oneshot::channel();
                let (stop, mut shutdown) = tokio::sync::oneshot::channel();
                let thread = tokio::task::spawn_blocking(move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .event_interval(7)
                        .build()
                        .expect("reader reactor");
                    rt.block_on(async move {
                        let _ = ready.send(tokio::runtime::Handle::current());
                        loop {
                            tokio::select! {
                                _ = &mut shutdown => break,
                                _ = tokio::task::yield_now() => {},
                            }
                        }
                    });
                });
                loops.push((started.await.expect("reader runtime"), stop, thread));
            }
            eprintln!("[receiver] {} dedicated read loops", loops.len());
            for s in 0..subs {
                let rt = if loops.is_empty() {
                    tokio::runtime::Handle::current()
                } else {
                    loops[s % count].0.clone()
                };
                let url = broker.ws_url.clone();
                let sink = Arc::new(LatSink::default());
                let sink2 = sink.clone();
                let (ready, started) = tokio::sync::oneshot::channel();
                let reader = rt.spawn(async move {
                    let (mut w, mut r) = ws_connect(&url, "stress-bench-sub").await;
                    let sub = subscribe(
                        &mut w,
                        &mut r,
                        &format!("ramp-{s}"),
                        topic,
                        None,
                        Value::Null,
                        &mut |_| {},
                    )
                    .await;
                    assert!(sub.error.is_none(), "{:?}", sub.error);
                    let ws = w.reunite(r).expect("matching ramp socket halves");
                    let _ = ready.send(());
                    ws.drain(&sink2).await
                });
                started.await.expect("subscriber ready");
                readers.push(reader);
                sinks.push(sink);
            }
            eprintln!("[ramp] mode={mode} subs={subs} strict={strict} receipt audit enabled");
            let mut results = Vec::new();
            let mut audit_failures = Vec::new();
            if !cli.quick {
                let peak: f64 = parse_list::<u64>(&cli.steps)
                    .into_iter()
                    .filter(|&r| r > 0)
                    .map(|r| r as f64)
                    .fold(0.0, f64::max);
                if peak > 0.0 {
                    let pubs = cli.publishers.max(1);
                    match driver::calibrate_driver(peak, pubs, 2.0, cli.publisher_credit()).await {
                        Ok(c) => eprintln!(
                            "[ramp] driver calibration: {:.0} msg/s offered, {:.0} achieved ({:.1}× headroom), ack p99 {:?}",
                            c.offered_rate, c.achieved_rate, c.headroom_ratio, c.p99_ms
                        ),
                        Err(e) => audit_failures.push(format!("driver calibration: {e}")),
                    }
                }
            }
            let mut saturated = false;
            for (i, &rate) in steps.iter().enumerate() {
                if saturated && rate != 0 {
                    continue;
                }
                let step_id = (i + 1) as u64;
                let rejected_before = broker.enqueue_rejected();
                let pubs = cli.publishers.max(1);
                let key_slice = 10_000 / pubs as u64;
                let cfg = LoadCfg {
                    topic: topic.into(),
                    publishers: pubs,
                    rate: (rate > 0).then(|| rate as f64 / pubs as f64),
                    secs: cli.step_secs,
                    window: 0,
                    track_ack: false,
                    send_batch_frames: 0,
                    send_batch_bytes: 0,
                    send_batch_age: Duration::ZERO,
                }
                .with_publisher_credit(cli.publisher_credit(), rate as f64);
                let Loaded {
                    res,
                    verdict,
                    e2e,
                    worst_reader,
                    tail,
                    worst_reader_tail,
                    worst_reader_tail_150,
                    reader_tails,
                    drain_secs,
                    drain_debt,
                    actual_duration_secs,
                    cpu,
                    submit_to_reader: loaded_submit,
                    paced_driver: loaded_paced,
                } = run_load(&broker.ws_url, broker.pid(), &sinks, &cfg, |p, m| {
                    ramp_body(p, key_slice, m)
                })
                .await;
                if let Some(why) = verdict.failure() {
                    audit_failures.push(format!("ramp step {step_id}: subscribers {why}"));
                }
                if res.acked == 0
                    || res.acked != res.sent
                    || res.sent != res.intended
                    || res.acked != res.receipts.valid()
                    || (strict && res.receipts.durable != res.acked)
                    || (mode == "volatile" && res.receipts.applied != res.acked)
                    || res.errors != 0
                {
                    audit_failures.push(format!(
                        "ramp step {step_id}: intended={} submitted={} acked={} refused={} unresolved={} errors={} audit={:?}",
                        res.intended, res.sent, res.acked, res.refused, res.unresolved, res.errors, res.receipts
                    ));
                }
                let send_lag = latency_pct(&res.send_lag);
                let scheduled_to_ack = latency_pct(&res.ack_lat);
                let mut step = LoadStep {
                    receipt_audit: res.receipts,
                    offered: if rate == 0 {
                        "max".into()
                    } else {
                        rate.to_string()
                    },
                    offered_rate: rate as f64,
                    intended: res.intended,
                    submitted: res.sent,
                    published: res.acked,
                    refused: res.refused,
                    unresolved: res.unresolved,
                    observed: verdict.received,
                    achieved_in: res.acked as f64 / res.ack_secs.max(1e-6),
                    fanout_out: verdict.received as f64 / (res.ack_secs + drain_secs).max(1e-6),
                    latency: e2e,
                    worst_reader,
                    send_lag,
                    scheduled_to_ack,
                    scheduled_to_reader: e2e,
                    due_to_reader_p999_ms: worst_reader.p999_ms,
                    max_reader_p999_ms: reader_tails.max_p999_ms,
                    max_reader_p9999_ms: reader_tails.max_p9999_ms,
                    min_reader_samples: reader_tails.min_samples,
                    window_oldest_age: latency_pct(&res.window_oldest_age),
                    window_blocked_ms: res.blocked.as_secs_f64() * 1e3,
                    drops: verdict.missing,
                    broker_rejected: broker.enqueue_rejected().saturating_sub(rejected_before),
                    errors: res.errors,
                    cpu_pct: cpu,
                    rss_mb: proc_sample(broker.pid()).rss_kb as f64 / 1024.0,
                    gaps: verdict.gaps,
                    duplicates: verdict.duplicates,
                    mismatched: verdict.mismatched(),
                    drain_debt,
                    valid_samples: tail.valid_samples,
                    over_150us: tail.over_150us,
                    p99_le_150us_exact: scoreboard::p99_le_150us_exact(
                        tail.valid_samples,
                        tail.over_150us,
                    ),
                    worst_reader_valid_samples_150us: worst_reader_tail_150.valid_samples,
                    worst_reader_over_150us: worst_reader_tail_150.over_150us,
                    worst_reader_p99_le_150us_exact: scoreboard::p99_le_150us_exact(
                        worst_reader_tail_150.valid_samples,
                        worst_reader_tail_150.over_150us,
                    ),
                    capture_flag_cached: latency::capture_flag_cached(),
                    over_400us: tail.over_400us,
                    p99_le_400us_exact: scoreboard::p99_le_400us_exact(
                        tail.valid_samples,
                        tail.over_400us,
                    ),
                    worst_reader_valid_samples: worst_reader_tail.valid_samples,
                    worst_reader_over_400us: worst_reader_tail.over_400us,
                    worst_reader_p99_le_400us_exact: scoreboard::p99_le_400us_exact(
                        worst_reader_tail.valid_samples,
                        worst_reader_tail.over_400us,
                    ),
                    submit_to_reader: loaded_submit,
                    paced_driver: loaded_paced,
                    ..Default::default()
                };
                step.fill_comparable_fields(subs, drain_secs, actual_duration_secs);
                eprintln!(
                    "  offered={:>7} in={:>9.0}/s out={:>9.0}/s p50={} p99={} p99.9={} max={:.3} ms drops={} cpu={:.0}% rss={:.0}MB",
                    step.offered, step.achieved_in, step.fanout_out, e2e.p50(), e2e.p99(), e2e.p999(), e2e.max_ms, step.drops, step.cpu_pct, step.rss_mb
                );
                if rate > 0 && step.achieved_in < 0.6 * rate as f64 {
                    saturated = true;
                }
                results.push(step);
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
            for h in readers {
                h.abort();
                match h.await {
                    Err(e) if e.is_cancelled() => {}
                    other => {
                        audit_failures.push(format!("reader stopped before teardown: {other:?}"))
                    }
                }
            }
            for (_, stop, thread) in loops {
                let _ = stop.send(());
                thread.await.expect("reader reactor shutdown");
            }
            let mut analyzed = analyze_ramp(mode, subs, results);
            analyzed.audit_failures.extend(audit_failures);
            analyzed.peak_rss_mb = broker.peak_rss_mb();
            out.push(analyzed);
            save_bench_metrics(cli, &broker, &format!("ramp.{mode}.{subs}sub"), topic);
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Scenario: slow-consumer isolation
// ---------------------------------------------------------------------------

/// Each run's figures, and what the four fast subscribers received.
async fn run_slow(cli: &Cli, exe: &Path) -> Vec<(Value, Verdict)> {
    let rate = if cli.quick { 10_000.0 } else { 20_000.0 };
    let secs = if cli.quick { 2.0 } else { 6.0 };
    let mut runs = Vec::new();
    for stalled in [false, true] {
        let broker = Broker::spawn(exe, &cli.memory_profile, None, vec![]);
        let topic = "bench.slow";
        let mut sinks = Vec::new();
        let mut keep = Vec::new();
        for s in 0..4 {
            let (mut w, mut r) = ws_connect(&broker.ws_url, "stress-bench-fast").await;
            let _ = subscribe(
                &mut w,
                &mut r,
                &format!("fast-{s}"),
                topic,
                None,
                Value::Null,
                &mut |_| {},
            )
            .await;
            let sink = Arc::new(LatSink::default());
            let s2 = sink.clone();
            keep.push((w, spawn_reader(r, move |t| s2.record(t))));
            sinks.push(sink);
        }
        let mut stalled_conn = None;
        if stalled {
            let (mut w, mut r) = ws_connect(&broker.ws_url, "stress-bench-stalled").await;
            let _ = subscribe(
                &mut w,
                &mut r,
                "stalled",
                topic,
                None,
                Value::Null,
                &mut |_| {},
            )
            .await;
            // Never read again: the socket and broker queue for this subscriber fill up.
            stalled_conn = Some((w, r));
        }
        let rej0 = broker.enqueue_rejected();
        let pubs = cli.publishers.max(1);
        let cfg = LoadCfg {
            topic: topic.into(),
            publishers: pubs,
            rate: Some(rate / pubs as f64),
            secs,
            window: 0,
            track_ack: true,
            send_batch_frames: 0,
            send_batch_bytes: 0,
            send_batch_age: Duration::ZERO,
        }
        .with_publisher_credit(cli.publisher_credit(), rate);
        let loaded = run_load(&broker.ws_url, broker.pid(), &sinks, &cfg, |p, m| {
            ramp_body(p, 2_500, m)
        })
        .await;
        let (res, pct, fast_drops) = (loaded.res, loaded.e2e, loaded.verdict.missing);
        let ack_pct = latency_pct(&res.ack_lat);
        let metrics = broker.metrics();
        let rejected = broker.enqueue_rejected().saturating_sub(rej0);
        eprintln!(
            "[slow] stalled={stalled}: published {} fast-sub p50 {} p99 {} p99.9 {} max {:.3} ms, fast drops {fast_drops}, broker rejected {rejected}, ack p99 {}",
            res.acked, pct.p50(), pct.p99(), pct.p999(), pct.max_ms, ack_pct.p99()
        );
        let run = json!({
            "stalledSubscriber": stalled,
            "offeredRate": rate,
            "published": res.acked,
            "fastSubscribers": 4,
            "fastLatency": pct,
            "fastDrops": fast_drops,
            "publisherAck": ack_pct,
            "brokerRejectedForStalled": rejected,
            "slowConsumerDisconnects": metrics.pointer("/slowConsumerDisconnects").cloned().unwrap_or(Value::Null),
            "cpuPct": loaded.cpu,
            "peakRssMb": broker.peak_rss_mb(),
        });
        runs.push((run, loaded.verdict));
        drop(stalled_conn);
        for (w, h) in keep {
            drop(w);
            h.abort();
        }
    }
    runs
}

// ---------------------------------------------------------------------------
// Scenario: bookmark replay + crash recovery
// ---------------------------------------------------------------------------

#[derive(Debug, Default, serde::Serialize)]
struct ReplayCheck {
    bookmark: String,
    frames: u64,
    expected: u64,
    first_offset: u64,
    last_offset: u64,
    gaps: u64,
    duplicates: u64,
    out_of_order: u64,
    ms: f64,
    /// SUBSCRIBE -> `REPLAY_END` (excludes the live-tail drain counted in `ms`).
    replay_end_ms: f64,
    /// Includes envelope, cut, ledger and ordering checks, before the quiet-tail probe.
    validated_ms: f64,
    #[serde(rename = "preEndFrames")]
    pre_end_frames: u64,
    #[serde(rename = "postEndFrames")]
    post_end_frames: u64,
    #[serde(rename = "preEndEgressRate")]
    pre_end_egress_rate: f64,
    error: Option<String>,
    /// Entries that do not hold what was published at their offset.
    corrupted: u64,
}

fn finish_replay_check(
    mut check: ReplayCheck,
    entries: &[String],
    expected_from: u64,
    expected_to: u64,
    log: &[u32],
) -> ReplayCheck {
    let offs: Vec<u64> = entries
        .iter()
        .filter_map(|t| find_u64(t, "\"offset\":"))
        .collect();
    let published_at = |o: u64| log.get(o.checked_sub(1)? as usize).copied();
    check.corrupted = entries
        .iter()
        .filter(|t| {
            let want = find_u64(t, "\"offset\":").and_then(published_at);
            want.is_none() || manifest::frame_digest(t) != want
        })
        .count() as u64;
    check.frames = offs.len() as u64;
    check.first_offset = offs.first().copied().unwrap_or(0);
    check.last_offset = offs.last().copied().unwrap_or(0);
    let mut seen = std::collections::HashSet::new();
    let mut prev = expected_from;
    for &o in &offs {
        if !seen.insert(o) {
            check.duplicates += 1;
        }
        if o <= prev && o != prev + 1 {
            check.out_of_order += 1;
        } else if o > prev + 1 {
            check.gaps += o - prev - 1;
        }
        prev = prev.max(o);
    }
    if prev < expected_to {
        check.gaps += expected_to - prev;
    }
    check
}

fn valid_replay_envelope(frame: &str, sid: &str) -> bool {
    #[derive(serde::Deserialize)]
    struct Envelope<'a> {
        #[serde(borrow)]
        op: std::borrow::Cow<'a, str>,
        #[serde(borrow)]
        sid: std::borrow::Cow<'a, str>,
    }
    serde_json::from_str::<Envelope<'_>>(frame)
        .is_ok_and(|e| e.sid == sid && matches!(e.op.as_ref(), "UPSERT" | "REMOVE"))
}

#[test]
fn replay_envelope_is_checked_even_for_canonical_prefix() {
    assert!(valid_replay_envelope(
        r#"{"op":"UPSERT","sid":"a","epoch":1,"data":{"sid":"x"}}"#,
        "a"
    ));
    assert!(valid_replay_envelope(
        r#"{"sid":"\u0061","op":"REMOVE"}"#,
        "a"
    ));
    for bad in [
        r#"{"op":"UPSERT","sid":"a","epoch":1,"sid":"b"}"#,
        r#"{"op":"UPSERT","sid":"a","epoch":1,"op":"ERROR"}"#,
        r#"{"op":"UPSERT","sid":"a","epoch":1,"data":}"#,
        r#"{"op":"UPSERT","sid":"wrong","epoch":1}"#,
        r#"{"op":"REPLAY_END","sid":"a"}"#,
    ] {
        assert!(!valid_replay_envelope(bad, "a"));
    }
}

/// Subscribe with `spec` (e.g. `{"bookmark": "EPOCH"}`) and audit the replayed offsets
/// against `(expected_from, log.len()]`, and each entry's value against `log`, the digest of
/// what was published at every offset from 1.
async fn replay_from(
    url: &str,
    sid: &str,
    topic: &str,
    spec: Value,
    expected_from: u64,
    log: &[u32],
) -> ReplayCheck {
    let expected_to = log.len() as u64;
    let expected = expected_to.saturating_sub(expected_from);
    let (mut w, mut r) = ws_connect(url, "stress-bench-replay").await;
    let mut entries = Vec::with_capacity(expected as usize);
    let start = Instant::now();
    let snap = subscribe_inner::<true>(
        &mut w,
        &mut r,
        sid,
        topic,
        None,
        spec.clone(),
        &mut |frame| {
            entries.push(frame);
        },
    )
    .await;
    let mut check = ReplayCheck {
        bookmark: spec.to_string(),
        expected,
        replay_end_ms: snap.ms,
        pre_end_frames: snap.replay_frames,
        pre_end_egress_rate: snap.replay_frames as f64 / (snap.ms / 1e3).max(1e-9),
        error: snap.error.clone(),
        ..Default::default()
    };
    if check.error.is_none()
        && entries
            .iter()
            .any(|frame| !valid_replay_envelope(frame, sid))
    {
        check.error = Some("invalid replay data frame or subscription identity".into());
    }
    if check.error.is_some() {
        check = finish_replay_check(check, &entries, expected_from, expected_to, log);
        check.ms = start.elapsed().as_secs_f64() * 1e3;
        check.validated_ms = check.ms;
        return check;
    }
    if snap.rows > 0 && snap.replay_frames == 0 {
        check.error = Some(format!(
            "bookmark ignored: broker sent a {}-row SOW snapshot instead of replay",
            snap.rows
        ));
    } else if let Some(end) = snap.audit_end.as_deref() {
        if let Err(e) = validate_replay_end(
            end,
            sid,
            snap.cut,
            expected,
            snap.rows_frames,
            snap.replay_frames,
            entries.len() as u64,
        ) {
            check.error = Some(e);
        }
    } else {
        check.error = Some("replay finished without REPLAY_END".into());
    }
    check = finish_replay_check(check, &entries, expected_from, expected_to, log);
    check.validated_ms = start.elapsed().as_secs_f64() * 1e3;
    let quiescent = true;
    let deadline = Instant::now() + Duration::from_millis(300);
    while Instant::now() < deadline && check.error.is_none() {
        match tokio::time::timeout(Duration::from_millis(100), r.next()).await {
            Ok(Some(Ok(Message::Text(t)))) => match classify_post_end_frame(&t, sid) {
                PostEndFrame::None | PostEndFrame::Heartbeat => {}
                PostEndFrame::Upsert => {
                    if quiescent {
                        check.error = Some(
                            "unexpected post-REPLAY_END UPSERT/REMOVE (quiescent replay)".into(),
                        );
                    } else {
                        check.post_end_frames += 1;
                    }
                }
                PostEndFrame::Other(detail) => {
                    if quiescent {
                        check.error = Some(format!("unexpected post-REPLAY_END frame ({detail})"));
                    } else {
                        check.post_end_frames += 1;
                    }
                }
            },
            Ok(Some(Ok(_))) => {}
            Ok(Some(Err(err))) => {
                check.error = Some(format!("post-REPLAY_END read failed: {err}"));
                break;
            }
            _ => break,
        }
    }
    check.ms = start.elapsed().as_secs_f64() * 1e3;
    check
}

pub(crate) use trading_floor::run_trading_floor;

// ---------------------------------------------------------------------------
// Scenario: conflation under a quote storm
// ---------------------------------------------------------------------------

/// The figures, and what the every-event subscriber received.
async fn run_conflation(cli: &Cli, exe: &Path) -> (Value, Verdict) {
    let broker = Broker::spawn(exe, &cli.memory_profile, None, vec![]);
    let topic = "bench.quotes";
    let keys = 200u64;
    let rate = if cli.quick { 20_000.0 } else { 50_000.0 };
    let secs = if cli.quick { 2.0 } else { 4.0 };
    let (mut ew, mut er) = ws_connect(&broker.ws_url, "stress-bench-every").await;
    let _ = subscribe(
        &mut ew,
        &mut er,
        "every",
        topic,
        None,
        Value::Null,
        &mut |_| {},
    )
    .await;
    let (mut cw, mut cr) = ws_connect(&broker.ws_url, "stress-bench-conflated").await;
    let _ = subscribe(
        &mut cw,
        &mut cr,
        "conflated",
        topic,
        None,
        json!({"mode":"conflated","conflationMs":100}),
        &mut |_| {},
    )
    .await;
    let every = Arc::new(LatSink::default());
    let e2 = every.clone();
    let every_reader = spawn_reader(er, move |t| e2.record(t));
    type Seen = (u64, HashMap<String, u64>, LatencyAcc);
    let latest: Arc<Mutex<Seen>> = Arc::new(Mutex::new((0, HashMap::new(), LatencyAcc::default())));
    let l2 = latest.clone();
    let conf_reader = spawn_reader(cr, move |t| {
        if t.contains("\"op\":\"UPSERT\"") {
            let mut g = l2.lock().expect("latest");
            g.0 += 1;
            if let (Some(k), Some(seq)) = (find_str(t, "\"key\":"), find_u64(t, "\"seq\":")) {
                let e = g.1.entry(k.to_string()).or_insert(0);
                *e = (*e).max(seq);
            }
            if let Some(ts) = find_u64(t, "\"_ts\":") {
                let d = now_ns().saturating_sub(ts);
                g.2.record(d);
            }
        }
    });
    let pubs = 2usize;
    let per_key_last: Arc<Vec<AtomicU64>> =
        Arc::new((0..keys).map(|_| AtomicU64::new(0)).collect());
    let cfg = LoadCfg {
        topic: topic.into(),
        publishers: pubs,
        rate: Some(rate / pubs as f64),
        secs,
        window: 0,
        track_ack: false,
        send_batch_frames: 0,
        send_batch_bytes: 0,
        send_batch_age: Duration::ZERO,
    }
    .with_publisher_credit(cli.publisher_credit(), rate);
    let sinks = [every];
    let loaded = run_load(&broker.ws_url, broker.pid(), &sinks, &cfg, |p, m| {
        let last = per_key_last.clone();
        Arc::new(move |n, ts, key, data| {
            let k = p as u64 * (keys / 2) + n % (keys / 2);
            let seq = n * 2 + p as u64 + 1;
            last[k as usize].fetch_max(seq, Ordering::Relaxed);
            key.clear();
            key.push('Q');
            key.push_str(&k.to_string());
            data.clear();
            data.push_str(&format!(
                "{{\"symbol\":\"SYM{k}\",\"bid\":100.1,\"ask\":100.2,\"seq\":{seq},{},\"_ts\":{ts}}}",
                m.member(n)
            ));
        })
    })
    .await;
    let res = loaded.res;
    tokio::time::sleep(Duration::from_millis(600)).await;
    every_reader.abort();
    conf_reader.abort();
    let every_n = loaded.verdict.received;
    let (conf_n, last_seen, lat_acc) = std::mem::take(&mut *latest.lock().expect("latest"));
    let mut converged = 0u64;
    for k in 0..keys {
        let want = per_key_last[k as usize].load(Ordering::Relaxed);
        if last_seen.get(&format!("Q{k}")).copied() == Some(want) && want > 0 {
            converged += 1;
        }
    }
    let lat_pct = latency_pct(&lat_acc);
    let reduction = if every_n > 0 {
        (1.0 - conf_n as f64 / every_n as f64) * 100.0
    } else {
        0.0
    };
    eprintln!(
        "[conflation] published {} every-event {} conflated {} ({reduction:.1}% fewer) keys converged {converged}/{keys} conflated p99 {}",
        res.acked, every_n, conf_n, lat_pct.p99()
    );
    let figures = json!({
        "published": res.acked,
        "offeredRate": rate,
        "keys": keys,
        "everyEventFrames": every_n,
        "conflatedFrames": conf_n,
        "reductionPct": reduction,
        "keysConvergedToLatest": converged,
        "conflatedStaleness": lat_pct,
        "peakRssMb": broker.peak_rss_mb(),
    });
    (figures, loaded.verdict)
}

// ---------------------------------------------------------------------------
// Scenario: per-topic QoS (stalled `conflate` reader next to a fast reader)
// ---------------------------------------------------------------------------

/// The figures, and what the fast reader received.
async fn run_qos(
    cli: &Cli,
    exe: &Path,
    stalled_readers: usize,
    hold_limit: u64,
) -> (Value, Verdict) {
    let broker = Broker::spawn(
        exe,
        &cli.memory_profile,
        None,
        vec![("VOLTS_TOPIC_HOLD_MAX_BYTES".into(), hold_limit.to_string())],
    );
    let topic = "bench.qos";
    let keys = 500u64;
    let total: u64 = if cli.quick { 150_000 } else { 400_000 };
    let pad = "x".repeat(1024);

    let (mut fw, mut fr) = ws_connect(&broker.ws_url, "stress-bench-fast").await;
    let _ = subscribe(
        &mut fw,
        &mut fr,
        "fast",
        topic,
        None,
        Value::Null,
        &mut |_| {},
    )
    .await;
    let fast = Arc::new(LatSink::default());
    let f2 = fast.clone();
    let fast_reader = spawn_reader(fr, move |t| f2.record(t));
    // The stalled readers subscribe, then stop reading for the whole publish.
    let mut stalled_conns = Vec::new();
    for i in 0..stalled_readers {
        let (mut sw, mut sr) = ws_connect(&broker.ws_url, "stress-bench-stalled").await;
        let _ = subscribe(
            &mut sw,
            &mut sr,
            &format!("stalled-{i}"),
            topic,
            None,
            json!({"slowClient": {"policy": "conflate"}}),
            &mut |_| {},
        )
        .await;
        stalled_conns.push((sw, sr));
    }

    let per_key_last: Arc<Vec<AtomicU64>> =
        Arc::new((0..keys).map(|_| AtomicU64::new(0)).collect());
    let pubs = cli.publishers.max(1);
    let cfg = LoadCfg {
        topic: topic.into(),
        publishers: pubs,
        rate: None,
        secs: 0.0,
        window: 4_096,
        track_ack: false,
        send_batch_frames: 0,
        send_batch_bytes: 0,
        send_batch_age: Duration::ZERO,
    };
    let plan = Plan::new(topic, pubs, total / pubs as u64, |p, m| {
        let (last, pad) = (per_key_last.clone(), pad.clone());
        Arc::new(move |n, ts, key, data| {
            let seq = n * pubs as u64 + p as u64 + 1;
            let k = seq % keys;
            last[k as usize].fetch_max(seq, Ordering::Relaxed);
            key.clear();
            key.push('Q');
            key.push_str(&k.to_string());
            data.clear();
            data.push_str(&format!(
                "{{\"seq\":{seq},{},\"_ts\":{ts},\"pad\":\"{pad}\"}}",
                m.member(n)
            ));
        })
    });
    let loaded = run_plan(&broker.ws_url, broker.pid(), &[fast], &cfg, &plan).await;
    let res = loaded.res;
    let publish_secs = res.ack_secs;
    let fast_ms = (res.ack_secs + loaded.drain_secs) * 1e3;
    let stats = http_get_json(&broker.admin, &format!("/admin/v1/stats?topic={topic}"))
        .map(|v| v["topics"][0].clone())
        .unwrap_or(Value::Null);

    // Now the stalled readers drain: each must end at the newest version of every key.
    type Latest = Arc<Mutex<(u64, HashMap<String, u64>)>>;
    let mut drains: Vec<(Latest, tokio::task::JoinHandle<()>)> = Vec::new();
    let mut keep_writers = Vec::new();
    for (sw, sr) in stalled_conns {
        let latest: Latest = Arc::default();
        let l2 = latest.clone();
        let h = spawn_reader(sr, move |t| {
            if t.contains("\"op\":\"UPSERT\"") {
                let mut g = l2.lock().expect("latest");
                g.0 += 1;
                if let (Some(k), Some(seq)) = (find_str(t, "\"key\":"), find_u64(t, "\"seq\":")) {
                    let e = g.1.entry(k.to_string()).or_insert(0);
                    *e = (*e).max(seq);
                }
            }
        });
        drains.push((latest, h));
        keep_writers.push(sw);
    }
    let converged_by = |g: &HashMap<String, u64>| {
        (0..keys)
            .filter(|k| {
                let want = per_key_last[*k as usize].load(Ordering::Relaxed);
                want > 0 && g.get(&format!("Q{k}")).copied() == Some(want)
            })
            .count() as u64
    };
    let drain_started = Instant::now();
    let mut converged: Vec<u64> = vec![0; drains.len()];
    while drain_started.elapsed() < Duration::from_secs(30) {
        for (i, (l, _)) in drains.iter().enumerate() {
            converged[i] = converged_by(&l.lock().expect("latest").1);
        }
        if converged.iter().all(|&c| c == keys) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let drain_ms = drain_started.elapsed().as_secs_f64() * 1e3;
    fast_reader.abort();
    let mut stalled_frames = Vec::new();
    for (l, h) in drains {
        h.abort();
        stalled_frames.push(l.lock().expect("latest").0);
    }
    let (fast_frames, fast_latency) = (loaded.verdict.received, loaded.e2e);
    let stalled_stats: Vec<Value> = stats["subscriptions"]
        .as_array()
        .map(|subs| {
            subs.iter()
                .filter(|s| {
                    s["sid"]
                        .as_str()
                        .is_some_and(|sid| sid.starts_with("stalled"))
                })
                .cloned()
                .collect()
        })
        .unwrap_or_default();
    let coalesced: u64 = stalled_stats
        .iter()
        .filter_map(|s| s["slowClient"]["coalesced"].as_u64())
        .sum();
    let ratio = coalesced as f64 / (res.acked * stalled_readers as u64).max(1) as f64 * 100.0;
    eprintln!(
        "[qos] {stalled_readers} stalled: published {} at {:.0}/s; fast reader {fast_frames}/{} in {fast_ms:.0} ms (p99 {}); stalled frames {stalled_frames:?}, {coalesced} coalesced, converged {converged:?}/{keys} in {drain_ms:.0} ms; topic hold peak {} of {hold_limit} bytes",
        res.acked,
        res.acked as f64 / publish_secs.max(1e-9),
        res.acked,
        fast_latency.p99(),
        stats["held"]["peakBytes"],
    );
    let figures = json!({
        "published": res.acked,
        "publishRate": res.acked as f64 / publish_secs.max(1e-9),
        "keys": keys,
        "payloadBytes": pad.len(),
        "stalledReaders": stalled_readers,
        "fastFrames": fast_frames,
        "fastLatency": fast_latency,
        "fastDeliveredAllMs": fast_ms,
        "stalledFrames": stalled_frames,
        "stalledKeysConverged": converged,
        "stalledKeysConvergedMin": converged.iter().copied().min().unwrap_or(0),
        "stalledDrainMs": drain_ms,
        "coalescedTotal": coalesced,
        "coalescingRatioPct": ratio,
        "stalledSubscriptions": stalled_stats,
        "topicHold": stats["held"],
        "topicHoldLimitBytes": hold_limit,
        "peakRssMb": broker.peak_rss_mb(),
    });
    (figures, loaded.verdict)
}

// ---------------------------------------------------------------------------
// Scenario: in-process engine attribution (no network)
// ---------------------------------------------------------------------------

fn run_engine_profile(cli: &Cli) -> Value {
    use volts_broker::{Counters, DeliverySink, Engine, SessionWireSink, SubscribeOptions};
    use volts_model::Filter;
    let n: u64 = if cli.quick { 20_000 } else { 200_000 };
    let mut rows = Vec::new();
    for subs in [1usize, 10] {
        let counters = Arc::new(Counters::default());
        let mut eng = Engine::new(
            "g1".into(),
            "bench.engine".into(),
            "bench-engine".into(),
            counters,
            2_000_000,
            1 << 20,
            65_536,
        );
        let mut rxs = Vec::new();
        for s in 0..subs {
            let (tx, rx) = tokio::sync::mpsc::channel(1 << 20);
            eng.subscribe(
                format!("e{s}"),
                Filter::match_all(),
                SubscribeOptions::default(),
                "r",
                Some(DeliverySink::Wire(SessionWireSink::single(tx))),
                None,
            )
            .expect("subscribe");
            rxs.push(rx);
        }
        let mut parse_ns = 0u128;
        let mut publish_ns = 0u128;
        let mut encode_ns = 0u128;
        let mut frames = 0u64;
        let mut bytes = 0u64;
        let batch = 10_000u64;
        let mut i = 0u64;
        while i < n {
            for j in i..(i + batch).min(n) {
                let raw = format!(
                    "{{\"symbol\":\"SYM{}\",\"account\":\"ACC{}\",\"status\":\"WORKING\",\"venue\":\"XNAS\",\"bid\":100.25,\"ask\":100.27,\"qty\":{},\"_ts\":0}}",
                    j % 500,
                    j % 50,
                    j % 1000
                );
                let t0 = Instant::now();
                let data: Value = serde_json::from_str(&raw).expect("json");
                let t1 = Instant::now();
                let _ = eng.publish(format!("K{}", j % 10_000), Some(data), false, None, "r");
                let t2 = Instant::now();
                parse_ns += (t1 - t0).as_nanos();
                publish_ns += (t2 - t1).as_nanos();
            }
            let t0 = Instant::now();
            for rx in rxs.iter_mut() {
                while let Ok(frame) = rx.try_recv() {
                    let text = engine_frame_text(frame);
                    bytes += text.len() as u64;
                    frames += 1;
                }
            }
            encode_ns += t0.elapsed().as_nanos();
            i += batch;
        }
        let per_msg_publish = publish_ns as f64 / n as f64;
        let per_frame_encode = encode_ns as f64 / frames.max(1) as f64;
        let per_msg_total = (parse_ns + publish_ns + encode_ns) as f64 / n as f64;
        eprintln!(
            "[engine] subs={subs}: ingress parse {:.0} ns/msg, engine publish+fanout {:.0} ns/msg, frame encode {:.0} ns/frame ({frames} frames, {:.0} B avg) → single-core ceiling {:.0} msg/s",
            parse_ns as f64 / n as f64,
            per_msg_publish,
            per_frame_encode,
            bytes as f64 / frames.max(1) as f64,
            1e9 / per_msg_total
        );
        rows.push(json!({
            "subscribers": subs,
            "messages": n,
            "ingressParseNsPerMsg": parse_ns as f64 / n as f64,
            "enginePublishNsPerMsg": per_msg_publish,
            "frameEncodeNsPerFrame": per_frame_encode,
            "framesPerMsg": frames as f64 / n as f64,
            "avgFrameBytes": bytes as f64 / frames.max(1) as f64,
            "singleCoreCeilingMsgPerSec": 1e9 / per_msg_total,
        }));
    }
    json!({ "rows": rows })
}

/// Live frames are pre-serialized on the server path, so "encode" is just taking the text.
fn engine_frame_text(frame: volts_broker::OutFrame) -> String {
    frame.into_text()
}

fn resolve_broker(cli: &Cli) -> PathBuf {
    if let Some(p) = &cli.broker {
        return p.clone();
    }
    if let Ok(p) = std::env::var("VOLTS_BROKER_EXE") {
        return PathBuf::from(p);
    }
    let me = std::env::current_exe().expect("current exe");
    let dir = me.parent().expect("exe dir");
    let exe = dir.join(if cfg!(windows) {
        "volts-broker.exe"
    } else {
        "volts-broker"
    });
    if !exe.is_file() {
        panic!(
            "volts-broker not found next to {}; build with `cargo build --release -p volts-broker --bins` or pass --broker",
            me.display()
        );
    }
    exe
}

// ---------------------------------------------------------------------------
// Scenario: primary → replica log shipping
// ---------------------------------------------------------------------------

fn committed_offset(admin: &str, topic: &str) -> u64 {
    http_get_json(admin, &format!("/admin/v1/stats?topic={topic}"))
        .and_then(|v| {
            v.pointer("/topics/0/committedOffset")
                .and_then(Value::as_u64)
        })
        .unwrap_or(0)
}

fn replica_applied(admin: &str, topic: &str) -> u64 {
    http_get_json(admin, "/admin/v1/replication")
        .and_then(|v| {
            v.pointer(&format!("/topics/{topic}/appliedOffset"))
                .and_then(Value::as_u64)
        })
        .unwrap_or(0)
}

fn spawn_replica(cli: &Cli, exe: &Path, primary: &Broker, tag: &str) -> Broker {
    Broker::spawn(
        exe,
        &cli.memory_profile,
        Some(bench_tmp_dir(tag)),
        vec![(
            "VOLTS_REPLICATE_FROM".into(),
            format!("ws://{}", primary.admin),
        )],
    )
}

/// Wait until the replica has applied `target` on `topic`; returns elapsed ms.
async fn wait_applied(replica: &Broker, topic: &str, target: u64, max: Duration) -> Option<f64> {
    let start = Instant::now();
    while start.elapsed() < max {
        if replica_applied(&replica.admin, topic) >= target {
            return Some(start.elapsed().as_secs_f64() * 1e3);
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    None
}

/// Publish about `total` messages and leave in `sow` what the topic holds afterwards.
async fn publish_unthrottled(
    cli: &Cli,
    url: &str,
    topic: &str,
    total: u64,
    sow: &mut Sow,
) -> (PubResult, f64) {
    let per = (total / cli.publishers as u64).max(1);
    let plan = Plan::new(topic, cli.publishers, per, |p, m| ramp_body(p, 10_000, m));
    let res = publish_all(url, &plan).await;
    plan.apply(sow);
    let rate = res.acked as f64 / res.ack_secs.max(1e-9);
    (res, rate)
}

/// Read the whole topic from `url` and compare it with `sow`: `exact`, or what differs.
async fn compare_sow(url: &str, topic: &str, sow: &Sow) -> String {
    let (mut w, mut r) = ws_connect(url, "stress-bench-compare").await;
    let snap = subscribe(
        &mut w,
        &mut r,
        "compare",
        topic,
        None,
        Value::Null,
        &mut |_| {},
    )
    .await;
    let differs = audit_rows(&snap.frames, sow, None).failure();
    snap.error.or(differs).unwrap_or_else(|| "exact".into())
}

async fn run_replication(cli: &Cli, exe: &Path) -> Value {
    let total = cli.replication_messages;
    let topic = "bench.repl";

    let solo = Broker::spawn(
        exe,
        &cli.memory_profile,
        Some(bench_tmp_dir("repl-solo")),
        vec![],
    );
    let (_, solo_rate) =
        publish_unthrottled(cli, &solo.ws_url, topic, total, &mut Sow::new()).await;
    drop(solo);

    let primary = Broker::spawn(
        exe,
        &cli.memory_profile,
        Some(bench_tmp_dir("repl-primary")),
        vec![],
    );
    let replica = spawn_replica(cli, exe, &primary, "repl-replica");
    // Seed the topic so the replica is following it before the timed phase.
    let mut sow = Sow::new();
    let seeds = cli.publishers as u64;
    let (seed, _) = publish_unthrottled(cli, &primary.ws_url, topic, seeds, &mut sow).await;
    let _ = wait_applied(&replica, topic, seed.acked, Duration::from_secs(30)).await;

    let sampling = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let sampler = {
        let sampling = sampling.clone();
        let p_admin = primary.admin.clone();
        let r_admin = replica.admin.clone();
        tokio::task::spawn_blocking(move || {
            let mut lags = Vec::new();
            while sampling.load(Ordering::Relaxed) {
                let applied = replica_applied(&r_admin, topic);
                let head = committed_offset(&p_admin, topic);
                lags.push(head.saturating_sub(applied));
                std::thread::sleep(Duration::from_millis(20));
            }
            lags
        })
    };
    let (live, live_rate) = publish_unthrottled(cli, &primary.ws_url, topic, total, &mut sow).await;
    let head = committed_offset(&primary.admin, topic);
    let drain_ms = wait_applied(&replica, topic, head, Duration::from_secs(60)).await;
    sampling.store(false, Ordering::Relaxed);
    let mut lags = sampler.await.unwrap_or_default();
    lags.sort_unstable();
    let lag_at = |q: f64| rank(lags.len() as u64, q).map(|i| lags[i as usize]);
    let replica_head = committed_offset(&replica.admin, topic);
    let replica_sow = compare_sow(&replica.ws_url, topic, &sow).await;
    let peak_rss = primary.peak_rss_mb();

    // A replica joining after the fact catches up from the primary's WAL.
    let late = spawn_replica(cli, exe, &primary, "repl-late");
    let start = Instant::now();
    let late_ms = wait_applied(&late, topic, head, Duration::from_secs(120))
        .await
        .map(|_| start.elapsed().as_secs_f64() * 1e3);
    let late_sow = compare_sow(&late.ws_url, topic, &sow).await;
    drop(late);
    drop(replica);
    drop(primary);

    // With a compacted primary WAL the late joiner bootstraps from a checkpoint snapshot.
    let compact = Broker::spawn(
        exe,
        &cli.memory_profile,
        Some(bench_tmp_dir("repl-compact")),
        vec![
            ("VOLTS_WAL_RETAIN_ENTRIES".into(), "1000".into()),
            ("VOLTS_WAL_SEGMENT_BYTES".into(), (1u64 << 20).to_string()),
            ("VOLTS_CHECKPOINT_INTERVAL_SECS".into(), "1".into()),
        ],
    );
    let mut sow = Sow::new();
    publish_unthrottled(cli, &compact.ws_url, topic, total, &mut sow).await;
    let compact_head = committed_offset(&compact.admin, topic);
    let mut floor = 0;
    let wait = Instant::now();
    while wait.elapsed() < Duration::from_secs(30) {
        floor = http_get_json(&compact.admin, &format!("/admin/v1/stats?topic={topic}"))
            .and_then(|v| {
                v.pointer("/topics/0/durable/walEarliestOffset")
                    .and_then(Value::as_u64)
            })
            .unwrap_or(0);
        if floor > 1 {
            break;
        }
        // Checkpoints are only evaluated after commits.
        publish_unthrottled(cli, &compact.ws_url, topic, seeds, &mut sow).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let compact_head = committed_offset(&compact.admin, topic).max(compact_head);
    let boot = spawn_replica(cli, exe, &compact, "repl-boot");
    let start = Instant::now();
    let boot_ms = wait_applied(&boot, topic, compact_head, Duration::from_secs(120))
        .await
        .map(|_| start.elapsed().as_secs_f64() * 1e3);
    let boot_sow = compare_sow(&boot.ws_url, topic, &sow).await;
    let boot_status = http_get_json(&boot.admin, &format!("/admin/v1/stats?topic={topic}"))
        .and_then(|v| {
            v.pointer("/topics/0/durable/recoveryStatus")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .unwrap_or_default();

    drop(boot);
    drop(compact);
    let ack_modes = run_replication_ack_modes(cli, exe, total).await;

    let out = json!({
        "messages": total,
        "ackModes": ack_modes,
        "primaryAloneMsgPerSec": solo_rate,
        "peakRssMb": peak_rss,
        "primaryWithReplicaMsgPerSec": live_rate,
        "liveAcked": live.acked,
        "lagEntries": {"p50": lag_at(0.5), "p99": lag_at(0.99), "max": lags.last().copied().unwrap_or(0), "samples": lags.len()},
        "drainAfterPublishMs": drain_ms,
        "replicaCommittedOffset": replica_head,
        "replicaSow": replica_sow,
        "primaryHead": head,
        "lateJoinSow": late_sow,
        "lateJoinCatchUpMs": late_ms,
        "lateJoinEntriesPerSec": late_ms.map(|ms| head as f64 / (ms / 1e3)),
        "snapshotBootstrap": {
            "primaryHead": compact_head,
            "primaryWalFloor": floor,
            "catchUpMs": boot_ms,
            "sow": boot_sow,
            "replicaRecoveryStatus": boot_status,
        },
    });
    eprintln!("replication: {out}");
    out
}

/// Primary + one replica with asynchronous and with sync-ack replication: unthrottled
/// throughput and ack latency at a fixed 2k msg/s.
async fn run_replication_ack_modes(cli: &Cli, exe: &Path, total: u64) -> Value {
    let topic = "bench.repl.ack";
    let mut out = serde_json::Map::new();
    for (mode, env) in [
        ("async", vec![]),
        (
            "syncAck",
            vec![("VOLTS_REPLICATION_SYNC_ACK".to_string(), "1".to_string())],
        ),
    ] {
        let primary = Broker::spawn(
            exe,
            &cli.memory_profile,
            Some(bench_tmp_dir(&format!("repl-{mode}"))),
            env,
        );
        let replica = spawn_replica(cli, exe, &primary, &format!("repl-{mode}-replica"));
        let mut attached = false;
        let wait = Instant::now();
        while wait.elapsed() < Duration::from_secs(30) {
            if http_get_json(&primary.admin, "/admin/v1/replication")
                .and_then(|v| v["replicasConnected"].as_u64())
                .is_some_and(|n| n > 0)
            {
                attached = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let mut sow = Sow::new();
        let seeds = cli.publishers as u64;
        let (seed, _) = publish_unthrottled(cli, &primary.ws_url, topic, seeds, &mut sow).await;
        let _ = wait_applied(&replica, topic, seed.acked, Duration::from_secs(30)).await;
        let (bulk, rate) = publish_unthrottled(cli, &primary.ws_url, topic, total, &mut sow).await;
        let paced = Plan::new(topic, 1, 6_000, |p, m| ramp_body(p, 10_000, m));
        let paced = run_publishers(&primary.ws_url, 1, |_| PubCfg {
            topic: topic.into(),
            rate: Some(2_000.0),
            duration: Duration::from_secs(3),
            total: None,
            window: 4_096,
            body: paced.body(0),
            track_ack: true,
            send_batch_frames: 0,
            send_batch_bytes: 0,
            send_batch_age: Duration::ZERO,
        })
        .await;
        let ack = latency_pct(&paced.ack_lat);
        let status = http_get_json(&primary.admin, "/admin/v1/replication").unwrap_or_default();
        eprintln!(
            "  replication {mode}: {rate:.0} msg/s ({} errors); ack p50 {} p99 {}",
            bulk.errors + paced.errors,
            ack.p50(),
            ack.p99()
        );
        out.insert(
            mode.into(),
            json!({
                "replicaAttached": attached,
                "syncAckActive": status["syncAck"].is_object(),
                "msgPerSec": rate,
                "acked": bulk.acked,
                "errors": bulk.errors + paced.errors,
                "ackAt2kMsgPerSec": ack,
                "syncAckStatus": status["syncAck"],
                "peakRssMb": primary.peak_rss_mb(),
            }),
        );
    }
    Value::Object(out)
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let mut cli = Cli::parse();
    #[cfg(feature = "native-codecs")]
    idle::validate_case(&cli.scenarios);
    if cli.list {
        let cat = suite::catalog();
        for d in &cat {
            println!("{:<40} {}", d.id, d.title);
        }
        println!(
            "\n{} cases in {} groups (pre-expansion suite: {} scenarios: {})",
            cat.len(),
            suite::GROUPS.len(),
            suite::LEGACY_SCENARIOS.len(),
            suite::LEGACY_SCENARIOS.join(", ")
        );
        return;
    }
    if cli.quick {
        cli.steps = "1000,10000,0".into();
        cli.step_secs = cli.step_secs.min(1.0);
        cli.sow_records = cli.sow_records.min(10_000);
        cli.replay_messages = cli.replay_messages.min(5_000);
        cli.replication_messages = cli.replication_messages.min(20_000);
        cli.soak_secs = cli.soak_secs.min(5);
        cli.case_timeout_secs = cli.case_timeout_secs.min(180);
    }
    let env_nonempty = |k: &str| std::env::var(k).ok().filter(|v| !v.trim().is_empty());
    let pin = cli
        .broker_cpus
        .clone()
        .or_else(|| env_nonempty("BROKER_CPUS"))
        .filter(|c| !c.trim().is_empty());
    let _ = BROKER_CPUS.set(pin.clone());
    let pub_pin = cli
        .publisher_cpus
        .clone()
        .or_else(|| env_nonempty("PUBLISHER_CPUS"))
        .or(pin)
        .filter(|c| !c.trim().is_empty());
    set_publisher_cpus(pub_pin);
    let pacer_from_env = |k: &str| env_nonempty(k);
    let pacer_cfg = pacer::PacerConfig {
        mode: pacer_from_env("VOLTS_BENCH_PACER_MODE")
            .and_then(|v| pacer::PacerMode::parse(&v))
            .unwrap_or_else(|| cli.pacer_config().mode),
        spin_us: pacer_from_env("VOLTS_BENCH_PACER_SPIN_US")
            .and_then(|v| v.parse().ok())
            .unwrap_or(cli.pacer_spin_us),
        phase: pacer_from_env("VOLTS_BENCH_PACER_PHASE")
            .and_then(|v| pacer::PacerPhase::parse(&v))
            .unwrap_or_else(|| cli.pacer_config().phase),
    };
    pacer::set_pacer_config(pacer_cfg);
    let root = cli
        .data_root
        .clone()
        .or_else(|| env_nonempty("VOLTS_BENCH_DATA_DIR").map(PathBuf::from))
        .unwrap_or_else(std::env::temp_dir);
    let _ = std::fs::create_dir_all(&root);
    let _ = DATA_ROOT.set(root.clone());
    let exe = resolve_broker(&cli);
    let mut env = env_info::capture(&env_info::EnvInputs {
        label: &cli.label,
        quick: cli.quick,
        broker_exe: &exe,
        memory_profile: &cli.memory_profile,
        broker_cpus: broker_cpus(),
        data_root: &root,
        argv: std::env::args().collect(),
    });
    env["publisherCredit"] = cli.publisher_credit().into_json();
    env["pacer"] = json!({
        "mode": match pacer_cfg.mode {
            pacer::PacerMode::Stock => "stock",
            pacer::PacerMode::Deadline => "deadline",
        },
        "spinUs": pacer_cfg.spin_us,
        "phase": pacer_cfg.phase.as_str(),
    });
    env["rampReceiptAudit"] = json!({
        "enabled": true,
        "strict": receipt_audit::strict_requested(),
        "walSyncModeEnv": env_nonempty("VOLTS_WAL_SYNC_MODE"),
        "pipelineDepthEnv": env_nonempty("VOLTS_STRICT_RECEIPT_PIPELINE_DEPTH"),
    });
    if broker_cpus().is_some() {
        let probe = Broker::spawn(&exe, &cli.memory_profile, None, vec![]);
        env["pinning"]["brokerCpusEffective"] =
            json!(env_info::cpus_allowed(&probe.pid().to_string()));
        if let Some(diag) = http_get_json(&probe.admin, "/admin/v1/diagnostics") {
            if let Some(placement) = diag.get("threadPlacement") {
                env["pinning"]["brokerThreadPlacement"] = placement.clone();
            }
        }
    }
    let write_env = |env: &Value| {
        if let Some(p) = &cli.env_json {
            let _ = std::fs::write(p, serde_json::to_vec_pretty(env).unwrap_or_default());
        }
        if let Some(p) = &cli.env_markdown {
            let _ = std::fs::write(p, env_info::markdown(env));
        }
    };
    if cli.env_only {
        write_env(&env);
        println!("{}", env_info::markdown(&env));
        return;
    }
    let baseline = cli.json_diff.as_ref().map(|path| {
        read_report(path).unwrap_or_else(|e| {
            eprintln!("json-diff: {}: {e}", path.display());
            std::process::exit(2);
        })
    });
    let started = Instant::now();
    let sel = suite::Sel::parse(&cli.scenarios);
    let ctx = suite::Ctx {
        cli: cli.clone(),
        exe: exe.clone(),
        sel,
    };
    let (cases, raw, ramp_md) = suite::run_all(ctx).await;
    env["broker"]["launches"] = json!(LAUNCHES.lock().expect("launches").clone());
    write_env(&env);
    let passed = cases.iter().filter(|c| c.passed).count();
    let mut report = json!({
        "schema": scoreboard::SCHEMA,
        "label": cli.label,
        "environment": env,
        "catalogCases": suite::catalog().len(),
        "legacyScenarioCount": suite::LEGACY_SCENARIOS.len(),
        "casesRun": cases.len(),
        "casesPassed": passed,
        "cases": cases,
        "derived": suite::derived(&cases),
        "elapsedSecs": started.elapsed().as_secs_f64(),
    });
    for (k, v) in raw {
        report["legacy"][k] = v;
    }
    let mut md = format!(
        "### `volts_stress_bench` — `{}` ({} mode)\n\n",
        cli.label,
        if cli.quick { "quick" } else { "full" }
    );
    md.push_str(&env_info::markdown(&report["environment"]));
    md.push_str(&suite::markdown(&cli.label, &cases));
    if !ramp_md.is_empty() {
        md.push_str("\n#### Ramp step tables\n");
        md.push_str(&ramp_md);
    }
    md.push_str(&format!(
        "\nTotal wall time {:.1} s.\n",
        started.elapsed().as_secs_f64()
    ));
    let mut comparison_failed = false;
    if let Some(base) = &baseline {
        let tolerance = Tolerance {
            pct: cli.diff_tolerance_pct,
            floor_ms: cli.diff_floor_ms,
        };
        md.push_str("\n#### Baseline comparison\n\n");
        match scoreboard::compare(base, &report, tolerance) {
            Ok(c) => {
                comparison_failed = !c.passed();
                report["comparison"] =
                    json!({"regressions": c.regressions, "notComparable": c.unusable});
                md.push_str(&c.markdown);
                for r in c.regressions.iter().chain(&c.unusable) {
                    eprintln!("json-diff: {r}");
                }
            }
            Err(e) => {
                comparison_failed = true;
                eprintln!("json-diff: {e}");
                md.push_str(&format!("**Comparison failed:** {e}\n"));
            }
        }
    }
    println!("{md}");
    let mut write_failed = false;
    let mut write = |path: &Option<PathBuf>, bytes: Vec<u8>| {
        if let Some(path) = path {
            if let Err(e) = std::fs::write(path, bytes) {
                eprintln!("could not write {}: {e}", path.display());
                write_failed = true;
            }
        }
    };
    write(
        &cli.json,
        serde_json::to_vec_pretty(&report).unwrap_or_default(),
    );
    write(&cli.markdown, md.into_bytes());
    eprintln!(
        "done in {:.1}s: {passed}/{} cases passed",
        started.elapsed().as_secs_f64(),
        cases.len()
    );
    if passed != cases.len() || comparison_failed || write_failed {
        std::process::exit(1);
    }
}

fn read_report(path: &Path) -> Result<Value, String> {
    let bytes = std::fs::read(path).map_err(|e| e.to_string())?;
    serde_json::from_slice(&bytes).map_err(|e| e.to_string())
}
