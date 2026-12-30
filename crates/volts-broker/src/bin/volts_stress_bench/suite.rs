//! Case-based benchmark suite: one uniform result record per scenario, a fixed catalog,
//! selection, panic/timeout isolation per group, and JSON/Markdown reporting.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{json, Value};

use crate::manifest::Verdict;
use crate::scoreboard::{analyze_ramp_case, cell as ms_cell, insufficient};
use crate::{
    run_conflation, run_engine_profile, run_qos, run_ramp, run_replication, run_slow,
    run_trading_floor, Cli, Pct,
};

/// Uniform result of one scenario. `latency` is the case's primary latency distribution;
/// `latency_metric` says what it measures.
#[derive(Debug, Clone, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CaseResult {
    pub id: String,
    pub group: String,
    pub title: String,
    pub passed: bool,
    pub failures: Vec<String>,
    pub latency_metric: String,
    pub latency: Pct,
    pub published: u64,
    pub delivered: u64,
    pub ingress_per_sec: f64,
    pub egress_per_sec: f64,
    pub egress_mb_per_sec: f64,
    pub drops: u64,
    pub gaps: u64,
    pub duplicates: u64,
    pub errors: u64,
    pub broker_cpu_pct: f64,
    pub peak_rss_mb: f64,
    pub elapsed_ms: f64,
    /// One line of the key checks, for the Markdown table.
    pub summary: String,
    /// What the publishers offered and where it went (null when the case has no stream).
    pub load: Value,
    pub details: Value,
}

impl CaseResult {
    pub fn new(id: &str, metric: &str) -> Self {
        let def = catalog_entry(id);
        Self {
            id: id.into(),
            group: id.split('.').next().unwrap_or(id).into(),
            title: def.map(|d| d.title).unwrap_or_default(),
            latency_metric: metric.into(),
            details: json!({}),
            ..Default::default()
        }
    }

    /// Record a failed check (no-op when `ok`).
    pub fn check(&mut self, ok: bool, what: impl Into<String>) {
        if !ok {
            self.failures.push(what.into());
        }
    }

    /// Report what the loss gate found on `who`'s side.
    pub fn delivery(&mut self, who: &str, v: &Verdict) {
        self.drops += v.missing;
        self.gaps += v.gaps;
        self.duplicates += v.duplicates;
        if let Some(why) = v.failure() {
            self.failures.push(format!("{who} {why}"));
        }
    }

    /// Fold the universal checks (no drops, gaps, duplicates or errors) into `passed`.
    pub fn finish(mut self, started: Instant) -> Self {
        self.elapsed_ms = started.elapsed().as_secs_f64() * 1e3;
        let universal = [
            (self.drops, "drops"),
            (self.gaps, "sequence gaps"),
            (self.duplicates, "duplicates"),
            (self.errors, "errors"),
        ];
        for (n, what) in universal {
            if n > 0 {
                self.failures.push(format!("{n} {what}"));
            }
        }
        self.passed = self.failures.is_empty();
        let status = if self.passed { "PASS" } else { "FAIL" };
        eprintln!(
            "  [{status}] {} p50={} p99={} p99.9={} max={:.3} ms in={:.0}/s out={:.0}/s drops={} gaps={} dups={} err={} rss={:.0}MB — {}{}",
            self.id,
            self.latency.p50(),
            self.latency.p99(),
            self.latency.p999(),
            self.latency.max_ms,
            self.ingress_per_sec,
            self.egress_per_sec,
            self.drops,
            self.gaps,
            self.duplicates,
            self.errors,
            self.peak_rss_mb,
            self.summary,
            if self.passed {
                String::new()
            } else {
                format!(" FAILURES: {:?}", self.failures)
            }
        );
        self
    }
}

/// Percentiles of durations already in milliseconds (no `u32` nanosecond cap).
pub(crate) fn pct_ms(samples: &mut [f64]) -> Pct {
    if samples.is_empty() {
        return Pct::default();
    }
    samples.sort_by(|a, b| a.total_cmp(b));
    let max_ms = *samples.last().unwrap_or(&0.0);
    Pct::of(samples.len() as u64, max_ms, |rank| samples[rank as usize])
}

#[derive(Debug, Clone)]
pub(crate) struct CaseDef {
    pub group: &'static str,
    pub id: String,
    pub title: String,
}

/// Group execution order (cheap and self-contained first).
pub(crate) const GROUPS: [&str; 17] = [
    "engine",
    "ramp",
    "fanout",
    "payload",
    "isolation",
    "sow",
    "query",
    "delta",
    "oof",
    "qos",
    "trading_floor",
    "views",
    "bookmark",
    "replication",
    "transport",
    "wal",
    "soak",
];

/// Scenario names of the suite before this expansion (`--scenarios` still accepts them).
pub(crate) const LEGACY_SCENARIOS: [&str; 10] = [
    "engine",
    "ramp",
    "sow",
    "slow",
    "replay",
    "conflation",
    "trading_floor",
    "qos",
    "views",
    "replication",
];

fn def(group: &'static str, id: String, title: impl Into<String>) -> CaseDef {
    CaseDef {
        group,
        id,
        title: title.into(),
    }
}

pub(crate) const FANOUT_SUBS: [usize; 4] = [1, 10, 50, 100];
pub(crate) const PAYLOADS: [(&str, usize); 4] = [
    ("256b", 256),
    ("1kb", 1024),
    ("4kb", 4096),
    ("16kb", 16_384),
];
pub(crate) const SOW_SIZES: [(&str, u64); 4] = [
    ("10k", 10_000),
    ("50k", 50_000),
    ("100k", 100_000),
    ("250k", 250_000),
];
pub(crate) const WAL_SIZES: [(&str, u64); 3] =
    [("10k", 10_000), ("50k", 50_000), ("200k", 200_000)];

/// Large view baseline workloads: listed in the catalog and runnable via an explicit case id
/// or `views.baseline.no-view.*` prefix. They are omitted from the `views` group and `all`
/// so default full/quick suites stay bounded.
pub(crate) const OPT_IN_CASES: [&str; 2] =
    ["views.baseline.no-view.1m", "views.baseline.no-view.5m"];

/// Additional exact-ID-only cases. Existing groups, wildcards and the
/// default ramp keep their historical subscriber counts and duration.
const SCALING_SUBS: [usize; 7] = [2, 4, 5, 8, 16, 20, 32];

fn scaling_case(id: &str) -> bool {
    id.strip_prefix("ramp.volatile.")
        .and_then(|s| s.strip_suffix("sub"))
        .and_then(|n| n.parse::<usize>().ok())
        .is_some_and(|n| SCALING_SUBS.contains(&n))
}

/// Every case the suite can run. Ids are stable across `--quick` and full runs; quick
/// runs scale sizes down and report the actual sizes in each case's details.
pub(crate) fn catalog() -> Vec<CaseDef> {
    let mut c = Vec::new();
    for subs in [1, 10] {
        c.push(def(
            "engine",
            format!("engine.inproc.{subs}sub"),
            format!(
                "In-process engine publish + fanout attribution, {subs} subscriber(s), no sockets"
            ),
        ));
    }
    c.push(def(
        "ramp",
        "ramp.volatile.0sub".into(),
        "Raw volatile WebSocket publish with verified receipts, no subscribers",
    ));
    for mode in ["volatile", "durable"] {
        for subs in [1, 10] {
            c.push(def(
                "ramp",
                format!("ramp.{mode}.{subs}sub"),
                format!("Step-ramp breakpoint (fixed rates then unthrottled), {mode}, {subs} subscriber(s)"),
            ));
        }
    }
    for subs in SCALING_SUBS {
        c.push(def(
            "ramp",
            format!("ramp.volatile.{subs}sub"),
            format!("Subscriber scaling, volatile, {subs} subscribers (select exact ID and --subs {subs})"),
        ));
    }
    for mode in ["volatile", "durable"] {
        for subs in FANOUT_SUBS {
            c.push(def(
                "fanout",
                format!("fanout.{mode}.{subs}sub"),
                format!("Fixed-rate fanout scaling, {mode}, {subs} subscriber(s)"),
            ));
        }
    }
    for (name, bytes) in PAYLOADS {
        c.push(def(
            "payload",
            format!("payload.{name}"),
            format!("Payload size scaling: ~{bytes} B documents, 4 subscribers"),
        ));
    }
    c.push(def(
        "isolation",
        "isolation.cold-baseline".into(),
        "Cold topic E2E at 1k msg/s with no other load (reference)",
    ));
    c.push(def(
        "isolation",
        "isolation.cold-under-hot".into(),
        "Cold topic E2E at 1k msg/s while a hot topic is saturated (unthrottled)",
    ));
    for (name, _) in SOW_SIZES {
        c.push(def(
            "sow",
            format!("sow.snapshot.{name}.idle"),
            format!("Full SOW snapshot of {name} rows, idle topic"),
        ));
        c.push(def(
            "sow",
            format!("sow.snapshot.{name}.churn"),
            format!("Full SOW snapshot of {name} rows under concurrent same-topic write churn"),
        ));
    }
    for (id, title) in QUERY_TITLES {
        c.push(def("query", format!("query.{id}"), title));
    }
    for (pub_mode, sub_mode) in [
        ("full-pub", "full-sub"),
        ("full-pub", "delta-sub"),
        ("delta-pub", "full-sub"),
        ("delta-pub", "delta-sub"),
    ] {
        c.push(def(
            "delta",
            format!("delta.{pub_mode}.{sub_mode}"),
            format!(
                "Delta matrix: {pub_mode} into a {sub_mode}scriber (bandwidth + merge correctness)"
            ),
        ));
    }
    c.push(def(
        "oof",
        "oof.filter-exit-churn".into(),
        "OOF churn: keys repeatedly leave and re-enter a content filter (FILTER_EXIT)",
    ));
    c.push(def(
        "trading_floor",
        "trading_floor.desktop".into(),
        "Trading floor: concurrent viewport users, partitioned topics, replaceable conflation, scroll and critical fills",
    ));
    for (id, title) in [
        (
            "qos.conflate.1-stalled",
            "Per-topic QoS: one stalled `conflate` reader beside a fast reader (8 MB hold budget)",
        ),
        (
            "qos.conflate.3-stalled-tight-budget",
            "Per-topic QoS: three stalled `conflate` readers, 2 MB hold budget (cap adherence)",
        ),
        (
            "qos.conflation.100ms",
            "Subscription conflation (100 ms window) under a 200-key quote storm",
        ),
        (
            "qos.slow-consumer.baseline",
            "Four fast subscribers, no stalled consumer (reference)",
        ),
        (
            "qos.slow-consumer.stalled",
            "Four fast subscribers beside a never-reading subscriber",
        ),
    ] {
        c.push(def("qos", id.into(), title));
    }
    for (id, title) in [
        (
            "views.baseline.no-view",
            "Order commit rate with no live view (reference)",
        ),
        (
            "views.baseline.no-view.1m",
            "Order commit rate with no live view, 1M commits (opt-in: not in `all` / `views` group)",
        ),
        (
            "views.baseline.no-view.5m",
            "Order commit rate with no live view, 5M commits (opt-in: not in `all` / `views` group)",
        ),
        (
            "views.join.churn",
            "Strict live join view (orders x securities) under write churn",
        ),
        (
            "views.grouped.churn",
            "Grouped aggregation view (desk x currency) under write churn",
        ),
    ] {
        c.push(def("views", id.into(), title));
    }
    for (id, title) in [
        (
            "bookmark.replay.memory",
            "Bookmark replay served from the in-memory retention log",
        ),
        (
            "bookmark.replay.wal",
            "Bookmark replay spanning WAL + memory",
        ),
        (
            "bookmark.replay.epoch",
            "EPOCH bookmark: full replay from the oldest entry",
        ),
        (
            "bookmark.replay.post-crash",
            "Bookmark replay after SIGKILL + restart, then offsets continue",
        ),
        (
            "bookmark.ack.most-recent",
            "BOOKMARK_ACK then MOST_RECENT resume strictly after the ack",
        ),
        (
            "bookmark.timestamp",
            "Timestamp bookmark replays exactly the entries after the mark",
        ),
        (
            "bookmark.failover.sync-ack",
            "Sync-ack primary SIGKILL -> promote replica -> MOST_RECENT resume latency",
        ),
    ] {
        c.push(def("bookmark", id.into(), title));
    }
    for (id, title) in [
        (
            "replication.async",
            "Primary + replica, asynchronous replication: throughput and ack latency",
        ),
        (
            "replication.sync-ack",
            "Primary + replica, --replication-sync-ack: throughput and latency until the replica has written (not fsynced) the entry",
        ),
        (
            "replication.live-lag",
            "Replica lag while the primary is saturated",
        ),
        (
            "replication.late-join",
            "A late replica catches up from the primary WAL",
        ),
        (
            "replication.snapshot-bootstrap",
            "A late replica bootstraps from a checkpoint past a compacted WAL",
        ),
    ] {
        c.push(def("replication", id.into(), title));
    }
    for (id, title) in [
        (
            "transport.plain.handshake",
            "Plaintext connect + upgrade + HELLO handshake latency",
        ),
        (
            "transport.tls-token.handshake",
            "TLS + token-auth connect + upgrade + HELLO handshake latency",
        ),
        (
            "transport.plain.steady",
            "Plaintext steady state: fixed-rate E2E, then unthrottled throughput",
        ),
        (
            "transport.tls.steady",
            "TLS steady state: fixed-rate E2E, then unthrottled throughput",
        ),
        (
            "transport.tls-token.steady",
            "TLS + token auth steady state: fixed-rate E2E, then unthrottled throughput",
        ),
    ] {
        c.push(def("transport", id.into(), title));
    }
    for (name, _) in WAL_SIZES {
        c.push(def(
            "wal",
            format!("wal.recovery.{name}"),
            format!("SIGKILL crash recovery, {name} rows, pure WAL replay (checkpoints off)"),
        ));
    }
    for (name, _) in WAL_SIZES {
        c.push(def(
            "wal",
            format!("wal.torn-tail.{name}"),
            format!("Torn-tail repair: partial record appended after SIGKILL, {name} rows"),
        ));
    }
    c.push(def(
        "soak",
        "soak.mixed".into(),
        "Sustained mixed soak: 2 topics, full + filtered + delta subscribers, RSS tracked",
    ));
    c
}

pub(crate) const QUERY_TITLES: [(&str, &str); 10] = [
    (
        "eq.cold-index-build",
        "Equality query on a never-queried field (builds the memo index)",
    ),
    ("eq.indexed", "Equality query on an indexed field"),
    ("in.indexed", "IN-set query on an indexed field"),
    ("range.scan", "Range query (`/qty >= 990`, full scan)"),
    (
        "composite.and3",
        "Composite AND of equality + equality + range",
    ),
    (
        "arith.full-scan",
        "Arithmetic predicate (`/px * /qty > 100000`), unindexable full scan",
    ),
    ("regex.like", "Regex `LIKE` predicate, full scan"),
    (
        "sql.terms-1",
        "SQL filter complexity: 1 OR-term (3 predicates)",
    ),
    (
        "sql.terms-4",
        "SQL filter complexity: 4 OR-terms (12 predicates)",
    ),
    (
        "sql.terms-16",
        "SQL filter complexity: 16 OR-terms (48 predicates)",
    ),
];

fn catalog_entry(id: &str) -> Option<CaseDef> {
    catalog().into_iter().find(|d| d.id == id)
}

/// Which cases to run, from `--scenarios` (groups, case ids, `prefix*`, legacy names).
#[derive(Debug, Clone)]
pub(crate) struct Sel {
    tokens: Vec<String>,
}

fn opt_in_case(id: &str) -> bool {
    id == "ramp.volatile.0sub" || OPT_IN_CASES.contains(&id)
}

impl Sel {
    pub fn parse(spec: &str) -> Self {
        let mut tokens = Vec::new();
        for t in spec.split(',').map(str::trim).filter(|t| !t.is_empty()) {
            let mapped: &[&str] = match t {
                "sow" => &["sow", "query", "delta", "oof"],
                "slow" => &["qos.slow-consumer*"],
                "conflation" => &["qos.conflation*"],
                "trading_floor" => &["trading_floor*"],
                "replay" => &["bookmark.replay*"],
                _ => &[],
            };
            if mapped.is_empty() {
                tokens.push(t.to_string());
            } else {
                tokens.extend(mapped.iter().map(|s| s.to_string()));
            }
        }
        Self { tokens }
    }

    pub fn case(&self, id: &str) -> bool {
        let group = id.split('.').next().unwrap_or(id);
        if scaling_case(id) {
            return self.tokens.iter().any(|t| t == id);
        }
        if opt_in_case(id) {
            return self
                .tokens
                .iter()
                .any(|t| t == id || t.strip_suffix('*').is_some_and(|p| id.starts_with(p)));
        }
        self.tokens.iter().any(|t| {
            t == "all"
                || t == group
                || t == id
                || t.strip_suffix('*').is_some_and(|p| id.starts_with(p))
        })
    }

    pub fn group(&self, group: &str) -> bool {
        catalog()
            .iter()
            .any(|d| d.group == group && self.case(&d.id))
    }
}

/// Shared inputs for every group runner.
#[derive(Clone)]
pub(crate) struct Ctx {
    pub cli: Cli,
    pub exe: PathBuf,
    pub sel: Sel,
}

impl Ctx {
    pub fn want(&self, id: &str) -> bool {
        self.sel.case(id)
    }
    /// `full` normally, `quick` under `--quick`.
    pub fn pick<T>(&self, full: T, quick: T) -> T {
        if self.cli.quick {
            quick
        } else {
            full
        }
    }
}

#[derive(Default)]
pub(crate) struct GroupOutput {
    pub cases: Vec<CaseResult>,
    /// Raw legacy JSON blocks kept for continuity with earlier reports.
    pub raw: Vec<(String, Value)>,
    pub markdown: String,
}

async fn run_group(group: &'static str, ctx: Ctx) -> GroupOutput {
    match group {
        "engine" => legacy_engine(&ctx),
        "ramp" => legacy_ramp(&ctx).await,
        "fanout" => crate::cases_stream::fanout(&ctx).await,
        "payload" => crate::cases_stream::payload(&ctx).await,
        "isolation" => crate::cases_stream::isolation(&ctx).await,
        "sow" => crate::cases_data::sow_snapshot(&ctx).await,
        "query" => crate::cases_data::queries(&ctx).await,
        "delta" => crate::cases_data::delta(&ctx).await,
        "oof" => crate::cases_data::oof(&ctx).await,
        "qos" => legacy_qos(&ctx).await,
        "views" => crate::cases_data::views(&ctx).await,
        "trading_floor" => legacy_trading_floor(&ctx).await,
        "bookmark" => crate::cases_ha::bookmarks(&ctx).await,
        "replication" => legacy_replication(&ctx).await,
        "transport" => crate::cases_stream::transport(&ctx).await,
        "wal" => crate::cases_ha::wal(&ctx).await,
        "soak" => crate::cases_stream::soak(&ctx).await,
        _ => GroupOutput::default(),
    }
}

/// Run every selected group, isolating panics and enforcing a per-group deadline. Every
/// selected catalog case ends up with a result; unexecuted ones are failures.
pub(crate) async fn run_all(ctx: Ctx) -> (Vec<CaseResult>, Vec<(String, Value)>, String) {
    let mut cases = Vec::new();
    let mut raw = Vec::new();
    let mut md = String::new();
    let per_case = Duration::from_secs(ctx.cli.case_timeout_secs.max(10));
    for group in GROUPS {
        if !ctx.sel.group(group) {
            continue;
        }
        let n = catalog()
            .iter()
            .filter(|d| d.group == group && ctx.sel.case(&d.id))
            .count() as u32;
        eprintln!("[{group}] {n} case(s)");
        let handle = tokio::spawn(run_group(group, ctx.clone()));
        let abort = handle.abort_handle();
        let failure = match tokio::time::timeout(per_case * n.max(1), handle).await {
            Ok(Ok(out)) => {
                cases.extend(out.cases);
                raw.extend(out.raw);
                md.push_str(&out.markdown);
                None
            }
            Ok(Err(e)) if e.is_panic() => {
                let p = e.into_panic();
                let msg = p
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
                    .unwrap_or_else(|| "panic".into());
                Some(format!("group `{group}` panicked: {msg}"))
            }
            Ok(Err(e)) => Some(format!("group `{group}` failed: {e}")),
            Err(_) => {
                abort.abort();
                Some(format!(
                    "group `{group}` exceeded {}s",
                    (per_case * n.max(1)).as_secs()
                ))
            }
        };
        for d in catalog() {
            if d.group != group || !ctx.sel.case(&d.id) || cases.iter().any(|c| c.id == d.id) {
                continue;
            }
            let mut c = CaseResult::new(&d.id, "not executed");
            c.failures.push(
                failure
                    .clone()
                    .unwrap_or_else(|| "case did not produce a result".into()),
            );
            eprintln!("  [FAIL] {}: {:?}", c.id, c.failures);
            cases.push(c);
        }
    }
    (cases, raw, md)
}

// ---------------------------------------------------------------------------
// Legacy scenarios wrapped as cases
// ---------------------------------------------------------------------------

fn legacy_engine(ctx: &Ctx) -> GroupOutput {
    let started = Instant::now();
    let raw = run_engine_profile(&ctx.cli);
    let mut out = GroupOutput::default();
    for row in raw["rows"].as_array().cloned().unwrap_or_default() {
        let subs = row["subscribers"].as_u64().unwrap_or(0);
        let id = format!("engine.inproc.{subs}sub");
        if !ctx.want(&id) {
            continue;
        }
        let mut c = CaseResult::new(&id, "n/a (per-message ns in details)");
        c.published = row["messages"].as_u64().unwrap_or(0);
        c.delivered = (row["framesPerMsg"].as_f64().unwrap_or(0.0) * c.published as f64) as u64;
        c.ingress_per_sec = row["singleCoreCeilingMsgPerSec"].as_f64().unwrap_or(0.0);
        c.egress_per_sec = c.ingress_per_sec * subs as f64;
        c.check(
            c.delivered == c.published * subs,
            format!("frames {} != messages x subs", c.delivered),
        );
        c.summary = format!(
            "parse {:.0} ns/msg, publish+fanout {:.0} ns/msg, take frame {:.0} ns/frame",
            row["ingressParseNsPerMsg"].as_f64().unwrap_or(0.0),
            row["enginePublishNsPerMsg"].as_f64().unwrap_or(0.0),
            row["frameEncodeNsPerFrame"].as_f64().unwrap_or(0.0)
        );
        c.details = row;
        out.cases.push(c.finish(started));
    }
    out.raw.push(("engine".into(), raw));
    out
}

async fn legacy_ramp(ctx: &Ctx) -> GroupOutput {
    let started = Instant::now();
    let keep = |mode: &str, subs: usize| ctx.want(&format!("ramp.{mode}.{subs}sub"));
    let ramp = run_ramp(&ctx.cli, &ctx.exe, &keep).await;
    let mut out = GroupOutput {
        markdown: crate::scoreboard::ramp_markdown(&ctx.cli.label, &ramp),
        ..Default::default()
    };
    for r in &ramp {
        out.cases.push(analyze_ramp_case(r).finish(started));
    }
    out.raw.push((
        "ramp".into(),
        serde_json::to_value(&ramp).unwrap_or(Value::Null),
    ));
    out
}

fn f(v: &Value, p: &str) -> f64 {
    v.pointer(p).and_then(Value::as_f64).unwrap_or(0.0)
}

fn u(v: &Value, p: &str) -> u64 {
    v.pointer(p).and_then(Value::as_u64).unwrap_or(0)
}

fn pct_of(v: &Value) -> Pct {
    Pct::deserialize(v).unwrap_or_default()
}

async fn legacy_qos(ctx: &Ctx) -> GroupOutput {
    let mut out = GroupOutput::default();
    for (id, stalled, budget) in [
        ("qos.conflate.1-stalled", 1usize, 8u64 << 20),
        ("qos.conflate.3-stalled-tight-budget", 3, 2 << 20),
    ] {
        if !ctx.want(id) {
            continue;
        }
        let started = Instant::now();
        let (v, verdict) = run_qos(&ctx.cli, &ctx.exe, stalled, budget).await;
        let mut c = CaseResult::new(id, "fast-reader E2E while the conflate readers stall");
        c.latency = pct_of(&v["fastLatency"]);
        c.published = u(&v, "/published");
        c.delivered = u(&v, "/fastFrames");
        c.ingress_per_sec = f(&v, "/publishRate");
        c.egress_per_sec = c.delivered as f64 / (f(&v, "/fastDeliveredAllMs") / 1e3).max(1e-9);
        c.delivery("fast reader", &verdict);
        c.peak_rss_mb = f(&v, "/peakRssMb");
        let keys = u(&v, "/keys");
        let converged = u(&v, "/stalledKeysConvergedMin");
        let peak = u(&v, "/topicHold/peakBytes");
        c.check(
            converged == keys,
            format!("stalled readers converged {converged}/{keys} keys"),
        );
        c.check(
            peak <= budget,
            format!("topic hold peak {peak} B exceeds budget {budget} B"),
        );
        let coalesced = u(&v, "/coalescedTotal");
        c.check(coalesced > 0, "no updates coalesced for stalled readers");
        c.summary = format!(
            "{stalled} stalled reader(s): coalesced {:.1}% of updates, all {keys} keys converged in {:.0} ms after resume; hold peak {:.0} KB of {} KB budget",
            f(&v, "/coalescingRatioPct"),
            f(&v, "/stalledDrainMs"),
            peak as f64 / 1024.0,
            budget / 1024
        );
        c.details = v;
        out.cases.push(c.finish(started));
    }
    if ctx.want("qos.conflation.100ms") {
        let started = Instant::now();
        let (v, verdict) = run_conflation(&ctx.cli, &ctx.exe).await;
        let mut c = CaseResult::new(
            "qos.conflation.100ms",
            "conflated-subscriber staleness (publish -> conflated delivery)",
        );
        c.latency = pct_of(&v["conflatedStaleness"]);
        c.published = u(&v, "/published");
        c.delivered = u(&v, "/conflatedFrames");
        c.ingress_per_sec = f(&v, "/offeredRate");
        c.peak_rss_mb = f(&v, "/peakRssMb");
        c.delivery("every-event subscriber", &verdict);
        c.check(
            u(&v, "/keysConvergedToLatest") == u(&v, "/keys"),
            "conflated subscriber did not converge to the latest value of every key",
        );
        c.check(
            f(&v, "/reductionPct") > 50.0,
            "conflation saved less than 50% of frames",
        );
        c.summary = format!(
            "{:.1}% fewer frames than the every-event subscriber; {}/{} keys converged",
            f(&v, "/reductionPct"),
            u(&v, "/keysConvergedToLatest"),
            u(&v, "/keys")
        );
        c.details = v;
        out.cases.push(c.finish(started));
    }
    if ctx.want("qos.slow-consumer.baseline") || ctx.want("qos.slow-consumer.stalled") {
        let started = Instant::now();
        for (run, verdict) in run_slow(&ctx.cli, &ctx.exe).await {
            let stalled = run["stalledSubscriber"].as_bool().unwrap_or(false);
            let id = if stalled {
                "qos.slow-consumer.stalled"
            } else {
                "qos.slow-consumer.baseline"
            };
            if !ctx.want(id) {
                continue;
            }
            let mut c = CaseResult::new(id, "fast-subscriber E2E (4 subscribers)");
            c.latency = pct_of(&run["fastLatency"]);
            c.published = u(&run, "/published");
            c.delivered = verdict.received;
            c.ingress_per_sec = f(&run, "/offeredRate");
            c.egress_per_sec = c.ingress_per_sec * 4.0;
            c.delivery("fast subscribers", &verdict);
            c.broker_cpu_pct = f(&run, "/cpuPct");
            c.peak_rss_mb = f(&run, "/peakRssMb");
            c.summary = format!(
                "publisher ack p99 {}; broker rejected {} frames for the stalled reader",
                pct_of(&run["publisherAck"]).p99(),
                u(&run, "/brokerRejectedForStalled")
            );
            c.details = run;
            out.cases.push(c.finish(started));
        }
    }
    out
}

/// A replica's rows, as [`run_replication`] compared them with what was published.
fn copies(c: &mut CaseResult, sow: &Value) {
    c.check(
        sow == "exact",
        format!("replica rows: {}", sow.as_str().unwrap_or("not compared")),
    );
}

async fn legacy_trading_floor(ctx: &Ctx) -> GroupOutput {
    let mut out = GroupOutput::default();
    if !ctx.want("trading_floor.desktop") {
        return out;
    }
    let started = Instant::now();
    let v = run_trading_floor(&ctx.cli, &ctx.exe).await;
    let mut c = CaseResult::new(
        "trading_floor.desktop",
        "concurrent viewport users with replaceable_state conflation and critical bypass",
    );
    c.latency = pct_of(&v["criticalLatency"]);
    c.latency_metric = "critical fill/cancel E2E (publish stamp to viewport delivery)".into();
    c.published = u(&v, "/published");
    c.delivered = u(&v, "/viewportFrames");
    c.ingress_per_sec = f(&v, "/ingestPerSec");
    c.egress_per_sec = f(&v, "/egressPerSec");
    c.peak_rss_mb = f(&v, "/peakRssMb");
    c.check(
        u(&v, "/criticalMissed") == 0,
        format!(
            "lost {} critical events on the trading floor",
            u(&v, "/criticalMissed")
        ),
    );
    let crit_lat = pct_of(&v["criticalLatency"]);
    c.check(
        crit_lat.p99_ms.is_some_and(|p| p < 250.0),
        format!(
            "critical p99 {} exceeds 250 ms gate (milliseconds-class; pre-fix was 16–47 s)",
            crit_lat.p99()
        ),
    );
    c.check(
        pct_of(&v["moveViewport"]).max_ms < 500.0,
        "MOVE_VIEWPORT max above 500 ms smoke bound",
    );
    c.summary = format!(
        "{} users, {:.0} msg/s ingest, {:.1}% wire reduction, move p99 {}, critical p99 {}, overlap reuse {}",
        u(&v, "/users"),
        f(&v, "/ingestPerSec"),
        f(&v, "/wireReductionPct"),
        pct_of(&v["moveViewport"]).p99(),
        pct_of(&v["criticalLatency"]).p99(),
        u(&v, "/overlapReuseRows"),
    );
    c.details = v;
    out.cases.push(c.finish(started));
    out
}

async fn legacy_replication(ctx: &Ctx) -> GroupOutput {
    let started = Instant::now();
    let v = run_replication(&ctx.cli, &ctx.exe).await;
    let mut out = GroupOutput::default();
    for (id, mode) in [
        ("replication.async", "async"),
        ("replication.sync-ack", "syncAck"),
    ] {
        if !ctx.want(id) {
            continue;
        }
        let m = &v["ackModes"][mode];
        let metric = if mode == "syncAck" {
            "publish to replica-written ack at a fixed 2k msg/s"
        } else {
            "publish to primary-written ack at a fixed 2k msg/s"
        };
        let mut c = CaseResult::new(id, metric);
        c.latency = pct_of(&m["ackAt2kMsgPerSec"]);
        c.published = u(m, "/acked");
        c.ingress_per_sec = f(m, "/msgPerSec");
        c.errors = u(m, "/errors");
        c.peak_rss_mb = f(m, "/peakRssMb");
        c.check(
            m["replicaAttached"].as_bool() == Some(true),
            "replica never attached",
        );
        if mode == "syncAck" {
            c.check(
                m["syncAckActive"].as_bool() == Some(true),
                "sync-ack not active on the primary",
            );
        }
        c.summary = format!(
            "unthrottled {:.0} msg/s with a replica attached",
            c.ingress_per_sec
        );
        c.details = m.clone();
        out.cases.push(c.finish(started));
    }
    if ctx.want("replication.live-lag") {
        let mut c = CaseResult::new("replication.live-lag", "replica drain after the burst");
        let drain = v["drainAfterPublishMs"].as_f64();
        c.latency = pct_ms(&mut drain.into_iter().collect::<Vec<_>>());
        c.published = u(&v, "/liveAcked");
        c.ingress_per_sec = f(&v, "/primaryWithReplicaMsgPerSec");
        c.peak_rss_mb = f(&v, "/peakRssMb");
        c.check(
            drain.is_some(),
            "replica never caught up with the primary head",
        );
        let lag = |q: &str| match v["lagEntries"][q].as_u64() {
            Some(entries) => entries.to_string(),
            None => insufficient(u(&v, "/lagEntries/samples")),
        };
        copies(&mut c, &v["replicaSow"]);
        c.check(
            u(&v, "/replicaCommittedOffset") >= u(&v, "/primaryHead"),
            "replica committed offset behind the primary head",
        );
        c.summary = format!(
            "primary alone {:.0} msg/s vs with replica {:.0} msg/s; lag p50 {} / p99 {} / max {} entries",
            f(&v, "/primaryAloneMsgPerSec"),
            c.ingress_per_sec,
            lag("p50"),
            lag("p99"),
            u(&v, "/lagEntries/max")
        );
        c.details = json!({
            "primaryAloneMsgPerSec": v["primaryAloneMsgPerSec"],
            "primaryWithReplicaMsgPerSec": v["primaryWithReplicaMsgPerSec"],
            "lagEntries": v["lagEntries"],
            "drainAfterPublishMs": v["drainAfterPublishMs"],
        });
        out.cases.push(c.finish(started));
    }
    if ctx.want("replication.late-join") {
        let mut c = CaseResult::new("replication.late-join", "late replica catch-up time");
        let ms = v["lateJoinCatchUpMs"].as_f64();
        c.latency = pct_ms(&mut ms.into_iter().collect::<Vec<_>>());
        c.delivered = u(&v, "/primaryHead");
        c.egress_per_sec = f(&v, "/lateJoinEntriesPerSec");
        c.check(ms.is_some(), "late replica never caught up");
        copies(&mut c, &v["lateJoinSow"]);
        c.summary = format!(
            "{:.0} entries/s replayed from the primary WAL",
            c.egress_per_sec
        );
        c.details = json!({"lateJoinCatchUpMs": v["lateJoinCatchUpMs"], "lateJoinEntriesPerSec": v["lateJoinEntriesPerSec"], "primaryHead": v["primaryHead"]});
        out.cases.push(c.finish(started));
    }
    if ctx.want("replication.snapshot-bootstrap") {
        let b = &v["snapshotBootstrap"];
        let mut c = CaseResult::new(
            "replication.snapshot-bootstrap",
            "checkpoint bootstrap catch-up time",
        );
        let ms = b["catchUpMs"].as_f64();
        c.latency = pct_ms(&mut ms.into_iter().collect::<Vec<_>>());
        c.delivered = u(b, "/primaryHead");
        c.check(ms.is_some(), "bootstrapping replica never caught up");
        copies(&mut c, &b["sow"]);
        c.check(
            u(b, "/primaryWalFloor") > 1,
            "primary WAL was never compacted, so no snapshot bootstrap happened",
        );
        let status = b["replicaRecoveryStatus"].as_str().unwrap_or("");
        c.check(
            status.starts_with("installed_snapshot"),
            format!("replica recovery status {status:?}, expected installed_snapshot_*"),
        );
        c.summary = format!(
            "WAL floor {} of head {}; replica status {status}",
            u(b, "/primaryWalFloor"),
            u(b, "/primaryHead")
        );
        c.details = b.clone();
        out.cases.push(c.finish(started));
    }
    out.raw.push(("replication".into(), v));
    out
}

// ---------------------------------------------------------------------------
// Reporting
// ---------------------------------------------------------------------------

fn find<'a>(cases: &'a [CaseResult], id: &str) -> Option<&'a CaseResult> {
    cases.iter().find(|c| c.id == id && c.latency.n > 0)
}

/// Cross-case comparisons (overheads, inflation, scaling) as Markdown bullets.
pub(crate) fn derived(cases: &[CaseResult]) -> Vec<String> {
    let mut out = Vec::new();
    let ratio = |a: f64, b: f64| if b > 0.0 { a / b } else { 0.0 };
    let times = |a: Option<f64>, b: Option<f64>| match (a, b) {
        (Some(a), Some(b)) if b > 0.0 => format!(" ({:.1}x)", a / b),
        _ => String::new(),
    };
    for mode in ["volatile", "durable"] {
        let pts: Vec<String> = FANOUT_SUBS
            .iter()
            .filter_map(|s| find(cases, &format!("fanout.{mode}.{s}sub")))
            .map(|c| {
                format!(
                    "{} subs p99 {} / {:.0} out/s",
                    c.details["subscribers"],
                    c.latency.p99(),
                    c.egress_per_sec
                )
            })
            .collect();
        if !pts.is_empty() {
            out.push(format!("Fanout scaling ({mode}): {}", pts.join("; ")));
        }
    }
    let pay: Vec<String> = PAYLOADS
        .iter()
        .filter_map(|(n, _)| find(cases, &format!("payload.{n}")))
        .map(|c| {
            format!(
                "{} p99 {}, {:.1} MB/s out",
                c.id.trim_start_matches("payload."),
                c.latency.p99(),
                c.egress_mb_per_sec
            )
        })
        .collect();
    if !pay.is_empty() {
        out.push(format!("Payload scaling: {}", pay.join("; ")));
    }
    if let (Some(a), Some(b)) = (
        find(cases, "isolation.cold-baseline"),
        find(cases, "isolation.cold-under-hot"),
    ) {
        out.push(format!(
            "Topic isolation: cold-topic p99 {} alone vs {} beside a saturated hot topic{}; hot topic ran at {:.0} msg/s",
            a.latency.p99(),
            b.latency.p99(),
            times(b.latency.p99_ms, a.latency.p99_ms),
            b.details["hotIngressPerSec"].as_f64().unwrap_or(0.0)
        ));
    }
    if let (Some(p), Some(t), Some(tt)) = (
        find(cases, "transport.plain.steady"),
        find(cases, "transport.tls.steady"),
        find(cases, "transport.tls-token.steady"),
    ) {
        let max = |c: &CaseResult| {
            c.details["unthrottledIngressPerSec"]
                .as_f64()
                .unwrap_or(0.0)
        };
        out.push(format!(
            "TLS overhead: fixed-rate p99 {} (plain) / {} (TLS) / {} (TLS+token); unthrottled ingress {:.0} / {:.0} / {:.0} msg/s (TLS = {:.0}% of plain)",
            p.latency.p99(),
            t.latency.p99(),
            tt.latency.p99(),
            max(p),
            max(t),
            max(tt),
            ratio(max(t), max(p)) * 100.0
        ));
    }
    if let (Some(p), Some(t)) = (
        find(cases, "transport.plain.handshake"),
        find(cases, "transport.tls-token.handshake"),
    ) {
        out.push(format!(
            "Handshake: plaintext p50 {} vs TLS+token p50 {}{}",
            p.latency.p50(),
            t.latency.p50(),
            times(t.latency.p50_ms, p.latency.p50_ms)
        ));
    }
    let delta: Vec<String> = [
        "delta.full-pub.full-sub",
        "delta.full-pub.delta-sub",
        "delta.delta-pub.full-sub",
        "delta.delta-pub.delta-sub",
    ]
    .iter()
    .filter_map(|id| find(cases, id))
    .map(|c| {
        format!(
            "{}: {:.0} B/frame out, {:.0} B/msg in",
            c.id.trim_start_matches("delta."),
            c.details["avgFrameBytes"].as_f64().unwrap_or(0.0),
            c.details["avgPublishBytes"].as_f64().unwrap_or(0.0)
        )
    })
    .collect();
    if !delta.is_empty() {
        out.push(format!("Delta bandwidth: {}", delta.join("; ")));
    }
    if let (Some(a), Some(b)) = (
        cases.iter().find(|c| c.id == "replication.async"),
        cases.iter().find(|c| c.id == "replication.sync-ack"),
    ) {
        out.push(format!(
            "Sync-ack (replica written, not fsynced) cost: {:.0} vs {:.0} msg/s ({:.0}% of async); ack p99 at 2k msg/s {} vs {}",
            b.ingress_per_sec,
            a.ingress_per_sec,
            ratio(b.ingress_per_sec, a.ingress_per_sec) * 100.0,
            b.latency.p99(),
            a.latency.p99()
        ));
    }
    let views: Vec<(String, f64)> = [
        "views.baseline.no-view",
        "views.join.churn",
        "views.grouped.churn",
    ]
    .iter()
    .filter_map(|id| cases.iter().find(|c| c.id == *id))
    .map(|c| (c.id.clone(), c.ingress_per_sec))
    .collect();
    if views.len() == 3 {
        out.push(format!(
            "View maintenance cost: commit rate {:.0} (none) / {:.0} (join, {:.0}%) / {:.0} msg/s (grouped, {:.0}%)",
            views[0].1,
            views[1].1,
            ratio(views[1].1, views[0].1) * 100.0,
            views[2].1,
            ratio(views[2].1, views[0].1) * 100.0
        ));
    }
    let snaps: Vec<String> = SOW_SIZES
        .iter()
        .filter_map(|(n, _)| {
            let idle = find(cases, &format!("sow.snapshot.{n}.idle"))?;
            let churn = cases
                .iter()
                .find(|c| c.id == format!("sow.snapshot.{n}.churn"));
            Some(format!(
                "{} rows: idle p50 {}{}",
                idle.details["rows"],
                idle.latency.p50(),
                churn
                    .map(|c| format!(
                        ", under churn {} (live p99 {})",
                        pct_of(&c.details["snapshotMs"]).p50(),
                        c.latency.p99()
                    ))
                    .unwrap_or_default()
            ))
        })
        .collect();
    if !snaps.is_empty() {
        out.push(format!("SOW snapshot scaling: {}", snaps.join("; ")));
    }
    let wal: Vec<String> = WAL_SIZES
        .iter()
        .filter_map(|(n, _)| {
            let r = find(cases, &format!("wal.recovery.{n}"))?;
            let t = cases.iter().find(|c| c.id == format!("wal.torn-tail.{n}"));
            Some(format!(
                "{} rows: recover p50 {}{}",
                r.details["rows"],
                r.latency.p50(),
                t.map(|t| format!(", torn tail p50 {}", t.latency.p50()))
                    .unwrap_or_default()
            ))
        })
        .collect();
    if !wal.is_empty() {
        out.push(format!(
            "WAL recovery scaling (SIGKILL -> full snapshot served): {}",
            wal.join("; ")
        ));
    }
    out
}

fn cell(v: f64, digits: usize) -> String {
    if v == 0.0 {
        "—".into()
    } else {
        format!("{v:.digits$}")
    }
}

/// The unified results table plus failures and derived comparisons.
pub(crate) fn markdown(label: &str, cases: &[CaseResult]) -> String {
    let passed = cases.iter().filter(|c| c.passed).count();
    let mut md = format!(
        "\n#### Scenario results — `{label}` — {passed}/{} passed\n\n",
        cases.len()
    );
    md.push_str("| Case | Result | Latency measures | n | p50 (ms) | p90 (ms) | p99 (ms) | p99.9 (ms) | max (ms) | Ingress (/s) | Egress (/s) | Egress (MB/s) | Drops | Gaps | Dups | Errors | Peak RSS (MB) |\n");
    md.push_str(
        "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n",
    );
    for c in cases {
        let l = &c.latency;
        md.push_str(&format!(
            "| `{}` | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |\n",
            c.id,
            if c.passed { "pass" } else { "**FAIL**" },
            c.latency_metric,
            l.n,
            ms_cell(l.p50_ms, l.n),
            ms_cell(l.p90_ms, l.n),
            ms_cell(l.p99_ms, l.n),
            ms_cell(l.p999_ms, l.n),
            ms_cell(Some(l.max_ms), l.n),
            cell(c.ingress_per_sec, 0),
            cell(c.egress_per_sec, 0),
            cell(c.egress_mb_per_sec, 1),
            c.drops,
            c.gaps,
            c.duplicates,
            c.errors,
            cell(c.peak_rss_mb, 0),
        ));
    }
    md.push_str("\nKey checks per case:\n\n");
    for c in cases {
        md.push_str(&format!(
            "- `{}` — {}\n",
            c.id,
            c.summary.replace('\n', " ")
        ));
    }
    let failed: Vec<&CaseResult> = cases.iter().filter(|c| !c.passed).collect();
    if !failed.is_empty() {
        md.push_str("\nFailures:\n\n");
        for c in failed {
            md.push_str(&format!("- `{}`: {}\n", c.id, c.failures.join("; ")));
        }
    }
    let d = derived(cases);
    if !d.is_empty() {
        md.push_str("\nDerived comparisons:\n\n");
        for line in d {
            md.push_str(&format!("- {line}\n"));
        }
    }
    md
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_is_at_least_five_times_the_legacy_suite_with_unique_ids() {
        let c = catalog();
        assert!(c.len() >= 5 * LEGACY_SCENARIOS.len(), "{} cases", c.len());
        let mut ids: Vec<&str> = c.iter().map(|d| d.id.as_str()).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), c.len(), "duplicate case ids");
        for d in &c {
            assert!(GROUPS.contains(&d.group), "{} has unknown group", d.id);
            assert!(d.id.starts_with(&format!("{}.", d.group)), "{}", d.id);
        }
    }

    #[test]
    fn opt_in_cases_require_an_explicit_id_or_prefix() {
        assert!(!Sel::parse("all").case("views.baseline.no-view.1m"));
        assert!(!Sel::parse("views").case("views.baseline.no-view.5m"));
        assert!(Sel::parse("views.baseline.no-view.1m").case("views.baseline.no-view.1m"));
        assert!(Sel::parse("views.baseline.no-view.*").case("views.baseline.no-view.5m"));
        assert!(Sel::parse("all").case("views.baseline.no-view"));
    }

    #[test]
    fn scaling_cases_preserve_existing_ramp_selection() {
        for readers in SCALING_SUBS {
            let id = format!("ramp.volatile.{readers}sub");
            assert!(catalog_entry(&id).is_some());
            assert!(Sel::parse(&id).group("ramp"));
            assert!(Sel::parse(&id).case(&id));
            for spec in [
                "all",
                "ramp",
                "ramp.*",
                "ramp.volatile.*",
                "ramp.volatile.1sub",
            ] {
                assert!(!Sel::parse(spec).case(&id));
            }
        }
        for spec in ["all", "ramp", "ramp.*", "ramp.volatile.*"] {
            for readers in [1, 10] {
                assert!(Sel::parse(spec).case(&format!("ramp.volatile.{readers}sub")));
            }
        }
    }

    #[test]
    fn selection_accepts_groups_ids_prefixes_and_legacy_names() {
        assert!(Sel::parse("all").case("wal.recovery.10k"));
        assert!(Sel::parse("wal").case("wal.torn-tail.50k"));
        assert!(!Sel::parse("wal").case("soak.mixed"));
        assert!(Sel::parse("fanout.durable.*").case("fanout.durable.100sub"));
        assert!(!Sel::parse("fanout.durable.*").case("fanout.volatile.1sub"));
        assert!(Sel::parse("slow").case("qos.slow-consumer.stalled"));
        assert!(!Sel::parse("slow").case("qos.conflate.1-stalled"));
        assert!(Sel::parse("sow").case("query.regex.like"));
        assert!(Sel::parse("replay").case("bookmark.replay.epoch"));
        assert!(Sel::parse("soak.mixed").group("soak"));
        assert!(!Sel::parse("soak.mixed").group("wal"));
    }

    #[test]
    fn duration_percentiles_are_not_capped() {
        let mut v = vec![10_000.0, 1.0, 2.0];
        let p = pct_ms(&mut v);
        assert_eq!((p.n, p.p50_ms, p.max_ms), (3, Some(2.0), 10_000.0));
    }

    #[test]
    fn a_table_prints_a_percentile_only_when_the_samples_support_it() {
        let row = |n: usize| {
            let mut c = CaseResult::new("query.range.scan", "query");
            c.latency = pct_ms(&mut (0..n).map(|i| i as f64).collect::<Vec<_>>());
            let md = markdown("t", &[c.finish(Instant::now())]);
            md.lines()
                .find(|l| l.starts_with("| `query.range.scan`"))
                .map(str::to_string)
                .unwrap()
        };
        assert!(row(20).contains(
            "| 20 | 10.000 | 17.000 | insufficient samples (n=20) | insufficient samples (n=20) | 19.000 |"
        ));
        assert!(row(1_000).contains("| 1000 | 500.000 | 899.000 | 989.000 | 998.000 | 999.000 |"));
        assert!(row(0).contains("| 0 | — | — | — | — | — |"));
    }

    #[test]
    fn a_case_with_drops_fails_even_without_explicit_checks() {
        let mut c = CaseResult::new("soak.mixed", "x");
        c.drops = 1;
        let c = c.finish(Instant::now());
        assert!(!c.passed);
        assert_eq!(c.failures, ["1 drops"]);
    }
}
