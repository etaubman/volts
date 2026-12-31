//! What a run reports: percentiles, the ramp's operating point, and the comparison with a
//! saved baseline. Each reported number comes from one measured step, and a comparison
//! that cannot be made is an error rather than a blank cell.

use std::collections::HashMap;

use serde_json::Value;

use crate::latency::TailExact;
use crate::suite::CaseResult;

/// Version 4 leaves out (`null`) percentiles that the sample count does not support.
/// Version 3 records the intended arrival of each fixed-rate message (see
/// [`crate::publisher`]). Version 2 recorded the send time.
pub(crate) const SCHEMA: &str = "volts-stress-bench/v4";

fn pct_unsampled(p: &Pct) -> bool {
    p.n == 0
}

/// Early reports used different benchmark names. The version determines the timing rule.
fn latency_starts_at_send(schema: Option<&str>) -> bool {
    schema.is_none_or(|name| name.ends_with("-bench/v1") || name.ends_with("-bench/v2"))
}

/// Latency percentiles, `None` where [`rank`] finds too few samples. Reports before version 2
/// used the camel-case names.
#[derive(Debug, Clone, Copy, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct Pct {
    pub n: u64,
    #[serde(alias = "p50Ms", deserialize_with = "nullable")]
    pub p50_ms: Option<f64>,
    #[serde(alias = "p90Ms", deserialize_with = "nullable")]
    pub p90_ms: Option<f64>,
    #[serde(alias = "p99Ms", deserialize_with = "nullable")]
    pub p99_ms: Option<f64>,
    #[serde(alias = "p999Ms", deserialize_with = "nullable")]
    pub p999_ms: Option<f64>,
    #[serde(alias = "p9999Ms", default, deserialize_with = "nullable")]
    pub p9999_ms: Option<f64>,
    #[serde(alias = "maxMs")]
    pub max_ms: f64,
}

/// Accepts `null` but, unlike a plain `Option`, not a missing field.
fn nullable<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<f64>, D::Error> {
    serde::Deserialize::deserialize(d)
}

/// The zero-based rank of quantile `q` among `n` samples. `None` when the samples cannot
/// tell it from the maximum: at least one in `1 / (1 - q)` must lie beyond it, so p99 takes
/// 100 samples and p99.9 takes 1,000.
pub(crate) fn rank(n: u64, q: f64) -> Option<u64> {
    let rank = (n.saturating_sub(1) as f64 * q).round() as u64;
    (n as f64 * (1.0 - q) > 1.0 - 1e-9 && rank + 1 < n).then_some(rank)
}

/// A percentile as printed.
pub(crate) fn show_ms(v: Option<f64>, n: u64) -> String {
    match v {
        Some(ms) => format!("{ms:.3} ms"),
        None => insufficient(n),
    }
}

pub(crate) fn insufficient(n: u64) -> String {
    format!("insufficient samples (n={n})")
}

impl Pct {
    /// From `n` samples whose value at a zero-based rank is `at`.
    pub fn of(n: u64, max_ms: f64, at: impl Fn(u64) -> f64) -> Self {
        let pick = |q: f64| rank(n, q).map(&at);
        Self {
            n,
            p50_ms: pick(0.50),
            p90_ms: pick(0.90),
            p99_ms: pick(0.99),
            p999_ms: pick(0.999),
            p9999_ms: pick(0.9999),
            max_ms,
        }
    }

    pub fn p50(&self) -> String {
        show_ms(self.p50_ms, self.n)
    }

    pub fn p99(&self) -> String {
        show_ms(self.p99_ms, self.n)
    }

    pub fn p999(&self) -> String {
        show_ms(self.p999_ms, self.n)
    }

    /// The p99, or the maximum of a sample too small to have one.
    fn tail_ms(&self) -> f64 {
        self.p99_ms.unwrap_or(self.max_ms)
    }

    /// Without the percentiles an older report should not have had.
    fn supported(self) -> Self {
        let keep = |q: f64, v: Option<f64>| rank(self.n, q).and(v);
        Self {
            p50_ms: keep(0.50, self.p50_ms),
            p90_ms: keep(0.90, self.p90_ms),
            p99_ms: keep(0.99, self.p99_ms),
            p999_ms: keep(0.999, self.p999_ms),
            p9999_ms: keep(0.9999, self.p9999_ms),
            ..self
        }
    }
}

#[allow(dead_code)] // legacy u32 reports and unit tests in this module
pub(crate) fn percentiles(samples: &mut [u32], max_ns: u64) -> Pct {
    if samples.is_empty() {
        return Pct::default();
    }
    samples.sort_unstable();
    let max_ns = max_ns.max(*samples.last().unwrap_or(&0) as u64);
    Pct::of(samples.len() as u64, max_ns as f64 / 1e6, |rank| {
        samples[rank as usize] as f64 / 1e6
    })
}

pub(crate) fn p99_le_150us_exact(n: u64, over: u64) -> bool {
    n > 0 && p99_rank(n) < n.saturating_sub(over)
}

/// Zero-based p99 rank among `n` valid delivery samples.
pub(crate) fn p99_rank(n: u64) -> u64 {
    ((n.saturating_sub(1)) as f64 * 0.99).round() as u64
}

/// Exact p99≤400 µs gate from counted exceedances (`d > 400_000` ns), not the log histogram.
pub(crate) fn p99_le_400us_exact(valid_samples: u64, over_400us: u64) -> bool {
    let n = valid_samples;
    if n == 0 {
        return false;
    }
    let r = p99_rank(n);
    r < n.saturating_sub(over_400us)
}

/// Reader with the most deliveries above 400 µs (pooled histograms can hide one slow reader).
pub(crate) fn worst_reader_tail(readers: impl IntoIterator<Item = TailExact>) -> TailExact {
    readers
        .into_iter()
        .max_by_key(|t| (t.over_400us, t.valid_samples))
        .unwrap_or_default()
}

/// The reader whose own p99 (or maximum) is highest; a pooled distribution hides a single slow one.
pub(crate) fn worst_reader(readers: impl IntoIterator<Item = Pct>) -> Pct {
    readers
        .into_iter()
        .max_by(|a, b| a.tail_ms().total_cmp(&b.tail_ms()))
        .unwrap_or_default()
}

/// Independent maxima of reader tail percentiles; `None` when any reader lacks samples.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(crate) struct ReaderTails {
    pub max_p999_ms: Option<f64>,
    pub max_p9999_ms: Option<f64>,
    pub min_samples: u64,
}

fn max_reader_percentile(readers: &[Pct], q: f64, at: impl Fn(&Pct) -> Option<f64>) -> Option<f64> {
    let mut max = None::<f64>;
    for r in readers {
        rank(r.n, q)?;
        let v = at(r)?;
        max = Some(max.map_or(v, |m| m.max(v)));
    }
    max
}

/// After readers settle, take the worst p99.9 and p99.99 across readers separately (not
/// the p99-selected reader's tails). Requires every reader to support the quantile.
pub(crate) fn reader_tails(readers: impl IntoIterator<Item = Pct>) -> ReaderTails {
    let readers: Vec<Pct> = readers.into_iter().collect();
    if readers.is_empty() {
        return ReaderTails::default();
    }
    let min_samples = readers.iter().map(|r| r.n).min().unwrap_or(0);
    ReaderTails {
        max_p999_ms: max_reader_percentile(&readers, 0.999, |p| p.p999_ms),
        max_p9999_ms: max_reader_percentile(&readers, 0.9999, |p| p.p9999_ms),
        min_samples,
    }
}

// ---------------------------------------------------------------------------
// Ramp
// ---------------------------------------------------------------------------

/// Undelivered fanout frames at the end of the send window that count as material backlog.
pub(crate) fn material_drain_debt(drain_debt: u64, acked: u64, subscribers: usize) -> bool {
    let expected = acked.saturating_mul(subscribers.max(1) as u64);
    if drain_debt == 0 || expected == 0 {
        return false;
    }
    drain_debt > 100 && (drain_debt as f64) > expected as f64 * 0.005
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub(crate) struct LoadStep {
    #[serde(rename = "receiptAudit")]
    pub receipt_audit: crate::receipt_audit::ReceiptAudit,
    pub offered: String,
    pub offered_rate: f64,
    pub intended: u64,
    pub submitted: u64,
    pub published: u64,
    /// Same as `published` (broker `APPLIED` count); camelCase alias for reports.
    #[serde(rename = "acked")]
    pub acked: u64,
    pub refused: u64,
    pub unresolved: u64,
    pub observed: u64,
    /// Total subscriber deliveries (`observed`); camelCase alias for reports.
    #[serde(rename = "drained")]
    pub drained: u64,
    pub achieved_in: f64,
    #[serde(rename = "achievedIngressRate")]
    pub achieved_ingress_rate: f64,
    pub fanout_out: f64,
    #[serde(rename = "totalFanoutRate")]
    pub total_fanout_rate: f64,
    #[serde(rename = "actualDurationSecs")]
    pub actual_duration_secs: f64,
    #[serde(rename = "drainSecs")]
    pub drain_secs: f64,
    #[serde(rename = "drainDebt")]
    pub drain_debt: u64,
    /// Fixed-rate step achieved at least 95% of offered ingress and has no material drain debt.
    #[serde(rename = "steadyStateHealthy")]
    pub steady_state_healthy: bool,
    /// Intended arrival to delivery (submission to delivery when unthrottled), all readers.
    pub latency: Pct,
    pub worst_reader: Pct,
    /// Intended arrival to submission: how much of `latency` was spent waiting to send.
    pub send_lag: Pct,
    /// Intended schedule stamp to broker `APPLIED` reply (publisher ack path).
    #[serde(skip_serializing_if = "pct_unsampled")]
    pub scheduled_to_ack: Pct,
    /// Intended schedule stamp to subscriber delivery (e2e across readers).
    #[serde(skip_serializing_if = "pct_unsampled")]
    pub scheduled_to_reader: Pct,
    /// p99.9 of schedule-to-delivery on the slowest reader (by p99, see [`worst_reader`]).
    pub due_to_reader_p999_ms: Option<f64>,
    /// Worst reader p99.9 when every reader has at least 1,000 samples.
    pub max_reader_p999_ms: Option<f64>,
    /// Worst reader p99.99 when every reader has at least 10,000 samples.
    pub max_reader_p9999_ms: Option<f64>,
    /// Smallest per-reader sample count in the step.
    pub min_reader_samples: u64,
    /// Age of the oldest in-flight publisher while the window was saturated.
    #[serde(skip_serializing_if = "pct_unsampled")]
    pub window_oldest_age: Pct,
    pub window_blocked_ms: f64,
    pub drops: u64,
    pub broker_rejected: u64,
    pub errors: u64,
    pub cpu_pct: f64,
    pub rss_mb: f64,
    /// Runs of missing ids.
    pub gaps: u64,
    pub duplicates: u64,
    /// Out of order, unannounced or altered deliveries.
    pub mismatched: u64,
    /// Deliveries with a usable `_ts` stamp (all readers pooled).
    #[serde(rename = "validSamples")]
    pub valid_samples: u64,
    #[serde(rename = "over150us")]
    pub over_150us: u64,
    #[serde(rename = "p99Le150usExact")]
    pub p99_le_150us_exact: bool,
    #[serde(rename = "worstReaderValidSamples150us")]
    pub worst_reader_valid_samples_150us: u64,
    #[serde(rename = "worstReaderOver150us")]
    pub worst_reader_over_150us: u64,
    #[serde(rename = "worstReaderP99Le150usExact")]
    pub worst_reader_p99_le_150us_exact: bool,
    #[serde(rename = "captureFlagCached")]
    pub capture_flag_cached: bool,
    /// Pooled deliveries with latency strictly above 400 µs.
    #[serde(rename = "over400us")]
    pub over_400us: u64,
    /// Exact p99≤400 µs qualification from `validSamples` / `over400us`.
    #[serde(rename = "p99Le400usExact")]
    pub p99_le_400us_exact: bool,
    /// Slowest reader by counted >400 µs deliveries.
    #[serde(rename = "worstReaderValidSamples")]
    pub worst_reader_valid_samples: u64,
    #[serde(rename = "worstReaderOver400us")]
    pub worst_reader_over_400us: u64,
    #[serde(rename = "worstReaderP99Le400usExact")]
    pub worst_reader_p99_le_400us_exact: bool,
    /// Submit stamp to subscriber delivery on paced steps.
    #[serde(skip_serializing_if = "pct_unsampled")]
    pub submit_to_reader: Pct,
    /// Fixed-rate driver diagnostics.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paced_driver: Option<crate::pacer::PacedDriverReport>,
}

impl LoadStep {
    pub(crate) fn fill_comparable_fields(
        &mut self,
        subscribers: usize,
        drain_secs: f64,
        actual_duration_secs: f64,
    ) {
        self.acked = self.published;
        self.drained = self.observed;
        self.achieved_ingress_rate = self.achieved_in;
        self.total_fanout_rate = self.fanout_out;
        self.actual_duration_secs = actual_duration_secs;
        self.drain_secs = drain_secs;
        self.steady_state_healthy = if self.offered_rate > 0.0 {
            self.achieved_in >= 0.95 * self.offered_rate
                && !material_drain_debt(self.drain_debt, self.published, subscribers)
        } else {
            true
        };
    }

    fn lossless(&self) -> bool {
        self.drops == 0
            && self.errors == 0
            && self.unresolved == 0
            && self.duplicates == 0
            && self.mismatched == 0
    }

    /// Lossless at the offered rate with p99 under `limit_ms` at a healthy steady-state step.
    fn qualifies(&self, limit_ms: f64) -> bool {
        self.lossless()
            && self.latency.p99_ms.is_some_and(|p99| p99 < limit_ms)
            && self.steady_state_healthy
            && (self.offered_rate == 0.0 || self.achieved_in >= 0.95 * self.offered_rate)
    }
}

/// Headline numbers from the lossless peak step (distinct from the 1 ms / 5 ms operating points).
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RampPeakSummary {
    pub winning_step: String,
    pub achieved_ingress_rate: f64,
    pub acked: u64,
    pub total_fanout_rate: f64,
    pub drained: u64,
    pub actual_duration_secs: f64,
    pub drain_debt: u64,
    pub drain_secs: f64,
}

#[derive(Debug, Clone, serde::Serialize)]
pub(crate) struct RampConfigResult {
    pub mode: String,
    pub subscribers: usize,
    pub steps: Vec<LoadStep>,
    pub healthy_1ms: Option<f64>,
    pub healthy_5ms: Option<f64>,
    #[serde(rename = "winningStep")]
    pub winning_step: Option<String>,
    #[serde(rename = "peak")]
    pub peak: Option<RampPeakSummary>,
    pub knee: Option<String>,
    pub breaking_point: Option<String>,
    pub max_sustained_in: f64,
    pub max_fanout_out: f64,
    pub audit_failures: Vec<String>,
    pub peak_rss_mb: f64,
}

/// The fixed-rate step with the highest offered rate that qualifies at `limit_ms`.
fn operating_point(steps: &[LoadStep], limit_ms: f64) -> Option<&LoadStep> {
    steps
        .iter()
        .filter(|s| s.offered_rate > 0.0 && s.qualifies(limit_ms))
        .max_by(|a, b| a.offered_rate.total_cmp(&b.offered_rate))
}

fn peak_lossless_step(steps: &[LoadStep]) -> Option<&LoadStep> {
    steps
        .iter()
        .filter(|s| s.lossless())
        .max_by(|a, b| a.achieved_in.total_cmp(&b.achieved_in))
}

pub(crate) fn analyze_ramp(mode: &str, subs: usize, mut steps: Vec<LoadStep>) -> RampConfigResult {
    let mut audit_failures = Vec::new();
    for s in &mut steps {
        if s.offered_rate > 0.0 {
            if s.achieved_in < 0.95 * s.offered_rate {
                audit_failures.push(format!(
                    "step {}: achieved ingress {:.0}/s below 95% of offered {:.0}/s",
                    s.offered, s.achieved_in, s.offered_rate
                ));
            }
            if material_drain_debt(s.drain_debt, s.published, subs) {
                audit_failures.push(format!(
                    "step {}: material drain debt {} before steady-state latency",
                    s.offered, s.drain_debt
                ));
            }
        }
    }
    let peak_step = peak_lossless_step(&steps);
    let (winning_step, peak) = peak_step
        .map(|s| {
            (
                Some(s.offered.clone()),
                Some(RampPeakSummary {
                    winning_step: s.offered.clone(),
                    achieved_ingress_rate: s.achieved_ingress_rate,
                    acked: s.acked,
                    total_fanout_rate: s.total_fanout_rate,
                    drained: s.drained,
                    actual_duration_secs: s.actual_duration_secs,
                    drain_debt: s.drain_debt,
                    drain_secs: s.drain_secs,
                }),
            )
        })
        .unwrap_or((None, None));
    let mut knee = None;
    for w in steps.windows(2) {
        let (a, b) = (&w[0], &w[1]);
        let (Some(before), Some(after)) = (a.latency.p99_ms, b.latency.p99_ms) else {
            continue;
        };
        if after > (before * 2.0).max(1.0) {
            knee = Some(format!(
                "{} → {} msg/s offered: p99 {before:.3} → {after:.3} ms",
                a.offered, b.offered
            ));
            break;
        }
    }
    let breaking_point = steps
        .iter()
        .find(|s| {
            !s.lossless()
                || s.latency.tail_ms() > 50.0
                || (s.offered_rate > 0.0 && s.achieved_in < 0.9 * s.offered_rate)
        })
        .map(|s| {
            format!(
                "offered {} msg/s: achieved {:.0}/s in, p99 {}, drops {}, unresolved {}, broker CPU {:.0}%",
                s.offered, s.achieved_in, s.latency.p99(), s.drops, s.unresolved, s.cpu_pct
            )
        });
    let lossless = || steps.iter().filter(|s| s.lossless());
    RampConfigResult {
        mode: mode.into(),
        subscribers: subs,
        healthy_1ms: operating_point(&steps, 1.0).map(|s| s.achieved_in),
        healthy_5ms: operating_point(&steps, 5.0).map(|s| s.achieved_in),
        winning_step,
        peak,
        knee,
        breaking_point,
        max_sustained_in: lossless().map(|s| s.achieved_in).fold(0.0, f64::max),
        max_fanout_out: lossless().map(|s| s.fanout_out).fold(0.0, f64::max),
        steps,
        audit_failures,
        peak_rss_mb: 0.0,
    }
}

/// One suite case per ramp config. Rate, latency and volumes all describe the operating
/// point; without one the case fails and reports none.
pub(crate) fn analyze_ramp_case(r: &RampConfigResult) -> CaseResult {
    let id = format!("ramp.{}.{}sub", r.mode, r.subscribers);
    let mut c = CaseResult::new(&id, "E2E at the operating point");
    let point = if r.subscribers == 0 {
        peak_lossless_step(&r.steps)
    } else {
        operating_point(&r.steps, 5.0)
    };
    match point {
        Some(s) if r.subscribers == 0 => {
            c.latency_metric = "raw publish, no reader latency".into();
            c.published = s.published;
            c.ingress_per_sec = s.achieved_in;
            c.broker_cpu_pct = s.cpu_pct;
            c.check(
                s.published > 0 && s.observed == 0,
                "raw publish volume mismatch",
            );
        }
        Some(s) => {
            c.latency = s.latency;
            c.latency_metric = format!("intended arrival to delivery at {} msg/s", s.offered);
            c.published = s.published;
            c.delivered = s.observed;
            c.ingress_per_sec = s.achieved_in;
            c.egress_per_sec = s.fanout_out;
            c.broker_cpu_pct = s.cpu_pct;
        }
        None => {
            c.latency_metric = "no qualifying step".into();
            c.failures.push(
                "no fixed-rate step qualified (lossless, at least 95% of the offered rate, p99 under 5 ms)"
                    .into(),
            );
        }
    }
    for s in &r.steps {
        c.drops += s.drops;
        c.gaps += s.gaps;
        c.duplicates += s.duplicates;
        c.errors += s.errors;
        c.check(
            s.broker_rejected == 0,
            format!(
                "step {}: broker rejected {} frames",
                s.offered, s.broker_rejected
            ),
        );
    }
    c.peak_rss_mb = r.peak_rss_mb;
    for f in &r.audit_failures {
        c.failures.push(f.clone());
    }
    c.summary = format!(
        "healthy ceiling p99<1 ms {} / p99<5 ms {}; peak lossless ingress {:.0} msg/s (any latency); knee {}; breaking point {}",
        fmt_rate(r.healthy_1ms),
        fmt_rate(r.healthy_5ms),
        r.max_sustained_in,
        r.knee.as_deref().unwrap_or("not reached"),
        r.breaking_point.as_deref().unwrap_or("not reached"),
    );
    c.details = serde_json::json!({
        "operatingPoint": point,
        "healthy1ms": r.healthy_1ms,
        "healthy5ms": r.healthy_5ms,
        "winningStep": r.winning_step,
        "peak": r.peak,
        "maxSustainedIn": r.max_sustained_in,
        "maxFanoutOut": r.max_fanout_out,
        "knee": r.knee,
        "breakingPoint": r.breaking_point,
        "steps": r.steps,
    });
    c
}

fn fmt_rate(v: Option<f64>) -> String {
    v.map(|x| format!("{x:.0} msg/s"))
        .unwrap_or_else(|| "none".into())
}

/// A latency in a table column that names its unit.
pub(crate) fn cell(ms: Option<f64>, n: u64) -> String {
    match ms {
        _ if n == 0 => "—".into(),
        Some(ms) => format!("{ms:.3}"),
        None => insufficient(n),
    }
}

pub(crate) fn ramp_markdown(label: &str, configs: &[RampConfigResult]) -> String {
    let mut md = String::new();
    for c in configs {
        md.push_str(&format!(
            "\n#### Ramp — `{label}` — {} mode, {} subscriber(s)\n\n",
            c.mode, c.subscribers
        ));
        md.push_str("| Offered (msg/s) | Achieved in (msg/s) | Fanout out (msg/s) | Duration (s) | Drain debt | Drain (s) | Steady | p50 (ms) | p99 (ms) | p99.9 (ms) | max (ms) | Worst reader p99 (ms) | Send lag p99 (ms) | Intended | Submitted | Acked | Refused | Unresolved | Drops | Broker CPU | Broker RSS (MB) |\n");
        md.push_str("|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n");
        for s in &c.steps {
            let steady = if s.offered_rate == 0.0 {
                "—"
            } else if s.steady_state_healthy {
                "ok"
            } else {
                "**no**"
            };
            md.push_str(&format!(
                "| {} | {:.0} | {:.0} | {:.2} | {} | {:.2} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {:.0}% | {:.0} |\n",
                s.offered,
                s.achieved_in,
                s.fanout_out,
                s.actual_duration_secs,
                s.drain_debt,
                s.drain_secs,
                steady,
                cell(s.latency.p50_ms, s.latency.n),
                cell(s.latency.p99_ms, s.latency.n),
                cell(s.latency.p999_ms, s.latency.n),
                cell(Some(s.latency.max_ms), s.latency.n),
                cell(s.worst_reader.p99_ms, s.worst_reader.n),
                cell(s.send_lag.p99_ms, s.send_lag.n),
                s.intended,
                s.submitted,
                s.published,
                s.refused,
                s.unresolved,
                s.drops,
                s.cpu_pct,
                s.rss_mb
            ));
        }
        md.push_str(&format!(
            "\n- Healthy SLA ceiling (lossless, p99 < 1 ms): **{}**; (p99 < 5 ms): **{}**\n- Lossless peak step: **{}**; knee: {}\n- Breaking point: {}\n- Max lossless ingress {:.0} msg/s; max fanout egress {:.0} msg/s\n",
            fmt_rate(c.healthy_1ms),
            fmt_rate(c.healthy_5ms),
            c.winning_step.as_deref().unwrap_or("none"),
            c.knee.as_deref().unwrap_or("not reached"),
            c.breaking_point
                .as_deref()
                .unwrap_or("not reached (unthrottled step stayed healthy)"),
            c.max_sustained_in,
            c.max_fanout_out
        ));
        if let Some(p) = &c.peak {
            md.push_str(&format!(
                "- Peak comparability: ingress {:.0}/s ({} acked), fanout {:.0}/s ({} drained), duration {:.2}s, drain debt {}, drain {:.2}s\n",
                p.achieved_ingress_rate,
                p.acked,
                p.total_fanout_rate,
                p.drained,
                p.actual_duration_secs,
                p.drain_debt,
                p.drain_secs
            ));
        }
    }
    md
}

// ---------------------------------------------------------------------------
// Baseline comparison
// ---------------------------------------------------------------------------

/// How much worse than the baseline counts as a regression.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Tolerance {
    pub pct: f64,
    /// Latency increases below this are noise whatever their ratio.
    pub floor_ms: f64,
}

#[derive(Debug, Default)]
pub(crate) struct Comparison {
    pub markdown: String,
    /// Case ids whose p99 or ingress is worse than the baseline allows.
    pub regressions: Vec<String>,
    /// Cases that measured latency in one run but not comparably in the other.
    pub unusable: Vec<String>,
}

impl Comparison {
    pub fn passed(&self) -> bool {
        self.regressions.is_empty() && self.unusable.is_empty()
    }
}

struct Measured {
    latency: Pct,
    ingress: f64,
    passed: bool,
}

fn measured(case: &Value) -> Result<Measured, String> {
    let latency = case.get("latency").ok_or("has no `latency`")?;
    let latency: Pct =
        serde_json::from_value(latency.clone()).map_err(|e| format!("`latency`: {e}"))?;
    Ok(Measured {
        latency: latency.supported(),
        ingress: case
            .get("ingressPerSec")
            .and_then(Value::as_f64)
            .ok_or("has no `ingressPerSec`")?,
        passed: case.get("passed").and_then(Value::as_bool).unwrap_or(true),
    })
}

fn cases(report: &Value) -> Result<Vec<(&str, &Value)>, String> {
    report
        .get("cases")
        .and_then(Value::as_array)
        .ok_or("has no `cases`")?
        .iter()
        .map(|c| {
            let id = c.get("id").and_then(Value::as_str);
            Ok((id.ok_or("has a case without an `id`")?, c))
        })
        .collect()
}

/// Compare the cases of `current` with the same cases of `baseline`.
pub(crate) fn compare(
    baseline: &Value,
    current: &Value,
    tolerance: Tolerance,
) -> Result<Comparison, String> {
    let base: HashMap<&str, &Value> = cases(baseline)
        .map_err(|e| format!("baseline {e}"))?
        .into_iter()
        .collect();
    let mut current_cases = cases(current).map_err(|e| format!("this run {e}"))?;
    current_cases.sort_by_key(|(id, _)| *id);
    let mut out = Comparison::default();
    let mut md = String::from(
        "| Case | Baseline p99 (ms) | Current p99 (ms) | Δ p99 | Baseline ingress (/s) | Current ingress (/s) | Δ ingress | Result |\n|---|---:|---:|---:|---:|---:|---:|---|\n",
    );
    for (id, case) in &current_cases {
        let now = measured(case).map_err(|e| format!("this run: `{id}` {e}"))?;
        let Some(was) = base.get(id) else {
            md.push_str(&format!(
                "| `{id}` | — | {} | — | — | {:.0} | — | new |\n",
                cell(now.latency.p99_ms, now.latency.n),
                now.ingress
            ));
            continue;
        };
        let was = measured(was).map_err(|e| format!("baseline: `{id}` {e}"))?;
        if (now.latency.n == 0) != (was.latency.n == 0) {
            let which = if now.latency.n == 0 {
                "this run"
            } else {
                "the baseline"
            };
            out.unusable
                .push(format!("`{id}`: {which} has no latency samples"));
            md.push_str(&format!(
                "| `{id}` | {} | {} | — | {:.0} | {:.0} | — | **NOT COMPARABLE** |\n",
                cell(was.latency.p99_ms, was.latency.n),
                cell(now.latency.p99_ms, now.latency.n),
                was.ingress,
                now.ingress
            ));
            continue;
        }
        // Samples too small for a p99 on either side are judged by their maximum.
        let (what, was_ms, now_ms) = match (was.latency.p99_ms, now.latency.p99_ms) {
            (Some(was), Some(now)) => ("p99", was, now),
            _ => ("max", was.latency.max_ms, now.latency.max_ms),
        };
        let shown = |ms: f64, n: u64| match what {
            "max" if n > 0 => format!("max {ms:.3} of {n}"),
            _ => cell(Some(ms), n),
        };
        let slower = now_ms - was_ms;
        let allowed = (was_ms * tolerance.pct / 100.0).max(tolerance.floor_ms);
        let mut why = Vec::new();
        if slower > allowed {
            why.push(what);
        }
        if now.ingress < was.ingress * (1.0 - tolerance.pct / 100.0) {
            why.push("ingress");
        }
        if was.passed && !now.passed {
            why.push("case now fails");
        }
        let verdict = if why.is_empty() {
            "ok".to_string()
        } else {
            out.regressions.push(format!("`{id}` ({})", why.join(", ")));
            format!("**REGRESSION** ({})", why.join(", "))
        };
        md.push_str(&format!(
            "| `{id}` | {} | {} | {slower:+.3} ms ({}) | {:.0} | {:.0} | {} | {verdict} |\n",
            shown(was_ms, was.latency.n),
            shown(now_ms, now.latency.n),
            relative(was_ms, now_ms),
            was.ingress,
            now.ingress,
            relative(was.ingress, now.ingress),
        ));
    }
    let label = |v: &Value, or: &str| {
        let l = v.get("label").and_then(Value::as_str);
        l.unwrap_or(or).to_string()
    };
    md.push_str(&format!(
        "\n_{} → {}: {} cases, {} regressed, {} not comparable. Tolerance {:.0}% (latency floor {} ms)._\n",
        label(baseline, "baseline"),
        label(current, "current"),
        current_cases.len(),
        out.regressions.len(),
        out.unusable.len(),
        tolerance.pct,
        tolerance.floor_ms,
    ));
    let schema = |v: &Value| v.get("schema").and_then(Value::as_str).map(str::to_string);
    if schema(baseline) != schema(current) {
        let note = if latency_starts_at_send(schema(baseline).as_deref()) {
            " Since v3, fixed-rate latency starts at the intended arrival instead of the send, so this run's numbers include send delay the baseline left out."
        } else {
            ""
        };
        md.push_str(&format!(
            "\n_The baseline's schema is {}, this run's is {}.{note}_\n",
            schema(baseline).unwrap_or_else(|| "unknown".into()),
            schema(current).unwrap_or_else(|| "unknown".into()),
        ));
    }
    out.markdown = md;
    Ok(out)
}

fn relative(was: f64, now: f64) -> String {
    if was > 0.0 {
        format!("{:+.1}%", (now - was) / was * 100.0)
    } else {
        "—".into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const TOLERANCE: Tolerance = Tolerance {
        pct: 25.0,
        floor_ms: 0.05,
    };

    /// A report built the way a run builds one, from serialized case records.
    fn report(label: &str, p99_ms: f64, ingress: f64) -> Value {
        let mut c = CaseResult::new("fanout.durable.10sub", "E2E");
        c.latency = Pct {
            n: 1_000,
            p50_ms: Some(0.2),
            p90_ms: Some(0.4),
            p99_ms: Some(p99_ms),
            p999_ms: Some(p99_ms * 2.0),
            p9999_ms: Some(p99_ms * 2.5),
            max_ms: p99_ms * 3.0,
        };
        c.ingress_per_sec = ingress;
        c.passed = true;
        json!({"schema": SCHEMA, "label": label, "cases": [c]})
    }

    #[test]
    fn an_injected_regression_in_a_real_record_fails_the_comparison() {
        let base = report("base", 1.0, 20_000.0);
        let same = compare(&base, &report("same", 1.1, 19_500.0), TOLERANCE).unwrap();
        assert!(same.passed(), "{}", same.markdown);

        let slower = compare(&base, &report("slow", 1.6, 20_000.0), TOLERANCE).unwrap();
        assert!(!slower.passed());
        assert_eq!(slower.regressions, ["`fanout.durable.10sub` (p99)"]);
        assert!(slower.markdown.contains("+0.600 ms (+60.0%)"));
        assert!(slower.markdown.contains("**REGRESSION** (p99)"));

        let fewer = compare(&base, &report("fewer", 1.0, 10_000.0), TOLERANCE).unwrap();
        assert_eq!(fewer.regressions, ["`fanout.durable.10sub` (ingress)"]);
    }

    #[test]
    fn sub_floor_noise_on_a_fast_case_is_not_a_regression() {
        let c = compare(
            &report("base", 0.05, 1.0),
            &report("now", 0.09, 1.0),
            TOLERANCE,
        );
        assert!(c.unwrap().passed());
    }

    #[test]
    fn baseline_timing_follows_report_version() {
        assert!(latency_starts_at_send(Some("volts-stress-bench/v1")));
        assert!(latency_starts_at_send(Some("legacy-bench/v2")));
        assert!(!latency_starts_at_send(Some("legacy-bench/v3")));
        assert!(!latency_starts_at_send(Some(SCHEMA)));
    }

    #[test]
    fn historical_camel_case_reports_still_compare() {
        let base = json!({"label": "old", "cases": [{
            "id": "fanout.durable.10sub",
            "ingressPerSec": 20_000.0,
            "latency": {"n": 900, "p50Ms": 0.1, "p90Ms": 0.2, "p99Ms": 1.0, "p999Ms": 2.0, "maxMs": 3.0},
        }]});
        let c = compare(&base, &report("new", 2.0, 20_000.0), TOLERANCE).unwrap();
        assert_eq!(c.regressions.len(), 1);
        assert!(c.markdown.contains("schema is unknown"));
        assert!(c.markdown.contains("Since v3"));
    }

    #[test]
    fn samples_too_small_for_a_p99_are_compared_by_their_maximum() {
        let few = |max_ms: f64| {
            let mut c = CaseResult::new("wal.recovery.10k", "recovery");
            c.latency = Pct::of(3, max_ms, |_| max_ms);
            json!({"schema": SCHEMA, "cases": [c]})
        };
        let c = compare(&few(100.0), &few(180.0), TOLERANCE).unwrap();
        assert_eq!(c.regressions, ["`wal.recovery.10k` (max)"]);
        assert!(c.markdown.contains("max 180.000 of 3"), "{}", c.markdown);
        assert!(compare(&few(100.0), &few(110.0), TOLERANCE)
            .unwrap()
            .passed());

        // A version 3 report gave the maximum of three samples as their p99.
        let mut old = few(100.0);
        old["schema"] = json!("volts-stress-bench/v3");
        old["cases"][0]["latency"]["p99_ms"] = json!(100.0);
        let c = compare(&old, &few(110.0), TOLERANCE).unwrap();
        assert!(c.markdown.contains("max 100.000 of 3"), "{}", c.markdown);
        assert!(!c.markdown.contains("Since v3"));
    }

    #[test]
    fn a_percentile_needs_a_sample_beyond_it() {
        for (q, least) in [
            (0.5, 3),
            (0.9, 10),
            (0.99, 100),
            (0.999, 1_000),
            (0.9999, 10_000),
        ] {
            assert_eq!(rank(least - 1, q), None, "p{q} of {}", least - 1);
            let rank = rank(least, q).unwrap();
            assert!(rank + 1 < least, "p{q} of {least} is the maximum");
        }
        assert_eq!(rank(0, 0.5), None);

        let few = percentiles(&mut [1_000_000, 2_000_000, 3_000_000], 0);
        assert_eq!(few.p50(), "2.000 ms");
        assert_eq!(few.p99(), "insufficient samples (n=3)");
        assert_eq!(few.p999(), "insufficient samples (n=3)");
        assert_eq!(few.max_ms, 3.0);
        let json = serde_json::to_value(few).unwrap();
        assert!(json["p99_ms"].is_null() && json["p50_ms"] == 2.0);
    }

    #[test]
    fn missing_values_are_errors_not_blanks() {
        let good = report("now", 1.0, 1.0);
        let mut no_p99 = report("base", 1.0, 1.0);
        no_p99["cases"][0]["latency"]
            .as_object_mut()
            .unwrap()
            .remove("p99_ms");
        let err = compare(&no_p99, &good, TOLERANCE).unwrap_err();
        assert!(
            err.contains("fanout.durable.10sub") && err.contains("p99_ms"),
            "{err}"
        );
        assert!(compare(&json!({}), &good, TOLERANCE).is_err());

        let mut unmeasured = report("base", 0.0, 1.0);
        unmeasured["cases"][0]["latency"]["n"] = json!(0);
        let c = compare(&unmeasured, &good, TOLERANCE).unwrap();
        assert!(!c.passed() && c.regressions.is_empty());
        assert!(c.markdown.contains("NOT COMPARABLE"));
    }

    fn step(offered: f64, achieved: f64, p99_ms: f64) -> LoadStep {
        let mut s = LoadStep {
            offered: if offered > 0.0 {
                offered.to_string()
            } else {
                "max".into()
            },
            offered_rate: offered,
            published: achieved as u64,
            observed: achieved as u64,
            achieved_in: achieved,
            fanout_out: achieved,
            latency: Pct {
                n: 100,
                p99_ms: Some(p99_ms),
                ..Default::default()
            },
            ..Default::default()
        };
        s.fill_comparable_fields(1, 0.0, 1.0);
        s
    }

    #[test]
    fn a_ramp_case_reports_rate_and_latency_from_the_same_step() {
        let steps = vec![
            step(1_000.0, 1_000.0, 0.4),
            step(10_000.0, 10_000.0, 3.0),
            step(50_000.0, 50_000.0, 80.0),
            step(0.0, 90_000.0, 200.0),
        ];
        let r = analyze_ramp("volatile", 1, steps);
        assert_eq!(
            (r.healthy_1ms, r.healthy_5ms),
            (Some(1_000.0), Some(10_000.0))
        );
        let c = analyze_ramp_case(&r);
        assert!(c.failures.is_empty());
        assert_eq!((c.ingress_per_sec, c.latency.p99_ms), (10_000.0, Some(3.0)));
        assert_eq!(c.published, 10_000);
        assert_eq!(c.details["maxSustainedIn"], 90_000.0);
    }

    #[test]
    fn a_ramp_without_a_qualifying_step_fails_and_reports_no_latency() {
        let mut lossy = step(1_000.0, 1_000.0, 0.4);
        lossy.unresolved = 1;
        let steps = vec![lossy, step(10_000.0, 4_000.0, 1.0), step(0.0, 9_000.0, 7.0)];
        let c = analyze_ramp_case(&analyze_ramp("durable", 10, steps));
        assert_eq!(c.latency_metric, "no qualifying step");
        assert_eq!((c.latency.n, c.ingress_per_sec), (0, 0.0));
        assert!(!c.failures.is_empty());
    }

    #[test]
    fn a_step_that_lost_repeated_or_altered_a_message_does_not_qualify() {
        let good = step(1_000.0, 1_000.0, 0.4);
        assert!(good.qualifies(1.0));
        for spoil in [
            |s: &mut LoadStep| s.drops = 1,
            |s: &mut LoadStep| s.duplicates = 1,
            |s: &mut LoadStep| s.mismatched = 1,
            |s: &mut LoadStep| s.latency.p99_ms = None,
        ] {
            let mut bad = good.clone();
            spoil(&mut bad);
            assert!(!bad.qualifies(1.0), "{bad:?}");
        }
    }

    #[test]
    fn the_worst_reader_is_not_averaged_away() {
        let slow = percentiles(&mut [5_000_000; 100], 5_000_000);
        let fast = percentiles(&mut [100_000; 100], 100_000);
        assert_eq!(worst_reader([fast, slow, fast]).p99_ms, Some(5.0));
    }

    #[test]
    fn material_drain_debt_flags_backlog_not_noise() {
        assert!(!material_drain_debt(50, 10_000, 1));
        assert!(!material_drain_debt(0, 10_000, 10));
        assert!(material_drain_debt(600, 10_000, 10));
    }

    #[test]
    fn winning_step_and_peak_track_lossless_max_not_operating_point() {
        let steps = vec![
            step(1_000.0, 1_000.0, 0.4),
            step(10_000.0, 10_000.0, 3.0),
            step(0.0, 90_000.0, 200.0),
        ];
        let r = analyze_ramp("volatile", 1, steps);
        assert_eq!(r.winning_step.as_deref(), Some("max"));
        assert_eq!(r.healthy_5ms, Some(10_000.0));
        let peak = r.peak.as_ref().unwrap();
        assert_eq!(peak.acked, 90_000);
        assert_eq!(peak.achieved_ingress_rate, 90_000.0);
        let json = serde_json::to_value(&r).unwrap();
        assert_eq!(json["winningStep"], "max");
        assert_eq!(json["peak"]["drainDebt"], 0);
        assert!(json["steps"][1]["steadyStateHealthy"].as_bool().unwrap());
        assert_eq!(json["steps"][1]["achievedIngressRate"], 10_000.0);
        assert_eq!(json["steps"][1]["acked"], 10_000);
    }

    #[test]
    fn drain_debt_accounting_marks_unsteady_fixed_rate_steps() {
        let mut bad = step(10_000.0, 9_000.0, 2.0);
        bad.drain_debt = 5_000;
        bad.fill_comparable_fields(10, 0.5, 3.0);
        assert!(!bad.steady_state_healthy);
        assert!(!bad.qualifies(5.0));
        let r = analyze_ramp("volatile", 10, vec![bad]);
        assert!(r.audit_failures.iter().any(|f| f.contains("drain debt")));
    }

    #[test]
    fn exact_150us_boundary_and_merge() {
        let mut a = TailExact::default();
        a.record_sample(150_000);
        assert_eq!(a.over_150us, 0);
        a.record_sample(150_001);
        let mut b = TailExact::default();
        b.record_sample(400_001);
        a.merge(b);
        assert_eq!((a.valid_samples, a.over_150us, a.over_400us), (3, 2, 1));
        assert!(!p99_le_150us_exact(0, 0));
        assert!(p99_le_150us_exact(2_000_000, 20_000));
        assert!(!p99_le_150us_exact(2_000_000, 20_001));
    }

    #[test]
    fn exact_400us_tail_counts_and_p99_gate() {
        use crate::latency::{TailExact, TAIL_THRESHOLD_NS};

        let mut t = TailExact::default();
        t.record_sample(TAIL_THRESHOLD_NS - 1);
        assert_eq!(t.over_400us, 0);
        t.record_sample(TAIL_THRESHOLD_NS);
        assert_eq!(t.over_400us, 0);
        t.record_sample(TAIL_THRESHOLD_NS + 1);
        assert_eq!(t.over_400us, 1);

        let n = 600_000u64;
        assert_eq!(p99_rank(n), 593_999);
        assert!(p99_le_400us_exact(n, 6_000));
        assert!(!p99_le_400us_exact(n, 6_001));
        assert!(!p99_le_400us_exact(0, 0));

        let fast = TailExact {
            over_150us: 0,
            valid_samples: n,
            over_400us: 0,
        };
        let slow = TailExact {
            over_150us: 9_000,
            valid_samples: n,
            over_400us: 9_000,
        };
        assert_eq!(worst_reader_tail([fast, slow, fast]).over_400us, 9_000);
        assert!(p99_le_400us_exact(fast.valid_samples, fast.over_400us));
        assert!(!p99_le_400us_exact(slow.valid_samples, slow.over_400us));
    }

    #[test]
    fn reader_tails_rank_each_percentile_and_require_every_reader() {
        use crate::latency::{latency_pct, LatencyAcc};

        const N: u64 = 10_000;
        let fast_ns = 100_000u64;
        let mk = |fast_count: u64, tail_ns: u64, tail_count: u64| -> Pct {
            assert_eq!(fast_count + tail_count, N);
            let mut acc = LatencyAcc::default();
            for _ in 0..fast_count {
                acc.record_exact(fast_ns);
            }
            for _ in 0..tail_count {
                acc.record_exact(tail_ns);
            }
            latency_pct(&acc)
        };
        // Slowest p99, p99.9 and p99.99 on different readers (histogram bucket lower bounds).
        let r0 = mk(9_899, 2_048_000, 101);
        let r1 = mk(9_989, 8_192_000, 11);
        let r2 = mk(9_998, 16_384_000, 2);
        assert!((r0.p99_ms.unwrap() - 2.048).abs() < 0.001);
        assert!((r1.p999_ms.unwrap() - 8.192).abs() < 0.001);
        assert!((r2.p9999_ms.unwrap() - 16.384).abs() < 0.001);
        assert_eq!(worst_reader([r0, r1, r2]).p99_ms, r0.p99_ms);
        let tails = reader_tails([r0, r1, r2]);
        assert_eq!(tails.min_samples, N);
        assert_eq!(tails.max_p999_ms, Some(8.192), "{tails:?}");
        assert_eq!(tails.max_p9999_ms, Some(16.384), "{tails:?}");
        assert!(
            worst_reader([r0, r1, r2]).p999_ms.unwrap() < tails.max_p999_ms.unwrap(),
            "p99-selected reader must not hide a worse p99.9"
        );

        let mut few = LatencyAcc::default();
        for _ in 0..999 {
            few.record_exact(fast_ns);
        }
        let tails_short = reader_tails([mk(9_899, 2_048_000, 101), latency_pct(&few)]);
        assert_eq!(tails_short.max_p999_ms, None);
        assert_eq!(tails_short.max_p9999_ms, None);

        assert_eq!(reader_tails([]), ReaderTails::default());

        let legacy: Pct = serde_json::from_value(json!({
            "n": 50_000,
            "p50_ms": 0.1,
            "p90_ms": 0.2,
            "p99_ms": 1.0,
            "p999_ms": 2.0,
            "max_ms": 3.0,
        }))
        .unwrap();
        assert_eq!(legacy.p9999_ms, None);
    }
}
