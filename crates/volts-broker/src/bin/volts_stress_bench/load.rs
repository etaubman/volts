//! Announced loads: the subscribers get the manifests, the publishers run, and every
//! subscriber's ledger is settled against what was submitted.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::latency::{latency_pct, LatencyAcc, TailExact};
use crate::manifest::{BodyFn, Ledger, Manifest, Plan, Verdict};
use crate::publisher::{arrivals, now_ns, run_publishers, PubCfg, PubResult};
use crate::publisher_credit::PublisherCredit;
use crate::scoreboard::{reader_tails, worst_reader, worst_reader_tail, Pct, ReaderTails};
use crate::{cpu_pct, proc_sample};

/// Delivery that makes no progress for this long has ended.
const STALLED: Duration = Duration::from_millis(1_500);
/// How long a complete subscriber keeps listening for messages it must not get.
const LINGER: Duration = Duration::from_millis(100);
/// Messages per connection that estimate how many an unthrottled load should announce.
const PROBE_MESSAGES: u64 = 2_048;

#[derive(Default)]
struct Account {
    ledger: Option<Ledger>,
    lat: LatencyAcc,
    submit_lat: LatencyAcc,
    last_rx: Option<Instant>,
    /// Frames that arrived while no load was announced; charged to the next one.
    strays: u64,
}

/// One subscriber's deliveries.
#[derive(Default)]
pub(crate) struct LatSink {
    account: Mutex<Account>,
    pub bytes: AtomicU64,
}

impl LatSink {
    fn announce(&self, topic: &str, plan: &Plan) {
        let mut a = self.account.lock().expect("sink");
        a.ledger = Some(Ledger::new(topic, &plan.manifests));
    }

    pub fn record(&self, text: &str) {
        let now = now_ns();
        self.bytes.fetch_add(text.len() as u64, Ordering::Relaxed);
        if !text.starts_with("{\"op\":\"UPSERT\"") && !text.contains("\"op\":\"UPSERT\"") {
            return;
        }
        let mut a = self.account.lock().expect("sink");
        let Some(ledger) = a.ledger.as_mut() else {
            a.strays += 1;
            return;
        };
        let Some(doc) = ledger.observe_upsert(text) else {
            return;
        };
        if let Some(ts) = doc.stamp {
            let d = now.saturating_sub(ts);
            a.lat.record(d);
        }
        if let Some(ts) = crate::find_u64(text, "\"_submit_ts\":") {
            a.submit_lat.record(now.saturating_sub(ts));
        }
        a.last_rx = Some(Instant::now());
    }

    fn received(&self) -> u64 {
        let a = self.account.lock().expect("sink");
        a.ledger.as_ref().map_or(0, Ledger::received)
    }
}

/// Wait until every sink has `expected` messages, or delivery stalls.
async fn wait_for_delivery(sinks: &[Arc<LatSink>], expected: u64, max_wait: Duration) {
    let start = Instant::now();
    let mut last_total = 0u64;
    let mut stable_since = Instant::now();
    while start.elapsed() < max_wait {
        let received: Vec<u64> = sinks.iter().map(|s| s.received()).collect();
        if received.iter().all(|n| *n >= expected) {
            return;
        }
        let total = received.iter().sum();
        if total != last_total {
            last_total = total;
            stable_since = Instant::now();
        } else if stable_since.elapsed() > STALLED {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[derive(Clone)]
pub(crate) struct LoadCfg {
    pub topic: String,
    pub publishers: usize,
    /// Per publisher; `None` is unthrottled.
    pub rate: Option<f64>,
    pub secs: f64,
    pub window: u64,
    pub track_ack: bool,
    pub send_batch_frames: usize,
    pub send_batch_bytes: usize,
    pub send_batch_age: Duration,
}

impl LoadCfg {
    pub fn with_publisher_credit(mut self, credit: PublisherCredit, offered_rate: f64) -> Self {
        self.window = credit.window_for_offered_rate(offered_rate);
        self.send_batch_frames = credit.send_batch_frames;
        self.send_batch_bytes = credit.send_batch_bytes;
        self.send_batch_age = credit.send_batch_age;
        self
    }
}

#[derive(Debug, Default, Clone)]
pub(crate) struct Loaded {
    pub res: PubResult,
    /// All subscribers together.
    pub verdict: Verdict,
    pub e2e: Pct,
    pub worst_reader: Pct,
    pub tail: TailExact,
    pub worst_reader_tail: TailExact,
    pub worst_reader_tail_150: TailExact,
    pub reader_tails: ReaderTails,
    /// From the last reply to the last delivery.
    pub drain_secs: f64,
    /// Fanout deliveries still missing when publishing/acking finished (`subs * acked - received`).
    pub drain_debt: u64,
    /// Wall time until the last publisher ack for this load.
    pub actual_duration_secs: f64,
    pub cpu: f64,
    /// Submit stamp to subscriber delivery, pooled across readers.
    pub submit_to_reader: Pct,
    /// Fixed-rate driver diagnostics for this load.
    pub paced_driver: Option<crate::pacer::PacedDriverReport>,
}

/// Run `cfg` for about `cfg.secs` into `sinks`, all subscribed to `cfg.topic`. The length of
/// an unthrottled load has to be announced as well, so a short load measures the rate first;
/// it counts toward the verdict only.
pub(crate) async fn run_load(
    url: &str,
    pid: u32,
    sinks: &[Arc<LatSink>],
    cfg: &LoadCfg,
    body: impl Fn(usize, Manifest) -> BodyFn,
) -> Loaded {
    let mut probe = Loaded::default();
    let count = match cfg.rate {
        Some(rate) => arrivals(rate, Duration::from_secs_f64(cfg.secs)),
        None => {
            let plan = Plan::new(&cfg.topic, cfg.publishers, PROBE_MESSAGES, &body);
            probe = run_plan(url, pid, sinks, cfg, &plan).await;
            let rate = probe.res.acked as f64 / probe.res.ack_secs.max(1e-3);
            // Equal-work comparisons keep the same audited probe and only
            // override the final unpaced ramp count. Paced steps retain every
            // deadline from the original schedule.
            match std::env::var("VOLTS_BENCH_FIXED_PER_PUBLISHER") {
                Ok(n) if cfg.topic == "bench.ramp" => {
                    let count = n.parse::<u64>().expect("invalid count");
                    assert!((PROBE_MESSAGES..=10_000_000).contains(&count));
                    eprintln!("[fixed] {count} messages per publisher");
                    count
                }
                _ => ((rate * cfg.secs / cfg.publishers as f64) as u64).max(PROBE_MESSAGES),
            }
        }
    };
    let plan = Plan::new(&cfg.topic, cfg.publishers, count, &body);
    let mut out = run_plan(url, pid, sinks, cfg, &plan).await;
    out.res.errors += probe.res.errors;
    out.res.receipts.probe_errors = probe.res.errors;
    let (required, received) = (out.verdict.expected, out.verdict.received);
    out.verdict.absorb(probe.verdict);
    (out.verdict.expected, out.verdict.received) = (required, received);
    out
}

async fn publish(url: &str, cfg: &LoadCfg, plan: &Plan) -> PubResult {
    run_publishers(url, plan.manifests.len(), |p| PubCfg {
        topic: cfg.topic.clone(),
        rate: cfg.rate,
        duration: Duration::from_secs_f64(cfg.secs),
        total: cfg.rate.is_none().then_some(plan.manifests[p].count),
        window: cfg.window,
        body: plan.body(p),
        track_ack: cfg.track_ack,
        send_batch_frames: cfg.send_batch_frames,
        send_batch_bytes: cfg.send_batch_bytes,
        send_batch_age: cfg.send_batch_age,
    })
    .await
}

/// Publish `plan` unthrottled, for a topic that is read back later.
pub(crate) async fn publish_all(url: &str, plan: &Plan) -> PubResult {
    let cfg = LoadCfg {
        topic: plan.manifests[0].topic.clone(),
        publishers: plan.manifests.len(),
        rate: None,
        secs: 0.0,
        window: 4_096,
        track_ack: false,
        send_batch_frames: 0,
        send_batch_bytes: 0,
        send_batch_age: Duration::ZERO,
    };
    publish(url, &cfg, plan).await
}

/// Publish `plan` (which must fit `cfg`) and settle every sink against it.
pub(crate) async fn run_plan(
    url: &str,
    pid: u32,
    sinks: &[Arc<LatSink>],
    cfg: &LoadCfg,
    plan: &Plan,
) -> Loaded {
    for s in sinks {
        s.announce(&cfg.topic, plan);
    }
    let p0 = proc_sample(pid);
    let res = publish(url, cfg, plan).await;
    let replied = Instant::now();
    let expected_fanout = res.acked as u64 * sinks.len() as u64;
    let received_at_ack: u64 = sinks.iter().map(|s| s.received()).sum();
    let drain_debt = expected_fanout.saturating_sub(received_at_ack);
    wait_for_delivery(sinks, res.acked, Duration::from_secs(30)).await;
    let p1 = proc_sample(pid);
    tokio::time::sleep(LINGER).await;

    let expected = plan.expect(&res.submitted, |_, _| true);
    let mut out = Loaded {
        cpu: cpu_pct(p0, p1),
        ..Default::default()
    };
    let (mut lat, mut submit_lat, mut last_rx, mut readers, mut reader_tails_raw) = (
        LatencyAcc::default(),
        LatencyAcc::default(),
        None,
        Vec::new(),
        Vec::new(),
    );
    for s in sinks {
        let mut a = std::mem::take(&mut *s.account.lock().expect("sink"));
        if let Some(ledger) = &a.ledger {
            let mut v = ledger.settle(&expected);
            v.unexpected += a.strays;
            out.verdict.absorb(v);
        }
        let taken = std::mem::take(&mut a.lat);
        submit_lat.merge(std::mem::take(&mut a.submit_lat));
        reader_tails_raw.push(taken.tail);
        readers.push(latency_pct(&taken));
        lat.merge(taken);
        last_rx = last_rx.max(a.last_rx);
    }
    out.e2e = latency_pct(&lat);
    out.submit_to_reader = latency_pct(&submit_lat);
    if cfg.rate.is_some() {
        out.paced_driver = Some(crate::pacer::PacedDriverReport::from_diag(
            &res.paced_driver,
            &res.send_lag,
        ));
    }
    out.tail = lat.tail;
    out.worst_reader = worst_reader(readers.iter().copied());
    out.worst_reader_tail_150 = reader_tails_raw
        .iter()
        .copied()
        .max_by_key(|t| (t.over_150us, t.valid_samples))
        .unwrap_or_default();
    out.worst_reader_tail = worst_reader_tail(reader_tails_raw);
    out.reader_tails = reader_tails(readers);
    out.drain_secs = last_rx.map_or(0.0, |t: Instant| {
        t.saturating_duration_since(replied).as_secs_f64()
    });
    out.drain_debt = drain_debt;
    out.actual_duration_secs = res.ack_secs.max(1e-9);
    out.res = res;
    out
}

#[cfg(test)]
mod tests {
    use crate::latency::{LatencyAcc, TailExact, TAIL_THRESHOLD_NS};
    use crate::scoreboard::p99_le_400us_exact;

    #[test]
    fn tail_counts_ignore_histogram_only_invalid_samples() {
        let tail = TailExact::default();
        assert_eq!(tail.valid_samples, 0);
        assert!(!p99_le_400us_exact(tail.valid_samples, tail.over_400us));
        let mut acc = LatencyAcc::default();
        acc.record_exact(TAIL_THRESHOLD_NS - 1);
        acc.record_exact(TAIL_THRESHOLD_NS);
        acc.record_exact(TAIL_THRESHOLD_NS + 1);
        assert_eq!(acc.tail.valid_samples, 3);
        assert_eq!(acc.tail.over_400us, 1);
    }
}
