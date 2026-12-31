//! Load generator: open-loop at a fixed rate, or closed-loop behind an outstanding window.
//!
//! At a fixed rate every arrival has a time it was meant to happen, and that is the stamp
//! the message carries: time spent waiting for permission to send counts as latency instead
//! of silently thinning the load. Every arrival ends in exactly one bucket (see
//! [`PubResult`]).

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use futures_util::SinkExt;
use tokio::sync::{Barrier, Notify};
use tokio_tungstenite::tungstenite::Message;

use crate::latency::LatencyAcc;
use crate::manifest::{BodyFn, Submitted};
use crate::prepared::PubFrameBuf;
use crate::receipt_audit::{strict_requested, ReceiptAudit};
use crate::{find_u64, spawn_reader, ws_connect_policy};

static PUBLISHER_CPUS: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();

pub(crate) fn set_publisher_cpus(cpus: Option<String>) {
    let _ = PUBLISHER_CPUS.set(cpus);
}

pub(crate) fn publisher_cpus() -> Option<&'static str> {
    PUBLISHER_CPUS.get().and_then(|c| c.as_deref())
}

/// Wall-clock nanoseconds that never step: one wall-clock reading at start plus a monotonic
/// clock since. Every clock reading for a run comes from the same process.
pub(crate) fn now_ns() -> u64 {
    static BASE: LazyLock<(u64, Instant)> = LazyLock::new(|| {
        let wall = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        (wall, Instant::now())
    });
    BASE.0 + BASE.1.elapsed().as_nanos() as u64
}

#[derive(Clone)]
pub(crate) struct PubCfg {
    pub topic: String,
    pub rate: Option<f64>,
    pub duration: Duration,
    pub total: Option<u64>,
    /// Most messages awaiting a reply.
    pub window: u64,
    pub body: BodyFn,
    pub track_ack: bool,
    pub send_batch_frames: usize,
    pub send_batch_bytes: usize,
    pub send_batch_age: Duration,
}

/// Where every arrival ended up:
/// `intended = unsent + sent` and `sent = acked + refused + unresolved`.
#[derive(Debug, Default, Clone)]
pub(crate) struct PubResult {
    pub receipts: ReceiptAudit,
    /// Arrivals the schedule asked for (equal to `sent` without a rate).
    pub intended: u64,
    /// Handed to the connection.
    pub sent: u64,
    /// Answered `APPLIED`.
    pub acked: u64,
    /// Answered with anything else.
    pub refused: u64,
    /// No answer by the end of the run: the outcome is unknown.
    pub unresolved: u64,
    /// `refused + unresolved`, plus one per connection that failed while sending.
    pub errors: u64,
    pub send_secs: f64,
    pub ack_secs: f64,
    /// Intended arrival (or submission, without a rate) to reply.
    pub ack_lat: LatencyAcc,
    /// Intended arrival to submission, at a fixed rate.
    pub send_lag: LatencyAcc,
    /// Time spent with the window full.
    pub blocked: Duration,
    /// Age of the oldest in-flight message while the window was saturated.
    pub window_oldest_age: LatencyAcc,
    pub bytes_sent: u64,
    /// Per connection, what the loss gate expects to be delivered.
    pub submitted: Vec<Submitted>,
    /// Fixed-rate driver diagnostics, merged across publisher connections.
    pub paced_driver: PacedDriverDiag,
}

/// Diagnostics for a fixed-rate publisher connection (merged across connections in a load).
#[derive(Debug, Default, Clone)]
pub(crate) struct PacedDriverDiag {
    pub task_deadline_error_ns: LatencyAcc,
    pub pacer_deadline_error_ns: LatencyAcc,
    pub consecutive_due_max: u64,
    pub burst_wakeups: u64,
    pub burst_extra_events: u64,
    pub credit_blocked: Duration,
    pub credit_stalls: u64,
    pub oldest_outstanding_ns: LatencyAcc,
    pub timer_wakeups: u64,
    pub phase: crate::pacer::PacerPhase,
    pub mode: crate::pacer::PacerMode,
    pub spin_us: u64,
    pub pacer_pin_attempted: bool,
    pub pacer_pin_ok: bool,
}

impl PacedDriverDiag {
    pub(crate) fn merge(&mut self, o: PacedDriverDiag) {
        self.task_deadline_error_ns.merge(o.task_deadline_error_ns);
        self.pacer_deadline_error_ns
            .merge(o.pacer_deadline_error_ns);
        self.consecutive_due_max = self.consecutive_due_max.max(o.consecutive_due_max);
        self.burst_wakeups += o.burst_wakeups;
        self.burst_extra_events += o.burst_extra_events;
        self.credit_blocked += o.credit_blocked;
        self.credit_stalls += o.credit_stalls;
        self.oldest_outstanding_ns.merge(o.oldest_outstanding_ns);
        self.timer_wakeups += o.timer_wakeups;
        self.phase = o.phase;
        self.mode = o.mode;
        self.spin_us = o.spin_us;
        if o.pacer_pin_attempted {
            if self.pacer_pin_attempted {
                self.pacer_pin_ok &= o.pacer_pin_ok;
            } else {
                self.pacer_pin_attempted = true;
                self.pacer_pin_ok = o.pacer_pin_ok;
            }
        }
    }
}

impl PubResult {
    pub fn unsent(&self) -> u64 {
        self.intended.saturating_sub(self.sent)
    }

    fn add(&mut self, mut r: PubResult) {
        self.receipts.merge(r.receipts);
        self.intended += r.intended;
        self.sent += r.sent;
        self.acked += r.acked;
        self.refused += r.refused;
        self.unresolved += r.unresolved;
        self.errors += r.errors;
        self.send_secs = self.send_secs.max(r.send_secs);
        self.ack_secs = self.ack_secs.max(r.ack_secs);
        self.ack_lat.merge(std::mem::take(&mut r.ack_lat));
        self.send_lag.merge(std::mem::take(&mut r.send_lag));
        self.blocked = self.blocked.max(r.blocked);
        self.window_oldest_age
            .merge(std::mem::take(&mut r.window_oldest_age));
        self.bytes_sent += r.bytes_sent;
        self.submitted.extend(r.submitted);
        self.paced_driver.merge(r.paced_driver);
    }
}

/// How many arrivals a schedule of `rate` per second has in `duration`.
pub(crate) fn arrivals(rate: f64, duration: Duration) -> u64 {
    (duration.as_secs_f64() * rate).ceil() as u64
}

/// Split one aggregate scheduled arrival count across `publishers` (quotient + remainder).
pub(crate) fn split_schedule_total(scheduled_total: u64, publishers: usize) -> Vec<u64> {
    assert!(publishers > 0, "publishers must be positive");
    let n = publishers as u64;
    let base = scheduled_total / n;
    let rem = scheduled_total % n;
    (0..publishers)
        .map(|i| base + u64::from((i as u64) < rem))
        .collect()
}

/// Per-publisher open-loop rate when `publishers` share aggregate `offered_rate`.
pub(crate) fn schedule_rate_per_publisher(offered_rate: f64, publishers: usize) -> f64 {
    offered_rate / publishers.max(1) as f64
}

/// Arrivals `n` whose intended time `n / rate` has come after `elapsed`, out of `total`.
pub(crate) fn due(rate: f64, elapsed: Duration, total: u64) -> u64 {
    ((elapsed.as_secs_f64() * rate) as u64 + 1).min(total)
}

fn append_submit_ts(data: &mut String, submit_ns: u64) {
    if data.ends_with('}') {
        data.pop();
        data.push_str(",\"_submit_ts\":");
        data.push_str(&submit_ns.to_string());
        data.push('}');
    }
}

const ACK_RING: usize = 1 << 20;
const SENT_RING: usize = 1 << 16;
/// Wake-ups come from replies and the pacer; this only bounds the cost of a lost one.
const WAKE_RECHECK: Duration = Duration::from_millis(50);
/// How long after the run arrivals that are already due may still be submitted.
const TAIL_GRACE: Duration = Duration::from_millis(100);
/// How long to wait for outstanding replies before calling them unresolved.
const REPLY_WAIT: Duration = Duration::from_secs(30);

#[derive(Default)]
struct Replies {
    issued: AtomicU64,
    receipts: Mutex<ReceiptAudit>,
    acked: AtomicU64,
    refused: AtomicU64,
    last_ack_ns: AtomicU64,
    closed: AtomicBool,
    /// Signaled by every reply: credit came back.
    credit: Notify,
    latency: Mutex<LatencyAcc>,
    refused_ids: Mutex<Vec<u64>>,
}

impl Replies {
    fn resolved(&self) -> u64 {
        self.acked.load(Ordering::Acquire) + self.refused.load(Ordering::Acquire)
    }
}

fn record_oldest_queue_age(
    acc: &mut LatencyAcc,
    sent: u64,
    resolved: u64,
    scheduled: Option<(f64, u64)>,
    start_ns: u64,
    sent_ns: &Arc<Vec<AtomicU64>>,
) {
    if resolved >= sent {
        return;
    }
    let age_ns = scheduled
        .map(|(rate, _)| {
            let intended = start_ns + (resolved as f64 / rate * 1e9) as u64;
            now_ns().saturating_sub(intended)
        })
        .unwrap_or_else(|| {
            now_ns()
                .saturating_sub(sent_ns[(resolved as usize) % SENT_RING].load(Ordering::Relaxed))
        });
    acc.record(age_ns);
}

static BENCH_SPIN: LazyLock<bool> = LazyLock::new(|| {
    let spin = match std::env::var("VOLTS_BENCH_SPIN").as_deref() {
        Err(std::env::VarError::NotPresent) | Ok("0") => false,
        Ok("1") => true,
        _ => panic!("VOLTS_BENCH_SPIN must be 0 or 1"),
    };
    eprintln!(
        "[pacer] fixed-rate wakeup={}",
        if spin { "deadline-spin" } else { "stock-sleep" }
    );
    spin
});

async fn run_publisher(
    url: String,
    cfg: PubCfg,
    reply_wait: Duration,
    start_barrier: Option<Arc<Barrier>>,
    shared_tick: Option<Arc<Notify>>,
    publisher_index: usize,
    publisher_count: usize,
) -> PubResult {
    let audit = cfg.topic == "bench.ramp";
    let strict = audit && strict_requested();
    let (mut write, read) = ws_connect_policy(&url, "stress-bench-pub", strict).await;
    if let Some(barrier) = start_barrier {
        barrier.wait().await;
    }
    let pacer_cfg = crate::pacer::pacer_config();
    if pacer_cfg.phase == crate::pacer::PacerPhase::Staggered {
        if let Some(rate) = cfg.rate {
            let delay = crate::pacer::stagger_offset(
                rate * publisher_count.max(1) as f64,
                publisher_index,
                publisher_count.max(1),
            );
            tokio::time::sleep(delay).await;
        }
    }
    let replies = Arc::new(Replies::default());
    replies.receipts.lock().expect("receipt audit").strict = strict;
    let arrival_ns: Arc<Vec<AtomicU64>> = Arc::new(if cfg.track_ack {
        (0..ACK_RING).map(|_| AtomicU64::new(0)).collect()
    } else {
        Vec::new()
    });
    let sent_ns: Arc<Vec<AtomicU64>> =
        Arc::new((0..SENT_RING).map(|_| AtomicU64::new(0)).collect());
    let start = Instant::now();
    let start_ns = now_ns();
    let mut reader = {
        let (replies, arrival_ns, track) = (replies.clone(), arrival_ns.clone(), cfg.track_ack);
        let on_close = replies.clone();
        let mut seen = Vec::new();
        let inner = spawn_reader(read, move |t| {
            let (rid, applied) = if audit {
                let issued = replies.issued.load(Ordering::Acquire);
                let result = replies
                    .receipts
                    .lock()
                    .expect("receipt audit")
                    .accept(t, issued, &mut seen);
                match result {
                    Ok(Some((n, ok))) => (Some(n), ok),
                    Ok(None) => return,
                    Err(()) => {
                        replies.closed.store(true, Ordering::Release);
                        replies.credit.notify_one();
                        return;
                    }
                }
            } else {
                let applied = t.contains("\"op\":\"ACK\"") && t.contains("APPLIED");
                if !applied && !t.contains("\"op\":\"ACK\"") && !t.contains("\"op\":\"ERROR\"") {
                    return;
                }
                let rid = (track || !applied)
                    .then(|| find_u64(t, "\"rid\":"))
                    .flatten();
                (rid, applied)
            };
            if applied {
                replies
                    .last_ack_ns
                    .store(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                if let Some(n) = rid.filter(|_| track) {
                    let stamp = arrival_ns[(n as usize) % ACK_RING].load(Ordering::Relaxed);
                    let d = now_ns().saturating_sub(stamp);
                    replies.latency.lock().expect("ack latency").record(d);
                }
                replies.acked.fetch_add(1, Ordering::Release);
            } else {
                if let Some(n) = rid {
                    replies.refused_ids.lock().expect("refused").push(n);
                }
                replies.refused.fetch_add(1, Ordering::Release);
            }
            replies.credit.notify_one();
        });
        tokio::spawn(async move {
            let _ = inner.await;
            on_close.closed.store(true, Ordering::Release);
            on_close.credit.notify_one();
        })
    };

    let scheduled = cfg
        .rate
        .map(|r| (r, cfg.total.unwrap_or_else(|| arrivals(r, cfg.duration))));
    let dedicated = shared_tick.is_none();
    let tick = shared_tick.unwrap_or_default();
    let stop = Arc::new(AtomicBool::new(false));
    let pacer_stats = crate::pacer::new_pacer_stats();
    if let (true, Some((rate, _))) = (dedicated, scheduled) {
        crate::pacer::spawn_pacer(
            rate,
            start,
            stop.clone(),
            tick.clone(),
            pacer_stats.clone(),
            *BENCH_SPIN,
        );
    }

    let mut out = PubResult::default();
    let mut paced_diag = PacedDriverDiag {
        phase: pacer_cfg.phase,
        mode: pacer_cfg.mode,
        spin_us: pacer_cfg.spin_us,
        pacer_pin_ok: true,
        ..PacedDriverDiag::default()
    };
    let mut frame_buf = PubFrameBuf::default();
    let mut key_buf = String::with_capacity(32);
    let mut data_buf = String::with_capacity(512);
    let mut failed = false;
    while !failed && !replies.closed.load(Ordering::Acquire) {
        let elapsed = start.elapsed();
        let target = match scheduled {
            Some((_, total)) if out.sent >= total => break,
            Some(_) if cfg.total.is_none() && elapsed >= cfg.duration + TAIL_GRACE => break,
            Some((rate, total)) => due(rate, elapsed, total),
            None => match cfg.total {
                Some(total) if out.sent >= total => break,
                Some(total) => total.min(out.sent + 256),
                None if elapsed >= cfg.duration => break,
                None => out.sent + 256,
            },
        };
        let upto = target.min(replies.resolved() + cfg.window);
        if upto <= out.sent {
            let window_full = target > out.sent;
            if window_full {
                record_oldest_queue_age(
                    &mut out.window_oldest_age,
                    out.sent,
                    replies.resolved(),
                    scheduled,
                    start_ns,
                    &sent_ns,
                );
            }
            let waiting = Instant::now();
            let _ = tokio::time::timeout(WAKE_RECHECK, async {
                if window_full {
                    replies.credit.notified().await;
                } else {
                    tick.notified().await;
                }
            })
            .await;
            if window_full {
                let waited = waiting.elapsed();
                out.blocked += waited;
                paced_diag.credit_blocked += waited;
                paced_diag.credit_stalls += 1;
            }
            continue;
        }
        let batch = upto - out.sent;
        if scheduled.is_some() && batch > 0 {
            paced_diag.consecutive_due_max = paced_diag.consecutive_due_max.max(batch);
            if batch > 1 {
                paced_diag.burst_wakeups += 1;
                paced_diag.burst_extra_events += batch - 1;
            }
            if let Some((rate, _)) = scheduled {
                let intended_ns = start_ns + (out.sent as f64 / rate * 1e9) as u64;
                paced_diag
                    .task_deadline_error_ns
                    .record(now_ns().saturating_sub(intended_ns));
            }
        }
        let mut frames_since_flush = 0usize;
        let mut bytes_since_flush = 0usize;
        let mut flush_started = Instant::now();
        for n in out.sent..upto {
            let now = now_ns();
            let stamp = match scheduled {
                Some((rate, _)) => {
                    let intended = start_ns + (n as f64 / rate * 1e9) as u64;
                    let lag = now.saturating_sub(intended);
                    out.send_lag.record(lag);
                    intended
                }
                None => now,
            };
            (cfg.body)(n, stamp, &mut key_buf, &mut data_buf);
            if scheduled.is_some() {
                append_submit_ts(&mut data_buf, now);
            }
            if cfg.track_ack {
                arrival_ns[(n as usize) % ACK_RING].store(stamp, Ordering::Relaxed);
            }
            sent_ns[(n as usize) % SENT_RING].store(now, Ordering::Relaxed);
            let frame = frame_buf.publish_json(n, &cfg.topic, &key_buf, &data_buf, strict);
            if audit {
                replies.issued.store(n + 1, Ordering::Release);
            }
            let len = frame.len() as u64;
            if write.feed(Message::Text(frame.to_string())).await.is_err() {
                failed = true;
                break;
            }
            out.sent = n + 1;
            out.bytes_sent += len;
            frames_since_flush += 1;
            bytes_since_flush += len as usize;
            let batch_full = (cfg.send_batch_frames > 0
                && frames_since_flush >= cfg.send_batch_frames)
                || (cfg.send_batch_bytes > 0 && bytes_since_flush >= cfg.send_batch_bytes)
                || (cfg.send_batch_age > Duration::ZERO
                    && flush_started.elapsed() >= cfg.send_batch_age);
            if batch_full {
                failed |= write.flush().await.is_err();
                frames_since_flush = 0;
                bytes_since_flush = 0;
                flush_started = Instant::now();
            }
        }
        failed |= write.flush().await.is_err();
    }
    stop.store(true, Ordering::Relaxed);
    out.send_secs = start.elapsed().as_secs_f64();
    let deadline = Instant::now() + reply_wait;
    while replies.resolved() < out.sent
        && !replies.closed.load(Ordering::Acquire)
        && Instant::now() < deadline
    {
        let _ = tokio::time::timeout(WAKE_RECHECK, replies.credit.notified()).await;
    }
    let _ = write.send(Message::Close(None)).await;
    if audit {
        // Let the reader see trailing duplicate replies through the socket close.
        if !matches!(
            tokio::time::timeout(Duration::from_secs(2), &mut reader).await,
            Ok(Ok(()))
        ) {
            reader.abort();
            failed = true;
        }
        out.receipts = *replies.receipts.lock().expect("receipt audit");
    } else {
        reader.abort();
    }
    out.intended = scheduled.map_or(out.sent, |(_, total)| total);
    out.acked = replies.acked.load(Ordering::Acquire);
    out.refused = replies.refused.load(Ordering::Acquire);
    out.unresolved = out.sent.saturating_sub(out.acked + out.refused);
    out.errors = out.refused
        + out.unresolved
        + failed as u64
        + out.receipts.invalid_id
        + out.receipts.duplicate_id
        + out.receipts.malformed;
    out.ack_secs = (replies.last_ack_ns.load(Ordering::Relaxed) as f64 / 1e9).max(out.send_secs);
    out.ack_lat = std::mem::take(&mut *replies.latency.lock().expect("ack latency"));
    crate::pacer::finish_pacer_stats(&pacer_stats, &mut paced_diag);
    paced_diag
        .oldest_outstanding_ns
        .merge(out.window_oldest_age.clone());
    out.paced_driver = paced_diag;
    out.submitted = vec![Submitted {
        sent: out.sent,
        refused: std::mem::take(&mut *replies.refused_ids.lock().expect("refused")),
    }];
    out
}

pub(crate) async fn run_publishers(
    url: &str,
    n: usize,
    cfg_for: impl Fn(usize) -> PubCfg,
) -> PubResult {
    LazyLock::force(&BENCH_SPIN);
    let start_barrier = (n > 1).then(|| Arc::new(Barrier::new(n)));
    // Use one wakeup source for a paced cohort. Each publisher retains an
    // independent credit window, schedule, receipt ledger and Notify permit.
    let interval = std::env::var("VOLTS_BENCH_PULSE_US")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&v| v > 0 && v <= 100);
    // Explicit loopback experiments only. Group the four paced connections
    // onto independent single-thread runtimes. Each group shares a clock
    // while each writer keeps its own deadlines, receipts and credits.
    let configs: Vec<_> = (0..n).map(cfg_for).collect();
    if let Some(us) = std::env::var("VOLTS_BENCH_LOCAL_US")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|us| (1..=100).contains(us) && n == 4 && url.starts_with("ws://127.0.0.1:"))
    {
        if configs.iter().all(|c| c.rate.is_some()) {
            let url = url.to_owned();
            let shards = std::env::var("VOLTS_BENCH_REACTORS")
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
                .filter(|k| matches!(k, 1 | 2 | 4))
                .unwrap_or(1);
            eprintln!("[pacer] {shards} local reactors at {us}us");
            let mut parts: Vec<Vec<_>> = (0..shards).map(|_| Vec::new()).collect();
            for (i, cfg) in configs.into_iter().enumerate() {
                parts[i % shards].push(cfg);
            }
            let mut workers = Vec::new();
            for part in parts {
                let barrier = start_barrier.clone();
                let url = url.clone();
                workers.push(tokio::task::spawn_blocking(move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .event_interval(7)
                        .enable_all()
                        .build()
                        .expect("publisher runtime");
                    rt.block_on(async move {
                        let mut pulses = Vec::new();
                        let mut writers = Vec::new();
                        for cfg in part {
                            let tick = Arc::new(Notify::new());
                            pulses.push(tick.clone());
                            writers.push(tokio::spawn(run_publisher(
                                url.clone(),
                                cfg,
                                REPLY_WAIT,
                                barrier.clone(),
                                Some(tick),
                                0,
                                n,
                            )));
                        }
                        let clock = tokio::spawn(async move {
                            let period = Duration::from_micros(us);
                            let mut next = Instant::now() + period;
                            loop {
                                let now = Instant::now();
                                if now >= next {
                                    next += period;
                                    if next <= now {
                                        next = now + period;
                                    }
                                    for tick in &pulses {
                                        tick.notify_one();
                                    }
                                }
                                tokio::task::yield_now().await;
                            }
                        });
                        let mut out = Vec::new();
                        for writer in writers {
                            out.push(writer.await.expect("publisher"));
                        }
                        clock.abort();
                        out
                    })
                }));
            }
            let mut by_shard = Vec::new();
            for h in workers {
                by_shard.push(h.await.expect("publisher worker").into_iter());
            }
            let mut total = PubResult::default();
            for i in 0..n {
                total.add(by_shard[i % shards].next().expect("publisher ledger"));
            }
            return total;
        }
    }
    let mut pulses = Vec::new();
    let handles: Vec<_> = configs
        .into_iter()
        .enumerate()
        .map(|(index, cfg)| {
            let barrier = start_barrier.clone();
            let tick = interval.filter(|_| cfg.rate.is_some()).map(|_| {
                let tick = Arc::new(Notify::new());
                pulses.push(tick.clone());
                tick
            });
            tokio::spawn(run_publisher(
                url.to_string(),
                cfg,
                REPLY_WAIT,
                barrier,
                tick,
                index,
                n,
            ))
        })
        .collect();
    if let Some(us) = interval.filter(|_| !pulses.is_empty()) {
        eprintln!("[pacer] shared wakeup sleep {us}us");
        std::thread::spawn(move || {
            if let Some(cpus) = publisher_cpus() {
                let _ = crate::driver::pin_current_thread(cpus);
            }
            #[cfg(target_os = "linux")]
            if std::env::var("VOLTS_BENCH_PRECISE").as_deref() == Ok("1") {
                // SAFETY: PR_SET_TIMERSLACK accepts an integer nanosecond
                // count. No pointers, process-wide settings or privileges.
                // This thread has no children and exits with the paced step.
                let rc =
                    unsafe { libc::prctl(libc::PR_SET_TIMERSLACK, 1usize, 0usize, 0usize, 0usize) };
                if rc != 0 {
                    eprintln!(
                        "[pacer] precision unavailable: {}",
                        std::io::Error::last_os_error()
                    );
                } else {
                    eprintln!("[pacer] timer slack 1 ns");
                }
            }
            while pulses.iter().any(|t| Arc::strong_count(t) > 1) {
                std::thread::sleep(Duration::from_micros(us));
                for t in &pulses {
                    t.notify_one();
                }
            }
        });
    }
    let mut total = PubResult::default();
    for h in handles {
        total.add(h.await.expect("publisher"));
    }
    total
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;
    use serde_json::{json, Value};

    /// A broker that greets, then answers the publish with rid `n` with `reply(n)` (`None`:
    /// never), and hangs up after `hang_up_after` publishes.
    async fn scripted_broker(
        reply: impl Fn(u64) -> Option<Value> + Send + 'static,
        hang_up_after: u64,
    ) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/v1/ws", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            #[allow(clippy::result_large_err)]
            let echo_protocol =
                |req: &tokio_tungstenite::tungstenite::handshake::server::Request,
                 mut res: tokio_tungstenite::tungstenite::handshake::server::Response| {
                    if let Some(p) = req.headers().get("Sec-WebSocket-Protocol") {
                        res.headers_mut()
                            .insert("Sec-WebSocket-Protocol", p.clone());
                    }
                    Ok(res)
                };
            let mut ws = tokio_tungstenite::accept_hdr_async(tcp, echo_protocol)
                .await
                .unwrap();
            let mut seen = 0;
            while let Some(Ok(msg)) = ws.next().await {
                let Message::Text(t) = msg else { continue };
                let v: Value = serde_json::from_str(&t).unwrap();
                if v["op"] == "HELLO" {
                    let hi = json!({"op": "WELCOME"}).to_string();
                    ws.send(Message::Text(hi)).await.unwrap();
                    continue;
                }
                let n: u64 = v["rid"].as_str().unwrap().parse().unwrap();
                if let Some(mut answer) = reply(n) {
                    answer["rid"] = v["rid"].clone();
                    ws.send(Message::Text(answer.to_string())).await.unwrap();
                }
                seen += 1;
                if seen == hang_up_after {
                    return;
                }
            }
        });
        url
    }

    fn cfg(rate: Option<f64>, total: Option<u64>, window: u64) -> PubCfg {
        PubCfg {
            topic: "t".into(),
            rate,
            duration: Duration::from_millis(200),
            total,
            window,
            body: Arc::new(|n, ts, key, data| {
                key.clear();
                key.push('K');
                key.push_str(&n.to_string());
                data.clear();
                data.push_str("{\"_ts\":");
                data.push_str(&ts.to_string());
                data.push('}');
            }),
            track_ack: true,
            send_batch_frames: 0,
            send_batch_bytes: 0,
            send_batch_age: Duration::ZERO,
        }
    }

    fn applied() -> Option<Value> {
        Some(json!({"op": "ACK", "level": "APPLIED"}))
    }

    #[tokio::test]
    async fn every_arrival_lands_in_exactly_one_bucket() {
        let url = scripted_broker(
            |n| match n % 10 {
                0 => Some(json!({"op": "ERROR", "code": "BUSY"})),
                _ => applied(),
            },
            u64::MAX,
        )
        .await;
        let r = run_publishers(&url, 1, |_| cfg(None, Some(100), 8)).await;
        assert_eq!((r.intended, r.sent, r.acked), (100, 100, 90));
        assert_eq!((r.refused, r.unresolved, r.errors), (10, 0, 10));
        assert_eq!(r.ack_lat.n(), 90);
        assert_eq!(r.submitted.len(), 1);
        assert_eq!(r.submitted[0].sent, 100);
        let tens: Vec<u64> = (0..10).map(|n| n * 10).collect();
        assert_eq!(r.submitted[0].refused, tens);
    }

    #[tokio::test]
    async fn writes_a_lost_connection_leaves_unanswered_are_unresolved_not_forgotten() {
        let url = scripted_broker(|n| (n < 5).then(applied).flatten(), 12).await;
        let r = run_publishers(&url, 1, |_| cfg(None, Some(20), 20)).await;
        assert_eq!(r.acked, 5);
        assert_eq!(r.sent, r.acked + r.refused + r.unresolved);
        assert!(r.unresolved >= 7, "{r:?}");
        assert!(r.errors >= r.unresolved);
    }

    #[tokio::test]
    async fn a_stalled_broker_cannot_hide_the_arrivals_it_held_up() {
        // Only the first message is ever answered, so the window of 2 stays full.
        let url = scripted_broker(|n| (n == 0).then(applied).flatten(), u64::MAX).await;
        let r = run_publisher(
            url,
            cfg(Some(1_000.0), None, 2),
            Duration::from_millis(50),
            None,
            None,
            0,
            1,
        )
        .await;
        assert_eq!(r.intended, 200);
        assert_eq!((r.sent, r.acked, r.unresolved), (3, 1, 2));
        assert_eq!(r.unsent(), 197);
        assert!(r.blocked >= Duration::from_millis(150), "{:?}", r.blocked);
    }

    #[test]
    fn split_schedule_total_preserves_aggregate_across_publishers() {
        for publishers in [1_usize, 4, 16] {
            for total in [0_u64, 1, 7, 10_003] {
                let shares = split_schedule_total(total, publishers);
                assert_eq!(shares.len(), publishers);
                assert_eq!(shares.iter().sum::<u64>(), total);
                if total > 0 && publishers > 1 {
                    let (min, max) = (*shares.iter().min().unwrap(), *shares.iter().max().unwrap());
                    assert!(max.saturating_sub(min) <= 1);
                }
            }
        }
    }

    #[test]
    fn schedule_rate_per_publisher_divides_aggregate() {
        assert!((schedule_rate_per_publisher(12_000.0, 4) - 3_000.0).abs() < f64::EPSILON);
        assert!((schedule_rate_per_publisher(12_000.0, 1) - 12_000.0).abs() < f64::EPSILON);
    }

    #[tokio::test]
    async fn four_publishers_issue_aggregate_total_not_per_publisher_total() {
        let offered = 800.0;
        let secs = 0.25;
        let duration = Duration::from_secs_f64(secs);
        let aggregate = arrivals(offered, duration);
        let url = crate::driver::spawn_validating_echo().await;
        let shares = split_schedule_total(aggregate, 4);
        let rate_each = schedule_rate_per_publisher(offered, 4);
        let r = run_publishers(&url, 4, |p| PubCfg {
            topic: "t".into(),
            rate: Some(rate_each),
            duration,
            total: Some(shares[p]),
            window: 16_384,
            body: cfg(None, Some(1), 8).body,
            track_ack: true,
            send_batch_frames: 0,
            send_batch_bytes: 0,
            send_batch_age: Duration::ZERO,
        })
        .await;
        assert_eq!(r.intended, aggregate, "{r:?}");
        assert_eq!(r.sent, aggregate);
        assert_eq!(r.acked, aggregate);
        assert_eq!(r.unsent(), 0);
    }

    #[tokio::test]
    async fn mismatched_ack_rid_does_not_record_latency_samples() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/v1/ws", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            #[allow(clippy::result_large_err)]
            let echo_protocol =
                |req: &tokio_tungstenite::tungstenite::handshake::server::Request,
                 mut res: tokio_tungstenite::tungstenite::handshake::server::Response| {
                    if let Some(p) = req.headers().get("Sec-WebSocket-Protocol") {
                        res.headers_mut()
                            .insert("Sec-WebSocket-Protocol", p.clone());
                    }
                    Ok(res)
                };
            let mut ws = tokio_tungstenite::accept_hdr_async(tcp, echo_protocol)
                .await
                .unwrap();
            while let Some(Ok(msg)) = ws.next().await {
                let Message::Text(t) = msg else { continue };
                let v: Value = serde_json::from_str(&t).unwrap();
                if v["op"] == "HELLO" {
                    ws.send(Message::Text(json!({"op": "WELCOME"}).to_string()))
                        .await
                        .unwrap();
                    continue;
                }
                let ack = json!({"op": "ACK", "level": "APPLIED", "rid": "not-the-rid"});
                ws.send(Message::Text(ack.to_string())).await.unwrap();
            }
        });
        let r = run_publishers(&url, 1, |_| cfg(None, Some(5), 8)).await;
        assert_eq!((r.sent, r.acked), (5, 5));
        assert_eq!(
            r.ack_lat.n(),
            0,
            "latency must not attribute mismatched rid"
        );
    }

    #[test]
    fn arrivals_are_due_at_their_place_in_the_schedule() {
        assert_eq!(due(1_000.0, Duration::ZERO, 10), 1);
        assert_eq!(due(1_000.0, Duration::from_micros(2_500), 10), 3);
        assert_eq!(due(1_000.0, Duration::from_secs(1), 10), 10);
    }

    #[test]
    fn clock_never_goes_backwards() {
        let mut last = now_ns();
        for _ in 0..10_000 {
            let t = now_ns();
            assert!(t >= last);
            last = t;
        }
    }
}
