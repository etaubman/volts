//! Lab pacing for fixed-rate publisher arrivals: stock coarse sleep vs opt-in deadline spin.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use serde::Serialize;
use tokio::sync::Notify;

use crate::driver;
use crate::latency::{latency_pct, LatencyAcc};
use crate::publisher::{due, publisher_cpus, PacedDriverDiag};

const WAKE_RECHECK: Duration = Duration::from_millis(50);
const MIN_SLEEP: Duration = Duration::from_micros(20);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum PacerMode {
    #[default]
    Stock,
    Deadline,
}

impl PacerMode {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "stock" => Some(Self::Stock),
            "deadline" => Some(Self::Deadline),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum PacerPhase {
    #[default]
    Sync,
    Staggered,
}

impl PacerPhase {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "sync" => Some(Self::Sync),
            "staggered" => Some(Self::Staggered),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sync => "sync",
            Self::Staggered => "staggered",
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct PacerConfig {
    pub mode: PacerMode,
    pub spin_us: u64,
    pub phase: PacerPhase,
}

impl Default for PacerConfig {
    fn default() -> Self {
        Self {
            mode: PacerMode::Stock,
            spin_us: 0,
            phase: PacerPhase::Sync,
        }
    }
}

static PACER: OnceLock<PacerConfig> = OnceLock::new();

pub(crate) fn set_pacer_config(cfg: PacerConfig) {
    let _ = PACER.set(cfg);
}

pub(crate) fn pacer_config() -> PacerConfig {
    *PACER.get().unwrap_or(&PacerConfig::default())
}

pub(crate) struct PacerThreadStats {
    timer_wakeups: AtomicU64,
    pacer_deadline_error_ns: Mutex<LatencyAcc>,
    pin_attempted: AtomicBool,
    pin_ok: AtomicBool,
}

impl PacerThreadStats {
    fn new() -> Self {
        Self {
            timer_wakeups: AtomicU64::new(0),
            pacer_deadline_error_ns: Mutex::new(LatencyAcc::default()),
            pin_attempted: AtomicBool::new(false),
            pin_ok: AtomicBool::new(true),
        }
    }

    fn record_wakeup_deadline_error(&self, late_ns: u64) {
        self.timer_wakeups.fetch_add(1, Ordering::Relaxed);
        self.pacer_deadline_error_ns
            .lock()
            .expect("pacer deadline")
            .record(late_ns);
    }

    fn finish(&self, diag: &mut PacedDriverDiag) {
        diag.timer_wakeups = self.timer_wakeups.load(Ordering::Relaxed);
        diag.pacer_deadline_error_ns.merge(std::mem::take(
            &mut *self.pacer_deadline_error_ns.lock().expect("pacer deadline"),
        ));
        if self.pin_attempted.load(Ordering::Relaxed) {
            diag.pacer_pin_attempted = true;
            diag.pacer_pin_ok = self.pin_ok.load(Ordering::Relaxed);
        }
    }
}

/// Microsecond percentiles for paced-driver JSON (`deadlineErrorUs`, `sendLagUs`, …).
#[derive(Debug, Clone, Copy, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PctUs {
    pub n: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p50_us: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p99_us: Option<f64>,
    pub max_us: f64,
}

impl PctUs {
    fn from_ns_acc(acc: &LatencyAcc) -> Self {
        let p = latency_pct(acc);
        Self {
            n: p.n,
            p50_us: p.p50_ms.map(|ms| ms * 1_000.0),
            p99_us: p.p99_ms.map(|ms| ms * 1_000.0),
            max_us: p.max_ms * 1_000.0,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PacedDriverReport {
    pub deadline_error_us: PctUs,
    pub pacer_deadline_error_us: PctUs,
    pub consecutive_due_max: u64,
    pub burst_wakeups: u64,
    pub burst_extra_events: u64,
    pub send_lag_us: PctUs,
    pub credit_blocked_us: f64,
    pub credit_stalls: u64,
    pub oldest_outstanding_us: PctUs,
    pub timer_wakeups: u64,
    pub initial_phase: String,
    pub pacer_mode: PacerMode,
    pub pacer_spin_us: u64,
    pub pacer_pin_attempted: bool,
    pub pacer_pin_ok: bool,
}

impl PacedDriverReport {
    pub(crate) fn from_diag(diag: &PacedDriverDiag, send_lag: &LatencyAcc) -> Self {
        Self {
            deadline_error_us: PctUs::from_ns_acc(&diag.task_deadline_error_ns),
            pacer_deadline_error_us: PctUs::from_ns_acc(&diag.pacer_deadline_error_ns),
            consecutive_due_max: diag.consecutive_due_max,
            burst_wakeups: diag.burst_wakeups,
            burst_extra_events: diag.burst_extra_events,
            send_lag_us: PctUs::from_ns_acc(send_lag),
            credit_blocked_us: diag.credit_blocked.as_secs_f64() * 1_000_000.0,
            credit_stalls: diag.credit_stalls,
            oldest_outstanding_us: PctUs::from_ns_acc(&diag.oldest_outstanding_ns),
            timer_wakeups: diag.timer_wakeups,
            initial_phase: diag.phase.as_str().to_string(),
            pacer_mode: diag.mode,
            pacer_spin_us: diag.spin_us,
            pacer_pin_attempted: diag.pacer_pin_attempted,
            pacer_pin_ok: !diag.pacer_pin_attempted || diag.pacer_pin_ok,
        }
    }
}

pub(crate) fn spawn_pacer(
    rate: f64,
    start: Instant,
    stop: Arc<AtomicBool>,
    tick: Arc<Notify>,
    stats: Arc<PacerThreadStats>,
    legacy_spin: bool,
) {
    let cfg = pacer_config();
    std::thread::spawn(move || {
        if let Some(cpus) = publisher_cpus() {
            stats.pin_attempted.store(true, Ordering::Relaxed);
            stats
                .pin_ok
                .store(driver::pin_current_thread(cpus), Ordering::Relaxed);
        }
        match cfg.mode {
            PacerMode::Deadline => {
                run_deadline_pacer(rate, start, stop, tick, stats, cfg.spin_us);
            }
            PacerMode::Stock if legacy_spin => {
                run_legacy_spin_pacer(rate, start, stop, tick, stats);
            }
            PacerMode::Stock => run_stock_pacer(rate, start, stop, tick, stats),
        }
    });
}

fn run_stock_pacer(
    rate: f64,
    start: Instant,
    stop: Arc<AtomicBool>,
    tick: Arc<Notify>,
    stats: Arc<PacerThreadStats>,
) {
    while !stop.load(Ordering::Relaxed) {
        let next = due(rate, start.elapsed(), u64::MAX) as f64 / rate;
        let wait = Duration::from_secs_f64(next).saturating_sub(start.elapsed());
        std::thread::sleep(wait.clamp(MIN_SLEEP, WAKE_RECHECK));
        let target = start + Duration::from_secs_f64(next);
        let late_ns = Instant::now().saturating_duration_since(target).as_nanos() as u64;
        stats.record_wakeup_deadline_error(late_ns);
        tick.notify_one();
    }
}

/// Preserve the existing `VOLTS_BENCH_SPIN=1` busy-wait path.
fn run_legacy_spin_pacer(
    rate: f64,
    start: Instant,
    stop: Arc<AtomicBool>,
    tick: Arc<Notify>,
    stats: Arc<PacerThreadStats>,
) {
    while !stop.load(Ordering::Relaxed) && Arc::strong_count(&stop) > 1 {
        let next = due(rate, start.elapsed(), u64::MAX) as f64 / rate;
        let deadline = Duration::from_secs_f64(next);
        while start.elapsed() < deadline {
            if stop.load(Ordering::Relaxed) || Arc::strong_count(&stop) == 1 {
                return;
            }
            std::hint::spin_loop();
        }
        let late_ns = start.elapsed().saturating_sub(deadline).as_nanos() as u64;
        stats.record_wakeup_deadline_error(late_ns);
        tick.notify_one();
    }
}

fn run_deadline_pacer(
    rate: f64,
    start: Instant,
    stop: Arc<AtomicBool>,
    tick: Arc<Notify>,
    stats: Arc<PacerThreadStats>,
    spin_us: u64,
) {
    let spin = Duration::from_micros(spin_us);
    while !stop.load(Ordering::Relaxed) {
        let next = due(rate, start.elapsed(), u64::MAX) as f64 / rate;
        let deadline = start + Duration::from_secs_f64(next);
        let now = Instant::now();
        if deadline > now {
            let remaining = deadline - now;
            let sleep_cap = remaining.saturating_sub(spin);
            if sleep_cap > Duration::ZERO {
                let sleep_for = sleep_cap.clamp(MIN_SLEEP, WAKE_RECHECK).min(sleep_cap);
                std::thread::sleep(sleep_for);
            }
        }
        while Instant::now() < deadline && !stop.load(Ordering::Relaxed) {
            if spin_us == 0 {
                break;
            }
            std::hint::spin_loop();
        }
        let late_ns = Instant::now()
            .saturating_duration_since(deadline)
            .as_nanos() as u64;
        stats.record_wakeup_deadline_error(late_ns);
        tick.notify_one();
    }
}

pub(crate) fn new_pacer_stats() -> Arc<PacerThreadStats> {
    Arc::new(PacerThreadStats::new())
}

pub(crate) fn finish_pacer_stats(stats: &Arc<PacerThreadStats>, diag: &mut PacedDriverDiag) {
    stats.finish(diag);
}

/// Stagger offset for publisher `index` among `count` at aggregate `rate` msg/s.
pub(crate) fn stagger_offset(rate: f64, index: usize, count: usize) -> Duration {
    if count <= 1 {
        return Duration::ZERO;
    }
    let per_pub = rate / count as f64;
    Duration::from_secs_f64(index as f64 / per_pub.max(1e-9))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

    #[test]
    fn deadline_error_samples_merge_into_diag() {
        let stats = new_pacer_stats();
        stats.record_wakeup_deadline_error(1_500);
        stats.record_wakeup_deadline_error(4_500);
        let mut diag = PacedDriverDiag::default();
        finish_pacer_stats(&stats, &mut diag);
        assert_eq!(diag.timer_wakeups, 2);
        assert_eq!(diag.pacer_deadline_error_ns.n(), 2);
        let report = PacedDriverReport::from_diag(&diag, &LatencyAcc::default());
        assert!(report.pacer_deadline_error_us.max_us >= 4.0);
    }

    #[test]
    fn credit_stall_fields_aggregate_in_diag() {
        let diag = PacedDriverDiag {
            credit_stalls: 3,
            credit_blocked: Duration::from_micros(250),
            ..PacedDriverDiag::default()
        };
        let report = PacedDriverReport::from_diag(&diag, &LatencyAcc::default());
        assert_eq!(report.credit_stalls, 3);
        assert!((report.credit_blocked_us - 250.0).abs() < 1e-3);
    }

    #[test]
    fn deadline_pacer_stops_spin_on_cancel() {
        let stop = Arc::new(AtomicBool::new(false));
        let tick = Arc::new(Notify::new());
        let stats = new_pacer_stats();
        let stop2 = stop.clone();
        let handle = std::thread::spawn(move || {
            run_deadline_pacer(1_000_000.0, Instant::now(), stop2, tick, stats, 5);
        });
        std::thread::sleep(Duration::from_millis(5));
        stop.store(true, Ordering::Relaxed);
        let joined = handle.join();
        assert!(joined.is_ok());
    }

    #[test]
    fn stagger_offset_spaces_publishers() {
        let off0 = stagger_offset(12_000.0, 0, 4);
        let off1 = stagger_offset(12_000.0, 1, 4);
        assert!(off1 > off0);
        assert!(off0 < Duration::from_millis(1));
    }

    #[test]
    fn pct_us_converts_from_latency_acc() {
        let mut acc = LatencyAcc::default();
        acc.record_exact(2_000);
        acc.record_exact(5_000);
        let us = PctUs::from_ns_acc(&acc);
        assert_eq!(us.n, 2);
        assert!(us.max_us >= 5.0);
    }
}
