//! Latency sample streams for the stress harness: bounded log-linear histograms with full
//! nanosecond range (no `u32` clamp) and optional exact capture for qualification.

use crate::scoreboard::Pct;

/// Log-linear latency histogram (64 sub-buckets per power of two of microseconds,
/// <1.6% relative error), so long runs do not keep every sample.
#[derive(Clone, Debug)]
pub(crate) struct LogHist {
    counts: Vec<u64>,
    n: u64,
    max_ns: u64,
}

const SUB: u64 = 64;

impl LogHist {
    pub(crate) fn index(us: u64) -> usize {
        if us < SUB {
            return us as usize;
        }
        let exp = 63 - us.leading_zeros() as u64;
        let shift = exp - 6;
        let sub = (us >> shift) - SUB;
        ((shift + 1) * SUB + sub) as usize
    }

    pub(crate) fn lower_bound_us(idx: usize) -> u64 {
        let idx = idx as u64;
        if idx < SUB {
            return idx;
        }
        let shift = idx / SUB - 1;
        let sub = idx % SUB;
        (SUB + sub) << shift
    }

    pub fn record(&mut self, ns: u64) {
        let i = Self::index(ns / 1_000).min(self.counts.len() - 1);
        self.counts[i] += 1;
        self.n += 1;
        self.max_ns = self.max_ns.max(ns);
    }

    pub fn merge(&mut self, o: &LogHist) {
        for (a, b) in self.counts.iter_mut().zip(&o.counts) {
            *a += *b;
        }
        self.n += o.n;
        self.max_ns = self.max_ns.max(o.max_ns);
    }

    pub fn n(&self) -> u64 {
        self.n
    }

    pub fn pct(&self) -> Pct {
        Pct::of(self.n, self.max_ns as f64 / 1e6, |rank| {
            let mut seen = 0;
            let bucket = self.counts.iter().position(|c| {
                seen += c;
                seen > rank
            });
            bucket.map_or(0.0, |i| Self::lower_bound_us(i) as f64 / 1e3)
        })
    }

    /// Percentiles from an offline sort of exact samples; for verification against the histogram.
    pub fn pct_from_exact(samples: &mut [u64]) -> Pct {
        if samples.is_empty() {
            return Pct::default();
        }
        samples.sort_unstable();
        let max_ns = *samples.last().unwrap_or(&0);
        Pct::of(samples.len() as u64, max_ns as f64 / 1e6, |r| {
            samples[r as usize] as f64 / 1e6
        })
    }
}

impl Default for LogHist {
    fn default() -> Self {
        Self {
            counts: vec![0; (SUB * 40) as usize],
            n: 0,
            max_ns: 0,
        }
    }
}

/// Exact tail counts for the 400 µs SLA (histogram buckets are approximate).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct TailExact {
    pub valid_samples: u64,
    pub over_400us: u64,
    pub over_150us: u64,
}

/// Subscriber delivery latency above this threshold (nanoseconds) counts against p99≤400 µs.
pub(crate) const TAIL_THRESHOLD_NS: u64 = 400_000;

impl TailExact {
    pub fn record_sample(&mut self, ns: u64) {
        self.valid_samples += 1;
        if ns > 150_000 {
            self.over_150us += 1;
        }
        if ns > TAIL_THRESHOLD_NS {
            self.over_400us += 1;
        }
    }

    pub fn merge(&mut self, other: Self) {
        self.valid_samples += other.valid_samples;
        self.over_400us += other.over_400us;
        self.over_150us += other.over_150us;
    }
}

/// Bounded latency accumulator: histogram plus optional exact ledger for qualification.
#[derive(Clone, Debug, Default)]
pub(crate) struct LatencyAcc {
    hist: LogHist,
    pub tail: TailExact,
    /// Exact samples when capture is on; rejects further capture when full.
    exact: Vec<u64>,
    capture_overload: bool,
}

const EXACT_CAP: usize = 2_000_000;

// Keep the default lookup on every sample. Cache only when explicitly enabled.
static CACHED_CAPTURE: std::sync::LazyLock<Option<bool>> =
    std::sync::LazyLock::new(|| match std::env::var("VOLTS_BENCH_CACHE_LAT").as_deref() {
        Ok("1") => Some(read_capture_flag()),
        Ok("0") | Err(std::env::VarError::NotPresent) => None,
        _ => panic!("VOLTS_BENCH_CACHE_LAT must be 0 or 1"),
    });

pub(crate) fn capture_flag_cached() -> bool {
    CACHED_CAPTURE.is_some()
}

fn capture_enabled() -> bool {
    (*CACHED_CAPTURE).unwrap_or_else(read_capture_flag)
}

fn read_capture_flag() -> bool {
    std::env::var("VOLTS_BENCH_CAPTURE_LAT")
        .ok()
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

#[allow(dead_code)] // qualification capture and exact offline sort
impl LatencyAcc {
    pub fn record(&mut self, ns: u64) {
        self.hist.record(ns);
        self.tail.record_sample(ns);
        if capture_enabled() {
            if self.exact.len() < EXACT_CAP {
                self.exact.push(ns);
            } else {
                self.capture_overload = true;
            }
        }
    }

    pub fn merge(&mut self, mut o: Self) {
        self.hist.merge(&o.hist);
        self.tail.merge(o.tail);
        if capture_enabled() {
            if self.exact.len() + o.exact.len() <= EXACT_CAP {
                self.exact.append(&mut o.exact);
            } else {
                self.capture_overload = true;
            }
        }
        self.capture_overload |= o.capture_overload;
    }

    pub fn n(&self) -> u64 {
        self.hist.n()
    }

    pub fn capture_overload(&self) -> bool {
        self.capture_overload
    }

    pub fn to_pct(&self) -> Pct {
        self.hist.pct()
    }

    pub fn merge_into(&self, target: &mut LogHist) {
        target.merge(&self.hist);
    }

    pub fn exact_pct(&mut self) -> Pct {
        LogHist::pct_from_exact(&mut self.exact)
    }

    /// For tests: record into histogram and exact ledger always.
    pub fn record_exact(&mut self, ns: u64) {
        self.hist.record(ns);
        self.tail.record_sample(ns);
        self.exact.push(ns);
    }
}

/// Percentiles from a merged latency stream (replaces the old `u32` sample vectors).
pub(crate) fn latency_pct(acc: &LatencyAcc) -> Pct {
    acc.to_pct()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_histogram_buckets_round_trip_within_two_percent() {
        for us in [0u64, 1, 63, 64, 65, 100, 1_000, 12_345, 987_654, 10_000_000] {
            let lb = LogHist::lower_bound_us(LogHist::index(us));
            assert!(lb <= us, "{us}: lower bound {lb}");
            assert!(us - lb <= us / 60 + 1, "{us}: lower bound {lb} too coarse");
        }
        let mut h = LogHist::default();
        for i in 1..=1000u64 {
            h.record(i * 1_000_000);
        }
        let p = h.pct();
        assert_eq!(p.n, 1000);
        let near = |v: Option<f64>, want: f64| (v.unwrap() - want).abs() / want < 0.02;
        assert!(near(p.p50_ms, 500.0), "{}", p.p50());
        assert!(near(p.p99_ms, 990.0), "{}", p.p99());
        assert_eq!(p.max_ms, 1000.0);
        assert_eq!(LogHist::default().pct().p50_ms, None);
    }

    #[test]
    fn long_pauses_are_not_clipped() {
        let mut acc = LatencyAcc::default();
        for _ in 0..10_000 {
            acc.record_exact(100_000);
        }
        for ns in [50_000_000u64, 5_000_000_000, 30_000_000_000] {
            acc.record_exact(ns);
        }
        let hist = acc.to_pct();
        assert!(hist.max_ms >= 30_000.0, "max {}", hist.max_ms);
        let mut exact = acc.exact.clone();
        let off = LogHist::pct_from_exact(&mut exact);
        assert!(off.max_ms >= 30_000.0);
        // Histogram max must reflect multi-second pauses, not u32::MAX clamp.
        assert!(
            (hist.max_ms - off.max_ms).abs() < 1.0,
            "hist max {} vs exact max {}",
            hist.max_ms,
            off.max_ms
        );
    }
}
