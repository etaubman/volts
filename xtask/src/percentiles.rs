//! Percentiles for gate output, reported only when the samples support them.

use serde_json::{json, Value};

pub struct Percentiles(Vec<u64>);

impl Percentiles {
    pub fn of(mut samples: Vec<u64>) -> Self {
        samples.sort_unstable();
        Self(samples)
    }

    /// Quantile `q`, or `None` when the samples cannot tell it from the maximum: at least
    /// one in `1 / (1 - q)` must lie beyond it, so p99 takes 100 samples and p99.9 1,000.
    pub fn at(&self, q: f64) -> Option<u64> {
        let n = self.0.len();
        let rank = (n.saturating_sub(1) as f64 * q).round() as usize;
        (n as f64 * (1.0 - q) > 1.0 - 1e-9 && rank + 1 < n).then(|| self.0[rank])
    }

    pub fn max(&self) -> Option<u64> {
        self.0.last().copied()
    }

    /// Quantile `q` as printed, divided by `per_unit`.
    pub fn show(&self, q: f64, per_unit: u64) -> String {
        match self.at(q) {
            Some(v) => (v / per_unit).to_string(),
            None => format!("insufficient samples (n={})", self.0.len()),
        }
    }

    /// Nanosecond samples as evidence in µs; `null` marks an unsupported percentile.
    pub fn evidence_us(&self) -> Value {
        let us = |q| self.at(q).map(|ns| ns / 1000);
        json!({
            "samples": self.0.len(),
            "p50": us(0.5),
            "p99": us(0.99),
            "p99_9": us(0.999),
            "p99_99": us(0.9999),
            "max": self.max().map(|ns| ns / 1000),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_percentile_needs_a_sample_beyond_it() {
        let of = |n: u64| Percentiles::of((1..=n).rev().collect());
        for (q, needed) in [(0.5, 3), (0.95, 20), (0.99, 100), (0.999, 1_000)] {
            assert_eq!(of(needed - 1).at(q), None, "q={q}");
            let (p, max) = (of(needed).at(q).unwrap(), needed);
            assert!(p < max, "q={q}: {p} is the maximum");
        }
        assert_eq!(of(0).at(0.5), None);
        assert_eq!(of(0).max(), None);
        assert_eq!(of(10).show(0.95, 1), "insufficient samples (n=10)");
        assert_eq!(of(1_000).show(0.5, 10), "50");
        let evidence = of(200).evidence_us();
        assert!(evidence["p99"].is_u64() && evidence["p99_9"].is_null());
    }
}
