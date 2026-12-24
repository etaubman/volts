//! Versioned analytical extension registry (bounded execution).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

use volts_views::GroupAgg;

#[derive(Debug, Clone)]
pub struct AggregatorHook {
    pub name: String,
    pub version: u32,
    pub max_rows: u64,
}

pub struct ExtensionRegistry {
    hooks: BTreeMap<String, AggregatorHook>,
    instructions_used: AtomicU64,
    instruction_cap: u64,
}

impl ExtensionRegistry {
    pub fn new() -> Self {
        let mut hooks = BTreeMap::new();
        for (name, version) in [
            ("rolling_variance", 1),
            ("weighted_average", 1),
            ("rank", 1),
            ("distinct_count", 1),
            ("quantile_p50", 1),
        ] {
            hooks.insert(
                name.to_string(),
                AggregatorHook {
                    name: name.to_string(),
                    version,
                    max_rows: 100_000,
                },
            );
        }
        Self {
            hooks,
            instructions_used: AtomicU64::new(0),
            instruction_cap: 10_000_000,
        }
    }

    pub fn get(&self, name: &str) -> Option<&AggregatorHook> {
        self.hooks.get(name)
    }

    pub fn apply_distinct_count(&self, values: &[i64]) -> u64 {
        let cost = values.len() as u64;
        self.bump(cost);
        let mut seen = std::collections::BTreeSet::new();
        for v in values {
            seen.insert(*v);
        }
        seen.len() as u64
    }

    pub fn weighted_average(&self, pairs: &[(i64, i64)]) -> Option<i64> {
        self.bump(pairs.len() as u64);
        let mut num = 0i128;
        let mut den = 0i128;
        for (w, v) in pairs {
            num += *w as i128 * *v as i128;
            den += *w as i128;
        }
        if den == 0 {
            return None;
        }
        Some((num / den) as i64)
    }

    pub fn reconcile_agg(&self, incremental: &GroupAgg, rescan: &GroupAgg) -> bool {
        incremental.count == rescan.count && incremental.sum_qty == rescan.sum_qty
    }

    fn bump(&self, n: u64) {
        let prev = self.instructions_used.fetch_add(n, Ordering::Relaxed);
        if prev + n > self.instruction_cap {
            panic!("extension instruction budget exceeded");
        }
    }
}

impl Default for ExtensionRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn weighted_average_uses_wide_intermediates_and_requires_nonzero_weight() {
        let registry = ExtensionRegistry::default();
        assert_eq!(registry.weighted_average(&[]), None);
        assert_eq!(registry.weighted_average(&[(1, 7), (-1, 8)]), None);
        assert_eq!(registry.weighted_average(&[(3, 4), (1, 8)]), Some(5));
        assert_eq!(registry.weighted_average(&[(2, i64::MAX)]), Some(i64::MAX));
    }

    #[test]
    fn reconciliation_detects_late_quantity_and_count_changes() {
        let registry = ExtensionRegistry::new();
        let initial = GroupAgg {
            count: 2,
            sum_qty: 7,
            ..Default::default()
        };
        assert!(registry.reconcile_agg(&initial, &initial));
        assert!(!registry.reconcile_agg(
            &initial,
            &GroupAgg {
                count: 3,
                ..initial
            }
        ));
        assert!(!registry.reconcile_agg(
            &initial,
            &GroupAgg {
                sum_qty: 8,
                ..initial
            }
        ));
    }

    #[test]
    #[should_panic(expected = "extension instruction budget exceeded")]
    fn extensions_share_one_cumulative_budget() {
        let registry = ExtensionRegistry {
            instruction_cap: 3,
            ..Default::default()
        };
        assert_eq!(registry.apply_distinct_count(&[2, 2, 9]), 2);
        registry.weighted_average(&[(1, 10)]);
    }
}
