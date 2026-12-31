//! Streaming top K. The heap root is the worst accepted candidate. The
//! comparator has a final primary-key tie breaker, even without a sort clause.
use super::{Bound, Row};
use std::cmp::Ordering;
use std::collections::BinaryHeap;

struct Candidate<'a> {
    image: Row,
    plan: &'a Bound,
}

impl Ord for Candidate<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.plan.compare(&self.image, &other.image)
    }
}
impl PartialOrd for Candidate<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Candidate<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Candidate<'_> {}

pub(super) struct Best<'a> {
    plan: &'a Bound,
    limit: usize,
    heap: BinaryHeap<Candidate<'a>>,
}

impl<'a> Best<'a> {
    pub(super) fn new(plan: &'a Bound) -> Self {
        Self {
            plan,
            limit: plan.plan.limit.unwrap_or(1000),
            heap: BinaryHeap::new(),
        }
    }
    pub(super) fn offer(&mut self, image: Row) {
        let candidate = Candidate {
            image,
            plan: self.plan,
        };
        if self.heap.len() < self.limit {
            self.heap.push(candidate);
        } else if let Some(mut worst) = self.heap.peek_mut() {
            if candidate < *worst {
                *worst = candidate;
            }
        }
    }
    pub(super) async fn finish(mut self) -> Vec<Row> {
        let mut ordered = Vec::with_capacity(self.heap.len());
        while let Some(candidate) = self.heap.pop() {
            ordered.push(candidate.image);
            if ordered.len() % 128 == 0 {
                tokio::task::yield_now().await;
            }
        }
        ordered.reverse();
        ordered
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::Arc;
    #[tokio::test]
    async fn top_k_matches_full_sort_for_seeded_permutations_and_duplicate_values() {
        for seed in 1usize..=100 {
            let limit = 1 + seed * 53 % 333;
            let sort = match seed % 3 {
                0 => json!([]),
                1 => json!([{"field":"/n","dir":"desc"}]),
                _ => json!([{"field":"/n","dir":"asc"},{"field":"/s","dir":"desc"}]),
            };
            let plan = Bound::new(&json!({"plan":{"limit":limit,"sort":sort}})).unwrap();
            let mut best = Best::new(&plan);
            let mut oracle = Vec::new();
            for i in 0..1009usize {
                let ordinal = (i * seed * 17) % 1009;
                let data = match ordinal % 7 {
                    0 => json!({}),
                    1 => json!({"n":null}),
                    _ => json!({"n":ordinal%8,"s":format!("D{}",ordinal%13)}),
                };
                let row = Row {
                    key: format!("K{ordinal:05}"),
                    version: i as u64 + 1,
                    data: Arc::new(data),
                };
                best.offer(row.clone());
                assert!(best.heap.len() <= limit);
                oracle.push(row);
            }
            oracle.sort_by(|a, b| plan.compare(a, b));
            let picked = best.finish().await;
            assert_eq!(picked.len(), limit);
            assert!(
                picked
                    .iter()
                    .zip(oracle)
                    .all(|(found, expected)| found.key == expected.key
                        && found.version == expected.version),
                "seed {seed}"
            );
        }
    }
}
