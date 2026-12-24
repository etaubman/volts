//! Deterministic chaos injection for subscriber delivery tests (zero panics, bounded memory).

use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::subscriber_delivery::SlowClientPolicy;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChaosKind {
    SlowConsumer,
    AbruptDisconnect,
    DuplicateFrame,
    OutOfOrderFrame,
    BackpressureStorm,
    PartialFrame,
    CorruptedPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChaosEvent {
    pub kind: ChaosKind,
    pub topic: String,
    pub detail: String,
}

#[derive(Debug, Default)]
pub struct ChaosInjector {
    applied: AtomicU64,
    max_queue: usize,
}

impl ChaosInjector {
    pub fn new(max_queue: usize) -> Self {
        Self {
            applied: AtomicU64::new(0),
            max_queue: max_queue.max(8),
        }
    }

    pub fn applied(&self) -> u64 {
        self.applied.load(Ordering::Relaxed)
    }

    fn bump(&self) {
        self.applied.fetch_add(1, Ordering::Relaxed);
    }

    /// Simulate slow consumer: cap backlog without unbounded growth.
    pub fn slow_consumer_policy(&self, base: SlowClientPolicy) -> SlowClientPolicy {
        self.bump();
        SlowClientPolicy::new(base.action, Some(self.max_queue.min(base.backlog.max(1))))
    }

    /// Duplicate or reorder logical frame ids; returns sanitized sequence for application.
    pub fn perturb_frame_sequence(&self, frames: &[u64], kind: ChaosKind) -> Vec<u64> {
        self.bump();
        let mut out = frames.to_vec();
        match kind {
            ChaosKind::DuplicateFrame if !out.is_empty() => {
                let last = *out.last().unwrap();
                out.push(last);
            }
            ChaosKind::OutOfOrderFrame if out.len() >= 2 => {
                out.swap(0, 1);
            }
            ChaosKind::BackpressureStorm => {
                out.truncate(self.max_queue);
            }
            _ => {}
        }
        out.truncate(self.max_queue);
        out
    }

    /// Truncate bytes to simulate partial WebSocket frame (bounded).
    pub fn partial_bytes<'a>(&self, full: &'a [u8], take: usize) -> &'a [u8] {
        self.bump();
        let n = take.min(full.len());
        &full[..n]
    }

    /// Flip a single payload byte when simulating corruption.
    pub fn corrupt_payload(&self, payload: &mut [u8]) -> bool {
        self.bump();
        if payload.is_empty() {
            return false;
        }
        payload[0] ^= 0x01;
        true
    }

    pub fn plan_suite(topic: &str) -> Vec<ChaosEvent> {
        ChaosKind::variants()
            .into_iter()
            .map(|k| ChaosEvent {
                kind: k,
                topic: topic.to_string(),
                detail: format!("chaos:{k:?}"),
            })
            .collect()
    }
}

impl ChaosKind {
    fn variants() -> Vec<Self> {
        vec![
            Self::SlowConsumer,
            Self::AbruptDisconnect,
            Self::DuplicateFrame,
            Self::OutOfOrderFrame,
            Self::BackpressureStorm,
            Self::PartialFrame,
            Self::CorruptedPayload,
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::subscriber_delivery::{SlowClientAction, SlowClientPolicy};

    #[test]
    fn chaos_suite_bounded_and_no_panic() {
        let inj = ChaosInjector::new(64);
        let plan = ChaosInjector::plan_suite("agent.alerts");
        assert_eq!(plan.len(), 7);
        let policy =
            inj.slow_consumer_policy(SlowClientPolicy::new(SlowClientAction::DropNewest, Some(0)));
        assert!(policy.backlog <= 64);
        let seq = inj.perturb_frame_sequence(&[1, 2, 3, 4], ChaosKind::DuplicateFrame);
        assert!(seq.len() <= 64);
        let mut buf = vec![0u8; 16];
        assert!(inj.corrupt_payload(&mut buf));
        assert_eq!(inj.applied(), 3);
    }

    #[test]
    fn partial_frame_never_exceeds_input() {
        let inj = ChaosInjector::new(4);
        let data = b"hello-world";
        assert_eq!(inj.partial_bytes(data, 100).len(), data.len());
        assert_eq!(inj.partial_bytes(data, 3).len(), 3);
    }
}
