//! Latest-only (conflated) subscription coalescing over a configurable flush window.

use std::collections::HashMap;

use crate::oracle::AppliedTransition;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryMode {
    EveryEvent,
    LatestOnly { flush_ms: u64 },
}

#[derive(Debug, Clone)]
pub struct ConflationEngine {
    mode: DeliveryMode,
    window_start_ms: u64,
    per_key: HashMap<String, AppliedTransition>,
    pub delivered_events: u64,
    pub collapsed_events: u64,
}

impl ConflationEngine {
    pub fn new(mode: DeliveryMode) -> Self {
        Self {
            mode,
            window_start_ms: 0,
            per_key: HashMap::new(),
            delivered_events: 0,
            collapsed_events: 0,
        }
    }

    pub fn observe(
        &mut self,
        now_ms: u64,
        transition: AppliedTransition,
    ) -> Vec<AppliedTransition> {
        match &self.mode {
            DeliveryMode::EveryEvent => {
                self.delivered_events += 1;
                vec![transition]
            }
            DeliveryMode::LatestOnly { flush_ms } => {
                if self.per_key.is_empty() {
                    self.window_start_ms = now_ms;
                }
                let key = transition_key(&transition).to_string();
                if self.per_key.contains_key(&key) {
                    self.collapsed_events += 1;
                }
                self.per_key.insert(key, transition);
                if now_ms.saturating_sub(self.window_start_ms) >= *flush_ms {
                    self.flush()
                } else {
                    vec![]
                }
            }
        }
    }

    pub fn flush(&mut self) -> Vec<AppliedTransition> {
        let out: Vec<_> = self.per_key.drain().map(|(_, v)| v).collect();
        self.delivered_events += out.len() as u64;
        self.window_start_ms = 0;
        out
    }
}

fn transition_key(t: &AppliedTransition) -> &str {
    match t {
        AppliedTransition::Upsert { key, .. } | AppliedTransition::Remove { key, .. } => key,
    }
}

/// Virtual clock for deterministic V14-style flush boundaries.
#[derive(Debug, Clone, Copy, Default)]
pub struct VirtualClock {
    now_ms: u64,
}

impl VirtualClock {
    pub fn new() -> Self {
        Self { now_ms: 0 }
    }

    pub fn now_ms(&self) -> u64 {
        self.now_ms
    }

    pub fn advance(&mut self, delta_ms: u64) {
        self.now_ms = self.now_ms.saturating_add(delta_ms);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RemovalReason;

    #[test]
    fn oof_removal_survives_coalesce() {
        let mut eng = ConflationEngine::new(DeliveryMode::LatestOnly { flush_ms: 50 });
        eng.observe(
            0,
            AppliedTransition::Upsert {
                key: "K".into(),
                version: 1,
                filled: 1,
                full: true,
            },
        );
        eng.observe(
            10,
            AppliedTransition::Remove {
                key: "K".into(),
                version: 2,
                reason: RemovalReason::FilterExit,
            },
        );
        let out = eng.flush();
        assert_eq!(out.len(), 1);
        assert!(matches!(out[0], AppliedTransition::Remove { .. }));
    }
}
