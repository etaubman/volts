//! Hot-path instrumentation and portable reference interfaces (Addendum 01, F0–F3).
//!
//! Optimized engine paths in later phases plug into these hooks; scan interpreters and
//! bounded channels remain the oracle/fallback.

mod alloc;
mod queue;
mod reference;

pub use alloc::{AllocationSnapshot, AllocationStats};
pub use queue::{QueueSnapshot, QueueTelemetry};
pub use reference::{
    ExpressionEngine, FilterEvaluator, PortableFilterScan, StateMutationApplicator, TestHooks,
    TriBool,
};

/// Combined telemetry export shape for `/metrics` (Prometheus-oriented counters).
#[derive(Debug, Clone, serde::Serialize)]
pub struct InstrumentationSnapshot {
    pub allocation: AllocationSnapshot,
    pub queues: QueueSnapshot,
}

impl InstrumentationSnapshot {
    pub fn capture(alloc: &AllocationStats, queues: &QueueTelemetry) -> Self {
        Self {
            allocation: alloc.snapshot(),
            queues: queues.snapshot(),
        }
    }
}
