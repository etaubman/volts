//! Hot-path instrumentation and portable reference interfaces (Addendum 01, F0–F3).
//!
//! Optimized engine paths in later phases plug into these hooks; scan interpreters and
//! bounded channels remain the oracle/fallback.

mod alloc;
mod channel;
mod fastpath;
mod publish_pipeline;
mod queue;
mod reference;
mod topology;
pub mod wave9;

pub use publish_pipeline::{
    finish_thread_histograms, pipeline_recording_enabled, record_stage, record_stage_instant,
    PipelineIdentityRecord, PipelineSample, PipelineTelemetry, PublishPipelineStage,
    PublishPipelineTelemetry,
};

pub use alloc::{
    measure_on_thread, AllocationSnapshot, AllocationStats, MeasuredThreadAllocator,
    MeasuredThreadSnapshot,
};
pub use channel::{MpscBounded, SpscRing};
pub use fastpath::{verify_x01, FastRoute, FixedSchemaMessage, PayloadPool};
pub use queue::{QueueSnapshot, QueueTelemetry};
pub use reference::{
    ExpressionEngine, FilterEvaluator, PortableFilterScan, StateMutationApplicator, TestHooks,
    TriBool,
};
pub use topology::{
    discover_cpu_layout, discover_topology, pin_thread_to_cpu, verify_x02, CpuLayout,
    LatencyHistogram, LogicalCpuInfo, PhysicalCoreId, TopologySnapshot,
};

pub fn verify_x03() -> anyhow::Result<()> {
    channel::verify_x03()
}

/// Combined telemetry export shape for `/metrics` (Prometheus-oriented counters).
#[derive(Debug, Clone, serde::Serialize)]
pub struct InstrumentationSnapshot {
    /// `None` when the process does not measure its allocator, which is not the same as
    /// having allocated nothing.
    pub allocation: Option<AllocationSnapshot>,
    pub queues: QueueSnapshot,
}

impl InstrumentationSnapshot {
    pub fn capture(alloc: Option<&AllocationStats>, queues: &QueueTelemetry) -> Self {
        Self {
            allocation: alloc.map(AllocationStats::snapshot),
            queues: queues.snapshot(),
        }
    }
}
