//! Deterministic p50–p99–p99.9 telemetry on Volts hot-path stages (Wave 9).

use serde::Serialize;
use std::time::{Duration, Instant};

use crate::alloc::{
    assert_zero_heap_on_thread, measure_on_thread, measured_thread_allocator_active,
    MeasuredThreadSnapshot,
};

use super::latency_budget::{percentiles_us, LatencyPercentiles};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HotPathStage {
    Publish,
    SowUpsert,
    FanOut,
    AgentBusDispatch,
}

/// Enforces the zero-allocation gate for a stage sample when heap measurement is linked.
#[cfg_attr(not(test), allow(dead_code))]
pub fn assert_stage_zero_heap(
    sample: &MeasuredThreadSnapshot,
    stage: HotPathStage,
) -> Result<(), String> {
    if !measured_thread_allocator_active() {
        return Ok(());
    }
    assert_zero_heap_on_thread(sample).map_err(|e| format!("{stage:?} {e}"))
}

#[derive(Debug, Default)]
pub struct StageRecorder {
    samples_ns: Vec<u64>,
}

impl StageRecorder {
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            samples_ns: Vec::with_capacity(cap),
        }
    }

    pub fn record(&mut self, d: Duration) {
        self.samples_ns.push(d.as_nanos() as u64);
    }

    /// Times one hot-path closure, records latency, and returns measured-thread heap usage when the
    /// counting allocator is active in the current binary.
    pub fn record_measured<F>(&mut self, f: F) -> MeasuredThreadSnapshot
    where
        F: FnOnce(),
    {
        let start = Instant::now();
        let (_, heap) = measure_on_thread(f);
        self.record(start.elapsed());
        heap
    }

    pub fn record_instant(&mut self, start: Instant) {
        self.record(start.elapsed());
    }

    pub fn snapshot(&mut self) -> LatencyPercentiles {
        percentiles_us(&mut self.samples_ns)
    }

    pub fn len(&self) -> usize {
        self.samples_ns.len()
    }

    pub fn is_empty(&self) -> bool {
        self.samples_ns.is_empty()
    }
}

#[derive(Debug, Default, Serialize)]
pub struct HotPathTelemetry {
    pub publish: LatencyPercentiles,
    pub sow_upsert: LatencyPercentiles,
    pub fan_out: LatencyPercentiles,
    pub agent_bus_dispatch: LatencyPercentiles,
}

#[derive(Debug, Default)]
pub struct HotPathTelemetryBuilder {
    publish: StageRecorder,
    sow_upsert: StageRecorder,
    fan_out: StageRecorder,
    agent_bus_dispatch: StageRecorder,
}

impl HotPathTelemetryBuilder {
    pub fn with_sample_budget(per_stage: usize) -> Self {
        Self {
            publish: StageRecorder::with_capacity(per_stage),
            sow_upsert: StageRecorder::with_capacity(per_stage),
            fan_out: StageRecorder::with_capacity(per_stage),
            agent_bus_dispatch: StageRecorder::with_capacity(per_stage),
        }
    }

    pub fn recorder(&mut self, stage: HotPathStage) -> &mut StageRecorder {
        match stage {
            HotPathStage::Publish => &mut self.publish,
            HotPathStage::SowUpsert => &mut self.sow_upsert,
            HotPathStage::FanOut => &mut self.fan_out,
            HotPathStage::AgentBusDispatch => &mut self.agent_bus_dispatch,
        }
    }

    pub fn finish(&mut self) -> HotPathTelemetry {
        HotPathTelemetry {
            publish: self.publish.snapshot(),
            sow_upsert: self.sow_upsert.snapshot(),
            fan_out: self.fan_out.snapshot(),
            agent_bus_dispatch: self.agent_bus_dispatch.snapshot(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fastpath::{FastRoute, FixedSchemaMessage};
    use std::hint::black_box;

    #[test]
    fn record_measured_hot_path_passes_zero_heap_gate() {
        let mut route = FastRoute::new(32);
        for i in 0..32 {
            let _ = route.route_one(&FixedSchemaMessage::encode(i));
        }
        let mut recorder = StageRecorder::with_capacity(4);
        let heap = recorder.record_measured(|| {
            for i in 0..256 {
                route
                    .route_one(&FixedSchemaMessage::encode(i % 32))
                    .unwrap();
            }
        });
        assert_stage_zero_heap(&heap, HotPathStage::Publish).unwrap();
        assert_eq!(recorder.len(), 1);
    }

    #[test]
    fn record_measured_detects_injected_allocation() {
        let mut recorder = StageRecorder::with_capacity(1);
        let heap = recorder.record_measured(|| {
            let _ = black_box(Box::new(7u64));
        });
        assert!(heap.allocations > 0);
        assert!(assert_stage_zero_heap(&heap, HotPathStage::FanOut).is_err());
    }
}
