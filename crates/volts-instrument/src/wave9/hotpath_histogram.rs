//! Deterministic p50–p99–p99.9 telemetry on VOLTS hot-path stages (Wave 9).

use serde::Serialize;
use std::time::{Duration, Instant};

use super::latency_budget::{percentiles_us, LatencyPercentiles};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HotPathStage {
    Publish,
    SowUpsert,
    FanOut,
    AgentBusDispatch,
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
