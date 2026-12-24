//! Cold-start demo profile: deterministic AI + `td.*` showcase seeding, reset, telemetry, chaos drill.

mod chaos;
pub mod golden;
mod snapshot;
mod telemetry;

pub use chaos::{ChaosDrillPhase, ChaosDrillReport};
pub use snapshot::{
    ai_sow_topic_names, demo_td_topic_names, seed_showcase_snapshot, wave6_ai_topic_names,
    wipe_topic_volatile_state, DEMO_ADMIN_BIND, DEMO_WS_BIND,
};
pub use telemetry::DemoTelemetry;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use serde::Serialize;
use serde_json::{json, Value};
use tokio::sync::Mutex;

use crate::metrics::Counters;
use crate::topic_registry::TopicRegistry;

/// Static demo bind points (control-plane compose topology).
pub const DEFAULT_DEMO_WS: &str = DEMO_WS_BIND;
pub const DEFAULT_DEMO_ADMIN: &str = DEMO_ADMIN_BIND;

#[derive(Debug, Clone, Copy)]
pub struct DemoConfig {
    pub seed: u64,
}

impl DemoConfig {
    pub const DEFAULT_SEED: u64 = 42;
}

#[derive(Debug)]
pub struct DemoState {
    pub config: DemoConfig,
    pub started_at: Instant,
    pub telemetry: DemoTelemetry,
    chaos: chaos::ChaosDrillState,
    ai_ingest_total: AtomicU64,
    sample_lock: Mutex<Instant>,
}

impl DemoState {
    pub fn new(config: DemoConfig) -> Arc<Self> {
        Arc::new(Self {
            config,
            started_at: Instant::now(),
            telemetry: DemoTelemetry::default(),
            chaos: chaos::ChaosDrillState::default(),
            ai_ingest_total: AtomicU64::new(0),
            sample_lock: Mutex::new(Instant::now()),
        })
    }

    pub fn note_ai_ingest(&self, rows: u64) {
        self.ai_ingest_total.fetch_add(rows, Ordering::Relaxed);
    }

    pub fn chaos_phase(&self) -> ChaosDrillPhase {
        self.chaos.phase()
    }

    pub async fn run_chaos(&self, phase: ChaosDrillPhase) -> ChaosDrillReport {
        self.chaos.apply(phase).await
    }
}

/// One-shot demo profile: loopback ports, in-memory broker, no external deps.
pub fn apply_demo_profile(config: &mut crate::config::BrokerConfig, seed: u64) {
    config.ws_bind = DEFAULT_DEMO_WS.parse().expect("demo ws parse");
    config.admin_bind = DEFAULT_DEMO_ADMIN.parse().expect("demo admin parse");
    config.data_dir = None;
    config.replication = None;
    config.cluster = None;
    config.reload_poll = None;
    config.generation = format!("demo-g-{seed}");
    config.demo = Some(DemoConfig { seed });
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadyzBody {
    pub status: &'static str,
    pub uptime_ms: u64,
    pub sow_topic_count: u64,
    pub active_subscribers: u64,
    pub ai_topic_ingest_rate: f64,
    pub demo_seed: u64,
    /// Role, epoch and stalled replicas (see `ReplicationState::readiness`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replication: Option<serde_json::Value>,
}

pub async fn build_readyz(
    topics: &TopicRegistry,
    demo: &DemoState,
    subscribers: u64,
) -> ReadyzBody {
    let topic_names = topics.list_topics().await;
    let ai_rate = demo.ai_ingest_rate().await;
    ReadyzBody {
        status: "ready",
        uptime_ms: demo.started_at.elapsed().as_millis() as u64,
        sow_topic_count: topic_names.len() as u64,
        active_subscribers: subscribers,
        ai_topic_ingest_rate: ai_rate,
        demo_seed: demo.config.seed,
        replication: None,
    }
}

impl DemoState {
    async fn ai_ingest_rate(&self) -> f64 {
        let mut guard = self.sample_lock.lock().await;
        let elapsed = guard.elapsed().as_secs_f64().max(1e-3);
        let total = self.ai_ingest_total.load(Ordering::Relaxed) as f64;
        let rate = total / elapsed;
        *guard = Instant::now();
        self.ai_ingest_total.store(0, Ordering::Relaxed);
        rate
    }
}

/// Wipe volatile SOW on every opened topic and publish the canonical showcase snapshot.
pub async fn reset_demo_showcase(
    topics: &TopicRegistry,
    counters: &Counters,
    demo: &DemoState,
) -> anyhow::Result<Value> {
    let names = topics.list_topics().await;
    for name in &names {
        let eng = topics.engine_for(Some(name)).await?;
        let mut guard = eng.write().await;
        wipe_topic_volatile_state(&mut guard)?;
    }
    for name in ai_sow_topic_names()
        .iter()
        .chain(wave6_ai_topic_names().iter())
        .chain(demo_td_topic_names().iter())
    {
        topics.engine_for(Some(name)).await?;
    }
    let seeded = seed_showcase_snapshot(topics, demo.config.seed).await?;
    demo.note_ai_ingest(seeded.ai_rows);
    demo.telemetry
        .record_seed(topics, counters, seeded.ai_rows)
        .await;
    Ok(json!({
        "status": "RESET",
        "seed": demo.config.seed,
        "topicsSeeded": seeded.topics,
        "rowsPublished": seeded.total_rows,
    }))
}

pub async fn seed_demo_showcase(
    topics: &TopicRegistry,
    counters: &Counters,
    demo: &DemoState,
) -> anyhow::Result<()> {
    let out = reset_demo_showcase(topics, counters, demo).await?;
    tracing::info!(target: "volts_broker::demo", ?out, "demo showcase seeded");
    Ok(())
}

pub async fn telemetry_json(
    topics: &TopicRegistry,
    demo: &DemoState,
    counters: &crate::metrics::Counters,
) -> Value {
    demo.telemetry.snapshot(topics, counters).await
}

pub async fn chaos_drill(
    topics: &TopicRegistry,
    counters: &Counters,
    demo: &DemoState,
    phase: ChaosDrillPhase,
) -> anyhow::Result<ChaosDrillReport> {
    let report = demo.run_chaos(phase).await;
    if phase == ChaosDrillPhase::Resume {
        reset_demo_showcase(topics, counters, demo).await?;
    } else if phase == ChaosDrillPhase::Pause {
        let engines = topics.all_engines().await;
        for eng in engines {
            let mut guard = eng.write().await;
            guard.bump_generation(format!("chaos-{}", uuid::Uuid::new_v4()));
        }
    }
    Ok(report)
}
