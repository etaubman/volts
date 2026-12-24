//! Volts broker library: WebSocket ingress, SOW engine, admin HTTP, optional durability, and demo cold-start.
//!
//! Primary types: [`BrokerConfig`], [`BrokerRuntime`], [`TopicRegistry`], [`Engine`].
//! Operator demo profile: [`demo`] (`--demo` / `VOLTS_DEMO=1`).
//! Wave 10 health probes: `/healthz`, `/livez`, `/readyz`, `/startupz`; Backend Monitor: `/admin/v1/monitor`.
//!
//! Protocol and SOW semantics: `docs/wire-examples.md` in the repository tree.

pub mod ack;
pub mod ack_stream;
pub mod admin_multi_agent;
mod admin_read;
pub mod ai_wiring;
pub mod auth;
pub mod bookmarks;
pub mod chaos_inject;
mod checkpoint_policy;
mod cluster;
mod config;
mod conflation;
pub mod demo;
mod disk_stats_cache;
mod doc;
mod durable_lane;
mod durable_service;
mod engine;
pub mod fastpath;
mod frame;
pub mod join_feed;
mod metrics;
pub mod metrics_scrape;
pub mod monitor_snapshot;
mod persist;
mod reader_isolation;
pub mod replica_lag;
pub mod replication;
mod routing;
pub mod safety_gate;
pub mod server;
mod service_state;
mod sow_index;
pub mod startup_banner;
pub mod startup_diag;
mod subscriber_delivery;
mod sync;
mod topic_registry;
pub mod transport;
mod view_build;
pub mod wal_lane;
mod wal_sync;
pub mod ws_io;

pub use durable_lane::DurableLane;
pub use durable_service::{load_service_snapshot, persist_service_snapshot, DerivedStreamState};
pub use reader_isolation::ReaderIsolation;

mod conformance_v03;
pub use conformance_v03::verify_v03;

pub use checkpoint_policy::CheckpointPolicy;
pub use cluster::{acquire_data_dir_lock, ClusterConfig, ClusterLeadership, LeaderRecord};
pub use config::BrokerConfig;
pub use demo::DemoConfig;
pub use disk_stats_cache::{DiskStatsCache, DiskStatsSnapshot};
pub use engine::{
    Bookmark, ConflationOptions, Engine, PendingFrame, ReplayCursor, ReplayPage, SharedEngine,
    SnapshotScan, SubscribeOptions, MAX_TOPIC_SUBSCRIPTIONS, SNAPSHOT_CHUNK_ROWS,
};
pub use frame::{OutFrame, OPCODE_CLOSE, OPCODE_PONG, OPCODE_TEXT};
pub use metrics::{CounterSnapshot, Counters, SlowClientCounters};
pub use metrics_scrape::collect_counter_snapshot;
pub use server::{await_os_shutdown, BrokerInitError, BrokerRuntime};
pub use subscriber_delivery::{DeliverySink, HoldBudget, SlowClientAction, SlowClientPolicy};
pub use topic_registry::TopicRegistry;
pub use ws_io::{FrameClass, WsOut};

/// Log filter for the broker: `RUST_LOG` plus caps that keep credentials out of logs.
/// tungstenite traces every handshake request (with its `Authorization` header) and
/// every received message (with `HELLO` tokens), so it never logs below `debug`.
pub fn log_filter() -> tracing_subscriber::EnvFilter {
    let mut filter = tracing_subscriber::EnvFilter::from_default_env();
    for directive in [
        "volts_broker=info",
        "tungstenite=debug",
        "tokio_tungstenite=debug",
    ] {
        if let Ok(d) = directive.parse() {
            filter = filter.add_directive(d);
        }
    }
    filter
}
