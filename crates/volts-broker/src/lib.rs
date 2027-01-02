//! Volts serves keyed documents and live changes over a JSON WebSocket session.
//!
//! # Following a write
//!
//! 1. [`server`] authenticates the session and groups consecutive writes to the same
//!    topic. A request ID identifies the reply on this connection.
//! 2. [`TopicRegistry`] resolves the topic. Each [`Engine`] serializes mutations,
//!    assigns offsets and evaluates subscriptions against the old and new rows.
//! 3. [`ack::Ack`] reports the write outcome and the local persistence level. A
//!    subscriber receives its own sequenced change through a [`DeliverySink`].
//!    A client using both paths can observe either frame first.
//!
//! # Hosting a broker
//!
//! [`BrokerConfig::default`] selects a volatile development broker. Construct a
//! [`BrokerRuntime`], create handler state with [`BrokerRuntime::app_state`] and
//! start the client and admin listeners separately. For a durable instance, see
//! [`acquire_data_dir_lock`] and [`BrokerRuntime::new_with_lock`].
//!
//! The repository's `docs/wire-examples.md` follows one order from its snapshot
//! through a filter exit. The [`demo`] module supplies the optional seeded data.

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
pub mod commit_signal;
mod config;
mod conflation;
pub use view_batch::{
    encode_window_group, EncodeRequest, LatestState, LiveLatest, ViewEvent, ViewEventKind, ViewRow,
};
mod defaults;
pub mod demo;
pub mod desk_performance;
mod disk_stats_cache;
mod doc;
mod durable_lane;
mod durable_service;
mod engine;
mod engine_ticker;
pub mod fastpath;
mod frame;
pub mod join_feed;
mod metrics;
pub mod metrics_scrape;
pub mod monitor_snapshot;
#[cfg(feature = "native-codecs")]
mod native;
mod persist;
pub mod plan_identity;
pub mod plan_registry;
mod principal;
mod projection;
mod publish_stage;
pub mod ranked_eval;
mod reader_isolation;
pub mod replica_lag;
pub mod replication;
mod routing;
mod runtime_tuning;
pub mod safety_gate;
pub mod server;
mod service_state;
mod shared_ordered_fanout;
mod sow_index;
pub mod stage_trace;
pub mod startup_banner;
pub mod startup_diag;
mod strict_receipt;
mod subscriber_delivery;
mod subscriber_schedule;
mod sync;
pub mod thread_placement;
mod topic_commit;
mod topic_owner;
mod topic_registry;
mod topic_set;
pub mod view_batch;
pub use defaults::{DEFAULT_TOPIC, DEFAULT_TOPIC_ID, DEPRECATED_TOPIC};
pub mod transport;
mod view_build;
mod view_filter;
mod viewport;
pub mod wal_lane;
mod wal_sync;
mod wal_writer;
mod wire_conflation;
mod wire_pool;
mod ws_inbound;
pub mod ws_io;
pub use ws_inbound::decode_inbound_message;

pub use durable_lane::DurableLane;
pub use durable_service::{load_service_snapshot, persist_service_snapshot, DerivedStreamState};
pub use reader_isolation::ReaderIsolation;

mod conformance_v03;
pub use conformance_v03::verify_v03;

pub use checkpoint_policy::CheckpointPolicy;
pub use cluster::{acquire_data_dir_lock, ClusterConfig, ClusterLeadership, LeaderRecord};
pub use commit_signal::{CommitHead, CommitSignalStats, CommitWakeReceiver};
pub use config::BrokerConfig;
pub use demo::DemoConfig;
pub use desk_performance::DeskPerformanceConfig;
pub use disk_stats_cache::{DiskStatsCache, DiskStatsSnapshot};
pub use engine::{
    Bookmark, ConflationOptions, Engine, PendingFrame, ReplayCursor, ReplayPage, SharedEngine,
    SnapshotScan, SubscribeOptions, MAX_TOPIC_SUBSCRIPTIONS, SNAPSHOT_CHUNK_ROWS,
};
pub use frame::{OutFrame, OPCODE_CLOSE, OPCODE_PONG, OPCODE_TEXT};
pub use metrics::{CounterSnapshot, Counters, SlowClientCounters};
pub use metrics_scrape::collect_counter_snapshot;
pub use server::dx::index::QueryIndex;
pub use server::{await_os_shutdown, BrokerInitError, BrokerRuntime};
pub use subscriber_delivery::{
    DeliverySink, HoldBudget, SessionWireSink, SlowClientAction, SlowClientPolicy,
};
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

mod named_queues;
pub use named_queues::QueueSpec;

mod manifest;
mod read_fields;
pub use read_fields::ReadFields;
