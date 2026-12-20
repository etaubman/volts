//! Volts R1 broker library (ingress, session negotiation, health).

mod checkpoint_policy;
mod cluster;
mod config;
mod durable_lane;
mod durable_service;
mod engine;
mod fastpath;
mod metrics;
mod persist;
mod reader_isolation;
mod routing;
pub mod server;
mod service_state;
mod topic_registry;

pub use durable_lane::DurableLane;
pub use durable_service::{load_service_snapshot, persist_service_snapshot, DerivedStreamState};
pub use reader_isolation::ReaderIsolation;

mod conformance_v03;
pub use conformance_v03::verify_v03;

pub use checkpoint_policy::CheckpointPolicy;
pub use cluster::{acquire_data_dir_lock, ClusterConfig, ClusterLeadership, LeaderRecord};
pub use config::BrokerConfig;
pub use engine::{Engine, SharedEngine};
pub use metrics::{CounterSnapshot, Counters};
pub use server::{BrokerInitError, BrokerRuntime};
pub use topic_registry::TopicRegistry;
