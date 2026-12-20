use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use volts_policy::{RuntimeProfile, RuntimeProfileConfig};

use crate::checkpoint_policy::CheckpointPolicy;
use crate::cluster::ClusterLeadership;

#[derive(Clone)]
pub struct BrokerConfig {
    pub ws_bind: SocketAddr,
    pub admin_bind: SocketAddr,
    pub generation: String,
    pub topic_name: String,
    pub topic_id: String,
    pub hello_timeout_secs: u64,
    pub volatile_retention_entries: usize,
    pub delivery_queue_capacity: usize,
    pub static_ui_dir: Option<PathBuf>,
    pub runtime: RuntimeProfileConfig,
    pub data_dir: Option<PathBuf>,
    pub cluster: Option<ClusterLeadership>,
    pub disk_pressure: Arc<AtomicBool>,
    pub checkpoint_policy: CheckpointPolicy,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            ws_bind: "127.0.0.1:9000".parse().expect("parse"),
            admin_bind: "127.0.0.1:9100".parse().expect("parse"),
            generation: "g1".into(),
            topic_name: "orders".into(),
            topic_id: "orders-fixture".into(),
            hello_timeout_secs: 5,
            volatile_retention_entries: 100_000,
            delivery_queue_capacity: 16,
            static_ui_dir: None,
            runtime: RuntimeProfileConfig::dev_defaults(),
            data_dir: None,
            cluster: None,
            disk_pressure: Arc::new(AtomicBool::new(false)),
            checkpoint_policy: CheckpointPolicy::default(),
        }
    }
}

impl BrokerConfig {
    pub fn validate_profile(&self) -> Result<(), Vec<String>> {
        self.runtime.validate()
    }

    pub fn with_profile(mut self, profile: RuntimeProfile) -> Self {
        self.runtime = match profile {
            RuntimeProfile::Dev => RuntimeProfileConfig::dev_defaults(),
            RuntimeProfile::ProdHardened => RuntimeProfileConfig::prod_defaults(),
        };
        self
    }
}
