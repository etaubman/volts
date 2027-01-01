use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use volts_model::VoltsMemoryProfile;
use volts_policy::{RuntimeProfile, RuntimeProfileConfig};

use crate::checkpoint_policy::CheckpointPolicy;
use crate::cluster::ClusterLeadership;

fn loopback_addr(port: u16) -> SocketAddr {
    format!("127.0.0.1:{port}")
        .parse()
        .expect("literal loopback address")
}

/// Broker listen addresses, retention, replication, auth/TLS, and optional [`crate::demo::DemoConfig`].
///
/// Construct defaults then call [`BrokerConfig::with_profile`] and
/// [`BrokerConfig::apply_memory_profile`]. Validate with [`BrokerConfig::validate_profile`]
/// before starting [`crate::BrokerRuntime`].
#[derive(Clone)]
pub struct BrokerConfig {
    pub ws_bind: SocketAddr,
    pub admin_bind: SocketAddr,
    pub generation: String,
    pub topic_name: String,
    pub topic_id: String,
    pub hello_timeout_secs: u64,
    pub volatile_retention_entries: usize,
    /// SOW key cap per topic (`0` uses `volatile_retention_entries`).
    pub sow_max_keys: usize,
    pub delivery_queue_capacity: usize,
    pub static_ui_dir: Option<PathBuf>,
    pub runtime: RuntimeProfileConfig,
    pub data_dir: Option<PathBuf>,
    pub cluster: Option<ClusterLeadership>,
    pub disk_pressure: Arc<AtomicBool>,
    pub checkpoint_policy: CheckpointPolicy,
    pub memory: VoltsMemoryProfile,
    /// Follow this primary as a replica.
    pub replication: Option<crate::replication::ReplicationConfig>,
    /// Acknowledge durable publishes only after one replica confirms them in its journal
    /// file (written, not necessarily fsynced), waiting at most
    /// this long (`None`: asynchronous replication).
    pub replication_sync_ack: Option<std::time::Duration>,
    /// A connected replica that is behind and acknowledges no progress this long is
    /// reported as stalled by metrics, replication status and `/readyz`.
    pub replica_stall_after: std::time::Duration,
    /// Slow-consumer policy for subscriptions that do not set `slowClient`.
    pub slow_client: crate::subscriber_delivery::SlowClientPolicy,
    /// Bytes one topic's subscriptions may hold behind full session queues (`0`: unbounded).
    pub topic_hold_max_bytes: usize,
    /// Topic whose rows feed the live join's right side (empty: no right side).
    pub join_right_topic: String,
    /// Topics whose live views are built before the broker reports ready. Other topics
    /// build theirs, beside their live commits, when a view is first asked for.
    pub live_view_topics: Vec<String>,
    /// Principals that seed live auth (`--auth-file`); `None` leaves auth off until an
    /// admin configures a principal.
    pub auth_principals: Option<Vec<volts_policy::PrincipalSpec>>,
    /// Auth file the principals came from; reloaded on change or by
    /// `POST /admin/v1/auth/reload`.
    pub auth_file: Option<PathBuf>,
    pub query_indexes: Vec<crate::QueryIndex>,
    /// Per-principal read projections loaded by the operator at startup.
    pub read_fields: Vec<crate::ReadFields>,
    /// Explicit operator opt-in. Sidecars never come from a session.
    pub codec_registry: bool,
    pub codec_layouts: Vec<Vec<u8>>,
    pub enable_protobuf: bool,
    /// Separate, incompatible data root for journaled native topics.
    pub native_data_dir: Option<PathBuf>,
    pub native_read_only: bool,
    pub create_native_root: bool,
    pub native_mixed: bool,
    pub native_no_bind: bool,
    pub topic_manifests: Vec<Arc<volts_schema::manifest::Compiled>>,
    /// Retain an exact in-process commit-time prefix for historical reads.
    pub exact_history: bool,
    /// Admit single-partition transactions and negotiate atomic WAL replication.
    pub transactions: bool,
    /// Operator declarations of durable standalone queues, empty by default.
    pub work_queues: Vec<crate::QueueSpec>,
    /// TLS on the client (WebSocket) listener; `None` serves plain TCP.
    pub tls: Option<crate::transport::TlsFiles>,
    /// Bounds on the TLS handshake and on reading request headers.
    pub transport_timeouts: crate::transport::Timeouts,
    /// How often the TLS and auth files are checked for changes (`None`: admin reload only).
    pub reload_poll: Option<std::time::Duration>,
    /// Bearer token required on `/admin/*` and `/replication/*`; replicas present it to
    /// their primary. `None` leaves the admin listener open.
    pub admin_token: Option<crate::auth::AdminToken>,
    /// Cold-start AI showcase profile (`--demo`).
    pub demo: Option<crate::demo::DemoConfig>,
    /// Desk Performance switches. Every field defaults off.
    pub desk_performance: crate::desk_performance::DeskPerformanceConfig,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            ws_bind: loopback_addr(9000),
            admin_bind: loopback_addr(9100),
            generation: "g1".into(),
            topic_name: crate::defaults::DEFAULT_TOPIC.into(),
            topic_id: crate::defaults::DEFAULT_TOPIC_ID.into(),
            hello_timeout_secs: 5,
            volatile_retention_entries: 100_000,
            sow_max_keys: 0,
            delivery_queue_capacity: 16,
            static_ui_dir: None,
            runtime: RuntimeProfileConfig::dev_defaults(),
            data_dir: None,
            cluster: None,
            disk_pressure: Arc::new(AtomicBool::new(false)),
            checkpoint_policy: CheckpointPolicy::default(),
            memory: VoltsMemoryProfile::ci_defaults(),
            replication: None,
            replication_sync_ack: None,
            replica_stall_after: crate::replica_lag::DEFAULT_STALL_AFTER,
            slow_client: Default::default(),
            topic_hold_max_bytes: crate::subscriber_delivery::DEFAULT_TOPIC_HOLD_BYTES,
            join_right_topic: crate::join_feed::DEFAULT_JOIN_RIGHT_TOPIC.into(),
            live_view_topics: Vec::new(),
            auth_principals: None,
            auth_file: None,
            query_indexes: Vec::new(),
            read_fields: Vec::new(),
            codec_registry: false,
            codec_layouts: Vec::new(),
            enable_protobuf: false,
            native_data_dir: None,
            native_read_only: false,
            create_native_root: false,
            native_mixed: false,
            native_no_bind: false,
            topic_manifests: Vec::new(),
            exact_history: false,
            transactions: false,
            work_queues: Vec::new(),
            tls: None,
            transport_timeouts: crate::transport::Timeouts::default(),
            reload_poll: Some(std::time::Duration::from_secs(2)),
            admin_token: None,
            demo: None,
            desk_performance: crate::desk_performance::DeskPerformanceConfig::default(),
        }
    }
}

impl BrokerConfig {
    /// Map the deprecated `orders` alias onto the configured default topic.
    pub fn canonicalize_deprecated_topics(&mut self) {
        let default = self.topic_name.clone();
        let rewrite = |name: &mut String| {
            if crate::defaults::is_deprecated_topic_alias(name, &default) {
                *name = default.clone();
            }
        };
        for index in &mut self.query_indexes {
            rewrite(&mut index.topic);
        }
        for rule in &mut self.read_fields {
            rewrite(&mut rule.topic);
        }
        if let Some(principals) = &mut self.auth_principals {
            for principal in principals {
                for topic in &mut principal.topics {
                    rewrite(topic);
                }
            }
        }
    }

    pub fn effective_sow_max_keys(&self) -> usize {
        match self.sow_max_keys {
            0 => self.volatile_retention_entries,
            n => n,
        }
    }

    /// Check the selected policy settings. Opening the actual TLS files,
    /// principal store and durable partition happens separately at startup.
    pub fn validate_profile(&self) -> Result<(), Vec<String>> {
        self.runtime.validate()
    }

    /// Select runtime defaults. Supply listener credentials separately and
    /// apply explicit capacity overrides after choosing the profile.
    pub fn with_profile(mut self, profile: RuntimeProfile) -> Self {
        let dev_profile = profile == RuntimeProfile::Dev;
        self.runtime = match profile {
            RuntimeProfile::Dev => RuntimeProfileConfig::dev_defaults(),
            RuntimeProfile::ProdHardened => RuntimeProfileConfig::prod_defaults(),
        };
        if dev_profile && self.volatile_retention_entries == 100_000 {
            // Dev / soak: bound volatile replay and keyed SOW (CI defaults from memory profile).
            self.volatile_retention_entries = self.memory.volatile_retention_entries;
        }
        if self.delivery_queue_capacity == 16 {
            self.delivery_queue_capacity = self.memory.delivery_queue_capacity;
        }
        self
    }

    /// Set retention, key count and queue capacity together. This overwrites
    /// earlier values for those three limits.
    pub fn apply_memory_profile(mut self, memory: VoltsMemoryProfile) -> Self {
        self.memory = memory;
        self.volatile_retention_entries = memory.volatile_retention_entries;
        self.sow_max_keys = memory.volatile_retention_entries;
        self.delivery_queue_capacity = memory.delivery_queue_capacity;
        self
    }
}
