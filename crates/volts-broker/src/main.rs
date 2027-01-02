// Process startup for the standalone broker.
//
// Resolve deployment settings and acquire the data-directory lock before
// opening the engine. Both listeners share one runtime and readiness flag.
// The command-line entry point also coordinates OS shutdown and the final
// durable checkpoint pass.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use clap::Parser;
use volts_broker::{
    acquire_data_dir_lock, BrokerConfig, BrokerRuntime, CheckpointPolicy, ClusterConfig,
    ClusterLeadership,
};
use volts_model::VoltsMemoryProfile;
use volts_policy::RuntimeProfile;

// Fan-out allocates a frame on a publishing worker and can release it on
// a different subscriber worker. Cross-thread frees are a significant part
// of the allocator workload under sustained delivery.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser)]
#[command(
    name = "volts-broker",
    about = "Volts broker (voltsd binary is the same entrypoint)"
)]
struct Cli {
    #[arg(long, default_value = "127.0.0.1:9000")]
    ws_bind: String,
    #[arg(long, default_value = "127.0.0.1:9100")]
    admin_bind: String,
    #[arg(long, default_value = "dev")]
    profile: String,
    #[arg(long)]
    data_dir: Option<std::path::PathBuf>,
    #[arg(long)]
    cluster_dir: Option<std::path::PathBuf>,
    #[arg(long, default_value_t = 1)]
    cluster_node_id: u32,
    #[arg(long, default_value_t = 30)]
    checkpoint_interval_secs: u64,
    #[arg(long, default_value_t = 5000)]
    checkpoint_every_commits: u64,
    #[arg(long, default_value_t = 2)]
    checkpoint_retain: usize,
    /// High-memory sizing: `desktop-8g` (or set `VOLTS_MEMORY_BUDGET_MB`).
    #[arg(long, value_name = "NAME")]
    memory_profile: Option<String>,
    /// Run as a replica of this primary admin endpoint (`ws://host:port`; or
    /// `VOLTS_REPLICATE_FROM`).
    #[arg(long, value_name = "URL")]
    replicate_from: Option<String>,
    /// Promote this replica automatically after the primary has been unreachable this
    /// long (or `VOLTS_PROMOTE_AFTER_MS`). Off by default: without a quorum an automatic
    /// promotion can split-brain when the primary is only partitioned away.
    #[arg(long, value_name = "MS")]
    promote_after_ms: Option<u64>,
    /// Acknowledge durable publishes only after one replica has applied them and written
    /// them to its journal file (or `VOLTS_REPLICATION_SYNC_ACK=1`). Neither side has
    /// necessarily fsynced yet: the write survives losing either process or machine, not
    /// both losing power within the flush interval. Replicas must run with `--data-dir`.
    /// Publishes that no replica confirms in time get `REPLICATION_TIMEOUT`. Off by default
    /// (asynchronous replication).
    #[arg(long)]
    replication_sync_ack: bool,
    /// How long a sync-ack publish waits for a replica (or `VOLTS_REPLICATION_SYNC_TIMEOUT_MS`).
    #[arg(long, value_name = "MS", default_value_t = 1000)]
    replication_sync_timeout_ms: u64,
    /// Report a connected replica as stalled once it is behind and has acknowledged no
    /// progress for this long (or `VOLTS_REPLICA_STALL_AFTER_MS`).
    #[arg(long, value_name = "MS", default_value_t = 5000)]
    replica_stall_after_ms: u64,
    /// Require token authentication for every session, seeded from this JSON file
    /// (`{"principals": [{"id", "tenant", "roles", "topics", "tokens"}]}`; or
    /// `VOLTS_AUTH_FILE`). With `--data-dir`, later admin changes and revocations persist
    /// there and win over the file on restart.
    #[arg(long, value_name = "PATH")]
    auth_file: Option<std::path::PathBuf>,
    /// Read-only operator definitions for per-topic application query indexes.
    #[arg(long, value_name = "FILE")]
    query_indexes: Option<std::path::PathBuf>,
    /// Per-principal field allowlists for application reads, requires application authentication.
    #[arg(long, value_name = "FILE")]
    read_fields: Option<std::path::PathBuf>,
    /// Record exact server commit times for retained offsets eligible for history.
    #[arg(long)]
    exact_history: bool,
    /// Allow local transactions and atomic WAL shipping to upgraded durable replicas.
    #[arg(long)]
    transactions: bool,
    /// Reserve independent-topic publish. Off by default. Does not advertise the capability until the mode works.
    #[arg(long)]
    multi_topic_publish: bool,
    /// Reserve event-driven DX wakeups. Off by default. Does not change the 20 ms poll until the mode works.
    #[arg(long)]
    dx_commit_wake: bool,
    /// Reserve latest-state viewport batches. Requires --dx-commit-wake. Off by default. Does not advertise the capability until the mode works.
    #[arg(long)]
    dx_view_batches: bool,
    /// Approve one topic for latest-state delivery. Repeat for each topic. Empty means none.
    #[arg(long = "dx-replaceable-topic", value_name = "TOPIC")]
    dx_replaceable_topic: Vec<String>,
    /// Reserve shared live query plans. Requires --dx-commit-wake. Off by default. Does not advertise sharing until the mode works.
    #[arg(long)]
    dx_share_plans: bool,
    /// Compare shared plans without serving shared output. Requires --dx-share-plans. Off by default.
    #[arg(long)]
    dx_plan_shadow: bool,
    /// Read operator-declared named queues and their quotas from this JSON file.
    #[arg(long, value_name = "FILE")]
    work_queues: Option<std::path::PathBuf>,
    /// Bind one topic to a manifest, repeat once per topic.
    #[arg(long, value_name = "FILE")]
    topic_manifest: Vec<std::path::PathBuf>,
    /// Enable native WebSocket profiles for operator-bound topics.
    #[arg(long, requires = "codec_layout")]
    codec_registry: bool,
    /// Versioned layout JSON sidecar for a matching --topic-manifest. Repeat per topic.
    #[arg(long, requires = "codec_registry")]
    codec_layout: Vec<std::path::PathBuf>,
    /// Also accept the experimental Protobuf profile on layouts declaring it.
    #[arg(long, requires = "codec_registry")]
    enable_protobuf: bool,
    /// Dedicated journaled native root. Never point an R2 writer at it.
    #[arg(long, requires = "codec_registry", conflicts_with = "data_dir")]
    native_data_dir: Option<std::path::PathBuf>,
    /// Activate a new, empty native data root. Omit this on restart.
    #[arg(
        long,
        requires = "native_data_dir",
        conflicts_with = "native_read_only"
    )]
    create_native_root: bool,
    /// Allow authorized JSON business access to mapped native topics.
    #[arg(long, requires = "codec_registry")]
    native_mixed: bool,
    /// Suppress native WebSocket negotiation on a recovery reader.
    #[arg(long, requires = "native_read_only")]
    native_no_bind: bool,
    /// Recover existing native state and refuse all native writes.
    #[arg(long, requires = "native_data_dir")]
    native_read_only: bool,
    /// PEM certificate chain for TLS on the WebSocket listener (or `VOLTS_TLS_CERT`);
    /// reloaded when the file changes or on `POST /admin/v1/tls/reload`.
    #[arg(long, value_name = "PATH", requires = "tls_key")]
    tls_cert: Option<std::path::PathBuf>,
    /// PEM private key for `--tls-cert` (or `VOLTS_TLS_KEY`).
    #[arg(long, value_name = "PATH", requires = "tls_cert")]
    tls_key: Option<std::path::PathBuf>,
    /// Seed in-memory AI and td.* topics on the configured WebSocket and admin ports.
    #[arg(long)]
    demo: bool,
    #[arg(long, default_value_t = volts_broker::demo::DemoConfig::DEFAULT_SEED)]
    demo_seed: u64,
}

fn env_u64(key: &str) -> Option<u64> {
    std::env::var(key).ok().and_then(|v| v.parse().ok())
}

fn env_usize(key: &str) -> Option<usize> {
    std::env::var(key).ok().and_then(|v| v.parse().ok())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(volts_broker::log_filter())
        .init();
    let cli = Cli::parse();
    let profile = match cli.profile.as_str() {
        "dev" => RuntimeProfile::Dev,
        "prod" | "hardened" => RuntimeProfile::ProdHardened,
        other => anyhow::bail!("unsupported profile {other}: use dev or prod"),
    };
    let ws_bind = volts_broker::startup_banner::parse_listen_addr("ws_bind", &cli.ws_bind)?;
    let admin_bind =
        volts_broker::startup_banner::parse_listen_addr("admin_bind", &cli.admin_bind)?;
    let demo_mode = cli.demo
        || std::env::var("VOLTS_DEMO")
            .is_ok_and(|v| matches!(v.trim(), "1" | "true" | "on" | "yes"));

    // The directory lock excludes a second writer during recovery as well
    // as normal service. The cluster lease below has a different lifetime
    // and coordinates leadership among nodes with separate data directories.
    let partition_lock = if let Some(ref data_dir) = cli.data_dir {
        Some(acquire_data_dir_lock(data_dir)?)
    } else {
        None
    };

    let cluster = cli.cluster_dir.map(|cluster_dir| {
        ClusterLeadership::new(ClusterConfig {
            cluster_dir,
            node_id: cli.cluster_node_id,
            ws_bind,
            admin_bind,
            can_campaign: cli.data_dir.is_some(),
        })
    });

    if let Some(ref leadership) = cluster {
        leadership.spawn_election_loop();
        for _ in 0..40 {
            if leadership.is_leader() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    let disk_pressure = if std::env::var("VOLTS_DISK_PRESSURE").ok().as_deref() == Some("1") {
        Arc::new(AtomicBool::new(true))
    } else {
        Arc::new(AtomicBool::new(false))
    };

    let memory = memory_profile_from_cli_and_env(cli.memory_profile.as_deref());
    let mut config = BrokerConfig {
        ws_bind,
        admin_bind,
        data_dir: cli.data_dir.clone(),
        cluster,
        disk_pressure,
        checkpoint_policy: CheckpointPolicy {
            interval_secs: env_u64("VOLTS_CHECKPOINT_INTERVAL_SECS")
                .unwrap_or(cli.checkpoint_interval_secs),
            every_commits: env_u64("VOLTS_CHECKPOINT_EVERY_COMMITS")
                .unwrap_or(cli.checkpoint_every_commits),
            retain: env_usize("VOLTS_CHECKPOINT_RETAIN").unwrap_or(cli.checkpoint_retain),
        },
        ..Default::default()
    }
    .apply_memory_profile(memory)
    .with_profile(profile);
    if let Some(n) = env_usize("VOLTS_VOLATILE_RETENTION_ENTRIES") {
        config.volatile_retention_entries = n.max(64);
    }
    if let Some(n) = env_usize("VOLTS_SOW_MAX_KEYS") {
        config.sow_max_keys = n.max(1);
    }
    let has_data_dir = cli.data_dir.is_some();
    if let Err(why) = volts_broker::wal_lane::effective_for_data_dir(has_data_dir) {
        anyhow::bail!("{why}");
    }
    let sync_ack = cli.replication_sync_ack
        || std::env::var("VOLTS_REPLICATION_SYNC_ACK")
            .is_ok_and(|v| matches!(v.trim(), "1" | "true" | "on" | "yes"));
    if let Err(why) = volts_broker::wal_lane::validate_startup_combo(has_data_dir, sync_ack) {
        anyhow::bail!("{why}");
    }
    let startup = volts_broker::startup_diag::collect_startup_diagnostics(has_data_dir);
    volts_broker::startup_diag::log_startup_diagnostics(&startup);

    let replicate_from = cli
        .replicate_from
        .or_else(|| std::env::var("VOLTS_REPLICATE_FROM").ok())
        .filter(|s| !s.is_empty());
    if let Some(primary) = replicate_from {
        if config.cluster.is_some() {
            anyhow::bail!("--replicate-from cannot be combined with --cluster-dir");
        }
        let promote_after = cli
            .promote_after_ms
            .or_else(|| env_u64("VOLTS_PROMOTE_AFTER_MS"))
            .map(std::time::Duration::from_millis);
        config.replication = Some(volts_broker::replication::ReplicationConfig {
            primary,
            promote_after,
        });
    }
    if sync_ack {
        if config.data_dir.is_none() {
            anyhow::bail!(
                "--replication-sync-ack needs --data-dir (only durable topics replicate)"
            );
        }
        let timeout_ms =
            env_u64("VOLTS_REPLICATION_SYNC_TIMEOUT_MS").unwrap_or(cli.replication_sync_timeout_ms);
        config.replication_sync_ack = Some(std::time::Duration::from_millis(timeout_ms.max(1)));
    }
    let stall_ms = env_u64("VOLTS_REPLICA_STALL_AFTER_MS").unwrap_or(cli.replica_stall_after_ms);
    config.replica_stall_after = std::time::Duration::from_millis(stall_ms.max(1));
    if let Ok(v) = std::env::var("VOLTS_SLOW_CLIENT_POLICY") {
        let action = volts_broker::SlowClientAction::parse(&v)
            .ok_or_else(|| anyhow::anyhow!("VOLTS_SLOW_CLIENT_POLICY: unknown policy {v:?}"))?;
        config.slow_client =
            volts_broker::SlowClientPolicy::new(action, env_usize("VOLTS_SLOW_CLIENT_BACKLOG"));
    } else if let Some(backlog) = env_usize("VOLTS_SLOW_CLIENT_BACKLOG") {
        config.slow_client.backlog = backlog;
    }
    if let Some(bytes) = env_usize("VOLTS_TOPIC_HOLD_MAX_BYTES") {
        config.topic_hold_max_bytes = bytes;
    }
    if let Ok(topic) = std::env::var("VOLTS_JOIN_RIGHT_TOPIC") {
        config.join_right_topic = topic.trim().to_string();
    }
    if let Ok(topics) = std::env::var("VOLTS_LIVE_VIEW_TOPICS") {
        config.live_view_topics = topics
            .split(',')
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .map(str::to_string)
            .collect();
    }
    // A profile selects policy defaults. Credentials and listener key
    // material come from explicit files so startup can report read or parse
    // failures before exposing the service.
    config.exact_history = cli.exact_history;
    config.transactions = cli.transactions;
    config.desk_performance.multi_topic_publish = cli.multi_topic_publish;
    config.desk_performance.dx_commit_wake = cli.dx_commit_wake;
    config.desk_performance.dx_view_batches = cli.dx_view_batches;
    config.desk_performance.replaceable_topics = cli.dx_replaceable_topic;
    config.desk_performance.dx_share_plans = cli.dx_share_plans;
    config.desk_performance.dx_plan_shadow = cli.dx_plan_shadow;
    config.codec_registry = cli.codec_registry;
    config.enable_protobuf = cli.enable_protobuf;
    config.native_data_dir = cli.native_data_dir;
    config.native_read_only = cli.native_read_only;
    config.native_no_bind = cli.native_no_bind;
    config.native_mixed = cli.native_mixed;
    config.create_native_root = cli.create_native_root;
    for path in cli.codec_layout {
        use std::io::Read;
        let mut bytes = Vec::new();
        std::fs::File::open(path)?
            .take(65537)
            .read_to_end(&mut bytes)?;
        config.codec_layouts.push(bytes);
    }
    for path in cli.topic_manifest {
        use std::io::Read;
        let mut data = Vec::new();
        std::fs::File::open(&path)?
            .take(65537)
            .read_to_end(&mut data)?;
        let manifest = volts_schema::manifest::Compiled::parse(&data)
            .map_err(|e| anyhow::anyhow!("--topic-manifest {}: {e}", path.display()))?;
        config.topic_manifests.push(std::sync::Arc::new(manifest));
    }
    if let Some(path) = cli.work_queues {
        let raw = std::fs::read(path)?;
        anyhow::ensure!(raw.len() <= 65536, "work queue list exceeds 64 KiB");
        config.work_queues = serde_json::from_slice(&raw)
            .map_err(|_| anyhow::anyhow!("invalid --work-queues catalog"))?;
    }
    if let Some(path) = cli.read_fields {
        use std::io::Read;
        let mut declarations = Vec::new();
        std::fs::File::open(path)?
            .take(65537)
            .read_to_end(&mut declarations)?;
        anyhow::ensure!(
            declarations.len() <= 65536,
            "read field catalog exceeds 64 KiB"
        );
        config.read_fields = serde_json::from_slice(&declarations)
            .map_err(|_| anyhow::anyhow!("invalid --read-fields definitions"))?;
    }
    if let Some(path) = cli.query_indexes {
        let bytes = std::fs::read(&path)?;
        anyhow::ensure!(bytes.len() <= 65536, "query index catalog exceeds 64 KiB");
        config.query_indexes = serde_json::from_slice(&bytes)
            .map_err(|e| anyhow::anyhow!("--query-indexes {}: {e}", path.display()))?;
    }
    let auth_file = cli
        .auth_file
        .or_else(|| std::env::var_os("VOLTS_AUTH_FILE").map(Into::into))
        .filter(|p| !p.as_os_str().is_empty());
    if let Some(path) = auth_file {
        let bytes = std::fs::read(&path)
            .map_err(|e| anyhow::anyhow!("--auth-file {}: {e}", path.display()))?;
        let principals = volts_policy::parse_auth_file(&bytes)
            .map_err(|e| anyhow::anyhow!("--auth-file {}: {e}", path.display()))?;
        config.auth_principals = Some(principals);
        config.auth_file = Some(path);
    }
    let env_path = |key: &str| {
        std::env::var_os(key)
            .filter(|v| !v.is_empty())
            .map(Into::into)
    };
    match (
        cli.tls_cert.or_else(|| env_path("VOLTS_TLS_CERT")),
        cli.tls_key.or_else(|| env_path("VOLTS_TLS_KEY")),
    ) {
        (Some(cert_path), Some(key_path)) => {
            config.tls = Some(volts_broker::transport::TlsFiles {
                cert_path,
                key_path,
            });
        }
        (None, None) => {}
        _ => anyhow::bail!("TLS needs both a certificate and a key"),
    }
    if let Some(ms) = env_u64("VOLTS_TLS_HANDSHAKE_TIMEOUT_MS") {
        config.transport_timeouts.handshake = std::time::Duration::from_millis(ms.max(1));
    }
    if let Some(ms) = env_u64("VOLTS_HEADER_READ_TIMEOUT_MS") {
        config.transport_timeouts.header_read = std::time::Duration::from_millis(ms.max(1));
    }
    if let Some(secs) = env_u64("VOLTS_HELLO_TIMEOUT_SECS") {
        config.hello_timeout_secs = secs.max(1);
    }
    if let Some(ms) = env_u64("VOLTS_RELOAD_POLL_MS") {
        config.reload_poll = (ms > 0).then(|| std::time::Duration::from_millis(ms));
    }
    let admin_token = match std::env::var_os("VOLTS_ADMIN_TOKEN_FILE").filter(|v| !v.is_empty()) {
        Some(path) => Some(
            std::fs::read_to_string(&path)
                .map_err(|e| anyhow::anyhow!("VOLTS_ADMIN_TOKEN_FILE: {}", e.kind()))?,
        ),
        None => std::env::var("VOLTS_ADMIN_TOKEN").ok(),
    };
    config.admin_token = admin_token
        .as_deref()
        .and_then(volts_broker::auth::AdminToken::new);
    if demo_mode {
        volts_broker::demo::apply_demo_profile(&mut config, cli.demo_seed);
        config.ws_bind = ws_bind;
        config.admin_bind = admin_bind;
    }

    if let Err(errs) = volts_broker::startup_banner::validate_startup(&config) {
        anyhow::bail!(
            "configuration validation failed:\n  - {}",
            errs.join("\n  - ")
        );
    }

    volts_broker::startup_banner::log_startup_banner(&config, demo_mode);

    let runtime = Arc::new(BrokerRuntime::new_with_lock(
        config.clone(),
        partition_lock.map(Arc::new),
    )?);
    let ready = Arc::new(AtomicBool::new(false));
    let demo_state = config.demo.map(volts_broker::demo::DemoState::new);
    if let Some(ref demo) = demo_state {
        volts_broker::demo::seed_demo_showcase(&runtime.topics, &runtime.counters, demo).await?;
    }
    runtime.build_declared_views().await?;
    ready.store(true, std::sync::atomic::Ordering::Relaxed);

    let mut shutdown_watch = runtime.shutting_down_receiver();
    let ready_drain = ready.clone();
    tokio::spawn(async move {
        let _ = shutdown_watch.wait_for(|on| *on).await;
        ready_drain.store(false, std::sync::atomic::Ordering::Relaxed);
    });

    let admin_state = runtime.app_state(ready.clone(), demo_state.clone());
    let ws_state = runtime.app_state(ready, demo_state);

    let shutdown_rt = runtime.clone();
    tokio::spawn(async move {
        volts_broker::server::await_os_shutdown().await;
        shutdown_rt.mark_shutting_down();
    });

    let admin_rt = runtime.clone();
    let admin = tokio::spawn(async move { admin_rt.run_admin(admin_state).await });

    let ws_rt = runtime.clone();
    let ws = tokio::spawn(async move { ws_rt.run_ws(ws_state).await });

    tokio::select! {
        r = admin => r??,
        r = ws => r??,
    }
    if cli.data_dir.is_some() || config.native_data_dir.is_some() {
        runtime.persist_for_shutdown().await?;
    }
    volts_broker::stage_trace::global_log_summary();
    volts_broker::startup_banner::log_shutdown_complete();
    Ok(())
}

fn memory_profile_from_cli_and_env(cli_name: Option<&str>) -> VoltsMemoryProfile {
    if let Some(name) = cli_name {
        if name.eq_ignore_ascii_case("desktop-8g") || name.eq_ignore_ascii_case("desktop_8g") {
            return VoltsMemoryProfile::desktop_8g().with_env_overrides();
        }
    }
    VoltsMemoryProfile::from_env()
}
