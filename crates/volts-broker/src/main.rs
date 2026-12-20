use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use clap::Parser;
use tracing_subscriber::EnvFilter;
use volts_broker::{
    acquire_data_dir_lock, BrokerConfig, BrokerRuntime, CheckpointPolicy, ClusterConfig,
    ClusterLeadership,
};
use volts_policy::RuntimeProfile;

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
        .with_env_filter(EnvFilter::from_default_env().add_directive("volts_broker=info".parse()?))
        .init();
    let cli = Cli::parse();
    let profile = match cli.profile.as_str() {
        "dev" => RuntimeProfile::Dev,
        "prod" | "hardened" => RuntimeProfile::ProdHardened,
        other => anyhow::bail!("unsupported profile {other}: use dev or prod"),
    };
    let ws_bind: std::net::SocketAddr = cli.ws_bind.parse()?;
    let admin_bind: std::net::SocketAddr = cli.admin_bind.parse()?;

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

    let config = BrokerConfig {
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
    .with_profile(profile);
    if let Err(errs) = config.validate_profile() {
        anyhow::bail!("profile validation failed: {errs:?}");
    }

    let runtime = Arc::new(BrokerRuntime::new_with_lock(
        config,
        partition_lock.map(Arc::new),
    )?);
    let ready = Arc::new(AtomicBool::new(true));

    let admin_state = runtime.app_state(ready.clone());
    let ws_state = runtime.app_state(ready);

    let admin_rt = runtime.clone();
    let admin = tokio::spawn(async move { admin_rt.run_admin(admin_state).await });

    let ws_rt = runtime.clone();
    let ws = tokio::spawn(async move { ws_rt.run_ws(ws_state).await });

    tokio::select! {
        r = admin => r??,
        r = ws => r??,
    }
    if cli.data_dir.is_some() {
        runtime.checkpoint_all_durable().await?;
        runtime.persist_service_state()?;
    }
    Ok(())
}
