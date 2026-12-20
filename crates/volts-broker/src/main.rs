use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use clap::Parser;
use tracing_subscriber::EnvFilter;
use volts_broker::{
    acquire_data_dir_lock, BrokerConfig, BrokerRuntime, ClusterConfig, ClusterLeadership,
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
        data_dir: cli.data_dir,
        cluster,
        disk_pressure,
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
    Ok(())
}
