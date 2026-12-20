use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use clap::Parser;
use tracing_subscriber::EnvFilter;
use volts_broker::{BrokerConfig, BrokerRuntime};
use volts_policy::RuntimeProfile;

#[derive(Parser)]
#[command(name = "volts-broker")]
struct Cli {
    #[arg(long, default_value = "127.0.0.1:9000")]
    ws_bind: String,
    #[arg(long, default_value = "127.0.0.1:9100")]
    admin_bind: String,
    #[arg(long, default_value = "dev")]
    profile: String,
    #[arg(long)]
    data_dir: Option<std::path::PathBuf>,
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
    let config = BrokerConfig {
        ws_bind: cli.ws_bind.parse()?,
        admin_bind: cli.admin_bind.parse()?,
        data_dir: cli.data_dir,
        ..Default::default()
    }
    .with_profile(profile);
    if let Err(errs) = config.validate_profile() {
        anyhow::bail!("profile validation failed: {errs:?}");
    }

    let runtime = Arc::new(BrokerRuntime::new(config));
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
