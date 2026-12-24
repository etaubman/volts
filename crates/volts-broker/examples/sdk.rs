//! Run each client against a new in-memory broker without exposing the admin API.

use std::{path::Path, sync::atomic::AtomicBool, sync::Arc};

use anyhow::{bail, ensure, Context, Result};
use tokio::{net::TcpListener, process::Command};
use volts_broker::{BrokerConfig, BrokerRuntime};

const EXAMPLES: &[&str] = &[
    "rust",
    "javascript",
    "typescript",
    "python",
    "c",
    "cpp",
    "java",
    "csharp",
];

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [arg] if arg == "all" => {
            for example in EXAMPLES {
                run(example).await?;
            }
        }
        [arg] if EXAMPLES.contains(&arg.as_str()) => run(arg).await?,
        _ => bail!("usage: ./examples/run <{}|all>", EXAMPLES.join("|")),
    }
    Ok(())
}

async fn run(example: &str) -> Result<()> {
    // Keep the OS-assigned port bound from discovery through the last frame.
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let broker = BrokerRuntime::new(BrokerConfig {
        ws_bind: addr,
        ..BrokerConfig::default()
    })?;
    let state = broker.app_state(Arc::new(AtomicBool::new(true)), None);
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    println!("Running {example} on {addr}");
    let mut child = Command::new("bash")
        .current_dir(root)
        .arg(format!("examples/{example}/run.sh"))
        .env("VOLTS_WS_URL", format!("ws://{addr}/v1/ws"))
        .kill_on_drop(true)
        .spawn()
        .context("starting example with Bash")?;
    tokio::select! {
        result = broker.run_ws_on(listener, state) => {
            result?;
            bail!("broker stopped before {example} finished");
        }
        result = child.wait() => {
            let status = result?;
            ensure!(status.success(), "{example} failed ({status})");
        }
    }
    Ok(())
}
