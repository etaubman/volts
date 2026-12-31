//! Run each client against a new in-memory broker without exposing the admin API.

use std::{path::Path, sync::atomic::AtomicBool, sync::Arc};

use anyhow::{bail, ensure, Context, Result};
use tokio::{net::TcpListener, process::Command};
use volts_broker::{BrokerConfig, BrokerRuntime};

/// Read only the dispatch fields of the same catalog used to generate the
/// guide. Keeping script names in the catalog also keeps user-supplied text
/// out of the executable path.
#[derive(serde::Deserialize)]
struct Language {
    id: String,
    recipes: Vec<Recipe>,
}

#[derive(serde::Deserialize)]
struct Recipe {
    id: String,
    title: String,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let catalog: Vec<Language> =
        serde_json::from_str(include_str!("../../../examples/catalog.json"))?;
    let args: Vec<_> = std::env::args().skip(1).collect();
    let (requested, task) = match args.as_slice() {
        [arg] if arg == "--list" => {
            for language in catalog {
                for recipe in language.recipes {
                    println!(
                        "./examples/run {} {}  —  {}",
                        language.id, recipe.id, recipe.title
                    );
                }
            }
            return Ok(());
        }
        [language] if language == "all" => ("all", "all"),
        [language] => (language.as_str(), "readings"),
        [language, task] => (language.as_str(), task.as_str()),
        _ => bail!("usage: ./examples/run <language|all> [example|all] or --list"),
    };
    // A task can span several clients, for example `all replay`. Skip clients
    // without that task, but fail if the selection would run no examples.
    let mut matched = false;
    for language in catalog {
        if requested != "all" && requested != language.id {
            continue;
        }
        for recipe in language.recipes {
            if task == "all" || task == recipe.id {
                matched = true;
                run(&language.id, &recipe.id).await?;
            }
        }
    }
    ensure!(
        matched,
        "unknown example {requested} {task}. Run ./examples/run --list"
    );
    Ok(())
}

async fn run(example: &str, task: &str) -> Result<()> {
    // Keep the OS-assigned port bound from discovery through the last frame.
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let broker = BrokerRuntime::new(BrokerConfig {
        ws_bind: addr,
        ..BrokerConfig::default()
    })?;
    let state = broker.app_state(Arc::new(AtomicBool::new(true)), None);
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    println!("Running {example} {task} on {addr}");
    let mut child = Command::new("bash")
        .current_dir(root)
        .arg(format!("examples/{example}/run.sh"))
        .arg(task)
        .env("VOLTS_WS_URL", format!("ws://{addr}/v1/ws"))
        .kill_on_drop(true)
        .spawn()
        .context("starting example with Bash")?;
    // Drive the broker on this task until the client exits. Conversely, if
    // the listener stops first, dropping the child requests its termination.
    // This keeps a failed example from leaving a server on the chosen port.
    tokio::select! {
        result = broker.run_ws_on(listener, state) => {
            result?;
            bail!("broker stopped before {example} finished");
        }
        result = child.wait() => {
            let status = result?;
            ensure!(status.success(), "{example} {task} failed ({status})");
        }
    }
    Ok(())
}
