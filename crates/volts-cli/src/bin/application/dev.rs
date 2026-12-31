use super::{json, Format, Guarantee, Result, Session, INPUT, OFFLINE};
use std::{path::Path, process::Stdio, time::Duration};
use tokio::{
    process::Command,
    time::{sleep, timeout},
};
use uuid::Uuid;

const CONFIG: &str =
    "{\"environment\":\"development\",\"topic\":\"orders\",\"storage\":\"ephemeral\"}\n";
const GUIDE: &str = r#"# Trading demo

From this directory run volts dev --config volts.yaml. Keep the process running.
In another terminal run python client.py with the reported endpoint and token file
path as the two arguments. Press Ctrl-C in the first terminal to stop the broker.
Credentials and journal are temporary. Use only this isolated example.
"#;
const CLIENT: &str = r#""""Use the installed volts binary with the private token from the running demo."""
import json
import os
from pathlib import Path
from subprocess import run
import sys

endpoint, token_file = sys.argv[1:]
env = dict(os.environ, VOLTS_TOKEN=Path(token_file).read_text(encoding="utf-8").strip())
for command in (["publish","orders","A","--data","@order.json","--guarantee","local-durable"],
                ["get","orders","A"]):
    result = run(["volts","--endpoint",endpoint,*command], check=True, env=env,
                 text=True, capture_output=True, timeout=15)
    print(json.dumps(json.loads(result.stdout)))
"#;

pub(super) fn init(path: &Path, fmt: &Format) -> Result<()> {
    if !path.exists() {
        std::fs::create_dir(path).map_err(|_| INPUT)?;
    }
    let dir = path.symlink_metadata().map_err(|_| INPUT)?;
    if !dir.is_dir() || path.read_dir().map_err(|_| INPUT)?.next().is_some() {
        return Err(INPUT);
    }
    let files = [
        ("volts.yaml", CONFIG),
        ("README.md", GUIDE),
        ("client.py", CLIENT),
        ("order.json", "{\"qty\": 100, \"status\": \"WORKING\"}\n"),
        (
            "orders.schema.json",
            r#"{"type":"object","required":["qty","status"],"properties":{"qty":{"type":"integer"},"status":{"type":"string"}}}"#,
        ),
    ];
    for (name, body) in files {
        use std::io::Write;
        std::fs::File::create_new(path.join(name))
            .and_then(|mut f| f.write_all(body.as_bytes()))
            .map_err(|_| INPUT)?;
    }
    fmt.print(&json!({"created":path,"config":"volts.yaml"}));
    Ok(())
}

fn private_file(path: &Path, content: &str) -> Result<()> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
        .create_new(true)
        .write(true)
        .open(path)
        .and_then(|mut f| f.write_all(content.as_bytes()))
        .map_err(|_| OFFLINE)
}

pub(super) async fn start(config: &Path, stop_on_input: bool, fmt: &Format) -> Result<()> {
    let manifest = super::read_json(config)?;
    if manifest != serde_json::from_str::<serde_json::Value>(CONFIG).unwrap() {
        return Err(INPUT);
    }
    let dir = tempfile::Builder::new()
        .prefix("volts-dev-")
        .tempdir()
        .map_err(|_| OFFLINE)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700))
            .map_err(|_| OFFLINE)?;
    }
    let token = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
    let admin_file = dir.path().join("admin.token");
    private_file(
        &admin_file,
        &format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple()),
    )?;
    let credentials = dir.path().join("auth.json");
    let token_file = dir.path().join("app.token");
    private_file(&credentials,&json!({"principals":[{"id":"local","roles":["reader","writer"],"topics":["orders"],"tokens":[token]}]}).to_string())?;
    private_file(&token_file, &token)?;
    let mut binary = std::env::current_exe().map_err(|_| OFFLINE)?;
    binary.set_file_name(format!("volts-broker{}", std::env::consts::EXE_SUFFIX));
    let mut child = None;
    'attempt: for _ in 0..4 {
        let reserve = || std::net::TcpListener::bind("127.0.0.1:0").map_err(|_| OFFLINE);
        let address = |socket: &std::net::TcpListener| socket.local_addr().map_err(|_| OFFLINE);
        let ws = reserve()?;
        let admin = reserve()?;
        let admin_port = address(&admin)?.port();
        let url = format!("ws://{}/v1/ws", address(&ws)?);
        let mut process = Command::new(&binary);
        for (key, _) in std::env::vars_os() {
            if key
                .to_string_lossy()
                .to_ascii_uppercase()
                .starts_with("VOLTS_")
            {
                process.env_remove(key);
            }
        }
        process
            .env("VOLTS_ADMIN_TOKEN_FILE", &admin_file)
            .args([
                "--ws-bind",
                &address(&ws)?.to_string(),
                "--admin-bind",
                &address(&admin)?.to_string(),
            ])
            .arg("--auth-file")
            .arg(&credentials)
            .arg("--data-dir")
            .arg(dir.path().join("data"))
            .current_dir(dir.path())
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        drop((ws, admin));
        let mut broker = process.spawn().map_err(|_| OFFLINE)?;
        for _ in 0..100 {
            if broker.try_wait().map_err(|_| OFFLINE)?.is_some() {
                break;
            }
            if let Ok(Ok(mut session)) = timeout(
                Duration::from_millis(200),
                Session::open(&url, Some(token.clone()), Guarantee::Memory),
            )
            .await
            {
                if matches!(timeout(Duration::from_secs(1),session.request(json!({"op":"DESCRIBE_TOPIC","topic":"orders"}))).await,Ok(Ok(info)) if info["topic"]=="orders")
                {
                    fmt.print(&json!({"endpoint":url,"adminPort":admin_port,"pid":broker.id(),"tokenFile":token_file}));
                    child = Some(broker);
                    break 'attempt;
                }
            }
            sleep(Duration::from_millis(70)).await;
        }
        let _ = broker.kill().await;
    }
    let mut child = child.ok_or(OFFLINE)?;
    let stop = async {
        if stop_on_input {
            use tokio::io::AsyncReadExt;
            let _ = tokio::io::stdin().read_u8().await;
        } else {
            let _ = tokio::signal::ctrl_c().await;
        }
    };
    tokio::select! {
        _=stop=> {
            if timeout(Duration::from_millis(400),child.wait()).await.is_err(){child.kill().await.map_err(|_|OFFLINE)?;}
            Ok(())
        }
        status=child.wait()=>if status.is_ok_and(|s|s.success()){Ok(())}else{Err(OFFLINE)}
    }
}
