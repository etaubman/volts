use std::env;
use std::process::ExitCode;

use connect_control::{ControlConfig, ControlPlane};

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let mut args = env::args().skip(1);
    match args.next().as_deref() {
        Some("serve") => match run(args.next()).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(_) => {
                eprintln!("admin startup failed: check configuration, secret mounts, listener and journal");
                ExitCode::FAILURE
            }
        },
        Some("probe") => match args
            .next()
            .and_then(|s| s.parse::<std::net::SocketAddr>().ok())
        {
            Some(addr) if addr.ip().is_loopback() && probe(addr).is_ok() => ExitCode::SUCCESS,
            _ => ExitCode::FAILURE,
        },
        Some("status") => {
            let plane = ControlPlane::new(ControlConfig::default()).expect("control plane");
            println!(
                "livez={} ready={:?} mutations=off bind={}",
                plane.livez(),
                plane.readyz(),
                ControlConfig::default().bind
            );
            ExitCode::SUCCESS
        }
        Some("validate") => match args.next() {
            Some(path) => match std::fs::read_to_string(&path) {
                Ok(text) => match connect_control::validate_route(&text) {
                    Ok(signature) => {
                        println!("{signature}");
                        ExitCode::SUCCESS
                    }
                    Err(_) => {
                        eprintln!("invalid route");
                        ExitCode::from(1)
                    }
                },
                Err(_) => {
                    eprintln!("unable to read route file");
                    ExitCode::from(2)
                }
            },
            None => {
                eprintln!("usage: connect-admin validate <route.json>");
                ExitCode::from(2)
            }
        },
        _ => {
            eprintln!("usage: connect-admin serve <config.json>|status|validate <route.json>");
            ExitCode::from(2)
        }
    }
}
use connect_control::Role;
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex},
};
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    bind: std::net::SocketAddr,
    checkpoint_root: PathBuf,
    #[serde(default)]
    mutations_enabled: bool,
    routes: BTreeMap<String, String>,
    principals: BTreeMap<String, Principal>,
    #[serde(default)]
    secrets: BTreeMap<String, PathBuf>,
    tls: Option<Certificate>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Principal {
    role: Role,
    token_file: PathBuf,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Certificate {
    name: String,
    cert_file: PathBuf,
    key_file: PathBuf,
}

async fn run(path: Option<String>) -> Result<(), Box<dyn std::error::Error>> {
    let config: Config = serde_json::from_slice(&std::fs::read(path.ok_or("missing config")?)?)?;
    let mut plane = ControlPlane::new(ControlConfig {
        bind: config.bind.to_string(),
        mutations_enabled: config.mutations_enabled,
        checkpoint_root: config.checkpoint_root.clone(),
        allow_routes: config.routes.keys().cloned().collect(),
        ..Default::default()
    })?;
    for (name, principal) in config.principals {
        let token = std::fs::read_to_string(principal.token_file)?;
        plane.add_principal(name, principal.role, token.trim_end())?;
    }
    for (name, path) in config.secrets {
        let secret = std::fs::read_to_string(path)?;
        if secret.trim().is_empty() {
            return Err("empty secret".into());
        }
        connect_control::SecretRef::parse(&format!("secret://{name}"))?;
        plane.put_secret(&name, secret.trim_end());
    }
    for (id, identity) in config.routes {
        for value in [&id, &identity] {
            connect_control::SecretRef::parse(&format!("secret://{value}"))?;
        }
        plane.register_route(&id, &identity);
    }
    if let Some(tls) = config.tls {
        plane.configure_tls(&tls.name, &tls.cert_file, &tls.key_file)?;
    }
    plane.write_isolation_dirs()?;
    plane.open_journal(&config.checkpoint_root.join("admin.sqlite"))?;
    let listener = tokio::net::TcpListener::bind(config.bind).await?;
    connect_control::serve(listener, Arc::new(Mutex::new(plane))).await?;
    Ok(())
}
fn probe(addr: std::net::SocketAddr) -> std::io::Result<()> {
    use std::io::{Read, Write};
    let limit = std::time::Duration::from_secs(2);
    let mut socket = std::net::TcpStream::connect_timeout(&addr, limit)?;
    socket.set_read_timeout(Some(limit))?;
    socket.write_all(
        b"GET /connect/v1/livez HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )?;
    let mut header = [0; 12];
    socket.read_exact(&mut header)?;
    if &header != b"HTTP/1.1 200" {
        return Err(std::io::Error::other("unavailable"));
    }
    Ok(())
}
