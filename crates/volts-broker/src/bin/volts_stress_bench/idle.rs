//! J2 only. Hold real authenticated handles before the first JSON operation
//! through the final metrics snapshot. No process-wide production switches.
use super::{http_get_json, register_endpoint, Broker, EndpointAuth};
use anyhow::{ensure, Context, Result};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::OpenOptions,
    io::Write,
    net::TcpStream,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio_tungstenite::tungstenite::{client, client::IntoClientRequest, Message, WebSocket};
use volts_codec::Layout;
use volts_schema::manifest::Compiled;

const ENV: &str = "VOLTS_BENCH_J2";
const MANIFEST: &[u8] = include_bytes!("../../../../../spec/sbe/v1/quote.yaml");
const LAYOUT: &[u8] = include_bytes!("../../../../../spec/sbe/v1/quote.layout.json");

pub(super) fn enabled() -> bool {
    std::env::var_os(ENV).is_some()
}

pub(super) fn validate_case(case: &str) {
    if enabled() {
        assert!(
            matches!(
                case,
                "ramp.volatile.0sub"
                    | "ramp.volatile.1sub"
                    | "ramp.volatile.10sub"
                    | "bookmark.replay.memory"
            ),
            "J2 requires a single supported volatile case"
        );
    }
}

pub(super) struct Config {
    path: PathBuf,
    protocol: String,
    count: usize,
    driver: String,
    reader: String,
}

pub(super) struct Sessions {
    config: Config,
    sockets: Mutex<Vec<WebSocket<TcpStream>>>,
    bindings: Vec<Value>,
    initial: Value,
}

fn write_new(path: &Path, data: &[u8]) -> Result<()> {
    OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)?
        .write_all(data)?;
    Ok(())
}

pub(super) fn configure(
    mut args: Vec<String>,
    tls: bool,
    durable: bool,
) -> (Vec<String>, Option<Config>) {
    if !enabled() {
        return (args, None);
    }
    assert!(
        args.is_empty() && !tls && !durable,
        "J2 requires plain loopback and volatile storage"
    );
    let raw = std::env::var(ENV).expect("J2 codec and number of idle readers");
    let (codec, n) = raw.split_once('/').expect("J2 requires CODEC/N");
    assert!(matches!(codec, "sbe" | "protobuf"));
    let count: usize = n.parse().expect("J2 count");
    assert!(count <= 500);
    let path =
        PathBuf::from(std::env::var_os("VOLTS_BENCH_METRICS_DIR").expect("J2 run directory"));
    let cfg = Config {
        path,
        count,
        protocol: format!("flux.{codec}.v1"),
        driver: uuid::Uuid::new_v4().to_string(),
        reader: uuid::Uuid::new_v4().to_string(),
    };
    let auth = json!({"principals":[
        {"id":"driver","roles":["writer","reader"],"tenant":"desk","topics":["bench.ramp","bench.replay"],
         "tokenSha256":[hex::encode(Sha256::digest(cfg.driver.as_bytes()))]},
        {"id":"idle","roles":["reader"],"tenant":"desk","topics":["quotes"],
         "tokenSha256":[hex::encode(Sha256::digest(cfg.reader.as_bytes()))]}
    ]}).to_string();
    args.extend(["--codec-registry".into(), "--enable-protobuf".into()]);
    for (flag, name, data) in [
        ("--topic-manifest", "quote.yaml", MANIFEST),
        ("--codec-layout", "layout.json", LAYOUT),
        ("--auth-file", "auth.json", auth.as_bytes()),
    ] {
        let file = cfg.path.join(name);
        write_new(&file, data).expect("J2 needs a new directory");
        args.extend([flag.into(), file.display().to_string()]);
    }
    (args, Some(cfg))
}

fn call(socket: &mut WebSocket<TcpStream>, req: Value, op: &str) -> Result<Value> {
    socket.send(Message::Text(req.to_string()))?;
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(10) {
        match socket.read()? {
            Message::Ping(_) | Message::Pong(_) => continue,
            Message::Text(text) => {
                let result: Value = serde_json::from_str(&text)?;
                if result["op"] == "HEARTBEAT" {
                    continue;
                }
                ensure!(
                    result["op"] == op && result["rid"] == req["rid"],
                    "expected {op}"
                );
                return Ok(result);
            }
            _ => anyhow::bail!("unexpected traffic on idle session"),
        }
    }
    anyhow::bail!("timeout waiting for {op}")
}

fn snapshot(b: &Broker) -> Result<Value> {
    let stats = http_get_json(&b.admin, "/admin/v1/stats?topic=quotes").context("J2 stats")?;
    Ok(json!({"registry":stats["codecRegistry"],"topic":stats["topics"][0]}))
}

impl Config {
    pub(super) fn open(self, b: &Broker) -> Result<Sessions> {
        register_endpoint(
            &b.ws_url,
            EndpointAuth {
                token: Some(self.driver.clone()),
                tls: None,
            },
        );
        let layout = Layout::compile(Arc::new(Compiled::parse(MANIFEST)?), LAYOUT)?;
        let mut sockets = Vec::new();
        let mut bindings = Vec::new();
        for _ in 0..self.count {
            let mut upgrade = b.ws_url.as_str().into_client_request()?;
            upgrade
                .headers_mut()
                .insert("sec-websocket-protocol", self.protocol.parse()?);
            let stream = TcpStream::connect(("127.0.0.1", b.spec.ws_port))?;
            stream.set_read_timeout(Some(Duration::from_secs(10)))?;
            stream.set_write_timeout(Some(Duration::from_secs(10)))?;
            let (mut socket, response) =
                client(upgrade, stream).map_err(|_| anyhow::anyhow!("J2 upgrade"))?;
            ensure!(
                response
                    .headers()
                    .get("sec-websocket-protocol")
                    .and_then(|v| v.to_str().ok())
                    == Some(&self.protocol),
                "J2 downgrade"
            );
            let welcome = call(
                &mut socket,
                json!({"op":"HELLO","rid":"hello","versions":[1],
                "token":self.reader,"capabilities":["codec_registry"]}),
                "WELCOME",
            )?;
            ensure!(
                welcome["version"] == 1
                    && welcome["principal"] == "idle"
                    && welcome["native"]["protocol"] == self.protocol
                    && welcome["native"]["version"] == 1,
                "J2 negotiation"
            );
            let bound = call(
                &mut socket,
                json!({"op":"BIND","rid":"bind","generation":1,
                "topic":"quotes","fingerprint":layout.fingerprint(),"access":"subscribe"}),
                "BOUND",
            )?;
            ensure!(
                bound["fingerprint"] == layout.fingerprint()
                    && bound["topic"] == "quotes"
                    && bound["generation"] == 1
                    && bound["journaled"] == false
                    && bound["topicHandle"].as_u64().is_some_and(|n| n > 0),
                "J2 descriptor"
            );
            bindings.push(
                json!({"session":welcome["sessionId"],"principal":welcome["principal"],
                "protocol":welcome["native"]["protocol"],"bound":bound}),
            );
            sockets.push(socket);
        }
        Ok(Sessions {
            config: self,
            sockets: Mutex::new(sockets),
            bindings,
            initial: snapshot(b)?,
        })
    }
}

impl Sessions {
    pub(super) fn verify(&self, b: &Broker) -> Result<()> {
        let mut confirmed = Vec::new();
        for (socket, binding) in self
            .sockets
            .lock()
            .expect("J2 sessions")
            .iter_mut()
            .zip(&self.bindings)
        {
            call(
                socket,
                json!({"op":"PING","rid":binding["session"]}),
                "PONG",
            )?;
            confirmed.push(binding["session"].clone());
        }
        let proof = json!({"brokerPid":b.pid(),"protocol":self.config.protocol,
            "bindings":self.bindings,"confirmed":confirmed,"before":self.initial,"after":snapshot(b)?});
        write_new(
            &self.config.path.join("idle.json"),
            &serde_json::to_vec_pretty(&proof)?,
        )
    }
}
