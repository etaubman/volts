//! Single-run loopback client for scripts/native_bench.py. Its output records
//! observations. The independent Python reducer decides if the run is valid.
use anyhow::{bail, ensure, Context, Result};
use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{net::TcpStream, time::sleep_until};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{client::IntoClientRequest, Message},
    MaybeTlsStream, WebSocketStream,
};
use volts_client::native::{Change, Event, Floor, Profile, Publisher, Session, Start, Subscriber};
use volts_codec::{Codec, Layout};
use volts_schema::manifest::Compiled;

#[derive(Parser)]
struct Options {
    #[arg(long)]
    url: String,
    #[arg(long, value_parser = ["json", "sbe", "protobuf"])]
    codec: String,
    #[arg(long, default_value_t = 200)]
    rows: u64,
    #[arg(long, default_value_t = 100)]
    rate: u64,
    #[arg(long, default_value_t = 1)]
    readers: usize,
    #[arg(long)]
    replay: bool,
    #[arg(long, default_value_t = 0)]
    sample_every: u64,
}

const PRODUCER: &str = "bench";
const NS: u64 = 1_000_000_000;

fn quote(i: u64) -> Value {
    json!({
        "symbol":format!("Q{:03}",i%64),
        "price":format!("{}.{:04}",100+i/10_000,i%10_000),
        "size":(9_007_199_254_740_992+i).to_string(),
        "eventTime":(1_710_000_000_123_456_789+i).to_string(),
        "status":(["OPEN","FILLED","CANCELED","REJECTED"][(i%4) as usize]),
    })
}

fn decimal(v: &Value) -> Result<u64> {
    Ok(v.as_str().context("missing decimal string")?.parse()?)
}

#[path = "../../../bench/codec_cpu.rs"]
mod clock;
use clock::thread_ns as cpu_ns;

fn elapsed_cpu(start: Option<u64>) -> Option<u64> {
    start.zip(cpu_ns()).and_then(|(a, b)| b.checked_sub(a))
}

// Count all application messages including control, assuming one WebSocket
// frame per message. Excludes handshake and transport-level pings and closes.
fn frame_bytes(n: usize, masked: bool) -> u64 {
    n as u64
        + 2
        + if masked { 4 } else { 0 }
        + match n {
            0..=125 => 0,
            126..=65535 => 2,
            _ => 8,
        }
}

struct JsonWire {
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    bytes: (u64, u64),
}

impl JsonWire {
    async fn connect(url: &str) -> Result<Self> {
        let mut req = url.into_client_request()?;
        req.headers_mut().insert(
            "sec-websocket-protocol",
            volts_protocol::SUBPROTOCOL.parse()?,
        );
        let (ws, response) = connect_async_with_config(req, None, true).await?;
        ensure!(
            response
                .headers()
                .get("sec-websocket-protocol")
                .is_some_and(|v| v == volts_protocol::SUBPROTOCOL),
            "missing selected JSON profile"
        );
        let mut wire = Self { ws, bytes: (0, 0) };
        let welcome = wire
            .request(
                json!({"op":"HELLO","versions":[1],"rid":"hello","client":"volts-bench"})
                    .to_string(),
            )
            .await?;
        ensure!(
            welcome["op"] == "WELCOME" && welcome["rid"] == "hello",
            "invalid WELCOME: {welcome}"
        );
        Ok(wire)
    }
    async fn request(&mut self, text: String) -> Result<Value> {
        self.bytes.0 += frame_bytes(text.len(), true);
        self.ws.send(Message::Text(text)).await?;
        self.read().await
    }
    async fn read(&mut self) -> Result<Value> {
        loop {
            match self.ws.next().await.context("JSON connection ended")?? {
                Message::Ping(_) => self.ws.flush().await?,
                Message::Pong(_) => (),
                Message::Text(text) => {
                    self.bytes.1 += frame_bytes(text.len(), false);
                    let value: Value = serde_json::from_str(&text)?;
                    ensure!(value["op"] != "ERROR", "JSON error: {value}");
                    if value["op"] != "HEARTBEAT" {
                        return Ok(value);
                    }
                }
                _ => bail!("unexpected JSON message"),
            }
        }
    }
}

enum Link<T> {
    Json(Box<JsonWire>),
    Native(T),
}

struct Workload {
    opts: Options,
    layout: Layout,
    codec: Codec,
    session: Option<Session>,
}

impl Workload {
    fn new(opts: Options) -> Result<Self> {
        ensure!(
            (1..=1_000_000).contains(&opts.rows)
                && (1..=1_000_000).contains(&opts.rate)
                && (1..=64).contains(&opts.readers)
                && opts.rows * opts.readers as u64 <= 1_000_000,
            "workload outside limits"
        );
        let layout = Layout::compile(
            Arc::new(Compiled::parse(include_bytes!(
                "../../../spec/sbe/v1/quote.yaml"
            ))?),
            include_bytes!("../../../spec/sbe/v1/quote.layout.json"),
        )?;
        let codec: Codec = serde_json::from_value(json!(opts.codec))?;
        let profile = match codec {
            Codec::Json => None,
            Codec::Sbe => Some(Profile::Sbe),
            Codec::Protobuf => Some(Profile::Protobuf),
        };
        let session = profile.map(|p| {
            Session::new(
                &opts.url,
                p,
                layout.topic(),
                layout.generation(),
                layout.fingerprint(),
            )
        });
        Ok(Self {
            opts,
            layout,
            codec,
            session,
        })
    }

    async fn writer(&self) -> Result<Link<Publisher>> {
        Ok(match &self.session {
            Some(session) => Link::Native(session.publisher(Floor::Applied).await?),
            None => Link::Json(Box::new(JsonWire::connect(&self.opts.url).await?)),
        })
    }

    async fn reader(&self) -> Result<Link<Subscriber>> {
        Ok(match &self.session {
            Some(session) => Link::Native(
                session
                    .subscriber(
                        if self.opts.replay {
                            Start::After(0)
                        } else {
                            Start::Live
                        },
                        None,
                    )
                    .await?,
            ),
            None => {
                let mut wire = JsonWire::connect(&self.opts.url).await?;
                let mut message = json!({"op":"SUBSCRIBE","topic":"quotes","rid":"sub","sid":"s"});
                if self.opts.replay {
                    message["bookmark"] = json!("0");
                } else {
                    message["mode"] = json!("live");
                }
                let accepted = wire.request(message.to_string()).await?;
                ensure!(
                    accepted["op"] == "ACCEPTED"
                        && accepted["sid"] == "s"
                        && accepted["rid"] == "sub",
                    "subscription refused: {accepted}"
                );
                Link::Json(Box::new(wire))
            }
        })
    }

    async fn observe(
        &self,
        id: usize,
        mut reader: Link<Subscriber>,
        start: Instant,
    ) -> Result<Value> {
        let mut rows = Vec::new();
        let mut markers = Vec::new();
        let n = self.opts.rows + if self.opts.replay { 2 } else { 0 };
        for _ in 0..n {
            let mut row = match &mut reader {
                Link::Json(wire) => {
                    let v = wire.read().await?;
                    ensure!(v["sid"] == "s", "wrong subscription");
                    let seq = decimal(&v["dseq"])?;
                    match v["op"].as_str() {
                        Some("REPLAY_BEGIN" | "REPLAY_END") => {
                            markers.push(json!([v["op"], decimal(&v["cut"]["0"])?]));
                            continue;
                        }
                        Some("UPSERT") => {
                            json!({"offset":decimal(&v["offset"])?,"version":decimal(&v["version"])?,
                            "dseq":seq,"key":v["key"],"data":v["data"]})
                        }
                        _ => bail!("unexpected JSON delivery: {v}"),
                    }
                }
                Link::Native(wire) => match wire.receive().await? {
                    Event::Begin { cut } => {
                        markers.push(json!(["REPLAY_BEGIN", cut]));
                        continue;
                    }
                    Event::End { cut } => {
                        markers.push(json!(["REPLAY_END", cut]));
                        continue;
                    }
                    Event::Row {
                        offset,
                        version,
                        dseq,
                        change,
                        key,
                        payload,
                    } => {
                        ensure!(change == Change::Upsert, "unexpected change");
                        let view = self.layout.decode(self.codec, &payload)?;
                        json!({"offset":offset,"version":version,"dseq":dseq,"key":key,"data":view.to_json()})
                    }
                },
            };
            row["receiveNs"] = json!(start.elapsed().as_nanos() as u64);
            rows.push(row);
        }
        let bytes = match reader {
            Link::Json(w) => w.bytes,
            Link::Native(w) => w.wire_bytes(),
        };
        Ok(json!({"reader":id,"bytes":bytes,"markers":markers,"rows":rows}))
    }

    async fn subscribe(
        self: &Arc<Self>,
        start: Instant,
    ) -> Result<Vec<tokio::task::JoinHandle<Result<Value>>>> {
        let mut tasks = Vec::new();
        for id in 0..self.opts.readers {
            let reader = self.reader().await?;
            let workload = self.clone();
            tasks.push(tokio::spawn(async move {
                workload.observe(id, reader, start).await
            }));
        }
        Ok(tasks)
    }

    async fn run(self: Arc<Self>) -> Result<Value> {
        let opt = &self.opts;
        let cpu = cpu_ns();
        let started = Instant::now();
        let generation = cpu_ns();
        let documents: Vec<_> = (1..=opt.rows).map(quote).collect();
        let generation_cpu = elapsed_cpu(generation);
        let serialization = cpu_ns();
        let mut prepared = Vec::new();
        for (id, data) in (1_u64..).zip(documents) {
            let key = data["symbol"].as_str().unwrap().to_owned();
            let bytes = if self.codec == Codec::Json {
                serde_json::to_vec(
                    &json!({"op":"PUBLISH","topic":"quotes","key":key,"data":data,"rid":id.to_string(),
                    "producerId":PRODUCER,"producerSeq":id.to_string()}),
                )?
            } else {
                self.layout.from_json(self.codec, &key, &data)?
            };
            prepared.push((id, key, bytes));
        }
        let serialize_cpu = elapsed_cpu(serialization);
        let mut writer = self.writer().await?;
        let mut readers = if opt.replay {
            Vec::new()
        } else {
            self.subscribe(started).await?
        };
        let base = started.elapsed().as_nanos() as u64;
        let mut acks = Vec::new();
        let mut samples = Vec::new();
        for (i, key, bytes) in prepared {
            let due = base + (i - 1) * NS / opt.rate;
            let when = started + Duration::from_nanos(due);
            while Instant::now() < when {
                sleep_until(when.into()).await;
            }
            let sent = started.elapsed().as_nanos() as u64;
            let (offset, version, achieved, duplicate) = match &mut writer {
                Link::Json(wire) => {
                    let ack = wire.request(String::from_utf8(bytes)?).await?;
                    ensure!(
                        ack["op"] == "ACK"
                            && ack["level"] == "APPLIED"
                            && decimal(&ack["rid"])? == i,
                        "invalid ACK: {ack}"
                    );
                    (
                        decimal(&ack["offset"])?,
                        decimal(&ack["version"])?,
                        ack["achieved"]
                            .as_str()
                            .context("missing ACK floor")?
                            .to_string(),
                        ack["duplicate"] == true,
                    )
                }
                Link::Native(wire) => {
                    let ack = wire.publish(&key, &bytes, (PRODUCER, i), None).await?;
                    (
                        ack.offset,
                        ack.version,
                        ack.achieved.as_str().to_string(),
                        ack.duplicate,
                    )
                }
            };
            let received = started.elapsed().as_nanos() as u64;
            if opt.sample_every != 0 && i % opt.sample_every == 0 {
                samples.push(json!({"id":i,"cpuNs":elapsed_cpu(cpu),"schedulerDelayNs":sent.saturating_sub(due),"publishToAckNs":received-sent}));
            }
            acks.push(json!({"id":i,"dueNs":due,"sendNs":sent,"ackNs":received,"offset":offset,"version":version,"floor":achieved,"duplicate":duplicate}));
        }
        let replay_start = if opt.replay {
            let t = started.elapsed().as_nanos() as u64;
            readers = self.subscribe(started).await?;
            Some(t)
        } else {
            None
        };
        let mut observed = Vec::new();
        for task in readers {
            observed.push(task.await??);
        }
        let bytes = match writer {
            Link::Json(w) => w.bytes,
            Link::Native(w) => w.wire_bytes(),
        };
        let protocol = match self.codec {
            Codec::Json => volts_protocol::SUBPROTOCOL,
            Codec::Sbe => Profile::Sbe.protocol(),
            Codec::Protobuf => Profile::Protobuf.protocol(),
        };
        Ok(
            json!({"protocol":protocol,"codec":self.codec,"fingerprint":self.layout.fingerprint(),
            "generation":self.layout.generation(),"generationCpuNs":generation_cpu,"serializationCpuNs":serialize_cpu,
            "clientCpuNs":elapsed_cpu(cpu),"runNs":started.elapsed().as_nanos() as u64,"baseNs":base,
            "replayStartNs":replay_start,"publisherBytes":bytes,"receipts":acks,"readers":observed,"samples":samples}),
        )
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let load = Arc::new(Workload::new(Options::parse())?);
    let budget = Duration::from_secs(30 + load.opts.rows / load.opts.rate);
    let observation = tokio::time::timeout(budget, load.run()).await??;
    println!("{observation}");
    Ok(())
}
