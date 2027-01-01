use connect_testkit::{event, Event, Observation, Oracle};
use connect_volts_io::{Reader, ReaderSession, StrictSession, WriteIdentity};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{Read, Write},
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio::time::{sleep, timeout, Instant};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

struct Broker(Child);
impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
struct Bridge {
    writer: StrictSession,
    reader: ReaderSession,
    _broker: Broker,
}

async fn start(
    bin: &Path,
    data: &Path,
    topic: &str,
    oracle: &Oracle,
    through: u64,
) -> Result<Bridge> {
    let sockets = [
        TcpListener::bind("127.0.0.1:0")?,
        TcpListener::bind("127.0.0.1:0")?,
    ];
    let ws = sockets[0].local_addr()?.to_string();
    let admin = sockets[1].local_addr()?.to_string();
    drop(sockets);
    let mut broker = Broker(
        Command::new(bin)
            .args(["--ws-bind", &ws, "--admin-bind", &admin, "--data-dir"])
            .arg(data)
            .env("VOLTS_WAL_SYNC_MODE", "inline")
            .stdout(Stdio::null())
            .spawn()?,
    );
    let url = format!("ws://{ws}/v1/ws");
    let writer = loop {
        if broker.0.try_wait()?.is_some() {
            return Err("broker exited before handshake".into());
        }
        if let Ok(s) = StrictSession::connect(&url).await {
            break s;
        }
        sleep(Duration::from_millis(40)).await;
    };
    let mut reader = ReaderSession::connect(&url).await?;
    reader.subscribe_snapshot("sub", "lab", topic).await?;
    let mut snapshot = Reader::new("lab");
    snapshot.grant_credits(128);
    loop {
        let frame = reader.next_frame().await?;
        snapshot.apply(&frame)?;
        if frame["op"] == "SNAPSHOT_END" {
            break;
        }
    }
    let actual = snapshot
        .visible()
        .iter()
        .map(|(k, v)| Ok((k.clone(), (num(&v.data, "source")?, num(&v.data, "value")?))))
        .collect::<Result<BTreeMap<_, _>>>()?;
    if actual != oracle.state || snapshot.progress().applied_offset != Some(through) {
        return Err(format!("recovered snapshot disagrees at {through}").into());
    }
    Ok(Bridge {
        writer,
        reader,
        _broker: broker,
    })
}
fn num(v: &Value, name: &str) -> Result<u64> {
    v[name]
        .as_u64()
        .ok_or_else(|| format!("missing {name}").into())
}
async fn transfer(bridge: &mut Bridge, expected: &Event) -> Result<Observation> {
    let identity = WriteIdentity {
        producer_id: "reference".into(),
        producer_seq: expected.id,
        topic: expected.topic.clone(),
        key: expected.key.clone(),
        body: json!({"source":expected.id,"value":expected.value}),
    };
    let receipt = if expected.value.is_some() {
        bridge.writer.publish_durable(&identity).await?
    } else {
        bridge.writer.delete_durable(&identity).await?
    };
    let frame = bridge.reader.next_frame().await?;
    let offset = frame["offset"]
        .as_str()
        .ok_or("no live offset")?
        .parse::<u64>()?;
    let (id, value) = match frame["op"].as_str() {
        Some("UPSERT") => (
            num(&frame["data"], "source")?,
            Some(num(&frame["data"], "value")?),
        ),
        Some("REMOVE") if frame["reason"] == "DELETE" => (offset, None),
        _ => return Err(format!("unexpected effect {}", frame["op"]).into()),
    };
    let event = Event {
        id,
        topic: identity.topic,
        key: frame["key"].as_str().ok_or("missing key")?.into(),
        value,
    };
    Ok(Observation {
        event,
        receipt: Some(receipt),
        observed_offset: offset,
    })
}
fn checksum(path: &Path) -> Result<String> {
    let mut f = File::open(path)?;
    let mut digest = Sha256::new();
    let mut buf = [0; 65536];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        digest.update(&buf[..n]);
    }
    Ok(hex::encode(digest.finalize()))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 4 {
        return Err("usage: connect-testkit smoke|soak SEED NEW_DIRECTORY".into());
    }
    let (ticks, restarts, interval) = match args[1].as_str() {
        "soak" => (3600u64, 100u64, Duration::from_secs(1)),
        "smoke" => (32u64, 3u64, Duration::ZERO),
        _ => return Err("unsupported profile".into()),
    };
    let seed = args[2].parse::<u64>()?;
    let dir = PathBuf::from(&args[3]);
    fs::create_dir(&dir)?;
    let bin = PathBuf::from(std::env::var("CONNECT_BROKER_BIN")?);
    let data = dir.join("data");
    fs::create_dir(&data)?;
    let topic = event(seed, 1).topic;
    let mut oracle = Oracle::default();
    let mut evidence = File::create(dir.join("observations.jsonl"))?;
    let mut restarts_log = File::create(dir.join("restarts.jsonl"))?;
    let mut histogram = BTreeMap::<u128, u64>::new();
    let deadline = Duration::from_secs(15);
    let mut bridge = timeout(deadline, start(&bin, &data, &topic, &oracle, 0)).await??;
    let start_time = Instant::now();
    let mut count = 0;
    let mut restart_count = 0;
    for tick in 0..ticks {
        for _ in 0..4 {
            let expected = event(seed, count + 1);
            let then = Instant::now();
            let actual = timeout(deadline, transfer(&mut bridge, &expected)).await??;
            let micros = then.elapsed().as_micros();
            *histogram.entry(micros).or_default() += 1;
            writeln!(evidence, "{}", json!({"effect":actual,"latency_us":micros}))?;
            oracle
                .accept(&expected, &actual)
                .map_err(|id| format!("first offending source {id}"))?;
            count += 1;
        }
        let width = ticks / restarts;
        let scheduled = restart_count * width + seed.wrapping_add(restart_count * 17) % width;
        if restart_count < restarts && tick == scheduled {
            drop(bridge);
            bridge = timeout(deadline, start(&bin, &data, &topic, &oracle, count)).await??;
            restart_count += 1;
            writeln!(
                restarts_log,
                "{}",
                json!({"through":count,"restart":restart_count,"elapsed_ms":start_time.elapsed().as_millis()})
            )?;
        }
        tokio::time::sleep_until(start_time + interval * (tick + 1) as u32).await;
    }
    drop(bridge);
    let elapsed = start_time.elapsed();
    if restart_count != restarts || elapsed < interval * ticks as u32 {
        return Err("partial run".into());
    }
    evidence.sync_all()?;
    restarts_log.sync_all()?;
    let logical = oracle
        .finish(ticks * 4)
        .map_err(|id| format!("missing source {id}"))?;
    let hist = dir.join("histogram.json");
    fs::write(&hist, serde_json::to_vec(&histogram)?)?;
    let report = json!({"profile":args[1],"seed":seed,"records":count,"elapsed_ms":elapsed.as_millis(),"restarts":restart_count,"logical":logical,
 "histogram_sha256":checksum(&hist)?,"observations_sha256":checksum(&dir.join("observations.jsonl"))?,"restarts_sha256":checksum(&dir.join("restarts.jsonl"))?,
 "broker_sha256":checksum(&bin)?,"runner_sha256":checksum(&std::env::current_exe()?)?,
 "os":std::env::consts::OS,"arch":std::env::consts::ARCH,"cpu_max":fs::read_to_string("/sys/fs/cgroup/cpu.max")?.trim(),
 "revision":std::env::var("CONNECT_REVISION")?,"command":args});
    fs::write(dir.join("report.json"), serde_json::to_vec_pretty(&report)?)?;
    println!("{report}");
    Ok(())
}
