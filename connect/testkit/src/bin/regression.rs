//! Interleaved local disabled and idle screens. No external services.
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::Write,
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

struct Idle(Child);
impl Drop for Idle {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn idle(name: &str) -> Result<Idle> {
    let address = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    let config = format!("{name}.json");
    fs::write(
        &config,
        serde_json::to_vec(&json!({
        "bind":address,"checkpoint_root":std::env::current_dir()?.join(format!("state-{name}")),
        "routes":{},"principals":{},"mutations_enabled":false
        }))?,
    )?;
    let mut agent = Idle(
        Command::new("./connect-admin")
            .args(["serve", &config])
            .spawn()?,
    );
    for _ in 0..100 {
        if agent.0.try_wait()?.is_some() {
            return Err("idle supervisor exited".into());
        }
        if Command::new("./connect-admin")
            .args(["probe", &address.to_string()])
            .status()?
            .success()
        {
            return Ok(agent);
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    Err("idle supervisor did not start".into())
}

fn hash(path: impl AsRef<Path>) -> Result<String> {
    Ok(hex::encode(Sha256::digest(fs::read(path)?)))
}

fn round(name: &str, with_idle: bool, logical: &str) -> Result<(u64, u64)> {
    let mut agent = if with_idle { Some(idle(name)?) } else { None };
    if !Command::new("./connect-testkit")
        .args(["smoke", "17", name])
        .env("CONNECT_BROKER_BIN", "./volts-broker")
        .stdout(Stdio::null())
        .status()?
        .success()
    {
        return Err("run failed".into());
    }
    if let Some(a) = &mut agent {
        if a.0.try_wait()?.is_some() {
            return Err("idle supervisor lost".into());
        }
    }
    let read = |file: &str| fs::read(format!("{name}/{file}"));
    let report: Value = serde_json::from_slice(&read("report.json")?)?;
    if report["logical"] != logical
        || report["records"] != 128
        || report["restarts"] != 3
        || report["revision"] != std::env::var("CONNECT_REVISION")?
        || report["runner_sha256"] != hash("connect-testkit")?
        || report["broker_sha256"] != hash("volts-broker")?
    {
        return Err("build or ledger drift".into());
    }
    for (file, key) in [
        ("histogram.json", "histogram_sha256"),
        ("observations.jsonl", "observations_sha256"),
        ("restarts.jsonl", "restarts_sha256"),
    ] {
        if report[key] != hash(format!("{name}/{file}"))? {
            return Err("artifact drift".into());
        }
    }
    let hist: BTreeMap<u64, u64> = serde_json::from_slice(&read("histogram.json")?)?;
    let mut n = 0;
    let mut p99 = None;
    for (us, count) in hist {
        n += count;
        if n >= 127 && p99.is_none() {
            p99 = Some(us);
        }
    }
    if n != 128 {
        return Err("incomplete histogram".into());
    }
    Ok((
        report["elapsed_ms"].as_u64().ok_or("missing time")?,
        p99.ok_or("missing quantile")?,
    ))
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 2 {
        return Err("usage: regression NEW_SCREEN_DIRECTORY".into());
    }
    let reference: Value = serde_json::from_slice(&fs::read("first/report.json")?)?;
    let logical = reference["logical"].as_str().ok_or("missing reference")?;
    fs::create_dir(&args[1])?;
    for binary in ["connect-testkit", "volts-broker", "connect-admin"] {
        fs::copy(binary, Path::new(&args[1]).join(binary))?;
    }
    std::env::set_current_dir(&args[1])?;
    let mut raw = File::create_new("pairs.jsonl")?;
    let mut table = File::create_new("rounds.md")?;
    writeln!(table,"| Profile | Round | Order | A ms | B ms | A p99 µs | B p99 µs | Delta % | Verdict |\n|---|---:|---|---:|---:|---:|---:|---:|---|")?;
    let mut noise = 0f64;
    let mut adverse = 0;
    for (profile, pairs) in [("noise", 4), ("disabled", 6), ("idle", 6)] {
        for pair in 0..pairs {
            let mut values = [(0, 0); 2];
            let reversed = pair % 2 == 1;
            for index in if reversed { [1, 0] } else { [0, 1] } {
                let name = format!("{profile}-{pair}-{index}");
                values[index] = round(&name, profile == "idle" && index == 1, logical)?;
            }
            let [(a, pa), (b, pb)] = values;
            if a == 0 || b == 0 {
                return Err("invalid timing".into());
            }
            let delta = 100.0 * (b as f64 / a as f64 - 1.0);
            let verdict = if profile == "noise" {
                noise = noise.max(delta.abs());
                "A/A"
            } else if delta > noise {
                adverse += 1;
                "above noise"
            } else {
                "within budget"
            };
            let order = if profile == "noise" {
                "AA"
            } else if reversed {
                "BA"
            } else {
                "AB"
            };
            writeln!(
                raw,
                "{}",
                json!({"profile":profile,"round":pair,"order":order,"a_ms":a,"b_ms":b,"a_p99_us":pa,"b_p99_us":pb,"delta_pct":delta,"verdict":verdict})
            )?;
            raw.sync_all()?;
            writeln!(table,"| {profile} | {pair} | {order} | {a} | {b} | {pa} | {pb} | {delta:.2} | {verdict} |")?;
        }
    }
    writeln!(table,"\n128 effects per arm. Small-sample p99 is descriptive. Maximum absolute A/A difference {noise:.2}%. {adverse} adverse rounds.")?;
    let summary = json!({"verdict":if adverse==0{"within local noise envelope"}else{"unqualified"},"adverse_rounds":adverse,"max_abs_noise_pct":noise,
 "pairs_sha256":hash("pairs.jsonl")?,"admin_sha256":hash("connect-admin")?,"revision":std::env::var("CONNECT_REVISION")?,"command":args});
    fs::write("screen.json", serde_json::to_vec_pretty(&summary)?)?;
    println!("{summary}");
    Ok(())
}
