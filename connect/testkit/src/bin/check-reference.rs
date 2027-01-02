//! Validate a reference run by replaying the raw effects, never its summary alone.
use connect_testkit::{event, Observation, Oracle};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, path::Path};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn check(root: &Path, name: &str, revision: &str) -> Result<String> {
    let dir = root.join(name);
    let report: Value = serde_json::from_slice(&fs::read(dir.join("report.json"))?)?;
    let (ticks, restarts, min_ms) = match report["profile"].as_str() {
        Some("smoke") => (32u64, 3u64, 0u64),
        Some("soak") => (3600, 100, 3_600_000),
        _ => return Err("unsupported run type".into()),
    };
    let seed = report["seed"].as_u64().ok_or("no seed")?;
    let duration = report["elapsed_ms"].as_u64().ok_or("missing duration")?;
    if report["revision"] != revision
        || revision.len() != 40
        || !revision.bytes().all(|c| c.is_ascii_hexdigit())
        || duration < min_ms
        || report["restarts"] != restarts
        || report["records"] != ticks * 4
        || ["os", "arch", "cpu_max"]
            .iter()
            .any(|field| report[field].as_str().is_none_or(str::is_empty))
        || report["command"]
            != serde_json::json!([
                "./connect-testkit",
                report["profile"],
                seed.to_string(),
                name
            ])
    {
        return Err("partial or mismatched report".into());
    }
    for (path, field) in [
        (root.join("volts-broker"), "broker_sha256"),
        (root.join("connect-testkit"), "runner_sha256"),
        (dir.join("histogram.json"), "histogram_sha256"),
        (dir.join("restarts.jsonl"), "restarts_sha256"),
        (dir.join("observations.jsonl"), "observations_sha256"),
    ] {
        if report[field] != hex::encode(Sha256::digest(fs::read(path)?)) {
            return Err(format!("{field} mismatch").into());
        }
    }
    let mut oracle = Oracle::default();
    let mut hist = BTreeMap::<u64, u64>::new();
    for (index, line) in fs::read_to_string(dir.join("observations.jsonl"))?
        .lines()
        .enumerate()
    {
        let row: Value = serde_json::from_str(line)?;
        let observed: Observation = serde_json::from_value(row["effect"].clone())?;
        let id = index as u64 + 1;
        oracle
            .accept(&event(seed, id), &observed)
            .map_err(|n| format!("first offending source {n}"))?;
        *hist
            .entry(row["latency_us"].as_u64().ok_or("missing latency")?)
            .or_default() += 1;
    }
    let logical = oracle
        .finish(ticks * 4)
        .map_err(|n| format!("missing source {n}"))?;
    if report["logical"] != logical
        || hist
            != serde_json::from_slice::<BTreeMap<u64, u64>>(&fs::read(dir.join("histogram.json"))?)?
    {
        return Err("logical result or histogram mismatch".into());
    }
    let mut seen = 0;
    let mut last = 0;
    let width = ticks / restarts;
    for line in fs::read_to_string(dir.join("restarts.jsonl"))?.lines() {
        let row: Value = serde_json::from_str(line)?;
        let ms = row["elapsed_ms"].as_u64().ok_or("missing restart time")?;
        let tick = width * seen + seed.wrapping_add(17 * seen) % width;
        seen += 1;
        if row["restart"] != seen
            || row["through"] != (tick + 1) * 4
            || ms < last
            || ms > duration
            || ms < tick * (min_ms / ticks)
        {
            return Err("invalid restart schedule".into());
        }
        last = ms;
    }
    if seen != restarts {
        return Err("missing restart".into());
    }
    Ok(logical)
}

fn verify_build(campaign: &Path, screen: &Path) -> Result<()> {
    for binary in ["connect-admin", "volts-broker", "connect-testkit"] {
        let digest = |dir: &Path| fs::read(dir.join(binary)).map(Sha256::digest);
        if digest(campaign)? != digest(screen)? {
            return Err(format!("screen used different {binary}").into());
        }
    }
    Ok(())
}

fn screen(root: &Path, revision: &str, logical: &str) -> Result<()> {
    let summary: Value = serde_json::from_slice(&fs::read(root.join("screen.json"))?)?;
    let raw = fs::read(root.join("pairs.jsonl"))?;
    if summary["revision"] != revision
        || summary["pairs_sha256"] != hex::encode(Sha256::digest(&raw))
        || summary["admin_sha256"]
            != hex::encode(Sha256::digest(fs::read(root.join("connect-admin"))?))
    {
        return Err("screen build or pair digest mismatch".into());
    }
    let mut pairs = std::str::from_utf8(&raw)?.lines();
    let mut noise = 0.0f64;
    let mut adverse = 0;
    for (profile, n) in [("noise", 4), ("disabled", 6), ("idle", 6)] {
        for round in 0..n {
            let pair: Value = serde_json::from_str(pairs.next().ok_or("missing pair")?)?;
            let order = if profile == "noise" {
                "AA"
            } else if round % 2 == 0 {
                "AB"
            } else {
                "BA"
            };
            if pair["profile"] != profile || pair["round"] != round || pair["order"] != order {
                return Err("pair order mismatch".into());
            }
            let mut times = [0u64; 2];
            for (index, label) in ["a", "b"].iter().enumerate() {
                let name = format!("{profile}-{round}-{index}");
                if check(root, &name, revision)? != logical {
                    return Err("logical mismatch across arms".into());
                }
                let dir = root.join(&name);
                let report: Value = serde_json::from_slice(&fs::read(dir.join("report.json"))?)?;
                let hist: BTreeMap<u64, u64> =
                    serde_json::from_slice(&fs::read(dir.join("histogram.json"))?)?;
                let mut total = 0;
                let p99 = hist
                    .into_iter()
                    .find_map(|(us, count)| {
                        total += count;
                        (total >= 127).then_some(us)
                    })
                    .ok_or("missing quantile")?;
                let elapsed = report["elapsed_ms"].as_u64().ok_or("missing elapsed")?;
                if elapsed == 0
                    || pair[format!("{label}_ms")] != elapsed
                    || pair[format!("{label}_p99_us")] != p99
                {
                    return Err("derived statistic mismatch".into());
                }
                if (profile == "idle" && index == 1)
                    != root.join(format!("state-{name}/admin.sqlite")).is_file()
                {
                    return Err("wrong idle arm".into());
                }
                times[index] = elapsed;
            }
            let delta = 100.0 * (times[1] as f64 / times[0] as f64 - 1.0);
            let verdict = if profile == "noise" {
                noise = noise.max(delta.abs());
                "A/A"
            } else if delta > noise {
                adverse += 1;
                "above noise"
            } else {
                "within budget"
            };
            if pair["verdict"] != verdict
                || (pair["delta_pct"].as_f64().ok_or("missing delta")? - delta).abs() > 1e-9
            {
                return Err("invalid verdict".into());
            }
        }
    }
    let reported = summary["max_abs_noise_pct"]
        .as_f64()
        .ok_or("missing noise estimate")?;
    if (reported - noise).abs() > 1e-9
        || pairs.next().is_some()
        || summary["adverse_rounds"] != adverse
        || adverse != 0
        || summary["verdict"] != "within local noise envelope"
    {
        return Err("unqualified regression screen".into());
    }
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 4 {
        return Err("usage: check-reference ARTIFACT_ROOT RUNNER_SHA SCREEN_DIRECTORY".into());
    }
    let root = Path::new(&args[1]);
    let first = check(root, "first", &args[2])?;
    let second = check(root, "second", &args[2])?;
    if first != second
        || fs::canonicalize(root.join("first"))? == fs::canonicalize(root.join("second"))?
    {
        return Err("two independent matching ledgers required".into());
    }
    println!("C01 matching logical checksums {first}");
    for (name, profile) in [("first", "smoke"), ("second", "smoke"), ("soak", "soak")] {
        let report: Value =
            serde_json::from_slice(&fs::read(root.join(name).join("report.json"))?)?;
        if report["profile"] != profile {
            return Err("incorrect profile".into());
        }
    }
    let soak = check(root, "soak", &args[2])?;
    verify_build(root, &root.join(&args[3]))?;
    screen(&root.join(&args[3]), &args[2], &first)?;
    println!("C02 soak, restart and screen verified {soak}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use connect_testkit::Observation;
    use std::io::Write;
    #[test]
    fn reject_screen_rebuilt_with_other_binaries() {
        let root = std::env::temp_dir().join(format!("screen-build-{}", std::process::id()));
        let screen = root.join("screen");
        fs::create_dir_all(&screen).unwrap();
        for name in ["connect-admin", "volts-broker", "connect-testkit"] {
            fs::write(root.join(name), name).unwrap();
            fs::write(screen.join(name), name).unwrap();
        }
        verify_build(&root, &screen).unwrap();
        fs::write(screen.join("volts-broker"), "different").unwrap();
        assert!(verify_build(&root, &screen).is_err());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn reject_corruption_missing_histogram_and_incomplete_restart_trace() {
        let root = std::env::temp_dir().join(format!("reference-check-{}", std::process::id()));
        let dir = root.join("first");
        fs::create_dir_all(&dir).unwrap();
        let revision = "a".repeat(40);
        let hash = |bytes: &[u8]| hex::encode(Sha256::digest(bytes));
        for name in ["volts-broker", "connect-testkit"] {
            fs::write(root.join(name), name).unwrap();
        }
        let mut oracle = Oracle::default();
        let mut observations = Vec::new();
        for id in 1..=128 {
            let expected = event(17, id);
            let actual = Observation {
                event: expected.clone(),
                observed_offset: id,
                receipt: Some(id),
            };
            oracle.accept(&expected, &actual).unwrap();
            writeln!(
                observations,
                "{}",
                serde_json::json!({"latency_us":25,"effect":actual})
            )
            .unwrap();
        }
        let histogram = br#"{"25":128}"#;
        let mut restarts = Vec::new();
        for (i, n) in [32, 60, 88].into_iter().enumerate() {
            writeln!(
                restarts,
                "{}",
                serde_json::json!({"through":n,"elapsed_ms":i+1,"restart":i+1})
            )
            .unwrap();
        }
        fs::write(dir.join("histogram.json"), histogram).unwrap();
        fs::write(dir.join("observations.jsonl"), &observations).unwrap();
        fs::write(dir.join("restarts.jsonl"), &restarts).unwrap();
        let mut report = serde_json::json!({
        "profile":"smoke","seed":17,"records":128,"restarts":3,"elapsed_ms":25,"logical":oracle.finish(128).unwrap(),
        "histogram_sha256":hash(histogram),"observations_sha256":hash(&observations),"restarts_sha256":hash(&restarts),
        "broker_sha256":hash(b"volts-broker"),"runner_sha256":hash(b"connect-testkit"),
        "revision":revision,"os":"linux","arch":"x86_64","cpu_max":"400000 100000","command":["./connect-testkit","smoke","17","first"]
        });
        let save = |report: &Value| fs::write(dir.join("report.json"), report.to_string()).unwrap();
        save(&report);
        check(&root, "first", &revision).unwrap();
        fs::write(root.join("connect-testkit"), "different").unwrap();
        assert!(check(&root, "first", &revision).is_err());
        fs::write(root.join("connect-testkit"), "connect-testkit").unwrap();
        fs::remove_file(dir.join("histogram.json")).unwrap();
        assert!(check(&root, "first", &revision).is_err());
        fs::write(dir.join("histogram.json"), histogram).unwrap();
        let shortened = restarts.split_inclusive(|b| *b == b'\n').next().unwrap();
        fs::write(dir.join("restarts.jsonl"), shortened).unwrap();
        report["restarts_sha256"] = hash(shortened).into();
        save(&report);
        assert!(check(&root, "first", &revision).is_err());
    }
}
