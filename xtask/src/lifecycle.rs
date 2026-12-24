//! Runs lifecycle tests and collects how each broker process they started ended.

use std::path::Path;
use std::process::Command;

use anyhow::{bail, Context, Result};
use serde_json::Value;

/// Run `binaries` of volts-broker's integration tests. Each of `restarts`, by test name, must
/// have recorded the exits of real broker processes. Returns every recorded exit.
pub fn run(gate: &str, binaries: &[&str], restarts: &[&str]) -> Result<Vec<Value>> {
    let dir = Path::new("target/evidence").join(gate);
    std::fs::create_dir_all(&dir)?;
    let log = std::path::absolute(dir.join("broker_exits.jsonl"))?;
    std::fs::write(&log, "")?;
    let mut cmd = Command::new("cargo");
    cmd.args(["test", "-p", "volts-broker", "--release", "--locked"]);
    for binary in binaries {
        cmd.args(["--test", binary]);
    }
    let status = cmd
        .args(["--", "--nocapture", "--test-threads=1"])
        .env("VOLTS_LIFECYCLE_LOG", &log)
        .status()
        .with_context(|| format!("cargo test {binaries:?}"))?;
    if !status.success() {
        bail!("{gate} FAIL: {binaries:?}");
    }
    let exits = check(&std::fs::read_to_string(&log)?, restarts);
    exits.with_context(|| format!("{gate} FAIL: broker exits"))
}

fn check(log: &str, restarts: &[&str]) -> Result<Vec<Value>> {
    let exits: Vec<Value> = log
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    for test in restarts {
        let of_test = exits.iter().filter(|e| e["test"] == *test).count();
        if of_test < 2 {
            bail!("{test} recorded {of_test} broker exits, so it restarted no process");
        }
    }
    for exit in &exits {
        if exit["request"] == "SIGTERM" && exit["exitCode"] != 0 {
            bail!("unclean shutdown: {exit}");
        }
    }
    Ok(exits)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn log(exits: &[(&str, &str, Option<i32>)]) -> String {
        exits
            .iter()
            .map(|(test, request, code)| {
                format!(
                    "{}\n",
                    json!({"test": test, "request": request, "exitCode": code})
                )
            })
            .collect()
    }

    #[test]
    fn a_restart_test_must_show_its_processes_ended_cleanly() {
        let good = log(&[("a", "SIGTERM", Some(0)), ("a", "SIGKILL", None)]);
        assert_eq!(check(&good, &["a"]).unwrap().len(), 2);
        assert!(check(&good, &["a", "b"]).is_err(), "b recorded nothing");
        let once = log(&[("a", "SIGTERM", Some(0))]);
        assert!(check(&once, &["a"]).is_err(), "one process is no restart");
        let unclean = log(&[("a", "SIGTERM", Some(0)), ("a", "SIGTERM", Some(101))]);
        assert!(check(&unclean, &["a"]).is_err());
        let signalled = log(&[("a", "SIGTERM", None), ("a", "SIGTERM", Some(0))]);
        assert!(check(&signalled, &["a"]).is_err());
    }
}
