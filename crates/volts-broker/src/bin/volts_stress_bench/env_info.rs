//! Environment & hardware block: everything needed to compare two benchmark runs
//! honestly (CPU topology, pinning, OS/WSL2, filesystem, toolchain, commit, flags).

use std::collections::BTreeSet;
use std::path::Path;
use std::process::Command;

use serde_json::{json, Value};

fn read(path: &str) -> Option<String> {
    std::fs::read_to_string(path)
        .ok()
        .map(|s| s.trim().to_string())
}

fn run(cmd: &str, args: &[&str], dir: Option<&Path>) -> Option<String> {
    let mut c = Command::new(cmd);
    c.args(args);
    if let Some(d) = dir {
        c.current_dir(d);
    }
    let out = c.output().ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// `YYYY-MM-DDTHH:MM:SSZ` for a Unix time (civil-from-days; no date crate needed).
pub(crate) fn utc_rfc3339(unix_secs: u64) -> String {
    let days = (unix_secs / 86_400) as i64;
    let rem = unix_secs % 86_400;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3_600,
        (rem / 60) % 60,
        rem % 60
    )
}

/// `Cpus_allowed_list` of a process (`self` or a pid): the effective `taskset` mask.
pub(crate) fn cpus_allowed(pid: &str) -> Option<String> {
    read(&format!("/proc/{pid}/status"))?
        .lines()
        .find(|l| l.starts_with("Cpus_allowed_list:"))
        .map(|l| l["Cpus_allowed_list:".len()..].trim().to_string())
}

fn cpu_topology() -> Value {
    let cpuinfo = read("/proc/cpuinfo").unwrap_or_default();
    let model = cpuinfo
        .lines()
        .find(|l| l.starts_with("model name"))
        .and_then(|l| l.split_once(':'))
        .map(|(_, v)| v.trim().to_string());
    let logical = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(0);
    let online = read("/sys/devices/system/cpu/online");
    let mut cores = BTreeSet::new();
    let mut sockets = BTreeSet::new();
    let mut siblings = Vec::new();
    let mut max_khz = Vec::new();
    let mut n = 0usize;
    while Path::new(&format!("/sys/devices/system/cpu/cpu{n}")).exists() {
        let base = format!("/sys/devices/system/cpu/cpu{n}");
        let pkg = read(&format!("{base}/topology/physical_package_id"));
        let core = read(&format!("{base}/topology/core_id"));
        if let (Some(p), Some(c)) = (&pkg, &core) {
            cores.insert((p.clone(), c.clone()));
            sockets.insert(p.clone());
        }
        if let Some(s) = read(&format!("{base}/topology/thread_siblings_list")) {
            if !siblings.contains(&s) {
                siblings.push(s);
            }
        }
        if let Some(k) = read(&format!("{base}/cpufreq/cpuinfo_max_freq")) {
            max_khz.push(json!({"cpu": n, "maxMHz": k.parse::<u64>().unwrap_or(0) / 1000}));
        }
        n += 1;
    }
    let threads_per_core = if cores.is_empty() {
        None
    } else {
        Some(n as f64 / cores.len() as f64)
    };
    // Hybrid Intel (Alder/Raptor Lake) on bare-metal Linux exposes P/E core PMUs here;
    // WSL2's Hyper-V vCPUs normally hide this, so the user must map P-cores by hand.
    let p_cores = read("/sys/devices/cpu_core/cpus");
    let e_cores = read("/sys/devices/cpu_atom/cpus");
    json!({
        "model": model,
        "logicalCpusVisible": n,
        "availableParallelism": logical,
        "online": online,
        "physicalCores": (!cores.is_empty()).then_some(cores.len()),
        "sockets": (!sockets.is_empty()).then_some(sockets.len()),
        "threadsPerCore": threads_per_core,
        "smtSiblingGroups": siblings,
        "hybrid": {"pCoreCpus": p_cores, "eCoreCpus": e_cores},
        "governor": read("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"),
        "maxFreqPerCpu": max_khz,
        "numaNodes": std::fs::read_dir("/sys/devices/system/node")
            .map(|d| d.filter_map(Result::ok)
                .filter(|e| e.file_name().to_string_lossy().starts_with("node"))
                .count())
            .ok(),
    })
}

fn meminfo_kb(field: &str) -> Option<u64> {
    read("/proc/meminfo")?
        .lines()
        .find(|l| l.starts_with(field))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|v| v.parse().ok())
}

/// Filesystem type of the mount holding `path` (longest `/proc/mounts` prefix).
fn fs_type(path: &Path) -> Option<String> {
    let canon = std::fs::canonicalize(path).ok()?;
    let canon = canon.to_string_lossy().to_string();
    let mounts = read("/proc/mounts")?;
    mounts
        .lines()
        .filter_map(|l| {
            let f: Vec<&str> = l.split_whitespace().collect();
            (f.len() >= 3).then(|| (f[1].to_string(), f[2].to_string(), f[0].to_string()))
        })
        .filter(|(mnt, _, _)| {
            canon == *mnt || canon.starts_with(&format!("{}/", mnt.trim_end_matches('/')))
        })
        .max_by_key(|(mnt, _, _)| mnt.len())
        .map(|(mnt, ty, dev)| format!("{ty} ({dev} on {mnt})"))
}

fn os_block() -> Value {
    let release = read("/proc/sys/kernel/osrelease");
    let pretty = read("/etc/os-release").and_then(|s| {
        s.lines()
            .find(|l| l.starts_with("PRETTY_NAME="))
            .map(|l| l["PRETTY_NAME=".len()..].trim_matches('"').to_string())
    });
    let wsl = release
        .as_deref()
        .is_some_and(|r| r.to_ascii_lowercase().contains("microsoft"))
        || std::env::var_os("WSL_DISTRO_NAME").is_some();
    json!({
        "family": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "distro": pretty,
        "kernel": release,
        "kernelVersion": read("/proc/version"),
        "wsl": wsl,
        "wslDistro": std::env::var("WSL_DISTRO_NAME").ok(),
        "wslInterop": Path::new("/proc/sys/fs/binfmt_misc/WSLInterop").exists(),
        "virtualization": run("systemd-detect-virt", &[], None),
        "loadAvgAtStart": read("/proc/loadavg"),
    })
}

fn git_block(repo: &Path) -> Value {
    let sha = std::env::var("VOLTS_BENCH_GIT_SHA")
        .ok()
        .or_else(|| run("git", &["rev-parse", "HEAD"], Some(repo)));
    let dirty = match std::env::var("VOLTS_BENCH_GIT_DIRTY").ok() {
        Some(v) => Some(v == "1" || v == "true"),
        None => run("git", &["status", "--porcelain"], Some(repo)).map(|s| !s.is_empty()),
    };
    json!({
        "commit": sha,
        "dirty": dirty,
        "branch": run("git", &["rev-parse", "--abbrev-ref", "HEAD"], Some(repo)),
        "subject": run("git", &["log", "-1", "--format=%s"], Some(repo)),
    })
}

pub(crate) struct EnvInputs<'a> {
    pub label: &'a str,
    pub quick: bool,
    pub broker_exe: &'a Path,
    pub memory_profile: &'a str,
    pub broker_cpus: Option<&'a str>,
    pub data_root: &'a Path,
    pub argv: Vec<String>,
}

/// Capture the environment block (JSON). Broker launch lines are added after the run.
pub(crate) fn capture(inp: &EnvInputs<'_>) -> Value {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let repo = std::env::var_os("VOLTS_BENCH_REPO")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_default());
    let rustc = std::env::var("VOLTS_BENCH_RUSTC")
        .ok()
        .or_else(|| run("rustc", &["--version"], Some(&repo)));
    let mem_total = meminfo_kb("MemTotal:");
    json!({
        "schema": "volts-bench-env/v1",
        "label": inp.label,
        "timestampUtc": utc_rfc3339(now),
        "mode": if inp.quick { "quick" } else { "full" },
        "hostname": read("/proc/sys/kernel/hostname").or_else(|| std::env::var("COMPUTERNAME").ok()),
        "cpu": cpu_topology(),
        "pinning": {
            "brokerCpusRequested": inp.broker_cpus,
            "clientCpusRequested": std::env::var("VOLTS_BENCH_CLIENT_CPUS").ok().filter(|s| !s.is_empty()),
            "clientCpusEffective": cpus_allowed("self"),
            "brokerCpusEffective": Value::Null,
            "brokerThreadPlacement": Value::Null,
            "method": if inp.broker_cpus.is_some() { "taskset -c (broker spawned via taskset; bench pinned by the runner script)" } else { "none (OS scheduler)" },
        },
        "os": os_block(),
        "memory": {
            "totalMB": mem_total.map(|k| k / 1024),
            "swapTotalMB": meminfo_kb("SwapTotal:").map(|k| k / 1024),
            "transparentHugepages": read("/sys/kernel/mm/transparent_hugepage/enabled"),
        },
        "storage": {
            "dataRoot": inp.data_root.display().to_string(),
            "filesystem": fs_type(inp.data_root),
        },
        "toolchain": {
            "rustc": rustc,
            "profile": if cfg!(debug_assertions) { "debug" } else { "release" },
            "brokerExe": inp.broker_exe.display().to_string(),
        },
        "git": git_block(&repo),
        "broker": {
            "memoryProfile": inp.memory_profile,
            "memoryBudgetMB": std::env::var("VOLTS_MEMORY_BUDGET_MB").ok(),
            "launches": Value::Array(vec![]),
        },
        "benchArgv": inp.argv,
    })
}

fn s(v: &Value) -> String {
    match v {
        Value::Null => "—".into(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Markdown rendering of [`capture`]'s block.
pub(crate) fn markdown(env: &Value) -> String {
    let mut md = String::from("#### Environment & hardware\n\n| Field | Value |\n|---|---|\n");
    let rows: [(&str, &str); 28] = [
        ("Label", "/label"),
        ("Timestamp (UTC)", "/timestampUtc"),
        ("Mode", "/mode"),
        ("Hostname", "/hostname"),
        ("CPU model", "/cpu/model"),
        ("Logical CPUs visible", "/cpu/logicalCpusVisible"),
        ("Physical cores", "/cpu/physicalCores"),
        ("Threads per core", "/cpu/threadsPerCore"),
        ("Sockets / NUMA nodes", "/cpu/sockets"),
        ("Hybrid P-core CPUs", "/cpu/hybrid/pCoreCpus"),
        ("Hybrid E-core CPUs", "/cpu/hybrid/eCoreCpus"),
        ("CPU governor", "/cpu/governor"),
        ("Broker CPUs (requested)", "/pinning/brokerCpusRequested"),
        ("Broker CPUs (effective)", "/pinning/brokerCpusEffective"),
        ("Broker thread placement", "/pinning/brokerThreadPlacement"),
        (
            "Load generator CPUs (requested)",
            "/pinning/clientCpusRequested",
        ),
        (
            "Load generator CPUs (effective)",
            "/pinning/clientCpusEffective",
        ),
        ("OS / distro", "/os/distro"),
        ("Kernel", "/os/kernel"),
        ("WSL", "/os/wsl"),
        ("Virtualization", "/os/virtualization"),
        ("RAM (MB)", "/memory/totalMB"),
        ("Data root filesystem", "/storage/filesystem"),
        ("rustc", "/toolchain/rustc"),
        ("Build profile", "/toolchain/profile"),
        ("Git commit", "/git/commit"),
        ("Git dirty", "/git/dirty"),
        ("Broker memory profile", "/broker/memoryProfile"),
    ];
    for (name, ptr) in rows {
        let v = env.pointer(ptr).cloned().unwrap_or(Value::Null);
        let v = if ptr == "/cpu/sockets" {
            format!(
                "{} / {}",
                s(&v),
                s(env.pointer("/cpu/numaNodes").unwrap_or(&Value::Null))
            )
        } else {
            s(&v)
        };
        md.push_str(&format!("| {name} | {} |\n", v.replace('|', "\\|")));
    }
    md.push_str(&format!(
        "| Load average at start | {} |\n",
        s(env.pointer("/os/loadAvgAtStart").unwrap_or(&Value::Null))
    ));
    if let Some(launches) = env.pointer("/broker/launches").and_then(Value::as_array) {
        md.push_str("\nBroker launch command lines (ports and paths normalized):\n\n");
        for l in launches {
            md.push_str(&format!("- `{}`\n", s(l)));
        }
    }
    if let Some(argv) = env.pointer("/benchArgv").and_then(Value::as_array) {
        let argv: Vec<String> = argv.iter().map(s).collect();
        md.push_str(&format!("\nBench command: `{}`\n", argv.join(" ")));
    }
    md
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn utc_formatting_matches_known_instants() {
        assert_eq!(utc_rfc3339(0), "1970-01-01T00:00:00Z");
        assert_eq!(utc_rfc3339(951_782_400), "2000-02-29T00:00:00Z");
        assert_eq!(utc_rfc3339(1_798_000_000), "2026-12-23T04:26:40Z");
    }
}
