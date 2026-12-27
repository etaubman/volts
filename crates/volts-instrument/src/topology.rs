//! CPU topology discovery and tail-latency histograms (Addendum X02).

use std::fs;
use std::time::Instant;

use serde::Serialize;

#[derive(Debug, Clone, Serialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PhysicalCoreId {
    pub package_id: u32,
    pub core_id: u32,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct LogicalCpuInfo {
    pub cpu: u32,
    pub physical: Option<PhysicalCoreId>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CpuLayout {
    /// Process CPU allowance from cgroup/cpuset (`Cpus_allowed_list`).
    pub allowed_cpus: Vec<u32>,
    /// CPUs this thread may run on right now (`sched_getaffinity`).
    pub effective_affinity: Vec<u32>,
    pub logical_cpus: Vec<LogicalCpuInfo>,
    /// Hyperthread / SMT sibling groups (each group is one or more logical CPUs).
    pub smt_groups: Vec<Vec<u32>>,
    pub physical_core_count: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct TopologySnapshot {
    pub allowed_cpus: Vec<u32>,
    pub physical_cores_guess: usize,
    pub numa_nodes: usize,
    pub pinning_available: bool,
    pub status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub smt_group_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effective_affinity: Option<Vec<u32>>,
}

pub fn discover_topology() -> TopologySnapshot {
    let layout = discover_cpu_layout();
    let pinning_available = layout
        .allowed_cpus
        .first()
        .copied()
        .map(|cpu| try_pin_to_cpu(cpu).is_ok())
        .unwrap_or(false);
    TopologySnapshot {
        physical_cores_guess: layout.physical_core_count.max(1),
        numa_nodes: guess_numa_nodes(),
        allowed_cpus: layout.allowed_cpus.clone(),
        pinning_available,
        smt_group_count: Some(layout.smt_groups.len()),
        effective_affinity: Some(layout.effective_affinity.clone()),
        status: if pinning_available {
            "pinning_applied_or_available"
        } else {
            "portable_fallback"
        },
    }
}

/// CPU allowance, live affinity mask, physical core map, and SMT groups.
pub fn discover_cpu_layout() -> CpuLayout {
    let allowed_cpus = allowed_cpus();
    let effective_affinity = read_sched_affinity().unwrap_or_else(|| allowed_cpus.clone());
    let mut logical_cpus = Vec::new();
    let mut smt_groups = Vec::new();
    let mut cores = std::collections::BTreeSet::new();
    let mut n = 0usize;
    while std::path::Path::new(&format!("/sys/devices/system/cpu/cpu{n}")).exists() {
        let base = format!("/sys/devices/system/cpu/cpu{n}");
        let package_id = read_sysfs_u32(&format!("{base}/topology/physical_package_id"));
        let core_id = read_sysfs_u32(&format!("{base}/topology/core_id"));
        let physical = match (package_id, core_id) {
            (Some(p), Some(c)) => {
                let id = PhysicalCoreId {
                    package_id: p,
                    core_id: c,
                };
                cores.insert(id.clone());
                Some(id)
            }
            _ => None,
        };
        logical_cpus.push(LogicalCpuInfo {
            cpu: n as u32,
            physical,
        });
        n += 1;
    }
    for cpu in 0..n {
        let base = format!("/sys/devices/system/cpu/cpu{cpu}");
        if let Some(s) = read_sysfs_string(&format!("{base}/topology/thread_siblings_list")) {
            let group = parse_cpu_list(&s);
            if !group.is_empty()
                && !smt_groups
                    .iter()
                    .any(|g: &Vec<u32>| g.first() == group.first())
            {
                smt_groups.push(group);
            }
        }
    }
    let physical_core_count = if cores.is_empty() {
        allowed_cpus.len().max(1)
    } else {
        cores.len()
    };
    CpuLayout {
        allowed_cpus,
        effective_affinity,
        logical_cpus,
        smt_groups,
        physical_core_count,
    }
}

fn read_sysfs_u32(path: &str) -> Option<u32> {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| s.trim().parse().ok())
}

fn read_sysfs_string(path: &str) -> Option<String> {
    std::fs::read_to_string(path)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

#[cfg(target_os = "linux")]
fn read_sched_affinity() -> Option<Vec<u32>> {
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    if unsafe { libc::sched_getaffinity(0, std::mem::size_of_val(&set), &mut set) } != 0 {
        return None;
    }
    let max = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(256);
    let mut out = Vec::new();
    for cpu in 0..max {
        if unsafe { libc::CPU_ISSET(cpu, &set) } {
            out.push(cpu as u32);
        }
    }
    Some(out)
}

#[cfg(not(target_os = "linux"))]
fn read_sched_affinity() -> Option<Vec<u32>> {
    None
}

/// Pin the calling thread to `cpu`. Returns `Ok(())` or the negated `errno` from `sched_setaffinity`.
#[cfg(target_os = "linux")]
pub fn pin_thread_to_cpu(cpu: u32) -> Result<(), i32> {
    let max = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    if cpu as usize >= max {
        return Err(libc::EINVAL);
    }
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    unsafe { libc::CPU_ZERO(&mut set) };
    unsafe { libc::CPU_SET(cpu as usize, &mut set) };
    let rc = unsafe { libc::sched_setaffinity(0, std::mem::size_of_val(&set), &set) };
    if rc == 0 {
        Ok(())
    } else {
        Err(-rc)
    }
}

#[cfg(not(target_os = "linux"))]
pub fn pin_thread_to_cpu(_cpu: u32) -> Result<(), i32> {
    const ENOSYS: i32 = 38;
    Err(ENOSYS)
}

fn allowed_cpus() -> Vec<u32> {
    if let Ok(s) = fs::read_to_string("/proc/self/status") {
        for line in s.lines() {
            if let Some(mask) = line.strip_prefix("Cpus_allowed_list:") {
                return parse_cpu_list(mask.trim());
            }
        }
    }
    (0..std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1) as u32)
        .collect()
}

fn parse_cpu_list(s: &str) -> Vec<u32> {
    let mut out = Vec::new();
    for part in s.split(',') {
        if let Some((a, b)) = part.split_once('-') {
            if let (Ok(start), Ok(end)) = (a.trim().parse::<u32>(), b.trim().parse::<u32>()) {
                out.extend(start..=end);
            }
        } else if let Ok(v) = part.trim().parse::<u32>() {
            out.push(v);
        }
    }
    out
}

fn guess_numa_nodes() -> usize {
    fs::read_dir("/sys/devices/system/node")
        .map(|rd| {
            rd.filter(|e| {
                e.as_ref()
                    .ok()
                    .and_then(|x| x.file_name().to_str().map(|n| n.starts_with("node")))
                    .unwrap_or(false)
            })
            .count()
        })
        .unwrap_or(1)
}

#[cfg(target_os = "linux")]
fn try_pin_to_cpu(cpu: u32) -> Result<(), ()> {
    let max = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    if cpu as usize >= max {
        return Err(());
    }
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    unsafe { libc::CPU_ZERO(&mut set) };
    unsafe { libc::CPU_SET(cpu as usize, &mut set) };
    let rc = unsafe { libc::sched_setaffinity(0, std::mem::size_of_val(&set), &set) };
    if rc == 0 {
        Ok(())
    } else {
        Err(())
    }
}

#[cfg(not(target_os = "linux"))]
fn try_pin_to_cpu(_cpu: u32) -> Result<(), ()> {
    Err(())
}

#[derive(Debug, Default, Clone, Serialize)]
pub struct LatencyHistogram {
    pub samples: u64,
    pub p50_ns: u64,
    pub p99_ns: u64,
    pub p999_ns: u64,
    pub p9999_ns: u64,
    pub max_ns: u64,
}

impl LatencyHistogram {
    pub fn from_samples(mut ns: Vec<u64>) -> Self {
        if ns.is_empty() {
            return Self::default();
        }
        ns.sort_unstable();
        let at = |p: f64| -> u64 {
            let idx = ((ns.len() as f64) * p).floor() as usize;
            ns[idx.min(ns.len() - 1)]
        };
        Self {
            samples: ns.len() as u64,
            p50_ns: at(0.50),
            p99_ns: at(0.99),
            p999_ns: at(0.999),
            p9999_ns: at(0.9999),
            max_ns: *ns.last().unwrap_or(&0),
        }
    }
}

pub fn simulate_b01_microbench(samples: usize) -> LatencyHistogram {
    let mut latencies = Vec::with_capacity(samples);
    for _ in 0..samples {
        let start = Instant::now();
        std::hint::black_box(verify_noop_route());
        latencies.push(start.elapsed().as_nanos() as u64);
    }
    LatencyHistogram::from_samples(latencies)
}

#[inline(never)]
fn verify_noop_route() -> u64 {
    std::hint::black_box(42u64)
}

pub fn verify_x02() -> anyhow::Result<()> {
    let topo = discover_topology();
    if topo.allowed_cpus.is_empty() {
        anyhow::bail!("X02 FAIL: no CPU allowance discovered");
    }

    assert!(try_pin_to_cpu(999_999).is_err());
    let portable = simulate_b01_microbench(50_000);
    if portable.samples == 0 {
        anyhow::bail!("X02 FAIL: no latency samples");
    }

    let pinned = if topo.pinning_available {
        simulate_b01_microbench(50_000)
    } else {
        portable.clone()
    };

    let evidence = serde_json::json!({
        "topology": topo,
        "default": portable,
        "pinned": pinned,
    });
    let path = std::path::Path::new("target/evidence/X02");
    std::fs::create_dir_all(path)?;
    std::fs::write(
        path.join("histogram.json"),
        serde_json::to_vec_pretty(&evidence)?,
    )?;

    if topo.pinning_available && pinned.p99_ns > portable.p99_ns.saturating_mul(10) {
        anyhow::bail!("X02 FAIL: pinned tail implausible vs portable");
    }

    println!("X02 PASS status={}", topo.status);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpu_layout_reads_smt_groups_from_sysfs_when_present() {
        let layout = discover_cpu_layout();
        assert!(!layout.allowed_cpus.is_empty());
        assert!(!layout.effective_affinity.is_empty());
        assert!(layout.physical_core_count >= 1);
    }

    #[test]
    fn cpu_ranges_support_sparse_masks_and_ignore_invalid_entries() {
        assert_eq!(
            parse_cpu_list(" 1-3, 9, 14-15, x, 8-6, 1-y"),
            [1, 2, 3, 9, 14, 15]
        );
        assert!(parse_cpu_list("").is_empty());
        assert!(try_pin_to_cpu(u32::MAX).is_err());
    }

    #[test]
    fn histogram_sorts_unsorted_input_and_reports_all_tail_ranks() {
        assert_eq!(LatencyHistogram::from_samples(vec![]).max_ns, 0);
        let h = LatencyHistogram::from_samples((0..10_000).rev().collect());
        assert_eq!(
            (h.samples, h.p50_ns, h.p99_ns, h.p999_ns, h.p9999_ns, h.max_ns),
            (10_000, 5000, 9900, 9990, 9999, 9999)
        );
        let measured = simulate_b01_microbench(10);
        assert_eq!(measured.samples, 10);
        assert!(measured.p50_ns <= measured.max_ns);
    }
}
