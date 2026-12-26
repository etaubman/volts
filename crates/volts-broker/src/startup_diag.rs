//! Bare-metal / NUMA startup diagnostics logged once at broker boot.

use serde::Serialize;
use tracing::info;
use volts_instrument::discover_topology;

use crate::runtime_tuning::dedicated_topic_owner_enabled;
use crate::wal_lane::{self, WalSyncMode};

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StartupDiagnostics {
    pub topology: volts_instrument::TopologySnapshot,
    pub numa_nodes: usize,
    pub rlimit_memlock_bytes: Option<u64>,
    pub hugepages_total: Option<u64>,
    pub hugepages_free: Option<u64>,
    /// Effective durable-lane WAL sync mode (not merely the env request).
    pub wal_sync_mode: &'static str,
    pub dedicated_wal_writer: bool,
    pub dedicated_topic_owner: bool,
}

fn read_sysfs_u64(path: &str) -> Option<u64> {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| s.trim().parse().ok())
}

fn numa_node_count() -> usize {
    std::fs::read_dir("/sys/devices/system/node")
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
        .max(1)
}

#[cfg(target_os = "linux")]
fn rlimit_memlock() -> Option<u64> {
    let mut lim: libc::rlimit = unsafe { std::mem::zeroed() };
    if unsafe { libc::getrlimit(libc::RLIMIT_MEMLOCK, &mut lim) } != 0 {
        return None;
    }
    if lim.rlim_cur == libc::RLIM_INFINITY {
        Some(u64::MAX)
    } else {
        Some(lim.rlim_cur)
    }
}

#[cfg(not(target_os = "linux"))]
fn rlimit_memlock() -> Option<u64> {
    None
}

fn effective_wal_diag(data_dir: bool) -> &'static str {
    wal_lane::effective_for_data_dir(data_dir)
        .unwrap_or(WalSyncMode::BackgroundDeferred)
        .as_diag_str()
}

pub fn collect_startup_diagnostics(has_data_dir: bool) -> StartupDiagnostics {
    let topo = discover_topology();
    StartupDiagnostics {
        numa_nodes: numa_node_count(),
        topology: topo,
        rlimit_memlock_bytes: rlimit_memlock(),
        hugepages_total: read_sysfs_u64("/proc/sys/vm/nr_hugepages"),
        hugepages_free: read_sysfs_u64("/sys/kernel/mm/hugepages/hugepages-2048kB/free_hugepages"),
        wal_sync_mode: effective_wal_diag(has_data_dir),
        dedicated_wal_writer: volts_wal::dedicated_wal_writer_enabled(),
        dedicated_topic_owner: dedicated_topic_owner_enabled(),
    }
}

pub fn log_startup_diagnostics(diag: &StartupDiagnostics) {
    let cpus = diag
        .topology
        .allowed_cpus
        .iter()
        .map(|c| c.to_string())
        .collect::<Vec<_>>()
        .join(",");
    info!(
        target: "volts_broker::startup",
        cpus_allowed = %cpus,
        physical_cores_guess = diag.topology.physical_cores_guess,
        numa_nodes = diag.numa_nodes,
        pinning = diag.topology.pinning_available,
        rlimit_memlock_bytes = ?diag.rlimit_memlock_bytes,
        hugepages_total = ?diag.hugepages_total,
        hugepages_free = ?diag.hugepages_free,
        wal_sync_mode = diag.wal_sync_mode,
        dedicated_wal_writer = diag.dedicated_wal_writer,
        dedicated_topic_owner = diag.dedicated_topic_owner,
        "volts-broker startup diagnostics"
    );
}
