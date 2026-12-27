//! Topology-aware topic-owner CPU placement and startup diagnostics (audit O1).

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};

use serde::Serialize;
use serde_json::{json, Value};
use volts_instrument::{discover_cpu_layout, pin_thread_to_cpu, CpuLayout, PhysicalCoreId};

use crate::runtime_tuning::{dedicated_topic_owner_enabled, topic_owner_pin_enabled};

static LAYOUT: OnceLock<CpuLayout> = OnceLock::new();
static RESERVED_TOPIC_CORES: std::sync::LazyLock<Mutex<HashSet<PhysicalCoreId>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashSet::new()));
static NEXT_FALLBACK: AtomicUsize = AtomicUsize::new(0);
static PIN_ATTEMPTS: AtomicU64 = AtomicU64::new(0);
static PIN_SUCCESSES: AtomicU64 = AtomicU64::new(0);
static PIN_FAILURES: AtomicU64 = AtomicU64::new(0);
static RECENT_PINS: std::sync::LazyLock<Mutex<VecDeque<PinOutcome>>> =
    std::sync::LazyLock::new(|| Mutex::new(VecDeque::new()));

const RECENT_PIN_CAP: usize = 32;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PinOutcome {
    pub thread: String,
    pub requested_cpu: u32,
    pub selection_mode: &'static str,
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub errno: Option<i32>,
    pub effective_cpus: Vec<u32>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadPlacementDiagnostics {
    pub dedicated_topic_owner: bool,
    pub topic_owner_pin_requested: bool,
    pub allowed_cpus: Vec<u32>,
    pub effective_process_affinity: Vec<u32>,
    pub smt_groups: Vec<Vec<u32>>,
    pub physical_cores: usize,
    pub reserved_topic_owner_cores: Vec<PhysicalCoreId>,
    pub pin_attempts: u64,
    pub pin_successes: u64,
    pub pin_failures: u64,
    pub recent_pins: Vec<PinOutcome>,
}

/// Load CPU layout once at broker boot (before topic owners spawn).
pub fn init_thread_placement() {
    let _ = LAYOUT.get_or_init(discover_cpu_layout);
}

fn layout() -> &'static CpuLayout {
    LAYOUT.get_or_init(discover_cpu_layout)
}

fn allowed_set(layout: &CpuLayout) -> HashSet<u32> {
    layout.effective_affinity.iter().copied().collect()
}

fn smt_siblings(layout: &CpuLayout, cpu: u32) -> HashSet<u32> {
    layout
        .smt_groups
        .iter()
        .find(|g| g.contains(&cpu))
        .cloned()
        .map(HashSet::from_iter)
        .unwrap_or_else(|| std::iter::once(cpu).collect())
}

/// Pick a CPU for a dedicated topic-owner thread, avoiding SMT siblings of prior owners when possible.
fn pick_topic_owner_cpu(
    layout: &CpuLayout,
    reserved: &HashSet<PhysicalCoreId>,
    fallback_idx: usize,
) -> (u32, &'static str) {
    let allowed = allowed_set(layout);
    if allowed.is_empty() {
        return (0, "fallback_empty_mask");
    }
    let mut blocked_cpus: HashSet<u32> = HashSet::new();
    for core in reserved {
        for info in &layout.logical_cpus {
            if info.physical.as_ref() == Some(core) {
                blocked_cpus.extend(smt_siblings(layout, info.cpu));
            }
        }
    }
    let mut candidate_cores: Vec<(PhysicalCoreId, Vec<u32>)> = Vec::new();
    let mut seen_cores = HashSet::new();
    for info in &layout.logical_cpus {
        let Some(physical) = &info.physical else {
            continue;
        };
        if !allowed.contains(&info.cpu) {
            continue;
        }
        if seen_cores.insert(physical.clone()) {
            let mut cpus: Vec<u32> = layout
                .logical_cpus
                .iter()
                .filter(|l| l.physical.as_ref() == Some(physical) && allowed.contains(&l.cpu))
                .map(|l| l.cpu)
                .collect();
            cpus.sort_unstable();
            candidate_cores.push((physical.clone(), cpus));
        }
    }
    candidate_cores.sort_by_key(|(_, cpus)| cpus[0]);
    for (physical, cpus) in &candidate_cores {
        if reserved.contains(physical) {
            continue;
        }
        if cpus.iter().any(|c| blocked_cpus.contains(c)) {
            continue;
        }
        return (cpus[0], "exclusive_physical_core");
    }
    if let Some((_, cpus)) = candidate_cores
        .into_iter()
        .find(|(physical, _)| !reserved.contains(physical))
    {
        return (cpus[0], "shared_allowed_core");
    }
    let allowed_vec: Vec<u32> = allowed.into_iter().collect();
    let cpu = allowed_vec[fallback_idx % allowed_vec.len()];
    (cpu, "affinity_round_robin")
}

pub(crate) fn select_topic_owner_cpu(thread_name: &str) -> (u32, &'static str) {
    let layout = layout();
    let reserved = RESERVED_TOPIC_CORES.lock().unwrap().clone();
    let idx = NEXT_FALLBACK.fetch_add(1, Ordering::Relaxed);
    let (cpu, mode) = pick_topic_owner_cpu(layout, &reserved, idx);
    if mode == "exclusive_physical_core" || mode == "shared_allowed_core" {
        if let Some(physical) = layout
            .logical_cpus
            .iter()
            .find(|l| l.cpu == cpu)
            .and_then(|l| l.physical.clone())
        {
            RESERVED_TOPIC_CORES.lock().unwrap().insert(physical);
        }
    }
    if mode == "affinity_round_robin" {
        tracing::warn!(
            thread = thread_name,
            cpu,
            "topic owner placement fell back to round-robin within affinity mask"
        );
    }
    (cpu, mode)
}

/// Apply opt-in topic-owner pinning for the calling thread.
pub(crate) fn pin_topic_owner_thread(thread_name: &str) {
    if !topic_owner_pin_enabled() {
        return;
    }
    let (cpu, mode) = select_topic_owner_cpu(thread_name);
    PIN_ATTEMPTS.fetch_add(1, Ordering::Relaxed);
    let effective_cpus = read_thread_affinity().unwrap_or_default();
    match pin_thread_to_cpu(cpu) {
        Ok(()) => {
            PIN_SUCCESSES.fetch_add(1, Ordering::Relaxed);
            let effective_cpus = read_thread_affinity().unwrap_or(effective_cpus);
            tracing::info!(
                target: "volts_broker::placement",
                thread = thread_name,
                cpu,
                mode,
                effective = ?effective_cpus,
                "topic owner thread pinned"
            );
            record_pin(PinOutcome {
                thread: thread_name.to_string(),
                requested_cpu: cpu,
                selection_mode: mode,
                ok: true,
                errno: None,
                effective_cpus,
            });
        }
        Err(errno) => {
            PIN_FAILURES.fetch_add(1, Ordering::Relaxed);
            record_pin(PinOutcome {
                thread: thread_name.to_string(),
                requested_cpu: cpu,
                selection_mode: mode,
                ok: false,
                errno: Some(errno),
                effective_cpus,
            });
            tracing::warn!(
                target: "volts_broker::placement",
                thread = thread_name,
                cpu,
                mode,
                errno,
                "sched_setaffinity failed for topic owner"
            );
        }
    }
}

fn record_pin(outcome: PinOutcome) {
    let mut recent = RECENT_PINS.lock().unwrap();
    recent.push_back(outcome);
    while recent.len() > RECENT_PIN_CAP {
        recent.pop_front();
    }
}

#[cfg(target_os = "linux")]
fn read_thread_affinity() -> Option<Vec<u32>> {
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
fn read_thread_affinity() -> Option<Vec<u32>> {
    None
}

pub fn placement_diagnostics() -> ThreadPlacementDiagnostics {
    let layout = layout();
    ThreadPlacementDiagnostics {
        dedicated_topic_owner: dedicated_topic_owner_enabled(),
        topic_owner_pin_requested: topic_owner_pin_enabled(),
        allowed_cpus: layout.allowed_cpus.clone(),
        effective_process_affinity: layout.effective_affinity.clone(),
        smt_groups: layout.smt_groups.clone(),
        physical_cores: layout.physical_core_count,
        reserved_topic_owner_cores: RESERVED_TOPIC_CORES
            .lock()
            .unwrap()
            .iter()
            .cloned()
            .collect(),
        pin_attempts: PIN_ATTEMPTS.load(Ordering::Relaxed),
        pin_successes: PIN_SUCCESSES.load(Ordering::Relaxed),
        pin_failures: PIN_FAILURES.load(Ordering::Relaxed),
        recent_pins: RECENT_PINS.lock().unwrap().iter().cloned().collect(),
    }
}

pub fn placement_diagnostics_json() -> Value {
    serde_json::to_value(placement_diagnostics()).unwrap_or_else(|_| json!({}))
}

#[cfg(test)]
pub(crate) fn reset_placement_state_for_tests() {
    RESERVED_TOPIC_CORES.lock().unwrap().clear();
    NEXT_FALLBACK.store(0, Ordering::Relaxed);
    PIN_ATTEMPTS.store(0, Ordering::Relaxed);
    PIN_SUCCESSES.store(0, Ordering::Relaxed);
    PIN_FAILURES.store(0, Ordering::Relaxed);
    RECENT_PINS.lock().unwrap().clear();
}

#[cfg(test)]
mod tests {
    use super::*;
    use volts_instrument::LogicalCpuInfo;

    fn sample_layout() -> CpuLayout {
        CpuLayout {
            allowed_cpus: vec![0, 1, 2, 3],
            effective_affinity: vec![0, 1, 2, 3],
            logical_cpus: vec![
                LogicalCpuInfo {
                    cpu: 0,
                    physical: Some(PhysicalCoreId {
                        package_id: 0,
                        core_id: 0,
                    }),
                },
                LogicalCpuInfo {
                    cpu: 1,
                    physical: Some(PhysicalCoreId {
                        package_id: 0,
                        core_id: 0,
                    }),
                },
                LogicalCpuInfo {
                    cpu: 2,
                    physical: Some(PhysicalCoreId {
                        package_id: 0,
                        core_id: 1,
                    }),
                },
                LogicalCpuInfo {
                    cpu: 3,
                    physical: Some(PhysicalCoreId {
                        package_id: 0,
                        core_id: 1,
                    }),
                },
            ],
            smt_groups: vec![vec![0, 1], vec![2, 3]],
            physical_core_count: 2,
        }
    }

    #[test]
    fn role_aware_selection_avoids_smt_sibling_of_reserved_core() {
        reset_placement_state_for_tests();
        let layout = sample_layout();
        let mut reserved = HashSet::new();
        let (first, mode0) = pick_topic_owner_cpu(&layout, &reserved, 0);
        assert_eq!(mode0, "exclusive_physical_core");
        if let Some(p) = layout
            .logical_cpus
            .iter()
            .find(|l| l.cpu == first)
            .and_then(|l| l.physical.clone())
        {
            reserved.insert(p);
        }
        let (second, mode1) = pick_topic_owner_cpu(&layout, &reserved, 1);
        assert_eq!(mode1, "exclusive_physical_core");
        assert_ne!(first, second);
        assert!(smt_siblings(&layout, first).is_disjoint(&smt_siblings(&layout, second)));
    }

    #[test]
    fn small_mask_falls_back_to_round_robin_without_panic() {
        reset_placement_state_for_tests();
        let narrow = CpuLayout {
            allowed_cpus: vec![0],
            effective_affinity: vec![0],
            logical_cpus: vec![LogicalCpuInfo {
                cpu: 0,
                physical: Some(PhysicalCoreId {
                    package_id: 0,
                    core_id: 0,
                }),
            }],
            smt_groups: vec![vec![0]],
            physical_core_count: 1,
        };
        let reserved = HashSet::from([PhysicalCoreId {
            package_id: 0,
            core_id: 0,
        }]);
        let (cpu, mode) = pick_topic_owner_cpu(&narrow, &reserved, 0);
        assert_eq!(cpu, 0);
        assert_eq!(mode, "affinity_round_robin");
    }
}
