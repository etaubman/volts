//! Dedicated pinned execution loop for hot-topic commit lanes (issue #167, O1–O5).

use std::future::Future;
use std::sync::atomic::AtomicUsize;
use std::thread;

#[cfg(not(test))]
use std::sync::atomic::Ordering;
#[cfg(not(test))]
use std::sync::OnceLock;

#[cfg(not(test))]
use volts_instrument::discover_topology;

use crate::runtime_tuning::{dedicated_topic_owner_enabled, topic_owner_pin_enabled};

#[cfg_attr(test, allow(dead_code))]
static NEXT_PIN_CPU: AtomicUsize = AtomicUsize::new(0);

/// Run `fut` on a private single-thread Tokio runtime in a new thread, or on the shared
/// runtime when the dedicated owner experiment is disabled.
pub(crate) fn spawn_topic_owner<F>(thread_name: String, fut: F)
where
    F: Future<Output = ()> + Send + 'static,
{
    if !dedicated_topic_owner_enabled() {
        tokio::spawn(fut);
        return;
    }
    thread::Builder::new()
        .name(truncate_thread_name(&thread_name))
        .spawn(move || {
            if topic_owner_pin_enabled() {
                pin_owner_thread();
            }
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("topic owner runtime");
            rt.block_on(fut);
        })
        .expect("spawn dedicated topic owner");
}

fn truncate_thread_name(name: &str) -> String {
    const MAX: usize = 15;
    if name.len() <= MAX {
        return name.to_string();
    }
    name.chars().take(MAX).collect()
}

fn pin_owner_thread() {
    let cpu = next_allowed_cpu();
    #[cfg(target_os = "linux")]
    {
        let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
        unsafe { libc::CPU_ZERO(&mut set) };
        unsafe { libc::CPU_SET(cpu, &mut set) };
        let _ = unsafe { libc::sched_setaffinity(0, std::mem::size_of_val(&set), &set) };
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = cpu;
    }
}

fn next_allowed_cpu() -> usize {
    #[cfg(not(test))]
    {
        static ALLOWED: OnceLock<Vec<u32>> = OnceLock::new();
        let cpus = ALLOWED.get_or_init(|| discover_topology().allowed_cpus);
        if cpus.is_empty() {
            return 0;
        }
        let n = cpus.len();
        let idx = NEXT_PIN_CPU.fetch_add(1, Ordering::Relaxed) % n;
        cpus[idx] as usize
    }
    #[cfg(test)]
    {
        0
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;
    use std::time::Duration;

    use serde_json::json;
    use tokio::sync::Barrier;

    use crate::config::BrokerConfig;
    use crate::engine::PreparedWrite;
    use crate::runtime_tuning::TUNING_ENV_LOCK;
    use crate::server::{AppState, BrokerRuntime, QueuedWrite};
    fn state() -> AppState {
        BrokerRuntime::new(BrokerConfig::default())
            .unwrap()
            .app_state(Arc::new(AtomicBool::new(true)), None)
    }

    fn queued(rid: &str) -> QueuedWrite {
        QueuedWrite {
            rid: rid.into(),
            write: PreparedWrite::publish(rid.into(), Some(json!({"n": 1})), false, None, None),
            receipt_floor: None,
            producer: None,
            bytes: 64,
            trace_token: None,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[allow(clippy::await_holding_lock)]
    async fn dedicated_and_tokio_owner_paths_match_offsets() {
        let _guard = TUNING_ENV_LOCK.lock().unwrap();
        const N: usize = 32;
        async fn run_load(dedicated: bool) -> u64 {
            if dedicated {
                std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
            } else {
                std::env::set_var("VOLTS_DEDICATED_TOPIC_OWNER", "0");
            }
            let state = state();
            let engine = state.topics.engine_for(Some("owner-parity")).await.unwrap();
            let lane = state.commit_lanes.lane(&Arc::from("owner-parity"));
            let barrier = Arc::new(Barrier::new(4));
            let tasks: Vec<_> = (0..4)
                .map(|p| {
                    let (engine, lane, barrier) = (engine.clone(), lane.clone(), barrier.clone());
                    tokio::spawn(async move {
                        barrier.wait().await;
                        for n in 0..N / 4 {
                            let rid = format!("p{p}-{n}");
                            lane.commit(&engine, vec![queued(&rid)]).await.unwrap();
                        }
                    })
                })
                .collect();
            for t in tasks {
                t.await.unwrap();
            }
            let off = engine.read().await.committed_offset();
            std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
            off
        }
        let legacy = run_load(false).await;
        let dedicated = run_load(true).await;
        assert_eq!(legacy, N as u64);
        assert_eq!(dedicated, N as u64);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[allow(clippy::await_holding_lock)]
    async fn cold_topic_still_commits_while_dedicated_owner_drains_burst() {
        let _guard = TUNING_ENV_LOCK.lock().unwrap();
        std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
        let state = state();
        let hot = state.topics.engine_for(Some("fair-hot-o")).await.unwrap();
        let hot_lane = state.commit_lanes.lane(&Arc::from("fair-hot-o"));
        let cold = state.topics.engine_for(Some("fair-cold-o")).await.unwrap();
        let cold_lane = state.commit_lanes.lane(&Arc::from("fair-cold-o"));
        let hold = hot.write().await;
        let flood: Vec<_> = (0..20)
            .map(|i| {
                let (engine, lane) = (hot.clone(), hot_lane.clone());
                let rid = format!("h{i}");
                tokio::spawn(async move { lane.commit(&engine, vec![queued(&rid)]).await })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(5)).await;
        let cold_done = {
            let (engine, lane) = (cold.clone(), cold_lane.clone());
            tokio::spawn(async move { lane.commit(&engine, vec![queued("c0")]).await })
        };
        let cold_reply = tokio::time::timeout(Duration::from_secs(5), cold_done)
            .await
            .expect("cold topic should commit while hot drains")
            .unwrap()
            .unwrap();
        assert_eq!(cold_reply.0[0].0, "c0");
        drop(hold);
        for t in flood {
            t.await.unwrap().unwrap();
        }
        assert_eq!(cold.read().await.committed_offset(), 1);
        assert_eq!(hot.read().await.committed_offset(), 20);
        std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
    }

    #[tokio::test]
    #[allow(clippy::await_holding_lock)]
    async fn dedicated_spawn_commits_under_default_flags() {
        let _guard = TUNING_ENV_LOCK.lock().unwrap();
        std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
        let state = state();
        let engine = state.topics.engine_for(Some("rt")).await.unwrap();
        let lane = state.commit_lanes.lane(&Arc::from("rt"));
        lane.commit(&engine, vec![queued("one")]).await.unwrap();
        assert_eq!(engine.read().await.committed_offset(), 1);
        std::env::remove_var("VOLTS_DEDICATED_TOPIC_OWNER");
    }
}
