//! Deadline-driven timed engine work (R09): wake at the next topic deadline instead of
//! polling every idle topic on a fixed interval.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::engine::SharedEngine;
use crate::topic_registry::TopicRegistry;

const VERIFY_SWEEP: Duration = Duration::from_millis(500);
const MAX_ARMED_SLEEP: Duration = Duration::from_millis(50);

/// Next wake instant: earliest engine deadline, capped, with a verification sweep.
pub(crate) fn next_wake_at(
    now: Instant,
    earliest_due: Option<Instant>,
    last_sweep: Instant,
) -> Instant {
    let verify_at = last_sweep + VERIFY_SWEEP;
    let mut next = verify_at;
    if let Some(due) = earliest_due {
        next = next.min(due);
    }
    if next > now + MAX_ARMED_SLEEP {
        next = now + MAX_ARMED_SLEEP;
    }
    next.max(now)
}

async fn tick_engine(engine: SharedEngine) {
    if !engine.read().await.needs_tick() {
        return;
    }
    while engine.write().await.tick(Instant::now()) {
        tokio::task::yield_now().await;
    }
    let pending = {
        let mut eng = engine.write().await;
        eng.take_pending_wal_installs()
    };
    for handle in pending {
        if let Err(e) = crate::engine::Engine::finish_wal_install(handle).await {
            tracing::error!(error = %e, "deferred wal install after tick failed");
        }
    }
}

/// Start the single broker-wide deadline ticker.
pub fn spawn(topics: Arc<TopicRegistry>) {
    let topics = Arc::downgrade(&topics);
    tokio::spawn(async move {
        let mut ticking: HashMap<usize, tokio::task::JoinHandle<()>> = HashMap::new();
        let mut last_sweep = Instant::now();
        let mut earliest: Option<Instant> = None;

        loop {
            let now = Instant::now();
            let wake_at = next_wake_at(now, earliest, last_sweep);
            tokio::time::sleep_until(tokio::time::Instant::from_std(wake_at)).await;
            let now = Instant::now();
            if now >= last_sweep + VERIFY_SWEEP {
                last_sweep = now;
            }

            ticking.retain(|_, task| !task.is_finished());
            earliest = None;

            let Some(topics) = topics.upgrade() else {
                return;
            };
            for engine in topics.all_engines().await {
                let id = Arc::as_ptr(&engine) as usize;
                let Ok(eng) = engine.try_read() else {
                    // A contended topic may still have timer work; rescan soon instead of
                    // waiting behind its write lock (session_protocol::a_busy_topic_…).
                    earliest = Some(earliest.map_or(now, |e: Instant| e.min(now)));
                    continue;
                };
                let (gen, due, needs) = (
                    eng.timer_schedule_generation(),
                    eng.scheduled_tick_at(now),
                    eng.needs_tick(),
                );
                drop(eng);
                if let Some(d) = due {
                    earliest = Some(earliest.map_or(d, |e: Instant| e.min(d)));
                }
                if !needs || ticking.contains_key(&id) {
                    continue;
                }
                let Ok(still) = engine.try_read() else {
                    earliest = Some(earliest.map_or(now, |e: Instant| e.min(now)));
                    continue;
                };
                if still.timer_schedule_generation() == gen && still.needs_tick() {
                    ticking.insert(id, tokio::spawn(tick_engine(engine.clone())));
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tokio::sync::RwLock;

    #[test]
    fn wake_is_capped_and_includes_verify_sweep() {
        let now = Instant::now();
        let far = now + Duration::from_secs(60);
        let last = now;
        let wake = next_wake_at(now, Some(far), last);
        assert_eq!(wake, now + MAX_ARMED_SLEEP);
        let wake = next_wake_at(now, None, last);
        assert_eq!(wake, now + MAX_ARMED_SLEEP);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn contended_read_does_not_block_other_topics() {
        let counters = Arc::new(crate::metrics::Counters::default());
        let default = Arc::new(RwLock::new(crate::engine::Engine::new(
            "g".into(),
            "default".into(),
            "t0".into(),
            counters.clone(),
            64,
            8,
            16,
        )));
        let topics = Arc::new(TopicRegistry::new(
            "default".into(),
            "t".into(),
            "g".into(),
            counters,
            64,
            8,
            16,
            64 * 1024,
            None,
            default.clone(),
        ));
        let other = topics
            .engine_for(Some("busy"))
            .await
            .expect("open secondary topic");
        let _held = default.write().await;
        let started = Instant::now();
        spawn(topics);
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "ticker should not block on the held default topic"
        );
        drop(_held);
        assert!(
            other.try_read().is_ok(),
            "secondary topic stayed independently readable"
        );
    }

    #[tokio::test]
    async fn idle_topic_without_deadline_does_not_tick() {
        let counters = Arc::new(crate::metrics::Counters::default());
        let shared = Arc::new(RwLock::new(crate::engine::Engine::new(
            "g".into(),
            "default".into(),
            "t0".into(),
            counters.clone(),
            64,
            8,
            16,
        )));
        let topics = Arc::new(TopicRegistry::new(
            "default".into(),
            "t".into(),
            "g".into(),
            counters,
            64,
            8,
            16,
            64 * 1024,
            None,
            shared.clone(),
        ));
        {
            let eng = shared.read().await;
            assert!(eng.scheduled_tick_at(Instant::now()).is_none());
            assert!(!eng.needs_tick());
        }
        let started = Instant::now();
        tick_engine(shared).await;
        assert!(started.elapsed() < Duration::from_millis(5));
        assert!(topics
            .default_engine()
            .read()
            .await
            .scheduled_tick_at(Instant::now())
            .is_none());
    }
}
