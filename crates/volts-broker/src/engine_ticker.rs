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
}

/// Start the single broker-wide deadline ticker.
pub fn spawn(topics: Arc<TopicRegistry>) {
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

            for engine in topics.all_engines().await {
                let id = Arc::as_ptr(&engine) as usize;
                let snapshot = {
                    let eng = engine.read().await;
                    (
                        eng.timer_schedule_generation(),
                        eng.scheduled_tick_at(now),
                        eng.needs_tick(),
                    )
                };
                let (gen, due, needs) = snapshot;
                let Some(due) = due else { continue };
                earliest = Some(earliest.map_or(due, |e: Instant| e.min(due)));
                if due > now {
                    continue;
                }
                let still_due = engine.read().await.timer_schedule_generation() == gen
                    && engine
                        .read()
                        .await
                        .scheduled_tick_at(now)
                        .is_some_and(|d| d <= now);
                if still_due && !ticking.contains_key(&id) && needs {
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
