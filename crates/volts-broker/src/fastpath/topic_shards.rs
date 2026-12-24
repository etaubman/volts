//! Sharded extra-topic map to reduce lock contention on concurrent subscribers (Wave 9).
//!
//! A shard mutex only ever guards map operations. Building a topic (which may recover a
//! durable lane from disk) runs outside it: the first caller starts one build, later callers
//! wait for its result, and the engine is listed only once the build succeeded.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::{watch, RwLock};
use volts_types::{ErrorCode, TopicKey, VoltsError};

use crate::engine::{Engine, SharedEngine};

pub const TOPIC_SHARD_COUNT: usize = 16;

type OpenResult = Result<SharedEngine, VoltsError>;

enum Entry {
    Ready(SharedEngine),
    /// One build in flight; `id` tells it apart from a later retry of the same topic.
    Opening {
        id: u64,
        done: watch::Receiver<Option<OpenResult>>,
    },
}

#[derive(Default)]
struct Shard {
    engines: HashMap<String, Entry>,
}

/// Topic engines are spread across fixed shards keyed by [`TopicKey::shard_index`].
#[derive(Default)]
pub struct ShardedTopicEngines {
    shards: [Mutex<Shard>; TOPIC_SHARD_COUNT],
    next_open: AtomicU64,
}

impl ShardedTopicEngines {
    pub fn new() -> Self {
        Self::default()
    }

    fn shard_for(&self, key: &TopicKey) -> &Mutex<Shard> {
        &self.shards[key.shard_index(TOPIC_SHARD_COUNT)]
    }

    pub fn get(&self, key: &TopicKey) -> Option<SharedEngine> {
        match self.shard_for(key).lock().engines.get(key.as_str()) {
            Some(Entry::Ready(e)) => Some(e.clone()),
            _ => None,
        }
    }

    pub fn insert(&self, key: TopicKey, engine: SharedEngine) {
        self.shard_for(&key)
            .lock()
            .engines
            .insert(key.as_str().to_string(), Entry::Ready(engine));
    }

    /// The engine for `key`, built inline under the shard lock on first use. Only for
    /// builds that cannot block or fail (volatile topics).
    pub fn get_or_insert_with<F>(&self, key: TopicKey, f: F) -> SharedEngine
    where
        F: FnOnce() -> SharedEngine,
    {
        let mut guard = self.shard_for(&key).lock();
        if let Some(Entry::Ready(e)) = guard.engines.get(key.as_str()) {
            return e.clone();
        }
        let engine = f();
        guard
            .engines
            .insert(key.as_str().to_string(), Entry::Ready(engine.clone()));
        engine
    }

    /// The engine for `key`, running the blocking `build` at most once at a time per topic
    /// and off the async workers. `publish` runs under the shard lock immediately before the
    /// engine becomes visible to [`Self::all_engines`]. A failed build is reported to every
    /// waiter and leaves nothing behind, so a later request tries again.
    pub async fn get_or_open<B, P>(
        self: &Arc<Self>,
        key: TopicKey,
        build: B,
        publish: P,
    ) -> OpenResult
    where
        B: FnOnce() -> Result<Engine, VoltsError> + Send + 'static,
        P: FnOnce(&mut Engine) + Send + 'static,
    {
        let mut done = {
            let mut guard = self.shard_for(&key).lock();
            match guard.engines.get(key.as_str()) {
                Some(Entry::Ready(e)) => return Ok(e.clone()),
                Some(Entry::Opening { done, .. }) => done.clone(),
                None => {
                    let id = self.next_open.fetch_add(1, Ordering::Relaxed);
                    let (tx, done) = watch::channel(None);
                    guard.engines.insert(
                        key.as_str().to_string(),
                        Entry::Opening {
                            id,
                            done: done.clone(),
                        },
                    );
                    let shards = self.clone();
                    // Detached: a caller that disconnects must not abandon the build that
                    // others wait on.
                    tokio::spawn(async move {
                        let built = tokio::task::spawn_blocking(build)
                            .await
                            .unwrap_or_else(|e| Err(open_failed(format!("topic open task: {e}"))));
                        let _ = tx.send(Some(shards.settle(&key, id, built, publish)));
                    });
                    done
                }
            }
        };
        let result = match done.wait_for(Option::is_some).await {
            Ok(settled) => settled.clone(),
            Err(_) => None,
        };
        result.unwrap_or_else(|| Err(open_failed("topic open was abandoned".into())))
    }

    /// Replace the `Opening` entry `id` with its outcome.
    fn settle(
        &self,
        key: &TopicKey,
        id: u64,
        built: Result<Engine, VoltsError>,
        publish: impl FnOnce(&mut Engine),
    ) -> OpenResult {
        let mut guard = self.shard_for(key).lock();
        let current = matches!(guard.engines.get(key.as_str()), Some(Entry::Opening { id: i, .. }) if *i == id);
        match built {
            Ok(mut engine) if current => {
                publish(&mut engine);
                let engine = Arc::new(RwLock::new(engine));
                guard
                    .engines
                    .insert(key.as_str().to_string(), Entry::Ready(engine.clone()));
                Ok(engine)
            }
            // `insert` put an engine in place meanwhile: that one is the topic.
            Ok(_) => match guard.engines.get(key.as_str()) {
                Some(Entry::Ready(e)) => Ok(e.clone()),
                _ => Err(open_failed("topic open was superseded".into())),
            },
            Err(e) => {
                if current {
                    guard.engines.remove(key.as_str());
                }
                Err(e)
            }
        }
    }

    pub fn list_topic_names(&self) -> Vec<String> {
        let mut out = Vec::new();
        for shard in &self.shards {
            out.extend(
                shard
                    .lock()
                    .engines
                    .iter()
                    .filter_map(|(name, e)| matches!(e, Entry::Ready(_)).then(|| name.clone())),
            );
        }
        out.sort();
        out
    }

    pub fn all_engines(&self) -> Vec<SharedEngine> {
        let mut out = Vec::new();
        for shard in &self.shards {
            out.extend(shard.lock().engines.values().filter_map(|e| match e {
                Entry::Ready(e) => Some(e.clone()),
                Entry::Opening { .. } => None,
            }));
        }
        out
    }
}

fn open_failed(message: String) -> VoltsError {
    VoltsError::coded(ErrorCode::Busy, message, true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::Counters;
    use std::sync::atomic::AtomicUsize;
    use std::sync::mpsc;
    use std::time::Duration;

    fn engine(name: &str) -> Engine {
        Engine::new(
            "g".into(),
            name.into(),
            name.into(),
            Arc::new(Counters::default()),
            16,
            16,
            16,
        )
    }

    /// Two topic names that land on the same shard.
    fn shard_mates() -> (TopicKey, TopicKey) {
        let a = TopicKey::new("cold");
        let shard = a.shard_index(TOPIC_SHARD_COUNT);
        let b = (0..)
            .map(|i| TopicKey::new(format!("hot{i}")))
            .find(|k| k.shard_index(TOPIC_SHARD_COUNT) == shard)
            .unwrap();
        (a, b)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_slow_open_blocks_neither_its_shard_nor_directory_sweeps_and_builds_once() {
        let shards = Arc::new(ShardedTopicEngines::new());
        let (cold, hot) = shard_mates();
        shards.insert(hot.clone(), Arc::new(RwLock::new(engine(hot.as_str()))));
        let (release, gate) = mpsc::channel::<()>();
        let (entered, building) = tokio::sync::oneshot::channel();
        let builds = Arc::new(AtomicUsize::new(0));

        let first = {
            let (shards, cold, builds) = (shards.clone(), cold.clone(), builds.clone());
            tokio::spawn(async move {
                shards
                    .get_or_open(
                        cold,
                        move || {
                            builds.fetch_add(1, Ordering::SeqCst);
                            let _ = entered.send(());
                            let _ = gate.recv();
                            Ok(engine("cold"))
                        },
                        |_| {},
                    )
                    .await
            })
        };
        building.await.unwrap();

        // The build is parked. Everything else on the shard proceeds.
        assert!(shards.get(&hot).is_some());
        assert!(shards.get(&cold).is_none(), "not visible until built");
        assert_eq!(shards.list_topic_names(), vec![hot.as_str().to_string()]);
        assert_eq!(shards.all_engines().len(), 1);

        let second = {
            let (shards, cold, builds) = (shards.clone(), cold.clone(), builds.clone());
            tokio::spawn(async move {
                shards
                    .get_or_open(
                        cold,
                        move || {
                            builds.fetch_add(1, Ordering::SeqCst);
                            Ok(engine("cold"))
                        },
                        |_| {},
                    )
                    .await
            })
        };
        // The caller that started the build going away does not cancel it.
        first.abort();
        release.send(()).unwrap();
        let opened = tokio::time::timeout(Duration::from_secs(5), second)
            .await
            .expect("waiter finishes once the build does")
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&opened, &shards.get(&cold).unwrap()));
        assert_eq!(builds.load(Ordering::SeqCst), 1, "one build per topic");
    }

    #[tokio::test]
    async fn a_failed_open_reaches_the_caller_caches_nothing_and_can_be_retried() {
        let shards = Arc::new(ShardedTopicEngines::new());
        let key = TopicKey::new("orders-2");
        let err = shards
            .get_or_open(
                key.clone(),
                || {
                    Err(VoltsError::coded(
                        ErrorCode::CorruptLog,
                        "bad segment",
                        false,
                    ))
                },
                |_| {},
            )
            .await
            .err()
            .expect("open fails");
        assert_eq!(err.code(), ErrorCode::CorruptLog);
        assert!(!err.retryable());
        assert!(shards.get(&key).is_none() && shards.all_engines().is_empty());

        // A panicking build is a retryable failure, not a poisoned topic.
        let err = shards
            .get_or_open(key.clone(), || panic!("recovery bug"), |_| {})
            .await
            .err()
            .expect("open fails");
        assert!(err.retryable());

        assert!(shards
            .get_or_open(
                key.clone(),
                || Ok(engine("orders-2")),
                |e| e.set_follower(true)
            )
            .await
            .unwrap()
            .read()
            .await
            .is_follower());
    }
}
