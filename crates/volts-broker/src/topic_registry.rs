//! Per-topic engine routing for JSON WebSocket publish/subscribe.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use tokio::sync::{Mutex, RwLock};

use crate::durable_lane::DurableLane;
use crate::engine::{Engine, SharedEngine};
use crate::metrics::Counters;

#[derive(Clone)]
pub struct TopicRegistry {
    default_topic: String,
    generation: String,
    topic_id_prefix: String,
    counters: Arc<Counters>,
    volatile_retention_entries: usize,
    delivery_queue_capacity: usize,
    data_dir: Option<PathBuf>,
    default_engine: SharedEngine,
    extra: Arc<Mutex<HashMap<String, SharedEngine>>>,
}

impl TopicRegistry {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        default_topic: String,
        topic_id_prefix: String,
        generation: String,
        counters: Arc<Counters>,
        volatile_retention_entries: usize,
        delivery_queue_capacity: usize,
        data_dir: Option<PathBuf>,
        default_engine: SharedEngine,
    ) -> Self {
        Self {
            default_topic,
            generation,
            topic_id_prefix,
            counters,
            volatile_retention_entries,
            delivery_queue_capacity,
            data_dir,
            default_engine,
            extra: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn default_topic(&self) -> &str {
        &self.default_topic
    }

    pub fn default_engine(&self) -> SharedEngine {
        self.default_engine.clone()
    }

    pub async fn list_topics(&self) -> Vec<String> {
        let mut names = vec![self.default_topic.clone()];
        let guard = self.extra.lock().await;
        names.extend(guard.keys().cloned());
        names.sort();
        names.dedup();
        names
    }

    pub async fn all_engines(&self) -> Vec<SharedEngine> {
        let mut engines = vec![self.default_engine.clone()];
        let guard = self.extra.lock().await;
        engines.extend(guard.values().cloned());
        engines
    }

    pub async fn engine_for(&self, topic: Option<&str>) -> SharedEngine {
        let name = topic
            .filter(|t| !t.is_empty())
            .unwrap_or(self.default_topic.as_str());
        if name == self.default_topic {
            return self.default_engine.clone();
        }
        let mut guard = self.extra.lock().await;
        if let Some(e) = guard.get(name) {
            return e.clone();
        }
        let mut engine = Engine::new(
            self.generation.clone(),
            name.to_string(),
            format!("{}-{}", self.topic_id_prefix, name),
            self.counters.clone(),
            self.volatile_retention_entries,
            self.delivery_queue_capacity,
        );
        if let Some(ref data_dir) = self.data_dir {
            let topic_dir = data_dir.join("topics").join(name);
            if let Ok(lane) = DurableLane::open(&topic_dir, &self.generation) {
                engine.attach_durable(lane);
            }
        }
        let shared = Arc::new(RwLock::new(engine));
        guard.insert(name.to_string(), shared.clone());
        shared
    }
}
