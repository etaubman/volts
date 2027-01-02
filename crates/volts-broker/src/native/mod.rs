//! Operator-bound topics use the same Engine lock and commit lane for every
//! encoding. Only the native owner can install an image or assign a position.
mod owner;
mod plan;
mod stream;

pub(crate) use owner::{Owner, Write};
pub(crate) use plan::{Key, Plan};
pub(crate) use stream::{Display, Item, Reader, Start};

use crate::{BrokerConfig, Counters, Engine, SharedEngine};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use volts_codec::{Codec, Layout, Registry};
use volts_protocol::native::{PROTOBUF_SUBPROTOCOL, SBE_SUBPROTOCOL};
use volts_storage::native::NativeRoot;

pub(crate) fn compile(config: &BrokerConfig) -> Result<Registry, String> {
    let invalid = config.enable_protobuf
        || config.native_read_only
        || config.native_data_dir.is_some()
        || config.native_mixed
        || config.create_native_root
        || config.native_no_bind;
    if config.codec_registry == config.codec_layouts.is_empty()
        || (!config.codec_registry && invalid)
    {
        return Err("codec_registry requires an explicit opt-in and matching layouts".into());
    }
    if config.codec_registry
        && (config.codec_layouts.len() > 128
            || config.demo.is_some()
            || config.cluster.is_some()
            || config.replication.is_some()
            || config.replication_sync_ack.is_some()
            || config.transactions
            || !config.work_queues.is_empty()
            || config.data_dir.is_some()
            || (config.create_native_root
                && (config.native_read_only || config.native_data_dir.is_none()))
            || (config.native_no_bind && !config.native_read_only)
            || (config.native_read_only && config.native_data_dir.is_none())
            || (config.native_data_dir.is_some()
                && config.codec_layouts.len() != config.topic_manifests.len()))
    {
        return Err("native layouts require standalone memory or a dedicated native data root with all manifests bound".into());
    }
    let mut layouts = Vec::new();
    for raw in &config.codec_layouts {
        let name = Layout::sidecar_topic(raw).map_err(|e| e.to_string())?;
        let manifest = config
            .topic_manifests
            .iter()
            .find(|m| m.manifest().topic == name)
            .ok_or_else(|| format!("missing manifest for {name}"))?;
        if crate::defaults::is_deprecated_topic_alias(&name, &config.topic_name)
            || config.live_view_topics.contains(&name)
            || name == config.join_right_topic
            || volts_agent::is_live_ai_topic(&name)
            || name.starts_with("agent.")
            || ["agentId", "agent_id"]
                .iter()
                .any(|k| manifest.manifest().fields.contains_key(*k))
        {
            return Err(format!("ineligible native topic {name}"));
        }
        let layout = Layout::compile(manifest.clone(), raw).map_err(|e| format!("{name}: {e}"))?;
        // Printable ASCII can at most double in a compact JSON string.
        // Budget every declared label and value before promising JSON egress.
        let projected_bytes =
            manifest
                .manifest()
                .fields
                .iter()
                .fold(2usize, |total, (name, field)| {
                    let max_label = field
                        .values
                        .iter()
                        .flatten()
                        .map(String::len)
                        .max()
                        .unwrap_or(0);
                    let width = field.max_length.unwrap_or_default().max(max_label).max(32);
                    total
                        .saturating_add(8 + 2 * name.len())
                        .saturating_add(width.saturating_mul(2))
                });
        if projected_bytes > volts_protocol::DEFAULT_LIMITS.max_payload_bytes {
            return Err(format!(
                "native projection exceeds payload limit for {name}"
            ));
        }
        if layout.canonical() == Codec::Protobuf && !config.enable_protobuf {
            return Err(format!("missing Protobuf reader for {name}"));
        }
        for rule in config
            .read_fields
            .iter()
            .filter(|r| r.topic.eq_ignore_ascii_case(&name))
        {
            if !rule.fields.contains(&manifest.manifest().key)
                || rule.fields.iter().any(|f| layout.field(f).is_none())
            {
                return Err(format!(
                    "native projection for {name} must include key and use declared fields"
                ));
            }
            if let Some(predicate) = &rule.predicate {
                Plan::bind(&layout, Some(predicate), None)
                    .map_err(|_| format!("unsupported native row policy for {name}"))?;
            }
        }
        plan::indexes(&layout, config)?;
        layouts.push(Arc::new(layout));
    }
    let registry = Registry::new(layouts).map_err(|e| e.to_string())?;
    if config.enable_protobuf && !registry.iter().any(|l| l.supports(Codec::Protobuf)) {
        return Err("no Protobuf layout installed".into());
    }
    Ok(registry)
}

#[derive(Default)]
pub(crate) struct Catalog {
    pub topics: BTreeMap<String, Topic>,
    pub journaled: bool,
    pub mixed: bool,
    no_bind: bool,
    protobuf: bool,
    pub events: Events,
}

#[derive(Clone)]
pub(crate) struct Topic {
    pub layout: Arc<Layout>,
    pub engine: SharedEngine,
    // Admission follows the prepared write through the lane, independently
    // of the request task. Shutdown obtains the exclusive side before its cut.
    pub admissions: Arc<tokio::sync::RwLock<()>>,
    pub stats: Arc<Stats>,
    pub read_only: bool,
    pub durable: bool,
    pub pin_limit: usize,
    cache: Arc<parking_lot::Mutex<Cache>>,
}

/// Keep denied and malformed attempts independent of any topic name.
/// An untrusted handle must never create a metric or disclose a layout.
#[derive(Default)]
pub(crate) struct Events {
    pub binds: AtomicU64,
    pub denied: AtomicU64,
    pub mismatch: AtomicU64,
    pub other_bind_errors: AtomicU64,
    pub invalidations: AtomicU64,
    pub malformed: AtomicU64,
    pub invalid_body: AtomicU64,
}

impl Catalog {
    pub fn diagnostics(&self) -> Value {
        let e = &self.events;
        json!({"layouts":self.topics.len(),"allowBinds":!self.no_bind,"protobuf":self.protobuf,
            "mixed":self.mixed,"journaled":self.journaled,"binds":e.binds.load(Relaxed),
            "bindDenied":e.denied.load(Relaxed),"bindMismatch":e.mismatch.load(Relaxed),
            "otherBindErrors":e.other_bind_errors.load(Relaxed),
            "invalidatedHandles":e.invalidations.load(Relaxed),
            "invalidBinaryFrames":e.malformed.load(Relaxed),"invalidBinaryRecords":e.invalid_body.load(Relaxed)})
    }

    pub fn open(
        registry: Registry,
        config: &BrokerConfig,
        default: &SharedEngine,
        counters: &Arc<Counters>,
    ) -> Result<Self, String> {
        let mut catalog = Self {
            protobuf: config.enable_protobuf,
            journaled: config.native_data_dir.is_some(),
            mixed: config.native_mixed,
            no_bind: config.native_no_bind,
            ..Self::default()
        };
        let mut identities = BTreeMap::new();
        for layout in registry.iter() {
            let key = layout
                .binding(layout.canonical())
                .map_err(|e| e.to_string())?;
            identities.insert(
                layout.topic().to_owned(),
                serde_json::to_string(&key).map_err(|e| e.to_string())?,
            );
        }
        let root = config
            .native_data_dir
            .as_ref()
            .map(|dir| {
                if config.create_native_root {
                    NativeRoot::create(dir, &identities)
                } else {
                    NativeRoot::open_existing(dir, &identities, config.native_read_only)
                }
            })
            .transpose()
            .map_err(|e| format!("native root: {e}"))?;
        for layout in registry.iter() {
            let name = layout.topic();
            let engine = if name == config.topic_name {
                default.clone()
            } else {
                Arc::new(tokio::sync::RwLock::new(Engine::new(
                    format!("g{}", layout.generation()),
                    name.into(),
                    format!("{}-{name}", config.topic_id),
                    counters.clone(),
                    0,
                    config.delivery_queue_capacity,
                    config.memory.subscriber_quote_ring_capacity,
                )))
            };
            let journal = root
                .as_ref()
                .map(|root| root.journal(name))
                .transpose()
                .map_err(|e| e.to_string())?;
            let topic = Topic {
                layout: layout.clone(),
                engine,
                admissions: Arc::default(),
                stats: Arc::default(),
                cache: Arc::default(),
                read_only: config.native_read_only,
                durable: journal.is_some(),
                pin_limit: match config.memory.snapshot_catchup_bytes {
                    0 => 32 << 20,
                    n => n,
                },
            };
            let owner = Owner::open(layout.clone(), journal, config)?;
            topic
                .engine
                .try_write()
                .expect("owner not published")
                .native = Some(Box::new(owner));
            catalog.topics.insert(name.to_owned(), topic);
        }
        Ok(catalog)
    }

    // One in-flight task per catalog. Neither fsync nor checkpoint I/O
    // runs on a Tokio worker. Weak references do not keep a retired root open.
    pub fn start_flusher(
        &self,
        config: &BrokerConfig,
        mut stop: tokio::sync::watch::Receiver<bool>,
    ) {
        use std::time::{Duration, Instant};
        let engines: Vec<_> = self
            .topics
            .values()
            .map(|t| Arc::downgrade(&t.engine))
            .collect();
        let interval = Duration::from_millis(config.memory.wal_flush_interval_ms.max(1));
        let period = Duration::from_secs(config.checkpoint_policy.interval_secs);
        tokio::spawn(async move {
            let mut last = Instant::now();
            loop {
                tokio::select! {
                    _ = stop.wait_for(|s| *s) => return,
                    _ = tokio::time::sleep(interval) => {}
                }
                let due = !period.is_zero() && last.elapsed() >= period;
                if due {
                    last = Instant::now();
                }
                for engine in engines.iter().filter_map(|e| e.upgrade()) {
                    if !due
                        && !engine
                            .read()
                            .await
                            .native
                            .as_ref()
                            .is_some_and(|o| o.needs_sync())
                    {
                        continue;
                    }
                    let result = tokio::task::spawn_blocking(move || {
                        let mut guard = engine.blocking_write();
                        let owner = guard.native.as_mut().expect("registered topic");
                        if due {
                            owner.checkpoint()
                        } else if owner.needs_sync() {
                            owner.sync()
                        } else {
                            Ok(())
                        }
                    })
                    .await;
                    match result {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => {
                            tracing::error!(%error, "native journal maintenance failed")
                        }
                        Err(error) => tracing::error!(%error, "native journal worker failed"),
                    }
                }
            }
        });
    }

    pub fn protocol(&self, offered: &str) -> Option<&'static str> {
        if self.no_bind {
            return None;
        }
        let (codec, protocol) = match offered {
            volts_protocol::sbe_fixed::SUBPROTOCOL => {
                (Codec::Sbe, volts_protocol::sbe_fixed::SUBPROTOCOL)
            }
            SBE_SUBPROTOCOL => (Codec::Sbe, SBE_SUBPROTOCOL),
            PROTOBUF_SUBPROTOCOL if self.protobuf => (Codec::Protobuf, PROTOBUF_SUBPROTOCOL),
            _ => return None,
        };
        self.topics
            .values()
            .any(|t| t.layout.supports(codec))
            .then_some(protocol)
    }
}

#[derive(Default)]
pub(crate) struct Stats {
    pub sbe: AtomicU64,
    pub protobuf: AtomicU64,
    pub json_input: AtomicU64,
    pub json_output: AtomicU64,
    pub sbe_output: AtomicU64,
    pub protobuf_output: AtomicU64,
    pub binary_ingress_conversions: AtomicU64,
    pub binary_egress_conversions: AtomicU64,
    pub receipts: AtomicU64,
    pub cache_hits: AtomicU64,
    pub snapshot: AtomicU64,
    pub live: AtomicU64,
    pub replay: AtomicU64,
    pub queries: AtomicU64,
    pub expired: AtomicU64,
    pub protected: AtomicU64,
    pub replaced: AtomicU64,
    pub held_bytes: AtomicU64,
    pub admin_refused: AtomicU64,
}

#[derive(Default)]
struct Cache {
    entries: VecDeque<Cached>,
    bytes: usize,
}
struct Cached {
    offset: u64,
    revision: u64,
    fields: Option<BTreeSet<String>>,
    body: Arc<str>,
    cost: usize,
}

impl Topic {
    pub async fn diagnostics(&self) -> Value {
        let guard = self.engine.read().await;
        let o = guard.native.as_ref().unwrap();
        let s = &self.stats;
        json!({"topic": self.layout.topic(), "generation": self.layout.generation(),
            "fingerprint":self.layout.fingerprint(), "codec":self.layout.canonical(),
            "readOnly":self.read_only,"committedOffset":o.head,"sowRows":o.rows.len(),
            "journal":o.progress(),"sbeInputs":s.sbe.load(Relaxed),"protobufInputs":s.protobuf.load(Relaxed),
            "jsonInputs":s.json_input.load(Relaxed),"jsonConversions":s.json_output.load(Relaxed),
            "sbeOutputs":s.sbe_output.load(Relaxed),"protobufOutputs":s.protobuf_output.load(Relaxed),
            "binaryIngressConversions":s.binary_ingress_conversions.load(Relaxed),
            "binaryEgressConversions":s.binary_egress_conversions.load(Relaxed),
            "receiptControls":s.receipts.load(Relaxed),
            "projectionHits":s.cache_hits.load(Relaxed),"cacheBytes":self.cache.lock().bytes,
            "snapshotRows":s.snapshot.load(Relaxed),"replayRows":s.replay.load(Relaxed),"liveRows":s.live.load(Relaxed),
            "queries":s.queries.load(Relaxed),"slowReaders":s.expired.load(Relaxed),
            "protected":s.protected.load(Relaxed),"replaced":s.replaced.load(Relaxed),
            "heldBytes":s.held_bytes.load(Relaxed),"adminRefused":s.admin_refused.load(Relaxed)})
    }

    /// A cached projection contains neither transport metadata nor a policy
    /// decision. The caller checks row visibility and grants before lookup.
    pub fn projected(
        &self,
        row: &volts_storage::native::NativeRecord,
        fields: Option<&BTreeSet<String>>,
        revision: u64,
    ) -> Arc<str> {
        let mut cache = self.cache.lock();
        if let Some(hit) = cache.entries.iter().find(|e| {
            e.offset == row.offset && e.revision == revision && e.fields.as_ref() == fields
        }) {
            self.stats.cache_hits.fetch_add(1, Relaxed);
            return hit.body.clone();
        }
        let view = self
            .layout
            .decode(self.layout.canonical(), row.body.as_deref().unwrap())
            .expect("validated image");
        let doc = match fields {
            Some(selection) => view.to_json_selected(selection),
            None => view.to_json(),
        };
        let body: Arc<str> = doc.to_string().into();
        self.stats.json_output.fetch_add(1, Relaxed);
        let cost =
            body.len() + fields.map_or(0, |f| f.iter().map(|s| s.len() + 64).sum::<usize>()) + 128;
        const LIMIT: usize = 1 << 20;
        if cost <= LIMIT {
            while cache.bytes + cost > LIMIT || cache.entries.len() >= 256 {
                cache.bytes -= cache.entries.pop_front().unwrap().cost;
            }
            cache.bytes += cost;
            cache.entries.push_back(Cached {
                offset: row.offset,
                revision,
                fields: fields.cloned(),
                body: body.clone(),
                cost,
            });
        }
        body
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod admission_tests;
