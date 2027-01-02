//! Retained-log views. No additional indexing or listeners on the publish path.
use super::*;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU32, AtomicUsize};
use std::sync::Arc;
use tokio::sync::mpsc;
use volts_model::RetainedEntry;

pub(super) const LIVE: &str = "dx_live_query_v1";
pub(super) const VIEW: &str = "dx_viewport_v1";
pub(super) const FEED: &str = "dx_changefeed_v1";
pub(super) const AGG: &str = "dx_aggregate_v1";
pub(super) const JOIN: &str = "dx_join_v1";
pub(super) const WINDOW: &str = "dx_window_v1";
pub(super) const MOVES: &str = "dx_rank_updates_v1";
pub(super) const RESET: &str = "dx_query_reset_v1";
pub(super) const MAX_CHANGES: usize = 256;
pub(super) const CAPS: [&str; 8] = [LIVE, VIEW, FEED, AGG, JOIN, WINDOW, MOVES, RESET];
pub(super) const CAP: usize = 4096;
pub(super) const JOIN_ROWS: usize = 10_000;
pub(super) const BYTES: usize = 4 * 1024 * 1024;
pub(super) const GAP: Fault = "HISTORY_UNAVAILABLE";
const CONFLICT: Fault = "REVISION_CONFLICT";
const DONE: Fault = "CLOSED";

#[derive(Default)]
pub(in crate::server) struct Streams {
    pub(super) enabled: HashSet<&'static str>,
    pub(in crate::server) handles: HashMap<String, Handle>,
    epochs: Arc<AtomicU32>,
    output: Option<(mpsc::Sender<Batch>, mpsc::Receiver<Batch>)>,
    protected: Option<(mpsc::Sender<Batch>, mpsc::Receiver<Batch>)>,
    market: Option<(mpsc::Sender<Batch>, mpsc::Receiver<Batch>)>,
    queued_bytes: Arc<AtomicUsize>,
    split_output: bool,
}
pub(in crate::server) struct Handle {
    opening: Option<String>,
    epoch: u32,
    topic: String,
    right: Option<String>,
    policy: u64,
    tx: mpsc::Sender<Value>,
    task: tokio::task::AbortHandle,
}
impl Drop for Handle {
    fn drop(&mut self) {
        self.task.abort()
    }
}
pub(in crate::server) struct Batch {
    sid: String,
    epoch: u32,
    frames: Vec<Value>,
    closed: bool,
    bytes: usize,
    sequenced: bool,
}
fn allocate_epoch(epochs: &AtomicU32) -> Result<u32, Fault> {
    epochs
        .fetch_update(Relaxed, Relaxed, |current| current.checked_add(1))
        .map(|v| v + 1)
        .map_err(|_| BUDGET)
}

impl Streams {
    fn ensure_output(&mut self, split: bool) {
        self.split_output = split;
        if split {
            if self.protected.is_none() {
                self.protected = Some(mpsc::channel(4));
            }
            if self.market.is_none() {
                self.market = Some(mpsc::channel(4));
            }
        } else if self.output.is_none() {
            self.output = Some(mpsc::channel(4));
        }
    }

    fn sink_for(&self, feed: bool) -> mpsc::Sender<Batch> {
        if self.split_output {
            if feed {
                self.protected.as_ref().expect("protected queue").0.clone()
            } else {
                self.market.as_ref().expect("market queue").0.clone()
            }
        } else {
            self.output.as_ref().expect("output queue").0.clone()
        }
    }

    pub(in crate::server) async fn receive(&mut self) -> Option<Batch> {
        if self.split_output {
            if let Some((_, rx)) = self.protected.as_mut() {
                if let Ok(batch) = rx.try_recv() {
                    self.release_bytes(batch.bytes);
                    return Some(batch);
                }
            }
            let batch = match (self.protected.as_mut(), self.market.as_mut()) {
                (Some((_, protected)), Some((_, market))) => {
                    tokio::select! {
                        biased;
                        batch = protected.recv() => batch,
                        batch = market.recv() => batch,
                    }
                }
                (Some((_, protected)), None) => protected.recv().await,
                (None, Some((_, market))) => market.recv().await,
                (None, None) => None,
            }?;
            self.release_bytes(batch.bytes);
            return Some(batch);
        }
        let batch = self.output.as_mut()?.1.recv().await?;
        self.release_bytes(batch.bytes);
        Some(batch)
    }

    fn release_bytes(&self, bytes: usize) {
        self.queued_bytes
            .fetch_sub(bytes.min(self.queued_bytes.load(Relaxed)), Relaxed);
    }
}

impl Session {
    /// Stop work and detach retained images before acknowledging a policy
    /// change, even when a view is idle or the builder is waiting on an owner.
    pub(in crate::server) async fn purge_read_state(&mut self, revision: u64) {
        self.dx.pages.retain(|_, page| page.revision == revision);
        let active = std::mem::take(&mut self.dx.active);
        for (rid, task) in active {
            task.abort();
            self.feed_value(&error(&rid, "POLICY_CHANGED")).await;
        }
        let expired = self
            .dx
            .live
            .handles
            .iter()
            .filter(|(_, handle)| handle.policy != revision)
            .map(|(sid, _)| sid.clone())
            .collect::<Vec<_>>();
        for sid in expired {
            self.retire_view(&sid).await;
        }
    }

    async fn retire_view(&mut self, sid: &str) {
        if let Some(handle) = self.dx.live.handles.remove(sid) {
            let epoch = handle.epoch;
            let opening = handle.opening.clone();
            drop(handle);
            let frame = match opening {
                Some(rid) => error(&rid, "POLICY_CHANGED"),
                None => {
                    json!({"op":"END","sid":sid,"epoch":epoch,"reason":"POLICY_CHANGED","purge":true})
                }
            };
            self.feed_value(&frame).await;
        }
    }

    pub(in crate::server) async fn dx_deliver(&mut self, batch: Batch) {
        let Some(handle) = self.dx.live.handles.get(&batch.sid) else {
            return;
        };
        if handle.epoch != batch.epoch {
            return;
        }
        let topic = handle.topic.clone();
        let right = handle.right.clone();
        let revision = handle.policy;
        let stop = self.dx_access(&topic, "").is_some()
            || right
                .as_ref()
                .is_some_and(|t| self.dx_access(t, "").is_some())
            || self.state.auth.revision() != revision;
        if stop {
            self.retire_view(&batch.sid).await;
            return;
        }
        for frame in batch.frames {
            if self.state.auth.revision() != revision {
                self.retire_view(&batch.sid).await;
                return;
            }
            if frame["op"] == "ACCEPTED" {
                if let Some(handle) = self.dx.live.handles.get_mut(&batch.sid) {
                    handle.opening = None;
                }
            }
            if frame["op"] == "QUERY_RESET" {
                let Some(handle) = self.dx.live.handles.get_mut(&batch.sid) else {
                    return;
                };
                let epoch = frame["newEpoch"].as_u64().expect("internal reset epoch") as u32;
                handle.epoch = epoch;
            }
            self.feed_value(&frame).await;
        }
        let _ = batch.sequenced;
        if batch.closed {
            self.dx.live.handles.remove(&batch.sid);
        }
    }

    pub(in crate::server) async fn dx_unsubscribe(&mut self, rid: &str, sid: &str, epoch: u32) {
        if self
            .dx
            .live
            .handles
            .get(sid)
            .is_some_and(|h| h.epoch == epoch)
        {
            self.dx.live.handles.remove(sid);
            self.feed_value(&json!({"op":"END","sid":sid,"epoch":epoch,"reason":"UNSUBSCRIBED"}))
                .await;
            self.feed_value(&json!({"op":"ACK","rid":rid})).await;
        } else {
            self.feed_value(&error(rid, CONFLICT)).await;
        }
    }

    pub(super) async fn dx_subscribe(
        &mut self,
        req: Value,
        rid: &str,
        cap: &str,
    ) -> Result<(), Fault> {
        let op = req["op"].as_str().ok_or(BAD)?;
        let sid = string(
            if cap == VIEW {
                &req["subId"]
            } else {
                &req["sid"]
            },
            128,
        )?
        .to_owned();
        if op.starts_with("MODIFY_") {
            let handle = self.dx.live.handles.get(&sid).ok_or(CONFLICT)?;
            if cap == LIVE && req["epoch"] != handle.epoch {
                return Err(CONFLICT);
            }
            if self.state.auth.revision() != handle.policy {
                return Err("POLICY_CHANGED");
            }
            handle.tx.try_send(req).map_err(|_| "BUSY")?;
            return Ok(());
        }
        let topic = string(
            if cap == JOIN {
                &req["leftTopic"]
            } else {
                &req["topic"]
            },
            128,
        )?
        .to_owned();
        let mut right = None;
        let mut join = None;
        if cap == JOIN {
            let reference = string(&req["rightTopic"], 128)?.to_owned();
            ensure(topic != reference)?;
            if let Some(denied) = self.dx_access(&reference, rid) {
                self.feed_value(&denied).await;
                return Ok(());
            }
            right = Some(reference);
        }
        if self.dx.rpc.owns(&sid)
            || self.my_sids.contains(&sid)
            || self.preparing_sids.contains(&sid)
            || self.viewport_subs.contains(&sid)
            || self.dx.live.handles.contains_key(&sid)
        {
            return Err("DUPLICATE_SUBSCRIPTION");
        }
        let open = self.my_sids.len()
            + self.preparing_sids.len()
            + self.dx.rpc.count()
            + self.dx.live.handles.len();
        if self.dx.live.handles.len() >= 4 || open >= self.state.limits.limits.max_subscriptions {
            return Err("BUSY");
        }
        if let Some(denied) = self.dx_access(&topic, rid) {
            self.feed_value(&denied).await;
            return Ok(());
        }
        let fields = self.visible_fields(&topic);
        if fields.is_some() && !matches!(cap, LIVE | JOIN | FEED) {
            return Err("NOT_ENTITLED");
        }
        let schema = self.state.topics.schema_for(&topic).cloned();
        if op == "SUBSCRIBE_QUERY" {
            let mut bound = Stream::request_plan(&req)?;
            if let Some(scope) = fields.as_ref() {
                bound.restrict(scope)?;
            }
            if let Some(schema) = schema.as_deref() {
                bound.check_fields(schema)?;
            }
        }
        let engine = self
            .state
            .topics
            .open_known(&topic)
            .await
            .map_err(|_| "TOPIC_UNAVAILABLE")?
            .ok_or("TOPIC_NOT_FOUND")?;
        if let Some(name) = &right {
            let source = self
                .state
                .topics
                .open_known(name)
                .await
                .map_err(|_| "TOPIC_UNAVAILABLE")?
                .ok_or("TOPIC_NOT_FOUND")?;
            let view = derived::Join::new(&req, name.clone(), source)?;
            view.check_projection(fields.as_ref(), self.visible_fields(name).as_ref())?;
            join = Some(view);
        }
        let policy = self.state.auth.revision();
        let streams = &mut self.dx.live;
        let epoch = allocate_epoch(&streams.epochs)?;
        streams.ensure_output(self.state.desk_performance.dx_commit_wake);
        let sink = streams.sink_for(cap == FEED);
        let queued_bytes = streams.queued_bytes.clone();
        let (tx, commands) = mpsc::channel(2);
        let shadow = shadow_context(
            &self.state,
            self.cred.as_ref(),
            &topic,
            &engine,
            fields.as_ref(),
        );
        let mut stream = Stream {
            transactions: self.dx.transaction,
            compact_moves: streams.enabled.contains(MOVES),
            resets: streams
                .enabled
                .contains(RESET)
                .then(|| streams.epochs.clone()),
            sid: sid.clone(),
            epoch,
            topic: topic.clone(),
            revision: 1,
            seq: 0,
            offset: 0,
            generation: String::new(),
            engine,
            schema,
            fields,
            principal: self.cred.as_ref().map(|c| c.principal.clone()),
            sink,
            images: BTreeMap::new(),
            held: 0,
            join,
            buckets: None,
            groups: None,
            visible: Vec::new(),
            window: None,
            source: req.clone(),
            policy,
            shadow,
            commit_wake: self.state.desk_performance.dx_commit_wake,
            wake: None,
            wake_mode: false,
            queued_bytes,
            fairness: self.state.desk_performance.dx_commit_wake,
        };
        let task = tokio::spawn(async move {
            if let Err(reason) = stream.run(req.clone(), commands).await {
                let frame = if stream.seq == 0 {
                    error(req["rid"].as_str().unwrap_or_default(), reason)
                } else {
                    json!({"op":"END","sid":stream.sid,"epoch":stream.epoch,"reason":reason,"purge":true})
                };
                let _ = stream.send(vec![frame], true).await;
            }
        });
        streams.handles.insert(
            sid,
            Handle {
                opening: Some(rid.to_owned()),
                right,
                epoch,
                topic,
                policy,
                tx,
                task: task.abort_handle(),
            },
        );
        Ok(())
    }
}

struct Stream {
    transactions: bool,
    compact_moves: bool,
    resets: Option<Arc<AtomicU32>>,
    sid: String,
    epoch: u32,
    topic: String,
    revision: u32,
    seq: u64,
    offset: u64,
    generation: String,
    engine: SharedEngine,
    schema: Option<Arc<volts_schema::manifest::Compiled>>,
    fields: Option<crate::read_fields::Allowed>,
    principal: Option<String>,
    sink: mpsc::Sender<Batch>,
    images: BTreeMap<String, (Row, usize)>,
    held: usize,
    groups: Option<aggregate::Groups>,
    join: Option<derived::Join>,
    buckets: Option<derived::Windows>,
    visible: Vec<Value>,
    window: Option<(usize, usize)>,
    source: Value,
    policy: u64,
    shadow: Option<ShadowAttach>,
    commit_wake: bool,
    wake: Option<crate::commit_signal::CommitWakeReceiver>,
    wake_mode: bool,
    queued_bytes: Arc<AtomicUsize>,
    fairness: bool,
}

struct ShadowAttach {
    registry: Arc<crate::plan_registry::PlanRegistry>,
    enabled: bool,
    authoritative: bool,
    canonical_topic: String,
    access: crate::plan_identity::AccessIdentity,
    incarnation: String,
    waiter: u64,
    token: Arc<std::sync::Mutex<Option<u64>>>,
}

impl Drop for Stream {
    fn drop(&mut self) {
        if let Some(shadow) = &self.shadow {
            if let Some(token) = *shadow.token.lock().unwrap_or_else(|p| p.into_inner()) {
                shadow.registry.cancel_waiter(token, shadow.waiter);
            }
        }
    }
}

impl Stream {
    async fn start_shadow(&mut self, req: &Value, plan: &Bound, checkpoint: bool) {
        let Some(shadow) = self.shadow.as_ref() else {
            return;
        };
        if !shadow.enabled {
            return;
        }
        let op = req["op"].as_str().unwrap_or("");
        if crate::plan_identity::eligible_live_query(op, checkpoint).is_err() {
            return;
        }
        let identity = crate::plan_identity::PlanIdentity::from_descriptor(
            crate::plan_identity::PlanDescriptor {
                broker_id: shadow.registry.broker_id(),
                topic: shadow.canonical_topic.clone(),
                partition: "0".into(),
                generation: self.generation.clone(),
                engine_incarnation: shadow.incarnation.clone(),
                schema_hash: self
                    .schema
                    .as_deref()
                    .map(|schema| schema.hash().to_string()),
                access: shadow.access.clone(),
                predicate: plan.structural_plan(),
                select: plan.selected_fields(),
                sort: plan.sort_identity(),
                limit: plan.plan_limit(),
                comparator_version: crate::plan_identity::COMPARATOR_VERSION,
            },
        );
        let registry = shadow.registry.clone();
        let waiter = shadow.waiter;
        match registry.begin_attach(identity, waiter, true) {
            crate::plan_registry::AttachDecision::Build { token } => {
                *shadow.token.lock().unwrap_or_else(|p| p.into_inner()) = Some(token);
                if self.install_shared(token, plan).is_err() {
                    registry.fail(token);
                    return;
                }
                registry.mark_ready(token);
                self.spawn_shared_driver(token, plan.clone());
            }
            crate::plan_registry::AttachDecision::Wait { token }
            | crate::plan_registry::AttachDecision::Join { token } => {
                *shadow.token.lock().unwrap_or_else(|p| p.into_inner()) = Some(token);
                let _ = registry.wait_ready(token).await;
                if let Some(runtime) = registry.runtime(token) {
                    let mut worker = runtime.lock().unwrap_or_else(|p| p.into_inner());
                    let cut = worker.eval().cut();
                    let _ = worker.attach(self.sid.clone(), self.epoch, self.policy, cut);
                }
            }
            crate::plan_registry::AttachDecision::Private { .. } => {}
        }
        self.compare_shadow(plan);
    }

    fn install_shared(&self, token: u64, plan: &Bound) -> Result<(), Fault> {
        let Some(shadow) = self.shadow.as_ref() else {
            return Ok(());
        };
        let mut eval = crate::ranked_eval::RankedEval::new(plan.sort_identity());
        let rows = self
            .images
            .values()
            .map(|(row, _)| crate::ranked_eval::RankedRow {
                key: row.key.clone(),
                version: row.version,
                data: row.data.clone(),
            })
            .collect::<Vec<_>>();
        eval.rebuild(self.offset, rows, |data| plan.matches(data))
            .map_err(|_| BUDGET)?;
        let mut worker = crate::shared_cursor::SharedWorker::new(eval);
        let _ = worker.attach(self.sid.clone(), self.epoch, self.policy, self.offset);
        shadow.registry.install_runtime(token, worker);
        Ok(())
    }

    fn spawn_shared_driver(&self, token: u64, plan: Bound) {
        let Some(shadow) = self.shadow.as_ref() else {
            return;
        };
        let registry = shadow.registry.clone();
        let engine = self.engine.clone();
        let generation = self.generation.clone();
        let mut offset = self.offset;
        tokio::spawn(async move {
            let mut clock = tokio::time::interval(Duration::from_millis(20));
            clock.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                clock.tick().await;
                if registry.entry_state(token).is_none() {
                    return;
                }
                let Some(runtime) = registry.runtime(token) else {
                    return;
                };
                let entries = {
                    let owner = engine.read().await;
                    if owner.generation != generation || owner.committed_offset() < offset {
                        return;
                    }
                    let mut entries = Vec::new();
                    let mut next = offset;
                    while next < owner.committed_offset() && entries.len() < 64 {
                        next += 1;
                        if let Some((first, end, _)) = owner.transaction_at(next) {
                            if next != first {
                                return;
                            }
                            if end > owner.committed_offset() {
                                break;
                            }
                            for pos in first..=end {
                                let Some(entry) = owner.volatile_log.get(pos) else {
                                    return;
                                };
                                entries.push(entry.clone());
                            }
                            break;
                        }
                        let Some(entry) = owner.volatile_log.get(next) else {
                            return;
                        };
                        entries.push(entry.clone());
                    }
                    entries
                };
                for entry in entries {
                    let Ok(after) = image(&entry) else {
                        return;
                    };
                    let Some(key) = entry.mutation.key().map(str::to_string) else {
                        return;
                    };
                    let data = after.map(Arc::new);
                    let mut worker = runtime.lock().unwrap_or_else(|p| p.into_inner());
                    if worker
                        .eval_mut()
                        .apply(entry.offset, key, entry.offset, data, |row| {
                            plan.matches(row)
                        })
                        .is_err()
                    {
                        return;
                    }
                    offset = entry.offset;
                }
            }
        });
    }

    fn share_authoritative(&self) -> bool {
        self.shadow
            .as_ref()
            .is_some_and(|shadow| shadow.authoritative && shadow.enabled)
    }

    async fn advance_shared(&mut self, plan: &Bound) -> Result<(), Fault> {
        let Some(shadow) = self.shadow.as_ref() else {
            return self.advance(plan, false).await;
        };
        let Some(token) = *shadow.token.lock().unwrap_or_else(|p| p.into_inner()) else {
            return self.advance(plan, false).await;
        };
        let Some(runtime) = shadow.registry.runtime(token) else {
            return self.advance(plan, false).await;
        };
        let revisions = {
            let worker = runtime.lock().unwrap_or_else(|p| p.into_inner());
            let cut = worker.eval().cut();
            if cut < self.offset {
                return Err(GAP);
            }
            if cut == self.offset {
                return Ok(());
            }
            worker.eval().suffix_after(self.offset).map_err(|_| GAP)?
        };
        let (offset, limit) = self.window.unwrap_or((0, plan.plan.limit.unwrap_or(CAP)));
        for revision in revisions {
            let rows = revision
                .keys
                .iter()
                .skip(offset)
                .take(limit)
                .filter_map(|key| revision.rows.get(key))
                .map(|row| {
                    plan.project(Row {
                        key: row.key.clone(),
                        version: row.version,
                        data: row.data.clone(),
                    })
                })
                .collect::<Vec<_>>();
            self.offset = revision.cut;
            if self.visible != rows {
                let mut output = Vec::new();
                self.diff(rows, self.revision, &mut output, "WINDOW_EXIT");
                self.send(output, false).await?;
            }
        }
        Ok(())
    }

    fn compare_shadow(&self, plan: &Bound) {
        let Some(shadow) = self.shadow.as_ref() else {
            return;
        };
        if shadow.authoritative {
            return;
        }
        let Some(token) = *shadow.token.lock().unwrap_or_else(|p| p.into_inner()) else {
            return;
        };
        let Some(runtime) = shadow.registry.runtime(token) else {
            return;
        };
        let worker = runtime.lock().unwrap_or_else(|p| p.into_inner());
        if worker.eval().cut() != self.offset {
            return;
        }
        let mut private: Vec<_> = self
            .images
            .values()
            .filter_map(|(row, _)| plan.matches(&row.data).then_some(row.key.clone()))
            .collect();
        private.sort_by(|left, right| {
            let a = self.images.get(left).map(|(row, _)| row);
            let b = self.images.get(right).map(|(row, _)| row);
            match (a, b) {
                (Some(a), Some(b)) => plan.compare(a, b),
                _ => left.cmp(right),
            }
        });
        let matched = private.as_slice() == worker.eval().ordered_keys();
        shadow
            .registry
            .record_shadow_compare(matched, worker.eval().predicate_calls());
    }

    fn shared_visible(&self, plan: &Bound) -> Option<Vec<Value>> {
        let shadow = self.shadow.as_ref()?;
        if !shadow.authoritative {
            return None;
        }
        let token = (*shadow.token.lock().unwrap_or_else(|p| p.into_inner()))?;
        let runtime = shadow.registry.runtime(token)?;
        let worker = runtime.lock().unwrap_or_else(|p| p.into_inner());
        let revision = worker.eval().revision_at(self.offset).ok()?;
        let (offset, limit) = self.window.unwrap_or((0, plan.plan.limit.unwrap_or(CAP)));
        Some(
            revision
                .keys
                .iter()
                .skip(offset)
                .take(limit)
                .filter_map(|key| revision.rows.get(key))
                .map(|row| {
                    plan.project(Row {
                        key: row.key.clone(),
                        version: row.version,
                        data: row.data.clone(),
                    })
                })
                .collect(),
        )
    }

    fn source_limit(&self) -> usize {
        if self.join.is_some() {
            JOIN_ROWS
        } else {
            CAP
        }
    }
    fn cut(&self) -> Value {
        json!({"topic":self.topic,"generation":self.generation,"partition":"0","offset":self.offset.to_string()})
    }
    fn cuts(&self) -> Vec<Value> {
        let mut cuts = vec![self.cut()];
        if let Some(join) = &self.join {
            cuts.push(join.cut())
        }
        cuts
    }
    fn frame(&mut self, op: &str, mut body: Value) -> Value {
        self.seq += 1;
        if body.get("cut").is_some() {
            body["sourceCut"] = json!(self.cuts());
            if let Some(buckets) = &self.buckets {
                body["windowStatus"] = buckets.metadata()
            }
        }
        body["op"] = json!(op);
        body["sid"] = json!(self.sid);
        body["epoch"] = json!(self.epoch);
        body["dseq"] = json!(self.seq.to_string());
        body["queryRevision"] = json!(self.revision);
        body
    }
    async fn send(&self, frames: Vec<Value>, closed: bool) -> Result<(), Fault> {
        self.send_from(self.epoch, frames, closed).await
    }
    async fn send_from(&self, epoch: u32, frames: Vec<Value>, closed: bool) -> Result<(), Fault> {
        let mut bytes = 0;
        for frame in &frames {
            let size = frame.to_string().len();
            if size > DEFAULT_LIMITS.max_frame_bytes {
                return Err("TOO_LARGE");
            }
            bytes += size;
            if bytes > BYTES {
                return Err(BUDGET);
            }
        }
        if self.fairness {
            let queued = self.queued_bytes.load(Relaxed);
            if queued.saturating_add(bytes) > BYTES {
                return Err(BUDGET);
            }
            self.queued_bytes.fetch_add(bytes, Relaxed);
        }
        self.sink
            .send(Batch {
                sid: self.sid.clone(),
                epoch,
                frames,
                closed,
                bytes,
                sequenced: false,
            })
            .await
            .map_err(|_| DONE)
    }
    fn request_plan(req: &Value) -> Result<Bound, Fault> {
        match req["op"].as_str() {
            Some("SUBSCRIBE_QUERY") => {
                ensure(req.get("plan").is_some())?;
                let bound = Bound::new(req)?;
                ensure(bound.plan.limit.is_some_and(|n| n <= CAP))?;
                Ok(bound)
            }
            Some("SUBSCRIBE_AGGREGATE" | "SUBSCRIBE_JOIN" | "SUBSCRIBE_WINDOW") => Bound::new(req),
            Some("SUBSCRIBE_CHANGES") => {
                let mut plan = json!({});
                if let Some(select) = req.get("select") {
                    plan["select"] = select.clone()
                }
                if let Some(filter) = req.get("where") {
                    plan["filter"] = filter.clone()
                }
                for field in ["includeBefore", "includeAfter", "allowBeforeUnavailable"] {
                    ensure(req.get(field).is_none_or(|v| v.is_boolean()))?;
                }
                Bound::new(&json!({"plan":plan}))
            }

            _ => Err(BAD),
        }
    }
    async fn snapshot(&mut self) -> Result<(), Fault> {
        let owner = self.engine.read().await;
        self.generation = owner.generation.clone();
        self.offset = owner.committed_offset();
        if let Some(buckets) = &mut self.buckets {
            if self.offset > CAP as u64 {
                return Err(BUDGET);
            }
            let head = self.offset;
            drop(owner);
            let mut bytes = 0;
            for offset in 1..=head {
                let entry = {
                    let owner = self.engine.read().await;
                    if owner.generation != self.generation {
                        return Err(GAP);
                    }
                    owner.volatile_log.get(offset).ok_or(GAP)?.clone()
                };
                bytes += entry.payload.as_ref().map_or(256, |v| v.len());
                if bytes > BYTES {
                    return Err(BUDGET);
                }
                buckets.observe(entry.offset, image(&entry)?.as_ref())?;
                if offset % 64 == 0 {
                    tokio::task::yield_now().await
                }
            }
            return Ok(());
        }
        if let Some(after) = self.source.get("after") {
            ensure(
                after["topic"] == self.topic
                    && after["partition"] == "0"
                    && after["generation"] == self.generation,
            )?;
            let offset = string(&after["offset"], 20)?
                .parse::<u64>()
                .map_err(|_| BAD)?;
            if owner
                .transaction_at(offset)
                .is_some_and(|(_, end, _)| offset < end)
            {
                return Err(GAP);
            }
            if offset > self.offset || self.offset - offset > CAP as u64 {
                return Err(GAP);
            }
            // Previous images are reconstructed by rewinding the retained suffix.
            self.offset = offset;
        }
        let head = owner.committed_offset();
        let keys = pin_versions(&owner, self.source_limit())?;
        drop(owner);
        for batch in keys.chunks(64) {
            let rows =
                capture_pinned(&self.engine, &self.generation, batch, &mut self.held).await?;
            for (row, size) in rows {
                self.images.insert(row.key.clone(), (row, size));
            }
            tokio::task::yield_now().await;
        }
        if self.offset < head {
            for n in (self.offset + 1..=head).rev() {
                let owner = self.engine.read().await;
                let entry = owner.volatile_log.get(n).ok_or(GAP)?;
                let key = entry.mutation.key().ok_or(GAP)?.to_string();
                let prior = entry.prev_version;
                let image = if prior == 0 {
                    None
                } else {
                    let prev = owner.volatile_log.get(prior).ok_or(GAP)?;
                    if prev.mutation.key() != Some(&key) {
                        return Err(GAP);
                    }
                    image(prev)?
                };
                drop(owner);
                self.install(key, prior, image)?;
                if n % 32 == 0 {
                    tokio::task::yield_now().await
                }
            }
        }
        Ok(())
    }

    fn install(
        &mut self,
        key: String,
        version: u64,
        value: Option<Value>,
    ) -> Result<Option<Row>, Fault> {
        let previous = self.images.remove(&key).map(|(old, bytes)| {
            self.held -= bytes;
            old
        });
        if let Some(data) = value {
            let bytes = data.to_string().len() + key.len() + 96;
            self.held += bytes;
            if self.held > BYTES || self.images.len() >= self.source_limit() {
                return Err(BUDGET);
            }
            self.images.insert(
                key.clone(),
                (
                    Row {
                        key,
                        version,
                        data: Arc::new(data),
                    },
                    bytes,
                ),
            );
        }
        Ok(previous)
    }

    fn visible_rows(&self, plan: &Bound) -> Result<Vec<Value>, Fault> {
        if let Some(rows) = self.shared_visible(plan) {
            return Ok(rows);
        }
        let mut rows: Vec<_> = self
            .images
            .values()
            .filter_map(|(row, _)| plan.matches(&row.data).then_some(row))
            .collect();
        let (offset, limit) = self.window.unwrap_or((0, plan.plan.limit.unwrap_or(CAP)));
        rows.sort_unstable_by(|a, b| plan.compare(a, b));
        Ok(rows
            .into_iter()
            .skip(offset)
            .take(limit)
            .map(|r| plan.project(r.clone()))
            .collect())
    }

    /// A same-key replacement with unchanged membership and rank cannot
    /// move another row into or out of the page. Keep every other projection.
    /// Always use the full diff at an envelope boundary or after a plan edit.
    fn update_in_place(
        &mut self,
        plan: &Bound,
        key: &str,
        before: Option<&Row>,
        output: &mut Vec<Value>,
    ) -> bool {
        let (Some(old), Some((current, _))) = (before, self.images.get(key)) else {
            return false;
        };
        let included = plan.matches(&current.data);
        if included != plan.matches(&old.data) || !plan.compare(old, current).is_eq() {
            return false;
        }
        if !included {
            return true;
        }
        let Some(rank) = self.visible.iter().position(|item| item["key"] == key) else {
            return true;
        };
        let projected = plan.project(current.clone());
        output.push(self.frame(
            "QUERY_DIFF_BEGIN",
            json!({
                "fromRevision": self.revision, "toRevision": self.revision, "cut": self.cut()
            }),
        ));
        let mut frame = projected.clone();
        frame["rank"] = json!(rank);
        frame["revision"] = json!(self.revision);
        output.push(self.frame("UPSERT", frame));
        self.visible[rank] = projected;
        output.push(self.frame(
            "QUERY_DIFF_END",
            json!({
                "revision": self.revision, "cut": self.cut(), "count": self.visible.len()
            }),
        ));
        true
    }

    fn diff(&mut self, rows: Vec<Value>, from: u32, output: &mut Vec<Value>, reason: &str) {
        let old = std::mem::take(&mut self.visible);
        let previous: HashMap<_, _> = old
            .iter()
            .enumerate()
            .map(|(i, r)| (&r["key"], (i, r)))
            .map(|(k, v)| (k.as_str().unwrap(), v))
            .collect();
        let keys: HashSet<_> = rows.iter().filter_map(|r| r["key"].as_str()).collect();
        output.push(self.frame(
            "QUERY_DIFF_BEGIN",
            json!({"fromRevision":from,"toRevision":self.revision,"cut":self.cut()}),
        ));
        for item in &old {
            let key = item["key"].as_str().unwrap();
            if !keys.contains(key) {
                let why = if self.buckets.is_none()
                    && self.groups.is_none()
                    && !self.images.contains_key(key)
                {
                    "DELETE"
                } else {
                    reason
                };
                output.push(self.frame("REMOVE",json!({"key":key,"version":self.offset.to_string(),"reason":why,"revision":self.revision})));
            }
        }
        let mut moved = Vec::new();
        for (rank, item) in rows.iter().enumerate() {
            let key = item["key"].as_str().unwrap();
            if let Some(&(old_rank, old_item)) = previous.get(key) {
                if old_item == item {
                    if old_rank == rank {
                        continue;
                    }
                    if self.compact_moves {
                        moved.push(json!([key, rank]));
                        continue;
                    }
                }
            }
            let mut upsert = item.clone();
            upsert["rank"] = json!(rank);
            upsert["revision"] = json!(self.revision);
            output.push(self.frame("UPSERT", upsert));
        }
        let mut end = json!({"revision":self.revision,"cut":self.cut(),"count":rows.len()});
        if !moved.is_empty() {
            end["moves"] = Value::Array(moved);
        }
        output.push(self.frame("QUERY_DIFF_END", end));
        self.visible = rows;
    }

    async fn run(&mut self, req: Value, mut edits: mpsc::Receiver<Value>) -> Result<(), Fault> {
        let mut plan = Self::request_plan(&req)?;
        if req["op"] == "SUBSCRIBE_QUERY" || req["op"] == "SUBSCRIBE_CHANGES" {
            if let Some(fields) = self.fields.as_ref() {
                plan.restrict(fields)?;
            }
            if let Some(schema) = self.schema.as_deref() {
                plan.check_fields(schema)?;
            }
        }
        let is_feed = req["op"] == "SUBSCRIBE_CHANGES";
        let aggregate = req["op"] == "SUBSCRIBE_AGGREGATE";
        if req["op"] == "SUBSCRIBE_WINDOW" {
            self.buckets = Some(derived::Windows::new(&req)?);
        }
        if aggregate {
            self.groups = Some(aggregate::Groups::new(&req)?);
        }
        let mut checkpoint = None;
        if req.get("checkpoint").is_some() || req["start"] == "after" {
            if req["op"] != "SUBSCRIBE_QUERY" || self.resets.is_none() {
                return Err("UNSUPPORTED_CAPABILITY");
            }
            let prior = req.get("checkpoint").ok_or(BAD)?;
            ensure(
                req["start"] == "after"
                    && prior.as_object().is_some_and(|p| p.len() == 4)
                    && prior["topic"] == self.topic
                    && prior["partition"] == "0",
            )?;
            string(&prior["generation"], 128)?;
            let offset = string(&prior["offset"], 20)?;
            let parsed = offset.parse::<u64>().map_err(|_| BAD)?;
            ensure(parsed.to_string() == offset)?;
            checkpoint = Some((prior, parsed));
        } else {
            ensure(req.get("start").is_none() || req["start"] == "snapshot")?;
        }
        let deadline = integer(&req, "deadlineMs", 2000, 10000)?;
        self.wake_mode = self.commit_wake
            && matches!(
                req["op"].as_str(),
                Some("SUBSCRIBE_QUERY" | "SUBSCRIBE_CHANGES")
            )
            && self.join.is_none()
            && self.buckets.is_none()
            && self.groups.is_none();
        crate::desk_performance::sample_live(
            &self.generation,
            self.offset,
            if self.wake_mode { "wake" } else { "poll" },
            true,
        );
        if self.wake_mode {
            self.register_wake().await?;
        }
        timeout_at(
            Instant::now() + Duration::from_millis(deadline),
            self.snapshot(),
        )
        .await
        .map_err(|_| "DEADLINE_EXCEEDED")??;
        if let Some(join) = &mut self.join {
            join.initialize(&self.images, &plan).await?;
        }
        self.start_shadow(&req, &plan, checkpoint.is_some()).await;
        use sha2::{Digest, Sha256};
        let hash = hex::encode(Sha256::digest(
            json!([
                1,
                self.topic,
                req["op"],
                req["plan"],
                req["params"],
                req["filter"],
                req["groupBy"],
                req["measures"],
                req["having"],
                req["where"],
                req["select"],
                req["leftTopic"],
                req["rightTopic"],
                req["leftKey"],
                req["rightKey"],
                req["kind"],
                req["timeField"],
                req["window"],
                req["latePolicy"],
                self.principal,
                self.schema.as_deref().map(|s| s.hash()),
                self.policy
            ])
            .to_string(),
        ));
        let mut accepted = json!({"op":"ACCEPTED","sid":self.sid,"rid":req["rid"],"epoch":self.epoch,"queryRevision":1,"planHash":hash,"sourceCut":self.cuts()});
        if let Some((previous, offset)) = checkpoint {
            // No retained view is identified by a position alone. Always rebuild
            // the authorized projection, even when the offset equals the head.
            let why = if previous["generation"] != self.generation {
                "GENERATION_CHANGED"
            } else if offset != self.offset {
                "POSITION_CHANGED"
            } else {
                "PLAN_NOT_PINNED"
            };
            accepted["recovery"] = json!({"mode":"snapshot","reason":why});
        }
        let mut frames = vec![accepted];
        if !is_feed {
            self.visible = if let Some(join) = &self.join {
                join.rows()
            } else if let Some(windows) = &mut self.buckets {
                windows.rows(self.offset)?
            } else if let Some(groups) = &mut self.groups {
                for (index, (row, _)) in self.images.values().enumerate() {
                    if plan.matches(&row.data) {
                        groups.adjust(&row.data, true)?
                    }
                    if index % 128 == 0 {
                        tokio::task::yield_now().await
                    }
                }
                groups.settle(self.offset)
            } else {
                self.visible_rows(&plan)?
            };
            self.append_snapshot(&mut frames);
        }
        self.send(frames, false).await?;
        if self.wake_mode {
            self.run_wake(&mut plan, is_feed, aggregate, &mut edits)
                .await
        } else {
            self.run_poll(&mut plan, is_feed, aggregate, &mut edits)
                .await
        }
    }

    async fn register_wake(&mut self) -> Result<(), Fault> {
        let mut owner = self.engine.write().await;
        let (rx, head) = owner.register_commit_wake();
        if head.invalidated {
            return Err(GAP);
        }
        self.wake = Some(rx);
        Ok(())
    }

    async fn run_poll(
        &mut self,
        plan: &mut Bound,
        is_feed: bool,
        aggregate: bool,
        edits: &mut mpsc::Receiver<Value>,
    ) -> Result<(), Fault> {
        let mut clock = tokio::time::interval(Duration::from_millis(20));
        clock.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _=clock.tick()=>{
                    if self.share_authoritative() && !is_feed {
                        self.advance_shared(plan).await?
                    } else {
                        self.advance(plan, is_feed).await?
                    }
                },
                command=edits.recv()=>{
                    if command.is_none() {
                        return Ok(());
                    }
                    self.handle_edit(command, plan, is_feed, aggregate).await?;
                }
            }
        }
    }

    async fn run_wake(
        &mut self,
        plan: &mut Bound,
        is_feed: bool,
        aggregate: bool,
        edits: &mut mpsc::Receiver<Value>,
    ) -> Result<(), Fault> {
        loop {
            self.drain_behind(plan, is_feed, aggregate, edits).await?;
            let observed = {
                let rx = self.wake.as_mut().ok_or(GAP)?;
                rx.mark_seen()
            };
            if observed.invalidated || observed.generation != self.generation {
                return Err(GAP);
            }
            if self.behind().await? {
                continue;
            }
            enum WakeEvent {
                Head(Result<crate::commit_signal::CommitHead, crate::commit_signal::CommitHead>),
                Edit(Option<Value>),
            }
            let event = {
                let rx = self.wake.as_mut().ok_or(GAP)?;
                tokio::select! {
                    changed = rx.changed() => WakeEvent::Head(changed),
                    command = edits.recv() => WakeEvent::Edit(command),
                }
            };
            match event {
                WakeEvent::Head(changed) => {
                    let head = changed.map_err(|_| GAP)?;
                    if head.invalidated || head.generation != self.generation {
                        return Err(GAP);
                    }
                }
                WakeEvent::Edit(command) => {
                    if command.is_none() {
                        return Ok(());
                    }
                    self.handle_edit(command, plan, is_feed, aggregate).await?;
                }
            }
        }
    }

    async fn drain_behind(
        &mut self,
        plan: &mut Bound,
        is_feed: bool,
        aggregate: bool,
        edits: &mut mpsc::Receiver<Value>,
    ) -> Result<(), Fault> {
        loop {
            if let Ok(command) = edits.try_recv() {
                self.handle_edit(Some(command), plan, is_feed, aggregate)
                    .await?;
            }
            if !self.behind().await? {
                return Ok(());
            }
            if self.share_authoritative() && !is_feed {
                self.advance_shared(plan).await?;
            } else {
                self.advance(plan, is_feed).await?;
            }
            tokio::task::yield_now().await;
        }
    }

    async fn behind(&self) -> Result<bool, Fault> {
        let owner = self.engine.read().await;
        if owner.generation != self.generation || owner.committed_offset() < self.offset {
            return Err(GAP);
        }
        Ok(owner.committed_offset() > self.offset)
    }

    async fn handle_edit(
        &mut self,
        command: Option<Value>,
        plan: &mut Bound,
        is_feed: bool,
        aggregate: bool,
    ) -> Result<(), Fault> {
        let Some(command) = command else {
            return Ok(());
        };
        if is_feed || aggregate || self.join.is_some() || self.buckets.is_some() {
            self.send(vec![error(command["rid"].as_str().ok_or(BAD)?, BAD)], false)
                .await?;
            return Ok(());
        }
        let rid = command["rid"].as_str().ok_or(BAD)?;
        if let Err(code) = self.modify(&command, plan).await {
            self.send(vec![error(rid, code)], false).await?;
            if !matches!(code, BAD | CONFLICT | "NOT_ENTITLED") {
                return Err(code);
            }
        }
        Ok(())
    }

    fn append_snapshot(&mut self, frames: &mut Vec<Value>) {
        frames.push(self.frame("SNAPSHOT_BEGIN", json!({"cut":self.cut()})));
        for i in 0..self.visible.len() {
            let row = &self.visible[i];
            frames.push(self.frame("ROWS", json!({"rows":[row]})))
        }
        frames.push(self.frame(
            "SNAPSHOT_END",
            json!({"count":self.visible.len(),"cut":self.cut()}),
        ));
    }

    async fn modify(&mut self, req: &Value, plan: &mut Bound) -> Result<(), Fault> {
        if req["expectedRevision"] != self.revision
            || (req["op"] == "MODIFY_QUERY" && req["epoch"] != self.epoch)
        {
            return Err(CONFLICT);
        }
        let mut next = self.source.clone();
        for k in ["plan", "params"] {
            if let Some(v) = req.get(k) {
                next[k] = v.clone()
            }
        }
        let mut bound = Self::request_plan(&next)?;
        if let Some(fields) = self.fields.as_ref() {
            bound.restrict(fields)?;
        }
        if let Some(schema) = self.schema.as_deref() {
            bound.check_fields(schema)?;
        }
        let window = if req["op"] == "MODIFY_VIEWPORT" {
            let offset = req["offset"]
                .as_u64()
                .filter(|n| *n <= i32::MAX as u64)
                .ok_or(BAD)?;
            let limit = integer(req, "limit", 0, 256)?;
            ensure(limit > 0)?;
            Some((offset as usize, limit as usize))
        } else {
            self.window
        };
        if self.share_authoritative() {
            self.advance_shared(plan).await?;
        } else if self.fairness {
            let target = self.engine.read().await.committed_offset();
            let mut spins = 0;
            while self.offset < target && spins < 10_000 {
                let before = self.offset;
                self.advance(plan, false).await?;
                if self.offset == before {
                    break;
                }
                spins += 1;
            }
        } else {
            self.advance(plan, false).await?;
        }
        let old = self.revision;
        self.revision = old.checked_add(1).ok_or(BUDGET)?;
        self.source = next;
        self.window = window;
        *plan = bound;
        let rows = self.visible_rows(plan)?;
        let mut frames = vec![
            json!({"op":"ACK","rid":req["rid"],"sid":self.sid,"epoch":self.epoch,"revision":self.revision,"cut":self.cut()}),
        ];
        let prior_epoch = self.epoch;
        let before_diff = self.seq;
        self.diff(rows, old, &mut frames, "FILTER_EXIT");
        // Do not deliver an edit prefix. The replacement image is computed at
        // exactly the same cut as the discarded diff, before the next poll.
        if let Some(epochs) = &self.resets {
            if frames.len() > MAX_CHANGES + 3 {
                let next_epoch = allocate_epoch(epochs)?;
                frames.truncate(1);
                self.seq = before_diff;
                frames.push(self.frame(
                    "QUERY_RESET",
                    json!({"newEpoch":next_epoch,"reason":"DIFF_BUDGET","cut":self.cut()}),
                ));
                self.epoch = next_epoch;
                self.seq = 0;
                self.append_snapshot(&mut frames);
            }
        }
        self.send_from(prior_epoch, frames, false).await
    }

    async fn advance(&mut self, plan: &Bound, feed: bool) -> Result<(), Fault> {
        crate::desk_performance::sample_live(&self.generation, self.offset, "advance", true);
        let mut output = Vec::new();
        let mut bytes = 0;
        if let Some(join) = &mut self.join {
            if join.right(plan, &self.images).await? {
                let rows = join.rows();
                if rows != self.visible {
                    self.diff(rows, self.revision, &mut output, "JOIN_EXIT");
                    self.send(std::mem::take(&mut output), false).await?;
                }
            }
        }
        let entries = {
            let owner = self.engine.read().await;
            if owner.generation != self.generation || owner.committed_offset() < self.offset {
                return Err(GAP);
            }
            let mut entries = Vec::new();
            // Never divide an envelope at a polling or byte-budget boundary.
            let mut next = self.offset;
            while next < owner.committed_offset() && entries.len() < 64 {
                next += 1;
                let span = owner.transaction_at(next);
                if let Some((first, end, _)) = &span {
                    if next != *first {
                        return Err(GAP);
                    }
                    if !entries.is_empty() {
                        break;
                    }
                    if *end > owner.committed_offset() {
                        return Err(GAP);
                    }
                    for offset in *first..=*end {
                        let entry = owner.volatile_log.get(offset).ok_or(GAP)?;
                        bytes += entry.payload.as_ref().map_or(256, |v| v.len());
                        if bytes > BYTES {
                            return Err(BUDGET);
                        }
                        entries.push((entry.clone(), span.clone()));
                    }
                    break;
                }
                let entry = owner.volatile_log.get(next).ok_or(GAP)?;
                bytes += entry.payload.as_ref().map_or(256, |v| v.len());
                if bytes > BYTES {
                    if entries.is_empty() {
                        return Err(BUDGET);
                    }
                    break;
                }
                entries.push((entry.clone(), None));
            }
            entries
        };
        for (entry, span) in entries {
            let final_row = span.as_ref().is_none_or(|(_, end, _)| entry.offset == *end);
            let fence = span.as_ref().filter(|_| self.transactions && feed);
            if let Some((first, end, id)) = fence {
                if entry.offset == *first {
                    output.push(self.frame("TXN_BEGIN",json!({"txnId":id.as_ref(),"firstOffset":first.to_string(),"lastOffset":end.to_string()})));
                }
            }

            let key = entry.mutation.key().ok_or(GAP)?.to_string();
            let after = image(&entry)?;
            if let Some(windows) = &mut self.buckets {
                if !windows.observe(entry.offset, after.as_ref())? {
                    continue;
                }
                self.offset = entry.offset;
                if !final_row {
                    continue;
                }
                let rows = windows.rows(self.offset)?;
                self.diff(rows, self.revision, &mut output, "WINDOW_EXIT");
                self.send(std::mem::take(&mut output), false).await?;
                tokio::task::yield_now().await;
                continue;
            }
            // Each negotiated stream owns its image map. Move out the prior
            // row on update and project a before image only when requested.
            let before = self.install(key.clone(), entry.offset, after)?;
            if before
                .as_ref()
                .is_some_and(|r| r.version != entry.prev_version)
            {
                return Err(GAP);
            }
            self.offset = entry.offset;
            if let Some(join) = &mut self.join {
                join.left(&key, before.as_ref(), plan, &self.images)?;
                if !final_row {
                    continue;
                }
                let rows = join.rows();
                if rows != self.visible {
                    self.diff(rows, self.revision, &mut output, "JOIN_EXIT");
                }
            } else if let Some(groups) = &mut self.groups {
                if let Some(prior) = before.filter(|r| plan.matches(&r.data)) {
                    groups.adjust(&prior.data, false)?;
                }
                if let Some((next, _)) =
                    self.images.get(&key).filter(|(r, _)| plan.matches(&r.data))
                {
                    groups.adjust(&next.data, true)?;
                }
                if !final_row {
                    continue;
                }
                let rows = groups.settle(self.offset);
                if self.visible != rows {
                    self.diff(rows, self.revision, &mut output, "HAVING_EXIT");
                }
            } else if feed {
                let after = self.images.get(&key).map(|(r, _)| r);
                let was = before.as_ref().is_some_and(|r| plan.matches(&r.data));
                let now = after.is_some_and(|r| plan.matches(&r.data));
                if was || now {
                    let kind = match (was, now, after.is_some()) {
                        (true, false, true) => "FILTER_EXIT",
                        (true, false, false)
                            if matches!(
                                entry.mutation,
                                volts_model::StateMutation::Expire { .. }
                            ) =>
                        {
                            "EXPIRE"
                        }
                        (true, false, false) => "DELETE",
                        (false, true, _) => "INSERT",
                        _ => "UPDATE",
                    };
                    let mut change = json!({"topic":self.topic,"key":key,"generation":self.generation,"offset":entry.offset.to_string(),"kind":kind});
                    if kind == "FILTER_EXIT" && after.is_some_and(|row| !plan.permits(&row.data)) {
                        change["reason"] = json!("POLICY_EXIT");
                    }
                    if self.source["includeBefore"] == true {
                        change["before"] = before
                            .filter(|_| was)
                            .map(|r| plan.project(r))
                            .unwrap_or(Value::Null);
                    }
                    if self.source["includeAfter"] == true {
                        change["after"] = after
                            .filter(|_| now)
                            .map(|r| plan.project(r.clone()))
                            .unwrap_or(Value::Null);
                    }
                    output.push(self.frame("CHANGE", change));
                }
            } else {
                if !final_row {
                    continue;
                }
                if span.is_some() || !self.update_in_place(plan, &key, before.as_ref(), &mut output)
                {
                    let rows = self.visible_rows(plan)?;
                    if self.visible != rows {
                        let reason = if self
                            .images
                            .get(&key)
                            .is_some_and(|(r, _)| !plan.matches(&r.data))
                        {
                            "FILTER_EXIT"
                        } else {
                            "WINDOW_EXIT"
                        };
                        self.diff(rows, self.revision, &mut output, reason);
                    }
                }
            }
            if let Some((_, _, id)) = fence {
                if !final_row {
                    continue;
                }
                output.push(self.frame("TXN_END", json!({"txnId":id.as_ref(),"cut":self.cut()})));
            }
            if !output.is_empty() {
                self.send(std::mem::take(&mut output), false).await?;
            }
            tokio::task::yield_now().await;
        }
        self.compare_shadow(plan);
        Ok(())
    }
}

/// Pin identity and version together under one read guard. Resolve documents
/// in small slices. A concurrent replacement can only supply the old image via
/// the retained log, never a newer version mislabeled with the snapshot cut.
pub(super) fn pin_versions(owner: &Engine, limit: usize) -> Result<Vec<(String, u64)>, Fault> {
    if owner.sow_len() > limit {
        return Err(BUDGET);
    }
    let mut keys = Vec::with_capacity(owner.sow_len());
    let mut held = 0;
    for key in owner.state.inner().primary.keys() {
        held += key.len() + 32;
        if held > BYTES || keys.len() >= limit {
            return Err(BUDGET);
        }
        keys.push((key.clone(), owner.state.version_of(key).ok_or(GAP)?));
    }
    Ok(keys)
}

pub(super) async fn capture_pinned(
    engine: &SharedEngine,
    generation: &str,
    keys: &[(String, u64)],
    held: &mut usize,
) -> Result<Vec<(Row, usize)>, Fault> {
    let owner = engine.read().await;
    if owner.generation != generation {
        return Err(GAP);
    }
    let mut rows = Vec::with_capacity(keys.len());
    for (key, version) in keys {
        let mut cost = 0;
        let row = if owner.state.version_of(key) == Some(*version) {
            capture(&owner, key, &mut cost)?.ok_or(GAP)?
        } else {
            let prior = owner.volatile_log.get(*version).ok_or(GAP)?;
            if prior.mutation.key() != Some(key.as_str()) {
                return Err(GAP);
            }
            let data = image(prior)?.ok_or(GAP)?;
            cost = data.to_string().len() + key.len() + 96;
            Row {
                key: key.clone(),
                version: *version,
                data: Arc::new(data),
            }
        };
        *held += cost;
        if *held > BYTES {
            return Err(BUDGET);
        }
        rows.push((row, cost));
    }
    Ok(rows)
}

pub(super) fn image(entry: &RetainedEntry) -> Result<Option<Value>, Fault> {
    if entry.mutation.is_removal() {
        return Ok(None);
    }
    if let Some(text) = &entry.payload {
        return serde_json::from_str(text).map(Some).map_err(|_| GAP);
    }
    match &entry.mutation {
        volts_model::StateMutation::Replace(row)
        | volts_model::StateMutation::ReplaceIf { row, .. } => {
            serde_json::to_value(row).map(Some).map_err(|_| GAP)
        }
        _ => Err(GAP),
    }
}

fn shadow_context(
    state: &crate::server::AppState,
    cred: Option<&volts_policy::Credential>,
    topic: &str,
    engine: &SharedEngine,
    _fields: Option<&crate::read_fields::Allowed>,
) -> Option<ShadowAttach> {
    let desk = &state.desk_performance;
    if !(desk.dx_share_plans && desk.dx_commit_wake) {
        return None;
    }
    let canonical = state.topics.canonical_topic(Some(topic)).to_string();
    let access = access_identity(state, cred, &canonical);
    let incarnation = format!("{:p}", Arc::as_ptr(engine));
    Some(ShadowAttach {
        registry: state.plan_registry.clone(),
        enabled: true,
        authoritative: !desk.dx_plan_shadow,
        canonical_topic: canonical,
        access,
        incarnation,
        waiter: state.plan_registry.next_waiter_id(),
        token: Arc::new(std::sync::Mutex::new(None)),
    })
}

fn access_identity(
    state: &crate::server::AppState,
    cred: Option<&volts_policy::Credential>,
    canonical_topic: &str,
) -> crate::plan_identity::AccessIdentity {
    let revision = state.auth.revision();
    if !state.auth.required() {
        return crate::plan_identity::AccessIdentity::unrestricted(revision);
    }
    let Ok(tenant) = state.auth.tenant_for(cred) else {
        let principal = cred
            .map(|c| c.principal.clone())
            .unwrap_or_else(|| "anonymous".into());
        return crate::plan_identity::AccessIdentity::isolate(principal, revision);
    };
    if state
        .auth
        .authorize(cred, volts_policy::Action::Subscribe, canonical_topic)
        .is_err()
    {
        let principal = cred
            .map(|c| c.principal.clone())
            .unwrap_or_else(|| "anonymous".into());
        return crate::plan_identity::AccessIdentity::isolate(principal, revision);
    }
    match state.read_fields.descriptor_for(cred, canonical_topic) {
        Some(descriptor) => crate::plan_identity::AccessIdentity::canonical(
            tenant,
            revision,
            Some(descriptor.fields),
            descriptor.predicate,
        ),
        None => crate::plan_identity::AccessIdentity::canonical(tenant, revision, None, None),
    }
}
