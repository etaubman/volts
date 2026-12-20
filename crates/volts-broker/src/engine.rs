use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use serde_json::{json, Value};
use tokio::sync::mpsc;
use volts_model::{
    transitions_for_mutation, AppliedTransition, ConflationEngine, DeliveryMode, Filter,
    OracleState, OrderRow, PatchOp, RemovalReason, StateMutation, VolatilePartitionLog,
};
use volts_types::{ErrorCode, VoltsError};
use volts_views::{LiveViewStack, TradeOrder};

use crate::durable_lane::DurableLane;
use crate::fastpath::WireFastLane;
use crate::metrics::Counters;
use crate::routing::SubscriptionRouter;

#[derive(Debug, Clone)]
pub struct SubscriptionDef {
    #[allow(dead_code)]
    pub sid: String,
    pub epoch: u32,
    pub filter: Filter,
    pub dseq: u64,
    pub ended: bool,
    #[allow(dead_code)]
    pub delivery: DeliveryMode,
    pub conflation: ConflationEngine,
    pub conflation_clock_ms: u64,
}

pub struct Engine {
    pub state: OracleState,
    pub generation: String,
    pub topic_name: String,
    pub topic_id: String,
    pub volatile_log: VolatilePartitionLog,
    volatile_retention_entries: usize,
    delivery_capacity: usize,
    subscriptions: HashMap<String, SubscriptionDef>,
    deliveries: HashMap<String, mpsc::Sender<Value>>,
    counters: Arc<Counters>,
    pub live_views: LiveViewStack,
    router: SubscriptionRouter,
    fast_lane: WireFastLane,
    durable: Option<Arc<DurableLane>>,
    pending_publish_data: Option<Value>,
    /// Full published JSON payloads per key (fields beyond oracle `OrderRow`).
    payloads: HashMap<String, Value>,
}

impl Engine {
    pub fn new(
        generation: String,
        topic_name: String,
        topic_id: String,
        counters: Arc<Counters>,
        volatile_retention_entries: usize,
        delivery_capacity: usize,
    ) -> Self {
        Self {
            state: OracleState::default(),
            generation,
            topic_name,
            topic_id,
            volatile_log: VolatilePartitionLog::with_capacity(volatile_retention_entries),
            volatile_retention_entries,
            delivery_capacity,
            subscriptions: HashMap::new(),
            deliveries: HashMap::new(),
            counters,
            live_views: LiveViewStack::default(),
            router: SubscriptionRouter::default(),
            fast_lane: WireFastLane::default(),
            durable: None,
            pending_publish_data: None,
            payloads: HashMap::new(),
        }
    }

    pub fn attach_durable(&mut self, lane: Arc<DurableLane>) {
        if let Ok(part) = lane.partition.lock() {
            self.state = OracleState::from_store(part.store.clone());
        }
        self.durable = Some(lane);
    }

    pub fn durable_lane(&self) -> Option<&Arc<DurableLane>> {
        self.durable.as_ref()
    }

    pub fn restore_live_views_checksum(&self, cut: u64) -> String {
        self.live_views.checksum_at_cut(cut)
    }

    pub fn rebuild_router(&mut self) {
        let subs = self
            .subscriptions
            .iter()
            .filter(|(sid, _)| !sid.starts_with("view:"))
            .map(|(sid, def)| (sid.clone(), def.filter.clone()));
        self.router.rebuild(subs);
    }

    pub fn register_delivery(&mut self, sid: &str, tx: mpsc::Sender<Value>) {
        self.deliveries.insert(sid.to_string(), tx);
    }

    pub fn bump_generation(&mut self, new_generation: String) {
        self.generation = new_generation;
        self.volatile_log = VolatilePartitionLog::with_capacity(self.volatile_retention_entries);
        self.subscriptions.clear();
        self.deliveries.clear();
        self.payloads.clear();
    }

    /// Tear down a subscription when its WebSocket session ends (no END frame on wire).
    pub fn abandon_subscription(&mut self, sid: &str) -> bool {
        let Some(epoch) = self.subscriptions.get(sid).map(|d| d.epoch) else {
            self.unregister_delivery(sid);
            return false;
        };
        self.unsubscribe(sid, epoch).ok().flatten().is_some()
    }

    pub fn unregister_delivery(&mut self, sid: &str) {
        self.deliveries.remove(sid);
    }

    pub fn committed_offset(&self) -> u64 {
        self.state.committed_offset()
    }

    fn enqueue(&self, sid: &str, frame: Value) {
        if let Some(tx) = self.deliveries.get(sid) {
            let depth = (self.delivery_capacity.saturating_sub(tx.capacity())) as u64;
            self.counters.queues.set_delivery_depth(depth);
            match tx.try_send(frame) {
                Ok(()) => {
                    self.counters
                        .enqueued
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                Err(_) => {
                    self.counters
                        .queues
                        .enqueue_rejected
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            }
        }
    }

    pub fn channel_capacity(&self) -> usize {
        self.delivery_capacity
    }

    pub fn resume_live(
        &mut self,
        sid: &str,
        cursor: u64,
        generation: &str,
        rid: &str,
    ) -> Result<Vec<Value>, VoltsError> {
        if generation != self.generation {
            return Err(VoltsError::Coded {
                code: ErrorCode::GenerationChanged,
                message: "RESET_REQUIRED".into(),
                retryable: true,
            });
        }
        let Some(def) = self.subscriptions.get_mut(sid) else {
            return Err(VoltsError::Coded {
                code: ErrorCode::BadSchema,
                message: "unknown sid".into(),
                retryable: false,
            });
        };
        let hw = self.state.committed_offset();
        let replay = self.volatile_log.replay_after(cursor, hw)?;
        let mut frames = vec![json!({
            "op": "RESUME_BEGIN",
            "rid": rid,
            "sid": sid,
            "epoch": def.epoch,
            "cursor": { "0": cursor.to_string() },
            "through": { "0": hw.to_string() }
        })];
        let mut scratch = OracleState::default();
        for entry in self.volatile_log.entries() {
            if entry.offset <= cursor {
                volts_model::apply_mutation_to_store(
                    &mut scratch,
                    entry.offset,
                    entry.mutation.clone(),
                );
            }
        }
        for entry in replay {
            let transitions =
                transitions_for_mutation(&scratch, &def.filter, entry.offset, &entry.mutation);
            for t in &transitions {
                let frame =
                    transition_to_frame(sid, def.epoch, def.dseq, t, &self.payloads, &self.state);
                def.dseq += 1;
                frames.push(frame);
            }
            volts_model::apply_mutation_to_store(
                &mut scratch,
                entry.offset,
                entry.mutation.clone(),
            );
        }
        frames.push(json!({
            "op": "RESUME_END",
            "rid": rid,
            "sid": sid,
            "epoch": def.epoch,
            "through": { "0": hw.to_string() }
        }));
        Ok(frames)
    }

    pub fn add_subscription(
        &mut self,
        sid: String,
        filter: Filter,
        delivery: DeliveryMode,
        rid: &str,
    ) -> Result<Vec<Value>, VoltsError> {
        if self.subscriptions.contains_key(&sid) {
            return Err(VoltsError::Coded {
                code: ErrorCode::BadSchema,
                message: "duplicate sid".into(),
                retryable: false,
            });
        }
        if self.subscriptions.len() >= 128 {
            return Err(VoltsError::Coded {
                code: ErrorCode::NoSpace,
                message: "subscription limit".into(),
                retryable: true,
            });
        }
        let epoch = 1u32;
        let mut frames = vec![json!({
            "op": "ACCEPTED",
            "rid": rid,
            "sid": sid,
            "epoch": epoch,
            "topicId": self.topic_id,
            "generation": self.generation,
            "partitions": [0]
        })];

        let mut def = SubscriptionDef {
            sid: sid.clone(),
            epoch,
            filter: filter.clone(),
            dseq: 1,
            ended: false,
            delivery: delivery.clone(),
            conflation: ConflationEngine::new(delivery),
            conflation_clock_ms: 0,
        };

        let cut = self.state.committed_offset();
        let begin_dseq = def.dseq;
        frames.push(json!({
            "op": "SNAPSHOT_BEGIN",
            "sid": sid,
            "epoch": epoch,
            "dseq": begin_dseq.to_string(),
            "cut": { "0": cut.to_string() }
        }));
        def.dseq += 1;

        let visible = self.state.visible_rows(&filter);
        if !visible.is_empty() {
            let rows_dseq = def.dseq;
            let rows: Vec<Value> = visible
                .iter()
                .map(|row| {
                    row_to_wire(
                        row,
                        self.state.version_of(&row.key).unwrap_or(0),
                        self.payloads.get(&row.key),
                    )
                })
                .collect();
            frames.push(json!({
                "op": "ROWS",
                "sid": sid,
                "epoch": epoch,
                "dseq": rows_dseq.to_string(),
                "rows": rows
            }));
            def.dseq += 1;
        }

        let end_dseq = def.dseq;
        frames.push(json!({
            "op": "SNAPSHOT_END",
            "sid": sid,
            "epoch": epoch,
            "dseq": end_dseq.to_string(),
            "cut": { "0": cut.to_string() },
            "count": visible.len().to_string()
        }));
        def.dseq += 1;

        self.subscriptions.insert(sid.clone(), def);
        self.rebuild_router();
        self.counters
            .eligible
            .fetch_add(frames.len() as u64, std::sync::atomic::Ordering::Relaxed);
        Ok(frames)
    }

    pub fn unsubscribe(&mut self, sid: &str, epoch: u32) -> Result<Option<Value>, VoltsError> {
        let Some(def) = self.subscriptions.get_mut(sid) else {
            return Ok(None);
        };
        if def.epoch != epoch {
            return Err(VoltsError::Coded {
                code: ErrorCode::PlanChanged,
                message: "epoch mismatch".into(),
                retryable: false,
            });
        }
        def.ended = true;
        let frame = json!({
            "op": "END",
            "sid": sid,
            "epoch": epoch
        });
        self.subscriptions.remove(sid);
        self.rebuild_router();
        self.unregister_delivery(sid);
        Ok(Some(frame))
    }

    pub fn publish(
        &mut self,
        key: String,
        data: Option<Value>,
        delete: bool,
        expected_version: Option<u64>,
        rid: &str,
    ) -> Result<Value, VoltsError> {
        self.counters
            .received
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.pending_publish_data = data.clone();
        let mutation = if delete {
            if let Some(expected) = expected_version {
                StateMutation::DeleteIf {
                    key: key.clone(),
                    expected_version: Some(expected),
                }
            } else {
                StateMutation::Delete { key: key.clone() }
            }
        } else {
            let data = data.ok_or_else(|| VoltsError::Coded {
                code: ErrorCode::BadSchema,
                message: "missing data".into(),
                retryable: false,
            })?;
            let row = order_from_json(&key, &data)?;
            if let Some(expected) = expected_version {
                StateMutation::ReplaceIf {
                    row,
                    expected_version: Some(expected),
                }
            } else {
                StateMutation::Replace(row)
            }
        };

        let offset = self.state.committed_offset() + 1;
        if self.state.has_applied_offset(offset) {
            self.counters
                .deduplicated
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Ok(json!({
                "op": "ACK",
                "rid": rid,
                "level": "APPLIED",
                "offset": offset.to_string()
            }));
        }

        self.commit_mutation(offset, mutation, rid)
    }

    pub fn patch(
        &mut self,
        key: String,
        base_version: u64,
        ops: Vec<PatchOp>,
        expected_version: Option<u64>,
        rid: &str,
    ) -> Result<Value, VoltsError> {
        self.counters
            .received
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mutation = if let Some(expected) = expected_version {
            StateMutation::PatchIf {
                key: key.clone(),
                base_version,
                expected_version: Some(expected),
                ops,
            }
        } else {
            StateMutation::Patch {
                key,
                base_version,
                ops,
            }
        };
        let offset = self.state.committed_offset() + 1;
        self.commit_mutation(offset, mutation, rid)
    }

    fn commit_mutation(
        &mut self,
        offset: u64,
        mutation: StateMutation,
        rid: &str,
    ) -> Result<Value, VoltsError> {
        if self.state.has_applied_offset(offset) {
            self.counters
                .deduplicated
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Ok(json!({
                "op": "ACK",
                "rid": rid,
                "level": "APPLIED",
                "offset": offset.to_string()
            }));
        }

        let prepared = match self.state.inner().try_prepare(&mutation)? {
            Some(p) => p,
            None => {
                return Ok(json!({
                    "op": "ACK",
                    "rid": rid,
                    "level": if matches!(mutation, StateMutation::ReplaceIf { .. } | StateMutation::DeleteIf { .. } | StateMutation::Patch { .. } | StateMutation::PatchIf { .. }) {
                        "REJECTED"
                    } else {
                        "UNCHANGED"
                    },
                    "offset": self.state.committed_offset().to_string()
                }));
            }
        };

        if let Some(lane) = &self.durable {
            let seq = lane.producer_seq.fetch_add(1, Ordering::Relaxed);
            let now = DurableLane::now_ns();
            let mut part = lane.partition.lock().expect("partition");
            part.durable_write(mutation.clone(), "broker", 1, seq, now, now)
                .map_err(|e| VoltsError::Coded {
                    code: ErrorCode::Busy,
                    message: format!("durable write: {e}"),
                    retryable: true,
                })?;
        }

        if let Some(key) = mutation.key() {
            match &mutation {
                StateMutation::Delete { .. } | StateMutation::DeleteIf { .. } => {
                    self.payloads.remove(key);
                }
                _ => {
                    if let Some(data) = &self.pending_publish_data {
                        merge_payload_entry(&mut self.payloads, key, data);
                    }
                }
            }
        }

        let row_hint = mutation_row_hint(&mutation, &self.pending_publish_data);
        if let Some(row) = row_hint.as_ref() {
            let frame = self
                .fast_lane
                .route_json_payload(&row.key, &row.region, &row.status);
            let _ = frame.field_offsets();
        }

        let mut outbound = Vec::new();
        let mut candidate_sids = std::collections::HashSet::new();
        if let Some(row) = row_hint.as_ref() {
            for sid in self.router.eligible_sids(row) {
                candidate_sids.insert(sid.to_string());
            }
        }
        if let Some(key) = mutation.key() {
            if let Some(before) = self.state.row(key) {
                for sid in self.router.eligible_sids(before) {
                    candidate_sids.insert(sid.to_string());
                }
            }
        }

        for (sid, def) in self.subscriptions.iter_mut() {
            if def.ended {
                continue;
            }
            if sid.starts_with("view:") {
                continue;
            }
            if !def.filter.is_match_all() {
                let mut relevant = candidate_sids.contains(sid.as_str());
                if !relevant {
                    if let Some(key) = mutation.key() {
                        if let Some(before) = self.state.row(key) {
                            relevant |= def.filter.matches(before);
                        }
                    }
                    if let Some(row) = row_hint.as_ref() {
                        relevant |= def.filter.matches(row);
                    }
                }
                if !relevant {
                    continue;
                }
            }
            let transitions = transitions_for_mutation(&self.state, &def.filter, offset, &mutation);
            for t in transitions {
                self.counters
                    .eligible
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let emitted = def.conflation.observe(def.conflation_clock_ms, t.clone());
                for et in emitted {
                    let frame = transition_to_frame(
                        sid,
                        def.epoch,
                        def.dseq,
                        &et,
                        &self.payloads,
                        &self.state,
                    );
                    def.dseq += 1;
                    outbound.push((sid.clone(), frame));
                }
            }
            let progress = json!({
                "op": "PROGRESS",
                "sid": sid,
                "epoch": def.epoch,
                "dseq": def.dseq.to_string(),
                "through": { "0": offset.to_string() }
            });
            def.dseq += 1;
            outbound.push((sid.clone(), progress));
        }
        for (sid, frame) in outbound {
            self.enqueue(&sid, frame);
        }

        self.state.inner_mut().apply_prepared(offset, prepared);
        self.volatile_log.append(offset, mutation.clone());

        if let (Some(row), Some(data)) = (row_hint.as_ref(), self.pending_publish_data.take()) {
            let trade = trade_from_publish(&row.key, &data, row);
            if self.live_views.apply_order(offset, trade).is_ok() {
                self.fan_out_live_views(offset);
            }
        }
        self.counters
            .committed
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.counters
            .allocation
            .record_allocation(mutation.key().map(|k| k.len() as u64).unwrap_or(0));

        Ok(json!({
            "op": "ACK",
            "rid": rid,
            "level": "APPLIED",
            "offset": offset.to_string()
        }))
    }
}

fn order_from_json(key: &str, data: &Value) -> Result<OrderRow, VoltsError> {
    let region = data
        .get("region")
        .and_then(|v| v.as_str())
        .unwrap_or("EMEA")
        .to_string();
    let status = data
        .get("status")
        .and_then(|v| v.as_str())
        .unwrap_or("WORKING")
        .to_string();
    let filled = data
        .get("filled")
        .and_then(|v| v.as_str())
        .and_then(|s| s.parse().ok())
        .or_else(|| data.get("filled").and_then(|v| v.as_i64()));
    if key.is_empty() {
        return Err(VoltsError::Coded {
            code: ErrorCode::BadSchema,
            message: "missing key".into(),
            retryable: false,
        });
    }
    Ok(OrderRow {
        key: key.to_string(),
        region,
        status,
        filled,
    })
}

fn merge_payload_entry(payloads: &mut HashMap<String, Value>, key: &str, data: &Value) {
    let entry = payloads
        .entry(key.to_string())
        .or_insert_with(|| Value::Object(serde_json::Map::new()));
    if let (Some(dst), Some(src)) = (entry.as_object_mut(), data.as_object()) {
        for (k, v) in src {
            dst.insert(k.clone(), v.clone());
        }
    } else {
        payloads.insert(key.to_string(), data.clone());
    }
}

fn wire_data_for_key(key: &str, row: &OrderRow, filled: i64, stored: Option<&Value>) -> Value {
    let mut data = serde_json::Map::new();
    if let Some(Value::Object(obj)) = stored {
        for (k, v) in obj {
            data.insert(k.clone(), v.clone());
        }
    }
    data.insert("orderId".into(), json!(key));
    data.insert("filled".into(), json!(filled.to_string()));
    data.insert("status".into(), json!(row.status));
    data.insert("region".into(), json!(row.region));
    Value::Object(data)
}

fn row_to_wire(row: &OrderRow, version: u64, stored: Option<&Value>) -> Value {
    json!({
        "key": row.key,
        "version": version.to_string(),
        "data": wire_data_for_key(&row.key, row, row.filled_qty(), stored)
    })
}

fn transition_to_frame(
    sid: &str,
    epoch: u32,
    dseq: u64,
    t: &AppliedTransition,
    payloads: &HashMap<String, Value>,
    state: &OracleState,
) -> Value {
    match t {
        AppliedTransition::Upsert {
            key,
            version,
            filled,
            full: _,
        } => {
            let row = state.row(key).cloned().unwrap_or_else(|| OrderRow {
                key: key.clone(),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(*filled),
            });
            let data = wire_data_for_key(key, &row, *filled, payloads.get(key));
            json!({
                "op": "UPSERT",
                "sid": sid,
                "epoch": epoch,
                "dseq": dseq.to_string(),
                "p": 0,
                "offset": version.to_string(),
                "key": key,
                "version": version.to_string(),
                "data": data
            })
        }
        AppliedTransition::Remove {
            key,
            version,
            reason,
        } => {
            let reason_str = match reason {
                RemovalReason::FilterExit => "FILTER_EXIT",
                RemovalReason::Delete => "DELETE",
                RemovalReason::Expire => "EXPIRE",
            };
            json!({
                "op": "REMOVE",
                "sid": sid,
                "epoch": epoch,
                "dseq": dseq.to_string(),
                "p": 0,
                "offset": version.to_string(),
                "key": key,
                "reason": reason_str
            })
        }
    }
}

impl Engine {
    fn fan_out_live_views(&mut self, offset: u64) {
        let join_wm = self.live_views.join.published_watermark();
        let grouped_sum = self.live_views.checksum_at_cut(offset);
        let mut outbound = Vec::new();
        for (sid, def) in self.subscriptions.iter_mut() {
            if def.ended || !sid.starts_with("view:") {
                continue;
            }
            let frame = if sid.contains("join") {
                json!({
                    "op": "VIEW_JOIN",
                    "sid": sid,
                    "epoch": def.epoch,
                    "dseq": def.dseq.to_string(),
                    "watermark": join_wm.to_string(),
                    "offset": offset.to_string(),
                })
            } else {
                json!({
                    "op": "VIEW_GROUPED",
                    "sid": sid,
                    "epoch": def.epoch,
                    "dseq": def.dseq.to_string(),
                    "checksum": grouped_sum.clone(),
                    "offset": offset.to_string(),
                })
            };
            def.dseq += 1;
            outbound.push((sid.clone(), frame));
        }
        for (sid, frame) in outbound {
            self.enqueue(&sid, frame);
        }
    }
}

fn mutation_row_hint(mutation: &StateMutation, data: &Option<Value>) -> Option<OrderRow> {
    match mutation {
        StateMutation::Replace(row) | StateMutation::ReplaceIf { row, .. } => Some(row.clone()),
        StateMutation::Patch { key, .. } | StateMutation::PatchIf { key, .. } => {
            data.as_ref().map(|d| order_from_json(key, d).ok())?
        }
        StateMutation::Delete { key } | StateMutation::DeleteIf { key, .. } => Some(OrderRow {
            key: key.clone(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: None,
        }),
        StateMutation::Expire { key, .. } => Some(OrderRow {
            key: key.clone(),
            region: "EMEA".into(),
            status: "EXPIRED".into(),
            filled: None,
        }),
    }
}

fn trade_from_publish(key: &str, data: &Value, row: &OrderRow) -> TradeOrder {
    TradeOrder {
        order_key: key.to_string(),
        desk: data
            .get("desk")
            .and_then(|v| v.as_str())
            .unwrap_or("desk-1")
            .to_string(),
        currency: data
            .get("currency")
            .and_then(|v| v.as_str())
            .unwrap_or("USD")
            .to_string(),
        instrument_id: data
            .get("instrument_id")
            .and_then(|v| v.as_str())
            .unwrap_or("INS-DEFAULT")
            .to_string(),
        quantity: data
            .get("quantity")
            .and_then(|v| v.as_i64())
            .unwrap_or_else(|| row.filled_qty()),
        deleted: false,
    }
}

pub type SharedEngine = Arc<tokio::sync::RwLock<Engine>>;
