//! Session-local JSON extensions. Only explicitly negotiated operations enter this path.
use super::*;
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tokio::time::timeout_at;

mod aggregate;
#[cfg(feature = "native-codecs")]
mod codecs;
mod derived;
mod history;
pub(crate) mod index;
mod live;
pub(crate) mod plan;
mod queue;
pub(in crate::server) mod rpc;
mod top;
mod transaction;
use crate::metrics::QueryCounters;
use plan::Bound;
pub(crate) fn row_predicate(ast: &Value) -> Result<crate::read_fields::Visibility, String> {
    let bound = Bound::new(&json!({"filter":ast})).map_err(|_| "invalid operator row predicate")?;
    Ok(Arc::new(move |value| bound.matches(value)))
}
use std::sync::atomic::Ordering::Relaxed;

struct Scan<'a> {
    metrics: &'a QueryCounters,
    examined: u64,
    bytes: usize,
}

impl Drop for Scan<'_> {
    fn drop(&mut self) {
        self.metrics.scanned.fetch_add(self.examined, Relaxed);
        self.metrics
            .scan_bytes
            .fetch_add(self.bytes as u64, Relaxed);
    }
}

const READ: &str = "dx_read_v1";
const HISTORY: &str = "dx_history_v1";
const QUERY: &str = "dx_query_v1";
pub(crate) const MAX_ROWS: usize = 100_000;
const MAX_BYTES: usize = 32 * 1024 * 1024;
const MAX_KEYS: usize = 256;
type Fault = &'static str;
const BAD: Fault = "BAD_SCHEMA";
const BUDGET: Fault = "QUERY_BUDGET_EXCEEDED";
const EXPIRED: Fault = "CURSOR_EXPIRED";
const INVALID: Fault = "CURSOR_MISMATCH";

pub(super) fn capability(op: &str) -> Option<&'static str> {
    match op {
        "ENQUEUE" | "CLAIM" | "COMPLETE" | "RELEASE" | "EXTEND_LEASE" => Some(queue::CAP),
        "TRANSACT" => Some(transaction::CAP),
        "GET" | "GET_MANY" | "COUNT" | "DESCRIBE_TOPIC" => Some(READ),
        "QUERY_AS_OF" => Some(HISTORY),
        "QUERY" | "QUERY_NEXT" | "QUERY_CANCEL" | "EXPLAIN_QUERY" => Some(QUERY),
        "SUBSCRIBE_QUERY" | "MODIFY_QUERY" => Some(live::LIVE),
        "MODIFY_VIEWPORT" => Some(live::VIEW),
        "SUBSCRIBE_CHANGES" => Some(live::FEED),
        "SUBSCRIBE_AGGREGATE" => Some(live::AGG),
        "SUBSCRIBE_JOIN" => Some(live::JOIN),
        "SUBSCRIBE_WINDOW" => Some(live::WINDOW),
        "REQUEST" | "RESPOND" | "SUBSCRIBE_REQUESTS" | "CANCEL_REQUEST" => Some(rpc::CAP),
        _ => None,
    }
}

fn ensure(ok: bool) -> Result<(), Fault> {
    if ok {
        Ok(())
    } else {
        Err(BAD)
    }
}
fn string(v: &Value, max: usize) -> Result<&str, Fault> {
    v.as_str()
        .filter(|s| !s.is_empty() && s.len() <= max)
        .ok_or(BAD)
}
fn integer(req: &Value, key: &str, default: u64, max: u64) -> Result<u64, Fault> {
    match req.get(key) {
        None => Ok(default),
        Some(v) => v.as_u64().filter(|n| (1..=max).contains(n)).ok_or(BAD),
    }
}

pub(super) fn error(rid: &str, code: Fault) -> Value {
    let retry = matches!(code, "BUSY" | "DEADLINE_EXCEEDED");
    json!({"op":"ERROR","rid":rid,"code":code,"retryable":retry,"message":code})
}

#[derive(Default)]
pub(super) struct Extensions {
    pub(super) live: live::Streams,
    pub(super) insert: bool,
    transaction: bool,
    queue: bool,
    pub(super) rpc: rpc::Endpoint,
    pub(super) rpc_enabled: bool,
    read: bool,
    query: bool,
    history: bool,
    pub(super) desk: crate::desk_performance::DeskNegotiation,
    pub(super) jobs: tokio::task::JoinSet<Completed>,
    active: HashMap<String, tokio::task::AbortHandle>,
    pages: HashMap<String, Page>,
}

pub(super) struct Completed {
    rid: String,
    topic: String,
    revision: u64,
    result: Result<Output, Fault>,
}
enum Output {
    Reply(Value),
    Rows(Page),
}
impl Drop for Page {
    fn drop(&mut self) {
        if let Some(metrics) = &self.metrics {
            metrics
                .cursor_bytes
                .fetch_sub(self.retained as u64, Relaxed);
        }
    }
}
struct Page {
    retained: usize,
    metrics: Option<Arc<QueryCounters>>,
    id: String,
    cut: Value,
    historical: bool,
    rows: VecDeque<Value>,
    size: usize,
    expires: Instant,
    revision: u64,
}
impl Page {
    fn take(&mut self, rid: &str) -> Result<Value, Fault> {
        let mut bytes = self.cut.to_string().len() + 1024;
        let mut rows = Vec::new();
        while rows.len() < self.size {
            let Some(next) = self.rows.front() else { break };
            let cost = next.to_string().len() + 1;
            bytes += cost;
            if bytes > DEFAULT_LIMITS.max_frame_bytes {
                break;
            }
            self.retained -= cost;
            if let Some(metrics) = &self.metrics {
                metrics.cursor_bytes.fetch_sub(cost as u64, Relaxed);
            }
            rows.push(self.rows.pop_front().expect("front exists"));
        }
        if rows.is_empty() && !self.rows.is_empty() {
            return Err("TOO_LARGE");
        }
        let mut page = json!({"op":"QUERY_PAGE","rid":rid,"queryId":self.id,"cut":self.cut,"rows":rows,"done":self.rows.is_empty()});
        if self.historical {
            page["resolvedOffset"] = self.cut["offset"].clone();
            page["retentionFloor"] = json!("0");
        }
        Ok(page)
    }
}

impl Extensions {
    pub(super) fn negotiate(
        &mut self,
        offers: &[String],
        welcome: &mut Value,
        strict: bool,
        exact_history: bool,
        transactions: bool,
        queues: bool,
    ) {
        let wants = |name: &str| offers.iter().any(|s| s == name);
        if !wants("dx_extensions_v1") {
            return;
        }
        let mut versions = json!({});
        if wants("dx_conditional_insert_v1") {
            self.insert = true;
            versions["dx_conditional_insert_v1"] = json!({"version":1});
        }
        if queues && wants(queue::CAP) {
            self.queue = true;
            versions[queue::CAP] = json!({"version":1,"limits":{"maxClaim":32,"maxPayloadBytes":16384,"maxLeaseMs":300000},"receipts":["memory","journaled","local-durable"]});
        }
        if transactions && wants(transaction::CAP) {
            self.transaction = true;
            versions[transaction::CAP] = json!({"version":1,"limits":{"maxEntries":64},"receipts":["memory","journaled","local-durable"]});
        }
        if wants(rpc::CAP) {
            self.rpc_enabled = true;
            versions[rpc::CAP] = json!({"version":1,"limits":{"maxInFlight":128,"maxPayloadBytes":65536,"maxServices":8}});
        }
        if wants(READ) {
            self.read = true;
            versions[READ] =
                json!({"version":1,"limits":{"maxKeys":MAX_KEYS,"maxScanRows":MAX_ROWS}});
        }
        if wants(QUERY) {
            self.query = true;
            versions[QUERY] = json!({"version":1,"limits":{"maxPageSize":256,"maxScanRows":MAX_ROWS,"maxBytes":MAX_BYTES,"maxPending":4,"cursorTtlMs":60000}});
        }
        if self.query && wants("dx_index_v1") {
            versions["dx_index_v1"] =
                json!({"version":1,"requires":[QUERY],"operatorOnlyConfig":true});
        }
        if self.query && wants(HISTORY) {
            self.history = true;
            let positions = if exact_history {
                vec!["offset", "timestampNs"]
            } else {
                vec!["offset"]
            };
            versions[HISTORY] = json!({"version":1,"requires":[QUERY],"positions":positions,"limits":{"maxReplay":MAX_ROWS,"maxBytes":MAX_BYTES}});
        }
        for name in live::CAPS {
            if name == live::RESET {
                if wants(name) && wants(live::LIVE) {
                    self.live.enabled.insert(name);
                    versions[name] = json!({"version":1,"requires":[live::LIVE],"limits":{"maxChanges":live::MAX_CHANGES}});
                }
                continue;
            }
            if wants(name) {
                self.live.enabled.insert(name);
                versions[name] = json!({"version":1,"limits":{"maxSourceRows":live::CAP,"maxBytes":live::BYTES,"maxStreams":4}});
                if name == live::JOIN {
                    versions[name]["limits"]["maxLeftRows"] = json!(live::JOIN_ROWS);
                    versions[name]["limits"]["maxRightRows"] = json!(live::CAP);
                }
            }
        }
        if strict {
            versions["strict_receipt"] = json!({"version":1,"floor":"DURABLE"});
        }
        welcome["extensions"] = versions;
    }
    /// Default `flux.json.v1` sessions never offer `dx_extensions_v1`. Those
    /// sessions must keep the original select arms: no page timer, RPC inbox,
    /// live-query channel, or background job wait.
    pub(super) fn needs_wait(&self) -> bool {
        self.insert
            || self.transaction
            || self.queue
            || self.rpc_enabled
            || self.read
            || self.query
            || self.history
            || !self.live.enabled.is_empty()
            || !self.live.handles.is_empty()
            || !self.jobs.is_empty()
            || !self.pages.is_empty()
    }
    pub(super) fn page_timeout(&self) -> impl std::future::Future<Output = ()> + use<> {
        let nearest = self.pages.values().map(|page| page.expires).min();
        async move {
            if let Some(deadline) = nearest {
                tokio::time::sleep_until(deadline).await;
            } else {
                std::future::pending::<()>().await;
            }
        }
    }
    pub(super) fn prune(&mut self) {
        let now = Instant::now();
        self.pages.retain(|_, p| p.expires > now);
    }
    fn cancel(&mut self, id: &str) {
        if let Some(job) = self.active.remove(id) {
            job.abort()
        }
        self.pages.retain(|_, p| p.id != id);
    }
}

impl Session {
    fn dx_access(&mut self, topic: &str, rid: &str) -> Option<Value> {
        self.not_leader(rid)
            .or_else(|| self.replica_write(rid))
            .or_else(|| self.entitlement_error(Action::Subscribe, topic, rid, None))
    }
    pub(super) async fn dx_dispatch(&mut self, req: Value, cap: &str) {
        let rid = req["rid"].as_str().unwrap_or_default().to_owned();
        if let Err(code) = self.dx_start(&rid, req, cap).await {
            self.feed_value(&error(&rid, code)).await;
        }
    }

    async fn dx_start(&mut self, rid: &str, req: Value, cap: &str) -> Result<(), Fault> {
        ensure(!rid.is_empty() && rid.len() <= 128)?;
        if cap == queue::CAP && self.dx.queue {
            return self.dx_queue(req, rid).await;
        }
        if cap == transaction::CAP && self.dx.transaction {
            return self.dx_transaction(req, rid).await;
        }
        if cap == rpc::CAP && self.dx.rpc_enabled {
            return self.dx_rpc(&req, rid).await;
        }
        if self.dx.live.enabled.contains(cap) {
            return self.dx_subscribe(req, rid, cap).await;
        }
        if !(if cap == READ {
            self.dx.read
        } else if cap == HISTORY {
            self.dx.history
        } else {
            cap == QUERY && self.dx.query
        }) {
            return Err("UNSUPPORTED_CAPABILITY");
        }
        self.dx.prune();
        let op = req["op"].as_str().ok_or(BAD)?;
        check_request(&req, op)?;
        let deadline =
            Instant::now() + Duration::from_millis(integer(&req, "deadlineMs", 2000, 10000)?);
        if self.dx.active.contains_key(rid) || self.dx.pages.values().any(|page| page.id == rid) {
            return Err("DUPLICATE_REQUEST");
        }
        if op == "QUERY_CANCEL" {
            let id = string(&req["queryId"], 128)?;
            let pending = self.dx.active.contains_key(id);
            self.dx.cancel(id);
            if pending {
                self.feed_value(&error(id, "CANCELED")).await;
            }
            self.feed_value(&json!({"op":"ACK","rid":rid,"queryId":id}))
                .await;
            return Ok(());
        }
        if op == "QUERY_NEXT" {
            let cursor = string(&req["cursor"], 4096)?;
            let page = self.dx.pages.remove(cursor).ok_or(INVALID)?;
            let topic = page.cut["topic"].as_str().ok_or(INVALID)?.to_owned();
            if let Some(err) = self.dx_access(&topic, rid) {
                self.feed_value(&err).await;
                return Ok(());
            }
            #[cfg(feature = "native-codecs")]
            if let Some(native) = self.state.topics.native_topic(&topic) {
                if page.cut["generation"] != format!("g{}", native.layout.generation())
                    || page.revision != self.state.auth.revision()
                {
                    return Err(EXPIRED);
                }
                return self.dx_page(rid, page).await;
            }
            let engine = self.state.topics.existing(Some(&topic)).ok_or(EXPIRED)?;
            let owner = timeout_at(deadline, engine.read())
                .await
                .map_err(|_| "DEADLINE_EXCEEDED")?;
            if owner.generation != page.cut["generation"]
                || page.revision != self.state.auth.revision()
            {
                return Err(EXPIRED);
            }
            drop(owner);
            return self.dx_page(rid, page).await;
        }
        let topic = string(&req["topic"], 128)?.to_owned();
        if let Some(err) = self.dx_access(&topic, rid) {
            self.feed_value(&err).await;
            return Ok(());
        }
        #[cfg(feature = "native-codecs")]
        if let Some(binding) = self.state.topics.native_topic(&topic).cloned() {
            return self.dx_native_start(rid, req, binding, deadline);
        }
        let engine = self
            .state
            .topics
            .open_known(&topic)
            .await
            .map_err(|_| "TOPIC_UNAVAILABLE")?
            .ok_or("TOPIC_NOT_FOUND")?;
        if self.dx.jobs.len() + self.dx.pages.len() >= 4 {
            return Err("BUSY");
        }
        let revision = self.state.auth.revision();
        let id = rid.to_owned();
        let scope = if op == "EXPLAIN_QUERY" {
            let tenant = self
                .state
                .auth
                .tenant_for(self.cred.as_ref())
                .map_err(|_| "NOT_ENTITLED")?;
            Some((
                tenant,
                self.cred.as_ref().map(|cred| cred.principal.clone()),
            ))
        } else {
            None
        };
        let allow = self.visible_fields(&topic);
        let metrics = self.state.counters.queries.clone();
        let task = self.dx.jobs.spawn(async move {
            let result = timeout_at(
                deadline,
                execute(&req, &engine, revision, scope, &metrics, allow.as_ref()),
            )
            .await
            .unwrap_or(Err("DEADLINE_EXCEEDED"));
            match &result {
                Err("DEADLINE_EXCEEDED") => {
                    metrics.expired.fetch_add(1, Relaxed);
                }
                Err(BUDGET) => {
                    metrics.over_budget.fetch_add(1, Relaxed);
                }
                _ => {}
            }
            Completed {
                rid: id,
                topic,
                revision,
                result,
            }
        });
        self.dx.active.insert(rid.into(), task);
        Ok(())
    }

    pub(super) async fn dx_finish(
        &mut self,
        done: Result<(tokio::task::Id, Completed), tokio::task::JoinError>,
    ) {
        let (id, completed) = match done {
            Ok(result) => result,
            Err(err) => {
                if let Some((rid, _)) = self
                    .dx
                    .active
                    .iter()
                    .find(|(_, task)| task.id() == err.id())
                {
                    let rid = rid.clone();
                    self.dx.active.remove(&rid);
                    self.feed_value(&error(&rid, "INTERNAL")).await;
                }
                return;
            }
        };
        let Completed {
            rid,
            topic,
            revision,
            result,
        } = completed;
        if !self.dx.active.get(&rid).is_some_and(|task| task.id() == id) {
            return;
        }
        self.dx.active.remove(&rid);
        if let Some(err) = self.dx_access(&topic, &rid) {
            self.feed_value(&err).await;
            return;
        }
        if self.state.auth.revision() != revision {
            self.feed_value(&error(&rid, "POLICY_CHANGED")).await;
            return;
        }
        let reply = match result {
            Ok(Output::Rows(page)) => {
                if let Err(code) = self.dx_page(&rid, page).await {
                    self.feed_value(&error(&rid, code)).await;
                }
                return;
            }
            Ok(Output::Reply(reply)) => reply,
            Err(code) => error(&rid, code),
        };
        if reply.to_string().len() > DEFAULT_LIMITS.max_frame_bytes {
            self.feed_value(&error(&rid, "TOO_LARGE")).await
        } else {
            self.feed_value(&reply).await
        }
    }

    async fn dx_page(&mut self, rid: &str, mut page: Page) -> Result<(), Fault> {
        if page.expires <= Instant::now() {
            return Err(EXPIRED);
        }
        let mut reply = page.take(rid)?;
        if !page.rows.is_empty() {
            if page.metrics.is_none() {
                let metrics = self.state.counters.queries.clone();
                metrics
                    .cursor_bytes
                    .fetch_add(page.retained as u64, Relaxed);
                page.metrics = Some(metrics);
            }
            let cursor = Uuid::new_v4().to_string();
            self.dx.pages.insert(cursor.clone(), page);
            reply["cursor"] = json!(cursor);
        }
        self.feed_value(&reply).await;
        Ok(())
    }
}

fn description(rid: &Value, topic: &str, cut: &Value, schema: &Value, durable: bool) -> Value {
    json!({"op":"TOPIC_DESCRIPTION","rid":rid,"topic":topic,"generation":cut["generation"],"cut":cut,
        "schemaId":schema["schemaId"],"schemaVersion":schema["schemaVersion"],"schemaHash":schema["schemaHash"],
        "keyField":schema["key"],"mode":if durable{"journaled"}else{"memory"},
        "actions":["subscribe"],"limits":{"maxKeys":MAX_KEYS,"maxScanRows":MAX_ROWS},
        "guarantees":if durable{vec!["memory","journaled","local-durable"]}else{vec!["memory"]}})
}

fn check_request(req: &Value, op: &str) -> Result<(), Fault> {
    let (required, optional): (&[&str], &[&str]) = match op {
        "GET" => (&["topic", "key"], &["minPosition", "deadlineMs"]),
        "GET_MANY" => (&["topic", "keys"], &["minPosition", "deadlineMs"]),
        "COUNT" => (&["topic"], &["filter", "params", "deadlineMs"]),
        "DESCRIBE_TOPIC" => (&["topic"], &[]),
        "QUERY_AS_OF" => (
            &["topic", "plan", "asOf"],
            &["params", "deadlineMs", "pageSize"],
        ),
        "QUERY" => (&["topic", "plan"], &["params", "deadlineMs", "pageSize"]),
        "EXPLAIN_QUERY" => (&["topic", "plan"], &["params", "deadlineMs"]),
        "QUERY_NEXT" => (&["cursor"], &["deadlineMs"]),
        "QUERY_CANCEL" => (&["queryId"], &[]),
        _ => return Err(BAD),
    };
    if op == "QUERY_NEXT"
        && [
            "topic",
            "generation",
            "plan",
            "params",
            "filter",
            "pageSize",
        ]
        .iter()
        .any(|&name| req.get(name).is_some())
    {
        return Err(INVALID);
    }
    ensure(required.iter().all(|&k| req.get(k).is_some()))?;
    ensure(req.as_object().ok_or(BAD)?.keys().all(|k| {
        matches!(k.as_str(), "op" | "rid")
            || required.contains(&k.as_str())
            || optional.contains(&k.as_str())
    }))?;
    // Reject malformed and over-limit key lists before reserving query work or
    // waiting for the topic owner. The executor receives a prevalidated frame.
    if op == "GET_MANY" {
        let keys = req["keys"].as_array().ok_or(BAD)?;
        ensure((1..=MAX_KEYS).contains(&keys.len()))?;
        for key in keys {
            string(key, 256)?;
        }
    }
    if let Some(p) = req.get("minPosition") {
        ensure(
            p.as_object().is_some_and(|o| o.len() == 4)
                && p["topic"] == req["topic"]
                && p["partition"] == "0",
        )?;
        string(&p["generation"], 128)?;
        let offset = string(&p["offset"], 20)?;
        ensure(offset.parse::<u64>().is_ok_and(|v| v.to_string() == offset))?;
    }
    Ok(())
}

#[derive(Clone)]
struct Row {
    key: String,
    version: u64,
    data: Arc<Value>,
}
impl Scan<'_> {
    fn capture(&mut self, owner: &Engine, key: &str) -> Result<Option<Row>, Fault> {
        let result = capture(owner, key, &mut self.bytes);
        if !matches!(result, Ok(None)) {
            self.examined += 1;
        }
        result
    }
}

fn capture(owner: &Engine, key: &str, bytes: &mut usize) -> Result<Option<Row>, Fault> {
    if owner.state.row(key).is_none() {
        return Ok(None);
    }
    let (data, size) = owner.dx_document(key).ok_or(BAD)?;
    *bytes += size + key.len() + 96;
    if *bytes > MAX_BYTES {
        return Err(BUDGET);
    }
    Ok(Some(Row {
        key: key.into(),
        version: owner.state.version_of(key).ok_or(BAD)?,
        data,
    }))
}

fn position(owner: &Engine, topic: &str) -> Value {
    json!({"topic":topic,"generation":owner.generation,"partition":"0","offset":owner.committed_offset().to_string()})
}

async fn execute(
    req: &Value,
    engine: &SharedEngine,
    revision: u64,
    scope: Option<(String, Option<String>)>,
    metrics: &QueryCounters,
    allow: Option<&crate::read_fields::Allowed>,
) -> Result<Output, Fault> {
    let rid = &req["rid"];
    let topic = req["topic"].as_str().ok_or(BAD)?;
    let op = req["op"].as_str().ok_or(BAD)?;
    let page_size = integer(req, "pageSize", 128, 256)? as usize;
    let mut plan = Bound::new(req)?;
    if let Some(fields) = allow {
        if op == "EXPLAIN_QUERY" && fields.visible.is_some() {
            return Err("NOT_ENTITLED");
        }
        plan.restrict(fields)?;
    }
    let keys = match op {
        "GET" => vec![string(&req["key"], 256)?],
        "GET_MANY" => {
            let keys = req["keys"].as_array().ok_or(BAD)?;
            keys.iter()
                .map(|k| string(k, 256))
                .collect::<Result<Vec<_>, _>>()?
        }
        _ => vec![],
    };
    let min = req["minPosition"]
        .get("offset")
        .and_then(Value::as_str)
        .and_then(|v| v.parse::<u64>().ok());
    let owner = loop {
        let owner = engine.read().await;
        if let Some(offset) = min {
            if req["minPosition"]["generation"] != owner.generation {
                return Err("GENERATION_MISMATCH");
            }
            if owner.committed_offset() < offset {
                drop(owner);
                tokio::time::sleep(Duration::from_millis(5)).await;
                continue;
            }
        }
        break owner;
    };
    if let Some(schema) = owner.topic_schema.as_deref() {
        plan.check_fields(schema)?;
    }
    let cut = position(&owner, topic);
    let mut scan = Scan {
        metrics,
        examined: 0,
        bytes: 0,
    };
    if !keys.is_empty() {
        let mut images = Vec::with_capacity(keys.len());
        for key in keys {
            let row = scan.capture(&owner, key)?.filter(|r| plan.matches(&r.data));
            if scan.bytes > DEFAULT_LIMITS.max_frame_bytes {
                return Err("TOO_LARGE");
            }
            images.push((key, row));
        }
        drop(owner);
        let mut items = images.into_iter().map(|(key, row)| match row {
            Some(row) => json!({"key":key,"found":true,"row":plan.project(row)}),
            None => json!({"key":key,"found":false}),
        });
        let mut reply = json!({"topic":topic,"generation":cut["generation"],"cut":cut,"rid":rid});
        if op == "GET" {
            reply["op"] = json!("GET_RESULT");
            reply
                .as_object_mut()
                .unwrap()
                .extend(items.next().unwrap().as_object().unwrap().clone());
        } else {
            reply["op"] = json!("GET_MANY_RESULT");
            reply["items"] = Value::Array(items.collect());
        }
        return Ok(Output::Reply(reply));
    }
    if op == "DESCRIBE_TOPIC" {
        let durable = owner.durable_lane().is_some();
        let schema = owner
            .topic_schema
            .as_deref()
            .map(|s| s.describe())
            .unwrap_or_default();
        drop(owner);
        return Ok(Output::Reply(description(
            &req["rid"],
            topic,
            &cut,
            &schema,
            durable,
        )));
    }
    let key_field = owner
        .topic_schema
        .as_ref()
        .map_or("orderId", |schema| schema.manifest().key.as_str());
    let primary_key = plan.primary_key(key_field);
    if op == "EXPLAIN_QUERY" {
        let indexes = owner.query_indexes.as_deref();
        let head = owner.committed_offset();
        let primary = primary_key.map(|key| usize::from(owner.state.row(key).is_some()));
        let selected = indexes
            .filter(|_| primary.is_none())
            .and_then(|c| c.lookup(&plan, head, 4096))
            .map(|(name, keys)| (name.to_owned(), keys.len()));
        let progress =
            indexes.and_then(|c| c.explain(&plan, head, selected.as_ref().map(|s| s.0.as_str())));
        let (strategy, reason) = if primary.is_some() {
            ("primary", "exact owner key with residual filter")
        } else if selected.is_some() {
            ("index", "bounded scalar index with residual filter")
        } else {
            ("scan", "bounded primary table scan")
        };
        let schema_hash = owner
            .topic_schema
            .as_deref()
            .map(|schema| schema.hash().to_owned());
        drop(owner);
        use sha2::{Digest, Sha256};
        // Encode defaults and the bound AST explicitly. Object order, request ID,
        // deadlines and caller-chosen parameter names do not change a plan.
        let fingerprint = json!([
            2,
            topic,
            scope,
            revision,
            schema_hash,
            plan.canonical(),
            strategy,
            selected.as_ref().map(|s| &s.0)
        ]);
        let hash = hex::encode(Sha256::digest(fingerprint.to_string()));
        return Ok(Output::Reply(
            json!({"op":"QUERY_EXPLAIN","rid":rid,"planHash":hash,"strategy":strategy,"index":progress,"candidateRows":primary.or_else(||selected.map(|s|s.1)),"budget":{"rows":MAX_ROWS,"bytes":MAX_BYTES},"reason":reason,"warnings":[],"sourceWatermark":cut}),
        ));
    }
    if op == "COUNT"
        && req.get("filter").is_none()
        && allow.is_none_or(|fields| fields.visible.is_none())
    {
        let count = owner.sow_len();
        drop(owner);
        return Ok(Output::Reply(count_result(rid, topic, cut, count)));
    }
    if op == "QUERY_AS_OF" {
        let mut cut = cut;
        let at = &req["asOf"];
        ensure(at.as_object().is_some_and(|o| o.len() == 2))?;
        if string(&at["generation"], 128)? != owner.generation {
            return Err("GENERATION_MISMATCH");
        }
        let offset = if let Some(ts) = at.get("timestampNs") {
            let text = string(ts, 21)?;
            let digits = text.strip_prefix('-').unwrap_or(text);
            ensure((1..=20).contains(&digits.len()) && digits.bytes().all(|n| n.is_ascii_digit()))?;
            let ns = digits.parse::<u64>().map_err(|_| BAD)?;
            let instant = if text.starts_with('-') { 0 } else { ns };
            owner.exact_cut_at(instant).ok_or("HISTORY_UNAVAILABLE")?
        } else {
            let text = string(&at["offset"], 20)?;
            let offset = text.parse::<u64>().map_err(|_| BAD)?;
            ensure(offset.to_string() == text)?;
            offset
        };
        if offset > owner.committed_offset() {
            return Err("FUTURE_OFFSET");
        }
        if owner
            .transaction_at(offset)
            .is_some_and(|(_, end, _)| offset < end)
        {
            return Err("NOT_COMMIT_BOUNDARY");
        }
        cut["offset"] = json!(offset.to_string());
        drop(owner);
        let rows = reconstruct(engine, &cut, offset, &plan, &mut scan).await?;
        return page(rows, &plan, rid, cut, page_size, revision, true).await;
    }
    let mut candidates = if let Some(key) = primary_key {
        Some(
            owner
                .state
                .row(key)
                .map(|_| key.to_owned())
                .into_iter()
                .collect::<Vec<_>>(),
        )
    } else {
        owner.query_indexes.as_ref().and_then(|c| {
            c.lookup(&plan, owner.committed_offset(), 4096)
                .map(|(_, keys)| keys)
        })
    };
    let total = candidates
        .as_ref()
        .map_or_else(|| owner.sow_len(), Vec::len);
    if total > MAX_ROWS {
        return Err(BUDGET);
    }
    drop(owner);
    if let Some(keys) = &mut candidates {
        // Queries with no explicit sort have the same default primary-key order as a scan.
        keys.sort_unstable();
    }
    let mut rows = top::Best::new(&plan);
    let mut count = 0;
    let mut last = None;
    let mut examined = 0;
    while examined < total {
        let owner = engine.read().await;
        if position(&owner, topic) != cut {
            return Err("BUSY");
        }
        let mut batch = Vec::with_capacity(128);
        if let Some(keys) = &candidates {
            for key in keys.iter().skip(examined).take(128) {
                batch.push(scan.capture(&owner, key)?.ok_or(BAD)?);
            }
        } else {
            let range = (
                last.take()
                    .map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded),
                std::ops::Bound::Unbounded,
            );

            for (key, _) in owner
                .state
                .inner()
                .primary
                .range::<String, _>(range)
                .take(128)
            {
                let row = scan.capture(&owner, key)?.ok_or(BAD)?;
                batch.push(row);
            }
        }
        drop(owner);
        last = Some(batch.last().ok_or(BUDGET)?.key.clone());
        examined += batch.len();
        for row in batch {
            if plan.matches(&row.data) {
                count += 1;
                if op == "QUERY" {
                    rows.offer(row);
                }
            }
        }
        tokio::task::yield_now().await;
    }
    if op == "COUNT" {
        return Ok(Output::Reply(count_result(rid, topic, cut, count)));
    }
    page(
        rows.finish().await,
        &plan,
        rid,
        cut,
        page_size,
        revision,
        false,
    )
    .await
}

/// Only the complete retained prefix proves the absence of a key. Refuse a gap
/// even if the remaining entries happen to match every requested predicate.
async fn reconstruct(
    engine: &SharedEngine,
    cut: &Value,
    offset: u64,
    plan: &Bound,
    scan: &mut Scan<'_>,
) -> Result<Vec<Row>, Fault> {
    use std::collections::BTreeMap;
    const UNAVAILABLE: Fault = "HISTORY_UNAVAILABLE";
    let lane = {
        let owner = engine.read().await;
        owner
            .durable_lane()
            .filter(|_| offset > 0 && owner.volatile_log.get(1).is_none())
            .cloned()
    };
    let state = if let Some(lane) = lane {
        let rows = history::restore(lane.clone(), offset, scan).await?;
        let owner = engine.read().await;
        if owner.generation != cut["generation"]
            || owner.committed_offset() < offset
            || !owner
                .durable_lane()
                .is_some_and(|live| Arc::ptr_eq(live, &lane))
        {
            return Err(UNAVAILABLE);
        }
        rows
    } else {
        if offset > MAX_ROWS as u64 {
            return Err(BUDGET);
        }
        let mut state = BTreeMap::<String, Row>::new();

        for start in (1..=offset).step_by(128) {
            let owner = engine.read().await;
            if owner.generation != cut["generation"] || owner.committed_offset() < offset {
                return Err(UNAVAILABLE);
            }
            let mut batch = Vec::with_capacity(128);
            for n in start..=offset.min(start + 127) {
                let entry = owner.volatile_log.get(n).ok_or(UNAVAILABLE)?;
                let key = entry.mutation.key().ok_or(UNAVAILABLE)?;
                scan.examined += 1;
                scan.bytes += key.len() + entry.payload.as_ref().map_or(0, |text| text.len()) + 192;
                if scan.bytes > MAX_BYTES {
                    return Err(BUDGET);
                }
                batch.push(entry.clone());
            }
            drop(owner);
            for entry in batch {
                let key = entry.mutation.key().ok_or(UNAVAILABLE)?.to_string();
                if state.get(&key).map_or(0, |r| r.version) != entry.prev_version {
                    return Err(UNAVAILABLE);
                }
                if let Some(image) = live::image(&entry)? {
                    state.insert(
                        key.clone(),
                        Row {
                            key,
                            version: entry.offset,
                            data: Arc::new(image),
                        },
                    );
                } else {
                    state.remove(&key);
                }
            }
            tokio::task::yield_now().await;
        }
        state
    };
    let mut rows = top::Best::new(plan);
    for (i, row) in state.into_values().enumerate() {
        if plan.matches(&row.data) {
            rows.offer(row);
        }
        if i % 128 == 0 {
            tokio::task::yield_now().await;
        }
    }
    Ok(rows.finish().await)
}

async fn page(
    rows: Vec<Row>,
    plan: &Bound,
    rid: &Value,
    cut: Value,
    page_size: usize,
    revision: u64,
    historical: bool,
) -> Result<Output, Fault> {
    let mut output = VecDeque::new();
    let mut size = 0;
    for row in rows {
        let item = plan.project(row);
        size += item.to_string().len() + 1;
        if size > 8 * 1024 * 1024 {
            return Err(BUDGET);
        }
        output.push_back(item);
        if output.len() % 128 == 0 {
            tokio::task::yield_now().await
        }
    }
    Ok(Output::Rows(Page {
        retained: size,
        metrics: None,
        id: rid.as_str().ok_or(BAD)?.into(),
        cut,
        historical,
        rows: output,
        size: page_size,
        revision,
        expires: Instant::now() + Duration::from_secs(60),
    }))
}

fn count_result(rid: &Value, topic: &str, cut: Value, count: usize) -> Value {
    json!({"op":"COUNT_RESULT","rid":rid,"topic":topic,"generation":cut["generation"],"cut":cut,"count":count.to_string(),"exact":true})
}

#[cfg(test)]
mod scan_tests {
    use super::*;
    use crate::engine::Engine;
    use crate::metrics::Counters;

    #[test]
    fn default_hello_keeps_extension_waits_idle() {
        let mut dx = Extensions::default();
        let mut welcome = json!({});
        dx.negotiate(
            &["snapshot".into(), "progress".into()],
            &mut welcome,
            false,
            false,
            false,
            false,
        );
        assert!(!dx.needs_wait());
        assert!(welcome.get("extensions").is_none());

        dx.negotiate(
            &["dx_extensions_v1".into(), READ.into()],
            &mut welcome,
            false,
            false,
            false,
            false,
        );
        assert!(dx.needs_wait());
    }

    #[tokio::test]
    async fn cancel_between_scan_batches_releases_all_captured_images() {
        let mut owned = Engine::new(
            "g".into(),
            "orders".into(),
            "t".into(),
            Arc::new(Counters::default()),
            512,
            1024,
            512,
        );
        for i in 0..512 {
            owned
                .publish(format!("{i:04}"), Some(json!({"qty":i})), false, None, "w")
                .unwrap();
        }
        let images = (0..512)
            .map(|i| owned.dx_document(&format!("{i:04}")).unwrap().0)
            .collect::<Vec<_>>();
        let counts = || images.iter().map(Arc::strong_count).collect::<Vec<_>>();
        let before = counts();
        let counters = QueryCounters::default();
        let owner = Arc::new(tokio::sync::RwLock::new(owned));
        let request = json!({"op":"QUERY","topic":"orders","rid":"mid","plan":{"sort":[{"field":"/qty","dir":"desc"}]}});
        {
            let mut scan = Box::pin(execute(&request, &owner, 1, None, &counters, None));
            assert!(futures_util::poll!(scan.as_mut()).is_pending());
            let during = counts();
            assert_eq!(
                during.iter().zip(&before).filter(|(a, b)| a > b).count(),
                128
            );
            // Aborting the session job drops this same future at a yield point.
        }
        assert_eq!(counts(), before);
        assert_eq!(counters.snapshot().scanned, 128);
        // Force an actual deadline during the second batch. The first batch
        // holds image references but has already released the owner read guard.
        let mut timed = Box::pin(execute(&request, &owner, 1, None, &counters, None));
        assert!(futures_util::poll!(timed.as_mut()).is_pending());
        let guard = owner.try_write().unwrap();
        assert!(tokio::time::timeout(Duration::from_millis(10), timed)
            .await
            .is_err());
        assert_eq!(counts(), before);
        assert_eq!(counters.snapshot().scanned, 256);
        drop(guard);
        let mut writer = owner.try_write().unwrap();
        let previous = writer.committed_offset();
        writer
            .publish(
                "next".into(),
                Some(json!({"qty":513})),
                false,
                None,
                "after",
            )
            .unwrap();
        assert!(writer.committed_offset() > previous);
        assert_eq!(writer.dx_document("next").unwrap().0["qty"], 513);
    }
}
