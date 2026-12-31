//! Ephemeral, broker-owned application request router. No command holds the
//! router lock across network I/O. Each accepted request reserves one terminal
//! slot before the server hands a payload to an application worker.
use super::*;
use std::{collections::VecDeque, sync::Mutex};
use tokio::sync::mpsc;

pub(super) const CAP: &str = "dx_rpc_v1";
const NO_SERVICE: Fault = "SERVICE_UNAVAILABLE";
const LATE: Fault = "DEADLINE_EXCEEDED";
const CANCELED: Fault = "CANCELED";
const BUSY: Fault = "BUSY";
const FOREIGN: Fault = "INVALID_HANDLER_TOKEN";
const POLICY: Fault = "POLICY_CHANGED";
type Tx = mpsc::Sender<Event>;

#[derive(Default)]
pub(crate) struct Router(Mutex<Directory>);
#[derive(Default)]
struct Directory {
    services: HashMap<(String, String), VecDeque<Worker>>,
    running: HashMap<String, Call>,
    bytes: usize,
}
struct Worker {
    id: String,
    sid: String,
    epoch: u32,
    credit: usize,
    tx: Tx,
    revision: u64,
}
struct Call {
    caller: String,
    target: String,
    service: String,
    sid: String,
    epoch: u32,
    correlation: String,
    rid: String,
    deadline: Instant,
    revision: u64,
    bytes: usize,
    terminal: mpsc::OwnedPermit<Event>,
}
pub(in crate::server) enum Event {
    Timer,
    Delivery {
        token: String,
        frame: Value,
        revision: u64,
    },
    Finished {
        correlation: String,
        frame: Value,
        revision: u64,
        service: String,
    },
    Cancel(Value),
}

impl Directory {
    fn finish(&mut self, token: &str, outcome: Result<(&str, Value), Fault>) {
        let Some(call) = self.running.remove(token) else {
            return;
        };
        self.bytes -= call.bytes;
        if outcome.is_err() {
            if let Some(h) = self
                .services
                .values()
                .flatten()
                .find(|w| w.id == call.target && w.sid == call.sid && w.epoch == call.epoch)
            {
                let _=h.tx.try_send(Event::Cancel(json!({"op":"REQUEST_CANCELED","sid":h.sid,"epoch":h.epoch,"correlationId":call.correlation,"handlerToken":token})));
            }
        }
        let mut frame = match outcome {
            Ok((field, payload)) => {
                let mut frame = json!({"op":"RESPONSE","rid":call.rid});
                frame[field] = payload;
                frame
            }
            Err(reason) => error(&call.rid, reason),
        };
        frame["correlationId"] = json!(call.correlation);
        call.terminal.send(Event::Finished {
            correlation: call.correlation,
            frame,
            service: call.service,
            revision: call.revision,
        });
    }

    fn close(&mut self, owner: &str, sid: Option<&str>) {
        self.services.retain(|_, handlers| {
            handlers.retain(|h| h.id != owner || sid.is_some_and(|s| h.sid != s));
            !handlers.is_empty()
        });
        let affected: Vec<_> = self
            .running
            .iter()
            .filter(|(_, c)| {
                (c.target == owner && sid.is_none_or(|s| s == c.sid))
                    || (sid.is_none() && c.caller == owner)
            })
            .map(|(k, _)| k.clone())
            .collect();
        for token in affected {
            self.finish(&token, Err(NO_SERVICE))
        }
    }

    fn admit(
        &mut self,
        caller: &Endpoint,
        req: &Value,
        tenant: String,
        service: &str,
        revision: u64,
    ) -> Result<(String, Instant), Fault> {
        let rid = string(&req["rid"], 128)?;
        let correlation = string(&req["correlationId"], 128)?;
        let ttl = integer(req, "deadlineMs", 0, 10000)?;
        ensure(ttl > 0 && req["payload"].is_object())?;
        if let Some(value) = req.get("idempotencyKey") {
            string(value, 128)?;
        }
        if caller.pending.len() >= 128 || self.running.len() >= 4096 {
            return Err(BUSY);
        }
        if caller.pending.contains_key(correlation) {
            return Err("DUPLICATE_REQUEST");
        }
        let size = req["payload"].to_string().len();
        if size > 65536 {
            return Err("TOO_LARGE");
        }
        if self.bytes + size > 16 * 1024 * 1024 {
            return Err(BUSY);
        }
        let terminal = caller.tx()?.clone().try_reserve_owned().map_err(|_| BUSY)?;
        let targets = self
            .services
            .get_mut(&(tenant, service.to_owned()))
            .ok_or(NO_SERVICE)?;
        for _ in 0..targets.len() {
            let Some(worker) = targets.pop_front() else {
                break;
            };
            if worker.revision != revision || worker.tx.is_closed() {
                continue;
            }
            let used = self
                .running
                .values()
                .filter(|job| job.target == worker.id && job.sid == worker.sid)
                .count();
            if used >= worker.credit {
                targets.push_back(worker);
                continue;
            }
            let Ok(slot) = worker.tx.clone().try_reserve_owned() else {
                targets.push_back(worker);
                continue;
            };
            let token = Uuid::new_v4().to_string();
            let deadline = Instant::now() + Duration::from_millis(ttl);
            let frame = json!({"op":"REQUEST_DELIVERY","sid":worker.sid,"epoch":worker.epoch,
                "service":service,"correlationId":correlation,"handlerToken":token,"payload":req["payload"],
                "idempotencyKey":req["idempotencyKey"],"deadlineMs":ttl});
            let call = Call {
                caller: caller.id.clone(),
                target: worker.id.clone(),
                service: service.to_owned(),
                revision,
                epoch: worker.epoch,
                sid: worker.sid.clone(),
                correlation: correlation.to_owned(),
                rid: rid.to_owned(),
                deadline,
                bytes: size,
                terminal,
            };
            self.bytes += size;
            self.running.insert(token.clone(), call);
            targets.push_back(worker);
            slot.send(Event::Delivery {
                token: token.clone(),
                frame,
                revision,
            });
            return Ok((token, deadline));
        }
        Err(BUSY)
    }
}

#[derive(Default)]
pub(in crate::server) struct Endpoint {
    id: String,
    hub: Option<Arc<Router>>,
    inbox: Option<(Tx, mpsc::Receiver<Event>)>,
    pending: HashMap<String, (String, Instant)>,
    services: HashMap<String, u32>,
    epoch: u32,
    revision: u64,
}
impl Router {
    fn lock(&self) -> std::sync::MutexGuard<'_, Directory> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}
impl Drop for Endpoint {
    fn drop(&mut self) {
        if let Some(hub) = &self.hub {
            hub.lock().close(&self.id, None)
        }
    }
}
impl Endpoint {
    pub(in crate::server) fn init(&mut self, hub: Arc<Router>, id: String, revision: u64) {
        self.hub = Some(hub);
        self.id = id;
        self.inbox = Some(mpsc::channel(256));
        self.revision = revision;
    }
    pub(in crate::server) fn owns(&self, sid: &str) -> bool {
        self.services.contains_key(sid)
    }
    pub(in crate::server) fn count(&self) -> usize {
        self.services.len()
    }
    fn tx(&self) -> Result<&Tx, Fault> {
        Ok(&self.inbox.as_ref().ok_or(NO_SERVICE)?.0)
    }
    fn router(&self) -> &Router {
        self.hub.as_ref().expect("negotiated")
    }
    pub(in crate::server) async fn receive(&mut self) -> Option<Event> {
        let rx = &mut self.inbox.as_mut()?.1;
        let deadline = self.pending.values().map(|(_, deadline)| *deadline).min();
        match deadline {
            None => rx.recv().await,
            Some(end) => {
                tokio::select! {event=rx.recv()=>event, _=tokio::time::sleep_until(end)=>Some(Event::Timer)}
            }
        }
    }
    fn expire(&mut self) {
        let now = Instant::now();
        let mut dir = self.router().lock();
        for (token, deadline) in self.pending.values() {
            if *deadline <= now {
                dir.finish(token, Err(LATE))
            }
        }
    }
    fn register(
        &mut self,
        req: &Value,
        service: &str,
        tenant: String,
        revision: u64,
    ) -> Result<Value, Fault> {
        let sid = string(&req["sid"], 128)?;
        if self.count() >= 8 {
            return Err(BUSY);
        }
        if self.owns(sid) {
            return Err("DUPLICATE_SUBSCRIPTION");
        }
        let credit = integer(req, "maxInFlight", 0, 128)? as usize;
        ensure(credit > 0)?;
        let epoch = self.epoch.checked_add(1).ok_or(BUDGET)?;
        {
            let mut hub = self.router().lock();
            if hub.services.values().map(VecDeque::len).sum::<usize>() >= 4096 {
                return Err(BUSY);
            }
            hub.services
                .entry((tenant, service.to_owned()))
                .or_default()
                .push_back(Worker {
                    id: self.id.clone(),
                    sid: sid.to_owned(),
                    epoch,
                    credit,
                    tx: self.tx()?.clone(),
                    revision,
                });
        }
        self.services.insert(sid.to_owned(), epoch);
        self.epoch = epoch;
        Ok(json!({"op":"ACCEPTED","rid":req["rid"],"sid":sid,"epoch":epoch,"maxInFlight":credit}))
    }
    fn respond(&self, req: &Value, rid: &str) -> Result<Value, Fault> {
        let token = string(&req["handlerToken"], 1024)?;
        let corr = string(&req["correlationId"], 128)?;
        let field = match (req.get("result"), req.get("error")) {
            (Some(result), None) if result.is_object() => "result",
            (None, Some(err)) => {
                string(&err["code"], 128)?;
                string(&err["message"], 1024)?;
                ensure(err.as_object().is_some_and(|map| map.len() == 2))?;
                "serviceError"
            }
            _ => return Err(BAD),
        };
        let payload = if field == "result" {
            &req["result"]
        } else {
            &req["error"]
        };
        if payload.to_string().len() > 65536 {
            return Err("TOO_LARGE");
        }
        let mut dir = self.router().lock();
        let call = dir
            .running
            .get(token)
            .filter(|c| c.target == self.id && c.correlation == corr && c.revision == self.revision)
            .ok_or(FOREIGN)?;
        if Instant::now() >= call.deadline {
            dir.finish(token, Err(LATE));
            return Err(LATE);
        }
        dir.finish(token, Ok((field, payload.clone())));
        Ok(json!({"op":"ACK","rid":rid,"correlationId":corr}))
    }
}

impl Session {
    pub(in crate::server) async fn dx_rpc_unsubscribe(&mut self, rid: &str, sid: &str, epoch: u32) {
        let endpoint = &mut self.dx.rpc;
        if endpoint.services.get(sid) != Some(&epoch) {
            self.feed_value(&error(rid, "REVISION_CONFLICT")).await;
            return;
        }
        endpoint.router().lock().close(&endpoint.id, Some(sid));
        endpoint.services.remove(sid);
        self.feed_value(&json!({"op":"END","sid":sid,"epoch":epoch,"reason":"UNSUBSCRIBED"}))
            .await;
        self.feed_value(&json!({"op":"ACK","rid":rid})).await;
    }
    pub(super) async fn dx_rpc(&mut self, req: &Value, rid: &str) -> Result<(), Fault> {
        if let Some(denial) = self.not_leader(rid).or_else(|| self.replica_write(rid)) {
            self.feed_value(&denial).await;
            return Ok(());
        }
        let revision = self.state.auth.revision();
        if revision != self.dx.rpc.revision {
            return Err(POLICY);
        }
        let tenant = self
            .state
            .auth
            .tenant_for(self.cred.as_ref())
            .map_err(|_| "DENIED")?;
        let op = req["op"].as_str().ok_or(BAD)?;
        let args: &[&str] = match op {
            "REQUEST" => &[
                "service",
                "correlationId",
                "deadlineMs",
                "payload",
                "idempotencyKey",
            ],
            "SUBSCRIBE_REQUESTS" => &["sid", "service", "maxInFlight"],
            "RESPOND" => &["correlationId", "handlerToken", "result", "error"],
            "CANCEL_REQUEST" => &["correlationId"],
            _ => return Err(BAD),
        };
        ensure(
            req.as_object()
                .ok_or(BAD)?
                .keys()
                .all(|k| matches!(k.as_str(), "op" | "rid") || args.contains(&k.as_str())),
        )?;
        let reply = match op {
            "REQUEST" | "SUBSCRIBE_REQUESTS" => {
                let service = string(&req["service"], 124)?;
                ensure(
                    service
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')),
                )?;
                let scope = format!("rpc.{service}");
                let action = if op == "REQUEST" {
                    Action::Write
                } else {
                    Action::Subscribe
                };
                if let Some(denial) = self.auth_denial(action, &scope, rid, None) {
                    self.feed_value(&denial).await;
                    return Ok(());
                }
                if op == "SUBSCRIBE_REQUESTS" {
                    let sid = string(&req["sid"], 128)?;
                    let open = self.my_sids.len()
                        + self.preparing_sids.len()
                        + self.dx.live.handles.len()
                        + self.dx.rpc.count();
                    if self.my_sids.contains(sid)
                        || self.preparing_sids.contains(sid)
                        || self.dx.live.handles.contains_key(sid)
                        || self.viewport_subs.contains(sid)
                    {
                        return Err("DUPLICATE_SUBSCRIPTION");
                    }
                    if open >= self.state.limits.limits.max_subscriptions {
                        return Err(BUSY);
                    }
                    self.dx.rpc.register(req, service, tenant, revision)?
                } else {
                    let (token, deadline) = self.state.request_router.lock().admit(
                        &self.dx.rpc,
                        req,
                        tenant,
                        service,
                        revision,
                    )?;
                    let corr = string(&req["correlationId"], 128)?;
                    self.dx
                        .rpc
                        .pending
                        .insert(corr.to_owned(), (token, deadline));
                    json!({"op":"REQUEST_ACCEPTED","rid":rid,"correlationId":corr})
                }
            }
            "RESPOND" => self.dx.rpc.respond(req, rid)?,
            "CANCEL_REQUEST" => {
                let corr = string(&req["correlationId"], 128)?;
                if let Some((token, _)) = self.dx.rpc.pending.get(corr) {
                    self.state
                        .request_router
                        .lock()
                        .finish(token, Err(CANCELED));
                }
                json!({"op":"ACK","rid":rid,"correlationId":corr})
            }
            _ => return Err(BAD),
        };
        self.feed_value(&reply).await;
        Ok(())
    }

    pub(in crate::server) async fn dx_rpc_event(&mut self, event: Event) {
        match event {
            Event::Timer => self.dx.rpc.expire(),
            Event::Delivery {
                token,
                mut frame,
                revision,
            } => {
                let sid = frame["sid"].as_str().unwrap_or_default().to_owned();
                if !self.dx.rpc.owns(&sid) {
                    return;
                }
                let scope = format!("rpc.{}", frame["service"].as_str().unwrap_or_default());
                let denied = self.state.auth.revision() != revision
                    || self
                        .auth_denial(Action::Subscribe, &scope, "", None)
                        .is_some()
                    || self.not_leader("").is_some();
                {
                    let mut dir = self.state.request_router.lock();
                    let Some(call) = dir.running.get(&token) else {
                        return;
                    };
                    if denied {
                        dir.finish(&token, Err(POLICY));
                        return;
                    }
                    let left = call
                        .deadline
                        .saturating_duration_since(Instant::now())
                        .as_millis();
                    if left == 0 {
                        dir.finish(&token, Err(LATE));
                        return;
                    }
                    frame["deadlineMs"] = json!(left);
                }
                self.feed_value(&frame).await;
            }
            Event::Finished {
                correlation,
                frame,
                revision,
                service,
            } => {
                self.dx.rpc.pending.remove(&correlation);
                let rid = frame["rid"].as_str().unwrap_or_default();
                let scope = format!("rpc.{service}");
                if revision != self.state.auth.revision()
                    || self.auth_denial(Action::Write, &scope, rid, None).is_some()
                {
                    self.feed_value(&error(rid, POLICY)).await;
                } else {
                    self.feed_value(&frame).await;
                }
            }
            Event::Cancel(frame) => {
                if frame["sid"]
                    .as_str()
                    .and_then(|sid| self.dx.rpc.services.get(sid))
                    .is_some_and(|epoch| frame["epoch"] == *epoch)
                {
                    self.feed_value(&frame).await;
                }
            }
        }
    }
}
