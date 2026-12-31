//! Operator-declared single-owner queues. WorkQueue owns scheduling, attempts,
//! expiry and dead letters. Each owner syncs its own decision log before reply.
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;
use volts_storage::queue::QueueItem;
use volts_storage::{AckOutcome, WorkQueue, WorkQueueConfig};

mod journal;
use journal::Journal;

type Fault = &'static str;
type Result<T> = std::result::Result<T, Fault>;
pub(crate) const PAYLOAD: usize = 16384;
const BUSY: &str = "BUSY";
const LOST: &str = "LEASE_LOST";
const INVALID: &str = "BAD_SCHEMA";
const UNKNOWN: &str = "OUTCOME_UNKNOWN";

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct QueueSpec {
    pub tenant: String,
    pub name: String,
    pub max_jobs: usize,
    pub max_bytes: usize,
    pub max_attempts: u32,
    pub max_lease_ms: u64,
    /// Includes completed identities so an old retry cannot create fresh work.
    pub max_identities: usize,
}

fn valid_id(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= 96
        && key
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._-:".contains(&c))
}

impl QueueSpec {
    fn valid(&self) -> bool {
        valid_id(&self.tenant)
            && valid_id(&self.name)
            && self.max_jobs > 0
            && self.max_identities >= self.max_jobs
            && self.max_identities <= 50_000
            && (1..=64 * 1024 * 1024).contains(&self.max_bytes)
            && (1..=100).contains(&self.max_attempts)
            && (1..=300_000).contains(&self.max_lease_ms)
    }
    fn config(&self) -> WorkQueueConfig {
        WorkQueueConfig {
            max_attempts: self.max_attempts,
            visibility_timeout_ns: self.max_lease_ms * 1_000_000,
            dlq_name: format!("{}.dead", self.name),
        }
    }
}

#[derive(Default)]
pub(crate) struct Catalog(BTreeMap<(String, String), Arc<Handle>>);

pub(crate) struct Handle {
    owner: Arc<tokio::sync::Mutex<Owner>>,
    credits: Arc<tokio::sync::Semaphore>,
    counters: Arc<Mutex<Value>>,
}

impl Catalog {
    pub fn open(dir: Option<&Path>, specs: &[QueueSpec]) -> std::result::Result<Self, String> {
        let mut catalog = Self::default();
        if specs.len() > 64 {
            return Err("at most 64 queue owners".into());
        }
        let mut budget = 0usize;
        for spec in specs {
            let key = (spec.tenant.clone(), spec.name.clone());
            if !spec.valid() || catalog.0.contains_key(&key) {
                return Err("invalid or duplicate queue definition".into());
            }
            budget = budget.saturating_add(spec.max_bytes + spec.max_identities * 1024);
            if budget > 512 * 1024 * 1024 {
                return Err("combined queue budget exceeds 512 MiB".into());
            }
            let owner =
                Owner::open(dir.ok_or("journal required")?, spec).map_err(|e| e.to_string())?;
            let counters = Arc::new(Mutex::new(owner.summary()));
            catalog.0.insert(
                key,
                Arc::new(Handle {
                    owner: Arc::new(tokio::sync::Mutex::new(owner)),
                    credits: Arc::new(tokio::sync::Semaphore::new(128)),
                    counters,
                }),
            );
        }
        Ok(catalog)
    }
    pub fn get(&self, tenant: String, name: String) -> Result<Arc<Handle>> {
        self.0
            .get(&(tenant, name))
            .cloned()
            .ok_or("QUEUE_NOT_FOUND")
    }
    pub fn diagnostics(&self) -> Vec<Value> {
        self.0
            .values()
            .map(|h| crate::sync::lock_unpoisoned(&h.counters).clone())
            .collect()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl Handle {
    pub async fn execute(
        &self,
        actor: String,
        command: Command,
        auth: Arc<crate::auth::AuthHub>,
        revision: u64,
    ) -> Result<Value> {
        let permit = self.credits.clone().try_acquire_owned().map_err(|_| BUSY)?;
        let mut owner = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            self.owner.clone().lock_owned(),
        )
        .await
        .map_err(|_| BUSY)?;
        if auth.revision() != revision {
            return Err("POLICY_CHANGED");
        }
        let counts = self.counters.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            if auth.revision() != revision {
                return Err("POLICY_CHANGED");
            }
            let result = owner.execute(actor, command);
            *crate::sync::lock_unpoisoned(&counts) = owner.summary();
            result
        })
        .await
        .map_err(|_| UNKNOWN)?
    }
}

#[derive(Serialize, Deserialize)]
#[serde(
    tag = "op",
    rename_all = "SCREAMING_SNAKE_CASE",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub(crate) enum Command {
    Enqueue {
        job_id: String,
        producer_id: String,
        producer_seq: String,
        payload: Value,
        receipt: String,
    },
    Claim {
        max: u8,
        lease_ms: u64,
    },
    Complete {
        job_id: String,
        lease_token: String,
        result_hash: Option<String>,
    },
    Release {
        job_id: String,
        lease_token: String,
        delay_ms: Option<u64>,
    },
    ExtendLease {
        job_id: String,
        lease_token: String,
        lease_ms: u64,
    },
}

#[derive(Serialize, Deserialize)]
struct Event {
    serial: u64,
    time_ns: u64,
    actor: String,
    command: Command,
    /// A fresh nonce per accepted claim, shared only inside this WAL record.
    entropy: String,
    restart: bool,
}

#[derive(Clone, Serialize, Deserialize)]
struct Proof {
    actor: String,
    token: String,
    nonce: u64,
}

#[derive(Clone, Serialize, Deserialize)]
struct Job {
    owner: String,
    producer: String,
    sequence: u64,
    digest: String,
    bytes: usize,
    body: Option<Value>,
    proof: Option<Proof>,
    result_hash: Option<String>,
}

#[derive(Default, Clone, Serialize, Deserialize)]
struct Ledger {
    serial: u64,
    time_ns: u64,
    jobs: HashMap<String, Job>,
    high: HashMap<String, u64>,
    bytes: usize,
    retained: usize,
}

struct State {
    engine: WorkQueue,
    ledger: Ledger,
    spec: QueueSpec,
}

impl State {
    fn apply(&mut self, event: &Event) -> Result<Value> {
        if event.serial != self.ledger.serial + 1
            || event.time_ns <= self.ledger.time_ns
            || event.time_ns > u64::MAX - 300_000_000_000
        {
            return Err(INVALID);
        }
        let now = event.time_ns;
        if event.restart {
            self.engine.release_after_restart(now)
        }
        self.engine.expire_leases(now);
        let actor = &event.actor;
        let spec = &self.spec;
        let ledger = &mut self.ledger;
        let mut answer = match &event.command {
            Command::Enqueue {
                job_id,
                producer_id,
                producer_seq,
                payload,
                receipt,
            } => {
                if !valid_id(job_id) || !valid_id(producer_id) || !payload.is_object() {
                    return Err(INVALID);
                }
                match receipt.as_str() {
                    "memory" | "journaled" | "local-durable" => {}
                    "replica-written" | "quorum-durable" => return Err("UNSUPPORTED_RECEIPT"),
                    _ => return Err(INVALID),
                }
                let seq = producer_seq.parse::<u64>().map_err(|_| INVALID)?;
                if seq == 0 || seq.to_string() != *producer_seq {
                    return Err(INVALID);
                }
                let data = serde_json::to_vec(payload).map_err(|_| INVALID)?;
                if data.len() > PAYLOAD {
                    return Err("TOO_LARGE");
                }
                let hash = hex::encode(Sha256::digest(&data));
                if let Some(previous) = ledger.jobs.get(job_id) {
                    if previous.owner != *actor
                        || previous.producer != *producer_id
                        || previous.digest != hash
                        || previous.sequence != seq
                    {
                        return Err("SEQUENCE_CONFLICT");
                    }
                    return Ok(
                        json!({"jobId":job_id,"duplicate":true,"outcome":"accepted","achieved":"DURABLE"}),
                    );
                }
                let lane = format!("{actor}/{producer_id}");
                if ledger.high.get(&lane).is_some_and(|v| *v >= seq) {
                    return Err("SEQUENCE_CONFLICT");
                }
                if ledger.jobs.len() >= spec.max_identities
                    || ledger.retained >= spec.max_jobs
                    || ledger.bytes + data.len() > spec.max_bytes
                {
                    return Err(BUSY);
                }
                self.engine.enqueue(QueueItem {
                    id: job_id.clone(),
                    queue: spec.name.clone(),
                    priority: 0,
                    enqueue_offset: event.serial,
                    eligible_at_ns: now,
                    payload_digest: hash.clone(),
                    attempts: 0,
                });
                ledger.bytes += data.len();
                ledger.retained += 1;
                ledger.high.insert(lane, seq);
                ledger.jobs.insert(
                    job_id.clone(),
                    Job {
                        owner: actor.clone(),
                        producer: producer_id.clone(),
                        sequence: seq,
                        digest: hash,
                        bytes: data.len(),
                        body: Some(payload.clone()),
                        proof: None,
                        result_hash: None,
                    },
                );
                json!({"jobId":job_id,"duplicate":false,"outcome":"accepted"})
            }
            Command::Claim { max, lease_ms } => {
                let duration = duration(*lease_ms, spec)?;
                if !(1..=32).contains(max) {
                    return Err(INVALID);
                }
                self.engine.set_visibility_timeout_ns(duration);
                let leases = self.engine.receive(actor, event.serial, now, *max as usize);
                let mut jobs = Vec::new();
                for lease in leases {
                    let id = lease.item_id;
                    let job = ledger.jobs.get_mut(&id).ok_or(UNKNOWN)?;
                    let attempt = self.engine.attempts_for(&id);
                    let token = format!(
                        "{}-{}-{}",
                        event.serial,
                        attempt,
                        hex::encode(Sha256::digest(format!("{}:{id}", event.entropy)))
                    );
                    jobs.push(json!({"jobId":id,"payload":job.body.as_ref().ok_or(UNKNOWN)?,"attempt":attempt,
                        "leaseToken":token,"leaseUntil":((now+duration)/1_000_000).to_string()}));
                    job.proof = Some(Proof {
                        actor: actor.clone(),
                        token,
                        nonce: lease.nonce,
                    });
                }
                json!({"jobs":jobs})
            }
            command => {
                let (job_id, lease_token) = match command {
                    Command::Complete {
                        job_id,
                        lease_token,
                        ..
                    }
                    | Command::ExtendLease {
                        job_id,
                        lease_token,
                        ..
                    }
                    | Command::Release {
                        job_id,
                        lease_token,
                        ..
                    } => (job_id, lease_token),
                    _ => unreachable!(),
                };
                if !valid_id(job_id) || lease_token.is_empty() || lease_token.len() > 1024 {
                    return Err(INVALID);
                }
                let job = ledger.jobs.get_mut(job_id).ok_or(LOST)?;
                let proof = job
                    .proof
                    .as_ref()
                    .filter(|p| p.actor == *actor && p.token == *lease_token)
                    .ok_or(LOST)?;
                if let Command::Complete { result_hash, .. } = command {
                    if result_hash
                        .as_ref()
                        .is_some_and(|hash| hash.is_empty() || hash.len() > 128)
                    {
                        return Err(INVALID);
                    }
                    if job.body.is_none() {
                        if result_hash != &job.result_hash {
                            return Err("RESULT_CONFLICT");
                        }
                        return Ok(
                            json!({"outcome":"completed","jobId":job_id,"duplicate":true,"achieved":"DURABLE"}),
                        );
                    }
                }
                let deadline = self.engine.lease_deadline(job_id).ok_or(LOST)?;
                let nonce = proof.nonce;
                match command {
                    Command::Complete { result_hash, .. } => {
                        if self.engine.ack(actor, job_id, nonce) != AckOutcome::Accepted {
                            return Err(LOST);
                        }
                        job.result_hash = result_hash.clone();
                        job.body = None;
                        ledger.bytes -= job.bytes;
                        ledger.retained -= 1;
                        json!({"jobId":job_id,"outcome":"completed","duplicate":false})
                    }
                    Command::Release { delay_ms, .. } => {
                        let delay = delay_ms.unwrap_or(0);
                        if delay > 300000 {
                            return Err(INVALID);
                        }
                        if !self
                            .engine
                            .nack(actor, job_id, nonce, now + delay * 1_000_000)
                        {
                            return Err(LOST);
                        }
                        job.proof = None;
                        let terminal = self.engine.attempts_for(job_id) >= spec.max_attempts;
                        json!({"jobId":job_id,"outcome":if terminal{"dead-lettered"}else{"released"}})
                    }
                    Command::ExtendLease { lease_ms, .. } => {
                        let timeout = duration(*lease_ms, spec)?.max(deadline - now);
                        self.engine.set_visibility_timeout_ns(timeout);
                        if !self.engine.renew_lease(actor, job_id, nonce, now) {
                            return Err(LOST);
                        }
                        json!({"jobId":job_id,"outcome":"extended","leaseUntil":((now+timeout)/1_000_000).to_string()})
                    }
                    _ => unreachable!(),
                }
            }
        };
        answer["achieved"] = json!("DURABLE");
        ledger.serial = event.serial;
        ledger.time_ns = now;
        Ok(answer)
    }
}

fn duration(ms: u64, spec: &QueueSpec) -> Result<u64> {
    if !(1..=spec.max_lease_ms).contains(&ms) {
        return Err(INVALID);
    }
    Ok(ms * 1_000_000)
}

struct Owner {
    state: State,
    log: Journal,
    start: Instant,
    origin: u64,
    fenced: bool,
    restart: bool,
}

impl Owner {
    fn open(dir: &Path, spec: &QueueSpec) -> std::io::Result<Self> {
        let (log, state) = Journal::open(dir, spec)?;
        let wall = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(std::io::Error::other)?;
        let origin = state
            .ledger
            .time_ns
            .max(wall.as_nanos().try_into().map_err(std::io::Error::other)?);
        Ok(Self {
            state,
            log,
            start: Instant::now(),
            origin,
            fenced: false,
            restart: true,
        })
    }
    fn execute(&mut self, actor: String, command: Command) -> Result<Value> {
        if self.fenced {
            return Err("QUEUE_OFFLINE");
        }
        let prior = &self.state.ledger;
        let time_ns = self
            .origin
            .saturating_add(self.start.elapsed().as_nanos() as u64)
            .max(prior.time_ns + 1);
        let event = Event {
            serial: prior.serial.checked_add(1).ok_or(BUSY)?,
            time_ns,
            actor,
            command,
            entropy: Uuid::new_v4().simple().to_string(),
            restart: self.restart,
        };
        let reply = match self.state.apply(&event) {
            Ok(value) => value,
            Err(code) => {
                if code == UNKNOWN {
                    self.fenced = true
                }
                return Err(code);
            }
        };
        if self.state.ledger.serial == event.serial {
            // A failed install leaves only private state ahead of stable storage.
            // Fence the queue until replay before exposing any later result.
            self.fenced = true;
            self.log.commit(&event, &self.state).map_err(|_| UNKNOWN)?;
            self.restart = false;
            self.fenced = false;
        }
        Ok(reply)
    }
    fn summary(&self) -> Value {
        if self.fenced {
            return json!({"status":"offline"});
        }
        json!({"queue":self.state.spec.name,"tenant":self.state.spec.tenant,
            "stats":self.state.engine.stats(),"dlqLen":self.state.engine.dlq().len(),
            "retainedBytes":self.state.ledger.bytes,"retainedJobs":self.state.ledger.retained,
            "identities":self.state.ledger.jobs.len(),"journalBytes":self.log.bytes()})
    }
}
