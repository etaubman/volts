use std::collections::{BTreeMap, BTreeSet, VecDeque};

use connect_store::{AdmitRequest, LegSpec, SettleLeg, Store};
use connect_volts_io::{classify_write, WriteClass};
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Credits {
    pub records: usize,
    pub bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub lane: String,
    pub ordinal: u64,
    pub key: String,
    pub bytes: Vec<u8>,
    pub poison: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Submit {
    Accepted,
    Stuck,
    Poison,
}

#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum RuntimeError {
    #[error("admission credits exhausted")]
    Admission,
    #[error("queue is at the configured bound")]
    Bound,
    #[error("stale owner epoch")]
    Fenced,
    #[error("lane is blocked by an unresolved outcome")]
    Ambiguous,
    #[error("poisoned record")]
    Poison,
    #[error("shutdown deadline reached with unresolved work")]
    Deadline,
    #[error("{0}")]
    Store(String),
}

pub trait Source {
    fn poll(&mut self, lane: &str, credits: Credits) -> Result<Vec<Record>, RuntimeError>;
    fn commit(&mut self, lane: &str, token: &str) -> Result<(), RuntimeError>;
}

pub trait Sink {
    fn submit(&mut self, record: &Record) -> Result<Submit, RuntimeError>;
    fn confirm(&mut self) -> Result<Option<u64>, RuntimeError>;
}

pub trait Checkpoint {
    fn prefix(&self, lane: &str) -> u64;
    fn settle(&mut self, lane: &str, ordinal: u64) -> u64;
}

#[derive(Debug, Default)]
pub struct MemorySource {
    pending: BTreeMap<String, VecDeque<Record>>,
    committed: BTreeMap<String, String>,
}

impl MemorySource {
    pub fn push(&mut self, record: Record) {
        self.pending
            .entry(record.lane.clone())
            .or_default()
            .push_back(record);
    }
}

impl Source for MemorySource {
    fn poll(&mut self, lane: &str, credits: Credits) -> Result<Vec<Record>, RuntimeError> {
        let queue = self.pending.entry(lane.to_string()).or_default();
        let mut out = Vec::new();
        let mut bytes = 0usize;
        while out.len() < credits.records {
            let Some(next) = queue.front() else {
                break;
            };
            if bytes.saturating_add(next.bytes.len()) > credits.bytes {
                break;
            }
            let record = queue.pop_front().unwrap();
            bytes += record.bytes.len();
            out.push(record);
        }
        Ok(out)
    }

    fn commit(&mut self, lane: &str, token: &str) -> Result<(), RuntimeError> {
        self.committed.insert(lane.to_string(), token.to_string());
        Ok(())
    }
}

#[derive(Debug, Default)]
pub struct MemorySink {
    pub stuck: bool,
    delayed: BTreeSet<u64>,
    ready: VecDeque<u64>,
    applied: Vec<Record>,
}

impl MemorySink {
    pub fn delay(&mut self, ordinal: u64) {
        self.delayed.insert(ordinal);
    }

    pub fn release(&mut self, ordinal: u64) {
        self.delayed.remove(&ordinal);
        self.ready.push_back(ordinal);
    }

    pub fn applied(&self) -> &[Record] {
        &self.applied
    }
}

impl Sink for MemorySink {
    fn submit(&mut self, record: &Record) -> Result<Submit, RuntimeError> {
        if record.poison {
            return Ok(Submit::Poison);
        }
        if self.stuck {
            return Ok(Submit::Stuck);
        }
        self.applied.push(record.clone());
        if !self.delayed.contains(&record.ordinal) {
            self.ready.push_back(record.ordinal);
        }
        Ok(Submit::Accepted)
    }

    fn confirm(&mut self) -> Result<Option<u64>, RuntimeError> {
        Ok(self.ready.pop_front())
    }
}

#[derive(Debug, Default)]
pub struct MemoryCheckpoint {
    settled: BTreeMap<String, BTreeSet<u64>>,
    prefix: BTreeMap<String, u64>,
}

impl Checkpoint for MemoryCheckpoint {
    fn prefix(&self, lane: &str) -> u64 {
        *self.prefix.get(lane).unwrap_or(&0)
    }

    fn settle(&mut self, lane: &str, ordinal: u64) -> u64 {
        if ordinal <= self.prefix(lane) {
            return self.prefix(lane);
        }
        self.settled
            .entry(lane.to_string())
            .or_default()
            .insert(ordinal);
        let mut prefix = self.prefix(lane);
        loop {
            let Some(next) = prefix.checked_add(1) else {
                break;
            };
            if self
                .settled
                .get_mut(lane)
                .is_some_and(|set| set.remove(&next))
            {
                prefix = next;
            } else {
                break;
            }
        }
        self.prefix.insert(lane.to_string(), prefix);
        prefix
    }
}

#[derive(Debug, Clone)]
struct LaneState {
    epoch: i64,
    queue: VecDeque<Record>,
    queued_bytes: usize,
    // Hold credit even for confirmed successors behind a gap.
    submitted: BTreeMap<u64, Pending>,
    submitted_bytes: usize,
    served: u128,
    max_records: usize,
    max_bytes: usize,
    blocked: bool,
    ambiguous_keys: BTreeSet<String>,
    max_seen_records: usize,
    max_seen_bytes: usize,
}

#[derive(Debug, Clone)]
struct Pending {
    epoch: i64,
    bytes: usize,
    confirmed: bool,
}

pub struct Runtime<S, K, C> {
    pub source: S,
    pub sinks: BTreeMap<String, K>,
    pub checkpoint: C,
    lanes: BTreeMap<String, LaneState>,
    virtual_time: u128,
    admitted: usize,
    admitted_limit: usize,
}

impl<S: Source, K: Sink, C: Checkpoint> Runtime<S, K, C> {
    pub fn new(source: S, checkpoint: C, admitted_limit: usize) -> Self {
        Self {
            source,
            sinks: BTreeMap::new(),
            checkpoint,
            lanes: BTreeMap::new(),
            virtual_time: 0,
            admitted: 0,
            admitted_limit,
        }
    }

    pub fn add_lane(
        &mut self,
        lane: &str,
        sink: K,
        epoch: i64,
        max_records: usize,
        max_bytes: usize,
    ) {
        // Replacing a registered sink would discard unresolved ownership.
        if self.lanes.contains_key(lane) {
            return;
        }
        self.sinks.insert(lane.to_string(), sink);
        self.lanes.insert(
            lane.to_string(),
            LaneState {
                epoch,
                queue: VecDeque::new(),
                queued_bytes: 0,
                submitted: BTreeMap::new(),
                submitted_bytes: 0,
                served: self.virtual_time,
                max_records,
                max_bytes,
                blocked: false,
                ambiguous_keys: BTreeSet::new(),
                max_seen_records: 0,
                max_seen_bytes: 0,
            },
        );
    }

    pub fn admit_from_source(
        &mut self,
        lane: &str,
        credits: Credits,
    ) -> Result<usize, RuntimeError> {
        if self.admitted >= self.admitted_limit {
            return Err(RuntimeError::Admission);
        }
        let state = self.lanes.get(lane).ok_or(RuntimeError::Bound)?;
        if state.blocked {
            return Err(RuntimeError::Ambiguous);
        }
        let room_records = state
            .max_records
            .saturating_sub(state.queue.len() + state.submitted.len());
        let room_bytes = state
            .max_bytes
            .saturating_sub(state.queued_bytes + state.submitted_bytes);
        let take = Credits {
            records: credits
                .records
                .min(room_records)
                .min(self.admitted_limit - self.admitted),
            bytes: credits.bytes.min(room_bytes),
        };
        if take.records == 0 || take.bytes == 0 {
            return Err(RuntimeError::Bound);
        }
        let records = self.source.poll(lane, take)?;
        let count = records.len();
        let mut remaining = take.bytes;
        let mut last = state
            .queue
            .back()
            .map(|r| r.ordinal)
            .or_else(|| state.submitted.last_key_value().map(|(&n, _)| n))
            .unwrap_or_else(|| self.checkpoint.prefix(lane));
        if count > take.records
            || records.iter().any(|r| {
                let invalid = r.lane != lane
                    || r.bytes.len() > remaining
                    || last.checked_add(1) != Some(r.ordinal);
                remaining = remaining.saturating_sub(r.bytes.len());
                last = r.ordinal;
                invalid
            })
        {
            self.lanes.get_mut(lane).unwrap().blocked = true;
            return Err(RuntimeError::Bound);
        }
        let state = self.lanes.get_mut(lane).unwrap();
        for record in records {
            state.queued_bytes += record.bytes.len();
            state.queue.push_back(record);
        }
        state.max_seen_records = state.max_seen_records.max(state.queue.len());
        state.max_seen_bytes = state.max_seen_bytes.max(state.queued_bytes);
        self.admitted += count;
        Ok(count)
    }

    pub fn step(&mut self) -> Result<Option<String>, RuntimeError> {
        // Poll callbacks independently of dispatch, including empty queues.
        let mut ready = Vec::new();
        let mut polls = Vec::new();
        for (lane, state) in &self.lanes {
            if state.blocked {
                continue;
            }
            if !state.submitted.is_empty() {
                polls.push(lane.clone());
            }
            if !state.queue.is_empty() {
                ready.push((state.served.max(self.virtual_time), lane.clone()));
            }
        }
        let mut progress = None;
        for lane in polls {
            if self.confirm_lane(&lane)?.is_some() {
                progress = Some(lane);
            }
        }
        ready.sort_unstable();
        for (time, lane) in ready {
            if self.dispatch_lane(&lane)? == Submit::Accepted {
                self.virtual_time = time;
                self.confirm_lane(&lane)?;
                return Ok(Some(lane));
            }
        }
        Ok(progress)
    }

    pub fn dispatch_lane(&mut self, lane: &str) -> Result<Submit, RuntimeError> {
        let record = {
            let state = self.lanes.get(lane).ok_or(RuntimeError::Bound)?;
            if state.blocked {
                return Err(RuntimeError::Ambiguous);
            }
            state.queue.front().cloned().ok_or(RuntimeError::Bound)?
        };
        if self
            .lanes
            .get(lane)
            .is_some_and(|state| state.ambiguous_keys.contains(&record.key))
        {
            return Err(RuntimeError::Ambiguous);
        }
        let submit = match self
            .sinks
            .get_mut(lane)
            .ok_or(RuntimeError::Bound)?
            .submit(&record)
        {
            Ok(result) => result,
            Err(error) => {
                self.mark_ambiguous(lane, &record.key);
                return Err(error);
            }
        };
        match submit {
            Submit::Stuck => Ok(Submit::Stuck),
            Submit::Poison => {
                if let Some(state) = self.lanes.get_mut(lane) {
                    state.blocked = true;
                }
                Err(RuntimeError::Poison)
            }
            Submit::Accepted => {
                let state = self.lanes.get_mut(lane).unwrap();
                state.queue.pop_front();
                let bytes = record.bytes.len();
                state.queued_bytes -= bytes;
                state.submitted_bytes += bytes;
                state.served = state.served.max(self.virtual_time) + bytes.max(1) as u128;
                state.submitted.insert(
                    record.ordinal,
                    Pending {
                        epoch: state.epoch,
                        bytes,
                        confirmed: false,
                    },
                );
                Ok(Submit::Accepted)
            }
        }
    }

    pub fn confirm_lane(&mut self, lane: &str) -> Result<Option<u64>, RuntimeError> {
        let state = self.lanes.get_mut(lane).ok_or(RuntimeError::Bound)?;
        if state.blocked {
            return Err(RuntimeError::Ambiguous);
        }
        let ordinal = match self
            .sinks
            .get_mut(lane)
            .ok_or(RuntimeError::Bound)?
            .confirm()
        {
            Ok(Some(n)) => n,
            Ok(None) => return Ok(None),
            Err(error) => {
                state.blocked = true;
                return Err(error);
            }
        };
        if ordinal <= self.checkpoint.prefix(lane) {
            return Ok(None);
        }
        let Some(pending) = state.submitted.get_mut(&ordinal) else {
            state.blocked = true;
            return Err(RuntimeError::Ambiguous);
        };
        if pending.epoch != state.epoch {
            state.blocked = true;
            return Err(RuntimeError::Fenced);
        }
        if pending.confirmed {
            return Ok(None);
        }
        pending.confirmed = true;
        let prefix = self.checkpoint.settle(lane, ordinal);
        while state
            .submitted
            .first_key_value()
            .is_some_and(|(&n, p)| n <= prefix && p.confirmed)
        {
            let (_, p) = state.submitted.pop_first().unwrap();
            state.submitted_bytes -= p.bytes;
            self.admitted -= 1;
        }
        Ok(Some(prefix))
    }

    pub fn mark_ambiguous(&mut self, lane: &str, key: &str) {
        if let Some(state) = self.lanes.get_mut(lane) {
            state.blocked = true;
            state.ambiguous_keys.insert(key.to_string());
        }
    }

    pub fn handoff(&mut self, lane: &str, epoch: i64) -> Result<(), RuntimeError> {
        let state = self.lanes.get_mut(lane).ok_or(RuntimeError::Bound)?;
        if epoch <= state.epoch {
            return Err(RuntimeError::Fenced);
        }
        // The sink contract returns bare ordinals. Require reconciliation
        // before a new owner can reuse a lane with outstanding submissions.
        if !state.submitted.is_empty() {
            state.blocked = true;
        }
        state.epoch = epoch;
        Ok(())
    }

    pub fn write_with_epoch(&self, lane: &str, epoch: i64) -> Result<(), RuntimeError> {
        let state = self.lanes.get(lane).ok_or(RuntimeError::Bound)?;
        if epoch != state.epoch {
            return Err(RuntimeError::Fenced);
        }
        Ok(())
    }

    pub fn drain(&mut self, steps: usize) -> Result<(), RuntimeError> {
        for _ in 0..steps {
            let lanes: Vec<String> = self.lanes.keys().cloned().collect();
            for lane in lanes {
                let state = &self.lanes[&lane];
                if state.blocked {
                    continue;
                }
                if !state.queue.is_empty() {
                    self.dispatch_lane(&lane)?;
                }
                if !self.lanes[&lane].submitted.is_empty() {
                    self.confirm_lane(&lane)?;
                }
            }
            if self.admitted == 0 {
                break;
            }
        }
        if self.admitted != 0 || self.lanes.values().any(|lane| lane.blocked) {
            return Err(RuntimeError::Deadline);
        }
        Ok(())
    }

    pub fn queued(&self, lane: &str) -> (usize, usize) {
        self.lanes
            .get(lane)
            .map(|state| (state.queue.len(), state.queued_bytes))
            .unwrap_or((0, 0))
    }

    pub fn high_water(&self, lane: &str) -> (usize, usize) {
        self.lanes
            .get(lane)
            .map(|state| (state.max_seen_records, state.max_seen_bytes))
            .unwrap_or((0, 0))
    }

    pub fn prefix(&self, lane: &str) -> u64 {
        self.checkpoint.prefix(lane)
    }

    pub fn sink(&self, lane: &str) -> Option<&K> {
        self.sinks.get(lane)
    }

    pub fn sink_mut(&mut self, lane: &str) -> Option<&mut K> {
        self.sinks.get_mut(lane)
    }
}

pub fn persist_intent(
    store: &mut Store,
    route_id: &str,
    generation: &str,
    lane: &str,
    record: &Record,
    epoch: i64,
) -> Result<i64, RuntimeError> {
    store
        .admit(&AdmitRequest {
            route_id: route_id.into(),
            generation: generation.into(),
            lane_id: lane.into(),
            origin_tuple: format!("{lane}:{}", record.ordinal),
            digest: hex_digest(&record.bytes),
            schema_ref: "orders.v1".into(),
            plan_fingerprint: "f06".into(),
            mapped_bytes: record.bytes.clone(),
            producer_id: format!("connect-{lane}"),
            legs: vec![LegSpec {
                destination: "volts".into(),
                body: record.bytes.clone(),
            }],
            epoch,
        })
        .map_err(|err| RuntimeError::Store(err.to_string()))
}

pub fn settle_durable(
    store: &mut Store,
    route_id: &str,
    generation: &str,
    lane: &str,
    ordinal: i64,
    epoch: i64,
    ack: &Value,
) -> Result<i64, RuntimeError> {
    match classify_write(ack) {
        WriteClass::DurableSuccess { offset, .. } => store
            .settle_leg(SettleLeg {
                route_id,
                generation,
                lane_id: lane,
                ordinal,
                destination: "volts",
                leg_index: 0,
                receipt: &offset.to_string(),
                epoch,
            })
            .map_err(|err| RuntimeError::Store(err.to_string())),
        WriteClass::Conflict | WriteClass::OutcomeUnknown => Err(RuntimeError::Ambiguous),
        _ => Err(RuntimeError::Store("write is not a durable success".into())),
    }
}

pub fn recover_successes(
    store: &Store,
    route_id: &str,
    generation: &str,
    lane: &str,
) -> Result<Vec<i64>, RuntimeError> {
    let unresolved = store
        .unresolved(route_id, generation, lane)
        .map_err(|err| RuntimeError::Store(err.to_string()))?;
    let (_admitted, safe) = store
        .lane_progress(route_id, generation, lane)
        .map_err(|err| RuntimeError::Store(err.to_string()))?;
    let mut successes = Vec::new();
    for ordinal in 1..=safe {
        if !unresolved.contains(&ordinal) {
            successes.push(ordinal);
        }
    }
    Ok(successes)
}

pub fn apply_reader_cut(confirmed: Option<u64>, cut: u64) -> Option<u64> {
    match confirmed {
        Some(previous) if previous >= cut => Some(previous),
        _ => Some(cut),
    }
}

#[derive(Debug, Default)]
pub struct FixtureSink {
    staged: BTreeMap<String, Vec<u8>>,
    committed: BTreeMap<String, Vec<u8>>,
}

impl FixtureSink {
    pub fn stage(&mut self, key: &str, bytes: &[u8]) {
        self.staged.insert(key.to_string(), bytes.to_vec());
    }

    pub fn commit(&mut self) {
        self.committed.append(&mut self.staged);
    }

    pub fn abort(&mut self) {
        self.staged.clear();
    }

    pub fn get(&self, key: &str) -> Option<&[u8]> {
        self.committed.get(key).map(Vec::as_slice)
    }
}

fn hex_digest(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
