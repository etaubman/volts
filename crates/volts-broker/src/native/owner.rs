use super::*;
use crate::ack::{Ack, AckLevel};
use sha2::{Digest, Sha256};
use std::sync::Weak;
use volts_codec::View;
use volts_protocol::native::{Change, Floor};
use volts_storage::extras::{ProducerCheck, ProducerWindow};
use volts_storage::failpoint::{check, FailPoint};
use volts_storage::native::{NativeJournal, NativeRecord};
use volts_storage::ReceiptLevel;
use volts_types::{ErrorCode, VoltsError};

#[derive(Debug)]
pub(crate) struct Write {
    pub trace: crate::stage_trace::NativeSample,
    pub layout: Arc<Layout>,
    pub key: String,
    pub body: Option<Arc<[u8]>>,
    pub expected: Option<u64>,
    pub floor: Floor,
}

pub(crate) struct Owner {
    layout: Arc<Layout>,
    pub head: u64,
    pub rows: BTreeMap<String, Arc<NativeRecord>>,
    // Tombstones retain their versions, including across checkpoint pruning.
    versions: BTreeMap<String, u64>,
    producers: ProducerWindow,
    producer_ids: BTreeSet<String>,
    max_keys: usize,
    log: VecDeque<Arc<NativeRecord>>,
    log_bytes: usize,
    max_entries: usize,
    max_bytes: usize,
    hold_limit: u64,
    readers: Vec<Weak<Reader>>,
    indexes: Vec<plan::Index>,
    journal: Option<NativeJournal>,
    read_only: bool,
    checkpoint_every: u64,
}

fn failure(code: ErrorCode) -> VoltsError {
    VoltsError::coded(
        code,
        "native write refused",
        matches!(code, ErrorCode::Busy | ErrorCode::OutcomeUnknown),
    )
}

impl Owner {
    pub fn open(
        layout: Arc<Layout>,
        mut journal: Option<NativeJournal>,
        cfg: &BrokerConfig,
    ) -> Result<Self, String> {
        let mut o = Self {
            head: 0,
            rows: BTreeMap::new(),
            versions: BTreeMap::new(),
            producers: ProducerWindow::default(),
            producer_ids: BTreeSet::new(),
            max_keys: cfg.effective_sow_max_keys().max(1),
            log: VecDeque::new(),
            log_bytes: 0,
            max_entries: cfg.volatile_retention_entries,
            max_bytes: cfg.memory.volatile_retention_bytes,
            hold_limit: match cfg.topic_hold_max_bytes {
                0 => 64 << 20,
                n => n as u64,
            },
            readers: Vec::new(),
            indexes: plan::indexes(&layout, cfg)?,
            layout,
            journal: None,
            read_only: cfg.native_read_only,
            checkpoint_every: cfg.checkpoint_policy.every_commits,
        };
        if let Some(j) = &mut journal {
            if cfg.memory.wal_segment_bytes != 0 {
                j.set_segment_bytes(cfg.memory.wal_segment_bytes);
            }
            j.recover(|r| {
                let invalid = || std::io::Error::other("incompatible native record");
                if r.version != r.offset || !o.valid_key(&r.key) || r.offset <= o.head {
                    return Err(invalid());
                }
                for body in [r.body.as_deref(), r.previous.as_deref()]
                    .into_iter()
                    .flatten()
                {
                    if o.layout
                        .decode(o.layout.canonical(), body)
                        .map_err(|_| invalid())?
                        .key()
                        != r.key
                    {
                        return Err(invalid());
                    }
                }
                o.install(Arc::new(r), false, &None);
                if o.versions.len() > o.max_keys
                    || o.producer_ids.len() > crate::native::owner::MAX_PRODUCERS
                {
                    return Err(std::io::Error::other(
                        "native recovery exceeds configured limits",
                    ));
                }
                Ok(())
            })
            .map_err(|e| e.to_string())?;
            if o.head != j.written() {
                return Err("incomplete native recovery".into());
            }
            // A checkpoint is sparse. Only contiguous post-restart writes
            // belong to the memory replay suffix.
            for r in o.rows.values() {
                let v = o
                    .layout
                    .decode(o.layout.canonical(), r.body.as_deref().unwrap())
                    .unwrap();
                for index in &mut o.indexes {
                    let k = index.key(&v);
                    index.update(&r.key, None, Some(&k));
                }
            }
        }
        o.journal = journal;
        Ok(o)
    }

    pub fn hold_limit(&self) -> u64 {
        self.hold_limit
    }

    pub fn progress(&self) -> Value {
        self.journal.as_ref().map(|j|json!({"written":j.written(),"synced":j.synced(),"replayAfter":j.floor(),"fenced":j.is_fenced()})).unwrap_or(Value::Null)
    }

    pub fn needs_sync(&self) -> bool {
        !self.read_only
            && self
                .journal
                .as_ref()
                .is_some_and(|j| !j.is_fenced() && j.synced() < j.written())
    }

    pub fn sync(&mut self) -> std::io::Result<()> {
        if let Some(j) = &mut self.journal {
            j.sync()?;
        }
        Ok(())
    }

    pub fn checkpoint(&mut self) -> std::io::Result<()> {
        if !self.read_only {
            if let Some(j) = &mut self.journal {
                j.checkpoint()?;
            }
        }
        Ok(())
    }

    fn valid_key(&self, key: &str) -> bool {
        let manifest = self.layout.schema().manifest();
        !key.is_empty()
            && key.len() <= 256
            && !key.starts_with("agent:")
            && key.as_bytes().iter().all(|b| (32..=126).contains(b))
            && key.len() <= manifest.fields[&manifest.key].max_length.unwrap_or(256)
    }

    pub fn commit(
        &mut self,
        write: Write,
        producer: crate::engine::Producer<'_>,
        counters: &Counters,
    ) -> Result<Ack, VoltsError> {
        let Write {
            trace,
            layout,
            key,
            body,
            expected,
            floor,
        } = write;
        if self.read_only
            || !Arc::ptr_eq(&layout, &self.layout)
            || (floor != Floor::Applied && self.journal.is_none())
        {
            return Err(failure(ErrorCode::Unsupported));
        }
        if self.journal.as_ref().is_some_and(NativeJournal::is_fenced) {
            return Err(failure(ErrorCode::OutcomeUnknown));
        }
        if !self.valid_key(&key) {
            return Err(failure(ErrorCode::BadSchema));
        }
        let digest = if let Some((id, seq)) = producer {
            if seq == 0 || id.is_empty() || id.len() > 256 || id.chars().any(char::is_control) {
                return Err(failure(ErrorCode::BadSchema));
            }
            if self.producer_ids.len() >= MAX_PRODUCERS && !self.producer_ids.contains(id) {
                return Err(failure(ErrorCode::Busy));
            }
            // Stable across JSON, SBE and Protobuf retries. The receipt
            // floor can increase on retry and is deliberately excluded.
            let mut hash = Sha256::new();
            hash.update(layout.fingerprint());
            hash.update((key.len() as u32).to_be_bytes());
            hash.update(key.as_bytes());
            hash.update([u8::from(expected.is_some()), u8::from(body.is_some())]);
            hash.update(expected.unwrap_or_default().to_be_bytes());
            if let Some(bytes) = &body {
                hash.update(bytes);
            }
            let digest: [u8; 32] = hash.finalize().into();
            match self.producers.check(id, seq, &key, &hex::encode(digest)) {
                ProducerCheck::Duplicate(offset) => {
                    if let Some(j) = self
                        .journal
                        .as_mut()
                        .filter(|j| floor == Floor::Durable && j.synced() < offset)
                    {
                        j.sync().map_err(|_| failure(ErrorCode::OutcomeUnknown))?;
                    }
                    counters.deduplicated.fetch_add(1, Relaxed);
                    return Ok(Ack::duplicate_of(offset, self.achieved(offset)));
                }
                ProducerCheck::Conflict(_) => return Err(failure(ErrorCode::SequenceConflict)),
                ProducerCheck::OutcomeUnknown => return Err(failure(ErrorCode::OutcomeUnknown)),
                ProducerCheck::New => digest,
            }
        } else {
            [0; 32]
        };
        let prior = self.versions.get(&key).copied().unwrap_or(0);
        if expected.is_some_and(|v| v != prior) {
            return Ok(Ack::new(
                AckLevel::Rejected,
                self.head,
                ReceiptLevel::Applied,
            ));
        }
        if prior == 0 && self.versions.len() >= self.max_keys {
            return Err(failure(ErrorCode::Busy));
        }
        let previous = self.rows.get(&key).and_then(|r| r.body.clone());
        if let Some(bytes) = &body {
            let bad = |_| failure(ErrorCode::BadSchema);
            let view = layout.decode(layout.canonical(), bytes).map_err(bad)?;
            if view.key() != key {
                return Err(failure(ErrorCode::BadSchema));
            }
            if let Some(prev) = previous.as_deref() {
                view.check_previous(layout.decode(layout.canonical(), prev).map_err(bad)?)
                    .map_err(bad)?;
            }
        } else if previous.is_none() {
            return Ok(Ack::new(
                AckLevel::Unchanged,
                self.head,
                ReceiptLevel::Applied,
            ));
        }
        let offset = self
            .head
            .checked_add(1)
            .ok_or_else(|| failure(ErrorCode::Overflow))?;
        let record = Arc::new(NativeRecord {
            key,
            offset,
            version: offset,
            previous_version: prior,
            ingest_ns: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .ok()
                .and_then(|d| u64::try_from(d.as_nanos()).ok())
                .unwrap_or(0),
            body,
            previous,
            producer: producer.map(|(id, n)| (id.to_owned(), n)),
            digest,
        });
        if let Some(j) = &mut self.journal {
            j.append(&record, floor == Floor::Durable).map_err(|_| {
                failure(if j.is_fenced() {
                    ErrorCode::OutcomeUnknown
                } else {
                    ErrorCode::NoSpace
                })
            })?;
        }
        if let Some(sample) = &trace {
            sample.appended(offset);
        }
        self.fault_boundary(FailPoint::BeforeNativeLedger)?;
        self.install(record, true, &trace);
        self.fault_boundary(FailPoint::AfterNativeLedger)?;
        counters.committed.fetch_add(1, Relaxed);
        if self.journal.is_some()
            && self.checkpoint_every != 0
            && offset % self.checkpoint_every == 0
        {
            if let Err(error) = self.checkpoint() {
                counters.checkpoint_failures.fetch_add(1, Relaxed);
                tracing::error!(%error,"native checkpoint failed");
                return Err(failure(ErrorCode::OutcomeUnknown));
            } else {
                counters.checkpoints.fetch_add(1, Relaxed);
            }
        }
        self.fault_boundary(FailPoint::BeforeNativeAck)?;
        Ok(Ack::new(AckLevel::Applied, offset, self.achieved(offset)))
    }

    fn fault_boundary(&mut self, point: FailPoint) -> Result<(), VoltsError> {
        if let Some(j) = &mut self.journal {
            if check(point).is_err() {
                j.fence();
                return Err(failure(ErrorCode::OutcomeUnknown));
            }
        }
        Ok(())
    }

    fn achieved(&self, offset: u64) -> ReceiptLevel {
        match &self.journal {
            Some(j) if j.synced() >= offset => ReceiptLevel::Durable,
            Some(j) if j.written() >= offset => ReceiptLevel::Written,
            _ => ReceiptLevel::Applied,
        }
    }

    fn install(
        &mut self,
        r: Arc<NativeRecord>,
        live: bool,
        trace: &crate::stage_trace::NativeSample,
    ) {
        self.head = r.offset;
        self.versions.insert(r.key.clone(), r.version);
        if let Some((id, seq)) = &r.producer {
            self.producer_ids.insert(id.clone());
            self.producers
                .record(id, *seq, r.offset, &r.key, &hex::encode(r.digest));
        }
        if r.body.is_none() {
            self.rows.remove(&r.key);
        } else {
            self.rows.insert(r.key.clone(), r.clone());
        }
        if !live {
            return;
        }
        self.log_bytes += r.encoded_len();
        self.log.push_back(r.clone());
        while self.log.len() > self.max_entries
            || (self.max_bytes != 0 && self.log_bytes > self.max_bytes)
        {
            self.log_bytes -= self.log.pop_front().unwrap().encoded_len();
        }
        let (old, new) = views(&self.layout, &r).expect("validated record");
        let dispatch = |entries: &mut Vec<Weak<Reader>>| {
            entries.retain(|weak| {
                if let Some(reader) = weak.upgrade() {
                    reader.live(&r, old.as_ref(), new.as_ref(), trace);
                    true
                } else {
                    false
                }
            });
        };
        dispatch(&mut self.readers);
        for index in &mut self.indexes {
            let before = old.as_ref().map(|v| index.key(v));
            let after = new.as_ref().map(|v| index.key(v));
            index.update(&r.key, before.as_ref(), after.as_ref());
            // Consult both buckets for membership exits and visit equal buckets once.
            if let Some(list) = before.as_ref().and_then(|k| index.routes.get_mut(k)) {
                dispatch(list);
            }
            if before != after {
                if let Some(list) = after.as_ref().and_then(|k| index.routes.get_mut(k)) {
                    dispatch(list);
                }
            }
        }
    }

    pub fn index_name(&self, plan: &Plan) -> Option<&str> {
        let (i, _) = plan.equality()?;
        self.indexes
            .iter()
            .find(|index| index.active && index.ordinal == i)
            .map(|index| index.name.as_str())
    }

    // Charge examined records, including filter misses. Queries take a
    // bounded immutable cut and do the expensive evaluation outside the lock.
    pub fn candidates(&self, plan: &Plan) -> Result<Vec<Arc<NativeRecord>>, &'static str> {
        let keys = plan.equality().and_then(|(i, k)| {
            self.indexes
                .iter()
                .find(|index| index.active && index.ordinal == i)
                .map(|index| index.buckets.get(k))
        });
        let rows: &BTreeMap<_, _> = &self.rows;
        let iter: Box<dyn Iterator<Item = _> + '_> = match keys {
            Some(set) => Box::new(set.into_iter().flatten().filter_map(|key| rows.get(key))),
            None => Box::new(rows.values()),
        };
        let mut bytes = 32usize << 20;
        let mut records = Vec::new();
        for r in iter {
            if records.len() >= 100_000 {
                return Err("QUERY_BUDGET_EXCEEDED");
            }
            bytes = bytes
                .checked_sub(r.encoded_len() + 128)
                .ok_or("QUERY_BUDGET_EXCEEDED")?;
            records.push(r.clone());
        }
        Ok(records)
    }

    pub fn visit(
        &self,
        plan: &Plan,
        mut emit: impl FnMut(Arc<NativeRecord>) -> Result<(), &'static str>,
    ) -> Result<(), &'static str> {
        let started = std::time::Instant::now();
        for (i, r) in self.candidates(plan)?.into_iter().enumerate() {
            if i % 128 == 0 && started.elapsed() > std::time::Duration::from_secs(2) {
                return Err("QUERY_BUDGET_EXCEEDED");
            }
            let view = self
                .layout
                .decode(self.layout.canonical(), r.body.as_deref().unwrap())
                .map_err(|_| "CORRUPT_LOG")?;
            if plan.matches(&view) {
                emit(r)?;
            }
        }
        Ok(())
    }

    fn replay_floor(&self) -> u64 {
        let memory = self.log.front().map_or(self.head, |r| r.offset - 1);
        self.journal
            .as_ref()
            .map_or(memory, |j| j.floor().min(memory))
    }

    pub fn subscribe(&mut self, reader: &Arc<Reader>, start: Start) -> Result<u64, &'static str> {
        self.readers.retain(|w| w.strong_count() > 0);
        let mut count = self.readers.len();
        for index in &mut self.indexes {
            index.routes.retain(|_, list| {
                list.retain(|w| w.strong_count() > 0);
                count += list.len();
                !list.is_empty()
            });
        }
        if count >= crate::MAX_TOPIC_SUBSCRIPTIONS {
            return Err("BUSY");
        }
        match start {
            Start::Snapshot => self.visit(&reader.plan, |r| reader.initial(r, Change::Snapshot))?,
            Start::Epoch => self.replay(reader, self.replay_floor())?,
            Start::After(offset) => self.replay(reader, offset)?,
            Start::Live => {}
        }
        if !matches!(start, Start::Live) {
            reader.seal();
        }
        if let Some((ordinal, key)) = reader.plan.equality() {
            if let Some(index) = self.indexes.iter_mut().find(|i| i.ordinal == ordinal) {
                index
                    .routes
                    .entry(key.clone())
                    .or_default()
                    .push(Arc::downgrade(reader));
                return Ok(self.head);
            }
        }
        self.readers.push(Arc::downgrade(reader));
        Ok(self.head)
    }

    fn replay(&self, reader: &Reader, mut after: u64) -> Result<(), &'static str> {
        if after > self.head || after < self.replay_floor() {
            return Err("CURSOR_EXPIRED");
        }
        // Reject a pathological scan even if its predicate would pin no rows.
        if self.head - after > 100_000 {
            return Err("QUERY_BUDGET_EXCEEDED");
        }
        let started = std::time::Instant::now();
        let mut remaining = 64usize << 20;
        let mut accept = |r: Arc<NativeRecord>| {
            if started.elapsed() > std::time::Duration::from_secs(2) {
                return Err("QUERY_BUDGET_EXCEEDED");
            }
            remaining = remaining
                .checked_sub(r.encoded_len())
                .ok_or("QUERY_BUDGET_EXCEEDED")?;
            let (old, new) = views(&self.layout, &r)?;
            if let Some(change) = reader.classify(old.as_ref(), new.as_ref()) {
                reader.initial(r, change)?;
            }
            Ok::<(), &'static str>(())
        };
        let boundary = self.log.front().map_or(self.head, |r| r.offset - 1);
        while after < boundary {
            let j = self.journal.as_ref().ok_or("CURSOR_EXPIRED")?;
            if after < j.floor() {
                return Err("CURSOR_EXPIRED");
            }
            let page = j
                .scan(after, boundary, 256, 4 << 20)
                .map_err(|_| "CORRUPT_LOG")?;
            if page.is_empty() {
                return Err("CORRUPT_LOG");
            }
            for r in page {
                after = r.offset;
                accept(Arc::new(r))?;
            }
        }
        for r in self.log.iter().filter(|r| r.offset > after) {
            accept(r.clone())?;
        }
        Ok(())
    }
}

const MAX_PRODUCERS: usize = 65_536;
type Images<'a> = (Option<View<'a>>, Option<View<'a>>);
fn views<'a>(layout: &'a Layout, r: &'a NativeRecord) -> Result<Images<'a>, &'static str> {
    let decode = |body: &'a [u8]| {
        layout
            .decode(layout.canonical(), body)
            .map_err(|_| "CORRUPT_LOG")
    };
    Ok((
        r.previous.as_deref().map(decode).transpose()?,
        r.body.as_deref().map(decode).transpose()?,
    ))
}
