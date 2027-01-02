//! One bounded FIFO per subscription. A reader is linked under the same
//! exclusive owner guard that captures its cut. Queued events reference
//! immutable postimages. No send or conversion waits on the owner.
use super::*;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;
use volts_codec::Scalar;
use volts_codec::View;
use volts_protocol::native::Change;
use volts_storage::native::NativeRecord;

#[derive(Clone, Copy)]
pub(crate) enum Start {
    Snapshot,
    After(u64),
    Epoch,
    Live,
}

pub(crate) enum Item {
    Row(Change, Arc<NativeRecord>),
    End,
    Expired,
}

pub(crate) struct Display {
    pub delay: std::time::Duration,
    pub predicate: Option<Plan>,
    pub status: Option<usize>,
    pub critical: Option<usize>,
}

impl Display {
    fn protected(&self, row: &View<'_>) -> bool {
        if self.predicate.as_ref().is_some_and(|p| p.matches(row))
            || matches!(
                self.critical.and_then(|i| row.at(i)),
                Some(Scalar::Bool(true))
            )
        {
            return true;
        }
        let Some(Scalar::Text(status)) = self.status.and_then(|i| row.at(i)) else {
            return false;
        };
        [
            "FILLED",
            "CANCELED",
            "CANCELLED",
            "REJECTED",
            "REJECT",
            "EXPIRED",
            "DONE",
            "RISK_ALERT",
            "ALERT",
        ]
        .iter()
        .any(|v| status.eq_ignore_ascii_case(v))
    }
}

#[derive(Default)]
struct Queue {
    items: VecDeque<(Item, usize, crate::stage_trace::NativeSample)>,
    held: usize,
    live: usize,
    expired: bool,
    // Only the trailing unsealed group can be superseded. Protected events
    // seal that group as a unit, so no replacement can cross their position.
    pending: usize,
    deadline: Option<Instant>,
    sleeping: bool,
}

pub(crate) struct Reader {
    pub plan: Plan,
    wake: Arc<Notify>,
    queue: Mutex<Queue>,
    stats: Arc<Stats>,
    live_limit: usize,
    byte_limit: usize,
    topic_limit: u64,
    display: Option<Display>,
}

impl Reader {
    pub fn new(
        topic: &Topic,
        plan: Plan,
        wake: Arc<Notify>,
        live_limit: usize,
        topic_limit: u64,
        display: Option<Display>,
    ) -> Arc<Self> {
        Arc::new(Self {
            plan,
            wake,
            queue: Mutex::default(),
            stats: topic.stats.clone(),
            live_limit,
            byte_limit: topic.pin_limit,
            topic_limit,
            display,
        })
    }

    fn pin(
        &self,
        q: &mut Queue,
        item: Item,
        charge: usize,
        trace: &crate::stage_trace::NativeSample,
    ) -> bool {
        if q.held + charge > self.byte_limit
            || self
                .stats
                .held_bytes
                .fetch_update(Relaxed, Relaxed, |total| {
                    total
                        .checked_add(charge as u64)
                        .filter(|n| *n <= self.topic_limit)
                })
                .is_err()
        {
            return false;
        }
        q.held += charge;
        q.items.push_back((item, charge, trace.clone()));
        if let Some(sample) = trace {
            sample.fan_out();
        }
        true
    }

    pub(super) fn initial(
        &self,
        row: Arc<NativeRecord>,
        change: Change,
    ) -> Result<(), &'static str> {
        let cost = row.encoded_len() + 128;
        if !self.pin(&mut self.queue.lock(), Item::Row(change, row), cost, &None) {
            return Err("BUSY");
        }
        Ok(())
    }
    pub(super) fn seal(&self) {
        self.queue.lock().items.push_back((Item::End, 0, None));
        self.wake.notify_one();
    }
    pub(super) fn classify(
        &self,
        old: Option<&View<'_>>,
        new: Option<&View<'_>>,
    ) -> Option<Change> {
        if new.is_some_and(|v| self.plan.matches(v)) {
            Some(Change::Upsert)
        } else if old.is_some_and(|v| self.plan.matches(v)) {
            Some(if new.is_none() {
                Change::Delete
            } else {
                Change::FilterExit
            })
        } else {
            None
        }
    }
    pub(super) fn live(
        &self,
        row: &Arc<NativeRecord>,
        old: Option<&View<'_>>,
        new: Option<&View<'_>>,
        trace: &crate::stage_trace::NativeSample,
    ) {
        let Some(change) = self.classify(old, new) else {
            return;
        };
        let mut q = self.queue.lock();
        if q.expired {
            return;
        }
        if let Some(display) = &self.display {
            let now = Instant::now();
            let protected = change != Change::Upsert || new.is_none_or(|v| display.protected(v));
            if protected || q.deadline.is_some_and(|t| t <= now) {
                q.pending = 0;
                q.deadline = None;
            }
            if protected {
                self.stats.protected.fetch_add(1, Relaxed);
            } else {
                let first = q.items.len() - q.pending;
                let pending = q
                    .items
                    .range(first..)
                    .position(|(item, _, _)| matches!(item,Item::Row(_,r) if r.key==row.key));
                if let Some(i) = pending {
                    let (_, cost, _) = q.items.remove(first + i).unwrap();
                    q.held -= cost;
                    q.live -= 1;
                    q.pending -= 1;
                    self.stats.held_bytes.fetch_sub(cost as u64, Relaxed);
                    self.stats.replaced.fetch_add(1, Relaxed);
                }
                q.pending += 1;
                q.deadline.get_or_insert(now + display.delay);
            }
        }
        if q.live >= self.live_limit
            || !self.pin(
                &mut q,
                Item::Row(change, row.clone()),
                row.encoded_len() + 128,
                trace,
            )
        {
            self.stats.held_bytes.fetch_sub(q.held as u64, Relaxed);
            *q = Queue {
                expired: true,
                ..Default::default()
            };
            q.items.push_back((Item::Expired, 0, None));
            self.stats.expired.fetch_add(1, Relaxed);
        } else {
            q.live += 1;
        }
        self.wake.notify_one();
    }
    #[cfg(test)]
    pub fn pop(self: &Arc<Self>) -> Option<Item> {
        self.pop_traced().map(|(item, _)| item)
    }
    pub fn pop_traced(self: &Arc<Self>) -> Option<(Item, crate::stage_trace::NativeSample)> {
        let mut q = self.queue.lock();
        if q.pending != 0 && q.pending == q.items.len() {
            let deadline = q.deadline.expect("unsealed display group");
            if Instant::now() < deadline {
                if !q.sleeping {
                    q.sleeping = true;
                    let reader = Arc::downgrade(self);
                    tokio::spawn(async move {
                        tokio::time::sleep_until(deadline).await;
                        if let Some(reader) = reader.upgrade() {
                            reader.queue.lock().sleeping = false;
                            reader.wake.notify_one();
                        }
                    });
                }
                return None;
            }
            q.pending = 0;
            q.deadline = None;
        }
        let live = q.items.len() == q.live;
        let (item, cost, trace) = q.items.pop_front()?;
        if live {
            q.live -= 1;
        }
        q.held -= cost;
        self.stats.held_bytes.fetch_sub(cost as u64, Relaxed);
        if !q.items.is_empty() {
            self.wake.notify_one();
        }
        Some((item, trace))
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.stats
            .held_bytes
            .fetch_sub(self.queue.get_mut().held as u64, Relaxed);
    }
}
