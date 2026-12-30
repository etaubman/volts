//! Deliver a ready prefix to independent plain wire sessions under the owner lock.
//! There is never a timer or a wait for another write. Every queued frame still
//! consumes one permit on its original bounded channel and owns its body lease.
use super::*;

const PREFIX: usize = 16;
const BYTE_LIMIT: usize = 64 * 1024;
const MAX_SLOTS: usize = 32;

#[derive(Default)]
pub(super) struct WireFanout {
    pub(super) active: bool,
    entries: Vec<(Arc<str>, ChangeBody)>,
    bytes: usize,
}

/// Only a synchronous write and the WAL backlog check are exposed. The engine
/// cannot change subscribers or release its lock until this guard is dropped.
pub(crate) struct OwnerDelivery<'a>(&'a mut Engine);

impl OwnerDelivery<'_> {
    pub(crate) fn write_queued(
        &mut self,
        write: PreparedWrite,
        producer: Producer<'_>,
        retired: &mut RetiredValues,
    ) -> Result<Ack, VoltsError> {
        self.0.write_inner(write, producer, Some(retired))
    }

    #[cfg(test)]
    pub(crate) fn write(
        &mut self,
        write: PreparedWrite,
        producer: Producer<'_>,
    ) -> Result<Ack, VoltsError> {
        self.0.write(write, producer)
    }

    pub(crate) fn wal_sync_behind(&self) -> bool {
        self.0.wal_sync_behind()
    }
}

impl Drop for OwnerDelivery<'_> {
    fn drop(&mut self) {
        if self.0.wire_fanout.active {
            self.0.wire_fanout.active = false;
            if std::thread::panicking() {
                // A later write can panic before its state mutation finishes.
                // Preserve the previously committed prefix only.
                let through = self.0.state.committed_offset();
                self.0
                    .wire_fanout
                    .entries
                    .retain(|(_, c)| c.offset <= through);
                self.0.wire_fanout.bytes = self
                    .0
                    .wire_fanout
                    .entries
                    .iter()
                    .map(|(_, c)| c.body.len())
                    .sum();
            }
            self.0.flush_wire_fanout();
        }
    }
}

impl Engine {
    pub(crate) fn owner_delivery(&mut self) -> OwnerDelivery<'_> {
        self.wire_fanout.active = self.can_batch_wire_fanout();
        OwnerDelivery(self)
    }

    fn can_batch_wire_fanout(&self) -> bool {
        if self.direct_wire_shape_count < 2
            || self.slots.len() > MAX_SLOTS
            || self.direct_wire_shape_count as usize != self.active_subscription_count()
            || !self.shared_fanout.skip_idle_flush()
            || crate::stage_trace::recording_global().is_some()
        {
            return false;
        }
        // Reordering the nested loops for two subscriptions on one connection
        // would change the order in which that socket sees their frames.
        for (i, item) in self.slots.iter().enumerate() {
            let Some(slot) = item else { continue };
            let Some(DeliverySink::Wire(sink)) = &slot.sink else {
                return false;
            };
            if !slot.direct_wire_shape
                || !Self::slot_direct_wire_shape_eligible(&self.topic_name, slot)
                || slot.slow.policy != SlowClientPolicy::default()
                || slot.slow.disconnected
                || slot.slow.backlog_len() != 0
                || slot.slow.catchup_len() != 0
                || sink.priority.is_some()
                || self.slots[..i].iter().flatten().any(|other| {
                    matches!(&other.sink,
                    Some(DeliverySink::Wire(w)) if w.normal.same_channel(&sink.normal))
                })
            {
                return false;
            }
        }
        true
    }

    // A viewport may share any ordinary wire queue. Check at the same point
    // as each commit, including a registration partway through an owner hold.
    pub(super) fn viewport_needs_wire_barrier(
        &mut self,
        registry: &crate::viewport::ViewportRegistry,
    ) -> bool {
        if !registry.topic_has_feeds(&self.topic_name) {
            return false;
        }
        self.flush_wire_fanout();
        self.wire_fanout.active = false;
        true
    }

    pub(super) fn offer_wire_fanout(
        &mut self,
        offset: u64,
        key: &Arc<str>,
        prepared: &PreparedMutation,
        doc: Option<&StoredDoc>,
    ) -> bool {
        let Some(doc) = doc.filter(|d| {
            matches!(prepared, PreparedMutation::Replace(_))
                && d.text
                    .len()
                    .saturating_add(key.len().saturating_mul(6))
                    .saturating_add(128)
                    <= BYTE_LIMIT
        }) else {
            // No following delete, filter transition or wide record may pass a
            // staged upsert. Resume ordinary delivery for the rest of the hold.
            self.flush_wire_fanout();
            self.wire_fanout.active = false;
            return false;
        };
        let body = crate::frame::shared_upsert_body(offset, key, &doc.text);
        if self.wire_fanout.bytes + body.len() > BYTE_LIMIT {
            self.flush_wire_fanout();
        }
        let batch = &mut self.wire_fanout;
        batch.bytes += body.len();
        batch.entries.push((
            key.clone(),
            ChangeBody {
                offset,
                upsert: true,
                delta: false,
                body,
            },
        ));
        if batch.entries.len() == PREFIX {
            self.flush_wire_fanout();
        }
        true
    }

    fn flush_wire_fanout(&mut self) {
        // Move the staging buffer out so that unwinding partway through a
        // send can never attempt to dispatch the same prefix twice.
        if self.wire_fanout.entries.is_empty() {
            return;
        }
        let mut batch = std::mem::take(&mut self.wire_fanout);
        let Some((_, last)) = batch.entries.last() else {
            return;
        };
        let count = batch.entries.len();
        let mut reserved = 0u64;
        let mut delivery = Delivery::new(&self.topic_name, &self.counters, None, None);
        for slot in self.slots.iter_mut().flatten() {
            delivery.eligible += count as u64;
            let sink = slot
                .sink
                .as_ref()
                .expect("fixed membership during owner hold");
            let DeliverySink::Wire(wire) = sink else {
                unreachable!("wire sessions only")
            };
            // Reserve credits once per ready prefix. Do not hold a reservation
            // across an await. On pressure preserve the normal per-ID policy.
            if count <= wire.normal.max_capacity() {
                if let Ok(permits) = wire.normal.try_reserve_many(count) {
                    let depth = sink.logical_queue_depth().saturating_sub(1);
                    for (permit, (key, change)) in permits.zip(&batch.entries) {
                        permit.send(change.clone().into_frame_wire(
                            &slot.wire,
                            slot.dseq,
                            key.clone(),
                        ));
                        slot.dseq += 1;
                    }
                    slot.slow.note_shared_range_admitted(sink, last.offset);
                    reserved += count as u64;
                    delivery.enqueued += count as u64;
                    delivery.depth = delivery.depth.max(Some(depth as u64));
                    continue;
                }
            }
            for (key, change) in &batch.entries {
                let frame = change
                    .clone()
                    .into_frame_wire(&slot.wire, slot.dseq, key.clone());
                slot.dseq += 1;
                deliver(slot, frame, &mut delivery);
            }
        }
        let c = &self.counters.wire_fanout;
        c.prefixes.fetch_add(1, Ordering::Relaxed);
        c.changes.fetch_add(count as u64, Ordering::Relaxed);
        c.reserved_frames.fetch_add(reserved, Ordering::Relaxed);
        c.fallback_frames
            .fetch_add(delivery.eligible - reserved, Ordering::Relaxed);
        if direct_single_reader_wire_enabled() {
            self.counters
                .direct_single_reader
                .fallback_multi_subscriber
                .fetch_add(count as u64, Ordering::Relaxed);
        }
        batch.entries.clear();
        batch.bytes = 0;
        self.wire_fanout = batch;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn setup(cap: usize, shared: bool) -> (Engine, Vec<mpsc::Receiver<OutFrame>>) {
        let mut engine = Engine::new(
            "g".into(),
            "plain".into(),
            "t".into(),
            Arc::new(Counters::default()),
            512,
            1024,
            512,
        );
        let mut receivers = Vec::new();
        let (tx, rx) = mpsc::channel(cap);
        receivers.push(rx);
        for i in 0..3 {
            let sender = if i == 0 || shared {
                tx.clone()
            } else {
                let (t, r) = mpsc::channel(128);
                receivers.push(r);
                t
            };
            engine
                .subscribe(
                    format!("sub{i}"),
                    Filter::match_all(),
                    SubscribeOptions::default(),
                    "s",
                    Some(DeliverySink::Wire(SessionWireSink::single(sender))),
                    None,
                )
                .unwrap();
        }
        (engine, receivers)
    }
    #[test]
    fn viewport_activation_cannot_overtake_an_ordinary_frame_on_a_shared_socket() {
        let (mut engine, mut rxs) = setup(1, false);
        let registry = crate::viewport::ViewportRegistry::new();
        let tx = match engine.slots[0].as_ref().unwrap().sink.as_ref().unwrap() {
            DeliverySink::Wire(w) => w.normal.clone(),
            _ => unreachable!(),
        };
        let mut owner = engine.owner_delivery();
        owner.write(job(1), None).unwrap();
        registry.register_topic_feed(vec![owner.0.topic_name.to_string()], 1);
        assert!(owner.0.viewport_needs_wire_barrier(&registry));
        assert!(!owner.0.wire_fanout.active);
        assert!(tx.try_send(OutFrame::from_text("{}".into())).is_err());
        assert_eq!(drain(&mut rxs[0])[0]["op"], "UPSERT");
    }
    #[test]
    fn committed_prefix_survives_unwind_and_cannot_be_replayed() {
        let (mut engine, mut rxs) = setup(4, false);
        let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut owner = engine.owner_delivery();
            owner.write(job(2), None).unwrap();
            panic!("injected after committed write");
        }));
        assert!(failure.is_err());
        assert!(!engine.wire_fanout.active);
        assert!(engine.wire_fanout.entries.is_empty());
        for rx in &mut rxs {
            assert_eq!(drain(rx).len(), 1)
        }
    }
    #[test]
    fn one_stalled_reader_does_not_block_other_consumers() {
        let (mut engine, mut rxs) = setup(1, false);
        for base in 0..8 {
            let mut owner = engine.owner_delivery();
            for i in 0..16 {
                owner.write(job(100 + base * 16 + i), None).unwrap();
            }
            drop(owner);
            for rx in &mut rxs[1..] {
                assert_eq!(drain(rx).len(), 16);
            }
        }
        assert_eq!(drain(&mut rxs[0]).len(), 1);
        assert_eq!(engine.slots[0].as_ref().unwrap().dropped, 127);
        assert_eq!(
            engine
                .counters
                .wire_fanout
                .reserved_frames
                .load(Ordering::Relaxed),
            256
        );
        assert_eq!(
            engine
                .counters
                .wire_fanout
                .fallback_frames
                .load(Ordering::Relaxed),
            128
        );
    }
    fn job(i: usize) -> PreparedWrite {
        let delete = i == 19;
        PreparedWrite::publish(
            "key\"λ".into(),
            (!delete).then(|| json!({"i":i})),
            delete,
            None,
            None,
        )
        .unwrap()
    }
    fn drain(rx: &mut mpsc::Receiver<OutFrame>) -> Vec<Value> {
        let mut out = vec![];
        while let Ok(f) = rx.try_recv() {
            out.push(f.to_value())
        }
        out
    }
    #[test]
    fn wire_fanout_matches_ordinary_order_through_partial_prefix_delete_and_pressure() {
        for cap in [1, 16, 128] {
            let (mut reference, mut ordinary) = setup(cap, false);
            let (mut engine, mut batched) = setup(cap, false);
            for first in [0, 32, 64] {
                let mut owner = engine.owner_delivery();
                assert!(owner.0.wire_fanout.active);
                for i in first..first + 32 {
                    reference.write(job(i), None).unwrap();
                    owner.write(job(i), None).unwrap();
                }
                drop(owner);
                for (a, b) in ordinary.iter_mut().zip(&mut batched) {
                    let expected = drain(a);
                    assert!(!expected.is_empty());
                    assert_eq!(expected, drain(b));
                }
                for (a, b) in reference
                    .slots
                    .iter()
                    .flatten()
                    .zip(engine.slots.iter().flatten())
                {
                    assert_eq!(
                        (a.dseq, a.dropped, a.slow.delivered_through()),
                        (b.dseq, b.dropped, b.slow.delivered_through())
                    );
                }
            }
        }
    }
    #[test]
    fn wire_fanout_flushes_one_idle_update_and_fences_shared_sockets() {
        let (mut eng, mut receivers) = setup(2, false);
        eng.owner_delivery().write(job(1), None).unwrap();
        for receiver in &mut receivers {
            assert_eq!(drain(receiver).len(), 1);
        }
        let (mut shared, mut rx) = setup(8, true);
        assert!(!shared.can_batch_wire_fanout());
        shared.owner_delivery().write(job(1), None).unwrap();
        assert_eq!(drain(&mut rx[0]).len(), 3);
    }
}
