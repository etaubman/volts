//! A session owns its ranked window. Its index starts at one owner cut and
//! advances only by the exact FIFO changes captured after that cut. Moving
//! changes the visible slice, never the subscription's source position.
use super::*;
use crate::native::{Key, Stats};
use std::cmp::Reverse;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Rank {
    Asc(Key),
    Desc(Reverse<Key>),
}
pub(super) struct Window {
    order: BTreeMap<(Rank, String), Arc<NativeRecord>>,
    ranks: BTreeMap<String, Rank>,
    ordinal: usize,
    desc: bool,
    offset: usize,
    limit: usize,
    bytes: u64,
    budget: u64,
    stats: Arc<Stats>,
}
impl Drop for Window {
    fn drop(&mut self) {
        self.stats.held_bytes.fetch_sub(self.bytes, Relaxed);
    }
}
fn cost(row: &NativeRecord) -> u64 {
    (384 + 2 * row.key.len() + 3 * row.encoded_len()) as u64
}
impl Window {
    fn rank(&self, topic: &Topic, body: &[u8]) -> Result<Rank> {
        let l = &topic.layout;
        let view = l.decode(l.canonical(), body).map_err(|_| "CORRUPT_LOG")?;
        let key = Key::new(view.at(self.ordinal).ok_or(BAD)?)?;
        Ok(if self.desc {
            Rank::Desc(Reverse(key))
        } else {
            Rank::Asc(key)
        })
    }
    fn update(&mut self, topic: &Topic, change: Change, r: Arc<NativeRecord>) -> Result<()> {
        if change != Change::Snapshot {
            // The previous displayed rank can differ from the immediate
            // preimage when intermediate quotes have been superseded.
            if let Some(rank) = self.ranks.remove(&r.key) {
                if let Some(old) = self.order.remove(&(rank, r.key.clone())) {
                    self.bytes -= cost(&old);
                    self.stats.held_bytes.fetch_sub(cost(&old), Relaxed);
                }
            }
        }
        if matches!(change, Change::Snapshot | Change::Upsert) {
            let rank = self.rank(topic, r.body.as_deref().ok_or(BAD)?)?;
            let amount = cost(&r);
            if self.bytes + amount > topic.pin_limit as u64
                || self
                    .stats
                    .held_bytes
                    .fetch_update(Relaxed, Relaxed, |b| {
                        b.checked_add(amount).filter(|n| *n <= self.budget)
                    })
                    .is_err()
            {
                return Err("QUERY_BUDGET_EXCEEDED");
            }
            self.bytes += amount;
            self.ranks.insert(r.key.clone(), rank.clone());
            self.order.insert((rank, r.key.clone()), r);
        }
        Ok(())
    }
    fn slice(&self) -> Vec<Arc<NativeRecord>> {
        self.order
            .values()
            .skip(self.offset)
            .take(self.limit)
            .cloned()
            .collect()
    }
}

impl Subscription {
    fn render(&self, r: &NativeRecord, index: usize) -> Result<Value> {
        let l = &self.topic.layout;
        let view = l
            .decode(l.canonical(), r.body.as_deref().ok_or(BAD)?)
            .map_err(|_| "CORRUPT_LOG")?;
        let data = match &self.selected {
            Some(fields) => view.to_json_selected(fields),
            None => view.to_json(),
        };
        self.topic.stats.json_output.fetch_add(1, Relaxed);
        Ok(
            json!({"topic":l.topic(),"key":r.key,"version":r.version.to_string(),"index":index,"data":data}),
        )
    }

    fn delta(
        &self,
        sid: &str,
        rid: &str,
        before: &[Arc<NativeRecord>],
        after: &[Arc<NativeRecord>],
    ) -> Result<Value> {
        let mut leave = Vec::new();
        let mut enter = Vec::new();
        let mut reposition = Vec::new();
        let mut bytes = 1024;
        for old in before {
            if !after.iter().any(|r| r.key == old.key) {
                leave.push(json!({"topic":self.topic.layout.topic(),"key":old.key}));
            }
        }
        for (i, row) in after.iter().enumerate() {
            let list = match before.iter().enumerate().find(|(_, r)| r.key == row.key) {
                Some((j, old)) if i == j && old.offset == row.offset => continue,
                Some(_) => &mut reposition,
                None => &mut enter,
            };
            let rendered = self.render(row, i)?;
            bytes += rendered.to_string().len();
            if bytes > DEFAULT_LIMITS.max_frame_bytes {
                return Err("TOO_LARGE");
            }
            list.push(rendered);
        }
        let v = json!({"op":"VIEWPORT_DELTA","rid":rid,"sid":sid,"subId":sid,"epoch":self.handle,
            "dseq":self.dseq.to_string(),"committedOffset":self.cut.to_string(),
            "leave":leave,"enter":enter,"reposition":reposition});
        if v.to_string().len() > DEFAULT_LIMITS.max_frame_bytes {
            return Err("TOO_LARGE");
        }
        Ok(v)
    }
    pub(super) fn advance_window(
        &mut self,
        sid: &str,
        change: Change,
        row: Arc<NativeRecord>,
        out: &mut WsOut,
    ) -> Result<()> {
        let w = self.window.as_mut().ok_or(BAD)?;
        let before = w.slice();
        self.cut = row.offset;
        w.update(&self.topic, change, row)?;
        let after = w.slice();
        let frame = self.delta(sid, "0", &before, &after)?;
        out.push_text(frame.to_string());
        Ok(())
    }
}

impl Session {
    pub(super) async fn native_viewport(&mut self, req: &Value, rid: &str) -> Result<()> {
        check_keys(
            req,
            &[
                "op",
                "rid",
                "subId",
                "sid",
                "topic",
                "where",
                "orderBy",
                "sort",
                "offset",
                "limit",
                "conflationScope",
                "conflationMs",
                "criticalEvent",
            ],
        )?;
        let (sid, spec) = parse_subscribe_viewport(req).map_err(|_| BAD)?;
        if sid.len() > 128 || spec.limit > 256 || self.native.codec != Codec::Json {
            return Err(UNSUPPORTED);
        }
        self.check_native_sid(&sid)?;
        let revision = self.state.auth.revision();
        let topic = self
            .state
            .topics
            .native_topic(label(&req["topic"])?)
            .ok_or(UNSUPPORTED)?
            .clone();
        let l = &topic.layout;
        if self
            .entitlement_error(Action::Subscribe, l.topic(), rid, Some(&sid))
            .is_some()
        {
            return Err("DENIED");
        }
        let (plan, selected) = self.native_plan(&topic, req.get("where"), None)?;
        let field = spec.order_by.field.strip_prefix('/').ok_or(BAD)?;
        let field = if field == "key" {
            l.schema().manifest().key.as_str()
        } else {
            field
        };
        if selected.as_ref().is_some_and(|a| !a.contains(field)) {
            return Err("DENIED");
        }
        let ordinal = l.field(field).ok_or(BAD)?;
        let display = self.native_display(&topic, req)?;
        let handle = number()?;
        let (reader, window, cut) = {
            let mut guard = topic.engine.write().await;
            let o = guard.native.as_mut().ok_or(UNSUPPORTED)?;
            let mut w = Window {
                order: BTreeMap::new(),
                ranks: BTreeMap::new(),
                ordinal,
                desc: spec.order_by.desc,
                offset: spec.offset,
                limit: spec.limit,
                bytes: 0,
                budget: o.hold_limit(),
                stats: topic.stats.clone(),
            };
            o.visit(&plan, |r| w.update(&topic, Change::Snapshot, r))?;
            let reader = Reader::new(
                &topic,
                plan,
                self.native.wake.clone(),
                self.state
                    .delivery_queue_capacity
                    .saturating_add(self.state.slow_client.backlog),
                o.hold_limit(),
                display,
            );
            let cut = o.subscribe(&reader, Start::Live)?;
            (reader, w, cut)
        };
        let sub = Subscription {
            reader,
            topic,
            handle,
            topic_handle: 0,
            revision,
            codec: Codec::Json,
            fixed: false,
            selected,
            start: Start::Live,
            count: 0,
            dseq: 0,
            cut,
            window: Some(window),
        };
        let mut rows = Vec::with_capacity(spec.limit);
        let mut bytes = 1024;
        for (i, r) in sub.window.as_ref().unwrap().slice().iter().enumerate() {
            let data = sub.render(r, i)?;
            bytes += data.to_string().len() + 1;
            if bytes > DEFAULT_LIMITS.max_frame_bytes {
                return Err("TOO_LARGE");
            }
            rows.push(data);
        }
        if self.state.auth.revision() != revision {
            return Err("POLICY_CHANGED");
        }
        self.feed_value(&json!({"op":"ACCEPTED","rid":rid,"sid":sid,"epoch":handle}))
            .await;
        self.feed_value(&json!({"op":"VIEWPORT_BEGIN","rid":rid,"subId":sid,"offset":spec.offset,"limit":spec.limit,"committedOffset":cut.to_string()})).await;
        self.feed_value(&json!({"op":"VIEWPORT_ROWS","rid":rid,"subId":sid,"rows":rows}))
            .await;
        self.feed_value(&json!({"op":"VIEWPORT_END","rid":rid,"subId":sid,"count":rows.len()}))
            .await;
        self.my_sids.insert(sid.clone());
        self.sid_topics
            .insert(sid.clone(), sub.topic.layout.topic().to_owned());
        self.native.subs.insert(sid, sub);
        Ok(())
    }

    pub(super) async fn move_native(&mut self, req: &Value, rid: &str) -> Result<()> {
        check_keys(req, &["op", "rid", "subId", "offset", "limit"])?;
        let sid = label(&req["subId"])?;
        let sub = self.native.subs.get_mut(sid).ok_or(BAD)?;
        if sub.revision != self.state.auth.revision() {
            return Err("POLICY_CHANGED");
        }
        let window = sub.window.as_mut().ok_or(BAD)?;
        let before = window.slice();
        let offset =
            crate::viewport::parse_viewport_limit(req.get("offset"), "offset", 0, 1_000_000)
                .map_err(|_| BAD)?;
        let limit = crate::viewport::parse_viewport_limit(req.get("limit"), "limit", 50, 256)
            .map_err(|_| BAD)?;
        let old = (window.offset, window.limit);
        (window.offset, window.limit) = (offset, limit);
        let after = window.slice();
        sub.dseq += 1;
        match sub.delta(sid, rid, &before, &after) {
            Ok(frame) => self.feed_value(&frame).await,
            Err(e) => {
                let window = sub.window.as_mut().unwrap();
                (window.offset, window.limit) = old;
                sub.dseq -= 1;
                return Err(e);
            }
        }
        Ok(())
    }
}
