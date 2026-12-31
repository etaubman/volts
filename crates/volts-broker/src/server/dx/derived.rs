//! One-to-one reference lookups and single-source event-time buckets.
//! Each source watermark advances only when its deltas have been applied.
use super::*;
use live::GAP;
use std::collections::{BTreeMap, BTreeSet};

type Images = BTreeMap<String, (Row, usize)>;

struct Column {
    right: bool,
    field: String,
    name: String,
}

pub(super) struct Join {
    pub topic: String,
    pub engine: SharedEngine,
    generation: String,
    version: u64,
    left_field: String,
    right_field: String,
    columns: Vec<Column>,
    outer: bool,
    lookup: HashMap<String, Row>,
    by_key: HashMap<String, String>,
    dependents: HashMap<String, BTreeSet<String>>,
    result: BTreeMap<String, Value>,
    bytes: usize,
    output_bytes: usize,
}

fn key_for(row: &Row, field: &str) -> Result<Option<String>, Fault> {
    if field == "$key" {
        return Ok(Some(json!(row.key).to_string()));
    }
    let Some(value) = row.data.get(field) else {
        return Ok(None);
    };
    if value.is_null() {
        return Ok(None);
    }
    ensure(value.is_string() || value.is_i64() || value.is_u64() || value.is_boolean())?;
    let key = value.to_string();
    if key.len() > 256 {
        return Err(BUDGET);
    }
    Ok(Some(key))
}

impl Join {
    pub fn new(req: &Value, name: String, engine: SharedEngine) -> Result<Self, Fault> {
        ensure(
            req["maxMatchesPerLeft"] == 1 && matches!(req["kind"].as_str(), Some("inner" | "left")),
        )?;
        let mut aliases = HashSet::new();
        let fields = req["select"].as_array().ok_or(BAD)?;
        ensure((1..=128).contains(&fields.len()))?;
        let mut columns = Vec::new();
        for v in fields {
            let name = string(&v["as"], 128)?.to_string();
            ensure(aliases.insert(name.clone()) && v.as_object().is_some_and(|m| m.len() == 3))?;
            let right = match v["source"].as_str() {
                Some("right") => true,
                Some("left") => false,
                _ => return Err(BAD),
            };
            columns.push(Column {
                field: plan::field(&v["path"])?,
                name,
                right,
            });
        }
        Ok(Self {
            topic: name,
            engine,
            generation: String::new(),
            version: 0,
            outer: req["kind"] == "left",
            left_field: plan::field(&req["leftKey"])?,
            right_field: plan::field(&req["rightKey"])?,
            columns,
            lookup: HashMap::new(),
            by_key: HashMap::new(),
            dependents: HashMap::new(),
            result: BTreeMap::new(),
            bytes: 0,
            output_bytes: 0,
        })
    }
    pub(super) fn check_projection(
        &self,
        left: Option<&crate::read_fields::Allowed>,
        right: Option<&crate::read_fields::Allowed>,
    ) -> Result<(), Fault> {
        for (reference, scope, join_key) in [
            (false, left, &self.left_field),
            (true, right, &self.right_field),
        ] {
            if let Some(names) = scope {
                if names.visible.is_some() {
                    return Err("NOT_ENTITLED");
                }
                let readable = |name: &str| name == "$key" || names.fields.contains(name);
                if !readable(join_key)
                    || self
                        .columns
                        .iter()
                        .filter(|c| c.right == reference)
                        .any(|c| !readable(&c.field))
                {
                    return Err("NOT_ENTITLED");
                }
            }
        }
        Ok(())
    }
    pub fn cut(&self) -> Value {
        json!({"topic":self.topic,"generation":self.generation,"partition":"0","offset":self.version.to_string()})
    }

    fn unlink(&mut self, key: &str) -> Option<String> {
        let value = self.by_key.remove(key)?;
        if let Some(old) = self.lookup.remove(&value) {
            self.bytes -= old.data.to_string().len() + old.key.len() + 96;
        }
        Some(value)
    }

    fn index(&mut self, row: Row) -> Result<Option<String>, Fault> {
        let Some(key) = key_for(&row, &self.right_field)? else {
            return Ok(None);
        };
        if self.lookup.contains_key(&key) {
            return Err("NON_UNIQUE_JOIN_KEY");
        }
        self.bytes += row.data.to_string().len() + row.key.len() + 96;
        if self.bytes > live::BYTES || self.lookup.len() >= live::CAP {
            return Err(BUDGET);
        }
        self.by_key.insert(row.key.clone(), key.clone());
        self.lookup.insert(key.clone(), row);
        Ok(Some(key))
    }

    fn project(&mut self, key: &str, bound: &Bound, images: &Images) -> Result<(), Fault> {
        let prior = self.result.remove(key);
        if let Some(row) = &prior {
            self.output_bytes -= row.to_string().len()
        }
        let Some((left, _)) = images.get(key) else {
            return Ok(());
        };
        let right = key_for(left, &self.left_field)?
            .as_ref()
            .and_then(|k| self.lookup.get(k));
        if right.is_none() && !self.outer {
            return Ok(());
        }
        let mut data = json!({});
        for c in &self.columns {
            let source = if c.right { right } else { Some(left) };
            let cell = source
                .map(|r| {
                    if c.field == "$key" {
                        json!(r.key)
                    } else {
                        r.data[&c.field].clone()
                    }
                })
                .unwrap_or_default();
            data[&c.name] = cell;
        }
        if !bound.matches(&data) {
            return Ok(());
        }
        let projected = if let Some(row) = prior.filter(|r| r["data"] == data) {
            row
        } else {
            json!({"key":key,"version":left.version.to_string(),"data":data,"sourceVersions":[left.version.to_string(),right.map(|r|r.version.to_string())]})
        };
        self.output_bytes += projected.to_string().len();
        if self.output_bytes > live::BYTES {
            return Err(BUDGET);
        }
        self.result.insert(key.into(), projected);
        Ok(())
    }
    pub fn left(
        &mut self,
        key: &str,
        old: Option<&Row>,
        plan: &Bound,
        images: &Images,
    ) -> Result<(), Fault> {
        if let Some(row) = old {
            if let Some(fk) = key_for(row, &self.left_field)? {
                if let Some(keys) = self.dependents.get_mut(&fk) {
                    keys.remove(key);
                    if keys.is_empty() {
                        self.dependents.remove(&fk);
                    }
                }
            }
        }
        if let Some((row, _)) = images.get(key) {
            if let Some(fk) = key_for(row, &self.left_field)? {
                self.dependents.entry(fk).or_default().insert(key.into());
            }
        }
        self.project(key, plan, images)
    }
    pub async fn initialize(&mut self, images: &Images, plan: &Bound) -> Result<(), Fault> {
        let owner = self.engine.read().await;
        self.version = owner.committed_offset();
        self.generation = owner.generation.clone();
        let pinned = live::pin_versions(&owner, live::CAP)?;
        drop(owner);
        let mut bytes = 0;
        for batch in pinned.chunks(64) {
            let rows =
                live::capture_pinned(&self.engine, &self.generation, batch, &mut bytes).await?;
            for (row, _) in rows {
                self.index(row)?;
            }
            tokio::task::yield_now().await;
        }
        for (n, k) in images.keys().enumerate() {
            self.left(k, None, plan, images)?;
            if n % 64 == 0 {
                tokio::task::yield_now().await
            }
        }
        Ok(())
    }
    pub async fn right(&mut self, plan: &Bound, images: &Images) -> Result<bool, Fault> {
        let entry = {
            let owner = self.engine.read().await;
            if owner.generation != self.generation || owner.committed_offset() < self.version {
                return Err(GAP);
            }
            if owner.committed_offset() == self.version {
                return Ok(false);
            }
            owner.volatile_log.get(self.version + 1).ok_or(GAP)?.clone()
        };
        let key = entry.mutation.key().ok_or(GAP)?.to_owned();
        let mut touched = BTreeSet::new();
        if let Some(old) = self.unlink(&key) {
            touched.insert(old);
        }
        if let Some(data) = live::image(&entry)? {
            if let Some(current) = self.index(Row {
                key,
                version: entry.offset,
                data: Arc::new(data),
            })? {
                touched.insert(current);
            }
        }
        for key in touched {
            // Walk the stable reverse index in bounded slices. The view task
            // serializes both sources, so no left edit can change it mid-slice.
            let mut last = None;
            loop {
                let Some(keys) = self.dependents.get(&key) else {
                    break;
                };
                let start = last
                    .take()
                    .map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded);
                let chunk = keys
                    .range::<String, _>((start, std::ops::Bound::Unbounded))
                    .take(64)
                    .cloned()
                    .collect::<Vec<_>>();
                if chunk.is_empty() {
                    break;
                }
                for left in &chunk {
                    self.project(left, plan, images)?;
                }
                last = chunk.last().cloned();
                tokio::task::yield_now().await;
            }
        }
        self.version = entry.offset;
        Ok(true)
    }
    pub fn rows(&self) -> Vec<Value> {
        self.result.values().cloned().collect()
    }
}

pub(super) struct Windows {
    through: u64,
    time: String,
    size: i128,
    step: i128,
    grace: i128,
    watermark: Option<i128>,
    dropped: u64,
    buckets: BTreeMap<i128, aggregate::Groups>,
    request: Value,
    event_count: usize,
    bytes: usize,
    final_count: u64,
}
impl Windows {
    pub fn new(req: &Value) -> Result<Self, Fault> {
        let w = &req["window"];
        ensure(req["latePolicy"] == "drop")?;
        let size = integer(w, "sizeMs", 0, 86_400_000)?;
        let delay = w["allowedLatenessMs"].as_u64().ok_or(BAD)?;
        ensure(size > 0 && delay <= 86_400_000)?;
        let step = match w["kind"].as_str() {
            Some("tumbling") if w.get("stepMs").is_none() => size,
            Some("sliding") => integer(w, "stepMs", 0, size)?,
            _ => return Err(BAD),
        };
        ensure(step > 0 && size.div_ceil(step) <= 16)?;
        aggregate::Groups::new(req)?;
        Ok(Self {
            through: 0,
            time: plan::field(&req["timeField"])?,
            size: i128::from(size) * 1_000_000,
            step: i128::from(step) * 1_000_000,
            grace: i128::from(delay) * 1_000_000,
            watermark: None,
            dropped: 0,
            buckets: BTreeMap::new(),
            request: req.clone(),
            event_count: 0,
            bytes: 0,
            final_count: 0,
        })
    }
    pub fn metadata(&self) -> Value {
        json!({"watermarkNs":self.watermark.map(|v|v.to_string()),"lateDropped":self.dropped.to_string(),"finalCount":self.final_count.to_string()})
    }
    /// Source positions include tombstones. They advance the cut but carry no
    /// event-time observation. Reject holes before touching any open group.
    pub fn observe(&mut self, offset: u64, row: Option<&Value>) -> Result<bool, Fault> {
        if offset <= self.through {
            return Ok(false);
        }
        if self.through.checked_add(1) != Some(offset) {
            return Err(GAP);
        }
        if let Some(data) = row {
            self.apply(data)?;
        }
        self.through = offset;
        Ok(true)
    }
    fn apply(&mut self, row: &Value) -> Result<(), Fault> {
        let s = row.get(&self.time).and_then(Value::as_str).ok_or(BAD)?;
        let time = s.parse::<i64>().map_err(|_| BAD)?;
        ensure(time.to_string() == s)?;
        let time = i128::from(time);
        let edge = time.div_euclid(self.step) * self.step;
        let mut late = false;
        let charge = row.to_string().len() + 128;
        for index in 0..self.size.div_euclid(self.step) + 1 {
            let start = edge - index * self.step;
            let end = start + self.size;
            if time >= end {
                break;
            }
            if self.watermark.is_some_and(|old| old >= end) {
                late = true;
                continue;
            }
            self.event_count += 1;
            self.bytes += charge;
            if self.event_count > live::CAP || self.bytes > live::BYTES {
                return Err(BUDGET);
            }
            if let std::collections::btree_map::Entry::Vacant(e) = self.buckets.entry(start) {
                e.insert(aggregate::Groups::new(&self.request)?);
            }
            self.buckets.get_mut(&start).ok_or(BAD)?.adjust(row, true)?;
        }
        if late {
            self.dropped += 1;
        }
        self.watermark = Some(self.watermark.unwrap_or(i128::MIN).max(time - self.grace));
        Ok(())
    }
    pub fn rows(&mut self, offset: u64) -> Result<Vec<Value>, Fault> {
        let mut output = Vec::new();
        let mut bytes = 0;
        self.final_count = 0;
        for (start, bucket) in &mut self.buckets {
            let end = *start + self.size;
            let is_final = self.watermark.is_some_and(|watermark| watermark >= end);
            for mut item in bucket.settle(offset) {
                let key = json!([item["key"], start.to_string(), end.to_string()]).to_string();
                ensure(key.len() <= 256)?;
                item["key"] = json!(key);
                item["data"]["windowStartNs"] = json!(start.to_string());
                item["data"]["windowEndNs"] = json!(end.to_string());
                item["data"]["final"] = json!(is_final);
                if is_final {
                    self.final_count += 1;
                }
                bytes += item.to_string().len() + 1;
                if bytes > live::BYTES || output.len() >= live::CAP {
                    return Err(BUDGET);
                }
                output.push(item);
            }
        }
        Ok(output)
    }
}

#[cfg(test)]
mod window_tests {
    use super::*;
    fn definition(size: u64) -> Value {
        json!({"timeField":"/t","groupBy":[],"latePolicy":"drop","measures":[{"as":"volume","fn":"sum","field":"/n"}],
            "window":{"kind":"sliding","sizeMs":size,"stepMs":250,"allowedLatenessMs":200}})
    }
    #[test]
    fn four_overlapping_buckets_remain_open_while_idle_and_reject_excess_overlap() {
        let mut clock = Windows::new(&definition(1000)).unwrap();
        clock
            .apply(&json!({"t":"1000000000","n":"9007199254740993"}))
            .unwrap();
        let open = clock.rows(1).unwrap();
        assert_eq!(open.len(), 4);
        assert!(open
            .iter()
            .all(|r| r["data"]["volume"] == "9007199254740993" && r["data"]["final"] == false));
        let before = clock.metadata();
        assert_eq!(before["watermarkNs"], "800000000");
        for _ in 0..100 {
            assert_eq!(clock.rows(1).unwrap(), open);
            assert_eq!(clock.metadata(), before);
        }
        assert!(Windows::new(&definition(4250)).is_err());
        for invalid in [
            json!("+1"),
            json!("1.0"),
            json!("1e9"),
            json!("9223372036854775808"),
            json!(100),
            Value::Null,
        ] {
            assert!(clock.apply(&json!({"t":invalid,"n":4})).is_err());
        }
        assert_eq!(clock.metadata(), before);
    }
    #[test]
    fn replayed_window_offsets_are_idempotent_and_holes_are_terminal() {
        let mut cfg = definition(1000);
        cfg["window"] = json!({"kind":"tumbling","sizeMs":1000,"allowedLatenessMs":200});
        let mut clean = Windows::new(&cfg).unwrap();
        let mut retry = Windows::new(&cfg).unwrap();
        for (index, tick) in [Some(999), None, Some(1000), Some(1200), Some(500)]
            .into_iter()
            .enumerate()
        {
            let offset = index as u64 + 1;
            let doc = tick.map(|ms| json!({"t":(i64::from(ms)*1_000_000).to_string(),"n":10}));
            clean.observe(offset, doc.as_ref()).unwrap();
            assert!(retry.observe(offset, doc.as_ref()).unwrap());
            let stable = retry.rows(offset).unwrap();
            let prior = retry.metadata();
            for repeated in 1..=offset {
                assert!(!retry
                    .observe(repeated, Some(&json!({"t":"9999999999999","n":99})))
                    .unwrap());
            }
            assert_eq!(retry.rows(offset).unwrap(), stable);
            assert_eq!(retry.rows(offset).unwrap(), clean.rows(offset).unwrap());
            assert_eq!(retry.metadata(), prior);
            assert_eq!(retry.metadata(), clean.metadata());
        }
        assert_eq!(retry.metadata()["lateDropped"], "1");
        assert_eq!(retry.metadata()["watermarkNs"], "1000000000");
        assert_eq!(retry.observe(7, None), Err(GAP));
        assert_eq!(retry.through, 5);
    }

    #[test]
    fn retained_window_input_never_exceeds_event_or_byte_budgets() {
        for large in [true, false] {
            let mut clock = Windows::new(&definition(1000)).unwrap();
            let padding = if large {
                "p".repeat(16384)
            } else {
                String::new()
            };
            let record = json!({"t":"1000000000","n":1,"pad":padding});
            let mut offset = 1;
            loop {
                match clock.observe(offset, Some(&record)) {
                    Ok(true) => offset += 1,
                    Err(BUDGET) => break,
                    other => panic!("unexpected window result {other:?}"),
                }
                assert!(clock.bytes <= live::BYTES && clock.event_count <= live::CAP);
            }
            assert_eq!(clock.through, offset - 1);
            if large {
                assert!(clock.through < 100)
            } else {
                assert_eq!(clock.through, 1024);
            }
        }
    }

    #[test]
    fn signed_boundaries_never_revise_a_closed_bucket() {
        let mut cfg = definition(1000);
        cfg["window"] = json!({"kind":"tumbling","sizeMs":1000,"allowedLatenessMs":200});
        let mut buckets = Windows::new(&cfg).unwrap();
        for (ms, qty) in [(-1i64, 2), (999, 10), (1000, 20), (1200, 0)] {
            buckets
                .apply(&json!({"t":(ms*1000000).to_string(),"n":qty}))
                .unwrap();
        }
        let rows = buckets.rows(4).unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0]["data"]["windowStartNs"], "-1000000000");
        assert_eq!(rows[1]["data"]["volume"], "10");
        assert_eq!(rows[1]["data"]["final"], true);
        assert_eq!(rows[2]["data"]["volume"], "20");
        assert_eq!(buckets.metadata()["watermarkNs"], "1000000000");
        buckets.apply(&json!({"t":"500000000","n":99})).unwrap();
        assert_eq!(buckets.rows(5).unwrap(), rows);
        assert_eq!(buckets.metadata()["lateDropped"], "1");
    }
}
