//! Wire-level accounting for the DESKTOP_ACCEPT gate: what each subscriber should have
//! received for the publishes the broker acknowledged, compared with what arrived on its
//! socket. Pure so the failure reporting is testable without a broker.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde::Serialize;
use serde_json::Value;

#[derive(Debug, Clone)]
pub struct Published {
    pub rid: String,
    pub topic: String,
    pub key: String,
    pub data: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub enum EffectKind {
    Upsert,
    Remove,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct Effect {
    pub offset: u64,
    pub key: String,
    pub kind: EffectKind,
}

/// An effect a subscriber must see, with the published document an UPSERT must carry.
#[derive(Debug, Clone)]
pub struct Due<'a> {
    pub effect: Effect,
    pub data: Option<&'a Value>,
}

/// Members the broker fills in when a publisher leaves them out.
const FILLED_IN: [&str; 4] = ["orderId", "filled", "status", "region"];

/// Whether `delivered` is the `published` document, give or take [`FILLED_IN`].
fn carries(delivered: &Value, published: &Value) -> bool {
    let (Some(delivered), Some(published)) = (delivered.as_object(), published.as_object()) else {
        return delivered == published;
    };
    published.iter().all(|(k, v)| delivered.get(k) == Some(v))
        && delivered
            .keys()
            .all(|k| published.contains_key(k) || FILLED_IN.contains(&k.as_str()))
}

/// A subscription's `where` clause, evaluated on the published document.
pub type RowFilter<'a> = &'a dyn Fn(&Value) -> bool;

pub struct Subscription<'a> {
    pub topic: &'a str,
    pub filter: Option<RowFilter<'a>>,
}

/// Every applied publish on the subscription's topic, in commit order, as the effect a
/// subscriber must see: an UPSERT while the row matches the filter, one REMOVE when it
/// stops matching, nothing while it stays outside.
pub fn expected_effects<'a>(
    sub: &Subscription<'_>,
    published: &'a [Published],
    applied: &BTreeMap<String, u64>,
) -> Vec<Due<'a>> {
    let mut on_topic: Vec<(u64, &Published)> = published
        .iter()
        .filter(|p| p.topic == sub.topic)
        .filter_map(|p| applied.get(&p.rid).map(|&o| (o, p)))
        .collect();
    // Request order and receipt arrival order can both differ from commit
    // order. Only the assigned topic offsets tell us which version of a key
    // was visible when a later publish changed its filter membership.
    on_topic.sort_by_key(|(o, _)| *o);
    let mut in_view = BTreeSet::new();
    let mut out = Vec::new();
    for (offset, p) in on_topic {
        let matches = sub.filter.is_none_or(|f| f(&p.data));
        let kind = if matches {
            in_view.insert(p.key.clone());
            EffectKind::Upsert
        } else if in_view.remove(&p.key) {
            EffectKind::Remove
        } else {
            continue;
        };
        out.push(Due {
            data: (kind == EffectKind::Upsert).then_some(&p.data),
            effect: Effect {
                offset,
                key: p.key.clone(),
                kind,
            },
        });
    }
    out
}

#[derive(Debug, Default, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SubscriberReport {
    pub sid: String,
    pub expected: usize,
    pub delivered: usize,
    pub missing: Vec<Effect>,
    pub duplicates: Vec<Effect>,
    pub unexpected: Vec<Effect>,
    /// Delivered with a document other than the one published at that offset.
    pub corrupted: Vec<Effect>,
    pub out_of_order: usize,
    /// `(after, next)` for every hole in the subscription's `dseq` numbering.
    pub dseq_gaps: Vec<(u64, u64)>,
    /// The final barrier publish arrived (every earlier frame is due by then).
    pub saw_barrier: bool,
    /// ERROR frames addressed to the subscription (e.g. SLOW_CLIENT before a disconnect).
    pub errors: Vec<String>,
}

impl SubscriberReport {
    pub fn ok(&self) -> bool {
        self.missing.is_empty()
            && self.duplicates.is_empty()
            && self.unexpected.is_empty()
            && self.corrupted.is_empty()
            && self.out_of_order == 0
            && self.dseq_gaps.is_empty()
            && self.saw_barrier
            && self.errors.is_empty()
    }

    pub fn describe(&self) -> String {
        fn first(e: &[Effect]) -> String {
            let shown: Vec<String> = e
                .iter()
                .take(5)
                .map(|e| format!("{:?} {}@{}", e.kind, e.key, e.offset))
                .collect();
            shown.join(", ")
        }
        format!(
            "{}: expected {} delivered {}; missing {} [{}]; duplicates {} [{}]; unexpected {} [{}]; \
             corrupted {} [{}]; \
             out_of_order {}; dseq_gaps {:?}; barrier {}; errors {:?}",
            self.sid,
            self.expected,
            self.delivered,
            self.missing.len(),
            first(&self.missing),
            self.duplicates.len(),
            first(&self.duplicates),
            self.unexpected.len(),
            first(&self.unexpected),
            self.corrupted.len(),
            first(&self.corrupted),
            self.out_of_order,
            self.dseq_gaps,
            if self.saw_barrier { "seen" } else { "MISSING" },
            self.errors,
        )
    }
}

fn parse_u64(v: &Value) -> Option<u64> {
    match v {
        Value::String(s) => s.parse().ok(),
        Value::Number(n) => n.as_u64(),
        _ => None,
    }
}

/// Compare the frames one subscriber's socket delivered with its expected effects.
/// `barrier` is the offset of the final publish on the topic.
pub fn reconcile_subscriber(
    sid: &str,
    expected: &[Due<'_>],
    frames: &[Value],
    barrier: Option<u64>,
) -> SubscriberReport {
    let mut report = SubscriberReport {
        sid: sid.to_string(),
        expected: expected.len(),
        ..SubscriberReport::default()
    };
    let due: HashMap<&Effect, Option<&Value>> =
        expected.iter().map(|d| (&d.effect, d.data)).collect();
    let mut last_dseq = None;
    let mut last_offset = 0;
    let mut seen: HashMap<Effect, usize> = HashMap::new();
    let mut observed = Vec::new();
    for f in frames.iter().filter(|f| f["sid"] == sid) {
        if let Some(d) = parse_u64(&f["dseq"]) {
            if let Some(prev) = last_dseq {
                if d != prev + 1 {
                    report.dseq_gaps.push((prev, d));
                }
            }
            last_dseq = Some(d);
        }
        let kind = match f["op"].as_str() {
            Some("UPSERT") => EffectKind::Upsert,
            Some("REMOVE") => EffectKind::Remove,
            Some("ERROR") => {
                report
                    .errors
                    .push(f["code"].as_str().unwrap_or("ERROR").to_string());
                continue;
            }
            _ => continue,
        };
        let (Some(offset), Some(key)) = (parse_u64(&f["offset"]), f["key"].as_str()) else {
            continue;
        };
        if offset <= last_offset {
            report.out_of_order += 1;
        }
        last_offset = last_offset.max(offset);
        let e = Effect {
            offset,
            key: key.to_string(),
            kind,
        };
        if let Some(Some(data)) = due.get(&e) {
            if !carries(&f["data"], data) {
                report.corrupted.push(e.clone());
            }
        }
        *seen.entry(e.clone()).or_default() += 1;
        observed.push(e);
    }
    report.delivered = observed.len();
    report.saw_barrier = barrier.is_some_and(|b| observed.iter().any(|e| e.offset == b));
    for d in expected {
        if !seen.contains_key(&d.effect) {
            report.missing.push(d.effect.clone());
        }
    }
    let mut extra: Vec<(Effect, usize)> = seen.into_iter().collect();
    extra.sort();
    for (e, n) in extra {
        if !due.contains_key(&e) {
            report.unexpected.push(e);
        } else {
            report
                .duplicates
                .extend(std::iter::repeat_n(e, n.saturating_sub(1)));
        }
    }
    report
}

#[derive(Debug, Default, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AckReport {
    /// rid → commit offset for each publish the broker applied once.
    pub applied: BTreeMap<String, u64>,
    pub rejected: BTreeMap<String, String>,
    /// Second acknowledgements, or acknowledgements of a deduplicated replay.
    pub duplicate: Vec<String>,
    /// Acknowledgements for rids this run never sent.
    pub unknown: Vec<String>,
    /// Sent rids with no acknowledgement or error.
    pub missing: Vec<String>,
}

/// Sort the publisher's ACK and ERROR frames into applied, rejected, duplicate, unknown
/// and missing, by rid.
pub fn classify_acks(sent: &[String], frames: &[Value]) -> AckReport {
    let sent_set: BTreeSet<&str> = sent.iter().map(String::as_str).collect();
    let mut report = AckReport::default();
    let mut answered = BTreeSet::new();
    for f in frames {
        let Some(rid) = f["rid"].as_str() else {
            continue;
        };
        let op = f["op"].as_str().unwrap_or_default();
        if op != "ACK" && op != "ERROR" {
            continue;
        }
        if !sent_set.contains(rid) {
            report.unknown.push(rid.to_string());
            continue;
        }
        if !answered.insert(rid.to_string()) || f["duplicate"] == Value::Bool(true) {
            report.duplicate.push(rid.to_string());
            continue;
        }
        if op == "ERROR" {
            let code = f["code"].as_str().unwrap_or("ERROR").to_string();
            report.rejected.insert(rid.to_string(), code);
        } else if f["level"] == "APPLIED" {
            match parse_u64(&f["offset"]) {
                Some(o) => {
                    report.applied.insert(rid.to_string(), o);
                }
                None => report.unknown.push(rid.to_string()),
            }
        } else {
            let level = f["level"].as_str().unwrap_or("?");
            report
                .rejected
                .insert(rid.to_string(), format!("level {level}"));
        }
    }
    report.missing = sent
        .iter()
        .filter(|r| !answered.contains(r.as_str()))
        .cloned()
        .collect();
    report
}

/// Every failure, one line each, naming the publish or subscriber it belongs to.
pub fn judge(acks: &AckReport, subs: &[SubscriberReport]) -> Result<(), Vec<String>> {
    let mut failures = Vec::new();
    fn some(v: impl IntoIterator<Item = String>) -> String {
        v.into_iter().take(5).collect::<Vec<_>>().join(", ")
    }
    if !acks.rejected.is_empty() {
        failures.push(format!(
            "publisher: {} rejected [{}]",
            acks.rejected.len(),
            some(acks.rejected.iter().map(|(r, c)| format!("{r}={c}")))
        ));
    }
    for (what, list) in [
        ("duplicate", &acks.duplicate),
        ("unknown", &acks.unknown),
        ("unacknowledged", &acks.missing),
    ] {
        if !list.is_empty() {
            failures.push(format!(
                "publisher: {} {what} [{}]",
                list.len(),
                some(list.iter().cloned())
            ));
        }
    }
    failures.extend(
        subs.iter()
            .filter(|s| !s.ok())
            .map(SubscriberReport::describe),
    );
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn emea(v: &Value) -> bool {
        v["region"] == "EMEA"
    }

    struct Run {
        published: Vec<Published>,
        sent: Vec<String>,
        ack_frames: Vec<Value>,
        /// sid → frames as the broker would deliver them.
        frames: BTreeMap<&'static str, Vec<Value>>,
    }

    /// A clean run: 40 publishes over two topics and four keys, regions cycling so the
    /// filtered subscriber sees rows enter and exit, then one barrier per topic.
    fn clean_run() -> Run {
        let regions = ["EMEA", "AMER", "EMEA", "APAC", "EMEA"];
        let mut published = Vec::new();
        for i in 0..40 {
            let topic = if i % 2 == 0 { "orders" } else { "trades" };
            published.push(Published {
                rid: format!("p-{i}"),
                topic: topic.into(),
                key: format!("k{}", i % 4),
                data: json!({"region": regions[i % regions.len()], "seq": i}),
            });
        }
        for topic in ["orders", "trades"] {
            published.push(Published {
                rid: format!("barrier-{topic}"),
                topic: topic.into(),
                key: "__barrier__".into(),
                data: json!({"region": "EMEA", "barrier": true}),
            });
        }
        let mut offsets: BTreeMap<&str, u64> = BTreeMap::new();
        let mut ack_frames = Vec::new();
        for p in &published {
            let o = offsets.entry(p.topic.as_str()).or_default();
            *o += 1;
            ack_frames
                .push(json!({"op":"ACK","rid":p.rid,"level":"APPLIED","offset":o.to_string()}));
        }
        let sent = published.iter().map(|p| p.rid.clone()).collect();
        let acks = classify_acks(&sent_rids(&published), &ack_frames);
        let mut frames = BTreeMap::new();
        for (sid, topic, filter) in subs() {
            let sub = Subscription { topic, filter };
            let effects = expected_effects(&sub, &published, &acks.applied);
            let mut dseq = 3;
            let out: Vec<Value> = effects
                .iter()
                .map(|Due { effect: e, data }| {
                    dseq += 1;
                    let mut frame = json!({
                        "op": if e.kind == EffectKind::Upsert { "UPSERT" } else { "REMOVE" },
                        "sid": sid,
                        "dseq": dseq.to_string(),
                        "key": e.key,
                        "offset": e.offset.to_string(),
                    });
                    if let Some(data) = data {
                        frame["data"] = (*data).clone();
                        frame["data"]["orderId"] = json!(e.key);
                        frame["data"]["filled"] = json!("0");
                    }
                    frame
                })
                .collect();
            frames.insert(sid, out);
        }
        Run {
            published,
            sent,
            ack_frames,
            frames,
        }
    }

    fn sent_rids(p: &[Published]) -> Vec<String> {
        p.iter().map(|p| p.rid.clone()).collect()
    }

    type SubSpec = (
        &'static str,
        &'static str,
        Option<&'static dyn Fn(&Value) -> bool>,
    );

    fn subs() -> [SubSpec; 3] {
        [
            ("s-orders", "orders", None),
            ("s-trades", "trades", None),
            ("s-emea", "orders", Some(&emea)),
        ]
    }

    fn evaluate(run: &Run) -> (AckReport, Vec<SubscriberReport>) {
        let acks = classify_acks(&run.sent, &run.ack_frames);
        let reports = subs()
            .into_iter()
            .map(|(sid, topic, filter)| {
                let sub = Subscription { topic, filter };
                let expected = expected_effects(&sub, &run.published, &acks.applied);
                let barrier = acks.applied.get(&format!("barrier-{topic}")).copied();
                reconcile_subscriber(sid, &expected, &run.frames[sid], barrier)
            })
            .collect();
        (acks, reports)
    }

    fn failures(run: &Run) -> Vec<String> {
        let (acks, subs) = evaluate(run);
        judge(&acks, &subs).expect_err("must fail")
    }

    #[test]
    fn a_clean_run_passes_with_filter_exits_expected() {
        let run = clean_run();
        let (acks, subs) = evaluate(&run);
        assert_eq!(judge(&acks, &subs), Ok(()));
        assert_eq!(acks.applied.len(), 42);
        let emea = subs.iter().find(|s| s.sid == "s-emea").unwrap();
        let removes = run.frames["s-emea"]
            .iter()
            .filter(|f| f["op"] == "REMOVE")
            .count();
        assert!(removes > 0, "the filtered subscriber must see exits");
        assert_eq!(emea.delivered, emea.expected);
    }

    #[test]
    fn a_disabled_reader_fails_with_exactly_its_missing_frames() {
        let mut run = clean_run();
        let n = run.frames["s-trades"].len();
        run.frames.insert("s-trades", Vec::new());
        let f = failures(&run);
        assert_eq!(f.len(), 1, "{f:?}");
        assert!(f[0].starts_with("s-trades:"), "{f:?}");
        assert!(
            f[0].contains(&format!("expected {n} delivered 0; missing {n} ")),
            "{f:?}"
        );
        assert!(f[0].contains("barrier MISSING"), "{f:?}");
    }

    #[test]
    fn a_duplicate_frame_fails_naming_it() {
        let mut run = clean_run();
        let frames = run.frames.get_mut("s-emea").unwrap();
        let mut dup = frames[2].clone();
        let last = frames.last().unwrap()["dseq"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap();
        dup["dseq"] = json!((last + 1).to_string());
        let key = dup["key"].as_str().unwrap().to_string();
        let offset = dup["offset"].as_str().unwrap().to_string();
        frames.push(dup);
        let f = failures(&run);
        assert_eq!(f.len(), 1, "{f:?}");
        assert!(f[0].starts_with("s-emea:"), "{f:?}");
        assert!(
            f[0].contains(&format!("duplicates 1 [Upsert {key}@{offset}]")),
            "{f:?}"
        );
        assert!(f[0].contains("out_of_order 1"), "{f:?}");
    }

    #[test]
    fn a_frame_with_another_value_fails_naming_it() {
        let damage: [fn(&mut Value); 3] = [
            |data| data["seq"] = json!(999),
            |data| drop(data.as_object_mut().unwrap().remove("seq")),
            |data| data["stray"] = json!(1),
        ];
        for damage in damage {
            let mut run = clean_run();
            let frame = &mut run.frames.get_mut("s-orders").unwrap()[4];
            damage(&mut frame["data"]);
            let key = frame["key"].as_str().unwrap().to_string();
            let f = failures(&run);
            assert_eq!(f.len(), 1, "{f:?}");
            assert!(
                f[0].contains(&format!("corrupted 1 [Upsert {key}@5]")),
                "{f:?}"
            );
            assert!(f[0].contains("missing 0 ") && f[0].contains("unexpected 0 "));
        }
    }

    #[test]
    fn an_omitted_final_frame_fails_on_the_barrier() {
        let mut run = clean_run();
        let frames = run.frames.get_mut("s-orders").unwrap();
        let dropped = frames.pop().unwrap();
        assert_eq!(dropped["key"], "__barrier__");
        let f = failures(&run);
        assert_eq!(f.len(), 1, "{f:?}");
        assert!(f[0].starts_with("s-orders:"), "{f:?}");
        assert!(f[0].contains("missing 1 [Upsert __barrier__@"), "{f:?}");
        assert!(f[0].contains("barrier MISSING"), "{f:?}");
    }

    #[test]
    fn a_dropped_middle_frame_fails_on_the_dseq_gap() {
        let mut run = clean_run();
        run.frames.get_mut("s-orders").unwrap().remove(5);
        let f = failures(&run);
        assert_eq!(f.len(), 1, "{f:?}");
        assert!(
            f[0].contains("missing 1 ") && f[0].contains("dseq_gaps [(8, 10)]"),
            "{f:?}"
        );
    }

    #[test]
    fn a_slow_client_disconnect_fails_the_subscriber() {
        let mut run = clean_run();
        let frames = run.frames.get_mut("s-trades").unwrap();
        let tail = frames.len() - 3;
        frames.truncate(tail);
        let d = frames.last().unwrap()["dseq"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap();
        frames.push(
            json!({"op":"ERROR","sid":"s-trades","dseq":(d + 1).to_string(),"code":"SLOW_CLIENT"}),
        );
        let f = failures(&run);
        assert_eq!(f.len(), 1, "{f:?}");
        assert!(
            f[0].starts_with("s-trades:") && f[0].contains("missing 3 "),
            "{f:?}"
        );
        assert!(f[0].ends_with("errors [\"SLOW_CLIENT\"]"), "{f:?}");
    }

    #[test]
    fn a_rejected_publish_fails_and_is_not_expected_downstream() {
        let mut run = clean_run();
        let at = run
            .ack_frames
            .iter()
            .position(|a| a["rid"] == "p-6")
            .unwrap();
        run.ack_frames[at] = json!({"op":"ERROR","rid":"p-6","code":"BAD_SCHEMA"});
        // The broker never commits it, so no subscriber receives it either.
        for frames in run.frames.values_mut() {
            frames.retain(|f| !(f["key"] == "k2" && f["offset"] == "4"));
            for (i, f) in frames.iter_mut().enumerate() {
                f["dseq"] = json!((4 + i).to_string());
            }
        }
        let (acks, subs) = evaluate(&run);
        assert_eq!(
            acks.rejected,
            BTreeMap::from([("p-6".into(), "BAD_SCHEMA".into())])
        );
        assert!(subs.iter().all(SubscriberReport::ok), "{subs:?}");
        let f = judge(&acks, &subs).expect_err("rejected publish fails the gate");
        assert_eq!(f, ["publisher: 1 rejected [p-6=BAD_SCHEMA]"]);
    }

    #[test]
    fn acks_are_classified_applied_rejected_duplicate_unknown_and_missing() {
        let sent: Vec<String> = ["a", "b", "c", "d", "e"].map(String::from).to_vec();
        let frames = vec![
            json!({"op":"ACK","rid":"a","level":"APPLIED","offset":"1"}),
            json!({"op":"ERROR","rid":"b","code":"BUSY"}),
            json!({"op":"ACK","rid":"a","level":"APPLIED","offset":"1"}),
            json!({"op":"ACK","rid":"c","level":"APPLIED","offset":"1","duplicate":true}),
            json!({"op":"ACK","rid":"zz","level":"APPLIED","offset":"9"}),
            json!({"op":"ACK","rid":"d","level":"APPLIED","offset":"2"}),
            json!({"op":"UPSERT","rid":"e","offset":"3"}),
        ];
        let r = classify_acks(&sent, &frames);
        assert_eq!(
            r.applied,
            BTreeMap::from([("a".into(), 1), ("d".into(), 2)])
        );
        assert_eq!(r.rejected, BTreeMap::from([("b".into(), "BUSY".into())]));
        assert_eq!(r.duplicate, ["a", "c"]);
        assert_eq!(r.unknown, ["zz"]);
        assert_eq!(r.missing, ["e"]);
        assert_eq!(judge(&r, &[]).unwrap_err().len(), 4);
    }
}
