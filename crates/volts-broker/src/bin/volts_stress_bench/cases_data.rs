//! SOW and data-shape cases: snapshot scaling (idle and under churn), selective queries
//! checked against generator ground truth, the delta publish/subscribe matrix, OOF churn,
//! and live join / grouped views verified row by row.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::cases_stream::Subs;
use crate::latency::{latency_pct, LatencyAcc};
use crate::manifest::{audit_rows, BodyFn, Ledger, Manifest, Plan, Sow, Verdict};
use crate::publisher::{arrivals, split_schedule_total};
use crate::suite::{pct_ms, CaseResult, Ctx, GroupOutput, QUERY_TITLES, SOW_SIZES};
use crate::{
    cpu_pct, find_after, find_str, find_u64, http_get_json, now_ns, proc_sample, publish_all,
    run_plan, run_publishers, sow_body, spawn_reader, subscribe, ws_connect, Broker, LoadCfg,
    PubCfg, VENUES,
};

/// Load `rows` SOW records (`O0`..) with [`sow_body`]; returns what the topic now holds and
/// the load rate. A load that was not fully acknowledged leaves fewer rows than expected.
async fn load_sow(url: &str, topic: &str, rows: u64) -> (Sow, f64) {
    let pubs = 4u64;
    let slice = rows / pubs;
    let plan = Plan::new(topic, pubs as usize, slice, |p, m| {
        sow_body(p, slice, "WORKING", 0, m)
    });
    let t0 = Instant::now();
    let res = publish_all(url, &plan).await;
    let rate = res.acked as f64 / t0.elapsed().as_secs_f64().max(1e-9);
    let mut sow = Sow::new();
    plan.apply(&mut sow);
    (sow, rate)
}

// ---------------------------------------------------------------------------
// sow.snapshot.{10k,50k,100k,250k}.{idle,churn}
// ---------------------------------------------------------------------------

fn churn_body(rows: u64, m: Manifest) -> BodyFn {
    Arc::new(move |n, ts, key, data| {
        let i = (n * 7_919) % rows;
        key.clear();
        key.push('O');
        key.push_str(&i.to_string());
        data.clear();
        data.push_str(&format!(
            "{{\"symbol\":\"SYM{}\",\"account\":\"ACC{}\",\"client_slang\":\"desk-{}\",\"status\":\"WORKING\",\"venue\":\"{}\",\"side\":\"BUY\",\"px\":101.5,\"qty\":{},{},\"_ts\":{ts}}}",
            i % 1000,
            i % 100,
            i % 20,
            VENUES[(i % 4) as usize],
            2_000 + n % 1000,
            m.member(n)
        ));
    })
}

struct Snap {
    ms: Vec<f64>,
    verdict: Verdict,
    bytes: u64,
    frames: u64,
    max_frame: u64,
    errors: Vec<String>,
}

/// Take `reps` snapshots, each of which must hold exactly `sow` or newer values from `churn`.
async fn snapshots(url: &str, topic: &str, reps: usize, sow: &Sow, churn: Option<&Plan>) -> Snap {
    let mut s = Snap {
        ms: vec![],
        verdict: Verdict::default(),
        bytes: 0,
        frames: 0,
        max_frame: 0,
        errors: vec![],
    };
    for r in 0..reps {
        let (mut w, mut rd) = ws_connect(url, "stress-bench-snap").await;
        let st = subscribe(
            &mut w,
            &mut rd,
            &format!("snap-{r}"),
            topic,
            None,
            Value::Null,
            &mut |_| {},
        )
        .await;
        s.ms.push(st.ms);
        s.verdict.absorb(audit_rows(&st.frames, sow, churn));
        s.bytes += st.total_bytes;
        s.frames += st.rows_frames;
        s.max_frame = s.max_frame.max(st.max_frame_bytes);
        if let Some(e) = st.error {
            s.errors.push(e);
        }
    }
    s
}

pub(crate) async fn sow_snapshot(ctx: &Ctx) -> GroupOutput {
    let mut out = GroupOutput::default();
    let reps = ctx.pick(5usize, 3);
    let churn_rate = ctx.pick(10_000.0f64, 2_000.0);
    for (name, full_rows) in SOW_SIZES {
        let idle_id = format!("sow.snapshot.{name}.idle");
        let churn_id = format!("sow.snapshot.{name}.churn");
        if !ctx.want(&idle_id) && !ctx.want(&churn_id) {
            continue;
        }
        let rows = ctx.pick(full_rows, full_rows / 10);
        let broker = Broker::spawn(&ctx.exe, &ctx.cli.memory_profile, None, vec![]);
        let topic = "bench.snap";
        let (sow, load_rate) = load_sow(&broker.ws_url, topic, rows).await;
        let loaded = sow.len() as u64;
        if ctx.want(&idle_id) {
            let started = Instant::now();
            let mut s = snapshots(&broker.ws_url, topic, reps, &sow, None).await;
            let mut c =
                CaseResult::new(&idle_id, "time to SNAPSHOT_END for a full-SOW late joiner");
            let total_ms: f64 = s.ms.iter().sum();
            c.latency = pct_ms(&mut s.ms);
            c.published = loaded;
            c.delivered = s.verdict.received;
            c.egress_per_sec = c.delivered as f64 / (total_ms / 1e3).max(1e-9);
            c.egress_mb_per_sec = s.bytes as f64 / 1e6 / (total_ms / 1e3).max(1e-9);
            c.errors = s.errors.len() as u64;
            c.delivery(&format!("{reps} snapshots"), &s.verdict);
            c.peak_rss_mb = broker.peak_rss_mb();
            c.summary = format!(
                "{loaded} rows in {} ROWS frames (max {} KB/frame); loaded at {load_rate:.0} msg/s",
                s.frames / reps as u64,
                s.max_frame / 1024
            );
            c.details = json!({"rows": loaded, "reps": reps, "loadRate": load_rate, "framesPerSnapshot": s.frames / reps as u64, "maxFrameBytes": s.max_frame, "errors": s.errors});
            out.cases.push(c.finish(started));
        }
        if ctx.want(&churn_id) {
            let started = Instant::now();
            let live = Subs::connect(&broker.ws_url, topic, 1, &Value::Null).await;
            let secs = ctx.pick(6.0, 3.0);
            let (url, pid) = (broker.ws_url.clone(), broker.pid());
            let count = arrivals(churn_rate, Duration::from_secs_f64(secs));
            let plan = Plan::new(topic, 1, count, |_, m| churn_body(rows, m));
            let (sinks, churn_plan) = (live.sinks.clone(), plan.clone());
            let credit = ctx.cli.publisher_credit();
            let churn = tokio::spawn(async move {
                let cfg = LoadCfg {
                    topic: topic.into(),
                    publishers: 1,
                    rate: Some(churn_rate),
                    secs,
                    window: 0,
                    track_ack: true,
                    send_batch_frames: 0,
                    send_batch_bytes: 0,
                    send_batch_age: Duration::ZERO,
                }
                .with_publisher_credit(credit, churn_rate);
                run_plan(&url, pid, &sinks, &cfg, &churn_plan).await
            });
            tokio::time::sleep(Duration::from_millis(500)).await;
            let mut s = snapshots(&broker.ws_url, topic, reps, &sow, Some(&plan)).await;
            let churned = churn.await.unwrap_or_default();
            let res = churned.res;
            live.close();
            let mut c = CaseResult::new(
                &churn_id,
                "live-subscriber E2E of the churn while snapshots stream",
            );
            c.latency = churned.e2e;
            c.published = res.acked;
            c.delivered = churned.verdict.received;
            c.ingress_per_sec = res.acked as f64 / res.ack_secs.max(1e-9);
            c.egress_per_sec = c.delivered as f64 / res.ack_secs.max(1e-9);
            c.check(res.acked > 0, "the churn carried no load");
            c.delivery("live subscriber", &churned.verdict);
            c.errors = res.errors + s.errors.len() as u64;
            c.broker_cpu_pct = churned.cpu;
            c.delivery(&format!("{reps} snapshots under churn"), &s.verdict);
            let ack = latency_pct(&res.ack_lat);
            let snap = pct_ms(&mut s.ms);
            c.peak_rss_mb = broker.peak_rss_mb();
            c.summary = format!(
                "{reps} snapshots of {loaded} rows during {churn_rate:.0} msg/s same-topic churn: snapshot p50 {} / max {:.1} ms; churn ack p99 {}",
                snap.p50(), snap.max_ms, ack.p99()
            );
            c.details = json!({"rows": loaded, "churnRate": churn_rate, "snapshotMs": snap, "churnAck": ack});
            out.cases.push(c.finish(started));
        }
    }
    out
}

// ---------------------------------------------------------------------------
// query.*: selective SOW queries against generator ground truth
// ---------------------------------------------------------------------------

/// Fields of record `i` as written by [`sow_body`] with status `WORKING`, qty base 0.
struct Row {
    symbol: u64,
    account: u64,
    slang: u64,
    venue: usize,
    qty: u64,
}

fn row(i: u64) -> Row {
    Row {
        symbol: i % 1000,
        account: i % 100,
        slang: i % 20,
        venue: (i % 4) as usize,
        qty: i % 1000,
    }
}

fn sql_terms(k: usize) -> (String, Vec<(u64, u64)>) {
    let ranges: Vec<(u64, u64)> = (0..k as u64).map(|j| (j * 60, j * 60 + 5)).collect();
    let terms: Vec<String> = ranges
        .iter()
        .map(|(lo, hi)| format!("(/qty >= {lo} AND /qty < {hi} AND /venue LIKE '^X')"))
        .collect();
    (terms.join(" OR "), ranges)
}

type Pred = Box<dyn Fn(&Row) -> bool + Send + Sync>;

/// (case suffix, filters per rep, ground-truth predicate per rep, reps).
fn query_plan(reps: usize) -> Vec<(&'static str, Vec<(String, Pred)>)> {
    let mut plan: Vec<(&'static str, Vec<(String, Pred)>)> = Vec::new();
    plan.push((
        "eq.cold-index-build",
        vec![(
            "/account = 'ACC7'".into(),
            Box::new(|r: &Row| r.account == 7) as Pred,
        )],
    ));
    plan.push((
        "eq.indexed",
        (0..reps)
            .map(|i| {
                let v = (i as u64 * 37 + 5) % 1000;
                (
                    format!("/symbol = 'SYM{v}'"),
                    Box::new(move |r: &Row| r.symbol == v) as Pred,
                )
            })
            .collect(),
    ));
    let rep = |f: &str, p: fn(&Row) -> bool| -> Vec<(String, Pred)> {
        (0..reps)
            .map(|_| (f.to_string(), Box::new(p) as Pred))
            .collect()
    };
    plan.push((
        "in.indexed",
        rep("/account IN ('ACC1', 'ACC2', 'ACC3')", |r| {
            (1..=3).contains(&r.account)
        }),
    ));
    plan.push(("range.scan", rep("/qty >= 990", |r| r.qty >= 990)));
    plan.push((
        "composite.and3",
        rep(
            "/venue = 'XNAS' AND /status = 'WORKING' AND /qty < 100",
            |r| r.venue == 0 && r.qty < 100,
        ),
    ));
    plan.push((
        "arith.full-scan",
        rep("/px * /qty > 100000", |r| 101.5 * r.qty as f64 > 100_000.0),
    ));
    plan.push((
        "regex.like",
        rep("/client_slang LIKE '^desk-1[0-9]$'", |r| {
            (10..=19).contains(&r.slang)
        }),
    ));
    for (suffix, k) in [
        ("sql.terms-1", 1usize),
        ("sql.terms-4", 4),
        ("sql.terms-16", 16),
    ] {
        let (f, ranges) = sql_terms(k);
        let ranges = Arc::new(ranges);
        plan.push((
            suffix,
            (0..reps)
                .map(|_| {
                    let ranges = ranges.clone();
                    (
                        f.clone(),
                        Box::new(move |r: &Row| {
                            r.venue <= 1
                                && ranges.iter().any(|(lo, hi)| r.qty >= *lo && r.qty < *hi)
                        }) as Pred,
                    )
                })
                .collect(),
        ));
    }
    plan
}

pub(crate) async fn queries(ctx: &Ctx) -> GroupOutput {
    let mut out = GroupOutput::default();
    if !QUERY_TITLES
        .iter()
        .any(|(id, _)| ctx.want(&format!("query.{id}")))
    {
        return out;
    }
    let rows = ctx.cli.sow_records;
    let reps = ctx.pick(20usize, 5);
    let broker = Broker::spawn(&ctx.exe, &ctx.cli.memory_profile, None, vec![]);
    let topic = "bench.query";
    let (sow, load_rate) = load_sow(&broker.ws_url, topic, rows).await;
    let loaded = sow.len() as u64;
    // Warm the symbol index so `eq.indexed` measures indexed lookups only.
    {
        let (mut w, mut r) = ws_connect(&broker.ws_url, "stress-bench-warm").await;
        let _ = subscribe(
            &mut w,
            &mut r,
            "warm",
            topic,
            Some("/symbol = 'SYM1'"),
            Value::Null,
            &mut |_| {},
        )
        .await;
    }
    for (suffix, runs) in query_plan(reps) {
        let id = format!("query.{suffix}");
        if !ctx.want(&id) {
            continue;
        }
        let started = Instant::now();
        let (mut w, mut r) = ws_connect(&broker.ws_url, "stress-bench-query").await;
        let mut ms = Vec::new();
        let mut c = CaseResult::new(&id, "query -> SNAPSHOT_END");
        let mut rows_total = 0;
        let mut bytes = 0;
        let filter0 = runs.first().map(|(f, _)| f.clone()).unwrap_or_default();
        for (i, (filter, pred)) in runs.iter().enumerate() {
            let want: Sow = (0..loaded)
                .filter(|&x| pred(&row(x)))
                .filter_map(|x| sow.get_key_value(&format!("O{x}")))
                .map(|(key, digest)| (key.clone(), *digest))
                .collect();
            let st = subscribe(
                &mut w,
                &mut r,
                &format!("q-{i}"),
                topic,
                Some(filter),
                Value::Null,
                &mut |_| {},
            )
            .await;
            if let Some(e) = &st.error {
                c.errors += 1;
                c.failures.push(format!("rep {i}: {e}"));
            }
            let found = audit_rows(&st.frames, &want, None);
            c.delivery(&format!("rep {i} `{filter}`"), &found);
            ms.push(st.ms);
            rows_total += st.rows;
            bytes += st.total_bytes;
        }
        let secs = ms.iter().sum::<f64>() / 1e3;
        c.latency = pct_ms(&mut ms);
        c.published = loaded;
        c.delivered = rows_total;
        c.egress_per_sec = rows_total as f64 / secs.max(1e-9);
        c.egress_mb_per_sec = bytes as f64 / 1e6 / secs.max(1e-9);
        c.peak_rss_mb = broker.peak_rss_mb();
        c.summary = format!(
            "`{filter0}` over {loaded} rows: {} matching rows per query, {} reps, all rows and values exact",
            rows_total / runs.len().max(1) as u64,
            runs.len()
        );
        c.details = json!({"rows": loaded, "loadRate": load_rate, "filter": filter0, "reps": runs.len(), "matchedPerQuery": rows_total / runs.len().max(1) as u64});
        out.cases.push(c.finish(started));
    }
    out
}

// ---------------------------------------------------------------------------
// delta.{full,delta}-pub.{full,delta}-sub
// ---------------------------------------------------------------------------

fn wide_doc(k: u64, n: u64, ts: u64, member: &str) -> String {
    let mut d = String::from("{");
    for f in 0..20 {
        d.push_str(&format!(
            "\"f{f}\":\"value-{f}-for-key-{k}-xxxxxxxxxxxxxxxxx\","
        ));
    }
    d.push_str(&format!("\"qty\":{n},\"_seq\":{n},{member},\"_ts\":{ts}}}"));
    d
}

struct DeltaAcc {
    ledger: Ledger,
    bytes: u64,
    lat: LatencyAcc,
    merge_violations: u64,
    unchanged_resent: u64,
    missing_qty: u64,
}

pub(crate) async fn delta(ctx: &Ctx) -> GroupOutput {
    let mut out = GroupOutput::default();
    let keys = ctx.pick(2_000u64, 1_000);
    let (rate, secs) = ctx.pick((10_000.0f64, 5.0), (3_000.0, 2.0));
    for (pub_delta, sub_delta) in [(false, false), (false, true), (true, false), (true, true)] {
        let id = format!(
            "delta.{}-pub.{}-sub",
            if pub_delta { "delta" } else { "full" },
            if sub_delta { "delta" } else { "full" }
        );
        if !ctx.want(&id) {
            continue;
        }
        let started = Instant::now();
        let broker = Broker::spawn(&ctx.exe, &ctx.cli.memory_profile, None, vec![]);
        let topic = "bench.delta";
        let seed = Plan::new(topic, 1, keys, |_, m| {
            Arc::new(move |n, ts, key, data| {
                key.clear();
                key.push('D');
                key.push_str(&n.to_string());
                data.clear();
                data.push_str(&wide_doc(n, 0, ts, &m.member(n)));
            })
        });
        let load = publish_all(&broker.ws_url, &seed).await;
        let per_pub = arrivals(rate / 2.0, Duration::from_secs_f64(secs));
        let plan = Plan::new(topic, 2, per_pub, |p, m| {
            Arc::new(move |n, ts, key, data| {
                let k = p as u64 * (keys / 2) + n % (keys / 2);
                let seq = n * 2 + p as u64 + 1;
                let member = m.member(n);
                key.clear();
                key.push('D');
                key.push_str(&k.to_string());
                data.clear();
                if pub_delta {
                    data.push_str(&format!(
                        "{{\"qty\":{seq},\"_seq\":{seq},{member},\"_ts\":{ts}}}"
                    ));
                } else {
                    data.push_str(&wide_doc(k, seq, ts, &member));
                }
            })
        });
        let (mut w, mut r) = ws_connect(&broker.ws_url, "stress-bench-delta").await;
        let extra = if sub_delta {
            json!({"delta": true})
        } else {
            Value::Null
        };
        let _ = subscribe(&mut w, &mut r, "d", topic, None, extra, &mut |_| {}).await;
        let ledger = Ledger::new(topic, &plan.manifests);
        let acc = Arc::new(Mutex::new(DeltaAcc {
            // Only this pairing delivers documents as they were published.
            ledger: if pub_delta || sub_delta {
                ledger.ids_only()
            } else {
                ledger
            },
            bytes: 0,
            lat: LatencyAcc::default(),
            merge_violations: 0,
            unchanged_resent: 0,
            missing_qty: 0,
        }));
        let a2 = acc.clone();
        let reader = spawn_reader(r, move |t| {
            if !t.contains("\"op\":\"UPSERT\"") {
                return;
            }
            let mut g = a2.lock().expect("delta");
            g.ledger.observe(t);
            g.bytes += t.len() as u64;
            if let Some(ts) = find_u64(t, "\"_ts\":") {
                let d = now_ns().saturating_sub(ts);
                g.lat.record(d);
            }
            if !t.contains("\"qty\":") {
                g.missing_qty += 1;
            }
            let has_f19 = t.contains("\"f19\":");
            if sub_delta && has_f19 {
                g.unchanged_resent += 1;
            }
            if !sub_delta && !has_f19 {
                g.merge_violations += 1;
            }
        });
        let res = run_publishers(&broker.ws_url, 2, |p| {
            PubCfg {
                topic: topic.into(),
                rate: Some(rate / 2.0),
                duration: Duration::from_secs_f64(secs),
                total: None,
                window: 16_384,
                body: plan.body(p),
                track_ack: false,
                send_batch_frames: 0,
                send_batch_bytes: 0,
                send_batch_age: Duration::ZERO,
                publisher_index: 0,
                publisher_count: 1,
                stamp_submit_ts: false,
            }
            .publisher_slots(p, 2)
        })
        .await;
        let deadline = Instant::now() + Duration::from_secs(30);
        while acc.lock().expect("delta").ledger.received() < res.acked && Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        let elapsed = res.ack_secs.max(1e-9);
        reader.abort();
        drop(w);
        let g = acc.lock().expect("delta");
        let verdict = g.ledger.settle(&plan.expect(&res.submitted, |_, _| true));
        let mut c = CaseResult::new(&id, "publish -> subscriber E2E");
        c.latency = latency_pct(&g.lat);
        c.published = res.acked;
        c.delivered = verdict.received;
        c.ingress_per_sec = res.acked as f64 / elapsed;
        c.egress_per_sec = verdict.received as f64 / elapsed;
        c.egress_mb_per_sec = g.bytes as f64 / 1e6 / elapsed;
        c.delivery("subscriber", &verdict);
        c.errors = res.errors + load.errors;
        c.check(
            g.missing_qty == 0,
            format!("{} frames without the changed field", g.missing_qty),
        );
        c.check(
            g.merge_violations == 0,
            format!(
                "{} full-subscriber frames lost unchanged fields (merge publish broken)",
                g.merge_violations
            ),
        );
        c.peak_rss_mb = broker.peak_rss_mb();
        let avg_frame = g.bytes as f64 / verdict.received.max(1) as f64;
        let avg_pub = res.bytes_sent as f64 / res.sent.max(1) as f64;
        c.summary = format!(
            "{avg_pub:.0} B/publish in, {avg_frame:.0} B/frame out; {} delta frames resent unchanged fields",
            g.unchanged_resent
        );
        c.details = json!({
            "keys": keys, "offeredRate": rate,
            "avgPublishBytes": avg_pub, "avgFrameBytes": avg_frame,
            "ingressMBps": res.bytes_sent as f64 / 1e6 / elapsed,
            "unchangedFieldsResent": g.unchanged_resent,
        });
        out.cases.push(c.finish(started));
    }
    out
}

// ---------------------------------------------------------------------------
// oof.filter-exit-churn
// ---------------------------------------------------------------------------

pub(crate) async fn oof(ctx: &Ctx) -> GroupOutput {
    let mut out = GroupOutput::default();
    if !ctx.want("oof.filter-exit-churn") {
        return out;
    }
    let started = Instant::now();
    let keys = ctx.pick(5_000u64, 2_000);
    let rounds = ctx.pick(6u64, 4);
    let rate = ctx.pick(20_000.0f64, 5_000.0);
    let broker = Broker::spawn(&ctx.exe, &ctx.cli.memory_profile, None, vec![]);
    let topic = "bench.oof";
    let doc = |k: u64, status: &str, ts: u64| {
        format!("{{\"symbol\":\"SYM{}\",\"status\":\"{status}\",\"venue\":\"XNAS\",\"qty\":{k},\"_ts\":{ts}}}", k % 500)
    };
    let _ = run_publishers(&broker.ws_url, 1, |_| PubCfg {
        topic: topic.into(),
        rate: None,
        duration: Duration::from_secs(3_600),
        total: Some(keys),
        window: 4_096,
        send_batch_frames: 0,
        send_batch_bytes: 0,
        send_batch_age: Duration::ZERO,
        publisher_index: 0,
        publisher_count: 1,
        stamp_submit_ts: false,
        body: Arc::new(move |n, ts, key, data| {
            key.clear();
            key.push('O');
            key.push_str(&n.to_string());
            data.clear();
            data.push_str(&doc(n, "WORKING", ts));
        }),
        track_ack: false,
    })
    .await;
    let (mut w, mut r) = ws_connect(&broker.ws_url, "stress-bench-oof").await;
    let snap = subscribe(
        &mut w,
        &mut r,
        "oof",
        topic,
        Some("/status = 'WORKING'"),
        Value::Null,
        &mut |_| {},
    )
    .await;
    let sent_ts: Arc<Vec<AtomicU64>> = Arc::new((0..keys).map(|_| AtomicU64::new(0)).collect());
    #[derive(Default)]
    struct OofAcc {
        removes: u64,
        filter_exit: u64,
        upserts: u64,
        lat: LatencyAcc,
        inside: HashMap<u64, bool>,
        alternation_violations: u64,
    }
    let acc: Arc<Mutex<OofAcc>> = Arc::default();
    let (a2, ts2) = (acc.clone(), sent_ts.clone());
    let reader = spawn_reader(r, move |t| {
        let is_remove = t.contains("\"op\":\"REMOVE\"");
        if !is_remove && !t.contains("\"op\":\"UPSERT\"") {
            return;
        }
        let Some(k) = find_str(t, "\"key\":")
            .and_then(|k| k.strip_prefix('O'))
            .and_then(|k| k.parse::<u64>().ok())
        else {
            return;
        };
        let mut g = a2.lock().expect("oof");
        let d = now_ns().saturating_sub(ts2[k as usize].load(Ordering::Relaxed));
        g.lat.record(d);
        let was_inside = g.inside.get(&k).copied().unwrap_or(true);
        if is_remove {
            g.removes += 1;
            if t.contains("FILTER_EXIT") {
                g.filter_exit += 1;
            }
            if !was_inside {
                g.alternation_violations += 1;
            }
            g.inside.insert(k, false);
        } else {
            g.upserts += 1;
            if was_inside {
                g.alternation_violations += 1;
            }
            g.inside.insert(k, true);
        }
    });
    let total = keys * rounds;
    let p0 = proc_sample(broker.pid());
    let ts3 = sent_ts.clone();
    let res = run_publishers(&broker.ws_url, 1, |_| {
        let ts3 = ts3.clone();
        PubCfg {
            topic: topic.into(),
            rate: Some(rate),
            duration: Duration::from_secs(3_600),
            total: Some(total),
            window: 16_384,
            send_batch_frames: 0,
            send_batch_bytes: 0,
            send_batch_age: Duration::ZERO,
            publisher_index: 0,
            publisher_count: 1,
            stamp_submit_ts: false,
            body: Arc::new(move |n, ts, key, data| {
                let k = n % keys;
                let status = if (n / keys) % 2 == 0 {
                    "FILLED"
                } else {
                    "WORKING"
                };
                ts3[k as usize].store(ts, Ordering::Relaxed);
                key.clear();
                key.push('O');
                key.push_str(&k.to_string());
                data.clear();
                data.push_str(&doc(k, status, ts));
            }),
            track_ack: false,
        }
        .publisher_slots(0, 1)
    })
    .await;
    let exits = keys * rounds.div_ceil(2);
    let entries = keys * (rounds / 2);
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let seen = {
            let g = acc.lock().expect("oof");
            g.removes + g.upserts
        };
        if seen >= exits + entries || Instant::now() > deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let p1 = proc_sample(broker.pid());
    reader.abort();
    drop(w);
    let g = std::mem::take(&mut *acc.lock().expect("oof"));
    let mut c = CaseResult::new(
        "oof.filter-exit-churn",
        "publish -> REMOVE(FILTER_EXIT) / re-entry UPSERT",
    );
    c.latency = latency_pct(&g.lat);
    c.published = res.acked;
    c.delivered = g.removes + g.upserts;
    c.ingress_per_sec = res.acked as f64 / res.ack_secs.max(1e-9);
    c.egress_per_sec = c.delivered as f64 / res.ack_secs.max(1e-9);
    c.drops = (exits + entries).saturating_sub(c.delivered);
    c.errors = res.errors;
    c.broker_cpu_pct = cpu_pct(p0, p1);
    c.check(
        snap.rows == keys,
        format!("initial snapshot {} of {keys}", snap.rows),
    );
    c.check(
        g.filter_exit == exits,
        format!("FILTER_EXIT {} of {exits}", g.filter_exit),
    );
    c.check(
        g.removes == exits,
        format!("REMOVE {} of {exits}", g.removes),
    );
    c.check(
        g.upserts == entries,
        format!("re-entry UPSERT {} of {entries}", g.upserts),
    );
    c.check(
        g.alternation_violations == 0,
        format!(
            "{} out-of-sequence REMOVE/UPSERT per key",
            g.alternation_violations
        ),
    );
    c.peak_rss_mb = broker.peak_rss_mb();
    c.summary = format!(
        "{keys} keys x {rounds} rounds: {} FILTER_EXIT + {} re-entries, strictly alternating per key",
        g.filter_exit, g.upserts
    );
    c.details = json!({"keys": keys, "rounds": rounds, "offeredRate": rate, "removes": g.removes, "filterExit": g.filter_exit, "upserts": g.upserts});
    out.cases.push(c.finish(started));
    out
}

// ---------------------------------------------------------------------------
// views.{baseline.no-view, join.churn, grouped.churn}
// ---------------------------------------------------------------------------

fn num_after(t: &str, pat: &str) -> Option<f64> {
    find_after(t, pat)?
        .split([',', '}'])
        .next()?
        .trim()
        .trim_matches('"')
        .parse()
        .ok()
}

pub(crate) async fn views(ctx: &Ctx) -> GroupOutput {
    let mut out = GroupOutput::default();
    const ORDERS: u64 = 5_000;
    const INSTRUMENTS: u64 = 200;
    let specs: [(&str, Option<&str>, u64); 5] = [
        ("views.baseline.no-view", None, ctx.pick(100_000, 20_000)),
        ("views.baseline.no-view.1m", None, 1_000_000),
        ("views.baseline.no-view.5m", None, 5_000_000),
        (
            "views.join.churn",
            Some("view:join"),
            ctx.pick(100_000, 20_000),
        ),
        (
            "views.grouped.churn",
            Some("view:grouped"),
            ctx.pick(100_000, 20_000),
        ),
    ];
    for (id, view, total) in specs {
        if !ctx.want(id) {
            continue;
        }
        let started = Instant::now();
        let orders = ORDERS;
        let instruments = INSTRUMENTS;
        let pubs = ctx.cli.publishers.max(1);
        let order_totals = split_schedule_total(total, pubs);
        let key_shares = split_schedule_total(orders, pubs);
        let mut key_offsets = Vec::with_capacity(pubs);
        let mut koff = 0u64;
        for &ks in &key_shares {
            key_offsets.push(koff);
            koff += ks;
        }
        assert_eq!(order_totals.iter().sum::<u64>(), total);
        assert_eq!(key_shares.iter().sum::<u64>(), orders);
        let broker = Broker::spawn(&ctx.exe, &ctx.cli.memory_profile, None, vec![]);
        // Each key is written by exactly one publisher, so its final value is known.
        let last_qty: Arc<Vec<AtomicU64>> =
            Arc::new((0..orders).map(|_| AtomicU64::new(u64::MAX)).collect());
        let last_instr: Arc<Vec<AtomicU64>> =
            Arc::new((0..orders).map(|_| AtomicU64::new(0)).collect());
        let last_ts: Arc<Vec<AtomicU64>> =
            Arc::new((0..orders).map(|_| AtomicU64::new(0)).collect());
        type Replica = Arc<Mutex<(HashMap<String, (f64, f64)>, u64, LatencyAcc)>>;
        let replica: Replica = Arc::default();
        let mut reader = None;
        if let Some(sid) = view {
            let (mut vw, mut vr) = ws_connect(&broker.ws_url, "stress-bench-view").await;
            let _ = subscribe(
                &mut vw,
                &mut vr,
                sid,
                "orders",
                None,
                Value::Null,
                &mut |_| {},
            )
            .await;
            let (r2, q2, t2) = (replica.clone(), last_qty.clone(), last_ts.clone());
            let grouped = sid == "view:grouped";
            reader = Some((
                vw,
                spawn_reader(vr, move |t| {
                    let Some(key) = find_str(t, "\"key\":") else {
                        return;
                    };
                    let mut g = r2.lock().expect("replica");
                    if t.contains("\"op\":\"UPSERT\"") {
                        g.1 += 1;
                        if grouped {
                            let count = num_after(t, "\"count\":").unwrap_or(-1.0);
                            let sum = num_after(t, "\"sumQty\":").unwrap_or(-1.0);
                            g.0.insert(key.to_string(), (count, sum));
                        } else {
                            let qty = num_after(t, "\"quantity\":").unwrap_or(-1.0);
                            let price = num_after(t, "\"securityPrice\":").unwrap_or(-1.0);
                            if let Some(k) =
                                key.strip_prefix('O').and_then(|k| k.parse::<usize>().ok())
                            {
                                if k < q2.len() && q2[k].load(Ordering::Relaxed) == qty as u64 {
                                    let d = now_ns().saturating_sub(t2[k].load(Ordering::Relaxed));
                                    g.2.record(d);
                                }
                            }
                            g.0.insert(key.to_string(), (qty, price));
                        }
                    } else if t.contains("\"op\":\"REMOVE\"") {
                        g.1 += 1;
                        g.0.remove(key);
                    }
                }),
            ));
        }
        let setup_secs = started.elapsed().as_secs_f64();
        let t0 = Instant::now();
        let sec_shares = split_schedule_total(instruments, 1);
        let sec_pub = run_publishers(&broker.ws_url, 1, |p| PubCfg {
            topic: "securities".into(),
            rate: None,
            duration: Duration::from_secs(3_600),
            total: Some(sec_shares[p]),
            window: 1_024,
            send_batch_frames: 0,
            send_batch_bytes: 0,
            send_batch_age: Duration::ZERO,
            publisher_index: 0,
            publisher_count: 1,
            stamp_submit_ts: false,
            body: Arc::new(move |n, _, key, data| {
                key.clear();
                key.push('I');
                key.push_str(&n.to_string());
                data.clear();
                data.push_str(&format!("{{\"symbol\":\"S{n}\",\"price\":{}}}", 100 + n));
            }),
            track_ack: false,
        });
        let (lq, li, lt) = (last_qty.clone(), last_instr.clone(), last_ts.clone());
        let order_pub = run_publishers(&broker.ws_url, pubs, |p| {
            let (lq, li, lt) = (lq.clone(), li.clone(), lt.clone());
            let keys_here = key_shares[p];
            let k_base = key_offsets[p];
            let per_pub = order_totals[p];
            PubCfg {
                topic: "orders".into(),
                rate: None,
                duration: Duration::from_secs(3_600),
                total: Some(per_pub),
                window: 4_096,
                send_batch_frames: 0,
                send_batch_bytes: 0,
                send_batch_age: Duration::ZERO,
                publisher_index: 0,
                publisher_count: 1,
                stamp_submit_ts: false,
                body: Arc::new(move |n, ts, key, data| {
                    let k = k_base + n % keys_here.max(1);
                    let instr = (k * 7 + n) % instruments;
                    lq[k as usize].store(n, Ordering::Relaxed);
                    li[k as usize].store(instr, Ordering::Relaxed);
                    lt[k as usize].store(ts, Ordering::Relaxed);
                    key.clear();
                    key.push('O');
                    key.push_str(&k.to_string());
                    data.clear();
                    data.push_str(&format!(
                        "{{\"desk\":\"desk-{}\",\"currency\":\"USD\",\"instrument_id\":\"I{instr}\",\"quantity\":{n}}}",
                        k % 8
                    ));
                }),
                track_ack: false,
            }
            .publisher_slots(p, pubs)
        });
        let (sres, res) = tokio::join!(sec_pub, order_pub);
        let active_secs = res.ack_secs.max(1e-9);
        let sec_active = sres.ack_secs.max(1e-9);
        let securities_overlap_secs = sec_active.min(active_secs);
        let drain_secs = (sec_active - active_secs).max(0.0);
        let order_rate = res.acked as f64 / active_secs;
        let secs = t0.elapsed().as_secs_f64();
        let mut c = CaseResult::new(id, "n/a (commit rate)");
        c.published = res.acked;
        c.ingress_per_sec = res.acked as f64 / secs.max(1e-9);
        c.errors = res.errors + sres.errors;
        c.check(
            res.acked == total,
            format!("orders published {} of {total}", res.acked),
        );
        c.check(
            sres.acked == instruments,
            format!("securities published {} of {instruments}", sres.acked),
        );
        let total_wire_bytes = res.bytes_sent + sres.bytes_sent;
        let mut details = json!({
            "messages": total,
            "orders": orders,
            "instruments": instruments,
            "commitRate": c.ingress_per_sec,
            "setupSecs": setup_secs,
            "securitiesOverlapSecs": securities_overlap_secs,
            "activeSecs": active_secs,
            "drainSecs": drain_secs,
            "actualOrders": res.acked,
            "actualSecurities": sres.acked,
            "totalWireBytes": total_wire_bytes,
            "orderRate": order_rate,
            "publisherOrderTotals": order_totals,
            "publisherKeyShares": key_shares,
        });
        if let Some(sid) = view {
            // Ground truth from the final value of every key.
            let mut want: HashMap<String, (f64, f64)> = HashMap::new();
            for k in 0..orders as usize {
                let q = last_qty[k].load(Ordering::Relaxed);
                if q == u64::MAX {
                    continue;
                }
                if sid == "view:grouped" {
                    let e = want
                        .entry(format!("desk-{}|USD", k % 8))
                        .or_insert((0.0, 0.0));
                    e.0 += 1.0;
                    e.1 += q as f64;
                } else {
                    let price = 100.0 + last_instr[k].load(Ordering::Relaxed) as f64;
                    want.insert(format!("O{k}"), (q as f64, price));
                }
            }
            let deadline = Instant::now() + Duration::from_secs(30);
            let mut mismatched;
            loop {
                {
                    let g = replica.lock().expect("replica");
                    mismatched = want.iter().filter(|(k, v)| g.0.get(*k) != Some(v)).count()
                        + g.0.keys().filter(|k| !want.contains_key(*k)).count();
                }
                if mismatched == 0 || Instant::now() > deadline {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let converged_ms = t0.elapsed().as_secs_f64() * 1e3 - secs * 1e3;
            let g = std::mem::take(&mut *replica.lock().expect("replica"));
            c.delivered = g.1;
            c.egress_per_sec = g.1 as f64 / secs.max(1e-9);
            c.check(
                mismatched == 0,
                format!(
                    "{mismatched} of {} view rows differ from ground truth after 30 s",
                    want.len()
                ),
            );
            if sid == "view:join" {
                c.latency = latency_pct(&g.2);
                c.latency_metric = "publish -> view row carrying the key's final write".into();
            } else {
                c.latency = pct_ms(&mut [converged_ms.max(0.0)]);
                c.latency_metric = "convergence after the last commit".into();
            }
            let admin = http_get_json(&broker.admin, "/admin/v1/views").unwrap_or(Value::Null);
            c.summary = format!(
                "{} view rows exactly equal to ground truth ({} frames); converged {converged_ms:.0} ms after the last commit",
                want.len(),
                c.delivered
            );
            details["viewRows"] = json!(want.len());
            details["convergedAfterLastCommitMs"] = json!(converged_ms);
            details["adminViews"] = admin;
        } else {
            c.summary = format!("{:.0} commits/s with no view", c.ingress_per_sec);
        }
        if let Some((_, r)) = reader.take() {
            r.abort();
        }
        c.peak_rss_mb = broker.peak_rss_mb();
        c.details = details;
        out.cases.push(c.finish(started));
    }
    out
}
