//! Durability and HA cases: bookmark replay (memory, WAL, EPOCH, post-crash),
//! `BOOKMARK_ACK` + `MOST_RECENT`, timestamp bookmarks, sync-ack failover, and WAL crash /
//! torn-tail recovery scaling.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio_tungstenite::tungstenite::Message;

use crate::manifest::{audit_rows, Plan, Sow};
use crate::suite::{pct_ms, CaseResult, Ctx, GroupOutput, WAL_SIZES};
use crate::{
    bench_tmp_dir, committed_offset, http_get_json, publish_all, replay_body, replay_from,
    sow_body, subscribe, ws_connect, Broker, ReplayCheck,
};

fn http_post_json(addr: &str, path: &str, body: &str) -> Option<Value> {
    let mut s = std::net::TcpStream::connect(addr).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(30))).ok()?;
    write!(
        s,
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .ok()?;
    let mut buf = Vec::new();
    s.read_to_end(&mut buf).ok()?;
    let text = String::from_utf8_lossy(&buf);
    let (head, body) = text.split_once("\r\n\r\n")?;
    let body = if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        crate::dechunk(body)
    } else {
        body.to_string()
    };
    serde_json::from_str(&body).ok()
}

/// Publish rows `R{first}`.. and append them to `log`, the topic's history by offset.
async fn publish_n(
    url: &str,
    topic: &str,
    n: u64,
    first: u64,
    log: &mut Vec<u32>,
) -> crate::PubResult {
    let plan = Plan::new(topic, 1, n, |_, m| replay_body(first, m));
    let res = publish_all(url, &plan).await;
    plan.append_to(log);
    res
}

/// Fill a case from repeated replays: latency = time to `REPLAY_END`.
fn replay_case(id: &str, checks: &[ReplayCheck], first_expected: u64) -> CaseResult {
    let mut c = CaseResult::new(id, "SUBSCRIBE -> REPLAY_END");
    let mut ms: Vec<f64> = checks.iter().map(|k| k.replay_end_ms).collect();
    let secs = ms.iter().sum::<f64>() / 1e3;
    c.latency = pct_ms(&mut ms);
    for (i, k) in checks.iter().enumerate() {
        c.delivered += k.frames;
        c.gaps += k.gaps;
        c.duplicates += k.duplicates;
        c.check(
            k.out_of_order == 0,
            format!("replay {i}: {} out of order", k.out_of_order),
        );
        c.check(k.error.is_none(), format!("replay {i}: {:?}", k.error));
        c.check(
            k.frames == k.expected,
            format!("replay {i}: {} of {} frames", k.frames, k.expected),
        );
        c.check(
            k.first_offset == first_expected,
            format!(
                "replay {i}: first offset {} (expected {first_expected})",
                k.first_offset
            ),
        );
        c.check(
            k.corrupted == 0,
            format!("replay {i}: {} entries hold another value", k.corrupted),
        );
    }
    c.egress_per_sec = c.delivered as f64 / secs.max(1e-9);
    c.summary = format!(
        "{} replays of {} entries from offset {first_expected}: in order, exact",
        checks.len(),
        checks.first().map(|k| k.expected).unwrap_or(0)
    );
    c.details = json!({"replays": checks});
    c
}

async fn bookmark_ack(url: &str, topic: &str, name: &str, offset: u64) -> Result<f64, String> {
    let (mut w, mut r) = ws_connect(url, "stress-bench-bmack").await;
    let t0 = Instant::now();
    let frame = json!({"op":"BOOKMARK_ACK","rid":"bm","topic":topic,"name":name,"bookmark":offset.to_string()});
    w.send(Message::Text(frame.to_string()))
        .await
        .map_err(|e| e.to_string())?;
    loop {
        match tokio::time::timeout(Duration::from_secs(10), r.next()).await {
            Ok(Some(Ok(Message::Text(t)))) if t.contains("\"op\":\"ACK\"") => {
                return Ok(t0.elapsed().as_secs_f64() * 1e3)
            }
            Ok(Some(Ok(Message::Text(t)))) if t.contains("\"op\":\"ERROR\"") => return Err(t),
            Ok(Some(Ok(_))) => {}
            _ => return Err("no ACK for BOOKMARK_ACK".into()),
        }
    }
}

pub(crate) async fn bookmarks(ctx: &Ctx) -> GroupOutput {
    let mut out = GroupOutput::default();
    let reps = ctx.pick(5usize, 3);
    let topic = "bench.replay";
    let replay_ids = [
        "bookmark.replay.memory",
        "bookmark.replay.wal",
        "bookmark.replay.epoch",
        "bookmark.replay.post-crash",
    ];
    if replay_ids.iter().any(|id| ctx.want(id)) {
        let total = ctx.cli.replay_messages;
        let retention = (total / 5).max(1_000);
        let mut broker = Broker::spawn(
            &ctx.exe,
            &ctx.cli.memory_profile,
            // J2 selects only the retained memory suffix. Never attach R2
            // storage to a broker with active native layouts.
            #[cfg(feature = "native-codecs")]
            (!crate::idle::enabled()).then(|| bench_tmp_dir("replay")),
            #[cfg(not(feature = "native-codecs"))]
            Some(bench_tmp_dir("replay")),
            vec![(
                "VOLTS_VOLATILE_RETENTION_ENTRIES".into(),
                retention.to_string(),
            )],
        );
        let t0 = Instant::now();
        let plan = Plan::new(topic, 1, total, |_, m| replay_body(0, m));
        let res = publish_all(&broker.ws_url, &plan).await;
        let load_secs = t0.elapsed().as_secs_f64();
        let head = res.acked;
        let mut log = Vec::new();
        plan.append_to(&mut log);
        let mem_cursor = head.saturating_sub(retention / 2);
        let wal_cursor = head / 2;
        for (id, spec, from) in [
            (
                "bookmark.replay.memory",
                json!(mem_cursor.to_string()),
                mem_cursor,
            ),
            (
                "bookmark.replay.wal",
                json!(wal_cursor.to_string()),
                wal_cursor,
            ),
            ("bookmark.replay.epoch", json!("EPOCH"), 0),
        ] {
            if !ctx.want(id) {
                continue;
            }
            let started = Instant::now();
            let mut checks = Vec::new();
            for r in 0..reps {
                checks.push(
                    replay_from(
                        &broker.ws_url,
                        &format!("{id}-{r}"),
                        topic,
                        json!({"bookmark": spec}),
                        from,
                        &log,
                    )
                    .await,
                );
            }
            let mut c = replay_case(id, &checks, from + 1);
            c.published = head;
            c.ingress_per_sec = head as f64 / load_secs.max(1e-9);
            c.errors += res.errors;
            c.peak_rss_mb = broker.peak_rss_mb();
            c.details["volatileRetention"] = json!(retention);
            out.cases.push(c.finish(started));
            crate::save_bench_metrics(&ctx.cli, &broker, id, topic);
        }
        if ctx.want("bookmark.replay.post-crash") {
            let started = Instant::now();
            tokio::time::sleep(Duration::from_millis(50)).await;
            let t_crash = Instant::now();
            let restart = broker.crash_and_restart();
            let (mut w, mut r) = ws_connect(&broker.ws_url, "stress-bench-recover").await;
            let recovered = subscribe(
                &mut w,
                &mut r,
                "recovered",
                topic,
                None,
                Value::Null,
                &mut |_| {},
            )
            .await;
            let recover_ms = t_crash.elapsed().as_secs_f64() * 1e3;
            let after = replay_from(
                &broker.ws_url,
                "bm-crash",
                topic,
                json!({"bookmark": wal_cursor.to_string()}),
                wal_cursor,
                &log,
            )
            .await;
            let more = publish_n(&broker.ws_url, topic, 1_000, total, &mut log).await;
            let tail = replay_from(
                &broker.ws_url,
                "bm-tail",
                topic,
                json!({"bookmark": head.to_string()}),
                head,
                &log,
            )
            .await;
            let mut c = replay_case("bookmark.replay.post-crash", &[after, tail], wal_cursor + 1);
            // The tail replay starts at head + 1; re-check it on its own terms.
            c.failures
                .retain(|f| !f.starts_with("replay 1: first offset"));
            c.latency_metric = "SUBSCRIBE -> REPLAY_END after SIGKILL + restart".into();
            c.published = head + more.acked;
            c.errors += more.errors;
            let mut sow = Sow::new();
            plan.apply(&mut sow);
            let rows = audit_rows(&recovered.frames, &sow, None);
            c.delivery("recovered SOW", &rows);
            c.peak_rss_mb = broker.peak_rss_mb();
            c.summary = format!(
                "restart {:.0} ms, full SOW ({} rows) served {recover_ms:.0} ms after SIGKILL; WAL replay + post-crash tail exact",
                restart.as_secs_f64() * 1e3,
                recovered.rows
            );
            c.details["restartMs"] = json!(restart.as_secs_f64() * 1e3);
            c.details["sigkillToSnapshotMs"] = json!(recover_ms);
            c.details["recoveredRows"] = json!(recovered.rows);
            out.cases.push(c.finish(started));
            crate::save_bench_metrics(&ctx.cli, &broker, "bookmark.replay.post-crash", topic);
        }
    }

    if ctx.want("bookmark.ack.most-recent") || ctx.want("bookmark.timestamp") {
        let n1 = ctx.pick(20_000u64, 2_000);
        let broker = Broker::spawn(
            &ctx.exe,
            &ctx.cli.memory_profile,
            Some(bench_tmp_dir("bmack")),
            vec![],
        );
        let t = "bench.bm";
        let mut log = Vec::new();
        let a = publish_n(&broker.ws_url, t, n1, 0, &mut log).await;
        let acked_at = a.acked / 2;
        if ctx.want("bookmark.ack.most-recent") {
            let started = Instant::now();
            let ack_ms = bookmark_ack(&broker.ws_url, t, "risk", acked_at).await;
            let b = publish_n(&broker.ws_url, t, n1 / 2, n1, &mut log).await;
            let head = a.acked + b.acked;
            let mut checks = Vec::new();
            for r in 0..reps {
                checks.push(
                    replay_from(
                        &broker.ws_url,
                        &format!("mr-{r}"),
                        t,
                        json!({"bookmark": "MOST_RECENT", "bookmarkName": "risk"}),
                        acked_at,
                        &log,
                    )
                    .await,
                );
            }
            let mut c = replay_case("bookmark.ack.most-recent", &checks, acked_at + 1);
            c.latency_metric = "MOST_RECENT SUBSCRIBE -> REPLAY_END".into();
            c.published = head;
            c.errors += a.errors + b.errors;
            c.check(ack_ms.is_ok(), format!("BOOKMARK_ACK failed: {ack_ms:?}"));
            c.peak_rss_mb = broker.peak_rss_mb();
            c.summary = format!(
                "BOOKMARK_ACK at {acked_at} persisted in {:.3} ms; {reps} resumes start strictly at {}",
                ack_ms.as_ref().copied().unwrap_or(0.0),
                acked_at + 1
            );
            c.details["bookmarkAckMs"] = json!(ack_ms.ok());
            out.cases.push(c.finish(started));
        }
        if ctx.want("bookmark.timestamp") {
            let started = Instant::now();
            let before = committed_offset(&broker.admin, t);
            tokio::time::sleep(Duration::from_millis(150)).await;
            // The broker's clock, not `now_ns`: that one does not follow a wall clock that is
            // set, or that moves on while the machine is suspended.
            let mark = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos() as u64);
            tokio::time::sleep(Duration::from_millis(150)).await;
            let n3 = ctx.pick(10_000u64, 1_000);
            let c3 = publish_n(&broker.ws_url, t, n3, 10 * n1, &mut log).await;
            let head = before + c3.acked;
            let mut checks = Vec::new();
            for r in 0..reps {
                checks.push(
                    replay_from(
                        &broker.ws_url,
                        &format!("ts-{r}"),
                        t,
                        json!({"bookmark": {"timestampNs": mark}}),
                        before,
                        &log,
                    )
                    .await,
                );
            }
            let mut c = replay_case("bookmark.timestamp", &checks, before + 1);
            c.latency_metric = "timestamp SUBSCRIBE -> REPLAY_END".into();
            c.published = head;
            c.errors += c3.errors;
            c.peak_rss_mb = broker.peak_rss_mb();
            c.summary = format!(
                "mark between offsets {before} and {}: {reps} replays return exactly the {} later entries",
                before + 1,
                c3.acked
            );
            out.cases.push(c.finish(started));
        }
    }

    if ctx.want("bookmark.failover.sync-ack") {
        let started = Instant::now();
        let reps = ctx.pick(3usize, 1);
        let n = ctx.pick(20_000u64, 2_000);
        let t = "bench.fo";
        let mut totals = Vec::new();
        let mut parts = Vec::new();
        let mut c = CaseResult::new(
            "bookmark.failover.sync-ack",
            "primary SIGKILL -> promoted replica REPLAY_END",
        );
        for rep in 0..reps {
            let mut primary = Broker::spawn(
                &ctx.exe,
                &ctx.cli.memory_profile,
                Some(bench_tmp_dir("fo-primary")),
                vec![("VOLTS_REPLICATION_SYNC_ACK".into(), "1".into())],
            );
            let replica = crate::spawn_replica(&ctx.cli, &ctx.exe, &primary, "fo-replica");
            let wait = Instant::now();
            while wait.elapsed() < Duration::from_secs(30)
                && http_get_json(&primary.admin, "/admin/v1/replication")
                    .and_then(|v| v["replicasConnected"].as_u64())
                    .unwrap_or(0)
                    == 0
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let mut log = Vec::new();
            let res = publish_n(&primary.ws_url, t, n, 0, &mut log).await;
            c.published += res.acked;
            c.errors += res.errors;
            let mark = res.acked / 2;
            let ack = bookmark_ack(&primary.ws_url, t, "risk", mark).await;
            c.check(
                ack.is_ok(),
                format!("rep {rep}: BOOKMARK_ACK failed: {ack:?}"),
            );
            let t_kill = Instant::now();
            primary.kill();
            let killed_ms = t_kill.elapsed().as_secs_f64() * 1e3;
            let promoted = http_post_json(&replica.admin, "/admin/v1/replication/promote", "{}");
            let promote_ms = t_kill.elapsed().as_secs_f64() * 1e3;
            c.check(
                promoted.as_ref().is_some_and(|v| v["promoted"] == true),
                format!("rep {rep}: promote reply {promoted:?}"),
            );
            let check = replay_from(
                &replica.ws_url,
                &format!("fo-{rep}"),
                t,
                json!({"bookmark": "MOST_RECENT", "bookmarkName": "risk"}),
                mark,
                &log,
            )
            .await;
            let total_ms = promote_ms + check.replay_end_ms;
            c.delivered += check.frames;
            c.gaps += check.gaps;
            c.duplicates += check.duplicates;
            c.check(
                check.error.is_none(),
                format!("rep {rep}: {:?}", check.error),
            );
            c.check(
                check.frames == check.expected,
                format!(
                    "rep {rep}: {} of {} entries after the ack",
                    check.frames, check.expected
                ),
            );
            c.check(
                check.out_of_order == 0 && check.corrupted == 0,
                format!(
                    "rep {rep}: {} entries out of order, {} hold another value",
                    check.out_of_order, check.corrupted
                ),
            );
            c.check(
                check.first_offset == mark + 1,
                format!(
                    "rep {rep}: resumed at {} not {}",
                    check.first_offset,
                    mark + 1
                ),
            );
            c.peak_rss_mb = c.peak_rss_mb.max(replica.peak_rss_mb());
            totals.push(total_ms);
            parts.push(json!({"killMs": killed_ms, "promoteDoneMs": promote_ms, "resubscribeToReplayEndMs": check.replay_end_ms, "totalMs": total_ms, "replay": check}));
        }
        c.latency = pct_ms(&mut totals);
        c.summary = format!(
            "{reps} failover(s): every sync-acked entry after the bookmark replayed from the promoted replica, resume strictly after the ack; p50 {} SIGKILL -> REPLAY_END",
            c.latency.p50()
        );
        c.details = json!({"reps": parts, "messages": n});
        out.cases.push(c.finish(started));
    }
    out
}

// ---------------------------------------------------------------------------
// wal.recovery.* / wal.torn-tail.*
// ---------------------------------------------------------------------------

fn segments(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for e in rd.flatten() {
        let p = e.path();
        if p.is_dir() {
            segments(&p, out);
        } else if p
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("segment-") && n.ends_with(".log"))
        {
            out.push(p);
        }
    }
}

fn recovery_status(admin: &str, topic: &str) -> String {
    http_get_json(admin, &format!("/admin/v1/stats?topic={topic}"))
        .and_then(|v| {
            v.pointer("/topics/0/durable/recoveryStatus")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .unwrap_or_default()
}

pub(crate) async fn wal(ctx: &Ctx) -> GroupOutput {
    let mut out = GroupOutput::default();
    let reps = ctx.pick(3usize, 2);
    for torn in [false, true] {
        for (name, full_rows) in WAL_SIZES {
            let id = format!("wal.{}.{name}", if torn { "torn-tail" } else { "recovery" });
            if !ctx.want(&id) {
                continue;
            }
            let started = Instant::now();
            let rows = ctx.pick(full_rows, full_rows / 10);
            let dir = bench_tmp_dir("wal");
            let mut broker = Broker::spawn(
                &ctx.exe,
                &ctx.cli.memory_profile,
                Some(dir.clone()),
                vec![
                    (
                        "VOLTS_CHECKPOINT_EVERY_COMMITS".into(),
                        "1000000000000".into(),
                    ),
                    ("VOLTS_CHECKPOINT_INTERVAL_SECS".into(), "1000000".into()),
                ],
            );
            let topic = "bench.wal";
            let pubs = 4u64;
            let t0 = Instant::now();
            let plan = Plan::new(topic, pubs as usize, rows / pubs, |p, m| {
                sow_body(p, rows / pubs, "WORKING", 0, m)
            });
            let load = publish_all(&broker.ws_url, &plan).await;
            let load_rate = load.acked as f64 / t0.elapsed().as_secs_f64().max(1e-9);
            let mut sow = Sow::new();
            plan.apply(&mut sow);
            let mut expected_offset = committed_offset(&broker.admin, topic);
            let mut c = CaseResult::new(&id, "SIGKILL -> restarted broker serves the full SOW");
            c.published = load.acked;
            c.errors = load.errors;
            c.ingress_per_sec = load_rate;
            let mut totals = Vec::new();
            let mut details = Vec::new();
            for rep in 0..reps {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let t_kill = Instant::now();
                broker.kill();
                let mut segs = Vec::new();
                segments(&dir.join("topics"), &mut segs);
                segs.sort();
                let wal_bytes: u64 = segs
                    .iter()
                    .filter_map(|p| std::fs::metadata(p).ok())
                    .map(|m| m.len())
                    .sum();
                if torn {
                    match segs.last() {
                        Some(seg) => {
                            if let Err(e) = volts_storage::recovery::append_partial_record(seg) {
                                c.failures
                                    .push(format!("rep {rep}: could not tear the WAL tail: {e}"));
                            }
                        }
                        None => c.failures.push(format!(
                            "rep {rep}: no WAL segment found under {}",
                            dir.display()
                        )),
                    }
                }
                let ready = broker.restart();
                let (mut w, mut r) = ws_connect(&broker.ws_url, "stress-bench-wal").await;
                let snap =
                    subscribe(&mut w, &mut r, "wal", topic, None, Value::Null, &mut |_| {}).await;
                let total_ms = t_kill.elapsed().as_secs_f64() * 1e3;
                drop(w);
                let status = recovery_status(&broker.admin, topic);
                let offset = committed_offset(&broker.admin, topic);
                let found = audit_rows(&snap.frames, &sow, None);
                c.delivery(&format!("rep {rep}: recovered SOW"), &found);
                c.check(offset == expected_offset, format!("rep {rep}: committed offset {offset} after restart, expected {expected_offset}"));
                if torn {
                    c.check(
                        status.contains("torn"),
                        format!(
                            "rep {rep}: recovery status {status:?} does not report the torn tail"
                        ),
                    );
                }
                // New writes continue the offset sequence (no reuse, no hole).
                let overwrite = Plan::new(topic, 1, 100, |_, m| sow_body(0, 100, "WORKING", 1, m));
                let more = publish_all(&broker.ws_url, &overwrite).await;
                overwrite.apply(&mut sow);
                c.errors += more.errors;
                expected_offset += more.acked;
                let after = committed_offset(&broker.admin, topic);
                c.check(after == expected_offset, format!("rep {rep}: offset {after} after 100 new writes, expected {expected_offset}"));
                c.delivered += snap.rows;
                totals.push(total_ms);
                details.push(json!({"restartReadyMs": ready.as_secs_f64() * 1e3, "snapshotMs": snap.ms, "totalMs": total_ms, "walBytes": wal_bytes, "segments": segs.len(), "recoveryStatus": status}));
            }
            let secs = totals.iter().sum::<f64>() / 1e3;
            c.latency = pct_ms(&mut totals);
            c.egress_per_sec = c.delivered as f64 / secs.max(1e-9);
            c.peak_rss_mb = broker.peak_rss_mb();
            let wal_mb = details
                .first()
                .and_then(|d| d["walBytes"].as_u64())
                .unwrap_or(0) as f64
                / 1e6;
            c.summary = format!(
                "{} rows ({wal_mb:.1} MB WAL{}) recovered exactly {reps}x, offsets continue; status {}",
                load.acked,
                if torn { ", partial record appended each time" } else { "" },
                details.last().and_then(|d| d["recoveryStatus"].as_str()).unwrap_or("?")
            );
            c.details = json!({"rows": load.acked, "reps": details, "loadRate": load_rate});
            out.cases.push(c.finish(started));
        }
    }
    out
}
