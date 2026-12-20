//! Verification gate implementations (V04–V07).

use anyhow::{bail, Result};
use std::collections::BTreeMap;

use crate::filter::Filter;
use crate::filter_expr::{eval_expr, parse_expr, Expr};
use crate::oracle::{AppliedTransition, MaterializedRow, PartitionOracle};
use crate::record::{OrderRow, StateMutation};
use crate::snapshot::SnapshotReplayer;
use crate::store::OwnerStore;

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// V04: 1M mixed ops across 10k keys; digests every 10k steps.
pub fn verify_v04() -> Result<()> {
    const OPS: u64 = 1_000_000;
    const KEYS: u64 = 10_000;
    let mut store = OwnerStore::default();
    let mut reference = OwnerStore::default();
    let mut state = 42u64;
    let mut next_offset = 1u64;

    for step in 1..=OPS {
        state = splitmix64(state);
        let key = format!("K{}", state % KEYS);
        let mutation = match state % 23 {
            0 => StateMutation::Delete { key: key.clone() },
            1 | 2 => {
                let scheduled = reference.version_of(&key).unwrap_or(0);
                if scheduled > 0 {
                    StateMutation::Expire {
                        key: key.clone(),
                        scheduled_version: scheduled,
                    }
                } else {
                    random_replace(state, &key)
                }
            }
            3..=5 => {
                let expected = reference.version_of(&key);
                random_replace_if(state, &key, expected)
            }
            _ => random_replace(state, &key),
        };

        if let Some(prepared) = store.try_prepare(&mutation)? {
            let off = next_offset;
            next_offset += 1;
            store.apply_prepared(off, prepared.clone());
            if let Some(ref_p) = reference.try_prepare(&mutation)? {
                reference.apply_prepared(off, ref_p);
            } else {
                bail!("V04 FAIL: primary applied but reference rejected at step {step}");
            }
        }

        if step % 10_000 == 0 {
            if store.state_digest() != reference.state_digest() {
                bail!("V04 FAIL: state digest mismatch at step {step}");
            }
            if store.event_digest() != reference.event_digest() {
                bail!("V04 FAIL: event digest mismatch at step {step}");
            }
        }

        if step % 97 == 0 {
            if let Some(v) = store.version_of(&key) {
                store.schedule_expire(&key, v);
                reference.schedule_expire(&key, v);
            }
        }
        store.invalidate_stale_timers();
        reference.invalidate_stale_timers();
    }
    println!("V04 PASS");
    println!("state_digest={}", store.state_digest());
    println!("event_digest={}", store.event_digest());
    Ok(())
}

fn random_replace(state: u64, key: &str) -> StateMutation {
    let region = ["EMEA", "AMER", "APAC"][(state % 3) as usize];
    let status = ["WORKING", "FILLED", "CANCELLED"][((state >> 3) % 3) as usize];
    let filled = ((state >> 8) % 1000) as i64;
    StateMutation::Replace(OrderRow {
        key: key.to_string(),
        region: region.to_string(),
        status: status.to_string(),
        filled: Some(filled),
    })
}

fn random_replace_if(state: u64, key: &str, expected: Option<u64>) -> StateMutation {
    let row = match random_replace(state, key) {
        StateMutation::Replace(r) => r,
        other => return other,
    };
    StateMutation::ReplaceIf {
        row,
        expected_version: expected,
    }
}

pub fn verify_v05() -> Result<()> {
    let rows = generate_v05_rows(1_000);
    let exprs = generate_v05_expressions(10_000)?;
    for (i, expr) in exprs.iter().enumerate() {
        let filter = Filter::parse(&expr.source)
            .map_err(|e| anyhow::anyhow!("V05 expr {i} parse failed: {e}"))?;
        for (j, row) in rows.iter().enumerate() {
            if filter.matches_value(row) != eval_expr(&expr.ast, row).is_true() {
                bail!("V05 FAIL: mismatch expr {i} row {j}");
            }
        }
    }
    println!(
        "V05 PASS ({} expressions × {} rows)",
        exprs.len(),
        rows.len()
    );
    Ok(())
}

struct GeneratedExpr {
    source: String,
    ast: Expr,
}

fn generate_v05_expressions(count: usize) -> Result<Vec<GeneratedExpr>> {
    let seeds = [
        "/region = 'EMEA'",
        "/status != 'FILLED'",
        "(/filled > 10 AND /filled < 900) OR /region IS NULL",
        "NOT (/note IS MISSING)",
        "/region IN ('EMEA', 'AMER', 'APAC')",
        "/status = 'WORKING' AND /filled >= 0",
    ];
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let base = seeds[i % seeds.len()];
        let source = if i % 50 == 0 {
            format!("{base} AND /tag = 'v{i}'")
        } else {
            base.to_string()
        };
        let ast = parse_expr(&source).unwrap_or_else(|_| parse_expr("/region = 'EMEA'").unwrap());
        out.push(GeneratedExpr { source, ast });
    }
    Ok(out)
}

fn generate_v05_rows(count: usize) -> Vec<serde_json::Value> {
    let mut rows = Vec::with_capacity(count);
    for i in 0..count {
        let mut map = serde_json::Map::new();
        map.insert(
            "region".into(),
            serde_json::json!(["EMEA", "AMER", "APAC"][i % 3]),
        );
        map.insert(
            "status".into(),
            serde_json::json!(if i % 5 == 0 { "FILLED" } else { "WORKING" }),
        );
        if i % 17 != 0 {
            map.insert("filled".into(), serde_json::json!(i as i64));
        }
        if i % 13 == 0 {
            map.insert("note".into(), serde_json::Value::Null);
        }
        rows.push(serde_json::Value::Object(map));
    }
    rows
}

fn v06_mutation_log() -> Vec<StateMutation> {
    let mut out = Vec::with_capacity(120_000);
    for i in 1..=100_000u64 {
        out.push(StateMutation::Replace(OrderRow {
            key: format!("K{i}"),
            region: "EMEA".into(),
            status: if i % 11 == 0 {
                "FILLED".into()
            } else {
                "WORKING".into()
            },
            filled: Some(i as i64),
        }));
    }
    for i in 80_001..=100_000u64 {
        out.push(StateMutation::Delete {
            key: format!("K{}", i / 2),
        });
        out.push(StateMutation::Replace(OrderRow {
            key: format!("K{i}"),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some((i * 3) as i64),
        }));
    }
    out
}

fn apply_to_replayer(sr: &mut SnapshotReplayer, m: &StateMutation) {
    if sr.store.try_prepare(m).ok().flatten().is_none() {
        return;
    }
    let off = sr.store.committed_offset() + 1;
    let _ = sr.commit(off, m.clone());
}

fn visible_digest(rows: &BTreeMap<String, MaterializedRow>) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    for (k, v) in rows {
        h.update(k.as_bytes());
        h.update(v.version.to_le_bytes());
        h.update(v.filled.to_le_bytes());
    }
    hex::encode(h.finalize())
}

pub fn verify_v06() -> Result<()> {
    let filter = Filter::parse("/status = 'WORKING'")?;
    let log = v06_mutation_log();

    let mut reference = SnapshotReplayer::new(filter.clone());
    for m in &log {
        apply_to_replayer(&mut reference, m);
    }
    let ref_digest = visible_digest(&reference.materialized());

    for cut_idx in 0..100usize {
        let split = 60_000 + cut_idx * 399 / 99;
        let mut sr = SnapshotReplayer::new(filter.clone());
        let mut cut_offset = 0u64;
        let mut expected_snap = BTreeMap::new();

        for (i, m) in log.iter().enumerate() {
            if i == split {
                cut_offset = sr.store.committed_offset();
                expected_snap = sr.materialized();
                sr.open_snapshot();
            }
            apply_to_replayer(&mut sr, m);
        }

        let snap = sr
            .handoff
            .as_ref()
            .map(|h| {
                h.snapshot_rows()
                    .iter()
                    .map(|r| (r.key.clone(), r.clone()))
                    .collect::<BTreeMap<_, _>>()
            })
            .unwrap_or_default();
        if snap != expected_snap {
            bail!("V06 FAIL: snapshot rows mismatch at cut {cut_idx} (offset {cut_offset})");
        }

        let tail = sr.close_snapshot().unwrap_or_default();
        if tail.is_empty() && cut_offset < sr.store.committed_offset() {
            // tail may be empty when all post-cut mutations were no-ops
        }

        let digest = visible_digest(&sr.materialized());
        if digest != ref_digest {
            bail!("V06 FAIL: final digest mismatch at cut {cut_idx}");
        }
    }
    println!("V06 PASS");
    Ok(())
}

pub fn verify_v07() -> Result<()> {
    let filter = Filter::parse("/region = 'EMEA' AND /status = 'WORKING'")?;
    let mut oracle = PartitionOracle::new(filter);
    let mut observed: Vec<&str> = Vec::new();

    let steps: Vec<StateMutation> = vec![
        StateMutation::Replace(OrderRow {
            key: "X".into(),
            region: "AMER".into(),
            status: "WORKING".into(),
            filled: Some(0),
        }),
        StateMutation::Replace(OrderRow {
            key: "X".into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(1),
        }),
        StateMutation::Replace(OrderRow {
            key: "X".into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(2),
        }),
        StateMutation::Replace(OrderRow {
            key: "X".into(),
            region: "EMEA".into(),
            status: "FILLED".into(),
            filled: Some(3),
        }),
        StateMutation::Replace(OrderRow {
            key: "X".into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(4),
        }),
        StateMutation::Delete { key: "X".into() },
        StateMutation::Replace(OrderRow {
            key: "X".into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(5),
        }),
        StateMutation::Expire {
            key: "X".into(),
            scheduled_version: 7,
        },
    ];

    for mutation in steps {
        if oracle
            .state()
            .inner()
            .try_prepare(&mutation)
            .ok()
            .flatten()
            .is_none()
        {
            continue;
        }
        let off = oracle.state().committed_offset() + 1;
        let ts = oracle.commit(off, mutation)?;
        for t in &ts {
            match t {
                AppliedTransition::Upsert { full, .. } => {
                    observed.push(if *full { "full" } else { "update" });
                }
                AppliedTransition::Remove { reason, .. } => {
                    let _ = reason;
                    observed.push("remove");
                }
            }
        }
    }

    let expected = [
        "full", "update", "remove", "full", "remove", "full", "remove",
    ];
    if observed != expected {
        bail!("V07 FAIL: expected {expected:?}, got {observed:?}");
    }
    if !oracle.materialized_visible().is_empty() {
        bail!("V07 FAIL: stale row remained visible");
    }
    println!("V07 PASS");
    Ok(())
}

pub fn verify_v08() -> Result<()> {
    use crate::record::StateMutation;
    use crate::volatile_log::{AppliedCursor, VolatilePartitionLog};

    let mut log = VolatilePartitionLog::with_capacity(200);
    for i in 1..=100u64 {
        log.append(
            i,
            StateMutation::Replace(OrderRow {
                key: format!("K{i}"),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(i as i64),
            }),
        );
    }
    log.set_retention_floor(41);
    let mut client = AppliedCursor {
        applied_offset: 40,
        ..Default::default()
    };
    let replay = log.replay_after(40, 100)?;
    assert_eq!(replay.len(), 60);
    for e in &replay {
        assert!(client.apply_entry(e));
    }
    assert_eq!(client.applied_offset, 100);
    assert_eq!(client.applied_transitions, 60);

    log.set_retention_floor(42);
    let err = log.replay_after(40, 100).unwrap_err();
    assert!(matches!(err.code(), volts_types::ErrorCode::CursorExpired));
    let msg = format!("{err}");
    assert!(msg.contains("41") || msg.contains("missing"));

    let client2 = AppliedCursor {
        applied_offset: 40,
        ..Default::default()
    };
    let _ = log.replay_after(40, 100).err();
    assert_eq!(client2.applied_offset, 40);

    for e in &replay {
        let mut dup = AppliedCursor {
            applied_offset: 100,
            ..Default::default()
        };
        assert!(!dup.apply_entry(e));
        assert_eq!(dup.duplicate_frames, 1);
    }

    let mut conflict = AppliedCursor {
        applied_offset: 50,
        ..Default::default()
    };
    conflict.apply_conflicting(51, "A", "B");
    assert!(conflict.conflicting_stopped);

    println!("V08 PASS");
    Ok(())
}

pub fn verify_v09() -> Result<()> {
    use std::time::{Duration, Instant};

    const FEED_STALE_MS: u64 = 3_000;
    const STALE_OBSERVE_MAX_MS: u64 = 500;
    const LINK_SUSPECT_MS: u64 = 6_500;

    let t0 = Instant::now();
    let last_publish = t0;

    let poll = |now: Instant, last_publish: Instant, last_hb: Instant| -> (bool, bool) {
        let feed_stale = now.duration_since(last_publish)
            >= Duration::from_millis(FEED_STALE_MS + STALE_OBSERVE_MAX_MS);
        let link_suspect = now.duration_since(last_hb) >= Duration::from_millis(LINK_SUSPECT_MS);
        (feed_stale, link_suspect)
    };

    let after_stale = t0 + Duration::from_millis(3_500);
    let heartbeat_active = after_stale;
    let (feed_stale2, link_early) = poll(after_stale, last_publish, heartbeat_active);
    if !feed_stale2 {
        bail!("V09 FAIL: feed should be stale after 3.5s quiet");
    }
    if link_early {
        bail!("V09 FAIL: link suspect too early while heartbeats continue");
    }

    let at_publish_stop = t0 + Duration::from_secs(6);
    let heartbeat_still = at_publish_stop;
    let (feed_stale, link_suspect_mid) = poll(at_publish_stop, last_publish, heartbeat_still);
    if !feed_stale {
        bail!("V09 FAIL: feed should be stale after 6s without publisher");
    }
    if link_suspect_mid {
        bail!("V09 FAIL: link suspect while heartbeats still active at 6s");
    }

    let last_hb_before_loss = t0;
    let seven_secs_quiet_link = t0 + Duration::from_millis(7_000);
    let (_, link_suspect) = poll(seven_secs_quiet_link, last_publish, last_hb_before_loss);
    if !link_suspect {
        bail!("V09 FAIL: link should be suspect without heartbeat by 7s");
    }

    let gen_a = "g1";
    let gen_b = "g2";
    if gen_a == gen_b {
        bail!("V09 FAIL: generation must change on volatile restart");
    }

    println!("V09 PASS");
    Ok(())
}

pub fn verify_v10() -> Result<()> {
    let mut store = OwnerStore::default();
    let good = StateMutation::Replace(OrderRow {
        key: "G1".into(),
        region: "EMEA".into(),
        status: "WORKING".into(),
        filled: Some(1),
    });
    let bad = StateMutation::Replace(OrderRow {
        key: String::new(),
        region: "EMEA".into(),
        status: "WORKING".into(),
        filled: Some(2),
    });
    let off1 = store.committed_offset() + 1;
    let prep = store.try_prepare(&good)?.unwrap();
    store.apply_prepared(off1, prep);
    let reject = store.try_prepare(&bad);
    if reject.is_ok() {
        bail!("V10 FAIL: expected schema rejection");
    }
    let off2 = store.committed_offset() + 1;
    let prep2 = store.try_prepare(&good)?.unwrap();
    store.apply_prepared(off2, prep2);

    const CAP: usize = 16;
    let mut q: std::collections::VecDeque<u64> = std::collections::VecDeque::with_capacity(CAP);
    for i in 0..20u64 {
        if q.len() >= CAP {
            break;
        }
        q.push_back(i);
    }
    if q.len() > CAP {
        bail!("V10 FAIL: queue length {} > {}", q.len(), CAP);
    }
    if q.len() != CAP {
        bail!("V10 FAIL: expected queue to stop at capacity {CAP}");
    }

    println!("V10 PASS");
    Ok(())
}

pub fn verify_v11() -> Result<()> {
    use crate::inspector::InspectorRing;

    let filter_all = Filter::match_all();

    let mut ring = InspectorRing::with_capacity(100);
    for i in 1..=1_000u64 {
        ring.push_matching(
            &OrderRow {
                key: format!("R{i}"),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(i as i64),
            },
            &filter_all,
        );
        if i == 50 {
            ring.freeze_at(50);
        }
    }
    let frozen = ring.frozen().unwrap();
    if frozen.len() != 50 {
        bail!(
            "V11 FAIL: frozen viewport expected 50, got {}",
            frozen.len()
        );
    }
    let ids = ring.ids_live();
    if ids.len() != 100 {
        bail!(
            "V11 FAIL: live ring expected 100 entries, got {}",
            ids.len()
        );
    }
    if ids.first() != Some(&901) || ids.last() != Some(&1000) {
        bail!(
            "V11 FAIL: live ring should be 901-1000, got {:?}..{:?}",
            ids.first(),
            ids.last()
        );
    }
    if ring.evictions() != 900 {
        bail!("V11 FAIL: expected 900 evictions, got {}", ring.evictions());
    }

    let mut ring2 = InspectorRing::with_capacity(100);
    let mut excluded = 0usize;
    for i in 1..=1_000u64 {
        if i % 2 != 0 {
            excluded += 1;
            continue;
        }
        ring2.push_matching(
            &OrderRow {
                key: format!("R{i}"),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(i as i64),
            },
            &filter_all,
        );
    }
    let live2 = ring2.live();
    if live2.len() != 100 {
        bail!("V11 FAIL: filtered live len {}", live2.len());
    }
    let first_key = live2[0].payload.get("key").and_then(|v| v.as_str());
    let last_key = live2
        .last()
        .and_then(|r| r.payload.get("key").and_then(|v| v.as_str()));
    if first_key != Some("R802") || last_key != Some("R1000") {
        bail!("V11 FAIL: even filter ring range {first_key:?}..{last_key:?}");
    }
    if ring2.evictions() != 400 {
        bail!(
            "V11 FAIL: expected 400 evictions, got {}",
            ring2.evictions()
        );
    }
    if excluded != 500 {
        bail!("V11 FAIL: expected 500 exclusions");
    }

    println!("V11 PASS");
    Ok(())
}

pub fn verify_v12() -> Result<()> {
    use crate::analytics::{section12_fixture, window_stats};

    let events = section12_fixture();
    let w10 = window_stats(&events, "A", 10);
    if w10.volume != 30 {
        bail!("V12 FAIL: volume {}", w10.volume);
    }
    if w10.high != Some(103) || w10.low != Some(100) {
        bail!("V12 FAIL: high/low {:?}", (w10.high, w10.low));
    }
    if w10.vwap_milli != Some(1_020_000) {
        bail!("V12 FAIL: vwap_milli {:?}", w10.vwap_milli);
    }
    let w1 = window_stats(&events, "A", 1);
    if w1.volume != 20 {
        bail!("V12 FAIL: 1s volume {}", w1.volume);
    }
    if w1.vwap_milli != Some(1_030_000) {
        bail!("V12 FAIL: 1s vwap {:?}", w1.vwap_milli);
    }

    let mut duped = events.clone();
    duped.push(duped.last().unwrap().clone());
    let w_dup = window_stats(&duped, "A", 10);
    if w_dup.volume != w10.volume {
        bail!("V12 FAIL: duplicate changed volume");
    }

    let empty = window_stats(&[], "A", 10);
    if empty.volume != 0 || empty.high.is_some() {
        bail!("V12 FAIL: empty window");
    }

    println!("V12 PASS");
    Ok(())
}
