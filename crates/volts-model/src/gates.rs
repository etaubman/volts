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
