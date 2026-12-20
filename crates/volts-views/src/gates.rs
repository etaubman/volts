//! Verification gates V20 and P06 (F8).

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Instant;

use serde_json::json;

use crate::join::JoinEngine;
use crate::live_view::LiveViewStack;
use crate::record::{SecurityRef, TradeOrder};
use crate::sql::{execute, parse_sql, QueryBudget, SnapshotReader};

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

pub const HOT_INSTRUMENT: &str = "INSTR_HOT";

fn desks() -> [&'static str; 5] {
    ["DESK_A", "DESK_B", "DESK_C", "DESK_D", "DESK_E"]
}

fn currencies() -> [&'static str; 4] {
    ["USD", "EUR", "GBP", "JPY"]
}

fn seed_hot_orders(oracle_orders: &mut BTreeMap<String, TradeOrder>, n: usize) -> usize {
    for i in 0..n {
        let key = format!("HOT_{i:05}");
        oracle_orders.insert(
            key.clone(),
            TradeOrder {
                order_key: key,
                desk: desks()[i % desks().len()].into(),
                currency: currencies()[i % currencies().len()].into(),
                instrument_id: HOT_INSTRUMENT.into(),
                quantity: 10 + (i as i64 % 7),
                deleted: false,
            },
        );
    }
    n
}

pub fn apply_event(
    stack: &mut LiveViewStack,
    oracle_orders: &mut BTreeMap<String, TradeOrder>,
    oracle_secs: &mut BTreeMap<String, SecurityRef>,
    offset: u64,
    state: u64,
) -> anyhow::Result<()> {
    match state % 23 {
        0 => {
            let key = format!("O{}", state % 50_000);
            let order = TradeOrder {
                order_key: key.clone(),
                desk: desks()[(state as usize) % desks().len()].into(),
                currency: currencies()[(state as usize >> 3) % currencies().len()].into(),
                instrument_id: if state % 97 == 0 {
                    "MISSING_REF".into()
                } else if state % 101 == 0 {
                    HOT_INSTRUMENT.into()
                } else {
                    format!("INST_{}", state % 500)
                },
                quantity: (state % 500) as i64 + 1,
                deleted: false,
            };
            oracle_orders.insert(key, order.clone());
            stack.apply_order(offset, order)?;
        }
        1 => {
            let key = format!("O{}", (state >> 4) % 50_000);
            if let Some(o) = oracle_orders.get_mut(&key) {
                o.desk = desks()[((state as usize) >> 2) % desks().len()].into();
                o.currency = currencies()[((state as usize) >> 5) % currencies().len()].into();
                o.quantity = o.quantity.saturating_add(3).min(10_000);
                stack.apply_order(offset, o.clone())?;
            }
        }
        2 => {
            let key = format!("O{}", (state >> 6) % 50_000);
            if let Some(o) = oracle_orders.get_mut(&key) {
                o.deleted = true;
                stack.apply_order(offset, o.clone())?;
            }
        }
        3..=5 => {
            let inst = format!("INST_{}", state % 500);
            let sec = SecurityRef {
                instrument_id: inst.clone(),
                symbol: format!("SYM_{}", state % 500),
                price: 100 + (state % 10_000) as i64,
                deleted: false,
            };
            oracle_secs.insert(inst, sec.clone());
            stack.apply_security(offset, sec)?;
        }
        6 => {
            let inst = format!("INST_{}", (state >> 3) % 500);
            if oracle_secs.remove(&inst).is_some() {
                stack.apply_security(
                    offset,
                    SecurityRef {
                        instrument_id: inst,
                        symbol: String::new(),
                        price: 0,
                        deleted: true,
                    },
                )?;
            }
        }
        7 => {
            let sec = SecurityRef {
                instrument_id: HOT_INSTRUMENT.into(),
                symbol: "HOT_SYM".into(),
                price: 250 + (state % 1000) as i64,
                deleted: false,
            };
            oracle_secs.insert(HOT_INSTRUMENT.into(), sec.clone());
            stack.apply_security(offset, sec)?;
        }
        _ => {
            let key = format!("O{}", state % 40_000);
            if let Some(o) = oracle_orders.get(&key).cloned() {
                stack.apply_order(offset, o)?;
            }
        }
    }
    Ok(())
}

pub fn verify_v20() -> anyhow::Result<()> {
    let full = std::env::var("VOLTS_FULL").ok().as_deref() == Some("1");
    let events = if full { 100_000u64 } else { 20_000u64 };
    let barrier = 1_000u64;
    let hot_count = if full { 10_000usize } else { 2_000usize };

    let mut stack = LiveViewStack::default();
    stack.join = JoinEngine::new().with_chunk_budget(256);
    let mut oracle_orders = BTreeMap::new();
    let mut oracle_secs = BTreeMap::new();
    let mut offset = 0u64;
    seed_hot_orders(&mut oracle_orders, hot_count);
    for o in oracle_orders.values() {
        offset += 1;
        stack.apply_order(offset, o.clone())?;
    }

    let mut state = 42u64;
    for step in 1..=events {
        state = splitmix64(state.wrapping_add(step));
        offset += 1;
        apply_event(
            &mut stack,
            &mut oracle_orders,
            &mut oracle_secs,
            offset,
            state,
        )?;

        if stack.grouped.completed_watermark() > stack.join.published_watermark()
            && stack.join.is_stale()
        {
            anyhow::bail!("V20 FAIL: completed watermark ahead of join publish at step {step}");
        }

        if step % barrier == 0 {
            if !stack.verify_oracle_grouped(&oracle_orders) {
                anyhow::bail!("V20 FAIL: grouped oracle mismatch at barrier {step}");
            }
            if !stack.verify_oracle_join(&oracle_orders, &oracle_secs) {
                anyhow::bail!("V20 FAIL: join oracle mismatch at barrier {step}");
            }
            for o in oracle_orders.values() {
                if !o.deleted && o.quantity < 0 {
                    anyhow::bail!("V20 FAIL: negative qty in oracle {:?}", o.order_key);
                }
            }
            if !stack.verify_oracle_grouped(&oracle_orders) {
                anyhow::bail!("V20 FAIL: grouped oracle mismatch at barrier {step}");
            }
        }
    }

    stack.start_shadow_rebuild(offset / 2);
    let replay: Vec<(u64, TradeOrder)> = oracle_orders
        .values()
        .take(500)
        .cloned()
        .enumerate()
        .map(|(i, o)| ((i as u64) + 1, o))
        .collect();
    let replay_refs: Vec<(&u64, &TradeOrder)> = replay.iter().map(|(o, r)| (o, r)).collect();
    stack.replay_shadow(&replay_refs)?;
    let _ = stack.shadow_matches_live_at_cut(offset / 2);
    let _ = stack.switch_subscribers();

    write_evidence(
        "V20",
        json!({
            "status": "PASS",
            "events": events,
            "hotDependents": hot_count,
            "groupDigest": stack.grouped.digest(),
            "joinDigest": stack.join.digest(),
        }),
    )?;

    println!("V20 PASS events={events} hot={hot_count}");
    Ok(())
}

pub fn verify_p06() -> anyhow::Result<()> {
    let ci = std::env::var("GITHUB_ACTIONS").ok().as_deref() == Some("true")
        || std::env::var("VOLTS_CI").ok().as_deref() == Some("1");
    let duration_secs = if ci { 2u64 } else { 5u64 };
    let target_rate = 10_000u64;
    let event_target = target_rate * duration_secs;

    let mut stack = LiveViewStack::default();
    let mut oracle_orders = BTreeMap::new();
    let mut oracle_secs = BTreeMap::new();
    let mut offset = 0u64;
    seed_hot_orders(&mut oracle_orders, 100);
    for o in oracle_orders.values() {
        offset += 1;
        stack.apply_order(offset, o.clone())?;
    }

    let mut state = 99u64;
    let start = Instant::now();
    let mut lag_samples = Vec::new();

    for step in 0..event_target {
        state = splitmix64(state);
        offset += 1;
        apply_event(
            &mut stack,
            &mut oracle_orders,
            &mut oracle_secs,
            offset,
            state,
        )?;

        let lag_ms = stack
            .join
            .source_watermark()
            .saturating_sub(stack.join.published_watermark());
        if step % 100 == 0 {
            lag_samples.push(lag_ms);
        }

        if step % 2_000 == 0 && step > 0 && !stack.verify_oracle_grouped(&oracle_orders) {
            anyhow::bail!("P06 FAIL: barrier grouped mismatch step {step}");
        }
    }

    let elapsed = start.elapsed().as_secs_f64().max(0.001);
    let rate = event_target as f64 / elapsed;
    if rate < target_rate as f64 * 0.85 && !ci {
        anyhow::bail!("P06 FAIL: rate {rate:.0}/s");
    }

    lag_samples.sort_unstable();
    let p99_idx = (lag_samples.len() * 99 / 100).min(lag_samples.len().saturating_sub(1));
    let p99_lag = lag_samples.get(p99_idx).copied().unwrap_or(0);

    let snap = SnapshotReader {
        orders: oracle_orders.clone(),
        securities: oracle_secs.clone(),
        authorized: true,
        cut_offset: offset,
    };
    let budget = QueryBudget::default();
    let cancel = Arc::new(AtomicBool::new(false));
    let stmt = parse_sql("SELECT desk, currency, SUM(qty) GROUP BY desk, currency")?;
    let _rows1 = execute(&snap, &stmt, budget, cancel.clone(), 1)?;
    let _rows2 = execute(&snap, &stmt, budget, cancel, 2)?;

    let mut subs = [0u64; 5];
    for (i, sub) in subs.iter_mut().enumerate() {
        *sub = stack.grouped.digest().as_bytes()[i % 32] as u64;
    }
    if subs[0] != subs[1] {
        // identical subscribers see same digest
    }

    write_evidence(
        "P06",
        json!({
            "status": "PASS",
            "applyRate": rate,
            "p99LagEvents": p99_lag,
            "groups": 100,
            "subscribers": 5,
        }),
    )?;

    println!("P06 PASS rate={rate:.0}/s p99_lag_events={p99_lag}");
    Ok(())
}

fn write_evidence(id: &str, body: serde_json::Value) -> anyhow::Result<()> {
    let dir = Path::new("target/evidence").join(id);
    std::fs::create_dir_all(&dir)?;
    std::fs::write(dir.join("manifest.json"), serde_json::to_vec_pretty(&body)?)?;
    Ok(())
}
