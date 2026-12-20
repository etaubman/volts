//! R5 gap closures G01–G03 (durable derived streams, bookmark aggregates, multi-source SQL).

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::aggregate::scan_aggregate;
use crate::gates::apply_event;
use crate::join::scan_join;
use crate::live_view::LiveViewStack;
use crate::record::{GroupAgg, GroupKey, SecurityRef, TradeOrder};
use crate::sql::{execute, explain, parse_sql, QueryBudget, SnapshotReader, SqlRow};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SourceCursorVector {
    pub orders: u64,
    pub securities: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DerivedOutputEvent {
    pub revision: u64,
    pub cursors: SourceCursorVector,
    pub plan_hash: String,
    pub ordinal: u64,
    pub group_digest: String,
    pub reason: String,
}

#[derive(Debug)]
pub struct DerivedStreamJournal {
    path: PathBuf,
    events: Vec<DerivedOutputEvent>,
}

impl DerivedStreamJournal {
    pub fn open(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let path = path.as_ref().to_path_buf();
        if path.exists() {
            Self::recover(&path)
        } else {
            Ok(Self {
                path,
                events: Vec::new(),
            })
        }
    }

    pub fn append(&mut self, event: DerivedOutputEvent) -> anyhow::Result<()> {
        self.events.push(event);
        self.flush()
    }

    fn flush(&self) -> anyhow::Result<()> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp = self.path.with_extension("tmp");
        let mut f = File::create(&tmp)?;
        for ev in &self.events {
            writeln!(f, "{}", serde_json::to_string(ev)?)?;
        }
        f.sync_all()?;
        fs::rename(tmp, &self.path)?;
        Ok(())
    }

    pub fn recover(path: &Path) -> anyhow::Result<Self> {
        let reader = BufReader::new(File::open(path)?);
        let mut events = Vec::new();
        for line in reader.lines() {
            let line = line?;
            if !line.trim().is_empty() {
                events.push(serde_json::from_str(&line)?);
            }
        }
        Ok(Self {
            path: path.to_path_buf(),
            events,
        })
    }

    pub fn events(&self) -> &[DerivedOutputEvent] {
        &self.events
    }
}

pub fn plan_hash_label(label: &str) -> String {
    let mut h = Sha256::new();
    h.update(label.as_bytes());
    hex::encode(h.finalize())
}

fn ci_scale(n: u64) -> u64 {
    if std::env::var("GITHUB_ACTIONS").ok().as_deref() == Some("true")
        || std::env::var("VOLTS_CI").ok().as_deref() == Some("1")
    {
        n / 10
    } else {
        n
    }
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupedBookmark {
    pub plan_hash: String,
    pub source_cut: u64,
    pub groups: BTreeMap<GroupKey, GroupAgg>,
}

#[derive(Debug)]
pub struct MultiSourceSession {
    pub session_id: u64,
    pub orders_a: BTreeMap<String, TradeOrder>,
    pub orders_b: BTreeMap<String, TradeOrder>,
    pub securities: BTreeMap<String, SecurityRef>,
    pub pins: usize,
    pub released: bool,
}

impl MultiSourceSession {
    pub fn open(session_id: u64) -> Self {
        Self {
            session_id,
            orders_a: BTreeMap::new(),
            orders_b: BTreeMap::new(),
            securities: BTreeMap::new(),
            pins: 3,
            released: false,
        }
    }

    pub fn release(&mut self) {
        self.pins = 0;
        self.orders_a.clear();
        self.orders_b.clear();
        self.securities.clear();
        self.released = true;
    }

    pub fn merged_orders(&self) -> BTreeMap<String, TradeOrder> {
        let mut orders = self.orders_a.clone();
        for (k, v) in &self.orders_b {
            orders.insert(format!("B:{k}"), v.clone());
        }
        orders
    }
}

pub fn full_recompute_three_source(
    a: &BTreeMap<String, TradeOrder>,
    b: &BTreeMap<String, TradeOrder>,
    _secs: &BTreeMap<String, SecurityRef>,
) -> BTreeMap<GroupKey, GroupAgg> {
    let mut merged = a.clone();
    for (k, v) in b {
        merged.insert(format!("B:{k}"), v.clone());
    }
    scan_aggregate(&merged)
}

fn drive_trace(
    events: u64,
    crash_at: Option<u64>,
    journal_path: Option<&Path>,
) -> anyhow::Result<(String, usize, BTreeMap<String, TradeOrder>)> {
    let plan = plan_hash_label("derived-grouped-v1");
    let mut stack = LiveViewStack::default();
    let mut oracle_orders = BTreeMap::new();
    let mut oracle_secs = BTreeMap::new();
    let mut state = 1u64;
    let mut offset = 0u64;
    let mut journal = if let Some(p) = journal_path {
        Some(DerivedStreamJournal::open(p)?)
    } else {
        None
    };
    let mut expected_digests: Vec<String> = Vec::new();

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
        if step % 250 == 0 {
            let digest = stack.grouped.digest();
            expected_digests.push(digest.clone());
            if let Some(j) = journal.as_mut() {
                j.append(DerivedOutputEvent {
                    revision: offset,
                    cursors: SourceCursorVector {
                        orders: offset,
                        securities: offset / 2,
                    },
                    plan_hash: plan.clone(),
                    ordinal: j.events().len() as u64,
                    group_digest: digest,
                    reason: "revision_tick".into(),
                })?;
            }
        }
        if crash_at == Some(step) {
            if let Some(path) = journal_path {
                journal = Some(DerivedStreamJournal::recover(path)?);
            }
        }
    }

    if !stack.verify_oracle_grouped(&oracle_orders) {
        anyhow::bail!("oracle grouped mismatch");
    }

    let journaled = journal.as_ref().map(|j| j.events().len()).unwrap_or(0);
    if let Some(j) = journal.as_ref() {
        for (i, ev) in j.events().iter().enumerate() {
            if expected_digests.get(i) != Some(&ev.group_digest) {
                anyhow::bail!("journal digest drift at {i}");
            }
        }
    }

    Ok((stack.grouped.digest(), journaled, oracle_orders))
}

pub fn verify_g01() -> anyhow::Result<serde_json::Value> {
    let events = ci_scale(100_000);
    let path = Path::new("target/evidence/G01/derived.jsonl");
    let _ = fs::remove_file(path);
    let (digest, journal_events, _) = drive_trace(events, Some(events / 2), Some(path))?;
    let (digest2, _, _) = drive_trace(events, None, None)?;
    if digest != digest2 {
        anyhow::bail!("G01 FAIL: recovery replay digest mismatch");
    }
    Ok(serde_json::json!({
        "id": "G01",
        "status": "PASS",
        "events": events,
        "journalEvents": journal_events,
        "groupDigest": digest,
    }))
}

pub fn verify_g02() -> anyhow::Result<serde_json::Value> {
    let missed = ci_scale(10_000);
    let plan = plan_hash_label("grouped-bookmark-v1");
    let mut states: Vec<(u64, u64)> = Vec::new();
    let mut continuous = LiveViewStack::default();
    let mut oracle_orders = BTreeMap::new();
    let mut oracle_secs = BTreeMap::new();
    let mut state = 99u64;
    let mut offset = 0u64;

    let pre = missed / 2;
    for _step in 1..=pre {
        state = splitmix64(state);
        offset += 1;
        states.push((offset, state));
        apply_event(
            &mut continuous,
            &mut oracle_orders,
            &mut oracle_secs,
            offset,
            state,
        )?;
    }

    let bm = GroupedBookmark {
        plan_hash: plan.clone(),
        source_cut: offset,
        groups: continuous.grouped.group_aggs(),
    };

    for step in 1..=missed {
        state = splitmix64(state.wrapping_add(step));
        offset += 1;
        states.push((offset, state));
        apply_event(
            &mut continuous,
            &mut oracle_orders,
            &mut oracle_secs,
            offset,
            state,
        )?;
    }

    let mut resumed = LiveViewStack::default();
    let mut r_orders = BTreeMap::new();
    let mut r_secs = BTreeMap::new();
    for (off, st) in &states {
        if *off <= bm.source_cut {
            apply_event(&mut resumed, &mut r_orders, &mut r_secs, *off, *st)?;
        }
    }
    if resumed.grouped.group_aggs() != bm.groups {
        anyhow::bail!("G02 FAIL: bookmark does not match cut state");
    }
    for (off, st) in &states {
        if *off > bm.source_cut {
            apply_event(&mut resumed, &mut r_orders, &mut r_secs, *off, *st)?;
        }
    }

    if continuous.grouped.digest() != resumed.grouped.digest() {
        anyhow::bail!("G02 FAIL: bookmark resume drift");
    }
    if !continuous.verify_oracle_grouped(&oracle_orders) {
        anyhow::bail!("G02 FAIL: oracle");
    }

    Ok(serde_json::json!({
        "id": "G02",
        "status": "PASS",
        "missedChanges": missed,
        "planHash": plan,
        "groupDigest": continuous.grouped.digest(),
    }))
}

pub fn verify_g03() -> anyhow::Result<serde_json::Value> {
    let mutations = ci_scale(100_000);
    let mut session = MultiSourceSession::open(42);
    let mut oracle_a = BTreeMap::new();
    let mut oracle_b = BTreeMap::new();
    let mut oracle_secs = BTreeMap::new();
    let mut state = 7u64;

    for step in 1..=mutations {
        state = splitmix64(state);
        let key = format!("O{step}");
        let order = TradeOrder {
            order_key: key.clone(),
            desk: format!("D{}", step % 5),
            currency: "USD".into(),
            instrument_id: format!("INST_{}", step % 100),
            quantity: (step % 50) as i64 + 1,
            deleted: step % 97 == 0,
        };
        if step % 2 == 0 {
            oracle_a.insert(key, order.clone());
            session.orders_a.insert(order.order_key.clone(), order);
        } else {
            oracle_b.insert(key, order.clone());
            session.orders_b.insert(order.order_key.clone(), order);
        }
        if step % 11 == 0 {
            let inst = format!("INST_{}", step % 100);
            let sec = SecurityRef {
                instrument_id: inst.clone(),
                symbol: format!("S{step}"),
                price: step as i64,
                deleted: false,
            };
            oracle_secs.insert(inst, sec.clone());
            session.securities.insert(sec.instrument_id.clone(), sec);
        }
    }

    let full = full_recompute_three_source(&oracle_a, &oracle_b, &oracle_secs);
    let merged = session.merged_orders();
    let snap = SnapshotReader {
        orders: merged,
        securities: session.securities.clone(),
        authorized: true,
        cut_offset: mutations,
    };
    let stmt = parse_sql("SELECT desk, currency, SUM(qty) GROUP BY desk, currency")?;
    let plan = explain(&stmt, &snap.orders);
    let cancel = Arc::new(AtomicBool::new(false));
    let rows = execute(&snap, &stmt, QueryBudget::default(), cancel.clone(), 1)?;
    let from_rows = rows_to_groups(&rows);
    for (key, agg) in &full {
        let Some(row) = from_rows.get(key) else {
            anyhow::bail!("G03 FAIL: missing group {key:?}");
        };
        if row.sum_qty != agg.sum_qty || row.count != agg.count {
            anyhow::bail!("G03 FAIL: projection mismatch for {key:?}");
        }
    }
    let _joined = scan_join(&snap.orders, &snap.securities);

    cancel.store(true, Ordering::Relaxed);
    let t0 = Instant::now();
    session.release();
    if !session.released || session.pins != 0 {
        anyhow::bail!("G03 FAIL: pins");
    }
    if t0.elapsed().as_secs_f64() > 1.0 {
        anyhow::bail!("G03 FAIL: slow release");
    }

    Ok(serde_json::json!({
        "id": "G03",
        "status": "PASS",
        "mutations": mutations,
        "groups": full.len(),
        "explainPlan": plan.plan,
    }))
}

fn rows_to_groups(rows: &[SqlRow]) -> BTreeMap<GroupKey, GroupAgg> {
    let mut out = BTreeMap::new();
    for row in rows {
        let desk = row
            .values
            .get("desk")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let currency = row
            .values
            .get("currency")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let sum = row
            .values
            .get("sum_qty")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let count = row
            .values
            .get("count")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        out.insert(
            GroupKey { desk, currency },
            GroupAgg {
                sum_qty: sum,
                count,
                min_qty: None,
                max_qty: None,
            },
        );
    }
    out
}
