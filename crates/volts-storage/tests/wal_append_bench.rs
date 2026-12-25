//! Paired micro-benchmarks for journal append and background sync handoff (issue #13).
//! Run: `cargo test -p volts-storage --test wal_append_bench -- --nocapture --ignored`

use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tempfile::TempDir;
use volts_model::{OrderRow, StateMutation};
use volts_storage::format::{EncodedJson, EntryExtras};
use volts_storage::partition::{generation_from_str, DurablePartition};

fn journal_only_row(i: u64) -> StateMutation {
    StateMutation::Replace(OrderRow {
        key: format!("k{}", i % 32),
        region: "EMEA".into(),
        status: "WORKING".into(),
        filled: Some(i as i64),
    })
}

fn open_journal_only() -> (TempDir, DurablePartition) {
    let dir = TempDir::new().expect("tmp");
    let mut part =
        DurablePartition::open(dir.path(), generation_from_str("wal-bench")).expect("open");
    part.enter_journal_only();
    part.set_deferred_writes(true).expect("defer");
    part.configure_group_commit(1 << 20);
    part.set_background_wal_sync(true);
    (dir, part)
}

fn bench_append_iters(batch: usize, rounds: usize) -> f64 {
    let (_dir, mut part) = open_journal_only();
    let doc = Arc::<str>::from(r#"{"n":1}"#);
    let start = Instant::now();
    let mut count = 0usize;
    for round in 0..rounds {
        for j in 0..batch {
            let i = round * batch + j;
            let extras = EntryExtras {
                encoded: Some(EncodedJson::already_checked(doc.clone())),
                prev_version: Some(i as u64),
                ..EntryExtras::default()
            };
            let offset = part.committed_offset() + 1;
            part.append_applied_journal(
                offset,
                &journal_only_row(i as u64),
                &extras,
                "broker",
                1,
                i as u64 + 1,
                i as u64,
                i as u64,
                None,
            )
            .expect("append");
            black_box(offset);
            count += 1;
        }
        part.write_buffered().expect("write");
    }
    count as f64 / start.elapsed().as_secs_f64()
}

#[test]
#[ignore]
fn wal_write_32_report() {
    for batch in [1usize, 8, 64] {
        let ops = bench_append_iters(batch, 256);
        println!("wal_write_32 batch={batch} appends_per_s={ops:.0}");
    }
}

#[test]
#[ignore]
fn wal_sync_claim_report() {
    let (_dir, mut part) = open_journal_only();
    let doc = Arc::<str>::from(r#"{"n":1}"#);
    for i in 0..32u64 {
        let extras = EntryExtras {
            encoded: Some(EncodedJson::already_checked(doc.clone())),
            ..EntryExtras::default()
        };
        part.append_applied_journal(
            i + 1,
            &journal_only_row(i),
            &extras,
            "broker",
            1,
            i + 1,
            i,
            i,
            None,
        )
        .unwrap();
    }
    part.write_buffered().unwrap();
    let start = Instant::now();
    let mut claims = 0u32;
    for _ in 0..128 {
        if part.take_idle_wal_sync(Duration::ZERO).unwrap().is_some() {
            claims += 1;
            part.complete_wal_sync(part.wal_sync_stats().submitted_through, Ok(()));
        }
    }
    println!(
        "wal_sync_32 claims={claims} claim_ops_per_s={:.0}",
        claims as f64 / start.elapsed().as_secs_f64()
    );
}
