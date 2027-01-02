//! Rehearse an offline partition restore without opening the archive for writing.
use anyhow::{ensure, Result};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, ffi::OsString, fs, path::Path, process::Command, time::Instant};
use tempfile::{tempdir, TempDir};
use volts_model::{OrderRow, StateMutation};
use volts_storage::{
    journal::scan_entries_after, partition::generation_from_str, DurablePartition,
};

type Inventory = BTreeMap<OsString, (u64, [u8; 32])>;

fn inventory(dir: &Path) -> Result<Inventory> {
    let mut files = Inventory::new();
    for e in fs::read_dir(dir)? {
        let e = e?;
        ensure!(e.file_type()?.is_file(), "unexpected non-file");
        let mut hash = Sha256::new();
        let len = std::io::copy(&mut fs::File::open(e.path())?, &mut hash)?;
        files.insert(e.file_name(), (len, hash.finalize().into()));
    }
    ensure!(!files.is_empty(), "empty partition");
    Ok(files)
}

fn verified_copy(from: &Path, expected: &Inventory) -> Result<TempDir> {
    ensure!(inventory(from)? == *expected, "source inventory mismatch");
    let clone = tempdir()?;
    for name in expected.keys() {
        fs::copy(from.join(name), clone.path().join(name))?;
    }
    ensure!(inventory(clone.path())? == *expected, "clone mismatch");
    Ok(clone)
}

#[test]
fn restore_recorded_cut_before_bad_import() -> Result<()> {
    let source = tempdir()?;
    let generation = "offline-drill";
    let id = generation_from_str(generation);
    let mut writer = DurablePartition::open(source.path(), id)?;
    writer.set_wal_segment_bytes(512);
    for n in 1..=12 {
        let row = OrderRow {
            key: format!("row-{n}"),
            filled: Some(n as i64),
            ..Default::default()
        };
        assert_eq!(
            writer
                .durable_write(StateMutation::Replace(row), "p", 1, n, n, n)?
                .offset,
            n
        );
        if n == 8 {
            writer.flush_wal()?;
            assert_eq!(writer.checkpoint(2)?, 8);
        }
    }
    writer.flush_wal()?;
    let cut = writer.wal_sync_stats().synced_through;
    assert_eq!(cut, 12);
    let digest = writer.state_digest();
    drop(writer);
    let ledger = inventory(source.path())?;
    assert!(
        ledger
            .keys()
            .filter(|name| Path::new(name).extension().is_some_and(|s| s == "log"))
            .count()
            > 1
    );
    let archive = verified_copy(source.path(), &ledger)?;
    let mut writer = DurablePartition::open(source.path(), id)?;
    writer.durable_write(
        StateMutation::Delete {
            key: "row-1".into(),
        },
        "import",
        1,
        1,
        13,
        13,
    )?;
    writer.flush_wal()?;
    let head = writer.wal_sync_stats().synced_through;
    assert_eq!(head, 13);
    assert_ne!(writer.state_digest(), digest);
    drop(writer);
    let after_import = inventory(source.path())?;

    // Never let a repair-capable open normalize damage before verification.
    let damaged = verified_copy(archive.path(), &ledger)?;
    let log = ledger
        .keys()
        .find(|n| Path::new(n).extension().is_some_and(|s| s == "log"))
        .unwrap();
    let path = damaged.path().join(log);
    fs::write(&path, b"partial")?;
    assert!(verified_copy(damaged.path(), &ledger).is_err());
    fs::remove_file(path)?;
    assert!(verified_copy(damaged.path(), &ledger).is_err());

    let start = Instant::now();
    let restored = verified_copy(archive.path(), &ledger)?;
    let result = Command::new(env!("CARGO_BIN_EXE_volts-durable-cli"))
        .arg("digest")
        .arg(restored.path())
        .arg(generation)
        .output()?;
    ensure!(result.status.success(), "{result:?}");
    let report: serde_json::Value = serde_json::from_slice(&result.stdout)?;
    assert_eq!(report["offset"], cut);
    assert_eq!(report["digest"], digest);
    let recovered = DurablePartition::open(restored.path(), id)?;
    assert_eq!(recovered.recovery_status, "restored_checkpoint_8");
    let mut offsets = Vec::new();
    scan_entries_after(restored.path(), 8, cut, |e| {
        offsets.push((e.offset, e.producer_seq));
        true
    })?;
    assert_eq!(offsets, [(9, 9), (10, 10), (11, 11), (12, 12)]);
    let elapsed = start.elapsed();
    assert_eq!(inventory(archive.path())?, ledger);
    assert_eq!(inventory(source.path())?, after_import);
    println!("cut={cut} head={head} excluded={} archive_bytes={} restore_and_verify={elapsed:?} digest={digest}",
        head-cut,ledger.values().map(|v|v.0).sum::<u64>());
    Ok(())
}
