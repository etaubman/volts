//! One checksummed frame is one commit boundary. See docs/adr/0006-transaction-journal.md.
use crate::format::{FormatError, JournalEntry, JournalEntryRaw, JournalOutcome};
use serde_json::value::RawValue;
use std::collections::HashSet;

pub(crate) const TAG: &[u8] = b"VTX1";
const COMMIT: &[u8] = b"DONE";
const MAX_BYTES: usize = 8 * 1024 * 1024;

fn invalid() -> FormatError {
    FormatError::Other("invalid transaction frame".into())
}

pub(crate) fn encode(entries: &[JournalEntry]) -> Result<Vec<u8>, FormatError> {
    validate(entries.iter())?;
    let mut payload = TAG.to_vec();
    serde_json::to_writer(&mut payload, entries).map_err(|_| invalid())?;
    payload.extend_from_slice(COMMIT);
    if payload.len() > MAX_BYTES {
        return Err(invalid());
    }
    Ok(payload)
}

fn validate<'a>(entries: impl Iterator<Item = &'a JournalEntry>) -> Result<(), FormatError> {
    let mut keys = HashSet::new();
    let mut expected = None;
    let mut commit = None;
    for entry in entries {
        let key = entry
            .mutation
            .key()
            .filter(|s| !s.is_empty() && s.len() <= 256)
            .ok_or_else(invalid)?;
        if !keys.insert(key)
            || keys.len() > 64
            || entry.offset == 0
            || expected.is_some_and(|n| entry.offset != n)
            || commit.is_some_and(|t| t != entry.ingest_ns)
            || !matches!(entry.outcome, JournalOutcome::Applied { .. })
        {
            return Err(invalid());
        }
        expected = Some(entry.offset.checked_add(1).ok_or_else(invalid)?);
        commit = Some(entry.ingest_ns);
    }
    if keys.is_empty() {
        return Err(invalid());
    }
    Ok(())
}

/// Validate the entire array before passing any member to a visitor. The strings
/// borrow the frame so replay preserves the journaled document representation.
pub(crate) fn members(payload: &[u8]) -> Result<Vec<&[u8]>, FormatError> {
    if payload.len() > MAX_BYTES {
        return Err(invalid());
    }
    let body = payload
        .strip_prefix(TAG)
        .and_then(|s| s.strip_suffix(COMMIT))
        .ok_or_else(invalid)?;
    let parts: Vec<&RawValue> = serde_json::from_slice(body).map_err(|_| invalid())?;
    if !(1..=64).contains(&parts.len()) {
        return Err(invalid());
    }
    let mut entries = Vec::with_capacity(parts.len());
    for part in &parts {
        let raw: JournalEntryRaw = serde_json::from_str(part.get()).map_err(|_| invalid())?;
        entries.push(raw.split().0);
    }
    validate(entries.iter())?;
    Ok(parts.into_iter().map(|p| p.get().as_bytes()).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::journal::{
        replay_dir, scan_entries_after_cursor, sorted_segments, JournalWriter, WalTailer,
    };
    use crate::DurablePartition;
    use tempfile::TempDir;
    use volts_model::{OrderRow, OwnerStore, StateMutation};

    fn row(offset: u64) -> JournalEntry {
        JournalEntry {
            offset,
            ingest_ns: 50,
            event_ns: 0,
            producer_id: "txn:desk".into(),
            producer_seq: 1,
            request_digest: "example".into(),
            mutation: StateMutation::Replace(OrderRow {
                key: format!("k{offset}"),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(offset as i64),
            }),
            outcome: JournalOutcome::Applied { row: None },
            payload: Some(serde_json::json!({"qty":offset,"desk":"main"})),
            prev_version: Some(0),
            expire_at_ns: None,
        }
    }

    #[test]
    fn transaction_is_one_physical_commit_across_all_torn_tails() {
        let dir = TempDir::new().unwrap();
        let path = dir.path();
        let mut wal = JournalWriter::open_or_create(path, [8; 16], 0, 0).unwrap();
        wal.append_entry(&row(1)).unwrap();
        wal.append_transaction(&[row(2), row(3)]).unwrap();
        assert_eq!(wal.sync_stats().synced_through, 3);
        drop(wal);
        let segments = sorted_segments(path).unwrap();
        assert_eq!(segments.len(), 2);
        let active = &segments[1];
        let bytes = std::fs::read(active).unwrap();
        assert_eq!(
            u32::from_le_bytes(bytes[4..8].try_into().unwrap()),
            crate::format::TRANSACTION_VERSION
        );
        assert_eq!(
            u32::from_le_bytes(bytes[48..52].try_into().unwrap()) as usize + 56,
            bytes.len()
        );
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(active)
            .unwrap();
        for size in (48..bytes.len()).rev() {
            file.set_len(size as u64).unwrap();
            let mut store = OwnerStore::default();
            let stats = replay_dir(path, &mut store, 0).unwrap();
            assert_eq!(stats.entries, 1, "length={size}");
            assert_eq!(store.committed_offset(), 1);
            assert!(store.row("k2").is_none() && store.row("k3").is_none());
        }
        drop(file);
        std::fs::write(active, &bytes).unwrap();
        let mut store = OwnerStore::default();
        assert_eq!(replay_dir(path, &mut store, 0).unwrap().entries, 3);
        assert_eq!(store.version_of("k2"), Some(2));
        assert_eq!(store.version_of("k3"), Some(3));
        assert!(replay_dir(path, &mut OwnerStore::default(), 2).is_err());
        let mut damaged = bytes.clone();
        damaged[66] ^= 1;
        std::fs::write(active, damaged).unwrap();
        let mut store = OwnerStore::default();
        assert!(replay_dir(path, &mut store, 0).is_err());
        assert_eq!(store.committed_offset(), 1);
        assert!(JournalWriter::open_or_create(path, [8; 16], 0, 1).is_err());
        assert_eq!(std::fs::metadata(active).unwrap().len(), bytes.len() as u64);
        std::fs::write(active, &bytes[..bytes.len() - 1]).unwrap();
        let mut wal = JournalWriter::open_or_create(path, [8; 16], 0, 1).unwrap();
        wal.append_transaction(&[row(2), row(3)]).unwrap();
        wal.append_entry(&row(4)).unwrap();
        wal.sync().unwrap();
        drop(wal);
        let restored = DurablePartition::open(path, [8; 16]).unwrap();
        assert_eq!(restored.committed_offset(), 4);
        assert!(restored.store.row("k3").is_some());
    }

    #[test]
    fn transaction_scans_resume_at_logical_offsets_and_v1_replication_stops() {
        let dir = TempDir::new().unwrap();
        let path = dir.path();
        let mut journal = DurablePartition::open(path, [3; 16]).unwrap();
        journal.enter_journal_only();
        assert!(journal.append_transaction(&[row(1), row(1)]).is_err());
        assert!(journal.append_transaction(&[row(1), row(3)]).is_err());
        assert_eq!(journal.committed_offset(), 0);
        let tx = (1..=64).map(row).collect::<Vec<_>>();
        journal.append_transaction(&tx).unwrap();
        assert_eq!(journal.committed_offset(), 64);
        assert_eq!(journal.wal_sync_stats().synced_through, 64);
        drop(journal);
        let mut cursor = None;
        let mut seen = Vec::new();
        for after in 0..64 {
            let (end, next) = scan_entries_after_cursor(path, cursor, after, 64, |entry| {
                seen.push(entry);
                false
            })
            .unwrap();
            assert_eq!(end, after + 1);
            cursor = Some(next);
        }
        assert_eq!(seen, tx);
        let mut tail = WalTailer::new(path, 0);
        let mut out = String::new();
        assert!(tail
            .poll_repl_envelope("orders", 1, 128, 1 << 20, &mut out)
            .is_err());
        assert_eq!(tail.last_offset(), 0);
        let mut partial = WalTailer::new(path, 18);
        assert!(partial
            .poll_atomic_batch("orders", 1, 1, 1024, &mut out)
            .is_err());
        assert_eq!(partial.last_offset(), 18);
        let mut upgraded = WalTailer::new(path, 0);
        assert_eq!(
            upgraded
                .poll_atomic_batch("orders", 3, 1, 1024, &mut out)
                .unwrap(),
            64
        );
        let frame: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(frame["op"], "REPL_TXN");
        assert_eq!(frame["epoch"], 3);
        assert_eq!(frame["entries"], serde_json::json!(tx));
        assert_eq!(upgraded.last_offset(), 64);
        assert_eq!(
            upgraded
                .poll_atomic_batch("orders", 3, 1, 1024, &mut out)
                .unwrap(),
            0
        );
        let recovered = DurablePartition::open(path, [3; 16]).unwrap();
        assert_eq!(recovered.committed_offset(), 64);
    }
}
