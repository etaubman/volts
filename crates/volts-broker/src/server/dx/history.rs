//! Rebuild an exact image from a checkpoint and a contiguous WAL suffix.
//! Neither the topic owner nor the writer mutex is held across blocking I/O.
use super::*;
use crate::DurableLane;
use std::{collections::BTreeMap, sync::atomic::AtomicBool};
use volts_storage::{checkpoint, format::JournalOutcome, journal};

const GAP: Fault = "HISTORY_UNAVAILABLE";
type Image = BTreeMap<String, Row>;

struct Cancel(Arc<AtomicBool>);
impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.store(true, Relaxed);
    }
}

pub(super) async fn restore(
    lane: Arc<DurableLane>,
    target: u64,
    scan: &mut Scan<'_>,
) -> Result<Image, Fault> {
    let stop = Cancel(Arc::default());
    let flag = stop.0.clone();
    let (result, examined, bytes) = tokio::task::spawn_blocking(move || {
        let mut examined = 0;
        let mut bytes = 0;
        let result = load(&lane, target, &flag, &mut examined, &mut bytes);
        (result, examined, bytes)
    })
    .await
    .map_err(|_| GAP)?;
    scan.examined += examined;
    scan.bytes += bytes;
    result
}

fn load(
    lane: &DurableLane,
    target: u64,
    stop: &AtomicBool,
    examined: &mut u64,
    bytes: &mut usize,
) -> Result<Image, Fault> {
    let _guard = lane.checkpoint_io.try_lock().map_err(|_| GAP)?;
    if stop.load(Relaxed) || target > lane.written_through() {
        return Err(GAP);
    }
    let root = &lane.partition_dir;
    let mut state = Image::new();
    let mut applied = 0;
    if let Some((base, file)) = checkpoint::checkpoints_newest_first(root)
        .into_iter()
        .find(|(at, _)| *at <= target)
    {
        if file.metadata().map_err(|_| GAP)?.len() > MAX_BYTES as u64 {
            return Err(BUDGET);
        }
        let snapshot = checkpoint::load_checkpoint(&file).map_err(|_| GAP)?;
        if snapshot.cut_offset != base || snapshot.store.committed_offset() != base {
            return Err(GAP);
        }
        let extras = snapshot.extras.ok_or(GAP)?;
        for key in snapshot.store.primary.keys() {
            if stop.load(Relaxed) {
                return Err("CANCELED");
            }
            let text = extras.docs.get(key).ok_or(GAP)?;
            *examined += 1;
            *bytes += text.len() + key.len() + 192;
            if *examined > MAX_ROWS as u64 || *bytes > MAX_BYTES {
                return Err(BUDGET);
            }
            let version = snapshot.store.version_of(key).ok_or(GAP)?;
            if version > base {
                return Err(GAP);
            }
            let data = serde_json::from_str(text).map_err(|_| GAP)?;
            state.insert(
                key.clone(),
                Row {
                    key: key.clone(),
                    version,
                    data: Arc::new(data),
                },
            );
        }
        applied = base;
    }
    if applied == target {
        return Ok(state);
    }
    let mut failure = None;
    journal::scan_entries_after_text(root, applied, target, |entry, text, charge| {
        let mut install = || -> Result<(), Fault> {
            if stop.load(Relaxed) {
                return Err("CANCELED");
            }
            if !matches!(entry.outcome, JournalOutcome::Applied { .. }) {
                return Ok(());
            }
            if entry.offset != applied + 1 || entry.offset > target {
                return Err(GAP);
            }
            // Only the closing member carries the real producer receipt.
            if entry.offset == target
                && entry.producer_id == "txn"
                && entry.request_digest.starts_with("txn1:")
            {
                return Err("NOT_COMMIT_BOUNDARY");
            }
            let key = entry.mutation.key().ok_or(GAP)?.to_owned();
            *examined += 1;
            *bytes += charge + key.len() + 192;
            if *examined > MAX_ROWS as u64 || *bytes > MAX_BYTES {
                return Err(BUDGET);
            }
            let version = state.get(&key).map_or(0, |row| row.version);
            if Some(version) != entry.prev_version {
                return Err(GAP);
            }
            if entry.mutation.is_removal() {
                state.remove(&key);
            } else {
                let data = serde_json::from_str(text.ok_or(GAP)?).map_err(|_| GAP)?;
                state.insert(
                    key.clone(),
                    Row {
                        key,
                        version: entry.offset,
                        data: Arc::new(data),
                    },
                );
            }
            applied = entry.offset;
            Ok(())
        };
        failure = install().err();
        failure.is_none()
    })
    .map_err(|_| GAP)?;
    if let Some(fault) = failure {
        return Err(fault);
    }
    if applied != target {
        return Err(GAP);
    }
    Ok(state)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checkpoint_policy::{maybe_checkpoint_lane, CheckpointPolicy, CheckpointWhen};
    use crate::metrics::Counters;

    fn database(dir: &std::path::Path) -> Engine {
        let mut owner = Engine::new(
            "sample".into(),
            "orders".into(),
            "o".into(),
            Arc::new(Counters::default()),
            512,
            512,
            512,
        );
        owner.attach_durable(
            DurableLane::open_with_retention(dir, "sample", 1048576, 5, 512).unwrap(),
        );
        owner
    }
    fn commit(engine: &mut Engine, range: std::ops::Range<u64>) {
        for i in range {
            let key = format!("k{}", i % 32);
            let doc = json!({"orderId":key,"qty":i,"symbol":"S","tag":format!("number-{i}")});
            engine
                .publish(key, Some(doc), false, None, "commit")
                .unwrap();
        }
    }
    fn compact(lane: &Arc<DurableLane>) {
        lane.flush_wal().unwrap();
        assert!(
            maybe_checkpoint_lane(lane, &CheckpointPolicy::default(), CheckpointWhen::Always)
                .unwrap()
        );
    }

    #[tokio::test]
    async fn checkpoint_suffix_recovery_matches_memory_and_inflight_compaction_is_explicit() {
        let temp = tempfile::tempdir().unwrap();
        let metrics = QueryCounters::default();
        let mut scan = Scan {
            metrics: &metrics,
            examined: 0,
            bytes: 0,
        };
        let hash = |rows: Vec<Row>| {
            let values = rows
                .into_iter()
                .map(|r| (r.key, r.version, r.data.as_ref().clone()))
                .collect::<Vec<_>>();
            volts_schema::digest_strings(&[&json!(values).to_string()])
        };
        let query = json!({"op":"QUERY_AS_OF","rid":"old","topic":"orders","plan":{}});
        let plan = Bound::new(&query).unwrap();
        let expected = {
            let mut owner = database(temp.path());
            commit(&mut owner, 0..192);
            let lane = owner.durable_lane().unwrap().clone();
            compact(&lane);
            commit(&mut owner, 192..220);
            lane.flush_wal().unwrap();
            let cut = position(&owner, "orders");
            let shared = Arc::new(tokio::sync::RwLock::new(owner));
            hash(
                reconstruct(&shared, &cut, 220, &plan, &mut scan)
                    .await
                    .unwrap(),
            )
        };
        let restored = database(temp.path());
        let lane = restored.durable_lane().unwrap().clone();
        assert!(restored.volatile_log.get(1).is_none());
        let cut = position(&restored, "orders");
        let shared = Arc::new(tokio::sync::RwLock::new(restored));
        {
            let _cleanup = lane.checkpoint_io.lock().unwrap();
            assert!(matches!(
                load(&lane, 220, &AtomicBool::new(false), &mut 0, &mut 0),
                Err(GAP)
            ));
        }
        let answer = reconstruct(&shared, &cut, 220, &plan, &mut scan)
            .await
            .unwrap();
        assert_eq!(hash(answer), expected);
        let older = reconstruct(&shared, &cut, 193, &plan, &mut scan)
            .await
            .unwrap();
        assert_eq!(older.len(), 32);
        let old = older.iter().find(|r| r.key == "k0").unwrap();
        assert_eq!(old.data["qty"], 192);
        assert!(matches!(
            reconstruct(&shared, &cut, 2, &plan, &mut scan).await,
            Err(GAP)
        ));
        commit(&mut *shared.write().await, 220..360);
        let cleanup = tokio::task::spawn_blocking(move || compact(&lane));
        let retry = reconstruct(&shared, &cut, 220, &plan, &mut scan).await;
        cleanup.await.unwrap();
        match retry {
            Ok(image) => assert_eq!(hash(image), expected),
            Err(reason) => assert_eq!(reason, GAP),
        }
    }
}
