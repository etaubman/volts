//! Randomized parity between reference and slotted owner stores (T05).

#[cfg(test)]
mod tests {
    use crate::filter::Filter;
    use crate::patch::PatchOp;
    use crate::primary_table::PrimaryTable;
    use crate::query::IndexedStore;
    use crate::record::{OrderRow, StateMutation};
    use crate::store::{OwnerStore, PreparedMutation};

    const SEED: u64 = 1705;
    const OPS: u64 = 25_000;
    const KEYS: u64 = 512;

    fn splitmix64(mut x: u64) -> u64 {
        x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = x;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn row(key: &str, seed: u64) -> OrderRow {
        OrderRow {
            key: key.to_string(),
            region: ["EMEA", "AMER", "APAC"][(seed % 3) as usize].into(),
            status: ["WORKING", "FILLED", "CANCELLED"][((seed >> 3) % 3) as usize].into(),
            filled: Some(((seed >> 8) % 1000) as i64),
        }
    }

    fn reference_store() -> OwnerStore {
        let mut s = OwnerStore::default();
        s.primary = PrimaryTable::with_reference_backing();
        s
    }

    fn slotted_store() -> OwnerStore {
        OwnerStore::default()
    }

    fn assert_stores_eq(fast: &OwnerStore, reference: &OwnerStore, at: u64) {
        assert_eq!(
            fast.state_digest(),
            reference.state_digest(),
            "digest at {at}"
        );
        assert_eq!(fast.primary, reference.primary, "primary at {at}");
        assert_eq!(fast.versions, reference.versions, "versions at {at}");
        assert_eq!(
            fast.pending_expire, reference.pending_expire,
            "pending_expire at {at}"
        );
        assert_eq!(
            fast.committed_offset(),
            reference.committed_offset(),
            "offset at {at}"
        );
    }

    #[test]
    fn slotted_owner_matches_reference_trace_seed_1705() {
        let mut fast = slotted_store().without_history();
        let mut reference = reference_store().without_history();
        assert!(fast.primary.is_slotted());
        assert!(!reference.primary.is_slotted());

        let mut seed = SEED;
        let mut offset = 0u64;
        for step in 1..=OPS {
            seed = splitmix64(seed);
            let key = format!("K{}", seed % KEYS);
            let prepared = match seed % 31 {
                0 => PreparedMutation::Delete { key: key.clone() },
                1 => {
                    let scheduled = reference.version_of(&key).unwrap_or(0);
                    if scheduled > 0
                        && reference.primary.contains_key(&key)
                        && reference.versions.get(&key).copied() == Some(scheduled)
                    {
                        PreparedMutation::Expire { key: key.clone() }
                    } else {
                        continue;
                    }
                }
                2..=6 => {
                    if !reference.primary.contains_key(&key) {
                        continue;
                    }
                    let live = reference.version_of(&key).unwrap();
                    let patch = StateMutation::Patch {
                        key: key.clone(),
                        base_version: live,
                        ops: vec![PatchOp::Increment {
                            field: "filled".into(),
                            delta: (seed % 5) as i64 + 1,
                        }],
                    };
                    match reference.try_prepare(&patch).unwrap() {
                        Some(p) => p,
                        None => continue,
                    }
                }
                7 => {
                    reference.schedule_expire(&key, reference.version_of(&key).unwrap_or(1));
                    fast.schedule_expire(&key, fast.version_of(&key).unwrap_or(1));
                    continue;
                }
                _ => PreparedMutation::Replace(row(&key, seed)),
            };

            if matches!(
                prepared,
                PreparedMutation::Delete { .. } | PreparedMutation::Expire { .. }
            ) && !reference.primary.contains_key(&key)
            {
                continue;
            }

            offset += 1;
            let _ = reference.apply_prepared_for_broker(offset, prepared.clone());
            let _ = fast.apply_prepared_for_broker(offset, prepared);

            if step % 500 == 0 {
                assert_stores_eq(&fast, &reference, offset);
            }
            if step % 2_000 == 0 {
                let snap_r: OwnerStore =
                    serde_json::from_str(&serde_json::to_string(&reference).unwrap()).unwrap();
                let snap_f: OwnerStore =
                    serde_json::from_str(&serde_json::to_string(&fast).unwrap()).unwrap();
                assert_stores_eq(&snap_f, &snap_r, offset);
            }
        }
        assert_stores_eq(&fast, &reference, offset);
    }

    #[test]
    fn indexed_query_parity_under_slotted_primary() {
        let filter = Filter::parse("/region = 'EMEA'").unwrap();
        let mut reference = IndexedStore::new();
        reference.inner_mut().primary = PrimaryTable::with_reference_backing();
        let mut slotted = IndexedStore::new();
        reference.add_equality_index("idx_region_eq", "region");
        slotted.add_equality_index("idx_region_eq", "region");

        let mut seed = SEED;
        let mut offset = 0u64;
        for _ in 0..5_000 {
            seed = splitmix64(seed);
            let key = format!("Q{}", seed % 200);
            let row = row(&key, seed);
            offset += 1;
            reference.upsert_row(offset, row.clone());
            slotted.upsert_row(offset, row);
        }
        let scan_r = reference.query_scan(&filter);
        let scan_s = slotted.query_scan(&filter);
        assert_eq!(scan_r.len(), scan_s.len());
        let idx_r = reference.query_indexed(&filter);
        let idx_s = slotted.query_indexed(&filter);
        assert_eq!(idx_r, idx_s);
    }

    #[test]
    fn eviction_and_snapshots_with_slotted_primary() {
        let mut fast = slotted_store();
        let mut reference = reference_store();
        let mut offset = 0u64;
        for i in 0..300u64 {
            offset += 1;
            let key = format!("k{:03}", i % 80);
            let p = PreparedMutation::Replace(row(&key, i));
            reference.apply_prepared(offset, p.clone());
            fast.apply_prepared(offset, p);
            if i % 11 == 0 {
                fast.extend_eviction_order(5);
                reference.extend_eviction_order(5);
            }
        }
        assert_eq!(fast.eviction_victim(40), reference.eviction_victim(40));
        let json = serde_json::to_string(&fast).unwrap();
        let restored: OwnerStore = serde_json::from_str(&json).unwrap();
        assert_stores_eq(&restored, &reference, offset);
    }
}
