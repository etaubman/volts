//! Differential parity between generic and typed field-slot document storage (T03).

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};

    use crate::equality_index::EqualityFieldIndex;
    use crate::filter::Filter;
    use crate::primary_table::PrimaryTable;
    use crate::query::IndexedStore;
    use crate::record::OrderRow;
    use crate::store::{OwnerStore, PreparedMutation};
    use crate::typed_slots::{
        ingest_flat_object, DocumentTable, ShapeRegistry, StoredRowDoc, TypedSlotConfig,
    };

    const SEED: u64 = 1703;

    fn splitmix64(mut x: u64) -> u64 {
        x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = x;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn typed_table() -> DocumentTable {
        DocumentTable::new(TypedSlotConfig {
            enabled: true,
            promote_after: 1,
        })
    }

    fn generic_table() -> DocumentTable {
        DocumentTable::new(TypedSlotConfig::force_generic())
    }

    fn assert_doc_tables_eq(typed: &DocumentTable, generic: &DocumentTable, at: &str) {
        assert_eq!(typed.len(), generic.len(), "len at {at}");
        for (k, dt) in typed.iter() {
            let dg = generic.get(k).expect("missing key in generic table");
            assert_eq!(
                dt.to_json_string(),
                dg.to_json_string(),
                "wire json at {at} key {k}"
            );
            assert_eq!(
                dt.canonical_value(),
                dg.canonical_value(),
                "value at {at} key {k}"
            );
        }
    }

    #[test]
    fn randomized_flat_documents_typed_vs_generic_seed_1703() {
        let mut typed = typed_table();
        let mut generic = generic_table();
        let mut seed = SEED;
        let tiers = ["A", "B", "C"];
        let regions = ["EMEA", "AMER", "APAC"];
        for step in 0..2_000 {
            seed = splitmix64(seed);
            let key = format!("D{}", seed % 120);
            let tier = tiers[(seed % 3) as usize];
            let region = regions[((seed >> 4) % 3) as usize];
            let filled = (seed % 1000) as i64;
            let shape_flip = (seed >> 10) % 17 == 0;
            let mut doc = json!({
                "key": key,
                "region": region,
                "status": "WORKING",
                "filled": filled,
                "tier": tier,
            });
            if shape_flip {
                doc["note"] = json!(format!("n{step}"));
            }
            if (seed >> 12) % 29 == 0 {
                doc["tag"] = Value::Null;
            }
            typed.upsert_value(key.clone(), doc.clone());
            generic.upsert_value(key.clone(), doc);
            if step % 250 == 0 {
                assert_doc_tables_eq(&typed, &generic, &format!("step {step}"));
            }
        }
        assert_doc_tables_eq(&typed, &generic, "final");
    }

    #[test]
    fn nested_shape_stays_generic_in_both_modes() {
        let mut typed = typed_table();
        let mut generic = generic_table();
        let doc = json!({"key": "k", "region": "R", "payload": {"nested": true}});
        typed.upsert_value("k", doc.clone());
        generic.upsert_value("k", doc);
        let dt = typed.get("k").unwrap();
        let dg = generic.get("k").unwrap();
        assert!(!dt.is_typed());
        assert!(!dg.is_typed());
        assert_eq!(dt.to_json_string(), dg.to_json_string());
    }

    #[test]
    fn filter_and_equality_index_parity_with_store_documents() {
        let filter = Filter::parse("/tier = 'A'").unwrap();
        let mut store_t = OwnerStore::default();
        store_t.set_typed_slot_config(TypedSlotConfig {
            enabled: true,
            promote_after: 1,
        });
        let mut store_g = OwnerStore::default();
        store_g.set_typed_slot_config(TypedSlotConfig::force_generic());

        let row = OrderRow {
            key: "K0".into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(1),
        };
        let doc = json!({
            "key": "K0",
            "region": "EMEA",
            "status": "WORKING",
            "filled": 1,
            "tier": "A",
        });
        store_t.apply_prepared(1, PreparedMutation::Replace(row.clone()));
        store_g.apply_prepared(1, PreparedMutation::Replace(row.clone()));
        store_t.upsert_document_for_row(&row, doc.clone());
        store_g.upsert_document_for_row(&row, doc);

        let src_t = StoredRowDoc {
            row: &row,
            document: store_t.document("K0"),
        };
        let src_g = StoredRowDoc {
            row: &row,
            document: store_g.document("K0"),
        };
        assert_eq!(filter.matches_source(&src_t), filter.matches_source(&src_g));

        let mut idx_t = EqualityFieldIndex::new(vec!["tier".into()]);
        let mut idx_g = EqualityFieldIndex::new(vec!["tier".into()]);
        idx_t.set_from_document("K0", store_t.document("K0"));
        idx_g.set_from_document("K0", store_g.document("K0"));
        assert_eq!(
            idx_t.keys_for_value("A").map(|s| s.len()),
            idx_g.keys_for_value("A").map(|s| s.len())
        );
    }

    #[test]
    fn mixed_shape_topics_preserve_query_scan() {
        let filter = Filter::parse("/status = 'WORKING'").unwrap();
        let mut typed_idx = IndexedStore::new();
        typed_idx
            .inner_mut()
            .set_typed_slot_config(TypedSlotConfig {
                enabled: true,
                promote_after: 1,
            });
        let mut generic_idx = IndexedStore::new();
        generic_idx
            .inner_mut()
            .set_typed_slot_config(TypedSlotConfig::force_generic());

        let shapes: [Value; 2] = [
            json!({"key": "a", "region": "EMEA", "status": "WORKING", "filled": 1, "tier": "X"}),
            json!({"key": "b", "region": "EMEA", "status": "WORKING", "filled": 2}),
        ];
        for (off, doc) in shapes.iter().enumerate() {
            let off = (off + 1) as u64;
            let row = OrderRow {
                key: doc["key"].as_str().unwrap().into(),
                region: doc["region"].as_str().unwrap().into(),
                status: doc["status"].as_str().unwrap().into(),
                filled: doc["filled"].as_i64(),
            };
            typed_idx.upsert_row(off, row.clone());
            generic_idx.upsert_row(off, row.clone());
            typed_idx
                .inner_mut()
                .upsert_document_for_row(&row, doc.clone());
            generic_idx
                .inner_mut()
                .upsert_document_for_row(&row, doc.clone());
        }
        assert_eq!(
            typed_idx.query_scan(&filter),
            generic_idx.query_scan(&filter)
        );
    }

    #[test]
    fn ingest_promotion_matches_direct_typed_generic_pair() {
        let map = json!({"region": "R", "status": "S", "tier": "T"})
            .as_object()
            .unwrap()
            .clone();
        let cfg = TypedSlotConfig {
            enabled: true,
            promote_after: 1,
        };
        let mut reg = ShapeRegistry::default();
        let a = ingest_flat_object(map.clone(), &mut reg, cfg);
        let b = ingest_flat_object(
            map,
            &mut ShapeRegistry::default(),
            TypedSlotConfig::force_generic(),
        );
        assert!(a.is_typed());
        assert_eq!(a, b);
    }

    #[test]
    fn owner_snapshot_roundtrip_preserves_document_wire_json() {
        let mut store = OwnerStore::default();
        store.set_typed_slot_config(TypedSlotConfig {
            enabled: true,
            promote_after: 1,
        });
        store.primary = PrimaryTable::with_reference_backing();
        let row = OrderRow {
            key: "snap".into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: None,
        };
        store.apply_prepared(1, PreparedMutation::Replace(row.clone()));
        store.upsert_document_for_row(
            &row,
            json!({"key": "snap", "region": "EMEA", "status": "WORKING", "tier": "Z"}),
        );
        let wire_before = store.documents.wire_json_at("snap").unwrap();
        let json = serde_json::to_string(&store).unwrap();
        let restored: OwnerStore = serde_json::from_str(&json).unwrap();
        let wire_after = restored.documents.wire_json_at("snap").unwrap();
        assert_eq!(wire_before, wire_after);
    }

    #[test]
    fn schema_evolution_then_return_shape_retyped_after_reobserve() {
        let cfg = TypedSlotConfig {
            enabled: true,
            promote_after: 2,
        };
        let mut table = DocumentTable::new(cfg);
        let base = json!({"a": 1, "b": 2});
        table.upsert_value("k", base.clone());
        table.upsert_value("k", base.clone());
        assert!(table.get("k").unwrap().is_typed());
        table.upsert_value("k", json!({"a": 1, "b": 2, "c": 3}));
        assert!(!table.get("k").unwrap().is_typed());
        table.upsert_value("k2", base.clone());
        table.upsert_value("k3", base.clone());
        assert!(table.get("k3").unwrap().is_typed());
        table.upsert_value("k2", base);
        assert!(table.get("k2").unwrap().is_typed());
    }
}
