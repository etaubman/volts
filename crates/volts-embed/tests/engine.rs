use volts_embed::VoltsBuilder;
use volts_model::{AppliedTransition, Filter, OrderRow, PatchOp, RemovalReason, StateMutation};

fn order(key: &str, status: &str, filled: i64) -> OrderRow {
    OrderRow {
        key: key.into(),
        status: status.into(),
        filled: Some(filled),
        ..OrderRow::default()
    }
}

#[test]
fn empty_builder_defaults_and_custom_metadata_survive_checkpoints() {
    let empty = VoltsBuilder::default().build();
    assert_eq!(
        (empty.topic(), empty.generation()),
        ("default", "gen-embed-1")
    );
    assert_eq!(empty.checkpoint()["offset"], 0);
    empty.drain_and_shutdown().unwrap();

    let mut engine = VoltsBuilder::default()
        .topic("orders")
        .generation("g2")
        .build();
    assert_eq!((engine.topic(), engine.generation()), ("orders", "g2"));
    let before = engine.checkpoint();
    assert_eq!(engine.publish_replace(order("a", "WORKING", 1)), 1);
    let after = engine.checkpoint();
    assert_eq!(after["topic"], "orders");
    assert_eq!(after["generation"], "g2");
    assert_eq!(after["offset"], 1);
    assert_ne!(after["digest"], before["digest"]);
    assert_eq!(engine.checkpoint(), after);
    engine.drain_and_shutdown().unwrap();
}

#[test]
fn queries_are_owned_ordered_and_isolated_even_with_identical_names() {
    let working = Filter::parse("/status = 'WORKING'").unwrap();
    let mut first = VoltsBuilder::default().build();
    let mut second = VoltsBuilder::default().build();
    let a = order("a", "WORKING", 15);
    let b = order("b", "WORKING", 20);
    for engine in [&mut first, &mut second] {
        assert_eq!(engine.publish_replace(b.clone()), 1);
        assert_eq!(engine.publish_replace(a.clone()), 2);
    }
    let snapshot = first.query_visible(&working);
    assert_eq!(snapshot, [a, b.clone()]);
    assert_eq!(first.checkpoint(), second.checkpoint());
    assert_eq!(first.publish_replace(order("a", "FILLED", 30)), 3);
    assert_eq!(first.query_visible(&working), [b]);
    first.drain_and_shutdown().unwrap();
    assert_eq!(second.query_visible(&working), snapshot);
    assert_eq!(second.checkpoint()["offset"], 2);
}

#[test]
fn subscription_previews_distinguish_full_updates_deltas_and_filter_exits() {
    let mut engine = VoltsBuilder::default().build();
    let working = Filter::parse("/status = 'WORKING'").unwrap();
    engine.register_filter("book", working.clone());
    let row = order("a", "WORKING", 10);
    let initial = StateMutation::Replace(row.clone());
    assert_eq!(
        engine.subscribe_transitions("book", &working, 1, &initial),
        [AppliedTransition::Upsert {
            key: "a".into(),
            version: 1,
            filled: 10,
            full: true
        }]
    );
    assert!(engine.query_visible(&working).is_empty());

    engine.publish_replace(row.clone());
    let checkpoint = engine.checkpoint();
    let patch = StateMutation::Patch {
        key: "a".into(),
        base_version: 1,
        ops: vec![PatchOp::Increment {
            field: "/filled".into(),
            delta: 5,
        }],
    };
    assert_eq!(
        engine.subscribe_transitions("book", &working, 2, &patch),
        [AppliedTransition::Upsert {
            key: "a".into(),
            version: 2,
            filled: 15,
            full: false
        }]
    );
    let filled = StateMutation::Replace(order("a", "FILLED", 20));
    assert_eq!(
        engine.subscribe_transitions("book", &working, 2, &filled),
        [AppliedTransition::Remove {
            key: "a".into(),
            version: 2,
            reason: RemovalReason::FilterExit
        }]
    );
    let stale = StateMutation::Expire {
        key: "a".into(),
        scheduled_version: 0,
    };
    assert!(engine
        .subscribe_transitions("book", &working, 2, &stale)
        .is_empty());
    assert_eq!(engine.checkpoint(), checkpoint);
    assert_eq!(engine.query_visible(&working), [row]);
}
