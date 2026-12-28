use volts_embed::VoltsBuilder;
use volts_model::{AppliedTransition, Filter, OrderRow, PatchOp, RemovalReason, StateMutation};
use volts_types::{ErrorCode, VoltsError};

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
        engine
            .subscribe_transitions("book", 1, &initial)
            .expect("registered sid"),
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
        engine
            .subscribe_transitions("book", 2, &patch)
            .expect("registered sid"),
        [AppliedTransition::Upsert {
            key: "a".into(),
            version: 2,
            filled: 15,
            full: false
        }]
    );
    let filled = StateMutation::Replace(order("a", "FILLED", 20));
    assert_eq!(
        engine
            .subscribe_transitions("book", 2, &filled)
            .expect("registered sid"),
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
        .subscribe_transitions("book", 2, &stale)
        .expect("registered sid")
        .is_empty());
    assert_eq!(engine.checkpoint(), checkpoint);
    assert_eq!(engine.query_visible(&working), [row]);
}

#[test]
fn opposing_registered_subscribers_see_entry_and_exit_across_boundary() {
    let mut engine = VoltsBuilder::default().build();
    let above = Filter::parse("/filled > 100").unwrap();
    let at_or_below = Filter::parse("/filled <= 100").unwrap();
    engine.register_filter("above", above.clone());
    engine.register_filter("at_or_below", at_or_below);

    let low = order("q", "WORKING", 80);
    let initial = StateMutation::Replace(low.clone());
    assert!(engine
        .subscribe_transitions("above", 1, &initial)
        .expect("above sid")
        .is_empty());
    assert_eq!(
        engine
            .subscribe_transitions("at_or_below", 1, &initial)
            .expect("at_or_below sid"),
        [AppliedTransition::Upsert {
            key: "q".into(),
            version: 1,
            filled: 80,
            full: true
        }]
    );
    engine.publish_replace(low);

    let high = order("q", "WORKING", 120);
    let cross = StateMutation::Replace(high.clone());
    assert_eq!(
        engine
            .subscribe_transitions("at_or_below", 2, &cross)
            .expect("at_or_below sid"),
        [AppliedTransition::Remove {
            key: "q".into(),
            version: 2,
            reason: RemovalReason::FilterExit
        }]
    );
    assert_eq!(
        engine
            .subscribe_transitions("above", 2, &cross)
            .expect("above sid"),
        [AppliedTransition::Upsert {
            key: "q".into(),
            version: 2,
            filled: 120,
            full: true
        }]
    );
    engine.publish_replace(high);
    assert_eq!(engine.query_visible(&above).len(), 1);
}

#[test]
fn unknown_subscription_id_returns_explicit_error() {
    let engine = VoltsBuilder::default().build();
    let mutation = StateMutation::Replace(order("x", "WORKING", 1));
    let err = engine
        .subscribe_transitions("missing", 1, &mutation)
        .expect_err("unknown subscription");
    assert_eq!(
        err,
        VoltsError::coded(ErrorCode::Denied, "unknown subscription", false)
    );
}
