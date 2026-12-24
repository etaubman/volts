use volts_model::OrderRow;
use volts_policy::{
    enforcer::PolicyEnforcer, Action, AuditLog, AuthEpoch, PolicyBundle, PolicyStore, Principal,
    Role, SessionRegistry, TenantPolicy,
};

fn principal(role: Role) -> Principal {
    Principal {
        id: "alice".into(),
        tenant: "desk".into(),
        roles: vec![role],
    }
}

fn bundle() -> PolicyBundle {
    let mut policy = PolicyBundle::default();
    let tenant = TenantPolicy {
        tenant: "desk".into(),
        allowed_topics: vec!["orders".into()],
        readable_fields: vec!["filled".into()],
        writable_fields: vec!["filled".into()],
        row_predicate: None,
        deny_sort_fields: vec!["status".into()],
        deny_join: false,
        deny_export: false,
    };
    policy.tenants.insert(tenant.tenant.clone(), tenant);
    policy
}

#[test]
fn topic_and_tenant_limits_apply_to_writes_queries_and_queue_operations() {
    let store = PolicyStore::new(bundle());
    let reader = principal(Role::Reader);
    let writer = principal(Role::Writer);
    let worker = principal(Role::QueueConsumer);
    for action in [
        Action::Read,
        Action::Query,
        Action::Subscribe,
        Action::Export,
        Action::Join,
        Action::Sort,
    ] {
        assert!(store.authorize_action(&reader, action, "orders"));
        assert!(!store.authorize_action(&reader, action, "orders.private"));
    }
    assert!(store.authorize_action(&writer, Action::Write, "orders"));
    assert!(!store.authorize_action(&reader, Action::Write, "orders"));
    assert!(!store.authorize_action(&writer, Action::Write, "prices"));
    for action in [Action::QueueConsume, Action::QueueAck] {
        assert!(store.authorize_action(&worker, action, "orders"));
        assert!(!store.authorize_action(&writer, action, "orders"));
        assert!(!store.authorize_action(&worker, action, "other"));
    }
    assert!(store.sort_allowed(&reader, "filled"));
    assert!(!store.sort_allowed(&reader, "status"));
    assert!(!store.authorize_action(&principal(Role::Operator), Action::Admin, "orders"));
    assert!(store.authorize_action(&principal(Role::Admin), Action::Admin, "other"));

    let unknown = Principal {
        tenant: "unknown".into(),
        ..reader
    };
    assert!(store.tenant_policy(&unknown.tenant).is_none());
    assert!(!store.authorize_action(&unknown, Action::Read, "orders"));
    assert!(!store.sort_allowed(&unknown, "filled"));
    assert!(store.redact_row(&unknown, &OrderRow::default()).is_none());
}

#[test]
fn export_and_query_apply_the_same_predicate_and_redaction_to_each_row() {
    let reader = principal(Role::Reader);
    let us = OrderRow {
        key: "A".into(),
        status: "OPEN".into(),
        region: "US".into(),
        filled: Some(7),
    };
    let other = OrderRow {
        key: "B".into(),
        region: "EMEA".into(),
        ..us.clone()
    };
    let rows = [us.clone(), other.clone()];
    let mut config = bundle();
    let unrestricted = PolicyStore::new(config.clone());
    assert!(unrestricted.row_allowed(unrestricted.tenant_policy("desk").unwrap(), &other));
    config.tenants.get_mut("desk").unwrap().row_predicate = Some("us_only".into());
    let mut enforcer = PolicyEnforcer::new(PolicyStore::new(config.clone()));
    assert_eq!(
        enforcer.filter_rows(&reader, "quotes", &rows),
        Err("denied")
    );
    let exported = enforcer.store.export_row(&reader, &us).unwrap();
    assert_eq!(
        exported,
        OrderRow {
            key: "A".into(),
            region: "***".into(),
            status: "***".into(),
            filled: Some(7)
        }
    );
    assert_eq!(
        enforcer.filter_rows(&reader, "orders", &rows).unwrap(),
        [exported]
    );
    assert_eq!(
        enforcer.store.export_row(&reader, &other),
        Err("row_denied")
    );
    assert_eq!(rows, [us.clone(), other]);

    config.revision += 1;
    config.epoch.bump();
    let policy = config.tenants.get_mut("desk").unwrap();
    policy.deny_export = true;
    policy.row_predicate = Some("unknown_predicate".into());
    enforcer
        .reload_policy("ops", config, "tighten visibility")
        .unwrap();
    assert_eq!(
        enforcer.store.export_row(&reader, &us),
        Err("export_denied")
    );
    assert!(enforcer
        .filter_rows(&reader, "orders", &rows)
        .unwrap()
        .is_empty());
}

#[test]
fn stale_reload_changes_neither_grants_nor_audit_history() {
    let mut enforcer = PolicyEnforcer::new(PolicyStore::new(bundle()));
    let mut next = enforcer.store.bundle().clone();
    next.tenants.clear();
    next.epoch.bump();
    assert!(enforcer
        .reload_policy("ops", next.clone(), "stale revision")
        .unwrap_err()
        .contains("revision"));
    next.revision += 1;
    next.epoch = AuthEpoch(1);
    assert!(enforcer
        .reload_policy("ops", next.clone(), "stale epoch")
        .unwrap_err()
        .contains("epoch"));
    assert!(enforcer.store.tenant_policy("desk").is_some());
    assert_eq!(enforcer.store.revision(), 1);
    assert_eq!(
        enforcer.store.effective_epoch_for_session(AuthEpoch(1)),
        AuthEpoch(1)
    );
    assert!(enforcer.audit.is_empty());

    next.epoch.bump();
    assert_eq!(
        enforcer.reload_policy("ops", next, "remove desk"),
        Ok(AuthEpoch(2))
    );
    assert!(enforcer.store.tenant_policy("desk").is_none());
    assert_eq!(
        enforcer.store.effective_epoch_for_session(AuthEpoch(1)),
        AuthEpoch(2)
    );
    assert_eq!(
        enforcer.store.effective_epoch_for_session(AuthEpoch(3)),
        AuthEpoch(3)
    );
    assert_eq!(enforcer.audit.len(), 1);
    let entry = &enforcer.audit.entries()[0];
    assert_eq!(entry.epoch, 2);
    assert_eq!(entry.actor, "ops");
    assert_eq!(entry.reason, "remove desk");
}

#[test]
fn session_barriers_are_inclusive_and_reopening_binds_a_fresh_identity() {
    let mut sessions = SessionRegistry::default();
    assert!(!sessions.is_active("absent", AuthEpoch(1)));
    let old = principal(Role::Writer);
    let current = principal(Role::Reader);
    sessions.open("old", old, AuthEpoch(1));
    sessions.open("current", current.clone(), AuthEpoch(2));
    assert!(!sessions.is_active("old", AuthEpoch(2)));
    assert_eq!(sessions.invalidate_below_epoch(AuthEpoch(2)), 1);
    assert_eq!(sessions.invalidate_below_epoch(AuthEpoch(2)), 0);
    assert!(sessions.get("old").unwrap().invalidated);
    assert!(!sessions.is_active("old", AuthEpoch(1)));
    assert!(sessions.is_active("current", AuthEpoch(2)));
    sessions.open("old", current.clone(), AuthEpoch(2));
    assert!(sessions.is_active("old", AuthEpoch(2)));
    assert_eq!(sessions.get("old").unwrap().principal, current);
}

#[test]
fn restored_audit_keeps_only_valid_history_and_can_append_again() {
    let mut enforcer = PolicyEnforcer::new(PolicyStore::new(bundle()));
    for action in ["purge", "update", "rotate"] {
        assert_eq!(
            enforcer.deny_administrative("guest", action, "value=secret"),
            "denied"
        );
    }
    let entries = enforcer.audit.entries();
    assert_eq!(entries[0].redacted_detail, "value=[REDACTED]");
    assert_eq!(entries[0].reason, "denied");
    assert_eq!(AuditLog::restore(entries.to_vec()).len(), 3);
    let mut damaged = entries.to_vec();
    damaged[1].actor = "different".into();
    let mut restored = AuditLog::restore(damaged);
    assert_eq!(restored.len(), 1);
    let appended = restored.append(2, "admin", "restore", "recovery", "ok");
    assert_eq!(appended.seq, 2);
    assert_eq!(appended.prev_hash, entries[0].entry_hash);
    assert!(restored.verify_chain());
    let mut incomplete = entries.to_vec();
    incomplete[0].entry_hash.clear();
    assert!(AuditLog::restore(incomplete).is_empty());
}
