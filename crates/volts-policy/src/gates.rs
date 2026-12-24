//! Verification gate V22 — multi-tenant policy, epochs, audit.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{bail, Result};
use serde_json::json;
use volts_model::OrderRow;

use crate::enforcer::PolicyEnforcer;
use crate::policy::{AuthEpoch, PolicyBundle, PolicyStore, TenantPolicy};
use crate::principal::{Action, Principal, Role};
use crate::profile::{RuntimeProfile, RuntimeProfileConfig};
use crate::session::SessionRegistry;

fn write_evidence(body: serde_json::Value) -> Result<()> {
    let dir = Path::new("target/evidence/V22");
    std::fs::create_dir_all(dir)?;
    std::fs::write(dir.join("manifest.json"), serde_json::to_vec_pretty(&body)?)?;
    Ok(())
}

/// Exercise tenant and epoch rules with local fixtures and write V22 evidence.
/// Verify deployed authentication, TLS negotiation and revocation over live
/// connections separately.
pub fn verify_v22() -> Result<()> {
    let mut tenants = BTreeMap::new();
    tenants.insert(
        "tenant-a".into(),
        TenantPolicy {
            tenant: "tenant-a".into(),
            allowed_topics: vec!["orders".into()],
            readable_fields: vec!["region".into(), "status".into()],
            writable_fields: vec!["region".into(), "status".into()],
            row_predicate: Some("emea_only".into()),
            deny_sort_fields: vec!["filled".into()],
            deny_join: true,
            deny_export: false,
        },
    );
    tenants.insert(
        "tenant-b".into(),
        TenantPolicy {
            tenant: "tenant-b".into(),
            allowed_topics: vec!["orders".into()],
            readable_fields: vec!["region".into(), "status".into(), "filled".into()],
            writable_fields: vec![],
            row_predicate: Some("us_only".into()),
            deny_sort_fields: vec![],
            deny_join: false,
            deny_export: true,
        },
    );

    let bundle = PolicyBundle {
        revision: 1,
        epoch: AuthEpoch(1),
        tenants,
    };
    let mut enforcer = PolicyEnforcer::new(PolicyStore::new(bundle));
    let pa = Principal {
        id: "alice".into(),
        tenant: "tenant-a".into(),
        roles: vec![Role::Reader],
    };
    let pb = Principal {
        id: "bob".into(),
        tenant: "tenant-b".into(),
        roles: vec![Role::Reader],
    };

    let rows = vec![
        OrderRow {
            key: "K1".into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(42),
        },
        OrderRow {
            key: "K2".into(),
            region: "US".into(),
            status: "WORKING".into(),
            filled: Some(7),
        },
    ];

    let visible_a = enforcer
        .filter_rows(&pa, "orders", &rows)
        .map_err(|e| anyhow::anyhow!(e))?;
    if visible_a.len() != 1 || visible_a[0].filled.is_some() {
        bail!("V22 FAIL: tenant-a must not see filled or US rows");
    }
    if !enforcer.store.sort_allowed(&pa, "filled") {
        enforcer.deny_administrative("alice", "sort_denied", "filled");
    }
    if !enforcer.store.authorize_action(&pa, Action::Join, "orders") {
        enforcer.deny_administrative("alice", "join_denied", "orders");
    }
    if enforcer
        .store
        .authorize_action(&pb, Action::Export, "orders")
    {
        bail!("V22 FAIL: tenant-b export should be denied");
    }

    let mut sessions = SessionRegistry::default();
    sessions.open("s1", pa.clone(), AuthEpoch(1));
    sessions.open("s2", pb.clone(), AuthEpoch(1));

    let mut queued: Vec<OrderRow> = rows.clone();
    let mut next_tenants = enforcer.store.bundle().tenants.clone();
    if let Some(pol) = next_tenants.get_mut("tenant-a") {
        pol.row_predicate = Some("us_only".into());
    }
    let next = PolicyBundle {
        revision: 2,
        epoch: AuthEpoch(2),
        tenants: next_tenants,
    };
    enforcer
        .reload_policy("admin", next, "revoke emea visibility")
        .map_err(|e| anyhow::anyhow!(e))?;
    let n_inv = sessions.invalidate_below_epoch(enforcer.store.epoch());
    if n_inv < 2 {
        bail!("V22 FAIL: expected sessions invalidated on epoch bump");
    }

    let filtered_after: Vec<_> = queued
        .iter()
        .filter_map(|r| enforcer.store.redact_row(&pa, r))
        .collect();
    if filtered_after.iter().any(|r| r.region == "EMEA") {
        bail!("V22 FAIL: prohibited rows after barrier");
    }
    if filtered_after
        .iter()
        .any(|r| r.filled.is_some() || r.key == "K1")
    {
        let has_filled_leak = filtered_after.iter().any(|r| r.filled.is_some());
        if has_filled_leak {
            bail!("V22 FAIL: prohibited field filled after barrier");
        }
    }
    queued = filtered_after;

    if !enforcer.audit.verify_chain() {
        bail!("V22 FAIL: audit chain broken");
    }
    if enforcer.audit.is_empty() {
        bail!("V22 FAIL: missing administrative audit");
    }

    let bad_dev = RuntimeProfileConfig {
        profile: RuntimeProfile::ProdHardened,
        cors_origins: vec!["*".into()],
        allow_anonymous_ingress: true,
        ..RuntimeProfileConfig::prod_defaults()
    };
    if bad_dev.validate().is_ok() {
        bail!("V22 FAIL: prod profile accepted insecure config");
    }
    RuntimeProfileConfig::dev_defaults()
        .validate()
        .map_err(|e| anyhow::anyhow!("{e:?}"))?;

    write_evidence(json!({
        "status": "PASS",
        "tenants": 2,
        "auditEntries": enforcer.audit.len(),
        "sessionsInvalidated": n_inv,
        "rowsAfterBarrier": queued.len(),
    }))?;
    println!(
        "V22 PASS audit={} invalidated={n_inv}",
        enforcer.audit.len()
    );
    Ok(())
}
