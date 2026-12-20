//! Upgrade/downgrade compatibility and recovery rehearsal (V24).

use std::path::Path;

use anyhow::{bail, Result};
use serde_json::json;
use tempfile::TempDir;
use volts_cluster::metadata::{
    migrate_v1_to_v2, parse_metadata, ClusterMetadata, ClusterMetadataV1, METADATA_VERSION_V1,
    METADATA_VERSION_V2,
};
use volts_model::{apply_mutation_to_store, f0_mutations, OracleState, OrderRow, StateMutation};
use volts_protocol::{negotiate, CompatibilityProfile, NegotiationRequest, OrderingProfile};
use volts_storage::format::{downgrade_allowed, supports_upgrade, FORMAT_VERSION};
use volts_storage::partition::{generation_from_str, DurablePartition};

use crate::trace_audit::audit_repository_traces;

fn write_evidence(id: &str, body: serde_json::Value) -> Result<()> {
    let dir = Path::new("target/evidence").join(id);
    std::fs::create_dir_all(&dir)?;
    std::fs::write(dir.join("manifest.json"), serde_json::to_vec_pretty(&body)?)?;
    Ok(())
}

pub fn verify_v24() -> Result<()> {
    let dir = TempDir::new()?;
    let gen = generation_from_str("v24-upgrade");
    let mut part = DurablePartition::open(dir.path(), gen)?;
    for i in 0..25u64 {
        let row = OrderRow {
            key: format!("U{i}"),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(i as i64),
        };
        part.durable_write(StateMutation::Replace(row), "v24", 1, i + 1, i, i)?;
    }
    let digest_before = part.state_digest();
    drop(part);
    let reopened = DurablePartition::open(dir.path(), gen)?;
    let digest_after = reopened.state_digest();
    if digest_before != digest_after {
        bail!("V24 FAIL: reopen changed digest");
    }
    if !supports_upgrade(FORMAT_VERSION, FORMAT_VERSION) {
        bail!("V24 FAIL: supported upgrade path missing");
    }
    if downgrade_allowed(FORMAT_VERSION + 1, FORMAT_VERSION).is_ok() {
        bail!("V24 FAIL: unsafe downgrade accepted");
    }

    let v1 = ClusterMetadataV1 {
        metadata_version: METADATA_VERSION_V1,
        cluster_epoch: 3,
        voters: vec![1, 2, 3],
        partition_generations: vec![],
    };
    let v2 = migrate_v1_to_v2(v1.clone());
    let parsed = parse_metadata(&serde_json::to_vec(&v1)?)?;
    let migrated = match parsed {
        ClusterMetadata::V1(inner) => ClusterMetadata::V2(migrate_v1_to_v2(inner)),
        other => other,
    };
    if migrated.epoch() != 3 || v2.metadata_version != METADATA_VERSION_V2 {
        bail!("V24 FAIL: metadata migration");
    }

    let neg = negotiate(
        CompatibilityProfile::VoltsV1,
        &NegotiationRequest {
            client_versions: vec![1],
            capabilities: vec!["eq".into()],
            ordering: Some(OrderingProfile::GlobalSequenced),
            compatibility: Some(CompatibilityProfile::VoltsV1),
        },
    )
    .map_err(|e| anyhow::anyhow!("{e}"))?;
    if neg.wire_version != 1 {
        bail!("V24 FAIL: protocol negotiation");
    }
    if negotiate(
        CompatibilityProfile::BasicV1,
        &NegotiationRequest {
            client_versions: vec![1],
            capabilities: vec!["ordered-groups".into()],
            ordering: Some(OrderingProfile::GlobalSequenced),
            compatibility: Some(CompatibilityProfile::BasicV1),
        },
    )
    .is_ok()
    {
        bail!("V24 FAIL: unsupported capability accepted");
    }

    audit_repository_traces()?;

    // DR rehearsal: backup partition tree and restore on clean volume.
    let backup = dir.path().join("backup");
    std::fs::create_dir_all(&backup)?;
    for entry in std::fs::read_dir(dir.path())? {
        let entry = entry?;
        let name = entry.file_name();
        if name == "backup" {
            continue;
        }
        let dest = backup.join(name);
        if entry.path().is_dir() {
            copy_dir(&entry.path(), &dest)?;
        } else {
            std::fs::copy(entry.path(), dest)?;
        }
    }
    let restore = TempDir::new()?;
    copy_dir(&backup, restore.path())?;
    let restored = DurablePartition::open(restore.path(), gen)?;
    if restored.state_digest() != digest_after {
        bail!("V24 FAIL: DR restore digest mismatch");
    }

    let mut oracle = OracleState::default();
    for (off, m) in f0_mutations() {
        apply_mutation_to_store(&mut oracle, off, m);
    }
    if oracle.committed_offset() < 7 {
        bail!("V24 FAIL: hand-worked oracle shorter than expected");
    }

    crate::soak::verify_p07()?;

    write_evidence(
        "V24",
        json!({
            "id": "V24",
            "storageDigest": digest_after,
            "metadataMigration": true,
            "protocolNegotiation": true,
            "traceAudit": true,
            "drRestore": true,
            "rollback": "Restore prior broker image; replay from last verified checkpoint manifest",
        }),
    )?;
    println!("V24 PASS digest={digest_after}");
    Ok(())
}

fn copy_dir(src: &Path, dst: &Path) -> Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let target = dst.join(entry.file_name());
        if entry.path().is_dir() {
            copy_dir(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}
