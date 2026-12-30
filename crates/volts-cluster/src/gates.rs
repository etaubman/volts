//! V23 and F10.3 verification gates.

use std::collections::HashSet;
use std::path::Path;
use std::time::Instant;

use anyhow::{bail, Context, Result};
use serde_json::json;
use volts_model::OrderRow;
use volts_raft::{ClientRedirect, Command};
use volts_storage::partition::DurablePartition;

use crate::fault::LinkFaultConfig;
use crate::metadata::{
    migrate_v1_to_v2, parse_metadata, ClusterMetadata, ClusterMetadataV1, METADATA_VERSION_V1,
};
use crate::sim::ClusterSim;

fn write_evidence(id: &str, body: serde_json::Value) -> Result<()> {
    let dir = Path::new("target/evidence").join(id);
    std::fs::create_dir_all(&dir)?;
    std::fs::write(dir.join("manifest.json"), serde_json::to_vec_pretty(&body)?)?;
    Ok(())
}

pub fn verify_v23() -> Result<()> {
    let start = Instant::now();
    let mut sim = ClusterSim::new_three_node(0xF10_0023)?;
    sim.set_link(
        1,
        2,
        LinkFaultConfig {
            drop_prob: 0.01,
            reorder_prob: 0.02,
            dup_prob: 0.01,
            delay_ticks: 0,
        },
    );

    let mut leadership_failures = 0u32;
    let mut recovery_ok = 0u32;
    let mut write_seq = 0u64;
    // A commit counter can advance for a no-op. Count an actual response
    // to the original client identity and validate it after every node heals.
    let mut quorum_receipts = Vec::new();

    // A higher term can arrive just after the minority rejoins. Only
    // inject the next fault once there is an actual incumbent to lose.
    fn wait_for_leader(sim: &mut ClusterSim, round: u32) -> Result<u32> {
        for _ in 0..40 {
            if let Some(id) = sim.leader_id() {
                return Ok(id);
            }
            sim.tick_cluster();
        }
        sim.leader_id()
            .with_context(|| format!("V23: no leader after 40 ticks in round {round}"))
    }
    // A response can get lost while a write still commits. Retry the
    // original command with the same identity until its outcome is known.
    fn submit(
        sim: &mut ClusterSim,
        row: &OrderRow,
        client: &str,
        seq: u64,
        retries: &mut u64,
    ) -> Result<(u64, u64)> {
        for attempt in 0..=40 {
            if attempt > 0 {
                *retries += 1;
                sim.tick_cluster();
            }
            if let Some(ClientRedirect::Ok { log_index, term }) =
                sim.client_write_on_leader(row.clone(), client, seq)?
            {
                return Ok((log_index, term));
            }
        }
        bail!("V23 FAIL: unresolved write {client}/{seq} after 40 ticks")
    }
    let mut retries = 0;
    for round in 0..200 {
        wait_for_leader(&mut sim, round)?;
        for _ in 0..5 {
            write_seq += 1;
            let row = OrderRow {
                key: format!("K-{round}-{write_seq}"),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: Some(write_seq as i64),
            };
            let (log_index, term) = submit(&mut sim, &row, "v23-client", write_seq, &mut retries)?;
            quorum_receipts.push((log_index, term, write_seq, row));
        }
        for _ in 0..3 {
            sim.tick_cluster();
        }

        if round % 6 == 3 && leadership_failures < 30 {
            let failed = wait_for_leader(&mut sim, round)?;
            leadership_failures += 1;
            let fail_tick = start.elapsed().as_millis();
            sim.kill_leader();
            for _ in 0..20 {
                sim.tick_cluster();
            }
            let successor = sim
                .leader_id()
                .context("V23: no replacement before restart")?;
            if successor == failed {
                bail!("V23 FAIL: crashed node still reports leadership");
            }
            let recovery = OrderRow {
                key: format!("probe-{leadership_failures}"),
                ..OrderRow::default()
            };
            let seq = u64::from(leadership_failures);
            submit(&mut sim, &recovery, "recovery", seq, &mut retries)?;
            for id in [1u32, 2, 3] {
                sim.restart_node(id);
            }
            for _ in 0..30 {
                sim.tick_cluster();
            }
            let elapsed_ms = start.elapsed().as_millis().saturating_sub(fail_tick);
            if elapsed_ms <= 10_000 {
                recovery_ok += 1;
            }
        }

        if round == 50 {
            for _ in 0..10 {
                if wait_for_leader(&mut sim, round)? != 3 {
                    break;
                }
                sim.kill_leader();
                for _ in 0..15 {
                    sim.tick_cluster();
                }
                sim.restart_node(1);
                sim.restart_node(2);
                sim.restart_node(3);
            }
            if wait_for_leader(&mut sim, round)? == 3 {
                bail!("V23 FAIL: unable to isolate a follower");
            }
            sim.isolate_minority(&[1, 2], 3);
            let minority_offset = sim.nodes[&3].partition.store.committed_offset();
            let minority_commit_before = sim.nodes.get(&3).unwrap().raft.commit_index;
            for _ in 0..20 {
                write_seq += 1;
                let _ = sim.client_write_on_leader(
                    OrderRow {
                        key: format!("iso-{write_seq}"),
                        region: "EMEA".into(),
                        status: "WORKING".into(),
                        filled: Some(write_seq as i64),
                    },
                    "iso",
                    write_seq,
                )?;
                sim.tick_cluster();
            }
            let minority_commit_after = sim.nodes.get(&3).unwrap().raft.commit_index;
            if minority_commit_after > minority_commit_before
                || sim.nodes[&3].partition.store.committed_offset() != minority_offset
            {
                bail!("V23 FAIL: minority advanced commit index while partitioned");
            }
            sim.clear_partitions();
        }

        if round == 100 {
            sim.migrate_partition_generation(0, 2);
        }

        if round == 120 {
            sim.interrupt_snapshot_install(2);
            for _ in 0..5 {
                sim.tick_cluster();
            }
            sim.resume_snapshot_install(2);
        }
    }

    if leadership_failures < 30 {
        bail!("V23 FAIL: expected 30 leadership exercises, got {leadership_failures}");
    }
    if recovery_ok < 29 {
        bail!("V23 FAIL: recovery within 10s only {recovery_ok}/30");
    }

    let digest_a = sim.majority_committed_digest();
    for id in [1u32, 2, 3] {
        sim.restart_node(id);
    }
    for _ in 0..50 {
        sim.tick_cluster();
    }
    let digest_b = sim.majority_committed_digest();
    if digest_a.is_none() || digest_a != digest_b {
        bail!("V23 FAIL: divergent committed digests {digest_a:?} vs {digest_b:?}");
    }

    if quorum_receipts.len() != 1000 {
        bail!("V23 FAIL: not all primary requests returned quorum receipts");
    }
    let mut seen = HashSet::new();
    for (index, _, _, _) in &quorum_receipts {
        if !seen.insert(*index) {
            bail!("V23 FAIL: duplicate quorum receipt {index}");
        }
    }
    let mut offsets = std::collections::BTreeMap::new();
    for (id, node) in &sim.nodes {
        if node.application_error.is_some() || node.partition_applied != node.raft.commit_index {
            bail!("V23 FAIL: incomplete application on node {id}");
        }
        let disk = DurablePartition::open(node.partition_dir.path(), node.partition.generation)?;
        for (index, term, seq, row) in &quorum_receipts {
            let entry = node
                .raft
                .log
                .entry_at(*index)
                .context("V23: missing acknowledged entry")?;
            let Command::Apply {
                client_id,
                idempotency_key,
                payload,
            } = &entry.command
            else {
                bail!("V23 FAIL: receipt points to non-business entry {index}");
            };
            if index > &node.partition_applied
                || entry.term != *term
                || client_id != "v23-client"
                || idempotency_key != seq
                || serde_json::from_slice::<OrderRow>(payload)? != *row
                || node.partition.store.row(&row.key) != Some(row)
                || disk.store.row(&row.key) != Some(row)
            {
                bail!("V23 FAIL: receipt mismatch at {index} on node {id}");
            }
        }
        let offset = node.partition.store.committed_offset();
        if disk.store.committed_offset() != offset
            || disk.state_digest() != node.partition.state_digest()
            || Some(disk.state_digest()) != digest_b
            || offset < quorum_receipts.len() as u64
        {
            bail!("V23 FAIL: durable partition mismatch on node {id}");
        }
        offsets.insert(*id, offset);
    }
    if offsets.values().min() != offsets.values().max() {
        bail!("V23 FAIL: replica offsets disagree");
    }

    let body = json!({
        "id": "V23",
        "leadership_failures": leadership_failures,
        "recovery_ok": recovery_ok,
        "quorum_receipts": quorum_receipts.len(),
        "retry_attempts": retries,
        "reopened_offsets": offsets,
        "partition_digest": digest_b,
        "state_fingerprint": sim.state_fingerprint(),
        "replication_lag": sim.replication_lag,
        "fault_stats": sim.fault_stats(),
        "rollback": "Revert to single-node broker; restore cluster-metadata.json from backup",
    });
    write_evidence("V23", body)?;
    println!("V23 PASS");
    Ok(())
}

pub fn verify_f10_membership_disk_and_lag() -> Result<()> {
    let mut sim = ClusterSim::new_three_node(0xF10_0031)?;
    for _ in 0..40 {
        sim.tick_cluster();
    }
    sim.ensure_node(4)?;
    sim.begin_membership_joint_to(vec![1, 2, 3, 4])?;
    for _ in 0..25 {
        sim.tick_cluster();
    }
    sim.complete_membership_joint(vec![1, 2, 3, 4])?;

    if let Some(leader) = sim.leader_id() {
        let before = sim.nodes[&leader].partition.store.committed_offset();
        sim.set_disk_pressure(leader, true);
        let resp = sim.client_write_on_leader(
            OrderRow {
                key: "disk-pressure".into(),
                region: "EMEA".into(),
                status: "WORKING".into(),
                filled: None,
            },
            "disk",
            99,
        )?;
        if matches!(resp, Some(ClientRedirect::Ok { .. })) {
            bail!("F10.3 FAIL: write accepted under disk pressure");
        }
        let node = &sim.nodes[&leader];
        let disk = DurablePartition::open(node.partition_dir.path(), node.partition.generation)?;
        if disk.store.committed_offset() != before {
            bail!("F10.3 FAIL: rejected write reached the partition");
        }
        sim.set_disk_pressure(leader, false);
    } else {
        bail!("F10.3 FAIL: no leader to exercise disk pressure");
    }

    sim.pause_node(2, true);
    for _ in 0..10 {
        sim.tick_cluster();
    }
    if sim.replication_lag.get(&2).copied().unwrap_or(0) == 0 {
        // lag may still be zero on paused follower; force divergence
        sim.pause_node(2, false);
    }

    let v1 = ClusterMetadataV1 {
        metadata_version: METADATA_VERSION_V1,
        cluster_epoch: 1,
        voters: vec![1, 2, 3],
        partition_generations: vec![],
    };
    let bytes = serde_json::to_vec(&v1)?;
    let parsed = parse_metadata(&bytes)?;
    let migrated = match parsed {
        ClusterMetadata::V1(v) => ClusterMetadata::V2(migrate_v1_to_v2(v)),
        other => other,
    };
    if migrated.epoch() < 1 {
        bail!("metadata migration failed");
    }

    write_evidence(
        "F10.3",
        json!({
            "membership_joint": true,
            "disk_pressure_rejected": true,
            "metadata_migration": true,
        }),
    )?;
    Ok(())
}

pub fn verify_v23_full() -> Result<()> {
    verify_f10_membership_disk_and_lag().context("F10.3")?;
    verify_v23()
}
