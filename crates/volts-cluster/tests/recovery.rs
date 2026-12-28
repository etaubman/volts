use volts_cluster::{
    metadata::{migrate_v1_to_v2, parse_metadata, MigrationStatus},
    multisite::MultiSiteProfile,
    ClusterMetadata, ClusterSim, LinkFaultConfig, SeededRng, SimNetwork,
};

#[test]
fn old_metadata_and_joint_configuration_round_trip_without_losing_partitions() {
    let bytes = br#"{"metadata_version":1,"cluster_epoch":7,"voters":[1,2,3],
        "partition_generations":[{"partition":9,"generation":31,"owner_hint":2}]}"#;
    let old = parse_metadata(bytes).unwrap();
    assert_eq!(old.epoch(), 7);
    let ClusterMetadata::V1(old) = old else {
        panic!("expected v1")
    };
    let mut migrated = migrate_v1_to_v2(old);
    assert_eq!(migrated.partition_generations[0].owner_hint, Some(2));
    assert_eq!(migrated.partition_generations[0].generation, 31);
    migrated.joint_voters = Some(vec![1, 2, 3, 4]);
    let joint = ClusterMetadata::V2(migrated);
    let encoded = serde_json::to_vec(&joint).unwrap();
    assert_eq!(parse_metadata(&encoded).unwrap(), joint);
    assert!(parse_metadata(br#"{"metadata_version":2,"voters":[]}"#).is_err());
}

#[test]
fn completing_membership_updates_every_nodes_voters() {
    let mut sim = ClusterSim::new_three_node(8).unwrap();
    sim.begin_membership_joint_to(vec![1, 3]).unwrap();
    let ClusterMetadata::V2(meta) = &sim.metadata else {
        panic!()
    };
    assert_eq!(meta.joint_voters.as_deref(), Some([1, 2, 3].as_slice()));
    assert_eq!(meta.cluster_epoch, 2);
    sim.complete_membership_joint(vec![1, 3]).unwrap();
    let ClusterMetadata::V2(meta) = &sim.metadata else {
        panic!()
    };
    assert!(meta.joint_voters.is_none());
    assert_eq!(meta.voters, [1, 3]);
    for node in sim.nodes.values() {
        assert_eq!(node.raft.voters(), meta.voters);
    }
}

#[test]
fn consecutive_migrations_record_the_generation_each_cutover_replaced() {
    let mut sim = ClusterSim::new_three_node(9).unwrap();
    sim.migrate_partition_generation(0, 5);
    sim.migrate_partition_generation(0, 8);
    let ClusterMetadata::V2(meta) = &sim.metadata else {
        panic!()
    };
    assert_eq!(meta.partition_generations[0].generation, 8);
    let migration = meta.migration.as_ref().unwrap();
    assert_eq!(migration.status, MigrationStatus::Cutover);
    assert_eq!((migration.from_generation, migration.to_generation), (5, 8));
}

#[test]
fn partition_discards_in_flight_data_and_healing_restores_both_directions() {
    let mut net = SimNetwork::default();
    net.set_link(
        1,
        2,
        LinkFaultConfig {
            delay_ticks: 2,
            ..Default::default()
        },
    );
    net.send(1, 2, "lost");
    net.partition(2, 1, true);
    net.send(2, 1, "blocked");
    for _ in 0..3 {
        assert!(net.step().is_empty());
    }
    net.clear_partitions();
    net.send(1, 2, "slow");
    net.send(2, 1, "fast");
    assert_eq!(net.step(), [(2, 1, "fast")]);
    assert!(net.step().is_empty());
    assert_eq!(net.step(), [(1, 2, "slow")]);
    assert_eq!(net.stats.delayed, 2);
    assert_eq!(net.stats.delivered, 2);
}

#[test]
fn forced_faults_have_distinct_effects_and_reorder_does_not_duplicate() {
    let mut net = SimNetwork::new(11);
    net.set_link(
        1,
        2,
        LinkFaultConfig {
            drop_prob: 1.0,
            ..Default::default()
        },
    );
    net.send(1, 2, "drop");
    net.set_link(
        1,
        2,
        LinkFaultConfig {
            reorder_prob: 1.0,
            ..Default::default()
        },
    );
    net.send(1, 2, "late");
    net.set_link(
        1,
        2,
        LinkFaultConfig {
            dup_prob: 1.0,
            ..Default::default()
        },
    );
    net.send(1, 2, "duplicate");
    assert_eq!(net.step(), [(1, 2, "duplicate"); 2]);
    let rest: Vec<_> = (0..5).flat_map(|_| net.step()).collect();
    assert_eq!(rest, [(1, 2, "late")]);
    assert_eq!(
        (net.stats.dropped, net.stats.reordered, net.stats.duplicated),
        (1, 1, 1)
    );
}

#[test]
fn deterministic_fault_schedule_excludes_crashed_and_paused_endpoints() {
    let mut rng = SeededRng::new(7);
    assert_eq!(rng.choose::<u32>(&[]), None);
    let mut replay = rng.clone();
    let mut net = SimNetwork::new(5);
    for id in 0..12 {
        let node = rng.choose(&[1, 2, 3]).unwrap();
        assert_eq!(replay.choose(&[1, 2, 3]), Some(node));
        net.pause_node(node, true);
        net.send(node, 4, id);
        net.send(4, node, id);
        net.pause_node(node, false);
        net.crash_node(node, true);
        net.send(node, 4, id);
        net.send(4, node, id);
        net.crash_node(node, false);
        net.send(node, 4, id);
        assert_eq!(net.step(), [(node, 4, id)]);
    }
}

#[test]
fn partial_replication_promotion_reports_exact_loss_range_and_fences_primary() {
    let mut sites = MultiSiteProfile::async_geo();
    sites.bridge.rtt_ms = 2;
    for event in 10..=14 {
        sites.write_primary(event);
    }
    sites.bridge.tick(2);
    assert_eq!(sites.bridge.bookmark.confirmed_offset, 0);
    sites.bridge.tick(2);
    sites.sync_replica();
    assert_eq!(sites.site_b.events, [10, 11]);
    assert_eq!(sites.bridge.bookmark.confirmed_offset, 11);
    assert_eq!(sites.bridge.bookmark.lag_events, 3);
    let digest = sites.source_digest();
    assert_eq!(sites.force_promotion(), (12, 14));
    assert!(sites.site_b.write_authority);
    assert_eq!(sites.site_b.fence_token, sites.site_a.fence_token);
    sites.write_primary(15);
    assert_eq!(sites.source_digest(), digest);
    assert_eq!(sites.bridge.pending, [12, 13, 14]);
}

#[test]
fn removing_a_leader_restricts_the_next_election_to_current_voters() {
    let mut sim = ClusterSim::new_three_node(9).unwrap();
    for _ in 0..80 {
        sim.tick_cluster();
        if sim.leader_id().is_some() {
            break;
        }
    }
    let removed = sim.leader_id().expect("leader after warmup ticks");
    let active: Vec<_> = (1..=3).filter(|id| *id != removed).collect();
    sim.begin_membership_joint_to(active.clone()).unwrap();
    sim.complete_membership_joint(active.clone()).unwrap();
    assert_eq!(sim.leader_id(), None);
    let vote = sim.nodes[&active[0]].raft.build_request_vote();
    let old = &mut sim.nodes.get_mut(&removed).unwrap().raft;
    assert!(!old.handle_request_vote(vote).vote_granted);
    old.start_election();
    old.become_leader();
    assert_eq!(sim.leader_id(), None);
    sim.votes_this_term.clear();
    for _ in 0..80 {
        sim.tick_cluster();
        if sim.leader_id().is_some() {
            break;
        }
    }
    assert!(active.contains(&sim.leader_id().expect("leader after shrink")));
    assert!(sim
        .votes_this_term
        .iter()
        .all(|((candidate, _), votes)| active.contains(candidate) && !votes.contains(&removed)));

    // A removed copy cannot turn one of two current voters into a quorum.
    for id in [removed, active[0]] {
        sim.nodes
            .get_mut(&id)
            .unwrap()
            .raft
            .push_applied_digest("state".into());
    }
    assert_eq!(sim.majority_committed_digest(), None);
    sim.nodes
        .get_mut(&active[1])
        .unwrap()
        .raft
        .push_applied_digest("state".into());
    assert_eq!(sim.majority_committed_digest().as_deref(), Some("state"));
}

#[test]
fn duplicate_copies_respect_the_link_delay() {
    let mut net = SimNetwork::new(1);
    net.set_link(
        1,
        2,
        LinkFaultConfig {
            delay_ticks: 2,
            dup_prob: 1.0,
            ..Default::default()
        },
    );
    net.send(1, 2, "delayed");
    assert!(net.step().is_empty());
    assert!(net.step().is_empty());
    assert_eq!(net.step(), [(1, 2, "delayed"); 2]);
    assert_eq!(net.stats.delayed, 1);
}
