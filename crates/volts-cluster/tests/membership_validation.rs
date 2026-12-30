use volts_cluster::persist::{ClusterMetadataStore, CLUSTER_METADATA_FILE};
use volts_cluster::{ClusterMetadata, ClusterSim};

#[test]
fn complete_outside_joint_phase_is_rejected() {
    let mut sim = ClusterSim::new_three_node(1).unwrap();
    let err = sim.complete_membership_joint(vec![1, 2, 3]).unwrap_err();
    assert!(err.to_string().contains("joint"));
}

#[test]
fn complete_with_mismatched_voters_is_rejected() {
    let mut sim = ClusterSim::new_three_node(2).unwrap();
    sim.begin_membership_joint_to(vec![1, 2, 3]).unwrap();
    let err = sim.complete_membership_joint(vec![1, 3]).unwrap_err();
    assert!(err.to_string().contains("transition_target"));
    let ClusterMetadata::V2(meta) = &sim.metadata else {
        panic!()
    };
    assert!(meta.joint_voters.is_some());
}

#[test]
fn complete_empty_voter_set_is_rejected() {
    let mut sim = ClusterSim::new_three_node(3).unwrap();
    sim.begin_membership_joint_to(vec![1, 2, 3]).unwrap();
    let err = sim.complete_membership_joint(vec![]).unwrap_err();
    assert!(err.to_string().contains("empty"));
}

#[test]
fn begin_empty_target_is_rejected() {
    let mut sim = ClusterSim::new_three_node(4).unwrap();
    let err = sim.begin_membership_joint_to(vec![]).unwrap_err();
    assert!(err.to_string().contains("empty"));
}

#[test]
fn metadata_persist_failure_leaves_joint_state_unchanged() {
    let mut sim = ClusterSim::new_three_node(5).unwrap();
    sim.begin_membership_joint_to(vec![1, 2, 4]).unwrap();
    let joint = sim.metadata.clone();
    // A directory at the atomic writer's scratch path blocks File::create
    // even as root. Block every node so the first write fails in any map order.
    let stores: Vec<_> = sim
        .nodes
        .values()
        .map(|node| {
            let dir = node.partition_dir.path();
            let scratch = dir.join(format!(".{CLUSTER_METADATA_FILE}.tmp"));
            std::fs::create_dir(&scratch).unwrap();
            (
                ClusterMetadataStore::new(dir.join(CLUSTER_METADATA_FILE)),
                scratch,
            )
        })
        .collect();
    let err = sim.complete_membership_joint(vec![1, 2, 4]).unwrap_err();
    assert!(err.is::<std::io::Error>(), "{err:?}");
    assert_eq!(sim.metadata, joint);
    for (store, scratch) in &stores {
        assert_eq!(store.load().unwrap(), joint);
        std::fs::remove_dir(scratch).unwrap();
    }
    let ClusterMetadata::V2(meta) = &sim.metadata else {
        panic!()
    };
    assert!(meta.joint_voters.is_some());
    assert_eq!(
        meta.transition_target.as_deref(),
        Some([1, 2, 4].as_slice())
    );
    sim.complete_membership_joint(vec![1, 2, 4]).unwrap();
    assert_ne!(sim.metadata, joint);
    for (store, _) in stores {
        assert_eq!(store.load().unwrap(), sim.metadata);
    }
}
