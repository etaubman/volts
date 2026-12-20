//! Regression: leader must not commit without follower quorum.

use volts_raft::{AppendEntriesResponse, ClientRedirect, ClientWrite, RaftNode};

#[test]
fn withhold_followers_blocks_commit_and_idempotent_retry() {
    let voters = vec![1, 2, 3];
    let mut leader = RaftNode::new(1, voters.clone());
    leader.start_election();
    leader.become_leader();
    let req = ClientWrite {
        client_id: "c1".into(),
        idempotency_key: 99,
        payload: br#"{"digest":"d1"}"#.to_vec(),
        observed_term: leader.current_term,
        observed_leader_epoch: leader.leader_epoch,
    };

    let before_commit = leader.commit_index;
    let r1 = leader.client_write(req.clone());
    assert!(
        matches!(r1, ClientRedirect::NotLeader { .. }),
        "write must not commit without replication: {r1:?}"
    );
    assert_eq!(leader.commit_index, before_commit);

    let _retry = leader.client_write(req);
    assert_eq!(
        leader.commit_index, before_commit,
        "idempotent retry must not advance commit without quorum"
    );

    leader.handle_append_response(
        2,
        AppendEntriesResponse {
            term: leader.current_term,
            success: true,
            match_index: leader.log.last_index(),
        },
    );
    assert!(
        leader.commit_index > before_commit,
        "single follower replication should advance commit"
    );
}
