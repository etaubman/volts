//! Term-bound voting, durable election state, and election safety.

use std::path::PathBuf;

use tempfile::tempdir;
use volts_raft::{
    AppendEntriesResponse, ClientRedirect, ClientWrite, RaftNode, RaftPersistedState, RaftRole,
    RequestVote, RequestVoteResponse,
};

fn grant(voter: u32, term: u64) -> RequestVoteResponse {
    RequestVoteResponse {
        term,
        vote_granted: true,
        voter_id: voter,
    }
}

fn ack(term: u64, match_index: u64) -> AppendEntriesResponse {
    AppendEntriesResponse {
        term,
        match_index,
        success: true,
    }
}

#[test]
fn duplicate_and_reordered_vote_responses_elect_at_most_one_majority_per_term() {
    let voters = vec![1, 2, 3, 4, 5];
    let mut one = RaftNode::new(1, voters.clone());
    let mut two = RaftNode::new(2, voters.clone());
    one.start_election();
    two.start_election();
    let term = one.current_term;
    assert_eq!(two.current_term, term);

    one.handle_request_vote_response_from(3, grant(3, term));
    one.handle_request_vote_response_from(3, grant(3, term));
    assert_eq!(
        one.role,
        RaftRole::Candidate,
        "duplicate grant must not reach majority by itself"
    );
    one.handle_request_vote_response_from(4, grant(4, term));
    one.handle_request_vote_response_from(5, grant(5, term));
    two.handle_request_vote_response_from(2, grant(2, term));

    assert_eq!(one.role, RaftRole::Leader);
    assert_eq!(two.role, RaftRole::Candidate);
}

#[test]
fn mismatched_transport_sender_is_rejected() {
    let mut candidate = RaftNode::new(1, vec![1, 2, 3]);
    candidate.start_election();
    let term = candidate.current_term;
    assert!(candidate
        .handle_request_vote_response_from(3, grant(2, term))
        .is_none());
    assert_eq!(candidate.role, RaftRole::Candidate);
}

#[test]
fn stale_term_and_unknown_voter_responses_are_ignored() {
    let mut candidate = RaftNode::new(2, vec![1, 2, 3]);
    candidate.start_election();
    let term = candidate.current_term;

    assert!(candidate
        .handle_request_vote_response_from(3, grant(3, term - 1))
        .is_none());
    assert!(candidate
        .handle_request_vote_response_from(99, grant(99, term))
        .is_none());
    assert_eq!(candidate.role, RaftRole::Candidate);

    candidate.handle_request_vote_response_from(1, grant(1, term));
    candidate.handle_request_vote_response_from(3, grant(3, term));
    assert_eq!(candidate.role, RaftRole::Leader);
}

#[test]
fn on_disk_voting_state_survives_restart_and_enforces_single_vote() {
    let dir = tempdir().unwrap();
    let path: PathBuf = dir.path().join("vote.json");
    let voters = vec![1, 2, 3];
    let mut follower = RaftNode::new(3, voters.clone());
    follower.set_vote_state_path(&path);
    let req = RequestVote {
        term: 4,
        candidate_id: 1,
        last_log_index: 0,
        last_log_term: 0,
    };
    let resp = follower.handle_request_vote(req.clone());
    assert!(resp.vote_granted);
    assert!(path.is_file(), "vote state must be persisted before return");

    let disk = RaftPersistedState::load(&path).unwrap();
    let mut restarted = RaftNode::new(3, voters);
    restarted.restore_persisted_state(disk);
    assert_eq!(restarted.role, RaftRole::Follower);
    assert_eq!(restarted.leader_id, None);
    assert_eq!(
        restarted.persisted_state(),
        RaftPersistedState {
            current_term: 4,
            voted_for: Some(1),
        }
    );

    let conflict = RequestVote {
        candidate_id: 2,
        ..req
    };
    assert!(
        !restarted.handle_request_vote(conflict).vote_granted,
        "restored voted_for must reject another candidate in the same term"
    );
}

#[test]
fn committed_retry_on_new_leader_returns_original_index_without_duplicate() {
    let voters = vec![1, 2, 3];
    let mut leader1 = RaftNode::new(1, voters.clone());
    leader1.start_election();
    leader1.become_leader();
    let req = ClientWrite {
        client_id: "c1".into(),
        idempotency_key: 42,
        payload: br#"{"digest":"X"}"#.to_vec(),
        observed_term: leader1.current_term,
        observed_leader_epoch: leader1.leader_epoch,
    };
    leader1.client_write(req.clone());
    let committed_idx = leader1.log.last_index();
    let term1 = leader1.current_term;

    let mut leader2 = RaftNode::new(2, voters);
    for _ in 0..4 {
        let ae = leader1.build_append(2);
        let resp = leader2.handle_append_entries(ae.clone());
        assert!(
            resp.success,
            "follower must accept leader1 replication; ae={ae:?} resp={resp:?}"
        );
        leader1.handle_append_response(2, resp);
    }
    leader1.handle_append_response(2, ack(term1, committed_idx));
    leader1.handle_append_response(3, ack(term1, committed_idx));
    assert_eq!(
        leader1.client_write(req.clone()),
        ClientRedirect::Ok {
            log_index: committed_idx,
            term: term1
        }
    );
    assert_eq!(leader1.committed_digest_chain(), ["X"]);
    let _ = leader2.handle_append_entries(leader1.build_append(2));
    assert_eq!(leader2.commit_index, committed_idx);
    assert_eq!(leader2.committed_digest_chain(), ["X"]);

    leader2.start_election();
    leader2.become_leader();
    assert_eq!(leader2.current_term, 2);
    let last_before = leader2.log.last_index();
    let retry = ClientWrite {
        observed_term: leader2.current_term,
        observed_leader_epoch: leader2.leader_epoch,
        ..req
    };
    match leader2.client_write(retry) {
        ClientRedirect::Ok { log_index, .. } => assert_eq!(log_index, committed_idx),
        other => panic!("expected idempotent ok, got {other:?}"),
    }
    assert_eq!(leader2.log.last_index(), last_before);
    assert_eq!(leader2.committed_digest_chain(), ["X"]);
}

#[test]
fn retry_stays_unacknowledged_across_leader_change_until_quorum_commits() {
    let voters = vec![1, 2, 3];
    let mut leader = RaftNode::new(1, voters.clone());
    leader.start_election();
    leader.become_leader();
    let req = ClientWrite {
        client_id: "c1".into(),
        idempotency_key: 42,
        payload: br#"{"digest":"after-failover"}"#.to_vec(),
        observed_term: leader.current_term,
        observed_leader_epoch: leader.leader_epoch,
    };
    assert!(matches!(
        leader.client_write(req.clone()),
        ClientRedirect::NotLeader { .. }
    ));

    leader.step_down(leader.current_term + 1);
    leader.start_election();
    leader.become_leader();
    let retry = ClientWrite {
        observed_term: leader.current_term,
        observed_leader_epoch: leader.leader_epoch,
        ..req.clone()
    };
    assert!(
        matches!(
            leader.client_write(retry.clone()),
            ClientRedirect::NotLeader { .. }
        ),
        "retry after leader change must stay pending without quorum"
    );

    leader.handle_append_response(
        2,
        AppendEntriesResponse {
            term: leader.current_term,
            success: true,
            match_index: leader.log.last_index(),
        },
    );
    leader.handle_append_response(
        3,
        AppendEntriesResponse {
            term: leader.current_term,
            success: true,
            match_index: leader.log.last_index(),
        },
    );
    assert!(matches!(
        leader.client_write(retry),
        ClientRedirect::Ok { .. }
    ));
}

#[test]
fn vote_state_is_written_synchronously_without_manual_flush() {
    let dir = tempdir().unwrap();
    let path: PathBuf = dir.path().join("vote.json");
    let mut node = RaftNode::new(2, vec![1, 2, 3]);
    node.set_vote_state_path(&path);
    assert!(node.start_election());
    assert!(path.is_file());
    assert_eq!(
        RaftPersistedState::load(&path).unwrap(),
        RaftPersistedState {
            current_term: 1,
            voted_for: Some(2),
        }
    );
}

#[test]
fn unwritable_vote_state_path_fails_closed_on_grant_and_election() {
    let dir = tempdir().unwrap();
    // A regular file cannot be a parent directory, even on a privileged runner.
    let parent = dir.path().join("blocked");
    std::fs::write(&parent, b"sentinel").unwrap();
    let path = parent.join("vote.json");
    let mut voter = RaftNode::new(2, vec![1, 2, 3]);
    voter.set_vote_state_path(&path);
    let resp = voter.handle_request_vote(RequestVote {
        term: 3,
        candidate_id: 1,
        last_log_index: 0,
        last_log_term: 0,
    });
    assert!(!resp.vote_granted);
    assert_eq!(voter.voted_for, None);
    assert!(!path.exists());

    let mut candidate = RaftNode::new(1, vec![1, 2, 3]);
    candidate.set_vote_state_path(&path);
    assert!(!candidate.start_election());
    assert_eq!(candidate.role, RaftRole::Follower);
    assert_eq!(candidate.current_term, 0);

    assert!(!path.exists());
    assert_eq!(std::fs::read(parent).unwrap(), b"sentinel");
}

#[test]
fn uncommitted_replicated_proposal_seeded_on_new_leader_without_duplicate() {
    let voters = vec![1, 2, 3];
    let mut leader1 = RaftNode::new(1, voters.clone());
    leader1.start_election();
    leader1.become_leader();
    let req = ClientWrite {
        client_id: "c1".into(),
        idempotency_key: 42,
        payload: br#"{"digest":"Y"}"#.to_vec(),
        observed_term: leader1.current_term,
        observed_leader_epoch: leader1.leader_epoch,
    };
    assert!(matches!(
        leader1.client_write(req.clone()),
        ClientRedirect::NotLeader { .. }
    ));
    let pending_idx = leader1.log.last_index();
    assert!(leader1.commit_index < pending_idx);

    let mut node2 = RaftNode::new(2, voters);
    for _ in 0..4 {
        let ae = leader1.build_append(2);
        let resp = node2.handle_append_entries(ae);
        assert!(resp.success);
    }
    assert!(
        node2.commit_index < pending_idx,
        "replication to one follower must not commit without quorum"
    );
    assert!(leader1.commit_index < pending_idx);
    assert!(node2.log.term_at(pending_idx).is_some());

    assert!(node2.start_election());
    node2.become_leader();
    let last_before = node2.log.last_index();
    let retry = ClientWrite {
        observed_term: node2.current_term,
        observed_leader_epoch: node2.leader_epoch,
        ..req
    };
    assert!(matches!(
        node2.client_write(retry.clone()),
        ClientRedirect::NotLeader { .. }
    ));
    assert_eq!(node2.log.last_index(), last_before);

    let replicated = node2.log.last_index();
    node2.handle_append_response(1, ack(node2.current_term, replicated));
    node2.handle_append_response(3, ack(node2.current_term, replicated));
    match node2.client_write(retry) {
        ClientRedirect::Ok { log_index, .. } => assert_eq!(log_index, pending_idx),
        other => panic!("expected ok after quorum, got {other:?}"),
    }
    assert_eq!(node2.committed_digest_chain(), ["Y"]);
}

#[test]
fn wrong_candidate_grant_after_prior_vote_is_rejected() {
    let mut voter = RaftNode::new(2, vec![1, 2, 3]);
    voter.handle_request_vote(RequestVote {
        term: 5,
        candidate_id: 1,
        last_log_index: 0,
        last_log_term: 0,
    });
    let second = voter.handle_request_vote(RequestVote {
        term: 5,
        candidate_id: 3,
        last_log_index: 0,
        last_log_term: 0,
    });
    assert!(!second.vote_granted);
    assert_eq!(voter.voted_for, Some(1));
}
