//! Term-bound voting, durable election state, and election safety.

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

#[test]
fn duplicate_and_reordered_vote_responses_elect_at_most_one_majority_per_term() {
    let voters = vec![1, 2, 3];
    let mut one = RaftNode::new(1, voters.clone());
    let mut two = RaftNode::new(2, voters.clone());
    one.start_election();
    two.start_election();
    let term = one.current_term;
    assert_eq!(two.current_term, term);

    // Node 1 may collect its self-vote plus voter 3; node 2 only keeps its self-vote.
    one.handle_request_vote_response(grant(3, term));
    one.handle_request_vote_response(grant(3, term));
    one.handle_request_vote_response(grant(2, term));
    two.handle_request_vote_response(grant(2, term));

    assert_eq!(one.role, RaftRole::Leader);
    assert_eq!(two.role, RaftRole::Candidate);
}

#[test]
fn stale_term_and_unknown_voter_responses_are_ignored() {
    let mut candidate = RaftNode::new(2, vec![1, 2, 3]);
    candidate.start_election();
    let term = candidate.current_term;

    assert!(candidate
        .handle_request_vote_response(grant(3, term - 1))
        .is_none());
    assert!(candidate
        .handle_request_vote_response(grant(99, term))
        .is_none());
    assert_eq!(candidate.role, RaftRole::Candidate);

    candidate.handle_request_vote_response(grant(1, term));
    candidate.handle_request_vote_response(grant(3, term));
    assert_eq!(candidate.role, RaftRole::Leader);
}

#[test]
fn persisted_voting_state_survives_restart_and_enforces_single_vote() {
    let voters = vec![1, 2, 3];
    let mut follower = RaftNode::new(3, voters.clone());
    let req = RequestVote {
        term: 4,
        candidate_id: 1,
        last_log_index: 0,
        last_log_term: 0,
    };
    let resp = follower.handle_request_vote(req.clone());
    assert!(resp.vote_granted);
    assert!(follower.persist_due);

    let disk = follower.persisted_state();
    let mut restarted = RaftNode::new(3, voters);
    restarted.restore_persisted_state(disk);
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
