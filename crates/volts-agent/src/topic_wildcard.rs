//! Topic grant wildcard matching (policy-style `prefix*` and exact), hardened for fuzz inputs.

use thiserror::Error;

const MAX_TOPIC_LEN: usize = 256;
const MAX_GRANT_LEN: usize = 256;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum TopicMatchError {
    #[error("topic too long")]
    TopicTooLong,
    #[error("grant too long")]
    GrantTooLong,
    #[error("invalid grant wildcard")]
    InvalidGrant,
}

/// Policy-compatible topic match: exact, `prefix*`, or `*`.
pub fn topic_grant_matches(grant: &str, topic: &str) -> Result<bool, TopicMatchError> {
    if grant.len() > MAX_GRANT_LEN {
        return Err(TopicMatchError::GrantTooLong);
    }
    if topic.len() > MAX_TOPIC_LEN {
        return Err(TopicMatchError::TopicTooLong);
    }
    if grant == "*" {
        return Ok(true);
    }
    if grant.ends_with('*') {
        let prefix = grant.trim_end_matches('*');
        if prefix.is_empty() {
            return Err(TopicMatchError::InvalidGrant);
        }
        if prefix.contains('*') {
            return Err(TopicMatchError::InvalidGrant);
        }
        return Ok(topic.starts_with(prefix));
    }
    if grant.contains('*') {
        return Err(TopicMatchError::InvalidGrant);
    }
    Ok(grant == topic)
}

/// Whether a subscription topic pattern is safe for agents (no `..` or NUL).
pub fn sanitize_topic_label(topic: &str) -> Result<&str, TopicMatchError> {
    if topic.len() > MAX_TOPIC_LEN {
        return Err(TopicMatchError::TopicTooLong);
    }
    if topic.bytes().any(|b| b == 0) {
        return Err(TopicMatchError::TopicTooLong);
    }
    if topic.contains("..") {
        return Err(TopicMatchError::InvalidGrant);
    }
    Ok(topic)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_star_matches() {
        assert!(topic_grant_matches("agent.*", "agent.copilot.query").unwrap());
        assert!(!topic_grant_matches("agent.*", "orders").unwrap());
    }
}
