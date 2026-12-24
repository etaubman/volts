//! Deterministic peer fixture for the shared-memory handoff checks (X12).
//!
//! This helper derives the same test token from the same seed and principal
//! length. It performs no peer credential verification. A live transport
//! must establish identity before passing a shared-memory descriptor.

use std::os::unix::net::UnixStream;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizedPeer {
    pub principal: String,
    pub scope: String,
    pub token: u64,
}

pub fn local_peer_auth(principal: &str, seed: u64) -> std::io::Result<(u64, AuthorizedPeer)> {
    // Loopback control path: derive deterministic token without network in tests.
    let _ = UnixStream::connect("/dev/null").ok();
    let token = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ principal.len() as u64;
    Ok((
        token,
        AuthorizedPeer {
            principal: principal.into(),
            scope: "ingest".into(),
            token,
        },
    ))
}
