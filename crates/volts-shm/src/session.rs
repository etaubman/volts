//! Local peer binding for shared-memory handoffs (X12).
//!
//! Production handoffs require a verified [`LocalPeer`] (UID/PID/GID) and an
//! authorized [`HandoffScope`] (topic plus access operation) before ring I/O.

#[cfg(target_os = "linux")]
use std::os::unix::io::AsRawFd;
use std::os::unix::net::UnixStream;

#[cfg(target_os = "linux")]
use crate::ring::{RingError, ShmRing};

/// Credentials of a colocated process participating in a handoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LocalPeer {
    pub uid: u32,
    pub gid: u32,
    pub pid: i32,
}

impl LocalPeer {
    #[cfg(target_os = "linux")]
    pub fn current() -> Self {
        Self {
            uid: unsafe { libc::getuid() },
            gid: unsafe { libc::getgid() },
            pid: unsafe { libc::getpid() },
        }
    }
}

/// Topic and operation scope granted for one handoff.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandoffScope {
    pub topic: String,
    pub access: String,
}

/// Verified authorization bound to one local principal and scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizedPeer {
    pub peer: LocalPeer,
    pub principal: String,
    pub scope: HandoffScope,
    pub token: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionError {
    DeniedPeer,
    OutOfScopeTopic,
    OutOfScopeAccess,
}

/// Ring handoff gated on peer credentials and scope.
#[cfg(target_os = "linux")]
#[derive(Debug, Clone)]
pub struct HandoffSession {
    auth: AuthorizedPeer,
}

#[cfg(target_os = "linux")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandoffError {
    Session(SessionError),
    Ring(RingError),
}

#[cfg(target_os = "linux")]
impl HandoffSession {
    /// Bind a same-process handoff using the current UID/PID and named scope.
    pub fn bind_local(
        principal: impl Into<String>,
        topic: impl Into<String>,
        access: impl Into<String>,
    ) -> std::io::Result<Self> {
        let principal = principal.into();
        let topic = topic.into();
        let access = access.into();
        let peer = LocalPeer::current();
        let token = handoff_token(&peer, &principal, &topic, &access);
        Ok(Self {
            auth: AuthorizedPeer {
                peer,
                principal,
                scope: HandoffScope { topic, access },
                token,
            },
        })
    }

    pub fn authorized(&self) -> &AuthorizedPeer {
        &self.auth
    }

    pub fn verify(
        &self,
        observed: &LocalPeer,
        topic: &str,
        access: &str,
    ) -> Result<(), SessionError> {
        verify_handoff(&self.auth, observed, topic, access)
    }

    pub fn push(
        &self,
        ring: &mut ShmRing,
        observed: &LocalPeer,
        generation: u64,
        payload: &[u8],
    ) -> Result<u64, HandoffError> {
        self.verify(observed, &self.auth.scope.topic, &self.auth.scope.access)
            .map_err(HandoffError::Session)?;
        ring.push(generation, payload)
            .map_err(HandoffError::Ring)
    }

    pub fn pop(
        &self,
        ring: &mut ShmRing,
        observed: &LocalPeer,
        generation: u64,
    ) -> Result<Vec<u8>, HandoffError> {
        self.verify(observed, &self.auth.scope.topic, &self.auth.scope.access)
            .map_err(HandoffError::Session)?;
        ring.pop(generation).map_err(HandoffError::Ring)
    }
}

#[cfg(target_os = "linux")]
pub fn peer_credentials(stream: &UnixStream) -> std::io::Result<LocalPeer> {
    let fd = stream.as_raw_fd();
    let mut cred: libc::ucred = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    let ret = unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            &mut cred as *mut _ as *mut libc::c_void,
            &mut len,
        )
    };
    if ret != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(LocalPeer {
        pid: cred.pid,
        uid: cred.uid,
        gid: cred.gid,
    })
}

pub fn verify_handoff(
    auth: &AuthorizedPeer,
    observed: &LocalPeer,
    topic: &str,
    access: &str,
) -> Result<(), SessionError> {
    if auth.peer != *observed {
        return Err(SessionError::DeniedPeer);
    }
    if auth.scope.topic != topic {
        return Err(SessionError::OutOfScopeTopic);
    }
    if auth.scope.access != access {
        return Err(SessionError::OutOfScopeAccess);
    }
    Ok(())
}

fn handoff_token(peer: &LocalPeer, principal: &str, topic: &str, access: &str) -> u64 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    peer.uid.hash(&mut hasher);
    peer.pid.hash(&mut hasher);
    principal.hash(&mut hasher);
    topic.hash(&mut hasher);
    access.hash(&mut hasher);
    hasher.finish()
}

#[cfg(test)]
mod test_fixtures {
    //! Deterministic peer fixture for unit tests only — not linked in release builds.

    use super::*;

    pub fn local_peer_auth(principal: &str, seed: u64) -> std::io::Result<(u64, AuthorizedPeer)> {
        let _ = UnixStream::connect("/dev/null").ok();
        let peer = LocalPeer {
            uid: (seed & 0xFFFF_FFFF) as u32,
            gid: 0,
            pid: (seed >> 32) as i32,
        };
        let token = handoff_token(&peer, principal, "test-topic", "ingest");
        Ok((
            token,
            AuthorizedPeer {
                peer,
                principal: principal.into(),
                scope: HandoffScope {
                    topic: "test-topic".into(),
                    access: "ingest".into(),
                },
                token,
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::test_fixtures::local_peer_auth;

    #[test]
    fn fixture_token_matches_peer_record() {
        let (token, peer) = local_peer_auth("unit", 99).unwrap();
        assert_eq!(token, peer.token);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn unix_pair_reports_peer_credentials() {
        use std::os::unix::net::UnixListener;

        let dir = std::env::temp_dir().join(format!("volts-shm-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("sock");
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).unwrap();
        let client = UnixStream::connect(&path).unwrap();
        let (server, _) = listener.accept().unwrap();
        let expected = LocalPeer::current();
        let observed = peer_credentials(&server).unwrap();
        assert_eq!(expected.uid, observed.uid);
        assert_eq!(expected.pid, observed.pid);
        drop(client);
        let _ = std::fs::remove_dir_all(dir);
    }
}