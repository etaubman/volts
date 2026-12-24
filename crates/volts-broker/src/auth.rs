//! Live session authentication and revocation.
//!
//! The first configured principal set enables bearer authentication in
//! `HELLO`. Every publish and subscription checks the current [`LiveAuth`]
//! policy. Each broker owns its own policy and revocations.
//!
//! [`AuthHub::change`] persists the candidate revision when a data directory
//! is configured, publishes it to the sessions and waits up to [`ENFORCE_WAIT`].
//! A session closes if its credential is invalid. If only a topic grant was
//! removed, it drops the affected subscription and reports `AUTH_REVOKED`.
//! Check `enforced` and `sessionsPending` in the response. A revision can be
//! active for new requests while some sessions still need to process it.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::{Mutex, RwLock};
use serde_json::{json, Value};
use tokio::sync::{watch, Notify};
use volts_policy::{Credential, Denial, LiveAuth, PrincipalSpec};

use crate::metrics::Counters;
use crate::service_state::ServiceState;

const STATE_FILE: &str = "auth_state.json";

/// Bearer token for the admin listener. Never printed; compared by digest.
#[derive(Clone)]
pub struct AdminToken {
    token: Arc<str>,
    digest: [u8; 32],
}

impl std::fmt::Debug for AdminToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AdminToken(<redacted>)")
    }
}

impl AdminToken {
    /// Trim surrounding whitespace. A blank value yields `None`, which leaves
    /// the admin routes open if used directly as the configured token.
    pub fn new(token: &str) -> Option<Self> {
        let token = token.trim();
        (!token.is_empty()).then(|| Self {
            token: token.into(),
            digest: digest(token),
        })
    }

    /// Whether an `Authorization` header value carries this token. Compares fixed-size
    /// digests without early exit, so timing does not reveal a matching prefix.
    pub fn accepts(&self, authorization: Option<&str>) -> bool {
        let Some(presented) = authorization.and_then(|h| h.strip_prefix("Bearer ")) else {
            return false;
        };
        let other = digest(presented.trim());
        self.digest
            .iter()
            .zip(other.iter())
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            == 0
    }

    /// Construct an outbound bearer header. Its value contains the secret.
    pub fn authorization(&self) -> String {
        format!("Bearer {}", self.token)
    }
}

fn digest(token: &str) -> [u8; 32] {
    use sha2::Digest;
    sha2::Sha256::digest(token.as_bytes()).into()
}
/// How long an admin change waits for every live session to apply it.
pub const ENFORCE_WAIT: Duration = Duration::from_secs(2);

/// One live session's view of auth: the revision it has applied.
#[derive(Debug, Default)]
pub struct SessionAuth {
    seen: AtomicU64,
    principal: Mutex<Option<String>>,
}

impl SessionAuth {
    pub fn set_principal(&self, principal: Option<String>) {
        *self.principal.lock() = principal;
    }
}

/// Broker-local credentials and the progress of live sessions through policy
/// revisions. The watch channel carries the latest revision. Each session
/// reports how far it has enforced the policy via [`Self::applied`].
pub struct AuthHub {
    live: RwLock<LiveAuth>,
    required: AtomicBool,
    revision: watch::Sender<u64>,
    sessions: Mutex<HashMap<String, Arc<SessionAuth>>>,
    enforced: Notify,
    changes: tokio::sync::Mutex<()>,
    path: Option<PathBuf>,
    counters: Arc<Counters>,
    service: Arc<ServiceState>,
    /// Auth file the principals are synced from on reload.
    file: Option<PathBuf>,
    file_stamp: Mutex<Option<std::time::SystemTime>>,
}

impl AuthHub {
    /// Persisted state wins over `seed` (the auth file only seeds a fresh data dir, so a
    /// restart never resurrects a revoked token).
    pub fn open(
        data_dir: Option<&Path>,
        seed: Option<Vec<PrincipalSpec>>,
        counters: Arc<Counters>,
        service: Arc<ServiceState>,
    ) -> Result<Self, String> {
        let path = data_dir.map(|d| d.join(STATE_FILE));
        let (live, changed) = match &path {
            Some(p) if p.exists() => {
                let bytes = std::fs::read(p).map_err(|e| format!("{}: {e}", p.display()))?;
                let mut live: LiveAuth = serde_json::from_slice(&bytes)
                    .map_err(|e| format!("{}: invalid auth state ({e})", p.display()))?;
                let before = live.revision();
                if let Some(specs) = seed {
                    live.sync_principals(specs)?;
                }
                let changed = live.revision() != before;
                (live, changed)
            }
            _ => match seed {
                Some(specs) => (LiveAuth::from_principals(specs)?, true),
                None => (LiveAuth::default(), false),
            },
        };
        if let Some(p) = &path {
            if changed && live.required() {
                persist(p, &live).map_err(|e| format!("{}: {e}", p.display()))?;
            }
        }
        Ok(Self {
            required: AtomicBool::new(live.required()),
            revision: watch::channel(live.revision()).0,
            live: RwLock::new(live),
            sessions: Mutex::new(HashMap::new()),
            enforced: Notify::new(),
            changes: tokio::sync::Mutex::new(()),
            path,
            counters,
            service,
            file: None,
            file_stamp: Mutex::new(None),
        })
    }

    /// Sync principals from `file` on [`AuthHub::reload_file`].
    pub fn with_file(mut self, file: Option<PathBuf>) -> Self {
        *self.file_stamp.get_mut() = file.as_deref().and_then(modified);
        self.file = file;
        self
    }

    pub fn file(&self) -> Option<&Path> {
        self.file.as_deref()
    }

    /// Re-read the auth file and apply it as one change: sessions on tokens it still
    /// lists stay connected; tokens and principals it dropped are revoked live.
    pub async fn reload_file(&self) -> Result<Value, String> {
        let Some(file) = self.file.clone() else {
            return Err("no auth file configured".into());
        };
        let stamp = modified(&file);
        let bytes = tokio::fs::read(&file)
            .await
            .map_err(|e| format!("{}: {}", file.display(), e.kind()))?;
        let specs = volts_policy::parse_auth_file(&bytes)
            .map_err(|e| format!("{}: {e}", file.display()))?;
        *self.file_stamp.lock() = stamp;
        let mut probe = self.live.read().clone();
        let before = probe.revision();
        if probe.sync_principals(specs.clone())? == before {
            return Ok(json!({"changed": false, "revision": before}));
        }
        let ids: Vec<&str> = specs.iter().map(|s| s.id.as_str()).collect();
        let detail = json!({"file": file.display().to_string(), "principals": ids});
        let mut out = self
            .change("auth.file_reloaded", detail, move |live| {
                live.sync_principals(specs)
            })
            .await?;
        out["changed"] = json!(true);
        Ok(out)
    }

    /// [`AuthHub::reload_file`] when the file's modification time moved.
    pub async fn reload_file_if_changed(&self) -> Option<Result<Value, String>> {
        let file = self.file.as_deref()?;
        let now = modified(file);
        if now == *self.file_stamp.lock() {
            return None;
        }
        let result = self.reload_file().await;
        if let Err(e) = &result {
            *self.file_stamp.lock() = now;
            tracing::warn!(error = %e, "auth file reload failed; keeping the current principals");
        }
        Some(result)
    }

    pub fn required(&self) -> bool {
        self.required.load(Ordering::Acquire)
    }

    pub fn revision(&self) -> u64 {
        *self.revision.borrow()
    }

    pub fn authenticate(&self, token: Option<&str>) -> Result<Credential, Denial> {
        self.live.read().authenticate(token)
    }

    /// Whether a session holding `cred` (`None`: anonymous) may still be connected.
    pub fn check_session(&self, cred: Option<&Credential>) -> Result<(), Denial> {
        let live = self.live.read();
        if !live.required() {
            return Ok(());
        }
        live.check(cred.ok_or(Denial::MissingToken)?)
    }

    pub fn authorize(
        &self,
        cred: Option<&Credential>,
        action: volts_policy::Action,
        topic: &str,
    ) -> Result<(), Denial> {
        if !self.required() {
            return Ok(());
        }
        let live = self.live.read();
        if !live.required() {
            return Ok(());
        }
        live.authorize(cred.ok_or(Denial::MissingToken)?, action, topic)
    }

    /// Register before processing the handshake so policy changes cannot pass
    /// unobserved during authentication. Pair this with [`Self::unregister`] on exit.
    pub fn register(&self, session_id: &str) -> (Arc<SessionAuth>, watch::Receiver<u64>) {
        let rx = self.revision.subscribe();
        let slot = Arc::new(SessionAuth::default());
        slot.seen.store(*rx.borrow(), Ordering::Release);
        self.sessions
            .lock()
            .insert(session_id.to_string(), slot.clone());
        (slot, rx)
    }

    pub fn unregister(&self, session_id: &str) {
        self.sessions.lock().remove(session_id);
        self.enforced.notify_waiters();
    }

    /// A session has applied `revision`.
    pub fn applied(&self, slot: &SessionAuth, revision: u64) {
        slot.seen.fetch_max(revision, Ordering::AcqRel);
        self.enforced.notify_waiters();
    }

    /// Structured audit record plus a log line.
    pub fn audit(&self, actor: &str, action: &str, reason: &str, detail: &Value) {
        tracing::warn!(target: "volts_broker::auth", actor, action, reason, %detail, "auth");
        if let Ok(mut log) = self.service.audit.lock() {
            log.append(self.revision(), actor, action, reason, &detail.to_string());
        }
    }

    /// Serialize policy edits and publish a revision only after any required
    /// persistence succeeds. A timeout waiting for sessions leaves the new
    /// revision active and returns the outstanding count in `sessionsPending`.
    pub async fn change(
        &self,
        action: &str,
        detail: Value,
        apply: impl FnOnce(&mut LiveAuth) -> Result<u64, String>,
    ) -> Result<Value, String> {
        let _serial = self.changes.lock().await;
        let mut next = self.live.read().clone();
        let revision = apply(&mut next)?;
        if let Some(path) = self.path.clone() {
            let snapshot = next.clone();
            tokio::task::spawn_blocking(move || persist(&path, &snapshot))
                .await
                .map_err(|e| e.to_string())?
                .map_err(|e| format!("persist auth state: {e}"))?;
        }
        let auth = &self.counters.auth;
        let (subs_before, sessions_before) = (
            auth.subscriptions_revoked.load(Ordering::Relaxed),
            auth.sessions_revoked.load(Ordering::Relaxed),
        );
        self.required.store(next.required(), Ordering::Release);
        *self.live.write() = next;
        auth.revisions.fetch_add(1, Ordering::Relaxed);
        self.revision.send_replace(revision);
        self.audit("admin", action, "auth_revision", &detail);

        let started = tokio::time::Instant::now();
        let deadline = started + ENFORCE_WAIT;
        let (checked, pending) = loop {
            // Register before counting. Otherwise the last session could
            // report progress between the count and the start of the wait,
            // leaving the administrator blocked until the deadline.
            let notified = self.enforced.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let (checked, pending) = {
                let sessions = self.sessions.lock();
                let pending = sessions
                    .values()
                    .filter(|s| s.seen.load(Ordering::Acquire) < revision)
                    .count();
                (sessions.len(), pending)
            };
            if pending == 0 || tokio::time::Instant::now() >= deadline {
                break (checked, pending);
            }
            let _ = tokio::time::timeout_at(deadline, notified).await;
        };
        Ok(json!({
            "revision": revision,
            "enforced": pending == 0,
            "sessionsChecked": checked,
            "sessionsPending": pending,
            "subscriptionsRevoked": auth.subscriptions_revoked.load(Ordering::Relaxed) - subs_before,
            "sessionsRevoked": auth.sessions_revoked.load(Ordering::Relaxed) - sessions_before,
            "enforceMicros": started.elapsed().as_micros() as u64,
        }))
    }

    pub fn status(&self) -> Value {
        let mut out = self.live.read().describe();
        let sessions: Vec<Value> = self
            .sessions
            .lock()
            .iter()
            .map(|(id, s)| {
                json!({
                    "sessionId": id,
                    "principal": *s.principal.lock(),
                    "appliedRevision": s.seen.load(Ordering::Acquire),
                })
            })
            .collect();
        out["sessions"] = Value::Array(sessions);
        out["counters"] = serde_json::to_value(self.counters.auth.snapshot()).unwrap_or_default();
        out
    }
}

fn modified(path: &Path) -> Option<std::time::SystemTime> {
    std::fs::metadata(path).and_then(|m| m.modified()).ok()
}

fn persist(path: &Path, live: &LiveAuth) -> std::io::Result<()> {
    let tmp = path.with_extension("json.tmp");
    let bytes = serde_json::to_vec_pretty(live).map_err(std::io::Error::other)?;
    {
        let mut f = std::fs::File::create(&tmp)?;
        std::io::Write::write_all(&mut f, &bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    // Directories cannot be opened as files on Windows; there the rename is the barrier.
    #[cfg(unix)]
    if let Some(dir) = path.parent() {
        std::fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}
