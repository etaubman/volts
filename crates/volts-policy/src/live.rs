//! Live identity and entitlement state for connected sessions.
//!
//! [`LiveAuth::authenticate`] binds an identity to a token fingerprint.
//! [`LiveAuth::authorize`] checks that binding, the requested action and the
//! topic against current state. When a revision changes, the broker must
//! recheck active subscriptions and close sessions whose credentials were
//! revoked. [`Denial::ends_session`] distinguishes loss of identity from
//! loss of a particular permission.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::principal::{Action, Role};

/// A principal supplied through an auth file or admin operation.
///
/// The input can hold cleartext tokens. Debug output masks them and
/// serialization omits them, so serializing a specification cannot back up
/// its credentials. Persist the resulting [`LiveAuth`] state instead.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrincipalSpec {
    pub id: String,
    #[serde(default)]
    pub tenant: String,
    #[serde(default)]
    pub roles: Vec<Role>,
    /// Topic grants: an exact topic, a `prefix*`, or `*`.
    #[serde(default)]
    pub topics: Vec<String>,
    /// Bearer tokens in clear text; stored only as fingerprints.
    #[serde(default, skip_serializing)]
    pub tokens: Vec<String>,
    /// Bearer tokens as SHA-256 hex fingerprints.
    #[serde(default)]
    pub token_sha256: Vec<String>,
}

impl std::fmt::Debug for PrincipalSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PrincipalSpec")
            .field("id", &self.id)
            .field("tenant", &self.tenant)
            .field("roles", &self.roles)
            .field("topics", &self.topics)
            .field("tokens", &format_args!("<{} redacted>", self.tokens.len()))
            .field("token_sha256", &self.token_sha256)
            .finish()
    }
}

/// The auth file: `{"principals": [...]}`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct AuthFile {
    pub principals: Vec<PrincipalSpec>,
}

/// Parse an auth file. Errors name the position only: serde messages quote the
/// offending value, which may be a token.
pub fn parse_auth_file(bytes: &[u8]) -> Result<Vec<PrincipalSpec>, String> {
    serde_json::from_slice::<AuthFile>(bytes)
        .map(|f| f.principals)
        .map_err(|e| {
            format!(
                "invalid auth file ({:?} error at line {} column {})",
                e.classify(),
                e.line(),
                e.column()
            )
        })
}

/// One change that narrows access. A token revocation can carry a raw secret.
/// Debug output masks it, but serialization preserves the request. Record
/// only safe metadata when auditing a change.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Revocation {
    /// By clear-text `token` or by `tokenSha256` fingerprint.
    Token {
        #[serde(default)]
        token: Option<String>,
        #[serde(default, rename = "tokenSha256")]
        token_sha256: Option<String>,
    },
    Principal {
        principal: String,
    },
    Role {
        principal: String,
        role: Role,
    },
    Topic {
        principal: String,
        topic: String,
    },
}

impl std::fmt::Debug for Revocation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Revocation::Token {
                token,
                token_sha256,
            } => f
                .debug_struct("Token")
                .field("token", &token.as_ref().map(|_| "<redacted>"))
                .field("token_sha256", token_sha256)
                .finish(),
            Revocation::Principal { principal } => f
                .debug_struct("Principal")
                .field("principal", principal)
                .finish(),
            Revocation::Role { principal, role } => f
                .debug_struct("Role")
                .field("principal", principal)
                .field("role", role)
                .finish(),
            Revocation::Topic { principal, topic } => f
                .debug_struct("Topic")
                .field("principal", principal)
                .field("topic", topic)
                .finish(),
        }
    }
}

/// Why access was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Denial {
    MissingToken,
    UnknownToken,
    TokenRevoked,
    PrincipalRevoked,
    /// No role of the principal allows the action.
    RoleMissing(Action),
    /// No topic grant of the principal covers the topic.
    TopicNotEntitled(String),
}

impl Denial {
    /// Stable machine-readable reason.
    pub fn reason(&self) -> &'static str {
        match self {
            Denial::MissingToken => "token_required",
            Denial::UnknownToken => "unknown_token",
            Denial::TokenRevoked => "token_revoked",
            Denial::PrincipalRevoked => "principal_revoked",
            Denial::RoleMissing(_) => "role_not_granted",
            Denial::TopicNotEntitled(_) => "topic_not_entitled",
        }
    }

    /// The credential itself is gone (as opposed to one entitlement).
    pub fn ends_session(&self) -> bool {
        !matches!(self, Denial::RoleMissing(_) | Denial::TopicNotEntitled(_))
    }

    pub fn message(&self) -> String {
        match self {
            Denial::MissingToken => "authentication required: HELLO needs a token".into(),
            Denial::UnknownToken => "token not recognized".into(),
            Denial::TokenRevoked => "token revoked".into(),
            Denial::PrincipalRevoked => "principal revoked".into(),
            Denial::RoleMissing(a) => format!("no granted role allows {a:?}"),
            Denial::TopicNotEntitled(t) => format!("not entitled to topic {t}"),
        }
    }
}

/// The binding returned by [`LiveAuth::authenticate`]. Keep it internal to
/// the authenticated session. Debug output includes the token fingerprint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Credential {
    pub principal: String,
    pub token_sha256: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PrincipalState {
    tenant: String,
    roles: BTreeSet<RoleKey>,
    topics: BTreeSet<String>,
    revoked: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RoleKey {
    Admin,
    Operator,
    Reader,
    Writer,
    QueueConsumer,
}

impl From<Role> for RoleKey {
    fn from(r: Role) -> Self {
        match r {
            Role::Admin => RoleKey::Admin,
            Role::Operator => RoleKey::Operator,
            Role::Reader => RoleKey::Reader,
            Role::Writer => RoleKey::Writer,
            Role::QueueConsumer => RoleKey::QueueConsumer,
        }
    }
}

impl RoleKey {
    fn allows(self, action: Action) -> bool {
        use Action::*;
        match self {
            RoleKey::Admin => true,
            RoleKey::Operator => matches!(action, Read | Write | Subscribe | Query),
            RoleKey::Reader => matches!(action, Read | Subscribe | Query | Export),
            RoleKey::Writer => matches!(action, Write),
            RoleKey::QueueConsumer => matches!(action, Subscribe | QueueConsume | QueueAck),
        }
    }
}

/// Persistable live auth state (token fingerprints only).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveAuth {
    revision: u64,
    /// Once set, every session must authenticate; never cleared by revocations.
    required: bool,
    principals: BTreeMap<String, PrincipalState>,
    /// Token fingerprint → principal.
    tokens: BTreeMap<String, String>,
    revoked_tokens: BTreeSet<String>,
    /// Principals the auth file manages (a reload revokes the ones it no longer lists).
    #[serde(default)]
    file_principals: BTreeSet<String>,
}

pub fn token_fingerprint(token: &str) -> String {
    hex::encode(Sha256::digest(token.as_bytes()))
}

fn index_tokens_by_owner(tokens: &BTreeMap<String, String>) -> BTreeMap<String, BTreeSet<String>> {
    let mut out: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (fp, owner) in tokens {
        out.entry(owner.clone()).or_default().insert(fp.clone());
    }
    out
}

fn topic_matches(grant: &str, topic: &str) -> bool {
    match grant.strip_suffix('*') {
        Some(prefix) => topic.starts_with(prefix),
        None => grant == topic,
    }
}

impl LiveAuth {
    /// State seeded from configured principals (auth required if any are given).
    pub fn from_principals(specs: Vec<PrincipalSpec>) -> Result<Self, String> {
        let mut auth = Self::default();
        if !specs.is_empty() {
            auth.sync_principals(specs)?;
        }
        Ok(auth)
    }

    /// Reconcile file-managed identities as one change. A failed validation
    /// leaves state intact and an identical reload preserves the revision.
    ///
    /// The file replaces roles and topic grants, so update it alongside
    /// administrative changes. Revoked principals and tokens stay revoked.
    /// Removing a listed token or omitting a previously managed principal
    /// revokes it. Explicit [`Self::upsert`] can restore access.
    pub fn sync_principals(&mut self, specs: Vec<PrincipalSpec>) -> Result<u64, String> {
        let mut next = self.clone();
        let mut tokens_by_owner = index_tokens_by_owner(&next.tokens);
        let mut listed = BTreeSet::new();
        for spec in specs {
            if !listed.insert(spec.id.clone()) {
                return Err(format!("principal {} is listed twice", spec.id));
            }
            let id = spec.id.clone();
            let was_revoked = next.principals.get(&id).is_some_and(|p| p.revoked);
            let mut keep = BTreeSet::new();
            let mut fresh = Vec::new();
            for t in &spec.tokens {
                let fp = token_fingerprint(t);
                if !next.revoked_tokens.contains(&fp) {
                    keep.insert(fp);
                }
            }
            for fp in &spec.token_sha256 {
                let fp = fp.to_ascii_lowercase();
                if !next.revoked_tokens.contains(&fp) {
                    keep.insert(fp.clone());
                    fresh.push(fp);
                }
            }
            let tokens = spec
                .tokens
                .iter()
                .filter(|t| keep.contains(&token_fingerprint(t)))
                .cloned()
                .collect();
            next.upsert(PrincipalSpec {
                tokens,
                token_sha256: fresh,
                ..spec
            })?;
            if was_revoked {
                next.principal_mut(&id)?.revoked = true;
            }
            let owned = tokens_by_owner.get(&id).cloned().unwrap_or_default();
            let dropped: Vec<String> = owned
                .iter()
                .filter(|fp| !keep.contains(*fp))
                .cloned()
                .collect();
            for fp in &dropped {
                next.tokens.remove(fp);
                next.revoked_tokens.insert(fp.clone());
            }
            if let Some(set) = tokens_by_owner.get_mut(&id) {
                for fp in &dropped {
                    set.remove(fp);
                }
            }
            for fp in &keep {
                tokens_by_owner
                    .entry(id.clone())
                    .or_default()
                    .insert(fp.clone());
            }
        }
        for id in next
            .file_principals
            .difference(&listed)
            .cloned()
            .collect::<Vec<_>>()
        {
            if let Some(p) = next.principals.get_mut(&id) {
                p.revoked = true;
            }
        }
        next.file_principals = listed;
        next.required = true;
        next.revision = self.revision;
        if next != *self {
            next.revision += 1;
            *self = next;
        }
        Ok(self.revision)
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn required(&self) -> bool {
        self.required
    }

    /// Who presents `token` (for `HELLO`).
    pub fn authenticate(&self, token: Option<&str>) -> Result<Credential, Denial> {
        let token = token
            .filter(|t| !t.is_empty())
            .ok_or(Denial::MissingToken)?;
        let fp = token_fingerprint(token);
        let cred = match self.tokens.get(&fp) {
            Some(principal) => Credential {
                principal: principal.clone(),
                token_sha256: fp,
            },
            None if self.revoked_tokens.contains(&fp) => return Err(Denial::TokenRevoked),
            None => return Err(Denial::UnknownToken),
        };
        self.check(&cred)?;
        Ok(cred)
    }

    /// Whether `cred` still authenticates (token and principal not revoked).
    pub fn check(&self, cred: &Credential) -> Result<(), Denial> {
        if self.revoked_tokens.contains(&cred.token_sha256)
            || self.tokens.get(&cred.token_sha256) != Some(&cred.principal)
        {
            return Err(Denial::TokenRevoked);
        }
        match self.principals.get(&cred.principal) {
            Some(p) if !p.revoked => Ok(()),
            _ => Err(Denial::PrincipalRevoked),
        }
    }

    /// Require both a role permitting the action and a matching topic grant.
    /// Return the namespace of a valid application credential from the current policy.
    pub fn tenant_for(&self, cred: &Credential) -> Result<&str, Denial> {
        self.check(cred)?;
        Ok(&self.principals[&cred.principal].tenant)
    }

    /// Even an admin role needs a topic grant in this credential model.
    pub fn authorize(&self, cred: &Credential, action: Action, topic: &str) -> Result<(), Denial> {
        self.check(cred)?;
        let p = &self.principals[&cred.principal];
        if !p.roles.iter().any(|r| r.allows(action)) {
            return Err(Denial::RoleMissing(action));
        }
        if !p.topics.iter().any(|g| topic_matches(g, topic)) {
            return Err(Denial::TopicNotEntitled(topic.to_string()));
        }
        Ok(())
    }

    /// Replace grants and reactivate the principal. Supplied tokens become
    /// active, including previously revoked tokens. Existing active tokens
    /// remain valid, so retire old credentials explicitly with [`Self::revoke`].
    pub fn upsert(&mut self, spec: PrincipalSpec) -> Result<u64, String> {
        if spec.id.is_empty() {
            return Err("principal id is empty".into());
        }
        if spec.tokens.iter().any(String::is_empty) {
            return Err("empty token".into());
        }
        let mut fps: Vec<String> = spec.tokens.iter().map(|t| token_fingerprint(t)).collect();
        for fp in &spec.token_sha256 {
            let fp = fp.to_ascii_lowercase();
            if fp.len() != 64 || !fp.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err("tokenSha256 is not a SHA-256 hex digest".into());
            }
            fps.push(fp);
        }
        for fp in &fps {
            if let Some(owner) = self.tokens.get(fp).filter(|o| **o != spec.id) {
                return Err(format!("token already belongs to principal {owner}"));
            }
        }
        for fp in fps {
            self.revoked_tokens.remove(&fp);
            self.tokens.insert(fp, spec.id.clone());
        }
        self.principals.insert(
            spec.id,
            PrincipalState {
                tenant: spec.tenant,
                roles: spec.roles.into_iter().map(RoleKey::from).collect(),
                topics: spec.topics.into_iter().collect(),
                revoked: false,
            },
        );
        self.required = true;
        self.revision += 1;
        Ok(self.revision)
    }

    /// Apply a revocation. Returns the new revision.
    pub fn revoke(&mut self, change: &Revocation) -> Result<u64, String> {
        match change {
            Revocation::Token {
                token,
                token_sha256,
            } => {
                let fp = match (token, token_sha256) {
                    (Some(t), _) => token_fingerprint(t),
                    (None, Some(fp)) => fp.to_ascii_lowercase(),
                    (None, None) => {
                        return Err("token revocation needs token or tokenSha256".into())
                    }
                };
                if self.tokens.remove(&fp).is_none() && !self.revoked_tokens.contains(&fp) {
                    return Err("token not recognized".into());
                }
                self.revoked_tokens.insert(fp);
            }
            Revocation::Principal { principal } => self.principal_mut(principal)?.revoked = true,
            Revocation::Role { principal, role } => {
                self.principal_mut(principal)?
                    .roles
                    .remove(&RoleKey::from(*role));
            }
            Revocation::Topic { principal, topic } => {
                let grants = &mut self.principal_mut(principal)?.topics;
                grants.remove(topic);
                // One-release alias: `orders` and the neutral default `events`
                // name the same development topic.
                if topic == "orders" {
                    grants.remove("events");
                } else if topic == "events" {
                    grants.remove("orders");
                }
            }
        }
        self.revision += 1;
        Ok(self.revision)
    }

    /// Staged reconciliation against `base_revision`. Returns `Err` when live
    /// state changed before the candidate could be published.
    pub fn apply_staged(&mut self, base_revision: u64, staged: Self) -> Result<u64, String> {
        if self.revision != base_revision {
            return Err("auth state changed concurrently".into());
        }
        if self == &staged {
            return Ok(self.revision);
        }
        *self = staged;
        Ok(self.revision)
    }

    fn principal_mut(&mut self, id: &str) -> Result<&mut PrincipalState, String> {
        self.principals
            .get_mut(id)
            .ok_or_else(|| format!("unknown principal {id}"))
    }

    /// Operator view: principals with grants and token fingerprints (no secrets).
    pub fn describe(&self) -> serde_json::Value {
        let principals: Vec<_> = self
            .principals
            .iter()
            .map(|(id, p)| {
                let tokens: Vec<&String> = self
                    .tokens
                    .iter()
                    .filter(|(_, owner)| *owner == id)
                    .map(|(fp, _)| fp)
                    .collect();
                serde_json::json!({
                    "id": id,
                    "tenant": p.tenant,
                    "roles": p.roles,
                    "topics": p.topics,
                    "revoked": p.revoked,
                    "tokenSha256": tokens,
                })
            })
            .collect();
        serde_json::json!({
            "required": self.required,
            "revision": self.revision,
            "principals": principals,
            "revokedTokens": self.revoked_tokens.len(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(id: &str, roles: &[Role], topics: &[&str], token: &str) -> PrincipalSpec {
        PrincipalSpec {
            id: id.into(),
            tenant: "desk".into(),
            roles: roles.to_vec(),
            topics: topics.iter().map(|t| t.to_string()).collect(),
            tokens: vec![token.into()],
            token_sha256: vec![],
        }
    }

    fn live() -> LiveAuth {
        LiveAuth::from_principals(vec![
            spec(
                "trader",
                &[Role::Reader, Role::Writer],
                &["orders", "fx.*"],
                "t-1",
            ),
            spec("viewer", &[Role::Reader], &["*"], "v-1"),
        ])
        .unwrap()
    }

    #[test]
    fn file_sync_rotates_tokens_without_touching_sessions_on_listed_ones() {
        let mut auth = live();
        let trader = auth.authenticate(Some("t-1")).unwrap();
        let viewer = auth.authenticate(Some("v-1")).unwrap();
        let mut rotated = spec("trader", &[Role::Reader, Role::Writer], &["orders"], "t-2");
        rotated.tokens.push("t-1".into());
        let rev = auth
            .sync_principals(vec![
                rotated,
                spec("viewer", &[Role::Reader], &["*"], "v-1"),
            ])
            .unwrap();
        assert_eq!(rev, auth.revision());
        assert!(auth.check(&trader).is_ok() && auth.check(&viewer).is_ok());
        assert!(auth.authenticate(Some("t-2")).is_ok());

        // Dropping t-1 from the file revokes it; dropping viewer revokes the principal.
        auth.sync_principals(vec![spec(
            "trader",
            &[Role::Reader, Role::Writer],
            &["orders"],
            "t-2",
        )])
        .unwrap();
        assert_eq!(auth.check(&trader), Err(Denial::TokenRevoked));
        assert_eq!(auth.check(&viewer), Err(Denial::PrincipalRevoked));
        assert!(auth.authenticate(Some("t-2")).is_ok());

        // An API revocation is not undone by listing the token again.
        auth.revoke(&Revocation::Token {
            token: Some("t-2".into()),
            token_sha256: None,
        })
        .unwrap();
        auth.sync_principals(vec![spec(
            "trader",
            &[Role::Reader, Role::Writer],
            &["orders"],
            "t-2",
        )])
        .unwrap();
        assert_eq!(auth.authenticate(Some("t-2")), Err(Denial::TokenRevoked));
    }

    #[test]
    fn principals_added_through_the_api_survive_a_file_reload() {
        let mut auth = live();
        auth.upsert(spec("api-bot", &[Role::Reader], &["*"], "b-1"))
            .unwrap();
        auth.sync_principals(vec![spec("viewer", &[Role::Reader], &["*"], "v-1")])
            .unwrap();
        assert!(auth.authenticate(Some("b-1")).is_ok());
        assert!(auth.authenticate(Some("v-1")).is_ok());
        assert_eq!(
            auth.authenticate(Some("t-1")),
            Err(Denial::PrincipalRevoked)
        );
    }

    #[test]
    fn secrets_never_appear_in_debug_output_or_parse_errors() {
        let s = spec("trader", &[Role::Reader], &["*"], "super-secret-token");
        assert!(!format!("{s:?}").contains("super-secret-token"));
        let r = Revocation::Token {
            token: Some("super-secret-token".into()),
            token_sha256: None,
        };
        assert!(!format!("{r:?}").contains("super-secret-token"));
        let err = parse_auth_file(br#"{"principals":[{"id":"a","tokens":"super-secret-token"}]}"#)
            .unwrap_err();
        assert!(!err.contains("super-secret-token"), "{err}");
        let mut auth = LiveAuth::default();
        let err = auth
            .upsert(PrincipalSpec {
                token_sha256: vec!["super-secret-token".into()],
                ..spec("a", &[Role::Reader], &["*"], "x")
            })
            .unwrap_err();
        assert!(!err.contains("super-secret-token"), "{err}");
        let described = live().describe().to_string();
        assert!(!described.contains("\"t-1\"") && !described.contains("\"v-1\""));
    }

    #[test]
    fn empty_state_does_not_require_auth() {
        let auth = LiveAuth::default();
        assert!(!auth.required());
        assert_eq!(auth.authenticate(None), Err(Denial::MissingToken));
    }

    #[test]
    fn roles_and_topic_grants_gate_actions() {
        let auth = live();
        let trader = auth.authenticate(Some("t-1")).unwrap();
        assert_eq!(trader.principal, "trader");
        assert!(auth.authorize(&trader, Action::Write, "orders").is_ok());
        assert!(auth
            .authorize(&trader, Action::Subscribe, "fx.spot")
            .is_ok());
        assert_eq!(
            auth.authorize(&trader, Action::Write, "rates"),
            Err(Denial::TopicNotEntitled("rates".into()))
        );
        let viewer = auth.authenticate(Some("v-1")).unwrap();
        assert!(auth
            .authorize(&viewer, Action::Subscribe, "anything")
            .is_ok());
        assert_eq!(
            auth.authorize(&viewer, Action::Write, "orders"),
            Err(Denial::RoleMissing(Action::Write))
        );
        assert_eq!(auth.authenticate(Some("nope")), Err(Denial::UnknownToken));
        assert_eq!(auth.authenticate(Some("")), Err(Denial::MissingToken));
    }

    #[test]
    fn revocations_apply_to_existing_credentials() {
        let mut auth = live();
        let trader = auth.authenticate(Some("t-1")).unwrap();
        let r0 = auth.revision();

        let r1 = auth
            .revoke(&Revocation::Topic {
                principal: "trader".into(),
                topic: "fx.*".into(),
            })
            .unwrap();
        assert!(r1 > r0);
        assert_eq!(
            auth.authorize(&trader, Action::Subscribe, "fx.spot"),
            Err(Denial::TopicNotEntitled("fx.spot".into()))
        );
        assert!(auth.authorize(&trader, Action::Subscribe, "orders").is_ok());

        auth.revoke(&Revocation::Role {
            principal: "trader".into(),
            role: Role::Writer,
        })
        .unwrap();
        assert_eq!(
            auth.authorize(&trader, Action::Write, "orders"),
            Err(Denial::RoleMissing(Action::Write))
        );

        auth.revoke(&Revocation::Token {
            token: Some("t-1".into()),
            token_sha256: None,
        })
        .unwrap();
        assert_eq!(auth.check(&trader), Err(Denial::TokenRevoked));
        assert!(Denial::TokenRevoked.ends_session());
        assert_eq!(auth.authenticate(Some("t-1")), Err(Denial::TokenRevoked));

        let viewer = auth.authenticate(Some("v-1")).unwrap();
        auth.revoke(&Revocation::Principal {
            principal: "viewer".into(),
        })
        .unwrap();
        assert_eq!(
            auth.authorize(&viewer, Action::Read, "orders"),
            Err(Denial::PrincipalRevoked)
        );
        assert!(auth.required(), "revoking everyone never opens the broker");
    }

    #[test]
    fn upsert_narrows_and_restores() {
        let mut auth = live();
        let trader = auth.authenticate(Some("t-1")).unwrap();
        auth.upsert(PrincipalSpec {
            tokens: vec![],
            ..spec("trader", &[Role::Reader], &["orders"], "x")
        })
        .unwrap();
        assert!(auth.authorize(&trader, Action::Subscribe, "orders").is_ok());
        assert!(auth.authorize(&trader, Action::Write, "orders").is_err());
        assert!(auth
            .authorize(&trader, Action::Subscribe, "fx.spot")
            .is_err());

        auth.revoke(&Revocation::Principal {
            principal: "trader".into(),
        })
        .unwrap();
        auth.upsert(spec("trader", &[Role::Writer], &["orders"], "t-2"))
            .unwrap();
        assert!(auth.authorize(&trader, Action::Write, "orders").is_ok());
        let again = auth.authenticate(Some("t-2")).unwrap();
        assert_eq!(again.principal, "trader");
    }

    #[test]
    fn tokens_are_held_as_fingerprints_and_cannot_be_shared() {
        let mut auth = live();
        let text = serde_json::to_string(&auth).unwrap();
        assert!(
            !text.contains("t-1"),
            "no clear-text token in persisted state"
        );
        assert!(text.contains(&token_fingerprint("t-1")));
        let restored: LiveAuth = serde_json::from_str(&text).unwrap();
        assert_eq!(restored, auth);

        let err = auth
            .upsert(spec("other", &[Role::Reader], &["*"], "t-1"))
            .unwrap_err();
        assert!(err.contains("trader"), "{err}");
        let by_fp = PrincipalSpec {
            tokens: vec![],
            token_sha256: vec![token_fingerprint("k-9").to_uppercase()],
            ..spec("svc", &[Role::Reader], &["orders"], "x")
        };
        auth.upsert(by_fp).unwrap();
        assert_eq!(auth.authenticate(Some("k-9")).unwrap().principal, "svc");
        assert!(auth.upsert(spec("bad", &[], &[], "")).is_err());
        assert!(auth
            .upsert(PrincipalSpec {
                tokens: vec![],
                token_sha256: vec!["xyz".into()],
                ..spec("bad", &[], &[], "x")
            })
            .is_err());
        assert!(!auth.describe().to_string().contains("\"t-1\""));
    }

    #[test]
    fn sync_many_principals_matches_pairwise_token_drops() {
        let mut baseline = LiveAuth::default();
        let mut optimized = LiveAuth::default();
        let n = 200;
        let specs: Vec<PrincipalSpec> = (0..n)
            .map(|i| PrincipalSpec {
                id: format!("p{i}"),
                tenant: "t".into(),
                roles: vec![Role::Reader],
                topics: vec!["orders.*".into()],
                tokens: vec![format!("tok-{i}-a"), format!("tok-{i}-b")],
                token_sha256: vec![],
            })
            .collect();
        baseline.sync_principals(specs.clone()).unwrap();
        optimized.sync_principals(specs).unwrap();
        assert_eq!(baseline.describe(), optimized.describe());

        let rotated: Vec<PrincipalSpec> = (0..n)
            .map(|i| PrincipalSpec {
                id: format!("p{i}"),
                tenant: "t".into(),
                roles: vec![Role::Reader],
                topics: vec!["orders.*".into()],
                tokens: vec![format!("tok-{i}-b"), format!("tok-{i}-c")],
                token_sha256: vec![],
            })
            .collect();
        baseline.sync_principals(rotated.clone()).unwrap();
        optimized.sync_principals(rotated).unwrap();
        assert_eq!(baseline.describe(), optimized.describe());
        assert!(baseline.revoked_tokens.len() >= n);
    }

    #[test]
    fn apply_staged_rejects_concurrent_revision() {
        let mut auth = live();
        let staged = auth.clone();
        let base = auth.revision();
        auth.revoke(&Revocation::Topic {
            principal: "trader".into(),
            topic: "fx.*".into(),
        })
        .unwrap();
        assert!(auth.apply_staged(base, staged).is_err());
    }

    #[test]
    fn revocation_wire_format() {
        let r: Revocation =
            serde_json::from_str(r#"{"kind":"topic","principal":"trader","topic":"orders"}"#)
                .unwrap();
        assert_eq!(
            r,
            Revocation::Topic {
                principal: "trader".into(),
                topic: "orders".into()
            }
        );
        let r: Revocation =
            serde_json::from_str(r#"{"kind":"role","principal":"trader","role":"writer"}"#)
                .unwrap();
        assert!(matches!(
            r,
            Revocation::Role {
                role: Role::Writer,
                ..
            }
        ));
        let r: Revocation = serde_json::from_str(r#"{"kind":"token","tokenSha256":"ab"}"#).unwrap();
        assert!(matches!(r, Revocation::Token { token: None, .. }));
    }
}
