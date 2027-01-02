use crate::identity::{valid_name, Identities, Tls};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

use connect_contract::compile_route;

use crate::redact::{contains_canary, redact_text};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Role {
    Viewer,
    Editor,
    Operator,
    Investigator,
    RecoveryAdmin,
    Monitor,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReadyState {
    Recovering,
    Blocked,
    Paused,
    Ready,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretRef {
    pub name: String,
}

impl SecretRef {
    pub fn parse(value: &str) -> Result<Self, ControlError> {
        let name = value
            .strip_prefix("secret://")
            .ok_or(ControlError::InlineSecret)?;
        if !valid_name(name) {
            return Err(ControlError::InlineSecret);
        }
        Ok(Self {
            name: name.to_string(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "kebab-case")]
pub enum Action {
    Pause { route_id: String },
    Resume { route_id: String },
    RotateSecret { route_id: String, secret: String },
    ReloadTls { cert_ref: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Command {
    pub id: String,
    pub principal: String,
    pub role: Role,
    pub expected_revision: u64,
    pub action: Action,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandResult {
    pub id: String,
    pub status: String,
    pub revision: u64,
    pub audit_id: String,
}

#[derive(Debug, Clone)]
pub struct ControlConfig {
    pub mutations_enabled: bool,
    pub bind: String,
    pub allow_routes: BTreeSet<String>,
    pub preview_include_data: bool,
    pub checkpoint_root: PathBuf,
    pub worker_cpu: BTreeMap<String, u32>,
    pub worker_memory_mib: BTreeMap<String, u32>,
}

impl Default for ControlConfig {
    fn default() -> Self {
        Self {
            mutations_enabled: false,
            bind: "127.0.0.1:0".into(),
            allow_routes: BTreeSet::new(),
            preview_include_data: false,
            checkpoint_root: PathBuf::from("/tmp/connect-checkpoints"),
            worker_cpu: BTreeMap::from([
                ("native".into(), 1),
                ("jvm".into(), 1),
                ("columnar".into(), 1),
            ]),
            worker_memory_mib: BTreeMap::from([
                ("native".into(), 256),
                ("jvm".into(), 512),
                ("columnar".into(), 512),
            ]),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteStatus {
    pub route_id: String,
    pub revision: u64,
    pub state: ReadyState,
    // A pause must not clear a recovery or reconciliation requirement.
    #[serde(default)]
    resume_state: Option<ReadyState>,
    pub event_identity: String,
    pub secret_name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditRecord {
    pub command_id: String,
    pub principal: String,
    pub expected_revision: u64,
    pub before: String,
    pub after: String,
    pub reason: String,
    pub action: String,
    pub route_id: Option<String>,
    pub revision: u64,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ControlError {
    #[error("mutations are disabled")]
    MutationsOff,
    #[error("principal is not authorized")]
    Unauthorized,
    #[error("revision mismatch")]
    StaleRevision,
    #[error("route is not on the allowlist")]
    RouteDenied,
    #[error("inline secrets are rejected")]
    InlineSecret,
    #[error("command id reused with different arguments")]
    CommandConflict,
    #[error("route is missing")]
    MissingRoute,
    #[error("listener bind is not loopback")]
    BindDenied,
    #[error("{0}")]
    Message(String),
}

pub struct ControlPlane {
    config: ControlConfig,
    pub(crate) identities: Identities,
    pub(crate) tls: Option<Tls>,
    journal: Option<rusqlite::Connection>,
    revision: u64,
    routes: BTreeMap<String, RouteStatus>,
    secrets: BTreeMap<String, String>,
    commands: BTreeMap<String, (String, CommandResult)>,
    audit: Vec<AuditRecord>,
    tls_generation: u64,
    logs: Vec<String>,
}

impl ControlPlane {
    pub fn new(config: ControlConfig) -> Result<Self, ControlError> {
        if !is_loopback_bind(&config.bind) {
            return Err(ControlError::BindDenied);
        }
        if !config.checkpoint_root.is_absolute()
            || config.worker_cpu.keys().ne(config.worker_memory_mib.keys())
            || config.worker_cpu.iter().any(|(name, cpu)| {
                !valid_name(name) || *cpu == 0 || config.worker_memory_mib[name] == 0
            })
        {
            return Err(ControlError::Message(
                "invalid worker limits or directory".into(),
            ));
        }
        Ok(Self {
            config,
            identities: Identities::default(),
            tls: None,
            journal: None,
            revision: 1,
            routes: BTreeMap::new(),
            secrets: BTreeMap::new(),
            commands: BTreeMap::new(),
            audit: Vec::new(),
            tls_generation: 1,
            logs: Vec::new(),
        })
    }

    pub fn add_principal(
        &mut self,
        name: String,
        role: Role,
        token: &str,
    ) -> Result<(), ControlError> {
        self.identities.add(name, role, token)
    }

    pub fn configure_tls(
        &mut self,
        name: &str,
        cert: &Path,
        key: &Path,
    ) -> Result<(), ControlError> {
        if !valid_name(name) {
            return Err(ControlError::InlineSecret);
        }
        self.tls = Some(Tls::load(name, cert, key)?);
        Ok(())
    }

    // The durable row is both the audit entry and the recovery record.
    // Only configured reference names and public status cross this boundary.
    pub fn open_journal(&mut self, path: &Path) -> Result<(), ControlError> {
        if self.revision != 1 || self.journal.is_some() {
            return Err(journal_error());
        }
        let db = rusqlite::Connection::open(path).map_err(|_| journal_error())?;
        db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS commands(revision INTEGER PRIMARY KEY, id TEXT UNIQUE NOT NULL, entry TEXT NOT NULL);").map_err(|_|journal_error())?;
        {
            let mut stmt = db
                .prepare("SELECT revision,id,entry FROM commands ORDER BY revision")
                .map_err(|_| journal_error())?;
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, u64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })
                .map_err(|_| journal_error())?;
            for row in rows {
                let (rev, id, raw) = row.map_err(|_| journal_error())?;
                let (audit, result, fingerprint, route, generation): (
                    AuditRecord,
                    CommandResult,
                    String,
                    Option<RouteStatus>,
                    u64,
                ) = serde_json::from_str(&raw).map_err(|_| journal_error())?;
                if rev != self.revision + 1
                    || result.id != id
                    || audit.command_id != id
                    || rev != audit.revision
                    || rev != result.revision
                {
                    return Err(journal_error());
                }
                if let Some(status) = route {
                    let registered = self
                        .routes
                        .get_mut(&status.route_id)
                        .ok_or_else(journal_error)?;
                    if registered.event_identity != status.event_identity
                        || status
                            .secret_name
                            .as_ref()
                            .is_some_and(|s| !self.secrets.contains_key(s))
                    {
                        return Err(journal_error());
                    }
                    if status.revision != rev
                        || status.resume_state == Some(ReadyState::Paused)
                        || audit.route_id.as_ref() != Some(&status.route_id)
                    {
                        return Err(journal_error());
                    }
                    *registered = status;
                }
                self.revision = rev;
                self.tls_generation = generation;
                self.commands.insert(id, (fingerprint, result));
                self.audit.push(audit);
            }
        }
        self.journal = Some(db);
        Ok(())
    }

    pub fn livez(&self) -> &'static str {
        "ok"
    }

    pub fn readyz(&self) -> ReadyState {
        if self
            .routes
            .values()
            .any(|route| route.state == ReadyState::Blocked)
        {
            return ReadyState::Blocked;
        }
        if self
            .routes
            .values()
            .any(|route| route.state == ReadyState::Paused)
        {
            return ReadyState::Paused;
        }
        if self
            .routes
            .values()
            .any(|route| route.state == ReadyState::Recovering)
        {
            return ReadyState::Recovering;
        }
        ReadyState::Ready
    }

    pub fn metrics(&self) -> String {
        let mut out = String::new();
        out.push_str("# TYPE connect_ready gauge\n");
        out.push_str(&format!(
            "connect_ready {}\n",
            u8::from(self.readyz() == ReadyState::Ready)
        ));
        out.push_str("# TYPE connect_revision gauge\n");
        out.push_str(&format!("connect_revision {}\n", self.revision));
        out.push_str("# TYPE connect_tls_generation gauge\n");
        out.push_str(&format!("connect_tls_generation {}\n", self.tls_generation));
        redact_text(&out, &self.canaries())
    }

    pub fn register_route(&mut self, route_id: &str, event_identity: &str) {
        self.routes.insert(
            route_id.to_string(),
            RouteStatus {
                route_id: route_id.to_string(),
                revision: self.revision,
                state: ReadyState::Ready,
                resume_state: None,
                event_identity: event_identity.to_string(),
                secret_name: None,
            },
        );
    }

    pub fn mark_recovering(&mut self, route_id: &str) -> Result<(), ControlError> {
        self.routes
            .get_mut(route_id)
            .ok_or(ControlError::MissingRoute)?
            .state = ReadyState::Recovering;
        Ok(())
    }

    pub fn mark_blocked(&mut self, route_id: &str) -> Result<(), ControlError> {
        self.routes
            .get_mut(route_id)
            .ok_or(ControlError::MissingRoute)?
            .state = ReadyState::Blocked;
        Ok(())
    }

    pub fn command(&self, id: &str) -> Option<&CommandResult> {
        self.commands.get(id).map(|(_, result)| result)
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn routes(&self) -> impl Iterator<Item = &RouteStatus> {
        self.routes.values()
    }

    pub fn put_secret(&mut self, name: &str, value: &str) {
        self.secrets.insert(name.to_string(), value.to_string());
    }

    pub fn preview(&self, route_id: &str) -> Result<String, ControlError> {
        let route = self
            .routes
            .get(route_id)
            .ok_or(ControlError::MissingRoute)?;
        if self.config.preview_include_data {
            Ok(format!(
                "route={} identity={} data=withheld-by-default",
                route.route_id, route.event_identity
            ))
        } else {
            Ok(format!(
                "route={} identity={} preview=no-data",
                route.route_id, route.event_identity
            ))
        }
    }

    pub fn diagnostics(&self) -> String {
        redact_text(
            &format!(
                "routes={} revision={} ready={:?} tls={}",
                self.routes.len(),
                self.revision,
                self.readyz(),
                self.tls_generation
            ),
            &self.canaries(),
        )
    }

    pub fn isolation_dir(&self, worker_class: &str) -> PathBuf {
        self.config.checkpoint_root.join(worker_class)
    }

    pub fn apply(&mut self, command: Command) -> Result<CommandResult, ControlError> {
        if !valid_name(&command.principal)
            || !valid_name(&command.id)
            || self
                .secrets
                .values()
                .any(|s| contains_canary(&command.id, s) || contains_canary(&command.principal, s))
        {
            return Err(ControlError::Unauthorized);
        }
        let fingerprint = command_fingerprint(&command);
        if let Some((seen, result)) = self.commands.get(&command.id) {
            if seen == &fingerprint {
                return Ok(result.clone());
            }
            return Err(ControlError::CommandConflict);
        }
        if !self.config.mutations_enabled {
            return Err(ControlError::MutationsOff);
        }
        if !role_allows(command.role, &command.action) {
            return Err(ControlError::Unauthorized);
        }
        if command.expected_revision != self.revision {
            return Err(ControlError::StaleRevision);
        }
        let route_id = action_route(&command.action);
        if let Some(route_id) = route_id {
            if !self.config.allow_routes.contains(route_id) {
                return Err(ControlError::RouteDenied);
            }
        }
        let revision = self.revision.checked_add(1).ok_or_else(journal_error)?;
        let mut next = route_id
            .map(|id| {
                self.routes
                    .get(id)
                    .cloned()
                    .ok_or(ControlError::MissingRoute)
            })
            .transpose()?;
        let before = next
            .as_ref()
            .map(|r| format!("{:?}", r.state))
            .unwrap_or_else(|| self.tls_generation.to_string());
        let mut tls = None;
        let mut generation = self.tls_generation;
        let op = match (&command.action, &mut next) {
            (Action::Pause { .. }, Some(route)) => {
                if route.state != ReadyState::Paused {
                    route.resume_state = Some(route.state);
                    route.state = ReadyState::Paused;
                }
                "pause"
            }
            (Action::Resume { .. }, Some(route)) => {
                if route.state != ReadyState::Paused {
                    return Err(ControlError::Message("route is not paused".into()));
                }
                // Legacy paused entries carry no proof that the route was ready.
                route.state = route.resume_state.take().unwrap_or(ReadyState::Recovering);
                "resume"
            }
            (Action::RotateSecret { secret, .. }, Some(route)) => {
                let reference = SecretRef::parse(secret)?;
                if !self.secrets.contains_key(&reference.name) {
                    return Err(ControlError::Message("secret reference is missing".into()));
                }
                route.secret_name = Some(reference.name);
                "rotate-secret"
            }
            (Action::ReloadTls { cert_ref }, None) => {
                let reference = SecretRef::parse(cert_ref)?;
                let current = self
                    .tls
                    .as_ref()
                    .filter(|t| t.name == reference.name)
                    .ok_or(ControlError::Unauthorized)?;
                tls = Some(Tls::load(&current.name, &current.cert, &current.key)?);
                generation = generation.checked_add(1).ok_or_else(journal_error)?;
                "reload-tls"
            }
            _ => return Err(ControlError::MissingRoute),
        };
        if let Some(r) = &mut next {
            r.revision = revision;
        }
        let after = next
            .as_ref()
            .map(|r| format!("{:?}", r.state))
            .unwrap_or_else(|| generation.to_string());
        let audit = AuditRecord {
            command_id: command.id.clone(),
            principal: command.principal.clone(),
            expected_revision: command.expected_revision,
            before,
            after,
            reason: "withheld".into(),
            action: op.into(),
            route_id: route_id.map(str::to_string),
            revision,
        };
        let result = CommandResult {
            id: command.id.clone(),
            status: "completed".into(),
            revision,
            audit_id: command.id.clone(),
        };
        if let Some(db) = &self.journal {
            let entry = serde_json::to_string(&(&audit, &result, &fingerprint, &next, generation))
                .map_err(|_| journal_error())?;
            db.execute(
                "INSERT INTO commands(revision,id,entry) VALUES (?1,?2,?3)",
                rusqlite::params![revision, command.id, entry],
            )
            .map_err(|_| journal_error())?;
        }
        if let Some(route) = next {
            self.routes.insert(route.route_id.clone(), route);
        }
        if let Some(config) = tls {
            self.tls = Some(config);
        }
        self.tls_generation = generation;
        self.revision = revision;
        self.logs.push(format!("accepted {}", command.id));
        self.audit.push(audit);
        self.commands
            .insert(command.id, (fingerprint, result.clone()));
        Ok(result)
    }

    pub fn audit(&self) -> &[AuditRecord] {
        &self.audit
    }

    pub fn route(&self, route_id: &str) -> Option<&RouteStatus> {
        self.routes.get(route_id)
    }

    pub fn logs(&self) -> &[String] {
        &self.logs
    }

    pub fn bundle(&self) -> String {
        redact_text(
            &format!(
                "revision={} ready={:?} routes={}",
                self.revision,
                self.readyz(),
                self.routes.len()
            ),
            &self.canaries(),
        )
    }

    pub fn scan_for_canary(&self, canary: &str) -> bool {
        let surfaces = [
            self.metrics(),
            self.diagnostics(),
            self.bundle(),
            self.logs.join("\n"),
            serde_json::to_string(&self.audit).unwrap_or_default(),
        ];
        surfaces.iter().any(|text| contains_canary(text, canary))
    }

    pub fn write_isolation_dirs(&self) -> Result<(), ControlError> {
        for class in self.config.worker_cpu.keys() {
            let dir = self.isolation_dir(class);
            if dir.is_symlink() {
                return Err(ControlError::Message(
                    "checkpoint directory is a link".into(),
                ));
            }
            fs::create_dir_all(&dir)
                .map_err(|_| ControlError::Message("checkpoint directory unavailable".into()))?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).map_err(|_| {
                    ControlError::Message("cannot isolate checkpoint directory".into())
                })?;
            }
        }
        Ok(())
    }

    fn canaries(&self) -> Vec<String> {
        self.secrets.values().cloned().collect()
    }
}

fn journal_error() -> ControlError {
    ControlError::Message("command journal unavailable or incompatible".into())
}

fn is_loopback_bind(bind: &str) -> bool {
    bind.parse::<std::net::SocketAddr>()
        .is_ok_and(|addr| addr.ip().is_loopback())
}

fn role_allows(role: Role, action: &Action) -> bool {
    match action {
        Action::Pause { .. } | Action::Resume { .. } => {
            matches!(role, Role::Operator | Role::RecoveryAdmin)
        }
        Action::RotateSecret { .. } | Action::ReloadTls { .. } => {
            matches!(role, Role::RecoveryAdmin)
        }
    }
}

fn action_route(action: &Action) -> Option<&str> {
    match action {
        Action::Pause { route_id }
        | Action::Resume { route_id }
        | Action::RotateSecret { route_id, .. } => Some(route_id),
        Action::ReloadTls { .. } => None,
    }
}

fn command_fingerprint(command: &Command) -> String {
    let bytes = serde_json::to_vec(command).unwrap_or_default();
    hex::encode(Sha256::digest(bytes))
}

pub fn validate_route(text: &str) -> Result<String, ControlError> {
    compile_route(text)
        .map(|route| route.signature)
        .map_err(|diagnostics| {
            ControlError::Message(
                diagnostics
                    .into_iter()
                    .map(|item| format!("{}: {}", item.code, item.message))
                    .collect::<Vec<_>>()
                    .join("; "),
            )
        })
}
