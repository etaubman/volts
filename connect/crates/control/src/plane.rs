use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;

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
        if name.is_empty() || name.contains('/') || name.contains(' ') {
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteStatus {
    pub route_id: String,
    pub revision: u64,
    pub state: ReadyState,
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
        Ok(Self {
            config,
            revision: 1,
            routes: BTreeMap::new(),
            secrets: BTreeMap::new(),
            commands: BTreeMap::new(),
            audit: Vec::new(),
            tls_generation: 1,
            logs: Vec::new(),
        })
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
            if !self.config.allow_routes.is_empty() && !self.config.allow_routes.contains(route_id)
            {
                return Err(ControlError::RouteDenied);
            }
        }
        let before = format!("{:?}", self.readyz());
        match &command.action {
            Action::Pause { route_id } => {
                let route = self
                    .routes
                    .get_mut(route_id)
                    .ok_or(ControlError::MissingRoute)?;
                route.state = ReadyState::Paused;
            }
            Action::Resume { route_id } => {
                let route = self
                    .routes
                    .get_mut(route_id)
                    .ok_or(ControlError::MissingRoute)?;
                route.state = ReadyState::Ready;
            }
            Action::RotateSecret { route_id, secret } => {
                let secret_ref = SecretRef::parse(secret)?;
                if !self.secrets.contains_key(&secret_ref.name) {
                    return Err(ControlError::Message("secret reference is missing".into()));
                }
                let route = self
                    .routes
                    .get_mut(route_id)
                    .ok_or(ControlError::MissingRoute)?;
                route.secret_name = Some(secret_ref.name);
            }
            Action::ReloadTls { cert_ref } => {
                SecretRef::parse(cert_ref)?;
                self.tls_generation = self.tls_generation.saturating_add(1);
            }
        }
        self.revision = self.revision.saturating_add(1);
        let after = format!("{:?}", self.readyz());
        let audit = AuditRecord {
            command_id: command.id.clone(),
            principal: command.principal.clone(),
            expected_revision: command.expected_revision,
            before,
            after,
            reason: command.reason.clone(),
        };
        self.logs.push(redact_text(
            &format!("accepted {}", command.id),
            &self.canaries(),
        ));
        self.audit.push(audit);
        let result = CommandResult {
            id: command.id.clone(),
            status: "completed".into(),
            revision: self.revision,
            audit_id: command.id.clone(),
        };
        self.commands
            .insert(command.id.clone(), (fingerprint, result.clone()));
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
            fs::create_dir_all(self.isolation_dir(class))
                .map_err(|err| ControlError::Message(err.to_string()))?;
        }
        Ok(())
    }

    fn canaries(&self) -> Vec<String> {
        self.secrets.values().cloned().collect()
    }
}

fn is_loopback_bind(bind: &str) -> bool {
    bind.starts_with("127.0.0.1:") || bind.starts_with("localhost:")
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
