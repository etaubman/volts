//! Identity, authorization policy, runtime profiles, audit, and TLS listener validation (F9).
//!
//! Session principals load from JSON auth files via [`parse_auth_file`]. Production hardening
//! is expressed through [`RuntimeProfileConfig`] (`dev_defaults` vs `prod_defaults`).
//!
//! [`parse_auth_file`]: crate::live::parse_auth_file
//! [`RuntimeProfileConfig`]: crate::profile::RuntimeProfileConfig

#![forbid(unsafe_code)]

pub mod audit;
pub mod enforcer;
pub mod gates;
pub mod live;
pub mod policy;
pub mod principal;
pub mod profile;
pub mod session;
pub mod tls;

pub use audit::AuditLog;
pub use gates::verify_v22;
pub use live::{
    parse_auth_file, AuthFile, Credential, Denial, LiveAuth, PrincipalSpec, Revocation,
};
pub use policy::{AuthEpoch, PolicyBundle, PolicyStore, TenantPolicy};
pub use principal::{Action, Principal, Role};
pub use profile::{RuntimeProfile, RuntimeProfileConfig};
pub use session::SessionRegistry;
