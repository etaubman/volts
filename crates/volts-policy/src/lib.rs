//! Session credentials, tenant policies and runtime configuration for Volts.
//!
//! Use [`parse_auth_file`] to read principal specifications. [`LiveAuth`] exchanges
//! a session token for a [`Credential`] and checks the current roles and topic
//! grants on each authorization call. The broker owns session teardown and
//! persistence when the identity revision changes.
//!
//! [`PolicyStore`] models tenant rules and an epoch barrier. Its epoch and the
//! live credential revision advance independently. [`SessionRegistry`] records
//! which sessions have crossed that barrier.
//!
//! [`RuntimeProfileConfig`] validates policy settings. The application must
//! configure the actual TLS listener, WebSocket credentials and admin bearer
//! token separately. Keep raw credentials out of [`AuditLog`].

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

pub use audit::{AuditCut, AuditLog};
pub use gates::verify_v22;
pub use live::{
    parse_auth_file, AuthFile, Credential, Denial, LiveAuth, PrincipalSpec, Revocation,
};
pub use policy::{AuthEpoch, PolicyBundle, PolicyStore, TenantPolicy};
pub use principal::{Action, Principal, Role};
pub use profile::{RuntimeProfile, RuntimeProfileConfig};
pub use session::SessionRegistry;
