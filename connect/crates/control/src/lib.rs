//! Local Connect operations API. Mutations stay off until configured.

mod http;
mod identity;
mod plane;
mod redact;

pub use http::serve;

pub use plane::validate_route;
pub use plane::{
    Action, Command, CommandResult, ControlConfig, ControlError, ControlPlane, ReadyState, Role,
    RouteStatus, SecretRef,
};
pub use redact::{contains_canary, redact_text};
