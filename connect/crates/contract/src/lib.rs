//! Versioned Connect contracts. Parsing and compilation stay offline.

mod compile;
mod diagnostic;
mod identity;
mod manifest;

pub use compile::{compile_plan, compile_route, CompiledRoute};
pub use diagnostic::Diagnostic;
pub use identity::{canonical_key, origin_digest, LaneId, Origin};
pub use manifest::{
    Adapter, Capability, Direction, GapPolicy, Mapping, MappingOp, Profile, Receipt, Recovery,
    RouteLimits, RouteManifest, Settlement, VoltsBinding,
};

pub const CONTRACT_MAJOR: u32 = 1;
