//! Linux shared-memory colocated transport (Addendum X12).

pub mod gates;
#[cfg(target_os = "linux")]
pub mod ring;
#[cfg(target_os = "linux")]
pub mod session;
pub mod transport;

#[cfg(target_os = "linux")]
pub use ring::{RingError, ShmRing};
#[cfg(target_os = "linux")]
pub use session::{AuthorizedPeer, HandoffError, HandoffSession, LocalPeer, SessionError};
pub use transport::{select_transport, TransportMode};

pub fn verify_x12() -> anyhow::Result<()> {
    gates::verify_x12().map_err(|e| anyhow::anyhow!(e))
}
