//! Linux shared-memory colocated transport (Addendum X12).

pub mod gates;
pub mod ring;
pub mod session;
pub mod transport;

pub use ring::{RingError, ShmRing};
pub use session::AuthorizedPeer;
pub use transport::{select_transport, TransportMode};

pub fn verify_x12() -> anyhow::Result<()> {
    gates::verify_x12().map_err(|e| anyhow::anyhow!(e))
}
