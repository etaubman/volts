//! Shared identifiers, errors, topic kinds, and canonical key bytes.

mod encoding;
mod error;
mod topic;

pub use encoding::{decode_key, encode_key, KeyComponent, KeyEncodingError};
pub use error::{ErrorCode, VoltsError};
pub use topic::{TopicId, TopicKind};
