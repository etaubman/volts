use serde::{Deserialize, Serialize};

/// Logical topic classification per requirements §5.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TopicKind {
    Stream,
    State,
}

/// Opaque topic identity serialized as a single string. The constructor
/// preserves the supplied value verbatim. Name validation and lookup
/// belong to the topic registry.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TopicId(pub String);

impl TopicId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }
}
