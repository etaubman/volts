//! Neutral development defaults and one-release deprecated aliases.

/// Default topic created when the broker starts with no topic flag.
pub const DEFAULT_TOPIC: &str = "events";
/// Fixture topic id paired with [`DEFAULT_TOPIC`].
pub const DEFAULT_TOPIC_ID: &str = "events-fixture";
/// Previous default topic name, accepted as a deprecated alias for one release.
pub const DEPRECATED_TOPIC: &str = "orders";

/// True when `name` is the old default and the broker is serving a different default.
pub fn is_deprecated_topic_alias(name: &str, default_topic: &str) -> bool {
    name == DEPRECATED_TOPIC && default_topic != DEPRECATED_TOPIC
}

/// The other name in the `{default, orders}` pair, when the alias is active.
pub fn alias_partner<'a>(name: &'a str, default_topic: &'a str) -> Option<&'a str> {
    if default_topic == DEPRECATED_TOPIC {
        return None;
    }
    if name == default_topic {
        Some(DEPRECATED_TOPIC)
    } else if name == DEPRECATED_TOPIC {
        Some(default_topic)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_is_the_neutral_default() {
        assert_eq!(DEFAULT_TOPIC, "events");
        assert_eq!(DEFAULT_TOPIC_ID, "events-fixture");
        assert!(is_deprecated_topic_alias("orders", DEFAULT_TOPIC));
        assert!(!is_deprecated_topic_alias("orders", "orders"));
        assert!(!is_deprecated_topic_alias("events", DEFAULT_TOPIC));
        assert_eq!(alias_partner("events", DEFAULT_TOPIC), Some("orders"));
        assert_eq!(alias_partner("orders", DEFAULT_TOPIC), Some(DEFAULT_TOPIC));
        assert_eq!(alias_partner("events", "orders"), None);
    }
}
