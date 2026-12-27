//! Resolve concrete topic names from a single topic, a list, or a prefix pattern.

use std::collections::BTreeSet;

/// Match `topic` against `pattern` (`orders.*` prefix style, same as policy grants).
pub fn topic_matches_pattern(pattern: &str, topic: &str) -> bool {
    match pattern.strip_suffix('*') {
        Some(prefix) => topic.starts_with(prefix),
        None => pattern == topic,
    }
}

/// Expand `topic_or_pattern` and optional explicit `topics` against known `catalog` topics.
pub fn resolve_topics(
    topic_or_pattern: Option<&str>,
    topics: &[String],
    catalog: &[String],
    default_topic: &str,
) -> Vec<String> {
    let mut out = BTreeSet::new();
    for t in topics {
        if !t.is_empty() {
            out.insert(t.clone());
        }
    }
    if let Some(raw) = topic_or_pattern.filter(|t| !t.is_empty()) {
        if raw.contains('*') {
            for name in catalog {
                if topic_matches_pattern(raw, name) {
                    out.insert(name.clone());
                }
            }
        } else {
            out.insert(raw.to_string());
        }
    }
    if out.is_empty() {
        out.insert(default_topic.to_string());
    }
    out.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_expansion() {
        let catalog = vec!["md.AAPL".into(), "md.MSFT".into(), "orders.algo".into()];
        let got = resolve_topics(Some("md.*"), &[], &catalog, "orders");
        assert_eq!(got, vec!["md.AAPL", "md.MSFT"]);
    }
}
