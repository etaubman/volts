use crate::record::OrderRow;
use thiserror::Error;

/// Minimal R1-compatible predicate: `/field = 'literal'` AND-chained.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Filter {
    conjuncts: Vec<(String, String)>,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum FilterError {
    #[error("unsupported filter expression")]
    Unsupported,
    #[error("empty filter")]
    Empty,
}

impl Filter {
    /// Parse `/region = 'EMEA' AND /status = 'WORKING'` style expressions.
    pub fn parse(expr: &str) -> Result<Self, FilterError> {
        let trimmed = expr.trim();
        if trimmed.is_empty() {
            return Err(FilterError::Empty);
        }
        let mut conjuncts = Vec::new();
        for part in trimmed.split(" AND ") {
            let part = part.trim();
            let Some((field, value)) = part.split_once('=') else {
                return Err(FilterError::Unsupported);
            };
            let field = field.trim().trim_start_matches('/');
            let value = value.trim().trim_matches('\'').trim();
            if field.is_empty() || value.is_empty() {
                return Err(FilterError::Unsupported);
            }
            conjuncts.push((field.to_string(), value.to_string()));
        }
        Ok(Self { conjuncts })
    }

    pub fn matches(&self, row: &OrderRow) -> bool {
        self.conjuncts.iter().all(|(field, expected)| {
            let actual = match field.as_str() {
                "region" => &row.region,
                "status" => &row.status,
                "key" => &row.key,
                other => {
                    return other.is_empty();
                }
            };
            actual == expected
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_working_filter() {
        let f = Filter::parse("/region = 'EMEA' AND /status = 'WORKING'").unwrap();
        let row = OrderRow {
            key: "A".into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(0),
        };
        assert!(f.matches(&row));
        let mut filled = row.clone();
        filled.status = "FILLED".into();
        assert!(!f.matches(&filled));
    }
}
