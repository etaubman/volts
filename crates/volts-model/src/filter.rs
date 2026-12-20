use serde_json::{json, Value};
use thiserror::Error;
use volts_instrument::{ExpressionEngine, FilterEvaluator, PortableFilterScan, TriBool};

use crate::filter_expr::{eval_expr, parse_expr, Expr, ParseError};
use crate::record::OrderRow;

#[derive(Debug, Clone, PartialEq)]
pub struct Filter {
    expr: Option<Expr>,
    source: String,
    match_all: bool,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum FilterError {
    #[error("unsupported filter expression")]
    Unsupported,
    #[error("empty filter")]
    Empty,
    #[error("{0}")]
    Parse(#[from] ParseError),
}

impl Filter {
    pub fn parse(expr: &str) -> Result<Self, FilterError> {
        let trimmed = expr.trim();
        if trimmed.is_empty() {
            return Err(FilterError::Empty);
        }
        if let Ok(ast) = parse_expr(trimmed) {
            return Ok(Self {
                expr: Some(ast),
                source: trimmed.to_string(),
                match_all: false,
            });
        }
        // Legacy AND-equality chain (`/region = 'EMEA' AND /status = 'WORKING'`).
        Self::parse_legacy_and(trimmed)
    }

    fn parse_legacy_and(trimmed: &str) -> Result<Self, FilterError> {
        let mut parts = Vec::new();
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
            parts.push(format!("/{field} = '{value}'"));
        }
        let joined = parts.join(" AND ");
        let ast = parse_expr(&joined).map_err(|_| FilterError::Unsupported)?;
        Ok(Self {
            expr: Some(ast),
            source: trimmed.to_string(),
            match_all: false,
        })
    }

    pub fn match_all() -> Self {
        Self {
            expr: None,
            source: String::new(),
            match_all: true,
        }
    }

    pub fn is_match_all(&self) -> bool {
        self.match_all
    }

    pub fn source(&self) -> &str {
        &self.source
    }

    pub fn expr(&self) -> Option<&Expr> {
        self.expr.as_ref()
    }

    pub fn matches(&self, row: &OrderRow) -> bool {
        self.evaluate_row(&order_row_json(row)).is_true()
    }

    pub fn matches_value(&self, row: &Value) -> bool {
        self.evaluate_row(row).is_true()
    }

    fn evaluate_row(&self, row: &Value) -> TriBool {
        if self.match_all {
            return TriBool::True;
        }
        let Some(expr) = &self.expr else {
            return TriBool::False;
        };
        eval_expr(expr, row)
    }
}

impl FilterEvaluator for Filter {
    fn evaluate_row(&self, row: &Value) -> TriBool {
        if self.match_all {
            TriBool::True
        } else if let Some(expr) = &self.expr {
            eval_expr(expr, row)
        } else {
            TriBool::False
        }
    }
}

impl ExpressionEngine for Filter {
    fn plan_id(&self) -> u64 {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};
        let mut h = DefaultHasher::new();
        self.source.hash(&mut h);
        h.finish()
    }
}

impl PortableFilterScan for Filter {}

pub fn order_row_json(row: &OrderRow) -> Value {
    let mut map = serde_json::Map::new();
    map.insert("key".into(), json!(row.key));
    map.insert("region".into(), json!(row.region));
    map.insert("status".into(), json!(row.status));
    if let Some(f) = row.filled {
        map.insert("filled".into(), json!(f));
    }
    Value::Object(map)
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

    #[test]
    fn parses_not_and_in() {
        let f = Filter::parse("NOT (/status = 'FILLED') AND /region IN ('EMEA', 'AMER')").unwrap();
        let row = order_row_json(&OrderRow {
            key: "x".into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: None,
        });
        assert!(f.matches_value(&row));
    }
}
