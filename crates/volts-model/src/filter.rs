use serde_json::{json, Value};
use thiserror::Error;
use volts_instrument::{ExpressionEngine, FilterEvaluator, PortableFilterScan, TriBool};

use std::sync::Arc;

use crate::compiled::CompiledPlan;
use crate::filter_cache::cached_artifacts;
use crate::filter_expr::{
    eval_expr_src, json_field, parse_expr, CmpOp, Expr, FieldRef, FieldSource, Literal, ParseError,
    MAX_IN_VALUES,
};
use crate::record::OrderRow;

/// A parsed subscription predicate. Reuse a filter across rows so supported
/// expressions can share the compiled plan. Only a true result includes a
/// row in the view. A missing field can leave an expression unknown.
///
/// ```
/// use serde_json::json;
/// use volts_model::Filter;
///
/// let filter = Filter::parse("/region = 'EMEA' AND /status = 'WORKING'").unwrap();
/// assert!(filter.matches_value(&json!({"region": "EMEA", "status": "WORKING"})));
/// assert!(!filter.matches_value(&json!({"region": "EMEA"})));
/// ```
#[derive(Debug, Clone)]
pub struct Filter {
    expr: Option<Expr>,
    source: String,
    match_all: bool,
    /// Compiled once at parse time; `None` falls back to the interpreter.
    plan: Option<Arc<CompiledPlan>>,
}

impl PartialEq for Filter {
    fn eq(&self, other: &Self) -> bool {
        self.expr == other.expr && self.source == other.source && self.match_all == other.match_all
    }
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
    /// Parse a nonempty predicate. Use [`Self::match_all`] when the client
    /// omits the filter entirely.
    pub fn parse(expr: &str) -> Result<Self, FilterError> {
        let trimmed = expr.trim();
        if trimmed.is_empty() {
            return Err(FilterError::Empty);
        }
        if parse_expr(trimmed).is_ok() {
            return Ok(Self::from_cached(trimmed, cached_artifacts(trimmed)?));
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
        Ok(Self::from_ast(ast, trimmed))
    }

    fn from_cached(
        source: &str,
        artifacts: std::sync::Arc<crate::filter_cache::CachedArtifacts>,
    ) -> Self {
        Self {
            expr: Some(artifacts.ast.clone()),
            source: source.to_string(),
            match_all: false,
            plan: artifacts.plan.clone(),
        }
    }

    fn from_ast(ast: Expr, source: &str) -> Self {
        let plan = CompiledPlan::compile(&ast, 0).ok().map(Arc::new);
        Self {
            expr: Some(ast),
            source: source.to_string(),
            match_all: false,
            plan,
        }
    }

    pub fn match_all() -> Self {
        Self {
            expr: None,
            source: String::new(),
            match_all: true,
            plan: None,
        }
    }

    /// Whether evaluation runs on the compiled plan rather than the AST interpreter.
    pub fn is_compiled(&self) -> bool {
        self.plan.is_some()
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

    /// Evaluate the typed order fields alone. Use [`Self::matches_doc`] for
    /// predicates that also read fields from the original JSON document.
    pub fn matches(&self, row: &OrderRow) -> bool {
        self.evaluate_src(&RowDoc { row, doc: None }).is_true()
    }

    /// Evaluate against the SOW row plus its full published document.
    pub fn matches_doc(&self, row: &OrderRow, doc: Option<&Value>) -> bool {
        self.evaluate_src(&RowDoc { row, doc }).is_true()
    }

    /// Evaluate SOW fields plus a [`crate::typed_slots::DocStorage`] sidecar.
    pub fn matches_stored_doc(
        &self,
        row: &OrderRow,
        document: Option<&crate::typed_slots::DocStorage>,
    ) -> bool {
        use crate::typed_slots::StoredRowDoc;
        self.evaluate_src(&StoredRowDoc { row, document }).is_true()
    }

    /// Evaluate against anything fields can be read from.
    pub fn matches_source<S: FieldSource + ?Sized>(&self, source: &S) -> bool {
        self.evaluate_src(source).is_true()
    }

    pub fn matches_value(&self, row: &Value) -> bool {
        self.evaluate_src(row).is_true()
    }

    fn evaluate_src<S: FieldSource + ?Sized>(&self, row: &S) -> TriBool {
        if self.match_all {
            return TriBool::True;
        }
        if let Some(plan) = &self.plan {
            #[cfg(test)]
            tests::COMPILED_EVALS.with(|c| c.set(c.get() + 1));
            return plan.eval(row);
        }
        let Some(expr) = &self.expr else {
            return TriBool::False;
        };
        eval_expr_src(expr, row)
    }

    /// Reference evaluation on the AST interpreter, bypassing the compiled plan.
    pub fn evaluate_interpreted<S: FieldSource + ?Sized>(&self, row: &S) -> TriBool {
        if self.match_all {
            return TriBool::True;
        }
        match &self.expr {
            Some(expr) => eval_expr_src(expr, row),
            None => TriBool::False,
        }
    }

    /// A top-level conjunct `path = 'lit'` / `path IN ('a', ...)` usable as an exact
    /// routing index: the filter can only be true when the field equals one of `values`.
    /// The first of [`Filter::equality_hints`] with the fewest values.
    pub fn equality_hint(&self) -> Option<EqualityHint> {
        let mut best: Option<EqualityHint> = None;
        for h in self.equality_hints() {
            if best
                .as_ref()
                .is_none_or(|b| h.values.len() < b.values.len())
            {
                best = Some(h);
            }
        }
        best
    }

    /// Every top-level conjunct `path = 'lit'` / `path IN ('a', ...)`, in filter order.
    /// The filter can only be true where all of them hold.
    pub fn equality_hints(&self) -> Vec<EqualityHint> {
        // Only descend through conjunctions. In `region = A OR desk = B`,
        // the desk alone can make a row visible. Routing only to the region
        // bucket would lose that update.
        fn walk(expr: &Expr, out: &mut Vec<EqualityHint>) {
            match expr {
                Expr::And(a, b) => {
                    walk(a, out);
                    walk(b, out);
                }
                leaf => {
                    if let Some(h) = conjunct_equality_hint(leaf) {
                        out.push(h);
                    }
                }
            }
        }
        let mut out = Vec::new();
        if let (false, Some(expr)) = (self.match_all, self.expr.as_ref()) {
            walk(expr, &mut out);
        }
        out
    }

    /// Field paths this filter may read when compiled; empty when interpreted only.
    pub fn field_dependencies(&self) -> &[Vec<String>] {
        static EMPTY: &[Vec<String>] = &[];
        self.plan
            .as_ref()
            .map(|p| p.field_dependencies.as_slice())
            .unwrap_or(EMPTY)
    }

    /// Whether every dependency sits outside `changed` top-level amendment keys (E09).
    pub fn amendment_dependencies_unchanged(
        &self,
        changed: &std::collections::BTreeMap<String, Option<Value>>,
    ) -> bool {
        if self.match_all {
            return true;
        }
        for path in self.field_dependencies() {
            if path.is_empty() {
                return false;
            }
            if changed.contains_key(&path[0]) {
                return false;
            }
        }
        true
    }
}

fn conjunct_equality_hint(expr: &Expr) -> Option<EqualityHint> {
    match expr {
        Expr::Compare {
            path,
            op: CmpOp::Eq,
            literal: Literal::Str(s),
        } => Some(EqualityHint {
            path: path.clone(),
            values: vec![s.clone()],
        }),
        Expr::In { path, values } => {
            let strs: Option<Vec<String>> = values
                .iter()
                .map(|v| match v {
                    Literal::Str(s) => Some(s.clone()),
                    _ => None,
                })
                .collect();
            strs.map(|values| EqualityHint {
                path: path.clone(),
                values,
            })
        }
        other => same_field_disjunction(other),
    }
}

/// Recognize `a = 'x' OR a = 'y' OR a IN (...)` on one string field (E28).
fn same_field_disjunction(expr: &Expr) -> Option<EqualityHint> {
    let mut path: Option<Vec<String>> = None;
    let mut values: Vec<String> = Vec::new();
    if !collect_or_leaves(expr, &mut path, &mut values) {
        return None;
    }
    if values.is_empty() || values.len() > MAX_IN_VALUES {
        return None;
    }
    values.sort_unstable();
    values.dedup();
    Some(EqualityHint {
        path: path?,
        values,
    })
}

fn collect_or_leaves(
    expr: &Expr,
    path: &mut Option<Vec<String>>,
    values: &mut Vec<String>,
) -> bool {
    match expr {
        Expr::Or(l, r) => collect_or_leaves(l, path, values) && collect_or_leaves(r, path, values),
        Expr::Compare {
            path: p,
            op: CmpOp::Eq,
            literal: Literal::Str(s),
        } => {
            merge_or_path(path, p) && {
                values.push(s.clone());
                true
            }
        }
        Expr::In {
            path: p,
            values: vs,
        } => {
            if !merge_or_path(path, p) {
                return false;
            }
            for v in vs {
                match v {
                    Literal::Str(s) => values.push(s.clone()),
                    _ => return false,
                }
            }
            true
        }
        _ => false,
    }
}

fn merge_or_path(path: &mut Option<Vec<String>>, p: &[String]) -> bool {
    match path {
        None => {
            *path = Some(p.to_vec());
            true
        }
        Some(existing) => existing == p,
    }
}

/// Exact-match routing constraint extracted from a filter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EqualityHint {
    pub path: Vec<String>,
    pub values: Vec<String>,
}

/// SOW row fields take precedence; anything else is read from the published document.
pub struct RowDoc<'a> {
    pub row: &'a OrderRow,
    pub doc: Option<&'a Value>,
}

impl RowDoc<'_> {
    pub fn str_field(&self, path: &[String]) -> Option<&str> {
        match self.field(path) {
            FieldRef::Str(s) => Some(s),
            _ => None,
        }
    }
}

impl FieldSource for RowDoc<'_> {
    fn field(&self, path: &[String]) -> FieldRef<'_> {
        if let [one] = path {
            match one.as_str() {
                "key" => return FieldRef::Str(&self.row.key),
                "region" => return FieldRef::Str(&self.row.region),
                "status" => return FieldRef::Str(&self.row.status),
                "filled" => {
                    return match self.row.filled {
                        Some(n) => FieldRef::Int(n),
                        None => FieldRef::Missing,
                    }
                }
                _ => {}
            }
        }
        match self.doc {
            Some(doc) => json_field(doc, path),
            None => FieldRef::Missing,
        }
    }
}

impl FilterEvaluator for Filter {
    fn evaluate_row(&self, row: &Value) -> TriBool {
        self.evaluate_src(row)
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
pub(crate) mod tests {
    use super::*;
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;

    thread_local! {
        pub(crate) static COMPILED_EVALS: Cell<u64> = const { Cell::new(0) };
        static ALLOCS: Cell<u64> = const { Cell::new(0) };
    }

    struct CountingAlloc;

    unsafe impl GlobalAlloc for CountingAlloc {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let _ = ALLOCS.try_with(|c| c.set(c.get() + 1));
            System.alloc(layout)
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            System.dealloc(ptr, layout)
        }
    }

    #[global_allocator]
    static GLOBAL: CountingAlloc = CountingAlloc;

    pub(crate) fn allocations_during(f: impl FnOnce()) -> u64 {
        let before = ALLOCS.with(Cell::get);
        f();
        ALLOCS.with(Cell::get) - before
    }

    fn order() -> OrderRow {
        OrderRow {
            key: "o1".into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(5),
        }
    }

    #[test]
    fn matches_doc_uses_the_compiled_plan() {
        let f = Filter::parse("/qty * /px > 1000 AND UPPER(/sym) LIKE 'AA%'").unwrap();
        assert!(f.is_compiled());
        assert!(!Filter::match_all().is_compiled());
        let doc = json!({"sym": "aapl", "qty": 100, "px": 12.5});
        let before = COMPILED_EVALS.with(Cell::get);
        assert!(f.matches_doc(&order(), Some(&doc)));
        assert!(!f.matches(&order()));
        assert!(f.matches_value(&doc));
        assert_eq!(COMPILED_EVALS.with(Cell::get) - before, 3);
        let rd = RowDoc {
            row: &order(),
            doc: Some(&doc),
        };
        assert_eq!(f.evaluate_interpreted(&rd), TriBool::True);
    }

    #[test]
    fn new_forms_keep_equality_hints() {
        let f =
            Filter::parse("/status = 'WORKING' AND /qty * /px > 10 AND /sym LIKE 'A%'").unwrap();
        assert_eq!(f.equality_hint().unwrap().path, vec!["status".to_string()]);
        let g = Filter::parse("'EMEA' = /region AND UPPER(/sym) = 'X'").unwrap();
        assert_eq!(
            g.equality_hint(),
            Some(EqualityHint {
                path: vec!["region".into()],
                values: vec!["EMEA".into()],
            })
        );
        assert!(Filter::parse("UPPER(/region) = 'EMEA'")
            .unwrap()
            .equality_hint()
            .is_none());
    }

    #[test]
    fn equality_hints_lists_every_conjunct() {
        let f = Filter::parse(
            "/venue IN ('A', 'B') AND /qty > 5 AND /sym = 'X' AND (/desk = 'd' OR /desk = 'e')",
        )
        .unwrap();
        let paths: Vec<_> = f.equality_hints().into_iter().map(|h| h.path).collect();
        assert_eq!(
            paths,
            [
                vec!["venue".to_string()],
                vec!["sym".to_string()],
                vec!["desk".to_string()]
            ]
        );
        assert_eq!(f.equality_hint().unwrap().path, vec!["sym".to_string()]);
        let tie = Filter::parse("/a = 'x' AND /b = 'y'").unwrap();
        assert_eq!(tie.equality_hint().unwrap().path, vec!["a".to_string()]);
        assert!(Filter::parse("/a = 'x' OR /b = 'y'")
            .unwrap()
            .equality_hints()
            .is_empty());
        let or_same = Filter::parse("/desk = 'A' OR /desk = 'B' OR /desk = 'C'").unwrap();
        let hint = or_same.equality_hint().unwrap();
        assert_eq!(hint.path, vec!["desk"]);
        assert_eq!(hint.values, vec!["A", "B", "C"]);
    }

    #[test]
    fn compiled_evaluation_does_not_allocate() {
        let row = order();
        let doc = json!({
            "sym": "AAPL", "lsym": "xnas", "venue": "XNAS", "qty": 100, "px": 12.5,
            "bid": 10, "ask": 10.5, "pnl": -42
        });
        let filters = [
            "/status = 'WORKING' AND /venue IN ('XNAS', 'ARCX')",
            "/sym LIKE 'AA%'",
            "/sym LIKE '%PL'",
            "/sym LIKE '%AP%'",
            "/sym LIKE 'A_P%'",
            "/sym LIKE '^AA'",
            "/sym NOT LIKE 'B%'",
            "/qty * /px > 1000",
            "(/qty + 1) * 2 - /bid / 4 >= 0",
            "/bid < /ask",
            "/px > 10.25 AND /filled < 9.5",
            "UPPER(/sym) = 'AAPL'",
            "LOWER(/lsym) = 'xnas'",
            "UPPER(/sym) LIKE 'AA%'",
            "LEN(/sym) = 4",
            "ABS(/pnl) > 10",
            "-/pnl = 42",
        ];
        for src in filters {
            let f = Filter::parse(src).unwrap();
            assert!(f.is_compiled(), "{src}");
            assert!(f.matches_doc(&row, Some(&doc)), "{src}");
            let n = allocations_during(|| {
                for _ in 0..1_000 {
                    std::hint::black_box(f.matches_doc(&row, Some(&doc)));
                }
            });
            assert_eq!(n, 0, "{src} allocated");
        }
        let changes_case = Filter::parse("UPPER(/lsym) = 'XNAS'").unwrap();
        let n = allocations_during(|| {
            assert!(changes_case.matches_doc(&row, Some(&doc)));
        });
        assert!(n > 0, "the allocation counter observes case mapping");
    }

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

    #[test]
    fn row_doc_reads_payload_fields_and_regex() {
        let row = OrderRow {
            key: "o1".into(),
            region: "EMEA".into(),
            status: "WORKING".into(),
            filled: Some(5),
        };
        let doc = json!({"symbol": "AAPL", "venue": "XNAS", "px": 101.5, "acct": {"id": "A7"}});
        let f =
            Filter::parse("/symbol LIKE '^AA' AND /px BETWEEN 100 AND 102.0 AND /acct/id = 'A7'")
                .unwrap();
        assert!(f.matches_doc(&row, Some(&doc)));
        assert!(!f.matches(&row));
        let g = Filter::parse("/status = 'WORKING' AND /venue IN ('XNAS', 'ARCX')").unwrap();
        assert!(g.matches_doc(&row, Some(&doc)));
        let hint = g.equality_hint().unwrap();
        assert_eq!(hint.path, vec!["status".to_string()]);
        let utf = Filter::parse("/symbol = 'ÄPL'").unwrap();
        assert!(utf.matches_doc(&row, Some(&json!({"symbol": "ÄPL"}))));
        assert!(Filter::parse("/a = 1 OR /b = 'x'")
            .unwrap()
            .equality_hint()
            .is_none());
    }

    /// Wave 8: malformed and extreme-size filter inputs must not panic.
    #[test]
    fn wave8_filter_parse_fuzz_smoke() {
        let seeds: &[&str] = &[
            "",
            " ",
            "/",
            "/x = '",
            "' OR 1=1 --",
            &"x".repeat(65_536),
            "/field LIKE '%'",
            "NOT A FILTER",
            "/a = 'b' AND ",
            "\u{0000}",
        ];
        for s in seeds {
            let _ = std::panic::catch_unwind(|| Filter::parse(s));
        }
        for s in seeds {
            let _ = Filter::parse(s);
        }
    }
}
