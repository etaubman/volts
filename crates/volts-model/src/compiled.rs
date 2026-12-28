//! Compiled expression plans with stable field IDs (Addendum X04).

use std::collections::HashMap;

use serde_json::Value;
use volts_instrument::{AllocationStats, ExpressionEngine, FilterEvaluator, TriBool};

use crate::filter_expr::{
    compare_ref_prepared, eval_expr, in_prepared_set, parse_expr, ArithOp, CmpOp, Expr, FieldRef,
    FieldSource, Func, LikePattern, Literal, ParseError, PreparedInSet, PreparedLit, ValueExpr,
    MAX_AST_NODES, MAX_NESTING,
};
use crate::value::{apply_func, arith, compare_vals, like_val, negate, Val};

pub const MAX_INSTRUCTIONS: usize = 512;
pub const MAX_STACK: usize = 64;

/// Bound on boolean plus value nodes in one plan.
pub const MAX_COMPILED_NODES: usize = 512;

#[derive(Debug, Clone)]
pub enum FlatNode {
    And(u16, u16),
    Or(u16, u16),
    Not(u16),
    Compare {
        field_id: u16,
        op: CmpOp,
        lit_id: u16,
    },
    In {
        field_id: u16,
        set_id: u16,
    },
    IsNull {
        field_id: u16,
        not: bool,
    },
    IsMissing {
        field_id: u16,
        not: bool,
    },
    /// `val_id` indexes [`CompiledPlan::values`], `pattern_id` [`CompiledPlan::patterns`].
    Like {
        val_id: u16,
        pattern_id: u16,
    },
    CompareValues {
        left: u16,
        op: CmpOp,
        right: u16,
    },
}

/// Flattened value expression; children always precede their parent.
#[derive(Debug, Clone)]
pub enum ValNode {
    Field(u16),
    /// String literal, by index into [`CompiledPlan::literals`].
    Str(u16),
    Int(i64),
    Float(f64),
    Bool(bool),
    Null,
    Neg(u16),
    Arith(ArithOp, u16, u16),
    Func(Func, u16),
}

#[derive(Debug, Clone)]
pub struct CompiledPlan {
    pub nodes: Vec<FlatNode>,
    pub literals: Vec<Literal>,
    pub sets: Vec<Vec<Literal>>,
    pub field_paths: Vec<Vec<String>>,
    pub values: Vec<ValNode>,
    pub patterns: Vec<LikePattern>,
    pub root: u16,
    pub auth_epoch: u64,
    plan_id: u64,
    prepared: Vec<PreparedLit>,
    #[allow(dead_code)]
    prepared_sets: Vec<Vec<PreparedLit>>,
    /// Indexed membership tables for homogeneous string `IN` lists (E27).
    in_sets: Vec<PreparedInSet>,
    /// Field paths read by this plan (E09).
    pub field_dependencies: Vec<Vec<String>>,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum CompileError {
    #[error("parse error: {0}")]
    Parse(#[from] ParseError),
    #[error("program too large")]
    TooLarge,
    #[error("{0} is not supported by the bytecode compiler")]
    Unsupported(&'static str),
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ValidateError {
    #[error("too many nodes")]
    TooManyNodes,
    #[error("invalid index")]
    InvalidIndex,
    #[error("backward reference")]
    BackwardRef,
}

pub struct CompiledFilter {
    plan: CompiledPlan,
}

impl CompiledFilter {
    pub fn compile(source: &str, auth_epoch: u64) -> Result<Self, CompileError> {
        let ast = parse_expr(source)?;
        Self::from_expr(&ast, auth_epoch)
    }

    pub fn from_expr(ast: &Expr, auth_epoch: u64) -> Result<Self, CompileError> {
        Ok(Self {
            plan: CompiledPlan::compile(ast, auth_epoch)?,
        })
    }

    pub fn plan(&self) -> &CompiledPlan {
        &self.plan
    }

    pub fn eval_hot(&self, row: &Value) -> TriBool {
        self.plan.eval(row)
    }

    pub fn eval_src<S: FieldSource + ?Sized>(&self, row: &S) -> TriBool {
        self.plan.eval(row)
    }
}

impl FilterEvaluator for CompiledFilter {
    fn evaluate_row(&self, row: &Value) -> TriBool {
        self.eval_hot(row)
    }
}

impl ExpressionEngine for CompiledFilter {
    fn plan_id(&self) -> u64 {
        self.plan.plan_id
    }
}

impl CompiledPlan {
    pub fn compile(ast: &Expr, auth_epoch: u64) -> Result<Self, CompileError> {
        let plan = Lowering::default().finish(ast, auth_epoch)?;
        validate_plan(&plan).map_err(|_| CompileError::TooLarge)?;
        Ok(plan)
    }

    pub fn plan_id(&self) -> u64 {
        self.plan_id
    }

    pub fn eval<S: FieldSource + ?Sized>(&self, row: &S) -> TriBool {
        eval_flat(self.root, self, row)
    }
}

#[derive(Default)]
struct Lowering {
    nodes: Vec<FlatNode>,
    literals: Vec<Literal>,
    sets: Vec<Vec<Literal>>,
    field_paths: Vec<Vec<String>>,
    path_table: HashMap<Vec<String>, u16>,
    values: Vec<ValNode>,
    patterns: Vec<LikePattern>,
}

fn id(len: usize) -> Result<u16, CompileError> {
    if len >= MAX_COMPILED_NODES {
        Err(CompileError::TooLarge)
    } else {
        Ok(len as u16)
    }
}

impl Lowering {
    fn finish(mut self, ast: &Expr, auth_epoch: u64) -> Result<CompiledPlan, CompileError> {
        let root = self.emit(ast)?;
        if self.nodes.len() + self.values.len() > MAX_COMPILED_NODES {
            return Err(CompileError::TooLarge);
        }

        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};
        let mut h = DefaultHasher::new();
        auth_epoch.hash(&mut h);
        for n in &self.nodes {
            format!("{n:?}").hash(&mut h);
        }
        for v in &self.values {
            format!("{v:?}").hash(&mut h);
        }
        for p in &self.patterns {
            (p.source(), p.is_sql()).hash(&mut h);
        }

        let prepared = self.literals.iter().map(PreparedLit::new).collect();
        let prepared_sets = self
            .sets
            .iter()
            .map(|s| s.iter().map(PreparedLit::new).collect())
            .collect();
        let in_sets = self
            .sets
            .iter()
            .map(|s| PreparedInSet::prepare(s))
            .collect();
        Ok(CompiledPlan {
            nodes: self.nodes,
            literals: self.literals,
            sets: self.sets,
            field_paths: self.field_paths.clone(),
            values: self.values,
            patterns: self.patterns,
            root,
            auth_epoch,
            plan_id: h.finish(),
            prepared,
            prepared_sets,
            in_sets,
            field_dependencies: self.field_paths,
        })
    }

    fn path(&mut self, path: &[String]) -> Result<u16, CompileError> {
        if let Some(&id) = self.path_table.get(path) {
            return Ok(id);
        }
        let fid = id(self.field_paths.len())?;
        self.field_paths.push(path.to_vec());
        self.path_table.insert(path.to_vec(), fid);
        Ok(fid)
    }

    fn lit(&mut self, lit: &Literal) -> Result<u16, CompileError> {
        if let Some(i) = self.literals.iter().position(|l| l == lit) {
            return Ok(i as u16);
        }
        let lid = id(self.literals.len())?;
        self.literals.push(lit.clone());
        Ok(lid)
    }

    fn push(&mut self, node: FlatNode) -> Result<u16, CompileError> {
        let nid = id(self.nodes.len())?;
        self.nodes.push(node);
        Ok(nid)
    }

    fn push_val(&mut self, node: ValNode) -> Result<u16, CompileError> {
        let vid = id(self.values.len())?;
        self.values.push(node);
        Ok(vid)
    }

    fn pattern(&mut self, pattern: &LikePattern) -> Result<u16, CompileError> {
        let pid = id(self.patterns.len())?;
        self.patterns.push(pattern.clone());
        Ok(pid)
    }

    fn emit(&mut self, expr: &Expr) -> Result<u16, CompileError> {
        match expr {
            Expr::And(l, r) => {
                let li = self.emit(l)?;
                let ri = self.emit(r)?;
                self.push(FlatNode::And(li, ri))
            }
            Expr::Or(l, r) => {
                let li = self.emit(l)?;
                let ri = self.emit(r)?;
                self.push(FlatNode::Or(li, ri))
            }
            Expr::Not(inner) => {
                let i = self.emit(inner)?;
                self.push(FlatNode::Not(i))
            }
            Expr::Compare { path, op, literal } => {
                let field_id = self.path(path)?;
                let lit_id = self.lit(literal)?;
                self.push(FlatNode::Compare {
                    field_id,
                    op: *op,
                    lit_id,
                })
            }
            Expr::In { path, values } => {
                let field_id = self.path(path)?;
                let set_id = id(self.sets.len())?;
                self.sets.push(values.clone());
                self.push(FlatNode::In { field_id, set_id })
            }
            Expr::IsNull { path, not } => {
                let field_id = self.path(path)?;
                self.push(FlatNode::IsNull {
                    field_id,
                    not: *not,
                })
            }
            Expr::IsMissing { path, not } => {
                let field_id = self.path(path)?;
                self.push(FlatNode::IsMissing {
                    field_id,
                    not: *not,
                })
            }
            Expr::Like { path, pattern } => {
                let fid = self.path(path)?;
                let val_id = self.push_val(ValNode::Field(fid))?;
                let pattern_id = self.pattern(pattern)?;
                self.push(FlatNode::Like { val_id, pattern_id })
            }
            Expr::LikeValue { operand, pattern } => {
                let val_id = self.emit_val(operand)?;
                let pattern_id = self.pattern(pattern)?;
                self.push(FlatNode::Like { val_id, pattern_id })
            }
            Expr::CompareValues { left, op, right } => {
                let left = self.emit_val(left)?;
                let right = self.emit_val(right)?;
                self.push(FlatNode::CompareValues {
                    left,
                    op: *op,
                    right,
                })
            }
        }
    }

    fn emit_val(&mut self, v: &ValueExpr) -> Result<u16, CompileError> {
        let node = match v {
            ValueExpr::Field(path) => ValNode::Field(self.path(path)?),
            ValueExpr::Lit(lit) => match Val::from_literal(lit) {
                Val::Str(_) => ValNode::Str(self.lit(lit)?),
                Val::Int(i) => ValNode::Int(i),
                Val::Float(f) => ValNode::Float(f),
                Val::Bool(b) => ValNode::Bool(b),
                _ => ValNode::Null,
            },
            ValueExpr::Neg(inner) => ValNode::Neg(self.emit_val(inner)?),
            ValueExpr::Arith(op, a, b) => {
                let a = self.emit_val(a)?;
                let b = self.emit_val(b)?;
                ValNode::Arith(*op, a, b)
            }
            ValueExpr::Func(f, inner) => ValNode::Func(*f, self.emit_val(inner)?),
        };
        self.push_val(node)
    }
}

fn validate_plan(plan: &CompiledPlan) -> Result<(), ValidateError> {
    if plan.nodes.len() + plan.values.len() > MAX_COMPILED_NODES {
        return Err(ValidateError::TooManyNodes);
    }
    let in_range = |i: u16, len: usize| {
        if (i as usize) < len {
            Ok(())
        } else {
            Err(ValidateError::InvalidIndex)
        }
    };
    let backward = |r: u16, at: usize| {
        if (r as usize) < at {
            Ok(())
        } else {
            Err(ValidateError::BackwardRef)
        }
    };
    for (i, node) in plan.nodes.iter().enumerate() {
        match node {
            FlatNode::And(a, b) | FlatNode::Or(a, b) => {
                backward(*a, i)?;
                backward(*b, i)?;
            }
            FlatNode::Not(a) => backward(*a, i)?,
            FlatNode::Compare {
                field_id, lit_id, ..
            } => {
                in_range(*field_id, plan.field_paths.len())?;
                in_range(*lit_id, plan.literals.len())?;
            }
            FlatNode::In { field_id, set_id } => {
                in_range(*field_id, plan.field_paths.len())?;
                in_range(*set_id, plan.sets.len())?;
            }
            FlatNode::IsNull { field_id, .. } | FlatNode::IsMissing { field_id, .. } => {
                in_range(*field_id, plan.field_paths.len())?
            }
            FlatNode::Like { val_id, pattern_id } => {
                in_range(*val_id, plan.values.len())?;
                in_range(*pattern_id, plan.patterns.len())?;
            }
            FlatNode::CompareValues { left, right, .. } => {
                in_range(*left, plan.values.len())?;
                in_range(*right, plan.values.len())?;
            }
        }
    }
    for (i, v) in plan.values.iter().enumerate() {
        match v {
            ValNode::Field(f) => in_range(*f, plan.field_paths.len())?,
            ValNode::Str(l) => in_range(*l, plan.literals.len())?,
            ValNode::Neg(a) | ValNode::Func(_, a) => backward(*a, i)?,
            ValNode::Arith(_, a, b) => {
                backward(*a, i)?;
                backward(*b, i)?;
            }
            ValNode::Int(_) | ValNode::Float(_) | ValNode::Bool(_) | ValNode::Null => {}
        }
    }
    in_range(plan.root, plan.nodes.len())?;
    Ok(())
}

fn tri(b: bool) -> TriBool {
    if b {
        TriBool::True
    } else {
        TriBool::False
    }
}

fn eval_flat<S: FieldSource + ?Sized>(node_id: u16, plan: &CompiledPlan, row: &S) -> TriBool {
    match &plan.nodes[node_id as usize] {
        FlatNode::And(l, r) => {
            let lv = eval_flat(*l, plan, row);
            if matches!(lv, TriBool::False) {
                return TriBool::False;
            }
            lv.and(eval_flat(*r, plan, row))
        }
        FlatNode::Or(l, r) => {
            let lv = eval_flat(*l, plan, row);
            if matches!(lv, TriBool::True) {
                return TriBool::True;
            }
            lv.or(eval_flat(*r, plan, row))
        }
        FlatNode::Not(inner) => eval_flat(*inner, plan, row).negate(),
        FlatNode::Compare {
            field_id,
            op,
            lit_id,
        } => compare_ref_prepared(
            row.field(&plan.field_paths[*field_id as usize]),
            *op,
            &plan.prepared[*lit_id as usize],
        ),
        FlatNode::In { field_id, set_id } => in_prepared_set(
            row.field(&plan.field_paths[*field_id as usize]),
            &plan.in_sets[*set_id as usize],
        ),
        FlatNode::IsNull { field_id, not } => {
            let is_null = matches!(
                row.field(&plan.field_paths[*field_id as usize]),
                FieldRef::Null
            );
            tri(is_null != *not)
        }
        FlatNode::IsMissing { field_id, not } => {
            let is_missing = matches!(
                row.field(&plan.field_paths[*field_id as usize]),
                FieldRef::Missing
            );
            tri(is_missing != *not)
        }
        FlatNode::Like { val_id, pattern_id } => like_val(
            &eval_val(*val_id, plan, row),
            &plan.patterns[*pattern_id as usize],
        ),
        FlatNode::CompareValues { left, op, right } => compare_vals(
            &eval_val(*left, plan, row),
            *op,
            &eval_val(*right, plan, row),
        ),
    }
}

fn eval_val<'a, S: FieldSource + ?Sized>(id: u16, plan: &'a CompiledPlan, row: &'a S) -> Val<'a> {
    match &plan.values[id as usize] {
        ValNode::Field(f) => Val::from_field(row.field(&plan.field_paths[*f as usize])),
        ValNode::Str(l) => Val::from_literal(&plan.literals[*l as usize]),
        ValNode::Int(i) => Val::Int(*i),
        ValNode::Float(f) => Val::Float(*f),
        ValNode::Bool(b) => Val::Bool(*b),
        ValNode::Null => Val::Null,
        ValNode::Neg(a) => negate(&eval_val(*a, plan, row)),
        ValNode::Arith(op, a, b) => arith(*op, &eval_val(*a, plan, row), &eval_val(*b, plan, row)),
        ValNode::Func(f, a) => apply_func(*f, eval_val(*a, plan, row)),
    }
}

/// Validate bytecode limits for fuzzed / untrusted instruction streams.
pub fn validate_instruction_limits(nodes: usize) -> Result<(), ValidateError> {
    if nodes > MAX_COMPILED_NODES || nodes > MAX_INSTRUCTIONS {
        Err(ValidateError::TooManyNodes)
    } else {
        Ok(())
    }
}

pub fn verify_x04() -> anyhow::Result<()> {
    use crate::filter::Filter;
    use crate::gates::{generate_v05_expressions, generate_v05_rows};
    use volts_instrument::FilterEvaluator;

    let rows = generate_v05_rows(1_000);
    let exprs = generate_v05_expressions(10_000)?;
    for (i, expr) in exprs.iter().enumerate() {
        let scan = Filter::parse(&expr.source)?;
        let compiled = CompiledFilter::from_expr(&expr.ast, 1)?;
        for (j, row) in rows.iter().enumerate() {
            let a = scan.evaluate_row(row);
            let b = compiled.evaluate_row(row);
            let c = eval_expr(&expr.ast, row);
            if a != b || a != c {
                anyhow::bail!(
                    "X04 FAIL: mismatch expr {i} row {j} scan={a:?} comp={b:?} ref={c:?}"
                );
            }
        }
    }

    validate_instruction_limits(999).expect_err("expected reject");
    validate_instruction_limits(10).ok();

    let c1 = CompiledFilter::compile("/region = 'EMEA'", 1)?;
    let c2 = CompiledFilter::compile("/region = 'EMEA'", 2)?;
    if c1.plan_id() == c2.plan_id() {
        anyhow::bail!("X04 FAIL: auth epoch must change plan id");
    }

    let compiled = CompiledFilter::compile("/region = 'EMEA'", 1)?;
    let row = serde_json::json!({"region": "EMEA", "status": "WORKING"});
    let stats = AllocationStats::default();
    let before = stats.snapshot().allocations;
    for _ in 0..100_000 {
        let _ = compiled.eval_hot(&row);
    }
    if stats.snapshot().allocations != before {
        anyhow::bail!("X04 FAIL: hot eval recorded allocations");
    }

    println!(
        "X04 PASS ({} expression-row pairs)",
        exprs.len() * rows.len()
    );
    let _ = (MAX_AST_NODES, MAX_NESTING, MAX_STACK, MAX_COMPILED_NODES);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filter_expr::{eval_expr, eval_expr_src};
    use crate::gates::{generate_v05_expressions, generate_v05_rows};
    use serde_json::json;

    #[test]
    fn in_list_sorted_matches_reference() {
        use crate::filter_expr::{eval_expr, parse_expr, IN_SORTED_CROSSOVER};
        let members: Vec<String> = (0..32).map(|i| format!("'v{i:03}'")).collect();
        let src = format!("/sym IN ({})", members.join(", "));
        let ast = parse_expr(&src).unwrap();
        let compiled = CompiledFilter::from_expr(&ast, 1).unwrap();
        assert!(matches!(
            compiled.plan().in_sets[0],
            crate::filter_expr::PreparedInSet::SortedStr(_)
        ));
        let hit = serde_json::json!({"sym": "v031"});
        let miss = serde_json::json!({"sym": "v999"});
        assert_eq!(compiled.eval_hot(&hit), eval_expr(&ast, &hit));
        assert_eq!(compiled.eval_hot(&miss), eval_expr(&ast, &miss));
        let small: Vec<_> = (0..IN_SORTED_CROSSOVER.saturating_sub(1))
            .map(|i| format!("'s{i}'"))
            .collect();
        let small_src = format!("/x IN ({})", small.join(", "));
        let small_ast = parse_expr(&small_src).unwrap();
        let small_c = CompiledFilter::from_expr(&small_ast, 1).unwrap();
        assert!(matches!(
            small_c.plan().in_sets[0],
            crate::filter_expr::PreparedInSet::Mixed(_)
        ));
    }

    #[test]
    fn missing_field_compare_is_unknown() {
        let ast = parse_expr("/tag = 'v0'").unwrap();
        let compiled = CompiledFilter::from_expr(&ast, 1).unwrap();
        let rows = generate_v05_rows(1);
        let row = &rows[0];
        assert_eq!(compiled.eval_hot(row), TriBool::Unknown);
        assert_eq!(eval_expr(&ast, row), TriBool::Unknown);
    }

    #[test]
    fn compiled_matches_oracle_expr0_row0() {
        let rows = generate_v05_rows(1);
        let exprs = generate_v05_expressions(1).unwrap();
        let compiled = CompiledFilter::from_expr(&exprs[0].ast, 1).unwrap();
        let a = eval_expr(&exprs[0].ast, &rows[0]);
        let b = compiled.eval_hot(&rows[0]);
        assert_eq!(a, b, "src={}", exprs[0].source);
    }

    #[test]
    fn like_and_value_expressions_compile() {
        let c = CompiledFilter::compile("UPPER(/sym) LIKE 'AA%' AND /qty * /px > 1000", 1).unwrap();
        let plan = c.plan();
        assert!(plan
            .nodes
            .iter()
            .any(|n| matches!(n, FlatNode::Like { .. })));
        assert!(plan
            .nodes
            .iter()
            .any(|n| matches!(n, FlatNode::CompareValues { .. })));
        assert_eq!(plan.patterns.len(), 1);
        let row = json!({"sym": "aapl", "qty": 100, "px": 12.5});
        assert_eq!(c.eval_hot(&row), TriBool::True);
        let a = CompiledFilter::compile("/s LIKE 'x%'", 1).unwrap();
        let b = CompiledFilter::compile("/s LIKE 'y%'", 1).unwrap();
        assert_ne!(
            a.plan_id(),
            b.plan_id(),
            "pattern is part of the plan identity"
        );
    }

    #[test]
    fn validation_rejects_bad_indexes() {
        let mut plan = CompiledPlan::compile(&parse_expr("/a + 1 > /b").unwrap(), 1).unwrap();
        assert!(validate_plan(&plan).is_ok());
        plan.values.push(ValNode::Neg(99));
        assert_eq!(validate_plan(&plan), Err(ValidateError::BackwardRef));
        plan.values.pop();
        plan.nodes.push(FlatNode::Like {
            val_id: 0,
            pattern_id: 3,
        });
        assert_eq!(validate_plan(&plan), Err(ValidateError::InvalidIndex));
        let wide = format!("/a{} = 1", " + /b".repeat(100));
        assert!(CompiledPlan::compile(&parse_expr(&wide).unwrap(), 1).is_ok());
    }

    /// Deterministic generator of filters over the grammar, including value expressions.
    struct Gen(u64);

    impl Gen {
        fn next(&mut self) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            self.0 >> 33
        }

        fn pick<'a>(&mut self, xs: &[&'a str]) -> &'a str {
            xs[(self.next() as usize) % xs.len()]
        }

        fn value(&mut self, depth: u32) -> String {
            let fields = [
                "/sym",
                "/qty",
                "/px",
                "/bid",
                "/ask",
                "/pnl",
                "/nstr",
                "/nul",
                "/missing",
                "/flag",
                "/nested/x",
                "/big",
                "/z",
                "/region",
                "/filled",
                "/obj",
            ];
            let lits = [
                "0",
                "1",
                "-3",
                "2.5",
                "100",
                "'AAPL'",
                "'aapl'",
                "'7'",
                "NULL",
                "TRUE",
                "9223372036854775807",
            ];
            if depth == 0 {
                return if self.next() % 2 == 0 {
                    self.pick(&fields).to_string()
                } else {
                    self.pick(&lits).to_string()
                };
            }
            match self.next() % 7 {
                0 | 1 => self.pick(&fields).to_string(),
                2 => self.pick(&lits).to_string(),
                3 => format!(
                    "{} {} {}",
                    self.value(depth - 1),
                    self.pick(&["+", "-", "*", "/"]),
                    self.value(depth - 1)
                ),
                4 => format!("({})", self.value(depth - 1)),
                5 => format!("-{}", self.value(depth - 1)),
                _ => format!(
                    "{}({})",
                    self.pick(&["UPPER", "lower", "Len", "ABS"]),
                    self.value(depth - 1)
                ),
            }
        }

        fn pred(&mut self) -> String {
            let f = self.pick(&[
                "/sym", "/qty", "/px", "/nul", "/missing", "/region", "/filled",
            ]);
            match self.next() % 9 {
                0 => format!("{f} IS NULL"),
                1 => format!("{f} IS NOT MISSING"),
                2 => format!("{f} IN ('AAPL', 100, 2.5, 'EMEA')"),
                3 => format!(
                    "{} {}LIKE '{}'",
                    self.value(1),
                    self.pick(&["", "NOT "]),
                    self.pick(&["AA%", "%pl", "%A%", "_A__%", "^a", "[0-9]", "E%A", "%"])
                ),
                4 => format!("{f} BETWEEN 1 AND 100.5"),
                _ => format!(
                    "{} {} {}",
                    self.value(2),
                    self.pick(&["=", "!=", "<", "<=", ">", ">="]),
                    self.value(2)
                ),
            }
        }

        fn expr(&mut self, depth: u32) -> String {
            if depth == 0 {
                return self.pred();
            }
            match self.next() % 5 {
                0 => format!("{} AND {}", self.expr(depth - 1), self.expr(depth - 1)),
                1 => format!("({} OR {})", self.expr(depth - 1), self.expr(depth - 1)),
                2 => format!("NOT ({})", self.expr(depth - 1)),
                _ => self.pred(),
            }
        }
    }

    fn sample_rows() -> Vec<Value> {
        let syms = ["AAPL", "aapl", "AA", "ÄPL", "MSFT", "", "7", "Apple"];
        let mut rows = Vec::new();
        for i in 0..48i64 {
            let mut m = serde_json::Map::new();
            m.insert("sym".into(), json!(syms[i as usize % syms.len()]));
            if i % 5 != 0 {
                m.insert("qty".into(), json!(i * 25));
            }
            m.insert("px".into(), json!(1.5 + i as f64));
            m.insert("bid".into(), json!(i));
            m.insert("ask".into(), json!(i as f64 + 0.5));
            m.insert("pnl".into(), json!(if i % 2 == 0 { -i } else { i }));
            m.insert(
                "nstr".into(),
                json!(["7", "2.5", "x", "-3"][i as usize % 4]),
            );
            m.insert("nul".into(), Value::Null);
            m.insert("flag".into(), json!(i % 3 == 0));
            m.insert("nested".into(), json!({"x": i % 4}));
            m.insert(
                "big".into(),
                if i % 2 == 0 {
                    json!(i64::MAX)
                } else {
                    json!(u64::MAX)
                },
            );
            m.insert("z".into(), json!(if i % 7 == 0 { 0 } else { 2 }));
            m.insert("region".into(), json!(["EMEA", "AMER"][i as usize % 2]));
            m.insert("filled".into(), json!(i));
            m.insert("obj".into(), json!({"k": 1}));
            rows.push(Value::Object(m));
        }
        rows
    }

    #[test]
    fn compiled_equals_interpreted_on_generated_filters() {
        let rows = sample_rows();
        let order = crate::record::OrderRow {
            key: "k".into(),
            region: "APAC".into(),
            status: "WORKING".into(),
            filled: Some(7),
        };
        let mut g = Gen(0x5eed);
        let (mut checked, mut new_forms, mut trues) = (0usize, 0usize, 0usize);
        for _ in 0..3_000 {
            let src = g.expr(3);
            let ast = parse_expr(&src).unwrap_or_else(|e| panic!("{src}: {e}"));
            let compiled = CompiledFilter::from_expr(&ast, 1).unwrap();
            if src.contains("LIKE") || matches!(ast, Expr::CompareValues { .. }) {
                new_forms += 1;
            }
            for row in &rows {
                let want = eval_expr(&ast, row);
                assert_eq!(compiled.eval_hot(row), want, "{src} on {row}");
                trues += (want == TriBool::True) as usize;
                let doc = crate::filter::RowDoc {
                    row: &order,
                    doc: Some(row),
                };
                assert_eq!(compiled.eval_src(&doc), eval_expr_src(&ast, &doc), "{src}");
                checked += 1;
            }
        }
        assert!(new_forms > 500, "generator covers the new forms");
        assert!(trues > checked / 20, "generator is not trivially false");
    }
}
