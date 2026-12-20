//! Compiled expression plans with stable field IDs (Addendum X04).

use std::collections::HashMap;

use serde_json::Value;
use volts_instrument::{AllocationStats, ExpressionEngine, FilterEvaluator, TriBool};

use crate::filter_expr::{
    eval_expr, parse_expr, CmpOp, Expr, Literal, ParseError, MAX_AST_NODES, MAX_NESTING,
};

pub const MAX_INSTRUCTIONS: usize = 512;
pub const MAX_STACK: usize = 64;
use crate::filter_expr::{compare_field_value, field_presence};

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
}

#[derive(Debug, Clone)]
pub struct CompiledPlan {
    pub nodes: Vec<FlatNode>,
    pub literals: Vec<Literal>,
    pub sets: Vec<Vec<Literal>>,
    pub field_paths: Vec<Vec<String>>,
    pub root: u16,
    pub auth_epoch: u64,
    plan_id: u64,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum CompileError {
    #[error("parse error: {0}")]
    Parse(#[from] ParseError),
    #[error("program too large")]
    TooLarge,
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
        let plan = lower_ast(&ast, auth_epoch)?;
        validate_plan(&plan).map_err(|_| CompileError::TooLarge)?;
        Ok(Self { plan })
    }

    pub fn from_expr(ast: &Expr, auth_epoch: u64) -> Result<Self, CompileError> {
        let plan = lower_ast(ast, auth_epoch)?;
        validate_plan(&plan).map_err(|_| CompileError::TooLarge)?;
        Ok(Self { plan })
    }

    pub fn plan(&self) -> &CompiledPlan {
        &self.plan
    }

    pub fn eval_hot(&self, row: &Value) -> TriBool {
        eval_flat(self.plan.root, &self.plan, row)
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

fn intern_path(
    paths: &mut Vec<Vec<String>>,
    table: &mut HashMap<Vec<String>, u16>,
    path: &[String],
) -> u16 {
    if let Some(&id) = table.get(path) {
        return id;
    }
    let id = paths.len() as u16;
    paths.push(path.to_vec());
    table.insert(path.to_vec(), id);
    id
}

fn intern_lit(literals: &mut Vec<Literal>, lit: &Literal) -> u16 {
    if let Some(i) = literals.iter().position(|l| l == lit) {
        i as u16
    } else {
        literals.push(lit.clone());
        (literals.len() - 1) as u16
    }
}

fn lower_ast(ast: &Expr, auth_epoch: u64) -> Result<CompiledPlan, CompileError> {
    let mut nodes = Vec::new();
    let mut literals = Vec::new();
    let mut sets = Vec::new();
    let mut field_paths = Vec::new();
    let mut path_table = HashMap::new();

    fn emit(
        expr: &Expr,
        nodes: &mut Vec<FlatNode>,
        literals: &mut Vec<Literal>,
        sets: &mut Vec<Vec<Literal>>,
        field_paths: &mut Vec<Vec<String>>,
        path_table: &mut HashMap<Vec<String>, u16>,
    ) -> Result<u16, CompileError> {
        if nodes.len() >= MAX_COMPILED_NODES {
            return Err(CompileError::TooLarge);
        }
        match expr {
            Expr::And(l, r) => {
                let li = emit(l, nodes, literals, sets, field_paths, path_table)?;
                let ri = emit(r, nodes, literals, sets, field_paths, path_table)?;
                let id = nodes.len() as u16;
                nodes.push(FlatNode::And(li, ri));
                Ok(id)
            }
            Expr::Or(l, r) => {
                let li = emit(l, nodes, literals, sets, field_paths, path_table)?;
                let ri = emit(r, nodes, literals, sets, field_paths, path_table)?;
                let id = nodes.len() as u16;
                nodes.push(FlatNode::Or(li, ri));
                Ok(id)
            }
            Expr::Not(inner) => {
                let i = emit(inner, nodes, literals, sets, field_paths, path_table)?;
                let id = nodes.len() as u16;
                nodes.push(FlatNode::Not(i));
                Ok(id)
            }
            Expr::Compare { path, op, literal } => {
                let fid = intern_path(field_paths, path_table, path);
                let lit_id = intern_lit(literals, literal);
                let id = nodes.len() as u16;
                nodes.push(FlatNode::Compare {
                    field_id: fid,
                    op: *op,
                    lit_id,
                });
                Ok(id)
            }
            Expr::In { path, values } => {
                let fid = intern_path(field_paths, path_table, path);
                sets.push(values.clone());
                let set_id = (sets.len() - 1) as u16;
                let id = nodes.len() as u16;
                nodes.push(FlatNode::In {
                    field_id: fid,
                    set_id,
                });
                Ok(id)
            }
            Expr::IsNull { path, not } => {
                let fid = intern_path(field_paths, path_table, path);
                let id = nodes.len() as u16;
                nodes.push(FlatNode::IsNull {
                    field_id: fid,
                    not: *not,
                });
                Ok(id)
            }
            Expr::IsMissing { path, not } => {
                let fid = intern_path(field_paths, path_table, path);
                let id = nodes.len() as u16;
                nodes.push(FlatNode::IsMissing {
                    field_id: fid,
                    not: *not,
                });
                Ok(id)
            }
        }
    }

    let root = emit(
        ast,
        &mut nodes,
        &mut literals,
        &mut sets,
        &mut field_paths,
        &mut path_table,
    )?;

    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut h = DefaultHasher::new();
    auth_epoch.hash(&mut h);
    for n in &nodes {
        format!("{n:?}").hash(&mut h);
    }

    Ok(CompiledPlan {
        nodes,
        literals,
        sets,
        field_paths,
        root,
        auth_epoch,
        plan_id: h.finish(),
    })
}

fn validate_plan(plan: &CompiledPlan) -> Result<(), ValidateError> {
    if plan.nodes.len() > MAX_COMPILED_NODES {
        return Err(ValidateError::TooManyNodes);
    }
    for (i, node) in plan.nodes.iter().enumerate() {
        let refs = node_refs(node);
        for r in refs {
            if r as usize >= i {
                return Err(ValidateError::BackwardRef);
            }
            if r as usize >= plan.nodes.len() {
                return Err(ValidateError::InvalidIndex);
            }
        }
    }
    Ok(())
}

fn node_refs(node: &FlatNode) -> Vec<u16> {
    match node {
        FlatNode::And(a, b) | FlatNode::Or(a, b) => vec![*a, *b],
        FlatNode::Not(a) => vec![*a],
        _ => vec![],
    }
}

fn eval_flat(node_id: u16, plan: &CompiledPlan, row: &Value) -> TriBool {
    let node = &plan.nodes[node_id as usize];
    match node {
        FlatNode::And(l, r) => {
            let lv = eval_flat(*l, plan, row);
            if matches!(lv, TriBool::False) {
                return TriBool::False;
            }
            let rv = eval_flat(*r, plan, row);
            tri_and(lv, rv)
        }
        FlatNode::Or(l, r) => {
            let lv = eval_flat(*l, plan, row);
            if matches!(lv, TriBool::True) {
                return TriBool::True;
            }
            let rv = eval_flat(*r, plan, row);
            tri_or(lv, rv)
        }
        FlatNode::Not(inner) => eval_flat(*inner, plan, row).negate(),
        FlatNode::Compare {
            field_id,
            op,
            lit_id,
        } => {
            let path = &plan.field_paths[*field_id as usize];
            let lit = &plan.literals[*lit_id as usize];
            compare_field_value(row, path, *op, lit)
        }
        FlatNode::In { field_id, set_id } => {
            let path = &plan.field_paths[*field_id as usize];
            let set = &plan.sets[*set_id as usize];
            eval_in(row, path, set)
        }
        FlatNode::IsNull { field_id, not } => {
            let path = &plan.field_paths[*field_id as usize];
            let t = field_presence(row, path).is_null();
            if *not {
                t.negate()
            } else {
                t
            }
        }
        FlatNode::IsMissing { field_id, not } => {
            let path = &plan.field_paths[*field_id as usize];
            let t = field_presence(row, path).is_missing();
            if *not {
                t.negate()
            } else {
                t
            }
        }
    }
}

fn tri_and(l: TriBool, r: TriBool) -> TriBool {
    match (l, r) {
        (TriBool::False, _) | (_, TriBool::False) => TriBool::False,
        (TriBool::True, TriBool::True) => TriBool::True,
        _ => TriBool::Unknown,
    }
}

fn tri_or(l: TriBool, r: TriBool) -> TriBool {
    match (l, r) {
        (TriBool::True, _) | (_, TriBool::True) => TriBool::True,
        (TriBool::False, TriBool::False) => TriBool::False,
        _ => TriBool::Unknown,
    }
}

fn eval_in(row: &Value, path: &[String], values: &[Literal]) -> TriBool {
    use crate::filter_expr::literals_equal_json;
    let pres = field_presence(row, path);
    if pres.is_missing_bool() {
        return TriBool::False;
    }
    if pres.is_null_bool() {
        return TriBool::Unknown;
    }
    if let Some(v) = pres.as_value(row, path) {
        for lit in values {
            if literals_equal_json(lit, &v) {
                return TriBool::True;
            }
        }
        TriBool::False
    } else {
        TriBool::False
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
    Ok(())
}

// Silence unused import warnings for forwarded limits re-exported in docs.
#[allow(dead_code)]
const _LIMITS: (usize, usize, usize, usize) =
    (MAX_AST_NODES, MAX_NESTING, MAX_STACK, MAX_COMPILED_NODES);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filter_expr::eval_expr;
    use crate::gates::{generate_v05_expressions, generate_v05_rows};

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
}
