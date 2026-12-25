use serde_json::Value;
use thiserror::Error;
use volts_instrument::TriBool;

pub use crate::like::LikePattern;
use crate::value::{apply_func, arith, compare_vals, like_val, negate, Val};
pub use crate::value::{ArithOp, Func, ValueExpr};

pub const MAX_EXPR_BYTES: usize = 4096;
pub const MAX_AST_NODES: usize = 128;
pub const MAX_NESTING: usize = 16;
pub const MAX_IN_VALUES: usize = 256;
/// Homogeneous string `IN` lists at or above this length use a sorted table (E27).
pub const IN_SORTED_CROSSOVER: usize = 8;

#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Not(Box<Expr>),
    Compare {
        path: Vec<String>,
        op: CmpOp,
        literal: Literal,
    },
    In {
        path: Vec<String>,
        values: Vec<Literal>,
    },
    IsNull {
        path: Vec<String>,
        not: bool,
    },
    IsMissing {
        path: Vec<String>,
        not: bool,
    },
    /// `LIKE` on a string field uses a regex or an anchored SQL pattern (see [`LikePattern`]).
    Like {
        path: Vec<String>,
        pattern: LikePattern,
    },
    /// `LIKE` on a computed operand (`UPPER(/sym) LIKE 'AA%'`).
    LikeValue {
        operand: ValueExpr,
        pattern: LikePattern,
    },
    /// Comparison that is not `path op literal` (`/bid < /ask`, `/qty * /px > 1000`).
    CompareValues {
        left: ValueExpr,
        op: CmpOp,
        right: ValueExpr,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl CmpOp {
    /// The operator with its operands swapped (`a < b` iff `b > a`).
    pub fn flip(self) -> Self {
        match self {
            CmpOp::Eq => CmpOp::Eq,
            CmpOp::Ne => CmpOp::Ne,
            CmpOp::Lt => CmpOp::Gt,
            CmpOp::Le => CmpOp::Ge,
            CmpOp::Gt => CmpOp::Lt,
            CmpOp::Ge => CmpOp::Le,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Literal {
    Str(String),
    Int(i64),
    Dec(String),
    Bool(bool),
    Null,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ParseError {
    #[error("empty expression")]
    Empty,
    #[error("expression exceeds {MAX_EXPR_BYTES} bytes")]
    TooLarge,
    #[error("too many AST nodes (max {MAX_AST_NODES})")]
    TooManyNodes,
    #[error("nesting too deep (max {MAX_NESTING})")]
    TooDeep,
    #[error("too many IN values (max {MAX_IN_VALUES})")]
    TooManyInValues,
    #[error("unsupported or invalid syntax near byte {0}")]
    InvalidAt(usize),
    #[error("incompatible comparison types")]
    IncompatibleTypes,
}

/// A parenthesized group is either a boolean expression or the start of a value
/// expression (`(/a + 1) * 2 > 3`); deciding after the group avoids backtracking.
enum Term {
    Bool(Expr),
    Val(ValueExpr),
}

struct Parser<'a> {
    input: &'a str,
    pos: usize,
    nodes: usize,
}

impl<'a> Parser<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            input,
            pos: 0,
            nodes: 0,
        }
    }

    fn bump_node(&mut self) -> Result<(), ParseError> {
        self.nodes += 1;
        if self.nodes > MAX_AST_NODES {
            Err(ParseError::TooManyNodes)
        } else {
            Ok(())
        }
    }

    fn check_depth(depth: usize) -> Result<(), ParseError> {
        if depth > MAX_NESTING {
            Err(ParseError::TooDeep)
        } else {
            Ok(())
        }
    }

    fn parse_top(mut self) -> Result<Expr, ParseError> {
        self.skip_ws();
        if self.input.is_empty() {
            return Err(ParseError::Empty);
        }
        let expr = self.parse_or(0)?;
        self.skip_ws();
        if self.pos < self.input.len() {
            return Err(ParseError::InvalidAt(self.pos));
        }
        Ok(expr)
    }

    fn bool_only(&self, t: Term) -> Result<Expr, ParseError> {
        match t {
            Term::Bool(e) => Ok(e),
            Term::Val(_) => Err(ParseError::InvalidAt(self.pos)),
        }
    }

    fn parse_or(&mut self, depth: usize) -> Result<Expr, ParseError> {
        let t = self.parse_or_term(depth)?;
        self.bool_only(t)
    }

    fn parse_or_term(&mut self, depth: usize) -> Result<Term, ParseError> {
        Self::check_depth(depth)?;
        let first = self.parse_and_term(depth)?;
        let Term::Bool(mut left) = first else {
            return Ok(first);
        };
        loop {
            self.skip_ws();
            if self.consume_ci("OR") {
                self.bump_node()?;
                let right = self.parse_and(depth)?;
                left = Expr::Or(Box::new(left), Box::new(right));
            } else {
                break;
            }
        }
        Ok(Term::Bool(left))
    }

    fn parse_and(&mut self, depth: usize) -> Result<Expr, ParseError> {
        let t = self.parse_and_term(depth)?;
        self.bool_only(t)
    }

    fn parse_and_term(&mut self, depth: usize) -> Result<Term, ParseError> {
        Self::check_depth(depth)?;
        let first = self.parse_unary_term(depth)?;
        let Term::Bool(mut left) = first else {
            return Ok(first);
        };
        loop {
            self.skip_ws();
            if self.consume_ci("AND") {
                self.bump_node()?;
                let right = self.parse_unary(depth)?;
                left = Expr::And(Box::new(left), Box::new(right));
            } else {
                break;
            }
        }
        Ok(Term::Bool(left))
    }

    fn parse_unary(&mut self, depth: usize) -> Result<Expr, ParseError> {
        let t = self.parse_unary_term(depth)?;
        self.bool_only(t)
    }

    fn parse_unary_term(&mut self, depth: usize) -> Result<Term, ParseError> {
        Self::check_depth(depth)?;
        self.skip_ws();
        if self.consume_ci("NOT") {
            self.bump_node()?;
            let inner = self.parse_unary(depth + 1)?;
            return Ok(Term::Bool(Expr::Not(Box::new(inner))));
        }
        if self.peek_char() == Some('(') {
            self.pos += 1;
            let inner = self.parse_or_term(depth + 1)?;
            self.expect_char(')')?;
            return match inner {
                Term::Bool(e) => Ok(Term::Bool(e)),
                Term::Val(v) => {
                    let v = self.continue_value(v, depth)?;
                    self.predicate_or_value(v, depth)
                }
            };
        }
        self.bump_node()?;
        let v = self.parse_value(depth)?;
        self.predicate_or_value(v, depth)
    }

    fn predicate_or_value(&mut self, v: ValueExpr, depth: usize) -> Result<Term, ParseError> {
        self.skip_ws();
        let rest = &self.input[self.pos..];
        let is_predicate = rest.starts_with(['=', '!', '<', '>'])
            || ["IS", "IN", "LIKE", "NOT", "BETWEEN"]
                .iter()
                .any(|w| self.peek_ci(w));
        if is_predicate {
            Ok(Term::Bool(self.parse_predicate_tail(v, depth)?))
        } else {
            Ok(Term::Val(v))
        }
    }

    fn field_path(&self, v: ValueExpr) -> Result<Vec<String>, ParseError> {
        match v {
            ValueExpr::Field(path) => Ok(path),
            _ => Err(ParseError::InvalidAt(self.pos)),
        }
    }

    fn parse_predicate_tail(&mut self, v: ValueExpr, depth: usize) -> Result<Expr, ParseError> {
        self.skip_ws();
        if self.consume_ci("IS") {
            let path = self.field_path(v)?;
            let not = self.consume_ci("NOT");
            self.skip_ws();
            if self.consume_ci("NULL") {
                return Ok(Expr::IsNull { path, not });
            }
            if self.consume_ci("MISSING") {
                return Ok(Expr::IsMissing { path, not });
            }
            return Err(ParseError::InvalidAt(self.pos));
        }
        if self.consume_ci("IN") {
            let path = self.field_path(v)?;
            self.skip_ws();
            if self.peek_char() != Some('(') {
                return Err(ParseError::InvalidAt(self.pos));
            }
            self.pos += 1;
            let mut values = Vec::new();
            loop {
                self.skip_ws();
                if self.peek_char() == Some(')') {
                    self.pos += 1;
                    break;
                }
                if !values.is_empty() {
                    if self.peek_char() != Some(',') {
                        return Err(ParseError::InvalidAt(self.pos));
                    }
                    self.pos += 1;
                }
                values.push(self.parse_literal()?);
                if values.len() > MAX_IN_VALUES {
                    return Err(ParseError::TooManyInValues);
                }
            }
            if values.is_empty() {
                return Err(ParseError::InvalidAt(self.pos));
            }
            return Ok(Expr::In { path, values });
        }
        let negated = self.consume_ci("NOT");
        if self.consume_ci("LIKE") {
            self.skip_ws();
            let at = self.pos;
            let src = self.parse_quoted_string()?;
            let pattern = LikePattern::new(&src).ok_or(ParseError::InvalidAt(at))?;
            let like = match v {
                ValueExpr::Field(path) => Expr::Like { path, pattern },
                operand => Expr::LikeValue { operand, pattern },
            };
            if negated {
                self.bump_node()?;
                return Ok(Expr::Not(Box::new(like)));
            }
            return Ok(like);
        }
        if negated {
            return Err(ParseError::InvalidAt(self.pos));
        }
        if self.consume_ci("BETWEEN") {
            let lo = self.parse_literal()?;
            if !self.consume_ci("AND") {
                return Err(ParseError::InvalidAt(self.pos));
            }
            let hi = self.parse_literal()?;
            self.bump_node()?;
            self.bump_node()?;
            let lo_cmp = lower_compare(v.clone(), CmpOp::Ge, ValueExpr::Lit(lo));
            let hi_cmp = lower_compare(v, CmpOp::Le, ValueExpr::Lit(hi));
            return Ok(Expr::And(Box::new(lo_cmp), Box::new(hi_cmp)));
        }
        let op = self.parse_cmp()?;
        let right = self.parse_value(depth)?;
        Ok(lower_compare(v, op, right))
    }

    fn parse_value(&mut self, depth: usize) -> Result<ValueExpr, ParseError> {
        let first = self.parse_value_unary(depth)?;
        self.continue_value(first, depth)
    }

    /// Continue `* /` then `+ -` loops after an already-parsed leading operand.
    fn continue_value(&mut self, seed: ValueExpr, depth: usize) -> Result<ValueExpr, ParseError> {
        let mut left = self.continue_product(seed, depth)?;
        loop {
            self.skip_ws();
            let op = match self.peek_char() {
                Some('+') => ArithOp::Add,
                Some('-') => ArithOp::Sub,
                _ => break,
            };
            self.pos += 1;
            self.bump_node()?;
            let first = self.parse_value_unary(depth)?;
            let right = self.continue_product(first, depth)?;
            left = ValueExpr::Arith(op, Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn continue_product(&mut self, seed: ValueExpr, depth: usize) -> Result<ValueExpr, ParseError> {
        let mut left = seed;
        loop {
            self.skip_ws();
            let op = match self.peek_char() {
                Some('*') => ArithOp::Mul,
                Some('/') => ArithOp::Div,
                _ => break,
            };
            self.pos += 1;
            self.bump_node()?;
            let right = self.parse_value_unary(depth)?;
            left = ValueExpr::Arith(op, Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_value_unary(&mut self, depth: usize) -> Result<ValueExpr, ParseError> {
        Self::check_depth(depth)?;
        self.skip_ws();
        if self.peek_char() != Some('-') {
            return self.parse_value_primary(depth);
        }
        let next = self.input[self.pos + 1..].chars().next();
        if next.is_some_and(|c| c.is_ascii_digit() || c == '.') {
            return Ok(ValueExpr::Lit(self.parse_literal()?));
        }
        self.pos += 1;
        self.bump_node()?;
        let inner = self.parse_value_unary(depth + 1)?;
        Ok(match inner {
            ValueExpr::Lit(Literal::Int(n)) if n != i64::MIN => ValueExpr::Lit(Literal::Int(-n)),
            ValueExpr::Lit(Literal::Dec(d)) => {
                ValueExpr::Lit(Literal::Dec(match d.strip_prefix('-') {
                    Some(pos) => pos.to_string(),
                    None => format!("-{d}"),
                }))
            }
            other => ValueExpr::Neg(Box::new(other)),
        })
    }

    fn parse_value_primary(&mut self, depth: usize) -> Result<ValueExpr, ParseError> {
        self.skip_ws();
        match self.peek_char() {
            Some('/') => Ok(ValueExpr::Field(self.parse_path()?)),
            Some('(') => {
                self.pos += 1;
                let v = self.parse_value(depth + 1)?;
                self.expect_char(')')?;
                Ok(v)
            }
            Some(c) if c == '\'' || c == '.' || c.is_ascii_digit() => {
                Ok(ValueExpr::Lit(self.parse_literal()?))
            }
            Some(c) if c.is_ascii_alphabetic() => {
                let start = self.pos;
                let ident = self.parse_ident()?;
                if ["NULL", "TRUE", "FALSE"]
                    .iter()
                    .any(|k| k.eq_ignore_ascii_case(&ident))
                {
                    self.pos = start;
                    return Ok(ValueExpr::Lit(self.parse_literal()?));
                }
                self.skip_ws();
                let func = Func::from_name(&ident).ok_or(ParseError::InvalidAt(start))?;
                if self.peek_char() != Some('(') {
                    return Err(ParseError::InvalidAt(self.pos));
                }
                self.pos += 1;
                self.bump_node()?;
                let arg = self.parse_value(depth + 1)?;
                self.expect_char(')')?;
                Ok(ValueExpr::Func(func, Box::new(arg)))
            }
            _ => Err(ParseError::InvalidAt(self.pos)),
        }
    }

    fn expect_char(&mut self, c: char) -> Result<(), ParseError> {
        self.skip_ws();
        if self.peek_char() != Some(c) {
            return Err(ParseError::InvalidAt(self.pos));
        }
        self.pos += c.len_utf8();
        Ok(())
    }

    fn parse_path(&mut self) -> Result<Vec<String>, ParseError> {
        self.skip_ws();
        if self.peek_char() != Some('/') {
            return Err(ParseError::InvalidAt(self.pos));
        }
        self.pos += 1;
        let mut segments = Vec::new();
        loop {
            let ident = self.parse_ident()?;
            segments.push(ident);
            if self.peek_char() == Some('/') {
                self.pos += 1;
            } else {
                break;
            }
        }
        if segments.is_empty() {
            return Err(ParseError::InvalidAt(self.pos));
        }
        Ok(segments)
    }

    fn parse_ident(&mut self) -> Result<String, ParseError> {
        let start = self.pos;
        let b = self.input.as_bytes();
        if self.pos >= b.len() || !(b[self.pos].is_ascii_alphabetic() || b[self.pos] == b'_') {
            return Err(ParseError::InvalidAt(self.pos));
        }
        self.pos += 1;
        while self.pos < b.len() {
            let c = b[self.pos];
            if c.is_ascii_alphanumeric() || c == b'_' {
                self.pos += 1;
            } else {
                break;
            }
        }
        Ok(self.input[start..self.pos].to_string())
    }

    fn parse_cmp(&mut self) -> Result<CmpOp, ParseError> {
        self.skip_ws();
        if self.consume_str("!=") {
            return Ok(CmpOp::Ne);
        }
        if self.consume_str("<=") {
            return Ok(CmpOp::Le);
        }
        if self.consume_str(">=") {
            return Ok(CmpOp::Ge);
        }
        if self.consume_str("=") {
            return Ok(CmpOp::Eq);
        }
        if self.consume_str("<") {
            return Ok(CmpOp::Lt);
        }
        if self.consume_str(">") {
            return Ok(CmpOp::Gt);
        }
        Err(ParseError::InvalidAt(self.pos))
    }

    fn parse_literal(&mut self) -> Result<Literal, ParseError> {
        self.skip_ws();
        if self.consume_ci("NULL") {
            return Ok(Literal::Null);
        }
        if self.consume_ci("TRUE") {
            return Ok(Literal::Bool(true));
        }
        if self.consume_ci("FALSE") {
            return Ok(Literal::Bool(false));
        }
        if self.peek_char() == Some('\'') {
            return Ok(Literal::Str(self.parse_quoted_string()?));
        }
        let start = self.pos;
        if self.peek_char() == Some('-') {
            self.pos += 1;
        }
        while self
            .peek_char()
            .is_some_and(|c| c.is_ascii_digit() || c == '.')
        {
            self.pos += 1;
        }
        if self.pos == start || (self.pos == start + 1 && self.input.as_bytes()[start] == b'-') {
            return Err(ParseError::InvalidAt(self.pos));
        }
        let s = &self.input[start..self.pos];
        if s.contains('.') {
            Ok(Literal::Dec(s.to_string()))
        } else {
            let n: i64 = s.parse().map_err(|_| ParseError::InvalidAt(start))?;
            Ok(Literal::Int(n))
        }
    }

    fn parse_quoted_string(&mut self) -> Result<String, ParseError> {
        if self.peek_char() != Some('\'') {
            return Err(ParseError::InvalidAt(self.pos));
        }
        self.pos += 1;
        let mut out = String::new();
        let bytes = self.input.as_bytes();
        let mut run_start = self.pos;
        while self.pos < bytes.len() {
            if bytes[self.pos] == b'\'' {
                out.push_str(&self.input[run_start..self.pos]);
                if self.pos + 1 < bytes.len() && bytes[self.pos + 1] == b'\'' {
                    out.push('\'');
                    self.pos += 2;
                    run_start = self.pos;
                    continue;
                }
                self.pos += 1;
                return Ok(out);
            }
            self.pos += 1;
        }
        Err(ParseError::InvalidAt(self.pos))
    }

    fn skip_ws(&mut self) {
        while self.peek_char().is_some_and(|c| c.is_ascii_whitespace()) {
            self.pos += 1;
        }
    }

    fn peek_char(&self) -> Option<char> {
        self.input[self.pos..].chars().next()
    }

    fn consume_str(&mut self, s: &str) -> bool {
        if self.input[self.pos..].starts_with(s) {
            self.pos += s.len();
            true
        } else {
            false
        }
    }

    fn peek_ci(&mut self, word: &str) -> bool {
        let save = self.pos;
        let found = self.consume_ci(word);
        self.pos = save;
        found
    }

    fn consume_ci(&mut self, word: &str) -> bool {
        self.skip_ws();
        let Some(slice) = self.input.as_bytes().get(self.pos..self.pos + word.len()) else {
            return false;
        };
        if !slice.eq_ignore_ascii_case(word.as_bytes()) {
            return false;
        }
        let next = self.input.as_bytes().get(self.pos + word.len());
        if let Some(b) = next {
            if b.is_ascii_alphanumeric() || *b == b'_' {
                return false;
            }
        }
        self.pos += word.len();
        true
    }
}

/// `path op literal` (either order) keeps the indexable [`Expr::Compare`] form.
fn lower_compare(left: ValueExpr, op: CmpOp, right: ValueExpr) -> Expr {
    match (left, right) {
        (ValueExpr::Field(path), ValueExpr::Lit(literal)) => Expr::Compare { path, op, literal },
        (ValueExpr::Lit(literal), ValueExpr::Field(path)) => Expr::Compare {
            path,
            op: op.flip(),
            literal,
        },
        (left, right) => Expr::CompareValues { left, op, right },
    }
}

pub fn parse_expr(input: &str) -> Result<Expr, ParseError> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(ParseError::Empty);
    }
    if trimmed.len() > MAX_EXPR_BYTES {
        return Err(ParseError::TooLarge);
    }
    Parser::new(trimmed).parse_top()
}

/// Borrowed view of one field value; evaluation never clones documents.
#[derive(Debug, Clone, Copy)]
pub enum FieldRef<'a> {
    Missing,
    Null,
    Str(&'a str),
    Int(i64),
    Json(&'a Value),
}

/// Anything a compiled filter can read fields from.
pub trait FieldSource {
    fn field(&self, path: &[String]) -> FieldRef<'_>;
}

impl FieldSource for Value {
    fn field(&self, path: &[String]) -> FieldRef<'_> {
        json_field(self, path)
    }
}

pub fn json_field<'a>(root: &'a Value, path: &[String]) -> FieldRef<'a> {
    let mut cur = root;
    for seg in path {
        let Some(next) = cur.as_object().and_then(|o| o.get(seg)) else {
            return FieldRef::Missing;
        };
        cur = next;
    }
    match cur {
        Value::Null => FieldRef::Null,
        Value::String(s) => FieldRef::Str(s),
        other => FieldRef::Json(other),
    }
}

pub fn eval_expr(expr: &Expr, row: &Value) -> TriBool {
    eval_expr_src(expr, row)
}

pub fn eval_expr_src<S: FieldSource + ?Sized>(expr: &Expr, row: &S) -> TriBool {
    match expr {
        Expr::And(a, b) => {
            let left = eval_expr_src(a, row);
            if left == TriBool::False {
                return TriBool::False;
            }
            left.and(eval_expr_src(b, row))
        }
        Expr::Or(a, b) => {
            let left = eval_expr_src(a, row);
            if left == TriBool::True {
                return TriBool::True;
            }
            left.or(eval_expr_src(b, row))
        }
        Expr::Not(inner) => eval_expr_src(inner, row).negate(),
        Expr::IsNull { path, not } => {
            let present = field_val(row, path);
            let is_null = matches!(present, FieldVal::Null);
            let t = if is_null {
                TriBool::True
            } else {
                TriBool::False
            };
            if *not {
                t.negate()
            } else {
                t
            }
        }
        Expr::IsMissing { path, not } => {
            let present = field_val(row, path);
            let is_missing = matches!(present, FieldVal::Missing);
            let t = if is_missing {
                TriBool::True
            } else {
                TriBool::False
            };
            if *not {
                t.negate()
            } else {
                t
            }
        }
        Expr::In { path, values } => match row.field(path) {
            FieldRef::Missing => TriBool::False,
            FieldRef::Null => TriBool::Unknown,
            f => {
                for lit in values {
                    if matches!(
                        compare_ref_literal(f, lit),
                        CmpOrder::Ord(std::cmp::Ordering::Equal)
                    ) {
                        return TriBool::True;
                    }
                }
                TriBool::False
            }
        },
        Expr::Compare { path, op, literal } => compare_ref(row.field(path), *op, literal),
        Expr::Like { path, pattern } => match row.field(path) {
            FieldRef::Missing => TriBool::False,
            FieldRef::Null => TriBool::Unknown,
            FieldRef::Str(s) => bool_to_tri(pattern.is_match(s)),
            FieldRef::Json(Value::String(s)) => bool_to_tri(pattern.is_match(s)),
            _ => TriBool::Unknown,
        },
        Expr::LikeValue { operand, pattern } => like_val(&eval_value(operand, row), pattern),
        Expr::CompareValues { left, op, right } => {
            compare_vals(&eval_value(left, row), *op, &eval_value(right, row))
        }
    }
}

pub(crate) fn eval_value<'a, S: FieldSource + ?Sized>(v: &'a ValueExpr, row: &'a S) -> Val<'a> {
    match v {
        ValueExpr::Field(path) => Val::from_field(row.field(path)),
        ValueExpr::Lit(lit) => Val::from_literal(lit),
        ValueExpr::Neg(inner) => negate(&eval_value(inner, row)),
        ValueExpr::Arith(op, a, b) => arith(*op, &eval_value(a, row), &eval_value(b, row)),
        ValueExpr::Func(func, inner) => apply_func(*func, eval_value(inner, row)),
    }
}

fn field_val<S: FieldSource + ?Sized>(row: &S, path: &[String]) -> FieldVal {
    match row.field(path) {
        FieldRef::Missing => FieldVal::Missing,
        FieldRef::Null => FieldVal::Null,
        _ => FieldVal::Present,
    }
}

/// Decimal forms of a literal, parsed per comparison (interpreter) or once (compiled plans).
pub(crate) trait DecForms {
    fn fixed(&self) -> Option<ParsedDec>;
    fn float(&self) -> Option<f64>;
}

struct LazyDec<'a>(&'a Literal);

impl DecForms for LazyDec<'_> {
    fn fixed(&self) -> Option<ParsedDec> {
        match self.0 {
            Literal::Dec(d) => parse_fixed_decimal(d),
            _ => None,
        }
    }

    fn float(&self) -> Option<f64> {
        match self.0 {
            Literal::Dec(d) => d.parse().ok(),
            _ => None,
        }
    }
}

/// A literal with its decimal forms pre-parsed.
#[derive(Debug, Clone)]
pub(crate) struct PreparedLit {
    pub(crate) lit: Literal,
    fixed: Option<ParsedDec>,
    float: Option<f64>,
}

impl PreparedLit {
    pub(crate) fn new(lit: &Literal) -> Self {
        let lazy = LazyDec(lit);
        Self {
            lit: lit.clone(),
            fixed: lazy.fixed(),
            float: lazy.float(),
        }
    }
}

impl DecForms for PreparedLit {
    fn fixed(&self) -> Option<ParsedDec> {
        self.fixed
    }

    fn float(&self) -> Option<f64> {
        self.float
    }
}

fn compare_ref(f: FieldRef<'_>, op: CmpOp, literal: &Literal) -> TriBool {
    compare_ref_with(f, op, literal, &LazyDec(literal))
}

pub(crate) fn compare_ref_prepared(f: FieldRef<'_>, op: CmpOp, p: &PreparedLit) -> TriBool {
    compare_ref_with(f, op, &p.lit, p)
}

/// Homogeneous string membership set prepared at compile time (E27).
#[derive(Debug, Clone)]
pub enum PreparedInSet {
    Mixed(Vec<PreparedLit>),
    SortedStr(Box<[Box<[u8]>]>),
}

impl PreparedInSet {
    pub fn prepare(values: &[Literal]) -> Self {
        let mut strs: Vec<&[u8]> = Vec::new();
        for lit in values {
            match lit {
                Literal::Str(s) => strs.push(s.as_bytes()),
                _ => {
                    return Self::Mixed(values.iter().map(PreparedLit::new).collect());
                }
            }
        }
        strs.sort_unstable();
        strs.dedup();
        if strs.len() < IN_SORTED_CROSSOVER {
            return Self::Mixed(values.iter().map(PreparedLit::new).collect());
        }
        let table: Box<[Box<[u8]>]> = strs.into_iter().map(Box::from).collect();
        Self::SortedStr(table)
    }
}

/// `IN` semantics: missing is false, null unknown, otherwise any equal literal.
#[allow(dead_code)]
pub(crate) fn in_prepared(f: FieldRef<'_>, set: &[PreparedLit]) -> TriBool {
    match f {
        FieldRef::Missing => TriBool::False,
        FieldRef::Null => TriBool::Unknown,
        f => bool_to_tri(set.iter().any(|p| {
            matches!(
                compare_ref_core(f, &p.lit, p),
                CmpOrder::Ord(std::cmp::Ordering::Equal)
            )
        })),
    }
}

pub(crate) fn in_prepared_set(f: FieldRef<'_>, set: &PreparedInSet) -> TriBool {
    match f {
        FieldRef::Missing => TriBool::False,
        FieldRef::Null => TriBool::Unknown,
        FieldRef::Str(s) => match set {
            PreparedInSet::Mixed(items) => bool_to_tri(items.iter().any(|p| {
                matches!(
                    compare_ref_core(f, &p.lit, p),
                    CmpOrder::Ord(std::cmp::Ordering::Equal)
                )
            })),
            PreparedInSet::SortedStr(table) => {
                let bytes = s.as_bytes();
                bool_to_tri(table.binary_search_by(|e| e.as_ref().cmp(bytes)).is_ok())
            }
        },
        f => match set {
            PreparedInSet::Mixed(items) => bool_to_tri(items.iter().any(|p| {
                matches!(
                    compare_ref_core(f, &p.lit, p),
                    CmpOrder::Ord(std::cmp::Ordering::Equal)
                )
            })),
            PreparedInSet::SortedStr(_) => TriBool::False,
        },
    }
}

fn compare_ref_with<D: DecForms>(
    f: FieldRef<'_>,
    op: CmpOp,
    literal: &Literal,
    dec: &D,
) -> TriBool {
    match f {
        FieldRef::Missing | FieldRef::Null => TriBool::Unknown,
        f => match compare_ref_core(f, literal, dec) {
            CmpOrder::Incompatible => TriBool::Unknown,
            CmpOrder::Ord(o) => crate::value::ordering_matches(o, op),
        },
    }
}

fn compare_ref_literal(f: FieldRef<'_>, lit: &Literal) -> CmpOrder {
    compare_ref_core(f, lit, &LazyDec(lit))
}

fn compare_ref_core<D: DecForms>(f: FieldRef<'_>, lit: &Literal, dec: &D) -> CmpOrder {
    match f {
        FieldRef::Str(s) => match lit {
            Literal::Str(l) => CmpOrder::Ord(s.as_bytes().cmp(l.as_bytes())),
            _ => CmpOrder::Incompatible,
        },
        FieldRef::Int(i) => match lit {
            Literal::Int(n) => CmpOrder::Ord(i.cmp(n)),
            Literal::Dec(_) => decimal_cmp_int(dec.fixed(), i as i128),
            _ => CmpOrder::Incompatible,
        },
        FieldRef::Json(v) => compare_value_literal(v, lit, dec),
        FieldRef::Missing | FieldRef::Null => CmpOrder::Incompatible,
    }
}

fn bool_to_tri(b: bool) -> TriBool {
    if b {
        TriBool::True
    } else {
        TriBool::False
    }
}

enum FieldVal {
    Missing,
    Null,
    Present,
}

enum CmpOrder {
    Ord(std::cmp::Ordering),
    Incompatible,
}

fn compare_value_literal<D: DecForms>(v: &Value, lit: &Literal, dec: &D) -> CmpOrder {
    match lit {
        Literal::Str(s) => {
            if let Some(a) = v.as_str() {
                CmpOrder::Ord(a.as_bytes().cmp(s.as_bytes()))
            } else {
                CmpOrder::Incompatible
            }
        }
        Literal::Int(n) => {
            if let Some(i) = v.as_i64() {
                CmpOrder::Ord(i.cmp(n))
            } else if let Some(u) = v.as_u64() {
                if *n < 0 {
                    CmpOrder::Incompatible
                } else {
                    CmpOrder::Ord(u.cmp(&(*n as u64)))
                }
            } else {
                float_cmp(v, *n as f64)
            }
        }
        Literal::Dec(_) => {
            if let Some(i) = v.as_i64() {
                decimal_cmp_int(dec.fixed(), i as i128)
            } else if let Some(u) = v.as_u64() {
                decimal_cmp_int(dec.fixed(), u as i128)
            } else {
                match dec.float() {
                    Some(d) => float_cmp(v, d),
                    None => CmpOrder::Incompatible,
                }
            }
        }
        Literal::Bool(b) => {
            if let Some(vb) = v.as_bool() {
                CmpOrder::Ord(vb.cmp(b))
            } else {
                CmpOrder::Incompatible
            }
        }
        Literal::Null => {
            if v.is_null() {
                CmpOrder::Ord(std::cmp::Ordering::Equal)
            } else {
                CmpOrder::Incompatible
            }
        }
    }
}

/// Non-integral JSON numbers (prices) compare as f64; NaN is incompatible.
fn float_cmp(v: &Value, lit: f64) -> CmpOrder {
    match v.as_f64().and_then(|f| f.partial_cmp(&lit)) {
        Some(o) => CmpOrder::Ord(o),
        None => CmpOrder::Incompatible,
    }
}

/// Exact ordering of an integer relative to a decimal literal (no float rounding).
fn decimal_cmp_int(dec: Option<ParsedDec>, i: i128) -> CmpOrder {
    use std::cmp::Ordering;
    let Some(d) = dec else {
        return CmpOrder::Incompatible;
    };
    let Ok(whole) = i128::try_from(d.whole) else {
        return CmpOrder::Incompatible;
    };
    let ord = match (d.negative, d.frac_nonzero) {
        (false, false) => i.cmp(&whole),
        (true, false) => i.cmp(&-whole),
        (false, true) if i <= whole => Ordering::Less,
        (false, true) => Ordering::Greater,
        (true, true) if i >= -whole => Ordering::Greater,
        (true, true) => Ordering::Less,
    };
    CmpOrder::Ord(ord)
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ParsedDec {
    negative: bool,
    whole: u128,
    frac_nonzero: bool,
}

/// Decimal literal `[-]digits[.digits]` (either side of the point may be empty, not both).
pub(crate) fn parse_fixed_decimal(dec: &str) -> Option<ParsedDec> {
    let (negative, rest) = match dec.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, dec),
    };
    let (whole, frac) = rest.split_once('.').unwrap_or((rest, ""));
    if (whole.is_empty() && frac.is_empty())
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !frac.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    Some(ParsedDec {
        negative,
        whole: if whole.is_empty() {
            0
        } else {
            whole.parse().ok()?
        },
        frac_nonzero: frac.bytes().any(|b| b != b'0'),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn three_valued_and_or() {
        let row = json!({"a": null});
        let expr = parse_expr("/a = 1 AND /b = 2").unwrap();
        assert_eq!(eval_expr(&expr, &row), TriBool::Unknown);
        let expr2 = parse_expr("/a = 1 OR /b = 2").unwrap();
        assert_eq!(eval_expr(&expr2, &row), TriBool::Unknown);
        let row2 = json!({"a": null, "b": 2});
        let expr3 = parse_expr("/a = 1 AND /b = 2").unwrap();
        assert_eq!(eval_expr(&expr3, &row2), TriBool::Unknown);
    }

    #[test]
    fn integer_fields_compare_exactly_with_decimal_literals() {
        let row = json!({"q": 10, "n": -3, "big": u64::MAX});
        let t = |src: &str| eval_expr(&parse_expr(src).unwrap(), &row);
        assert_eq!(t("/q > 9.5"), TriBool::True);
        assert_eq!(t("/q < 10.5"), TriBool::True);
        assert_eq!(t("/q = 10.0"), TriBool::True);
        assert_eq!(t("/q = 10.000001"), TriBool::False);
        assert_eq!(t("/q > 10.0000001"), TriBool::False);
        assert_eq!(t("/n < -2.5"), TriBool::True);
        assert_eq!(t("/n > -3.5"), TriBool::True);
        assert_eq!(t("/n = -3.00"), TriBool::True);
        assert_eq!(t("/q BETWEEN 9.99 AND 10.01"), TriBool::True);
        assert_eq!(t("/big > 1.5"), TriBool::True);
        let row_doc = OrderRowLike(10);
        assert_eq!(
            eval_expr_src(&parse_expr("/filled > 9.5").unwrap(), &row_doc),
            TriBool::True
        );
    }

    struct OrderRowLike(i64);

    impl FieldSource for OrderRowLike {
        fn field(&self, _path: &[String]) -> FieldRef<'_> {
            FieldRef::Int(self.0)
        }
    }

    fn p(src: &str) -> Expr {
        parse_expr(src).unwrap_or_else(|e| panic!("{src}: {e}"))
    }

    fn field(path: &str) -> ValueExpr {
        ValueExpr::Field(path.split('/').map(str::to_string).collect())
    }

    fn int(n: i64) -> ValueExpr {
        ValueExpr::Lit(Literal::Int(n))
    }

    fn bin(op: ArithOp, a: ValueExpr, b: ValueExpr) -> ValueExpr {
        ValueExpr::Arith(op, Box::new(a), Box::new(b))
    }

    #[test]
    fn simple_forms_keep_compare_shape() {
        assert_eq!(
            p("/a = 'x'"),
            Expr::Compare {
                path: vec!["a".into()],
                op: CmpOp::Eq,
                literal: Literal::Str("x".into())
            }
        );
        assert_eq!(
            p("5 < /a"),
            Expr::Compare {
                path: vec!["a".into()],
                op: CmpOp::Gt,
                literal: Literal::Int(5)
            }
        );
        assert_eq!(
            p("/a = -5"),
            Expr::Compare {
                path: vec!["a".into()],
                op: CmpOp::Eq,
                literal: Literal::Int(-5)
            }
        );
        assert_eq!(p("/a = - 5"), p("/a = -5"));
        assert_eq!(p("/a = -(1.5)"), p("/a = -1.5"));
        assert!(matches!(
            p("/a/b IS NOT NULL"),
            Expr::IsNull { not: true, .. }
        ));
        assert!(matches!(p("((/a = 1))"), Expr::Compare { .. }));
    }

    #[test]
    fn arithmetic_precedence_and_parentheses() {
        let Expr::CompareValues { left, op, right } = p("/a + /b * 2 - 1 >= /c / 4") else {
            panic!()
        };
        assert_eq!(op, CmpOp::Ge);
        assert_eq!(
            left,
            bin(
                ArithOp::Sub,
                bin(
                    ArithOp::Add,
                    field("a"),
                    bin(ArithOp::Mul, field("b"), int(2))
                ),
                int(1)
            )
        );
        assert_eq!(right, bin(ArithOp::Div, field("c"), int(4)));
        let Expr::CompareValues { left, .. } = p("(/a + /b) * 2 > 3") else {
            panic!()
        };
        assert_eq!(
            left,
            bin(
                ArithOp::Mul,
                bin(ArithOp::Add, field("a"), field("b")),
                int(2)
            )
        );
        let Expr::CompareValues { left, .. } = p("((/a)) - 1 > 0") else {
            panic!()
        };
        assert_eq!(left, bin(ArithOp::Sub, field("a"), int(1)));
        let Expr::CompareValues { left, .. } = p("/a - -1 > 0") else {
            panic!()
        };
        assert_eq!(left, bin(ArithOp::Sub, field("a"), int(-1)));
        let Expr::CompareValues { left, .. } = p("-/a > 0") else {
            panic!()
        };
        assert_eq!(left, ValueExpr::Neg(Box::new(field("a"))));
        let Expr::CompareValues { left, .. } = p("/a/b / /c > 0") else {
            panic!()
        };
        assert_eq!(left, bin(ArithOp::Div, field("a/b"), field("c")));
        assert!(matches!(
            p("(/a + 1 > 2) AND ((/b) = /c OR /d < 1)"),
            Expr::And(..)
        ));
        assert!(matches!(p("NOT (/a) * 2 = 4"), Expr::Not(_)));
    }

    #[test]
    fn functions_field_comparisons_and_like_forms() {
        let Expr::CompareValues { left, .. } = p("upper(/sym) = 'AAPL'") else {
            panic!()
        };
        assert_eq!(left, ValueExpr::Func(Func::Upper, Box::new(field("sym"))));
        assert!(matches!(p("LEN(/sym) = 4"), Expr::CompareValues { .. }));
        assert!(matches!(p("Abs(/pnl) > 10"), Expr::CompareValues { .. }));
        assert!(matches!(
            p("LOWER( UPPER( /s ) ) = 'a'"),
            Expr::CompareValues { .. }
        ));
        assert!(matches!(p("/bid < /ask"), Expr::CompareValues { .. }));
        assert!(matches!(p("/a + 1 = /b"), Expr::CompareValues { .. }));
        assert!(matches!(p("ABS(/x) BETWEEN 1 AND 2"), Expr::And(..)));
        assert!(matches!(
            p("UPPER(/sym) LIKE 'AA%'"),
            Expr::LikeValue { .. }
        ));
        let Expr::Not(inner) = p("/a NOT LIKE 'x%'") else {
            panic!()
        };
        assert!(matches!(*inner, Expr::Like { .. }));
        assert!(matches!(p("UPPER(/a) not like '^X'"), Expr::Not(_)));
        let Expr::Like { pattern, .. } = p("/sym LIKE 'AA%'") else {
            panic!()
        };
        assert!(pattern.is_sql());
        let Expr::Like { pattern, .. } = p("/sym LIKE '^AA'") else {
            panic!()
        };
        assert!(!pattern.is_sql());
    }

    #[test]
    fn parse_errors() {
        for bad in [
            "/a +",
            "/a + 1",
            "(/a + 1)",
            "/a * (/b > 1) = 2",
            "TRIM(/a) = 'x'",
            "UPPER /a = 'x'",
            "UPPER(/a = 'x'",
            "/a NOT 'x'",
            "/a NOT IN ('x')",
            "/a + 1 IN (1)",
            "LEN(/a) IS NULL",
            "/a + 1 = 2 OR",
            "(/a + 1) AND /b = 1",
            "/a = /b + ",
            "region = 'EMEA' AND",
            "/a LIKE '('",
        ] {
            assert!(parse_expr(bad).is_err(), "{bad} should not parse");
        }
        let deep = format!("{}/a{} = 1", "(".repeat(20), ")".repeat(20));
        assert_eq!(parse_expr(&deep), Err(ParseError::TooDeep));
        let deep_val = format!("{}/a{} = 1", "ABS(".repeat(20), ")".repeat(20));
        assert_eq!(parse_expr(&deep_val), Err(ParseError::TooDeep));
        let neg = format!("{}/a = 1", "- ".repeat(20));
        assert_eq!(parse_expr(&neg), Err(ParseError::TooDeep));
        let wide = format!("/a{} = 1", " + /b".repeat(200));
        assert_eq!(parse_expr(&wide), Err(ParseError::TooManyNodes));
    }

    #[test]
    fn interpreter_value_semantics() {
        let row = json!({
            "sym": "aapl", "qty": 100, "px": 12.5, "bid": 10, "ask": 10.5,
            "pnl": -42, "big": i64::MAX, "nstr": "7", "z": 0, "nul": null, "flag": true
        });
        let t = |src: &str| eval_expr(&p(src), &row);
        assert_eq!(t("/qty * /px >= 1250"), TriBool::True);
        assert_eq!(t("/qty * /px > 1250"), TriBool::False);
        assert_eq!(t("/bid < /ask"), TriBool::True);
        assert_eq!(t("/bid + 0.5 = /ask"), TriBool::True);
        assert_eq!(t("UPPER(/sym) = 'AAPL'"), TriBool::True);
        assert_eq!(t("LEN(/sym) = 4"), TriBool::True);
        assert_eq!(t("ABS(/pnl) > 10"), TriBool::True);
        assert_eq!(t("-/pnl = 42"), TriBool::True);
        assert_eq!(
            t("/big + 1 > /big"),
            TriBool::False,
            "f64 rounding after overflow"
        );
        assert_eq!(t("/big + 1 >= 9223372036854775807"), TriBool::True);
        assert_eq!(t("/nstr + 1 = 8"), TriBool::True);
        assert_eq!(
            t("/nstr = 7"),
            TriBool::Unknown,
            "no coercion outside arithmetic"
        );
        assert_eq!(t("/qty / /z > 0"), TriBool::Unknown);
        assert_eq!(t("/qty + /nul > 0"), TriBool::Unknown);
        assert_eq!(t("/qty + /missing > 0"), TriBool::Unknown);
        assert_eq!(t("/sym + 1 > 0"), TriBool::Unknown);
        assert_eq!(t("/flag + 1 > 0"), TriBool::Unknown);
        assert_eq!(t("/sym = /qty"), TriBool::Unknown);
        assert_eq!(t("NOT (/qty / /z > 0)"), TriBool::Unknown);
        assert_eq!(t("UPPER(/sym) LIKE 'AA%'"), TriBool::True);
        assert_eq!(t("UPPER(/missing) LIKE 'AA%'"), TriBool::False);
        assert_eq!(t("UPPER(/nul) LIKE 'AA%'"), TriBool::Unknown);
        assert_eq!(t("LEN(/sym) LIKE '4'"), TriBool::Unknown);
        assert_eq!(t("/sym NOT LIKE 'b%'"), TriBool::True);
        assert_eq!(t("/sym NOT LIKE 'a%'"), TriBool::False);
        assert_eq!(t("/missing NOT LIKE 'a%'"), TriBool::True);
        assert_eq!(t("/nul NOT LIKE 'a%'"), TriBool::Unknown);
        assert_eq!(
            t("/sym LIKE 'A%'"),
            TriBool::False,
            "SQL LIKE is case-sensitive"
        );
        assert_eq!(
            t("/sym LIKE 'aa'"),
            TriBool::True,
            "regex LIKE is unanchored"
        );
        assert_eq!(t("/sym LIKE 'aa%'"), TriBool::True);
        assert_eq!(t("/sym LIKE 'pl%'"), TriBool::False, "SQL LIKE is anchored");
        assert_eq!(t("1 + 1 = 2"), TriBool::True);
    }
}
