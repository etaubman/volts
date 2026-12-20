use serde_json::Value;
use thiserror::Error;
use volts_instrument::TriBool;

pub const MAX_EXPR_BYTES: usize = 4096;
pub const MAX_AST_NODES: usize = 128;
pub const MAX_NESTING: usize = 16;
pub const MAX_IN_VALUES: usize = 256;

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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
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

    fn parse_or(&mut self, depth: usize) -> Result<Expr, ParseError> {
        if depth > MAX_NESTING {
            return Err(ParseError::TooDeep);
        }
        let mut left = self.parse_and(depth)?;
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
        Ok(left)
    }

    fn parse_and(&mut self, depth: usize) -> Result<Expr, ParseError> {
        if depth > MAX_NESTING {
            return Err(ParseError::TooDeep);
        }
        let mut left = self.parse_unary(depth)?;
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
        Ok(left)
    }

    fn parse_unary(&mut self, depth: usize) -> Result<Expr, ParseError> {
        if depth > MAX_NESTING {
            return Err(ParseError::TooDeep);
        }
        self.skip_ws();
        if self.consume_ci("NOT") {
            self.bump_node()?;
            let inner = self.parse_unary(depth + 1)?;
            return Ok(Expr::Not(Box::new(inner)));
        }
        if self.peek_char() == Some('(') {
            self.pos += 1;
            let inner = self.parse_or(depth + 1)?;
            self.skip_ws();
            if self.peek_char() != Some(')') {
                return Err(ParseError::InvalidAt(self.pos));
            }
            self.pos += 1;
            return Ok(inner);
        }
        self.bump_node()?;
        self.parse_predicate()
    }

    fn parse_predicate(&mut self) -> Result<Expr, ParseError> {
        let path = self.parse_path()?;
        self.skip_ws();
        if self.consume_ci("IS") {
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
        let op = self.parse_cmp()?;
        self.skip_ws();
        let literal = self.parse_literal()?;
        Ok(Expr::Compare { path, op, literal })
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
        while self.pos < bytes.len() {
            let c = bytes[self.pos];
            if c == b'\'' {
                if self.pos + 1 < bytes.len() && bytes[self.pos + 1] == b'\'' {
                    out.push('\'');
                    self.pos += 2;
                    continue;
                }
                self.pos += 1;
                return Ok(out);
            }
            out.push(char::from(c));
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

    fn consume_ci(&mut self, word: &str) -> bool {
        self.skip_ws();
        if self.input[self.pos..].len() < word.len() {
            return false;
        }
        let slice = &self.input[self.pos..self.pos + word.len()];
        if !slice.eq_ignore_ascii_case(word) {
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

pub fn eval_expr(expr: &Expr, row: &Value) -> TriBool {
    match expr {
        Expr::And(a, b) => eval_expr(a, row).and(eval_expr(b, row)),
        Expr::Or(a, b) => eval_expr(a, row).or(eval_expr(b, row)),
        Expr::Not(inner) => eval_expr(inner, row).negate(),
        Expr::IsNull { path, not } => {
            let present = field_value(row, path);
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
            let present = field_value(row, path);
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
        Expr::In { path, values } => {
            let fv = field_value(row, path);
            match fv {
                FieldVal::Missing => TriBool::False,
                FieldVal::Null => TriBool::Unknown,
                FieldVal::Value(v) => {
                    for lit in values {
                        if literals_equal_value(lit, &v) {
                            return TriBool::True;
                        }
                    }
                    TriBool::False
                }
            }
        }
        Expr::Compare { path, op, literal } => compare_field(row, path, *op, literal),
    }
}

pub(crate) fn compare_field_value(
    row: &Value,
    path: &[String],
    op: CmpOp,
    literal: &Literal,
) -> TriBool {
    compare_field(row, path, op, literal)
}

/// Field presence helpers for compiled evaluation (no string keys on hot path).
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum FieldPresence {
    Missing,
    Null,
    Present,
}

pub(crate) fn field_presence(row: &Value, path: &[String]) -> FieldPresence {
    match field_value(row, path) {
        FieldVal::Missing => FieldPresence::Missing,
        FieldVal::Null => FieldPresence::Null,
        FieldVal::Value(_) => FieldPresence::Present,
    }
}

impl FieldPresence {
    pub fn is_null(self) -> TriBool {
        if matches!(self, FieldPresence::Null) {
            TriBool::True
        } else {
            TriBool::False
        }
    }

    pub fn is_missing(self) -> TriBool {
        if matches!(self, FieldPresence::Missing) {
            TriBool::True
        } else {
            TriBool::False
        }
    }

    pub fn is_missing_bool(self) -> bool {
        matches!(self, FieldPresence::Missing)
    }

    pub fn is_null_bool(self) -> bool {
        matches!(self, FieldPresence::Null)
    }

    pub fn as_value(self, row: &Value, path: &[String]) -> Option<Value> {
        match field_value(row, path) {
            FieldVal::Value(v) => Some(v),
            _ => None,
        }
    }
}

pub(crate) fn literals_equal_json(lit: &Literal, v: &Value) -> bool {
    literals_equal_value(lit, v)
}

fn compare_field(row: &Value, path: &[String], op: CmpOp, literal: &Literal) -> TriBool {
    let fv = field_value(row, path);
    match fv {
        FieldVal::Missing | FieldVal::Null => TriBool::Unknown,
        FieldVal::Value(v) => {
            let ord = compare_value_literal(&v, literal);
            match ord {
                CmpOrder::Incompatible => TriBool::Unknown,
                CmpOrder::Ord(o) => match op {
                    CmpOp::Eq => bool_to_tri(o == std::cmp::Ordering::Equal),
                    CmpOp::Ne => bool_to_tri(o != std::cmp::Ordering::Equal),
                    CmpOp::Lt => bool_to_tri(o == std::cmp::Ordering::Less),
                    CmpOp::Le => bool_to_tri(o != std::cmp::Ordering::Greater),
                    CmpOp::Gt => bool_to_tri(o == std::cmp::Ordering::Greater),
                    CmpOp::Ge => bool_to_tri(o != std::cmp::Ordering::Less),
                },
            }
        }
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
    Value(Value),
}

fn field_value(row: &Value, path: &[String]) -> FieldVal {
    let mut cur = row;
    for seg in path {
        let Some(obj) = cur.as_object() else {
            return FieldVal::Missing;
        };
        let Some(next) = obj.get(seg) else {
            return FieldVal::Missing;
        };
        cur = next;
    }
    if cur.is_null() {
        FieldVal::Null
    } else {
        FieldVal::Value(cur.clone())
    }
}

enum CmpOrder {
    Ord(std::cmp::Ordering),
    Incompatible,
}

fn compare_value_literal(v: &Value, lit: &Literal) -> CmpOrder {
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
                CmpOrder::Incompatible
            }
        }
        Literal::Dec(s) => {
            if let Some(i) = v.as_i64() {
                decimal_cmp_i64(s, i)
            } else if let Some(u) = v.as_u64() {
                decimal_cmp_u64(s, u)
            } else {
                CmpOrder::Incompatible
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

fn literals_equal_value(lit: &Literal, v: &Value) -> bool {
    matches!(
        compare_value_literal(v, lit),
        CmpOrder::Ord(std::cmp::Ordering::Equal)
    )
}

fn decimal_cmp_i64(dec: &str, i: i64) -> CmpOrder {
    match parse_fixed_decimal(dec) {
        Some(d) => CmpOrder::Ord(i.cmp(&d.rounded)),
        None => CmpOrder::Incompatible,
    }
}

fn decimal_cmp_u64(dec: &str, u: u64) -> CmpOrder {
    match parse_fixed_decimal(dec) {
        Some(d) if d.rounded < 0 => CmpOrder::Incompatible,
        Some(d) => CmpOrder::Ord((u as i64).cmp(&d.rounded)),
        None => CmpOrder::Incompatible,
    }
}

struct ParsedDec {
    rounded: i64,
}

/// Fixed-scale decimal literal (no float): compares at 6 fractional digits.
fn parse_fixed_decimal(dec: &str) -> Option<ParsedDec> {
    let (whole, frac) = if let Some((w, f)) = dec.split_once('.') {
        (w, f)
    } else {
        (dec, "")
    };
    let negative = whole.starts_with('-');
    let whole_digits = if negative { &whole[1..] } else { whole };
    if whole_digits.is_empty() || !whole_digits.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let frac_padded: String = format!("{frac:<06}");
    if !frac_padded.chars().all(|c| c.is_ascii_digit()) || frac.len() > 6 {
        return None;
    }
    let whole_i: i64 = whole_digits.parse().ok()?;
    let frac_i: i64 = frac_padded.parse().ok()?;
    let scale = 1_000_000i64;
    let mut rounded = whole_i.saturating_mul(scale).saturating_add(frac_i);
    if negative {
        rounded = -rounded;
    }
    Some(ParsedDec { rounded })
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
}
