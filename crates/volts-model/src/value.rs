//! Value expressions in filter comparisons: arithmetic and scalar functions.

use std::borrow::Cow;
use std::cmp::Ordering;

use serde_json::Value;
use volts_instrument::TriBool;

use crate::filter_expr::{CmpOp, FieldRef, Literal};

#[derive(Debug, Clone, PartialEq)]
pub enum ValueExpr {
    Field(Vec<String>),
    Lit(Literal),
    Neg(Box<ValueExpr>),
    Arith(ArithOp, Box<ValueExpr>, Box<ValueExpr>),
    Func(Func, Box<ValueExpr>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ArithOp {
    Add,
    Sub,
    Mul,
    Div,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Func {
    Upper,
    Lower,
    Len,
    Abs,
}

impl Func {
    pub fn from_name(name: &str) -> Option<Self> {
        [
            ("UPPER", Func::Upper),
            ("LOWER", Func::Lower),
            ("LEN", Func::Len),
            ("ABS", Func::Abs),
        ]
        .into_iter()
        .find(|(n, _)| n.eq_ignore_ascii_case(name))
        .map(|(_, f)| f)
    }
}

/// Runtime value of a value expression; strings borrow from the row or plan when possible.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Val<'a> {
    Missing,
    Null,
    Str(Cow<'a, str>),
    Int(i64),
    Float(f64),
    Bool(bool),
    Other,
}

#[derive(Clone, Copy)]
enum Num {
    I(i64),
    F(f64),
}

impl Num {
    fn f(self) -> f64 {
        match self {
            Num::I(i) => i as f64,
            Num::F(f) => f,
        }
    }
}

impl<'a> Val<'a> {
    pub(crate) fn from_field(f: FieldRef<'a>) -> Self {
        match f {
            FieldRef::Missing => Val::Missing,
            FieldRef::Null => Val::Null,
            FieldRef::Str(s) => Val::Str(Cow::Borrowed(s)),
            FieldRef::Int(i) => Val::Int(i),
            FieldRef::Json(v) => Self::from_json(v),
        }
    }

    fn from_json(v: &'a Value) -> Self {
        match v {
            Value::Null => Val::Null,
            Value::Bool(b) => Val::Bool(*b),
            Value::String(s) => Val::Str(Cow::Borrowed(s)),
            Value::Number(n) => match n.as_i64() {
                Some(i) => Val::Int(i),
                None => n.as_f64().map_or(Val::Other, Val::Float),
            },
            Value::Array(_) | Value::Object(_) => Val::Other,
        }
    }

    pub(crate) fn from_literal(lit: &'a Literal) -> Self {
        match lit {
            Literal::Str(s) => Val::Str(Cow::Borrowed(s)),
            Literal::Int(i) => Val::Int(*i),
            Literal::Dec(d) => dec_value(d),
            Literal::Bool(b) => Val::Bool(*b),
            Literal::Null => Val::Null,
        }
    }

    fn num(&self) -> Option<Num> {
        match self {
            Val::Int(i) => Some(Num::I(*i)),
            Val::Float(f) => Some(Num::F(*f)),
            Val::Str(s) => parse_num(s),
            _ => None,
        }
    }

    fn from_num(n: Num) -> Self {
        match n {
            Num::I(i) => Val::Int(i),
            Num::F(f) if f.is_finite() => Val::Float(f),
            Num::F(_) => Val::Null,
        }
    }
}

pub(crate) fn dec_value(d: &str) -> Val<'static> {
    match d.parse::<f64>() {
        Ok(f) if f.is_finite() => Val::Float(f),
        _ => Val::Null,
    }
}

fn parse_num(s: &str) -> Option<Num> {
    if let Ok(i) = s.parse::<i64>() {
        return Some(Num::I(i));
    }
    let looks_numeric = !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'.' | b'-' | b'+' | b'e' | b'E'));
    match s.parse::<f64>() {
        Ok(f) if looks_numeric && f.is_finite() => Some(Num::F(f)),
        _ => None,
    }
}

pub(crate) fn arith<'a>(op: ArithOp, a: &Val<'_>, b: &Val<'_>) -> Val<'a> {
    let (Some(x), Some(y)) = (a.num(), b.num()) else {
        return Val::Null;
    };
    let int = match (op, x, y) {
        (ArithOp::Add, Num::I(i), Num::I(j)) => i.checked_add(j),
        (ArithOp::Sub, Num::I(i), Num::I(j)) => i.checked_sub(j),
        (ArithOp::Mul, Num::I(i), Num::I(j)) => i.checked_mul(j),
        _ => None,
    };
    if let Some(i) = int {
        return Val::Int(i);
    }
    let (x, y) = (x.f(), y.f());
    let f = match op {
        ArithOp::Add => x + y,
        ArithOp::Sub => x - y,
        ArithOp::Mul => x * y,
        ArithOp::Div if y == 0.0 => return Val::Null,
        ArithOp::Div => x / y,
    };
    Val::from_num(Num::F(f))
}

pub(crate) fn negate<'a>(v: &Val<'_>) -> Val<'a> {
    match v.num() {
        Some(Num::I(i)) => match i.checked_neg() {
            Some(n) => Val::Int(n),
            None => Val::Float(-(i as f64)),
        },
        Some(Num::F(f)) => Val::from_num(Num::F(-f)),
        None => Val::Null,
    }
}

pub(crate) fn apply_func(func: Func, v: Val<'_>) -> Val<'_> {
    match (func, v) {
        (_, Val::Missing) => Val::Missing,
        (_, Val::Null) => Val::Null,
        (Func::Upper, Val::Str(s)) => Val::Str(map_case(s, true)),
        (Func::Lower, Val::Str(s)) => Val::Str(map_case(s, false)),
        (Func::Len, Val::Str(s)) => Val::Int(s.chars().count() as i64),
        (Func::Abs, v) => match v.num() {
            Some(Num::I(i)) => match i.checked_abs() {
                Some(n) => Val::Int(n),
                None => Val::Float((i as f64).abs()),
            },
            Some(Num::F(f)) => Val::Float(f.abs()),
            None => Val::Null,
        },
        _ => Val::Null,
    }
}

fn map_case(s: Cow<'_, str>, upper: bool) -> Cow<'_, str> {
    let unchanged = if s.is_ascii() {
        !s.bytes().any(|b| {
            if upper {
                b.is_ascii_lowercase()
            } else {
                b.is_ascii_uppercase()
            }
        })
    } else {
        s.chars().all(|c| {
            if upper {
                single_char_eq(c.to_uppercase(), c)
            } else {
                single_char_eq(c.to_lowercase(), c)
            }
        })
    };
    if unchanged {
        return s;
    }
    Cow::Owned(if upper {
        s.to_uppercase()
    } else {
        s.to_lowercase()
    })
}

fn single_char_eq(mut it: impl Iterator<Item = char>, c: char) -> bool {
    it.next() == Some(c) && it.next().is_none()
}

pub(crate) fn compare_vals(a: &Val<'_>, op: CmpOp, b: &Val<'_>) -> TriBool {
    let ord = match (a, b) {
        (Val::Int(x), Val::Int(y)) => Some(x.cmp(y)),
        (Val::Int(_) | Val::Float(_), Val::Int(_) | Val::Float(_)) => {
            let (Some(x), Some(y)) = (a.num(), b.num()) else {
                return TriBool::Unknown;
            };
            x.f().partial_cmp(&y.f())
        }
        (Val::Str(x), Val::Str(y)) => Some(x.as_bytes().cmp(y.as_bytes())),
        (Val::Bool(x), Val::Bool(y)) => Some(x.cmp(y)),
        _ => None,
    };
    match ord {
        Some(o) => ordering_matches(o, op),
        None => TriBool::Unknown,
    }
}

pub(crate) fn ordering_matches(o: Ordering, op: CmpOp) -> TriBool {
    let b = match op {
        CmpOp::Eq => o == Ordering::Equal,
        CmpOp::Ne => o != Ordering::Equal,
        CmpOp::Lt => o == Ordering::Less,
        CmpOp::Le => o != Ordering::Greater,
        CmpOp::Gt => o == Ordering::Greater,
        CmpOp::Ge => o != Ordering::Less,
    };
    if b {
        TriBool::True
    } else {
        TriBool::False
    }
}

/// `LIKE` on a computed operand: missing is false (as for fields), non-strings unknown.
pub(crate) fn like_val(v: &Val<'_>, pattern: &crate::like::LikePattern) -> TriBool {
    match v {
        Val::Missing => TriBool::False,
        Val::Str(s) => {
            if pattern.is_match(s) {
                TriBool::True
            } else {
                TriBool::False
            }
        }
        _ => TriBool::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(x: &str) -> Val<'_> {
        Val::Str(Cow::Borrowed(x))
    }

    #[test]
    fn integer_arithmetic_overflows_to_float() {
        assert_eq!(arith(ArithOp::Add, &Val::Int(2), &Val::Int(3)), Val::Int(5));
        assert_eq!(
            arith(ArithOp::Add, &Val::Int(i64::MAX), &Val::Int(1)),
            Val::Float(i64::MAX as f64 + 1.0)
        );
        assert_eq!(
            arith(ArithOp::Mul, &Val::Int(i64::MAX), &Val::Int(2)),
            Val::Float(i64::MAX as f64 * 2.0)
        );
        assert_eq!(
            arith(ArithOp::Sub, &Val::Int(i64::MIN), &Val::Int(1)),
            Val::Float(i64::MIN as f64 - 1.0)
        );
        assert_eq!(negate(&Val::Int(i64::MIN)), Val::Float(-(i64::MIN as f64)));
        assert_eq!(
            apply_func(Func::Abs, Val::Int(i64::MIN)),
            Val::Float((i64::MIN as f64).abs())
        );
    }

    #[test]
    fn division_is_float_and_zero_is_null() {
        assert_eq!(
            arith(ArithOp::Div, &Val::Int(7), &Val::Int(2)),
            Val::Float(3.5)
        );
        assert_eq!(arith(ArithOp::Div, &Val::Int(1), &Val::Int(0)), Val::Null);
        assert_eq!(
            arith(ArithOp::Div, &Val::Int(1), &Val::Float(0.0)),
            Val::Null
        );
        assert_eq!(
            arith(ArithOp::Mul, &Val::Float(f64::MAX), &Val::Float(2.0)),
            Val::Null,
            "infinite results are null"
        );
    }

    #[test]
    fn numeric_strings_coerce_and_others_are_null() {
        assert_eq!(arith(ArithOp::Add, &s("2"), &Val::Int(3)), Val::Int(5));
        assert_eq!(
            arith(ArithOp::Mul, &s("1.5"), &Val::Int(2)),
            Val::Float(3.0)
        );
        assert_eq!(arith(ArithOp::Add, &s("abc"), &Val::Int(1)), Val::Null);
        assert_eq!(arith(ArithOp::Add, &s("inf"), &Val::Int(1)), Val::Null);
        assert_eq!(arith(ArithOp::Add, &s("NaN"), &Val::Int(1)), Val::Null);
        assert_eq!(
            arith(ArithOp::Add, &Val::Bool(true), &Val::Int(1)),
            Val::Null
        );
        assert_eq!(arith(ArithOp::Add, &Val::Null, &Val::Int(1)), Val::Null);
        assert_eq!(arith(ArithOp::Add, &Val::Missing, &Val::Int(1)), Val::Null);
        assert_eq!(apply_func(Func::Abs, s("-4")), Val::Int(4));
        assert_eq!(negate(&s("x")), Val::Null);
    }

    #[test]
    fn functions_and_case_mapping_borrow_when_unchanged() {
        let Val::Str(up) = apply_func(Func::Upper, s("AAPL")) else {
            panic!()
        };
        assert!(matches!(up, Cow::Borrowed("AAPL")));
        let Val::Str(up) = apply_func(Func::Upper, s("ÄPFEL")) else {
            panic!()
        };
        assert!(matches!(up, Cow::Borrowed(_)));
        assert_eq!(apply_func(Func::Upper, s("aapl")), s("AAPL"));
        assert_eq!(apply_func(Func::Lower, s("ÄPL")), s("äpl"));
        assert_eq!(apply_func(Func::Upper, s("straße")), s("STRASSE"));
        assert_eq!(apply_func(Func::Len, s("ÄPL")), Val::Int(3));
        assert_eq!(apply_func(Func::Len, Val::Int(5)), Val::Null);
        assert_eq!(apply_func(Func::Upper, Val::Int(5)), Val::Null);
        assert_eq!(apply_func(Func::Upper, Val::Missing), Val::Missing);
        assert_eq!(apply_func(Func::Len, Val::Null), Val::Null);
        assert_eq!(Func::from_name("uPpEr"), Some(Func::Upper));
        assert_eq!(Func::from_name("trim"), None);
    }

    #[test]
    fn comparisons_are_typed() {
        assert_eq!(
            compare_vals(&Val::Int(1), CmpOp::Lt, &Val::Float(1.5)),
            TriBool::True
        );
        assert_eq!(
            compare_vals(&Val::Float(2.0), CmpOp::Eq, &Val::Int(2)),
            TriBool::True
        );
        assert_eq!(compare_vals(&s("a"), CmpOp::Lt, &s("b")), TriBool::True);
        assert_eq!(
            compare_vals(&s("1"), CmpOp::Eq, &Val::Int(1)),
            TriBool::Unknown
        );
        assert_eq!(
            compare_vals(&Val::Null, CmpOp::Eq, &Val::Null),
            TriBool::Unknown
        );
        assert_eq!(
            compare_vals(&Val::Missing, CmpOp::Ne, &Val::Int(1)),
            TriBool::Unknown
        );
        assert_eq!(
            compare_vals(&Val::Other, CmpOp::Eq, &Val::Other),
            TriBool::Unknown
        );
        assert_eq!(
            compare_vals(&Val::Bool(true), CmpOp::Gt, &Val::Bool(false)),
            TriBool::True
        );
    }
}
