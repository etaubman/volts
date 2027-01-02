use crate::{Error, Layout, Result};
use serde_json::Value;
use volts_schema::manifest::Kind;

/// Exact filter values. Compare values only within a bound field: the
/// descriptor fixes the kind and decimal scale. Enums compare by label, not
/// their physical code. Missing and null are never silently mapped to zero.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Scalar<'a> {
    Missing,
    Null,
    Text(&'a str),
    Bool(bool),
    Int(i64),
    Uint(u64),
    Decimal(i64, u8),
}

impl Scalar<'_> {
    pub fn to_json(&self) -> Option<Value> {
        Some(match *self {
            Self::Missing => return None,
            Self::Null => Value::Null,
            Self::Text(text) => Value::String(text.to_owned()),
            Self::Bool(value) => Value::Bool(value),
            Self::Uint(value) => Value::String(value.to_string()),
            Self::Int(value) | Self::Decimal(value, 0) => Value::String(value.to_string()),
            Self::Decimal(value, scale) => {
                let digits = format!(
                    "{:0width$}",
                    value.unsigned_abs(),
                    width = usize::from(scale) + 1
                );
                let (whole, tail) = digits.split_at(digits.len() - usize::from(scale));
                let sign = if value < 0 { "-" } else { "" };
                Value::String(format!("{sign}{whole}.{tail}"))
            }
        })
    }
}

pub(crate) fn ascii(text: &[u8]) -> Result<&str> {
    if text.iter().all(|b| (32..=126).contains(b)) {
        std::str::from_utf8(text).map_err(|_| Error::Record)
    } else {
        Err(Error::Record)
    }
}

impl Layout {
    /// Parse an exact literal using the manifest wire convention. Bind the
    /// field once and keep its value alive for the duration of the plan.
    pub fn literal<'a>(&self, ordinal: usize, value: &'a Value) -> Result<Scalar<'a>> {
        let field = self.columns.get(ordinal).ok_or(Error::Record)?;
        if !field.accepts(value) {
            return Err(Error::Record);
        }
        if let Some(flag) = value.as_bool() {
            return Ok(Scalar::Bool(flag));
        }
        let text = value.as_str().ok_or(Error::Record)?;
        match field.kind {
            Kind::String => ascii(text.as_bytes()).map(Scalar::Text),
            Kind::Enum => Ok(Scalar::Text(text)),
            Kind::Boolean => Err(Error::Record),
            Kind::Uint64 => text.parse().map(Scalar::Uint).map_err(|_| Error::Record),
            Kind::Int64 | Kind::TimestampNs => {
                let n = text.parse().map_err(|_| Error::Record)?;
                if self.fields()[ordinal].exclude_signed_min && n == i64::MIN {
                    return Err(Error::Record);
                }
                Ok(Scalar::Int(n))
            }
            Kind::Decimal => {
                // Field::accepts checked sign, canonical spelling and precision.
                // Precision is bounded by 18, so this cannot overflow i64.
                let magnitude = text
                    .bytes()
                    .filter(u8::is_ascii_digit)
                    .fold(0_i64, |n, digit| n * 10 + i64::from(digit - b'0'));
                let mantissa = if text.starts_with('-') {
                    -magnitude
                } else {
                    magnitude
                };
                Ok(Scalar::Decimal(mantissa, field.scale.unwrap()))
            }
        }
    }
}
