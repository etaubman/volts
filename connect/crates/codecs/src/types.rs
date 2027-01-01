use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decimal {
    pub unscaled: i128,
    pub scale: u32,
}

impl Decimal {
    pub fn parse(text: &str) -> Result<Self, CodecError> {
        let text = text.trim();
        if text.is_empty() || text.contains('e') || text.contains('E') {
            return Err(CodecError::LossyDecimal);
        }
        let negative = text.starts_with('-');
        let digits = text.trim_start_matches('-');
        let (whole, frac) = match digits.split_once('.') {
            Some((whole, frac)) => (whole, frac),
            None => (digits, ""),
        };
        if whole.is_empty() || !whole.chars().all(|c| c.is_ascii_digit()) {
            return Err(CodecError::LossyDecimal);
        }
        if !frac.chars().all(|c| c.is_ascii_digit()) {
            return Err(CodecError::LossyDecimal);
        }
        let mut unscaled: i128 = 0;
        for ch in whole.chars().chain(frac.chars()) {
            unscaled = unscaled
                .checked_mul(10)
                .and_then(|value| value.checked_add((ch as u8 - b'0') as i128))
                .ok_or(CodecError::LossyDecimal)?;
        }
        if negative {
            unscaled = -unscaled;
        }
        Ok(Self {
            unscaled,
            scale: frac.len() as u32,
        })
    }

    pub fn canonical(&self) -> String {
        let negative = self.unscaled < 0;
        let mut digits = self.unscaled.abs().to_string();
        if self.scale > 0 {
            while digits.len() <= self.scale as usize {
                digits.insert(0, '0');
            }
            let split = digits.len() - self.scale as usize;
            digits.insert(split, '.');
        }
        if negative {
            format!("-{digits}")
        } else {
            digits
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Field {
    Absent,
    Null,
    Bool(bool),
    Int(i64),
    Decimal(Decimal),
    Text(String),
    Timestamp { unix_nanos: i128, unit: TimeUnit },
    Enum(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeUnit {
    Millis,
    Micros,
    Nanos,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Normalized {
    pub fields: Vec<(u16, Field)>,
    pub presence: Vec<u8>,
    pub original: Vec<u8>,
}

impl Normalized {
    pub fn canonical_bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&self.presence);
        for (id, field) in &self.fields {
            out.extend_from_slice(&id.to_be_bytes());
            match field {
                Field::Absent => out.push(0),
                Field::Null => out.push(1),
                Field::Bool(value) => {
                    out.push(2);
                    out.push(u8::from(*value));
                }
                Field::Int(value) => {
                    out.push(3);
                    out.extend_from_slice(&value.to_be_bytes());
                }
                Field::Decimal(value) => {
                    out.push(4);
                    out.extend_from_slice(value.canonical().as_bytes());
                    out.push(0);
                }
                Field::Text(value) | Field::Enum(value) => {
                    out.push(5);
                    out.extend_from_slice(value.as_bytes());
                    out.push(0);
                }
                Field::Timestamp { unix_nanos, .. } => {
                    out.push(6);
                    out.extend_from_slice(&unix_nanos.to_be_bytes());
                }
            }
        }
        out
    }
}

#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum CodecError {
    #[error("payload exceeds decode budget")]
    Oversize,
    #[error("nesting exceeds decode budget")]
    TooDeep,
    #[error("lossy decimal conversion")]
    LossyDecimal,
    #[error("lossy timestamp conversion")]
    LossyTimestamp,
    #[error("unknown enum value")]
    UnknownEnum,
    #[error("null cannot become a delete")]
    NullNotDelete,
    #[error("required field {0} is absent")]
    MissingRequired(String),
    #[error("unknown schema {0}")]
    UnknownSchema(String),
    #[error("schema cache refresh requires authorization")]
    UnauthorizedRefresh,
    #[error("duplicate JSON key")]
    DuplicateKey,
    #[error("malformed payload")]
    Malformed,
    #[error("lane {0} blocked by unknown schema")]
    LaneBlocked(String),
    #[error("field {field}: {code}")]
    Field { field: String, code: &'static str },
    #[error("schema fetch exceeded the time budget")]
    FetchTimeout,
    #[error("schema registry URL is not a loopback endpoint")]
    RemoteRegistry,
    #[error("unsupported codec {0}")]
    UnsupportedCodec(String),
}

impl CodecError {
    pub fn diagnostic(&self) -> String {
        match self {
            Self::MissingRequired(field) => format!("field {field}: required"),
            Self::NullNotDelete => "field delete: null is not a delete".into(),
            Self::LossyDecimal => "field decimal: lossy conversion".into(),
            Self::LossyTimestamp => "field timestamp: lossy conversion".into(),
            Self::UnknownEnum => "field enum: unknown value".into(),
            Self::Field { field, code } => format!("field {field}: {code}"),
            other => other.to_string(),
        }
    }
}

pub fn json_depth(value: &Value, depth: usize, max: usize) -> Result<(), CodecError> {
    if depth > max {
        return Err(CodecError::TooDeep);
    }
    match value {
        Value::Array(items) => {
            for item in items {
                json_depth(item, depth + 1, max)?;
            }
        }
        Value::Object(map) => {
            for item in map.values() {
                json_depth(item, depth + 1, max)?;
            }
        }
        _ => {}
    }
    Ok(())
}
