//! Resolve exact scalars once at admission. A bound plan lives only for the
//! immutable layout and policy revision held by its reader.
use super::*;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::io::Write as _;
use volts_codec::{Scalar, View};
use volts_model::{CmpOp, Expr, Literal};
use volts_schema::manifest::Kind;

type Result<T> = std::result::Result<T, &'static str>;
const BAD: &str = "BAD_FILTER";

#[derive(Clone, PartialEq, Eq, Hash, Ord, PartialOrd)]
pub(crate) enum Key {
    Text(String),
    Bool(bool),
    Int(i64),
    Uint(u64),
    Decimal(i64, u8),
}

impl Key {
    pub(crate) fn new(value: Scalar<'_>) -> Result<Self> {
        Ok(match value {
            Scalar::Text(s) => Self::Text(s.into()),
            Scalar::Bool(b) => Self::Bool(b),
            Scalar::Int(n) => Self::Int(n),
            Scalar::Uint(n) => Self::Uint(n),
            Scalar::Decimal(n, s) => Self::Decimal(n, s),
            _ => return Err(BAD),
        })
    }
    fn value(&self) -> Scalar<'_> {
        match self {
            Self::Text(s) => Scalar::Text(s),
            Self::Bool(b) => Scalar::Bool(*b),
            Self::Int(n) => Scalar::Int(*n),
            Self::Uint(n) => Scalar::Uint(*n),
            Self::Decimal(n, s) => Scalar::Decimal(*n, *s),
        }
    }
}

pub(crate) struct Plan {
    test: Test,
    fields: BTreeSet<String>,
}

enum Test {
    All,
    Compare(usize, CmpOp, Key),
    WireText(usize, CmpOp, String),
    Group(bool, Vec<Test>),
    Not(Box<Test>),
}

fn compare(op: CmpOp, cmp: Ordering) -> bool {
    match op {
        CmpOp::Eq => cmp.is_eq(),
        CmpOp::Ne => cmp.is_ne(),
        CmpOp::Lt => cmp.is_lt(),
        CmpOp::Le => cmp.is_le(),
        CmpOp::Gt => cmp.is_gt(),
        CmpOp::Ge => cmp.is_ge(),
    }
}

// Raw quoted predicates compare the same decimal strings as the JSON model.
// At most 21 bytes: a sign, zero, point and 18 fractional digits. Integer
// extremes need 20 bytes. No business document or heap allocation per row.
fn wire_order(value: Scalar<'_>, text: &str) -> Option<Ordering> {
    let mut buf = [0u8; 21];
    let mut out = &mut buf[..];
    match value {
        Scalar::Uint(n) => write!(out, "{n}"),
        Scalar::Int(n) | Scalar::Decimal(n, 0) => write!(out, "{n}"),
        Scalar::Decimal(n, scale @ 1..=18) => {
            let base = 10_u64.pow(u32::from(scale));
            let sign = if n < 0 { "-" } else { "" };
            let n = n.unsigned_abs();
            write!(
                out,
                "{sign}{}.{:0width$}",
                n / base,
                n % base,
                width = usize::from(scale)
            )
        }
        _ => return None,
    }
    .ok()?;
    let len = 21 - out.len();
    Some(buf[..len].cmp(text.as_bytes()))
}

impl Test {
    fn eval(&self, row: &View<'_>) -> bool {
        match self {
            Test::All => true,
            Test::Not(p) => !p.eval(row),
            Test::Group(true, items) => items.iter().any(|p| p.eval(row)),
            Test::Group(false, items) => items.iter().all(|p| p.eval(row)),
            Test::Compare(i, op, key) => row
                .at(*i)
                .is_some_and(|actual| compare(*op, actual.cmp(&key.value()))),
            Test::WireText(i, op, text) => row
                .at(*i)
                .and_then(|actual| wire_order(actual, text))
                .is_some_and(|order| compare(*op, order)),
        }
    }
}

struct Compiler<'a> {
    layout: &'a Layout,
    allowed: Option<&'a BTreeSet<String>>,
    fields: BTreeSet<String>,
    remaining: usize,
}
impl Compiler<'_> {
    fn bind_field(&mut self, name: &str) -> Result<usize> {
        self.remaining = self.remaining.checked_sub(1).ok_or(BAD)?;
        if self.allowed.is_some_and(|fields| !fields.contains(name)) {
            return Err("DENIED");
        }
        let i = self.layout.field(name).ok_or(BAD)?;
        self.fields.insert(name.to_owned());
        Ok(i)
    }

    fn test(&mut self, name: &str, op: CmpOp, v: &Value) -> Result<Test> {
        let name = name.strip_prefix('/').unwrap_or(name);
        let i = self.bind_field(name)?;
        let value = if let Some(obj) = v.as_object() {
            let kind = &self.layout.schema().manifest().fields[name].kind;
            let declared = match kind {
                Kind::Boolean => "bool",
                Kind::Int64 | Kind::Uint64 => "int",
                Kind::Decimal => "decimal",
                Kind::TimestampNs => "timestamp",
                Kind::String | Kind::Enum => "string",
            };
            if obj.len() != 2 || v["type"] != declared {
                return Err(BAD);
            }
            &v["value"]
        } else {
            v
        };
        let literal = self.layout.literal(i, value).map_err(|_| BAD)?;
        Ok(Test::Compare(i, op, Key::new(literal)?))
    }

    fn literal(&mut self, name: &str, op: CmpOp, literal: &Literal) -> Result<Test> {
        let i = self.bind_field(name)?;
        let kind = &self.layout.schema().manifest().fields[name].kind;
        let numeric = matches!(
            kind,
            Kind::Decimal | Kind::Int64 | Kind::Uint64 | Kind::TimestampNs
        );
        let value = match literal {
            Literal::Str(s) => Value::String(s.clone()),
            Literal::Dec(s) if numeric => Value::String(s.clone()),
            Literal::Int(n) if numeric => Value::String(n.to_string()),
            Literal::Bool(b) => json!(b),
            _ => return Err(BAD),
        };
        if let Literal::Str(s) = literal {
            if numeric {
                // A canonical spelling is one-to-one, so equality may still
                // use the typed index. Other spellings remain literal text.
                if matches!(op, CmpOp::Eq | CmpOp::Ne) {
                    if let Ok(key) = self.layout.literal(i, &value) {
                        return Ok(Test::Compare(i, op, Key::new(key)?));
                    }
                }
                return Ok(Test::WireText(i, op, s.clone()));
            }
        }
        let key = self.layout.literal(i, &value).map_err(|_| BAD)?;
        Ok(Test::Compare(i, op, Key::new(key)?))
    }

    fn text(&mut self, expr: &Expr) -> Result<Test> {
        self.remaining = self.remaining.checked_sub(1).ok_or(BAD)?;
        match expr {
            Expr::Compare { path, op, literal } if path.len() == 1 => {
                self.literal(&path[0], *op, literal)
            }
            Expr::And(l, r) | Expr::Or(l, r) => Ok(Test::Group(
                matches!(expr, Expr::Or(..)),
                vec![self.text(l)?, self.text(r)?],
            )),
            Expr::Not(p) => Ok(Test::Not(Box::new(self.text(p)?))),
            Expr::In { path, values } if path.len() == 1 => Ok(Test::Group(
                true,
                values
                    .iter()
                    .map(|v| self.literal(&path[0], CmpOp::Eq, v))
                    .collect::<Result<_>>()?,
            )),
            _ => Err(BAD),
        }
    }

    fn object(&mut self, v: &Value, depth: usize) -> Result<Test> {
        if depth > 16 || self.remaining == 0 {
            return Err(BAD);
        }

        let object = v.as_object().ok_or(BAD)?;
        let n = if object.contains_key("v") {
            if depth != 0 || v["v"] != 1 {
                return Err(BAD);
            }
            object.len() - 1
        } else {
            object.len()
        };
        let op = v["op"].as_str().ok_or(BAD)?;
        if matches!(op, "and" | "or" | "not") {
            self.remaining -= 1;
        }
        match op {
            "and" | "or" if n == 2 => {
                let args = v["args"]
                    .as_array()
                    .filter(|a| !a.is_empty() && a.len() <= 128)
                    .ok_or(BAD)?;
                Ok(Test::Group(
                    op == "or",
                    args.iter()
                        .map(|x| self.object(x, depth + 1))
                        .collect::<Result<_>>()?,
                ))
            }
            "not" if n == 2 => Ok(Test::Not(Box::new(self.object(&v["arg"], depth + 1)?))),
            "in" if n == 3 => {
                let values = v["values"]
                    .as_array()
                    .filter(|a| !a.is_empty() && a.len() <= 128)
                    .ok_or(BAD)?;
                let name = v["field"].as_str().ok_or(BAD)?;
                Ok(Test::Group(
                    true,
                    values
                        .iter()
                        .map(|x| self.test(name, CmpOp::Eq, x))
                        .collect::<Result<_>>()?,
                ))
            }
            _ if n == 3 => {
                let op = match op {
                    "eq" => CmpOp::Eq,
                    "ne" => CmpOp::Ne,
                    "lt" => CmpOp::Lt,
                    "lte" => CmpOp::Le,
                    "gt" => CmpOp::Gt,
                    "gte" => CmpOp::Ge,
                    _ => return Err(BAD),
                };
                self.test(v["field"].as_str().ok_or(BAD)?, op, &v["value"])
            }
            _ => Err(BAD),
        }
    }
}

impl Plan {
    pub fn bind(
        layout: &Layout,
        predicate: Option<&Value>,
        allowed: Option<&BTreeSet<String>>,
    ) -> Result<Self> {
        let mut c = Compiler {
            layout,
            allowed,
            fields: BTreeSet::new(),
            remaining: 128,
        };
        let test = match predicate {
            None => Test::All,
            Some(Value::String(s)) if s.is_empty() => Test::All,
            Some(Value::String(s)) => c.text(&volts_model::parse_expr(s).map_err(|_| BAD)?)?,
            Some(v) => c.object(v, 0)?,
        };
        Ok(Self {
            test,
            fields: c.fields,
        })
    }
    pub fn restrict(mut self, policy: Self) -> Self {
        self.test = Test::Group(false, vec![policy.test, self.test]);
        self
    }
    pub fn fields(&self) -> &BTreeSet<String> {
        &self.fields
    }
    pub fn matches(&self, view: &View<'_>) -> bool {
        self.test.eval(view)
    }
    pub(super) fn equality(&self) -> Option<(usize, &Key)> {
        if let Test::Compare(i, CmpOp::Eq, key) = &self.test {
            Some((*i, key))
        } else {
            None
        }
    }
}

pub(super) struct Index {
    pub ordinal: usize,
    pub name: String,
    pub buckets: HashMap<Key, BTreeSet<String>>,
    pub routes: HashMap<Key, Vec<std::sync::Weak<Reader>>>,
    max_bytes: usize,
    max_keys: usize,
    used: usize,
    count: usize,
    pub active: bool,
}

pub(super) fn indexes(
    layout: &Layout,
    config: &BrokerConfig,
) -> std::result::Result<Vec<Index>, String> {
    let mut out = Vec::new();
    for spec in config
        .query_indexes
        .iter()
        .filter(|spec| spec.topic == layout.topic())
    {
        let name = spec
            .fields
            .first()
            .and_then(|f| f.strip_prefix('/'))
            .ok_or("invalid index field")?;
        let ordinal = layout.field(name).ok_or("unknown native index field")?;
        let kind = match layout.schema().manifest().fields[name].kind {
            Kind::String | Kind::Enum => "string",
            Kind::Boolean => "bool",
            Kind::TimestampNs => "timestamp",
            _ => "number",
        };
        if spec.fields.len() != 1
            || spec.kind != "equality"
            || spec.scalar != kind
            || out.iter().any(|i: &Index| i.ordinal == ordinal)
        {
            return Err(format!("invalid native equality index {}", spec.name));
        }
        out.push(Index {
            ordinal,
            name: spec.name.clone(),
            buckets: HashMap::new(),
            routes: HashMap::new(),
            max_bytes: spec.max_bytes,
            max_keys: spec.max_keys,
            count: 0,
            used: 0,
            active: true,
        });
    }
    Ok(out)
}

impl Index {
    pub fn key(&self, view: &View<'_>) -> Key {
        Key::new(view.at(self.ordinal).expect("bound field")).expect("required scalar")
    }
    pub fn update(&mut self, id: &str, old: Option<&Key>, new: Option<&Key>) {
        if !self.active || old == new {
            return;
        }
        let charge = |key: &Key| {
            192 + id.len()
                + match key {
                    Key::Text(s) => s.len(),
                    _ => 0,
                }
        };
        if let Some(k) = old {
            if let Some(set) = self.buckets.get_mut(k) {
                if set.remove(id) {
                    self.used -= charge(k);
                    self.count -= 1;
                }
                if set.is_empty() {
                    self.buckets.remove(k);
                }
            }
        }
        if let Some(k) = new {
            self.used += charge(k);
            self.count += 1;
            if self.used > self.max_bytes || self.count > self.max_keys {
                self.active = false;
                self.buckets = HashMap::new();
                return;
            }
            self.buckets.entry(k.clone()).or_default().insert(id.into());
        }
    }
}
