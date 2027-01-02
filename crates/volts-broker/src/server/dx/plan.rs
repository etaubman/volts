//! Validated, bound expressions. No JSON numbers are routed through f64.
use super::*;
use serde::Deserialize;
use std::cmp::Ordering as Cmp;

#[derive(Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(super) struct Plan {
    #[serde(default)]
    pub filter: Option<Value>,
    #[serde(default)]
    pub select: Vec<String>,
    #[serde(default)]
    pub sort: Vec<Sort>,
    pub limit: Option<usize>,
}
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Sort {
    pub field: String,
    pub(super) dir: String,
    nulls: Option<String>,
    #[serde(skip)]
    exact: bool,
}

pub(super) fn field(path: &Value) -> Result<String, Fault> {
    let name = path.as_str().and_then(|s| s.strip_prefix('/')).ok_or(BAD)?;
    ensure(!name.is_empty() && name.len() <= 128 && !name.contains('/'))?;
    let mut chars = name.chars();
    let mut out = String::new();
    while let Some(c) = chars.next() {
        out.push(if c == '~' {
            match chars.next() {
                Some('0') => '~',
                Some('1') => '/',
                _ => return Err(BAD),
            }
        } else {
            c
        });
    }
    Ok(out)
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
enum Scalar {
    Null,
    Bool(bool),
    Text(String),
    Number(String),
    Timestamp(i128),
}

pub(super) fn numeric(s: &str, kind: &str) -> bool {
    let unsigned = s.strip_prefix('-').unwrap_or(s);
    let (whole, frac) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    !whole.is_empty()
        && (whole == "0" || !whole.starts_with('0'))
        && whole.bytes().all(|c| c.is_ascii_digit())
        && match kind {
            "int" => whole.len() <= 39 && !unsigned.contains('.'),
            "timestamp" => whole.len() <= 20 && !unsigned.contains('.'),
            "decimal" => {
                whole.len() <= 38
                    && (!unsigned.contains('.')
                        || (!frac.is_empty()
                            && frac.len() <= 38
                            && frac.bytes().all(|c| c.is_ascii_digit())))
            }
            _ => false,
        }
}

pub(super) fn decimal_cmp(a: &str, b: &str) -> Cmp {
    fn parts(v: &str) -> (bool, &str, &str) {
        let unsigned = v.trim_start_matches('-');
        let (whole, frac) = unsigned.split_once('.').unwrap_or((unsigned, ""));
        let frac = frac.trim_end_matches('0');
        (
            v.starts_with('-') && (whole != "0" || !frac.is_empty()),
            whole,
            frac,
        )
    }
    let (negative, x, xf) = parts(a);
    let (other, y, yf) = parts(b);
    if negative != other {
        return other.cmp(&negative);
    }
    let order = x
        .len()
        .cmp(&y.len())
        .then_with(|| x.cmp(y))
        .then_with(|| xf.cmp(yf));
    if negative {
        order.reverse()
    } else {
        order
    }
}

impl Scalar {
    fn parse(v: &Value) -> Result<Self, Fault> {
        let kind = v["type"].as_str().ok_or(BAD)?;
        let value = &v["value"];
        ensure(v.as_object().ok_or(BAD)?.len() == if kind == "null" { 1 } else { 2 })?;
        match kind {
            "null" => Ok(Self::Null),
            "bool" => Ok(Self::Bool(value.as_bool().ok_or(BAD)?)),
            "string" => {
                let s = value.as_str().ok_or(BAD)?;
                ensure(s.len() <= 4096)?;
                Ok(Self::Text(s.into()))
            }
            _ => {
                let s = value.as_str().ok_or(BAD)?;
                ensure(numeric(s, kind))?;
                if kind == "timestamp" {
                    Ok(Self::Timestamp(s.parse().map_err(|_| BAD)?))
                } else {
                    Ok(Self::Number(s.into()))
                }
            }
        }
    }

    fn compare(&self, v: &Value) -> Option<Cmp> {
        match self {
            Self::Null => None,
            Self::Bool(x) => Some(v.as_bool()?.cmp(x)),
            Self::Text(x) => Some(v.as_str()?.cmp(x)),
            Self::Timestamp(x) => Some(v.as_str()?.parse::<i128>().ok()?.cmp(x)),
            Self::Number(x) => {
                let raw;
                let s = match v {
                    Value::String(s) => s.as_str(),
                    Value::Number(n) if n.is_i64() || n.is_u64() => {
                        raw = n.to_string();
                        &raw
                    }
                    _ => return None,
                };
                (numeric(s, "decimal") || numeric(s, "int")).then(|| decimal_cmp(s, x))
            }
        }
    }
}

#[derive(Clone, serde::Serialize)]
enum Expr {
    Group(bool, Vec<Expr>),
    Not(Box<Expr>),
    Test(String, String, Vec<Scalar>),
}

fn combine(any: bool, mut items: impl Iterator<Item = Option<bool>>) -> Option<bool> {
    let mut result = Some(!any);
    for item in items.by_ref() {
        if item == Some(any) {
            return item;
        }
        if item.is_none() {
            result = None
        }
    }
    result
}

impl Expr {
    fn bind(v: &Value, params: &Value, depth: usize, budget: &mut usize) -> Result<Self, Fault> {
        ensure(depth <= 16 && *budget > 0)?;
        *budget -= 1;
        let obj = v.as_object().ok_or(BAD)?;
        let root = usize::from(depth == 1);
        ensure(if depth == 1 {
            v["v"] == 1
        } else {
            !obj.contains_key("v")
        })?;
        let op = v["op"].as_str().ok_or(BAD)?;
        if matches!(op, "and" | "or" | "not") {
            ensure(obj.len() == 2 + root)?;
            if op == "not" {
                return Ok(Self::Not(Box::new(Self::bind(
                    &v["arg"],
                    params,
                    depth + 1,
                    budget,
                )?)));
            }
            let args = v["args"].as_array().ok_or(BAD)?;
            ensure(!args.is_empty())?;
            return Ok(Self::Group(
                op == "or",
                args.iter()
                    .map(|arg| Self::bind(arg, params, depth + 1, budget))
                    .collect::<Result<_, _>>()?,
            ));
        }
        let field = field(&v["field"])?;
        let values = match op {
            "is_null" | "is_missing" => {
                ensure(obj.len() == 2 + root)?;
                Vec::new()
            }
            "in" => {
                let values = v["values"].as_array().ok_or(BAD)?;
                ensure(obj.len() == 3 + root && (1..=128).contains(&values.len()))?;
                values.iter().map(Scalar::parse).collect::<Result<_, _>>()?
            }
            "eq" | "ne" | "lt" | "lte" | "gt" | "gte" => {
                ensure(obj.len() == 3 + root)?;
                let value = if let Some(p) = v.get("param") {
                    &params[p.as_str().ok_or(BAD)?]
                } else {
                    &v["value"]
                };
                vec![Scalar::parse(value)?]
            }
            _ => return Err(BAD),
        };
        Ok(Self::Test(op.into(), field, values))
    }
    fn eval(&self, row: &Value) -> Option<bool> {
        match self {
            Self::Not(x) => x.eval(row).map(|yes| !yes),
            Self::Group(any, args) => combine(*any, args.iter().map(|x| x.eval(row))),
            Self::Test(op, name, values) => {
                let value = row.get(name);
                match op.as_str() {
                    "is_missing" => Some(value.is_none()),
                    "is_null" => Some(value == Some(&Value::Null)),
                    "in" => combine(
                        true,
                        values.iter().map(|s| s.compare(value?).map(Cmp::is_eq)),
                    ),
                    _ => {
                        let c = values[0].compare(value?)?;
                        Some(match op.as_str() {
                            "eq" => c.is_eq(),
                            "ne" => c.is_ne(),
                            "lt" => c.is_lt(),
                            "lte" => c.is_le(),
                            "gt" => c.is_gt(),
                            _ => c.is_ge(),
                        })
                    }
                }
            }
        }
    }
}

#[derive(Clone)]
pub(super) struct Bound {
    visible: Option<crate::read_fields::Visibility>,
    expr: Option<Expr>,
    pub plan: Plan,
}

impl Bound {
    pub fn new(req: &Value) -> Result<Self, Fault> {
        let mut plan: Plan =
            serde_json::from_value(req.get("plan").cloned().unwrap_or_else(|| json!({})))
                .map_err(|_| BAD)?;
        ensure(
            plan.sort.len() <= 4
                && plan.select.len() <= 128
                && (1..=MAX_ROWS).contains(&plan.limit.unwrap_or(1000)),
        )?;
        for path in &mut plan.select {
            *path = field(&json!(path))?;
        }
        for s in &mut plan.sort {
            ensure(
                matches!(s.dir.as_str(), "asc" | "desc")
                    && s.nulls.as_deref().unwrap_or("last") == "last",
            )?;
            s.field = field(&json!(s.field))?;
        }
        let params = &req["params"];
        if let Some(map) = req.get("params") {
            let map = map.as_object().ok_or(BAD)?;
            ensure(map.len() <= 32)?;
            for (k, v) in map {
                ensure(
                    !k.is_empty()
                        && k.len() <= 64
                        && k.bytes().enumerate().all(|(i, b)| {
                            b == b'_' || b.is_ascii_alphabetic() || i > 0 && b.is_ascii_digit()
                        }),
                )?;
                Scalar::parse(v)?;
            }
        }
        let expr = plan
            .filter
            .as_ref()
            .or(req.get("filter"))
            .map(|v| Expr::bind(v, params, 1, &mut 128))
            .transpose()?;
        Ok(Self {
            expr,
            plan,
            visible: None,
        })
    }
    /// Projection is also a read boundary. Reject unobservable order and
    /// predicate fields before an index can answer a membership question.
    pub(super) fn restrict(&mut self, allowed: &crate::read_fields::Allowed) -> Result<(), Fault> {
        fn accessible(expr: &Expr, allowed: &crate::read_fields::Allowed) -> bool {
            match expr {
                Expr::Group(_, args) => args.iter().all(|e| accessible(e, allowed)),
                Expr::Not(e) => accessible(e, allowed),
                Expr::Test(_, key, _) => allowed.fields.contains(key),
            }
        }
        if self
            .expr
            .as_ref()
            .is_some_and(|expr| !accessible(expr, allowed))
            || self
                .plan
                .sort
                .iter()
                .any(|order| !allowed.fields.contains(&order.field))
            || self
                .plan
                .select
                .iter()
                .any(|name| !allowed.fields.contains(name))
        {
            return Err("NOT_ENTITLED");
        }
        self.visible = allowed.visible.clone();
        if self.plan.select.is_empty() {
            self.plan.select = allowed.fields.iter().cloned().collect();
        }
        Ok(())
    }
    /// Validate before allocating a scan or a live subscription. Registered
    /// string-encoded numbers require numeric ordering in every execution path.
    pub(super) fn check_fields(
        &mut self,
        schema: &volts_schema::manifest::Compiled,
    ) -> Result<(), Fault> {
        use volts_schema::manifest::{Kind, Manifest};
        fn check(expr: &Expr, manifest: &Manifest) -> Result<(), Fault> {
            match expr {
                Expr::Group(_, children) => {
                    for child in children {
                        check(child, manifest)?;
                    }
                }
                Expr::Not(inner) => check(inner, manifest)?,
                Expr::Test(_, path, literals) => {
                    let spec = manifest.fields.get(path).ok_or(BAD)?;
                    for literal in literals {
                        let valid = match literal {
                            Scalar::Null => spec.nullable,
                            Scalar::Bool(_) => spec.kind == Kind::Boolean,
                            Scalar::Text(text) => {
                                matches!(spec.kind, Kind::String | Kind::Enum)
                                    && spec.accepts(&json!(text))
                            }
                            Scalar::Number(text) => {
                                matches!(spec.kind, Kind::Int64 | Kind::Uint64 | Kind::Decimal)
                                    && spec.accepts(&json!(text))
                            }
                            Scalar::Timestamp(t) => {
                                spec.kind == Kind::TimestampNs
                                    && spec.accepts(&json!(t.to_string()))
                            }
                        };
                        ensure(valid)?;
                    }
                }
            }
            Ok(())
        }
        let manifest = schema.manifest();
        for name in &self.plan.select {
            ensure(manifest.fields.contains_key(name))?;
        }
        for order in &mut self.plan.sort {
            order.exact = manifest.fields.get(&order.field).ok_or(BAD)?.wire.is_some();
        }
        if let Some(filter) = &self.expr {
            check(filter, manifest)?;
        }
        Ok(())
    }

    pub(super) fn canonical(&self) -> Value {
        let sort = self
            .plan
            .sort
            .iter()
            .map(|s| (&s.field, &s.dir, "last"))
            .collect::<Vec<_>>();
        json!([
            self.expr,
            self.plan.select,
            sort,
            self.plan.limit.unwrap_or(1000)
        ])
    }

    /// Structural plan used for sharing. Includes bound literals, exact sort
    /// mode and comparator version. Independent of the public plan hash.
    pub(crate) fn structural_plan(&self) -> Value {
        json!({
            "expr": self.expr,
            "select": self.plan.select,
            "sort": self.plan.sort.iter().map(|s| json!({
                "field": s.field,
                "dir": s.dir,
                "nulls": "last",
                "exact": s.exact,
            })).collect::<Vec<_>>(),
            "limit": self.plan.limit.unwrap_or(1000),
            "comparator": 1,
        })
    }

    pub(crate) fn sort_identity(&self) -> Vec<crate::plan_identity::SortIdentity> {
        self.plan
            .sort
            .iter()
            .map(|s| crate::plan_identity::SortIdentity {
                field: s.field.clone(),
                dir: s.dir.clone(),
                nulls: "last".into(),
                exact: s.exact,
            })
            .collect()
    }

    pub(crate) fn selected_fields(&self) -> Vec<String> {
        self.plan.select.clone()
    }

    pub(crate) fn plan_limit(&self) -> usize {
        self.plan.limit.unwrap_or(1000)
    }

    /// Only equality on the actual primary field permits a point read.
    pub(super) fn primary_key(&self, key_field: &str) -> Option<&str> {
        fn extract<'a>(e: &'a Expr, key_field: &str) -> Option<&'a str> {
            match e {
                Expr::Test(op, field, args) if op == "eq" && field == key_field => {
                    let Scalar::Text(key) = args.first()? else {
                        return None;
                    };
                    Some(key)
                }
                Expr::Group(false, children) => {
                    children.iter().find_map(|expr| extract(expr, key_field))
                }
                _ => None,
            }
        }
        extract(self.expr.as_ref()?, key_field)
    }
    pub(super) fn index_predicate(&self) -> Option<super::index::Predicate<'_>> {
        use super::index::Predicate;
        let Expr::Test(op, path, values) = self.expr.as_ref()? else {
            return None;
        };
        if matches!(op.as_str(), "is_null" | "is_missing") {
            return Some(Predicate::new(path, op, "", Value::Null));
        }
        if !matches!(op.as_str(), "eq" | "lt" | "lte" | "gt" | "gte") {
            return None;
        }
        let (kind, image) = match values.first()? {
            Scalar::Null => return None,
            Scalar::Bool(v) => ("bool", json!(v)),
            Scalar::Text(v) => ("string", json!(v)),
            Scalar::Timestamp(v) => ("timestamp", json!(v.to_string())),
            Scalar::Number(v) => ("number", json!(v)),
        };
        Some(Predicate::new(path, op, kind, image))
    }
    pub fn permits(&self, row: &Value) -> bool {
        self.visible.as_ref().is_none_or(|visible| visible(row))
    }
    pub fn matches(&self, row: &Value) -> bool {
        self.permits(row) && self.expr.as_ref().is_none_or(|e| e.eval(row) == Some(true))
    }
    pub fn compare(&self, a: &Row, b: &Row) -> Cmp {
        for sort in &self.plan.sort {
            let x = a.data.get(&sort.field);
            let y = b.data.get(&sort.field);
            let order = match (x, y) {
                (None, None) => Cmp::Equal,
                (None, _) => Cmp::Greater,
                (_, None) => Cmp::Less,
                (Some(Value::Null), Some(Value::Null)) => Cmp::Equal,
                (Some(Value::Null), _) => Cmp::Greater,
                (_, Some(Value::Null)) => Cmp::Less,
                (Some(x), Some(y)) => {
                    let order = match (x, y) {
                        (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
                        (Value::Number(x), Value::Number(y)) => {
                            decimal_cmp(&x.to_string(), &y.to_string())
                        }
                        (Value::String(x), Value::String(y)) if sort.exact => decimal_cmp(x, y),
                        (Value::String(x), Value::String(y)) => x.cmp(y),
                        _ => kind(x).cmp(&kind(y)),
                    };
                    if sort.dir == "desc" {
                        order.reverse()
                    } else {
                        order
                    }
                }
            };
            if !order.is_eq() {
                return order;
            }
        }
        a.key.cmp(&b.key)
    }
    pub fn project(&self, row: Row) -> Value {
        let data = if self.plan.select.is_empty() {
            (*row.data).clone()
        } else {
            Value::Object(
                self.plan
                    .select
                    .iter()
                    .filter_map(|k| row.data.get(k).map(|v| (k.clone(), v.clone())))
                    .collect(),
            )
        };
        json!({"key":row.key,"version":row.version.to_string(),"data":data})
    }
}

fn kind(v: &Value) -> u8 {
    match v {
        Value::Bool(_) => 0,
        Value::Number(_) => 1,
        Value::String(_) => 2,
        _ => 3,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_comparisons() {
        for (a, b) in [
            ("1.10", "1.02"),
            ("-0.001", "-0.1"),
            ("9007199254740993", "9007199254740992"),
        ] {
            assert_eq!(decimal_cmp(a, b), Cmp::Greater);
        }
        assert_eq!(decimal_cmp("-0", "0.0"), Cmp::Equal);
    }
    #[test]
    fn non_floating_point_predicates_preserve_exact_magnitude_and_unknown() {
        for (kind, large, small) in [
            ("int", "9007199254740993", "9007199254740992"),
            ("decimal", "1.10", "1.02"),
        ] {
            let plan=Bound::new(&json!({"filter":{"v":1,"op":"gt","field":"/qty","value":{"type":kind,"value":small}}})).unwrap();
            assert!(plan.matches(&json!({"qty":large})));
            for v in [json!({}), json!({"qty":null}), json!({"qty":small})] {
                assert!(!plan.matches(&v));
            }
        }
    }
    #[test]
    fn unknown_survives_negation() {
        let plan=Bound::new(&json!({"filter":{"v":1,"op":"not","arg":{"op":"eq","field":"/qty","param":"n"}},"params":{"n":{"type":"int","value":"9007199254740993"}}})).unwrap();
        for row in [
            json!({}),
            json!({"qty":null}),
            json!({"qty":"9007199254740993"}),
        ] {
            assert!(!plan.matches(&row))
        }
        assert!(plan.matches(&json!({"qty":"9007199254740992"})));
    }
}
