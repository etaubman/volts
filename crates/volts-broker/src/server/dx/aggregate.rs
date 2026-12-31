//! Group state uses scaled signed integers with checked arithmetic.
//! Only source rows belonging to the old and new groups affect an update.
use super::*;
use std::collections::{BTreeMap, BTreeSet};

pub(in crate::server::dx) struct Groups {
    fields: Vec<String>,
    measures: Vec<Measure>,
    having: Bound,
    groups: BTreeMap<String, Group>,
    dirty: BTreeSet<String>,
    output: BTreeMap<String, Value>,
}
struct Group {
    members: usize,
    data: Value,
    accum: Vec<Accumulator>,
}
#[derive(Default)]
struct Accumulator {
    count: usize,
    sum: i128,
    extrema: BTreeMap<i128, usize>,
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Measure {
    #[serde(rename = "as")]
    name: String,
    #[serde(rename = "fn")]
    function: String,
    field: Option<String>,
    #[serde(default)]
    scale: u32,
}
const OVERFLOW: Fault = "NUMERIC_OVERFLOW";

fn number(value: &Value, scale: u32) -> Result<i128, Fault> {
    let text = match value {
        Value::Number(n) if n.is_i64() || n.is_u64() => n.to_string(),
        Value::String(s) if plan::numeric(s, "decimal") || plan::numeric(s, "int") => s.clone(),
        _ => return Err("TYPE_MISMATCH"),
    };
    let (whole, frac) = text.split_once('.').unwrap_or((&text, ""));
    ensure(frac.len() <= scale as usize)?;
    let raw = format!("{whole}{frac}{}", "0".repeat(scale as usize - frac.len()));
    raw.parse().map_err(|_| OVERFLOW)
}
fn format_number(value: i128, scale: u32) -> String {
    if scale == 0 {
        return value.to_string();
    }
    let magnitude = value.unsigned_abs();
    let power = 10_u128.pow(scale);
    format!(
        "{}{}.{:0width$}",
        if value < 0 { "-" } else { "" },
        magnitude / power,
        magnitude % power,
        width = scale as usize
    )
}
fn average(sum: i128, count: usize) -> i128 {
    let divisor = count as i128;
    let quotient = sum / divisor;
    let twice = (sum % divisor).abs() * 2;
    if twice > divisor || (twice == divisor && quotient % 2 != 0) {
        quotient + sum.signum()
    } else {
        quotient
    }
}

impl Accumulator {
    fn adjust(&mut self, m: &Measure, row: &Value, adding: bool) -> Result<(), Fault> {
        let field = m.field.as_ref().and_then(|f| row.get(f));
        if m.field.is_some() && field.is_none_or(Value::is_null) {
            return Ok(());
        }
        if adding {
            self.count += 1;
        } else {
            self.count = self.count.checked_sub(1).ok_or(BAD)?;
        }
        if m.function == "count" {
            return Ok(());
        }
        let value = number(field.ok_or(BAD)?, m.scale)?;
        if matches!(m.function.as_str(), "min" | "max") {
            if adding {
                *self.extrema.entry(value).or_default() += 1
            } else {
                let count = self.extrema.get_mut(&value).ok_or(BAD)?;
                *count -= 1;
                if *count == 0 {
                    self.extrema.remove(&value);
                }
            }
        } else {
            self.sum = if adding {
                self.sum.checked_add(value)
            } else {
                self.sum.checked_sub(value)
            }
            .ok_or(OVERFLOW)?;
        }
        Ok(())
    }
    fn finish(&self, m: &Measure) -> Value {
        if m.function == "count" {
            return json!(self.count.to_string());
        }
        if self.count == 0 {
            return Value::Null;
        }
        let n = match m.function.as_str() {
            "sum" => self.sum,
            "avg" => average(self.sum, self.count),
            "min" => *self.extrema.first_key_value().expect("nonempty group").0,
            "max" => *self.extrema.last_key_value().expect("nonempty group").0,
            _ => unreachable!(),
        };
        json!(format_number(n, m.scale))
    }
}

impl Groups {
    pub(in crate::server::dx) fn new(req: &Value) -> Result<Self, Fault> {
        let by = req["groupBy"].as_array().ok_or(BAD)?;
        ensure(by.len() <= 4)?;
        let fields = by.iter().map(plan::field).collect::<Result<Vec<_>, _>>()?;
        let mut names: HashSet<_> = fields.iter().cloned().collect();
        ensure(names.len() == fields.len())?;
        let mut measures: Vec<Measure> =
            serde_json::from_value(req["measures"].clone()).map_err(|_| BAD)?;
        ensure((1..=16).contains(&measures.len()))?;
        for m in &mut measures {
            ensure(
                !m.name.is_empty()
                    && m.name.len() <= 128
                    && names.insert(m.name.clone())
                    && m.scale <= 18,
            )?;
            ensure(matches!(
                m.function.as_str(),
                "count" | "sum" | "avg" | "min" | "max"
            ))?;
            if let Some(field) = &mut m.field {
                *field = plan::field(&json!(field))?;
            } else {
                ensure(m.function == "count")?
            }
        }
        let mut post = json!({});
        if let Some(filter) = req.get("having") {
            post["filter"] = filter.clone()
        }
        if let Some(params) = req.get("params") {
            post["params"] = params.clone()
        }
        let having = Bound::new(&post)?;
        Ok(Self {
            fields,
            measures,
            having,
            groups: BTreeMap::new(),
            dirty: BTreeSet::new(),
            output: BTreeMap::new(),
        })
    }
    pub(in crate::server::dx) fn adjust(&mut self, row: &Value, adding: bool) -> Result<(), Fault> {
        let mut data = json!({});
        let mut tuple = Vec::new();
        for k in &self.fields {
            if let Some(v) = row.get(k) {
                ensure(!(v.is_object() || v.is_array() || v.is_f64()))?;
                data[k] = v.clone();
                tuple.push(json!([true, v]));
            } else {
                tuple.push(json!([false]))
            }
        }
        let key = serde_json::to_string(&tuple).map_err(|_| BAD)?;
        ensure(key.len() <= 256)?;
        let group = self.groups.entry(key.clone()).or_insert_with(|| Group {
            members: 0,
            data,
            accum: (0..self.measures.len())
                .map(|_| Accumulator::default())
                .collect(),
        });
        for (a, m) in group.accum.iter_mut().zip(&self.measures) {
            a.adjust(m, row, adding)?
        }
        if adding {
            group.members += 1
        } else {
            group.members = group.members.checked_sub(1).ok_or(BAD)?;
            if group.members == 0 {
                self.groups.remove(&key);
            }
        }
        self.dirty.insert(key);
        Ok(())
    }
    pub(in crate::server::dx) fn settle(&mut self, offset: u64) -> Vec<Value> {
        for key in std::mem::take(&mut self.dirty) {
            if let Some(group) = self.groups.get_mut(&key) {
                for (m, a) in self.measures.iter().zip(&group.accum) {
                    group.data[&m.name] = a.finish(m)
                }
                if self.having.matches(&group.data) {
                    if !self
                        .output
                        .get(&key)
                        .is_some_and(|old| old["data"] == group.data)
                    {
                        self.output.insert(
                            key.clone(),
                            json!({"key":key,"version":offset.to_string(),"data":group.data}),
                        );
                    }
                    continue;
                }
            }
            self.output.remove(&key);
        }
        self.output.values().cloned().collect()
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ties_round_to_even_at_fixed_scale() {
        assert_eq!(average(5, 2), 2);
        assert_eq!(average(-7, 2), -4);
        assert_eq!(average(-5, 2), -2);
        assert_eq!(
            format_number(number(&json!("-0.10"), 3).unwrap(), 3),
            "-0.100"
        );
    }
    #[test]
    fn exact_multiset_and_null_keys() {
        let mut groups=Groups::new(&json!({"groupBy":["/desk"],"measures":[{"fn":"count","as":"n"},{"fn":"min","field":"/q","as":"m"},{"fn":"sum","field":"/q","as":"s"}]})).unwrap();
        let row = json!({"desk":null,"q":"9007199254740993"});
        groups.adjust(&row, true).unwrap();
        groups.adjust(&row, true).unwrap();
        groups.adjust(&json!({}), true).unwrap();
        let rows = groups.settle(3);
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().any(|r| r["data"]["s"] == "18014398509481986"));
        groups.adjust(&row, false).unwrap();
        assert!(groups
            .settle(4)
            .iter()
            .any(|r| r["data"]["m"] == "9007199254740993"));
        groups.adjust(&row, false).unwrap();
        assert_eq!(groups.settle(5).len(), 1);
    }

    #[test]
    fn signed_decimal_math_distinguishes_empty_from_zero_and_denies_overflow() {
        let spec = json!({"groupBy":[],"measures":[{"fn":"sum","field":"/amt","as":"s","scale":2},
            {"fn":"count","field":"/amt","as":"n"},{"fn":"count","as":"all"}]});
        let mut groups = Groups::new(&spec).unwrap();
        for input in [json!({"amt":null}), json!({})] {
            groups.adjust(&input, true).unwrap();
        }
        let empty = groups.settle(2);
        assert_eq!(empty[0]["data"], json!({"s":null,"n":"0","all":"2"}));
        for cash in ["9007199254740993.10", "-9007199254740993.11"] {
            groups.adjust(&json!({"amt":cash}), true).unwrap();
        }
        let net = groups.settle(4);
        assert_eq!(net[0]["data"], json!({"s":"-0.01","n":"2","all":"4"}));
        let mut huge = Groups::new(&spec).unwrap();
        let entry = json!({"amt":"1000000000000000000000000000000000000.00"});
        huge.adjust(&entry, true).unwrap();
        assert!(matches!(huge.adjust(&entry, true), Err(OVERFLOW)));
    }
}
