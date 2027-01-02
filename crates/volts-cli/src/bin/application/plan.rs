use super::{json, Result, Value, INPUT};

#[derive(clap::Args)]
#[group(id = "projection")]
pub(crate) struct Query {
    topic: String,
    /// One comparison such as 'qty >= :min'. Arguments are bound separately. With watch --stream use the raw topic filter.
    #[arg(long = "where")]
    predicate: Option<String>,
    /// name=integer, name=true, name="text", or name=decimal:12.50
    #[arg(long = "param")]
    params: Vec<String>,
    #[arg(long, value_delimiter = ',')]
    select: Vec<String>,
    /// field:asc or field:desc
    #[arg(long, value_delimiter = ',')]
    sort: Vec<String>,
}

fn field(name: &str) -> Result<String> {
    let name = name.strip_prefix('/').unwrap_or(name);
    if name.is_empty()
        || name.len() > 128
        || !name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
    {
        return Err(INPUT);
    }
    Ok(format!("/{name}"))
}

fn scalar(raw: &str) -> Result<Value> {
    if let Ok(n) = raw.parse::<i128>() {
        return Ok(json!({"type":"int","value":n.to_string()}));
    }
    if let Some(n) = raw.strip_prefix("decimal:") {
        let (whole, fraction) = n.trim_start_matches('-').split_once('.').ok_or(INPUT)?;
        if n.starts_with("--")
            || whole.is_empty()
            || fraction.is_empty()
            || !whole
                .bytes()
                .chain(fraction.bytes())
                .all(|c| c.is_ascii_digit())
        {
            return Err(INPUT);
        }
        return Ok(json!({"type":"decimal","value":n}));
    }
    match serde_json::from_str(raw).map_err(|_| INPUT)? {
        Value::String(s) => Ok(json!({"type":"string","value":s})),
        Value::Bool(b) => Ok(json!({"type":"bool","value":b})),
        _ => Err(INPUT),
    }
}

impl Query {
    pub(super) fn stream_source(&self) -> Result<(&str, &str)> {
        if self.topic.is_empty()
            || !self.params.is_empty()
            || !self.select.is_empty()
            || !self.sort.is_empty()
        {
            return Err(INPUT);
        }
        Ok((&self.topic, self.predicate.as_deref().unwrap_or("")))
    }

    pub(super) fn request(&self, op: &str) -> Result<Value> {
        let select = self
            .select
            .iter()
            .map(|s| field(s))
            .collect::<Result<Vec<_>>>()?;
        let mut sort = Vec::new();
        for spec in &self.sort {
            let (key, dir) = spec.split_once(':').unwrap_or((spec, "asc"));
            if !matches!(dir, "asc" | "desc") {
                return Err(INPUT);
            }
            sort.push(json!({"field":field(key)?,"dir":dir}));
        }
        let mut request = json!({"op":op,"topic":self.topic,"plan":{"select":select,"sort":sort}});
        if let Some(predicate) = &self.predicate {
            let words = predicate.split_whitespace().collect::<Vec<_>>();
            let [key, operator, argument] = words.as_slice() else {
                return Err(INPUT);
            };
            let comparison = match *operator {
                "=" | "==" => "eq",
                "!=" => "ne",
                ">" => "gt",
                ">=" => "gte",
                "<" => "lt",
                "<=" => "lte",
                _ => return Err(INPUT),
            };
            let name = argument.strip_prefix(':').ok_or(INPUT)?;
            let [param] = self.params.as_slice() else {
                return Err(INPUT);
            };
            let (bound, raw) = param.split_once('=').ok_or(INPUT)?;
            if name.is_empty() || name != bound {
                return Err(INPUT);
            }
            request["plan"]["filter"] =
                json!({"v":1,"op":comparison,"field":field(key)?,"param":name});
            request["params"] = json!({(name):scalar(raw)?});
        } else if !self.params.is_empty() {
            return Err(INPUT);
        }
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn binds_without_sql_or_float_conversion() {
        let mut q = Query {
            topic: "orders".into(),
            predicate: Some("qty >= :min".into()),
            params: vec!["min=9007199254740993".into()],
            select: vec![],
            sort: vec!["qty:desc".into()],
        };
        let v = q.request("QUERY").unwrap();
        assert_eq!(v["params"]["min"]["value"], "9007199254740993");
        assert_eq!(v["plan"]["filter"]["op"], "gte");
        assert_eq!(v["plan"]["sort"][0]["field"], "/qty");
        q.params = vec!["other=0".into()];
        assert!(q.request("QUERY").is_err());
        q.predicate = Some("qty >= :other OR true".into());
        assert!(q.request("QUERY").is_err());
    }
}
