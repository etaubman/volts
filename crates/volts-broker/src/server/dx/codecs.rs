//! Native query adapter. Existing DX negotiation, cancellation, grants,
//! cursor lifetime and response limits surround this executor.
use super::*;
use crate::native::{Plan, Topic};
use std::collections::BTreeSet;
use volts_storage::native::NativeRecord;

impl Session {
    pub(super) fn dx_native_start(
        &mut self,
        rid: &str,
        req: Value,
        binding: Topic,
        deadline: Instant,
    ) -> Result<(), Fault> {
        if !self.state.topics.native.mixed {
            return Err("UNSUPPORTED");
        }
        if self.dx.jobs.len() + self.dx.pages.len() >= 4 {
            return Err("BUSY");
        }
        let op = req["op"].as_str().ok_or(BAD)?;
        if op == "QUERY_AS_OF" || req.get("params").is_some() {
            return Err("UNSUPPORTED");
        }
        let revision = self.state.auth.revision();
        let mut bound = Bound::new(&req)?;
        if let Some(fields) = self.visible_fields(binding.layout.topic()) {
            if op == "EXPLAIN_QUERY" && fields.visible.is_some() {
                return Err("NOT_ENTITLED");
            }
            bound.restrict(&fields)?;
        }
        bound.check_fields(binding.layout.schema())?;
        let filter = req["plan"].get("filter").or(req.get("filter"));
        let (plan, selection) = self.native_plan(&binding, filter, req["plan"].get("select"))?;
        let sort = bound
            .plan
            .sort
            .iter()
            .map(|s| {
                let i = binding.layout.field(&s.field).ok_or(BAD)?;
                Ok((i, s.dir == "desc"))
            })
            .collect::<Result<Vec<_>, Fault>>()?;
        let explain = if op == "EXPLAIN_QUERY" {
            let tenant = self
                .state
                .auth
                .tenant_for(self.cred.as_ref())
                .map_err(|_| "NOT_ENTITLED")?;
            Some(json!([
                tenant,
                self.cred.as_ref().map(|cred| &cred.principal),
                bound.canonical()
            ]))
        } else {
            None
        };
        let query = Query {
            explain,
            binding,
            plan,
            selection,
            sort,
            revision,
            limit: bound.plan.limit.unwrap_or(1000),
        };
        let id = rid.to_owned();
        let topic = string(&req["topic"], 128)?.to_owned();
        let task = self.dx.jobs.spawn(async move {
            let result = timeout_at(deadline, query.execute(&req))
                .await
                .unwrap_or(Err("DEADLINE_EXCEEDED"));
            Completed {
                rid: id,
                topic,
                revision,
                result,
            }
        });
        self.dx.active.insert(rid.to_owned(), task);
        Ok(())
    }
}

struct Query {
    explain: Option<Value>,
    binding: Topic,
    plan: Plan,
    selection: Option<BTreeSet<String>>,
    sort: Vec<(usize, bool)>,
    revision: u64,
    limit: usize,
}

impl Query {
    fn render(&self, row: &NativeRecord) -> Result<Value, Fault> {
        let layout = &self.binding.layout;
        let view = layout
            .decode(layout.canonical(), row.body.as_deref().ok_or(BAD)?)
            .map_err(|_| "CORRUPT_LOG")?;
        let data = match &self.selection {
            Some(fields) => view.to_json_selected(fields),
            None => view.to_json(),
        };
        self.binding.stats.json_output.fetch_add(1, Relaxed);
        Ok(json!({"key":row.key,"version":row.version.to_string(),"data":data}))
    }

    async fn execute(self, req: &Value) -> Result<Output, Fault> {
        let topic = string(&req["topic"], 128)?;
        let rid = &req["rid"];
        let op = req["op"].as_str().ok_or(BAD)?;
        let l = &self.binding.layout;
        let generation = format!("g{}", l.generation());
        let size = integer(req, "pageSize", 128, 256)? as usize;
        let guard = loop {
            let g = self.binding.engine.read().await;
            if let Some(p) = req.get("minPosition") {
                if p["generation"] != generation {
                    return Err("GENERATION_MISMATCH");
                }
                if g.committed_offset()
                    < string(&p["offset"], 20)?.parse::<u64>().map_err(|_| BAD)?
                {
                    drop(g);
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    continue;
                }
            }
            break g;
        };
        let o = guard.native.as_ref().ok_or("UNSUPPORTED")?;
        self.binding.stats.queries.fetch_add(1, Relaxed);
        let cut = json!({"topic":topic,"generation":generation,"partition":"0","offset":o.head.to_string()});
        if op == "DESCRIBE_TOPIC" {
            return Ok(Output::Reply(description(
                rid,
                topic,
                &cut,
                &l.schema().describe(),
                self.binding.durable,
            )));
        }
        if let Some(explain) = &self.explain {
            use sha2::{Digest, Sha256};
            let name = o.index_name(&self.plan);
            let strategy = if name.is_some() { "index" } else { "scan" };
            let progress = name.map(|n|json!({"name":n,"kind":"equality","state":"READY","watermark":o.head.to_string()}));
            let fingerprint = json!([
                1,
                l.topic(),
                l.fingerprint(),
                self.revision,
                explain,
                strategy,
                name
            ]);
            let hash = hex::encode(Sha256::digest(fingerprint.to_string()));
            return Ok(Output::Reply(json!({
                "op":"QUERY_EXPLAIN","rid":rid,"planHash":hash,"strategy":strategy,"index":progress,
                "candidateRows":null,"budget":{"rows":MAX_ROWS,"bytes":MAX_BYTES},
                "reason": if name.is_some() {"native equality index"} else {"bounded native scan"},
                "warnings":[],"sourceWatermark":cut,"fields":self.plan.fields()
            })));
        }
        if matches!(op, "GET" | "GET_MANY") {
            let keys = if op == "GET" {
                std::slice::from_ref(&req["key"])
            } else {
                req["keys"].as_array().ok_or(BAD)?.as_slice()
            };
            let mut items = Vec::with_capacity(keys.len());
            let mut bytes = 0;
            for key in keys {
                let key = string(key, 256)?;
                let row = o.rows.get(key).filter(|r| {
                    self.plan
                        .matches(&l.decode(l.canonical(), r.body.as_deref().unwrap()).unwrap())
                });
                let item = match row {
                    Some(r) => json!({"key":key,"found":true,"row":self.render(r)?}),
                    None => json!({"key":key,"found":false}),
                };
                bytes += item.to_string().len();
                if bytes > DEFAULT_LIMITS.max_frame_bytes {
                    return Err("TOO_LARGE");
                }
                items.push(item);
            }
            let mut result = json!({"rid":rid,"topic":topic,"generation":generation,"cut":cut});
            if op == "GET" {
                result["op"] = json!("GET_RESULT");
                result
                    .as_object_mut()
                    .unwrap()
                    .append(items[0].as_object_mut().unwrap());
            } else {
                result["op"] = json!("GET_MANY_RESULT");
                result["items"] = Value::Array(items);
            }
            return Ok(Output::Reply(result));
        }
        if !matches!(op, "QUERY" | "COUNT") {
            return Err("UNSUPPORTED");
        }
        let images = o.candidates(&self.plan)?;
        drop(guard);
        let mut count = 0;
        let mut rows = Vec::new();
        let mut budget = MAX_BYTES;
        for (i, r) in images.iter().enumerate() {
            if i % 128 == 0 {
                tokio::task::yield_now().await;
            }
            let view = l
                .decode(l.canonical(), r.body.as_deref().unwrap())
                .map_err(|_| "CORRUPT_LOG")?;
            if !self.plan.matches(&view) {
                continue;
            }
            count += 1;
            if op == "COUNT" {
                continue;
            }
            budget = budget
                .checked_sub(
                    r.encoded_len()
                        + 128
                        + self.sort.len() * std::mem::size_of::<volts_codec::Scalar<'_>>(),
                )
                .ok_or(BUDGET)?;
            let keys = self
                .sort
                .iter()
                .map(|(i, _)| view.at(*i).ok_or(BAD))
                .collect::<Result<Vec<_>, Fault>>()?;
            rows.push((r, keys));
        }
        if op == "COUNT" {
            return Ok(Output::Reply(count_result(rid, topic, cut, count)));
        }
        if !self.sort.is_empty() {
            rows.sort_unstable_by(|(a, left), (b, right)| {
                for ((x, y), (_, desc)) in left.iter().zip(right).zip(&self.sort) {
                    let cmp = x.cmp(y);
                    if !cmp.is_eq() {
                        return if *desc { cmp.reverse() } else { cmp };
                    }
                }
                a.key.cmp(&b.key)
            });
            tokio::task::yield_now().await;
        }
        let mut output = VecDeque::new();
        let mut retained = 0;
        for (r, _) in rows.into_iter().take(self.limit) {
            let item = self.render(r)?;
            retained += item.to_string().len() + 1;
            if retained > 8 << 20 {
                return Err(BUDGET);
            }
            output.push_back(item);
            if output.len() % 128 == 0 {
                tokio::task::yield_now().await;
            }
        }
        Ok(Output::Rows(Page {
            retained,
            metrics: None,
            id: string(rid, 128)?.into(),
            cut,
            historical: false,
            rows: output,
            size,
            revision: self.revision,
            expires: Instant::now() + Duration::from_secs(60),
        }))
    }
}
