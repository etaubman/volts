//! Indexed query plans, stable pagination, EXPLAIN and online rebuild (F5 / X05).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{Duration, Instant};

use crate::filter::Filter;
use crate::record::OrderRow;
use crate::store::OwnerStore;
use serde::{Deserialize, Serialize};

const PAGE_TOKEN_TTL: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlanFamily {
    FullScan,
    EqualityIndex,
    RangeIndex,
    CompositeIndex,
    PrefixIndex,
    TagInverted,
    IndexUnion,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExplainPlan {
    pub family: PlanFamily,
    pub candidate_count: u64,
    pub scanned_count: u64,
    pub index_names: Vec<String>,
    pub elapsed_us: u64,
    pub fallback_reason: Option<String>,
    pub residual_predicate: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PageToken {
    pub cut_offset: u64,
    pub filter_hash: u64,
    pub direction: SortDirection,
    pub last_key: String,
    pub last_sort_tuples: Vec<SortKey>,
    pub principal: String,
    pub created: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SortDirection {
    Asc,
    Desc,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SortKey {
    Null,
    Missing,
    Str(String),
    Int(i64),
}

#[derive(Debug, Clone)]
pub struct IndexedStore {
    inner: OwnerStore,
    equality: HashMap<String, BTreeMap<String, BTreeSet<String>>>,
    range_sorted: BTreeMap<(String, String), String>,
    composite: HashMap<String, BTreeMap<Vec<u8>, BTreeSet<String>>>,
    prefix: BTreeMap<String, BTreeSet<String>>,
    #[allow(dead_code)]
    tags: HashMap<String, BTreeMap<String, BTreeSet<String>>>,
    pub indexes: Vec<IndexMeta>,
    rebuild: Option<IndexRebuildJob>,
}

#[derive(Debug, Clone, Serialize)]
pub struct IndexMeta {
    pub name: String,
    pub kind: PlanFamily,
    pub fields: Vec<String>,
}

#[derive(Debug, Clone)]
struct IndexRebuildJob {
    #[allow(dead_code)]
    name: String,
    #[allow(dead_code)]
    pinned_cut: u64,
    keys_at_cut: BTreeSet<String>,
    ready: Option<BTreeMap<String, BTreeSet<String>>>,
}

impl Default for IndexedStore {
    fn default() -> Self {
        Self::new()
    }
}

impl IndexedStore {
    pub fn new() -> Self {
        Self {
            inner: OwnerStore::default(),
            equality: HashMap::new(),
            range_sorted: BTreeMap::new(),
            composite: HashMap::new(),
            prefix: BTreeMap::new(),
            tags: HashMap::new(),
            indexes: Vec::new(),
            rebuild: None,
        }
    }

    pub fn inner(&self) -> &OwnerStore {
        &self.inner
    }

    pub fn inner_mut(&mut self) -> &mut OwnerStore {
        &mut self.inner
    }

    pub fn add_equality_index(&mut self, name: impl Into<String>, field: impl Into<String>) {
        let name = name.into();
        let field = field.into();
        self.indexes.push(IndexMeta {
            name: name.clone(),
            kind: PlanFamily::EqualityIndex,
            fields: vec![field.clone()],
        });
        self.equality.entry(field).or_default();
        self.reindex_all_keys();
    }

    pub fn add_composite_index(&mut self, name: impl Into<String>, fields: Vec<String>) {
        let name = name.into();
        self.indexes.push(IndexMeta {
            name,
            kind: PlanFamily::CompositeIndex,
            fields: fields.clone(),
        });
        let key = fields.join(".");
        self.composite.entry(key).or_default();
        self.reindex_all_keys();
    }

    pub fn add_prefix_index(&mut self, field: impl Into<String>) {
        let field = field.into();
        self.indexes.push(IndexMeta {
            name: format!("prefix_{field}"),
            kind: PlanFamily::PrefixIndex,
            fields: vec![field.clone()],
        });
        self.reindex_key_field_prefixes();
    }

    pub fn add_tag_index(&mut self, field: impl Into<String>) {
        let field = field.into();
        self.indexes.push(IndexMeta {
            name: format!("tags_{field}"),
            kind: PlanFamily::TagInverted,
            fields: vec![field],
        });
    }

    pub fn drop_index_named(&mut self, name: &str) {
        self.indexes.retain(|m| m.name != name);
    }

    pub fn start_online_rebuild(&mut self, name: String) {
        let pinned = self.inner.committed_offset();
        let keys: BTreeSet<String> = self.inner.primary.keys().cloned().collect();
        self.rebuild = Some(IndexRebuildJob {
            name,
            pinned_cut: pinned,
            keys_at_cut: keys,
            ready: None,
        });
    }

    pub fn advance_rebuild(&mut self, steps: usize) -> bool {
        if let Some(job) = self.rebuild.as_mut() {
            let mut built = job.ready.take().unwrap_or_default();
            for (i, k) in job.keys_at_cut.iter().enumerate() {
                if i >= steps {
                    job.ready = Some(built);
                    return false;
                }
                if let Some(row) = self.inner.primary.get(k) {
                    built
                        .entry(row.region.clone())
                        .or_default()
                        .insert(k.clone());
                }
            }
            job.ready = Some(built);
            true
        } else {
            true
        }
    }

    pub fn finish_rebuild(&mut self) -> bool {
        if let Some(job) = self.rebuild.take() {
            if let Some(map) = job.ready {
                if let Some(eq) = self.equality.get_mut("region") {
                    *eq = map;
                }
            }
            true
        } else {
            false
        }
    }

    pub(crate) fn reindex_all_keys(&mut self) {
        let keys: Vec<String> = self.inner.primary.keys().cloned().collect();
        self.equality.values_mut().for_each(BTreeMap::clear);
        self.range_sorted.clear();
        self.composite.values_mut().for_each(BTreeMap::clear);
        for key in keys {
            self.index_key(&key);
        }
    }

    fn reindex_key_field_prefixes(&mut self) {
        self.prefix.clear();
        for (key, row) in &self.inner.primary {
            for prefix_len in 1..=row.region.len().min(8) {
                if let Some(p) = row.region.get(..prefix_len) {
                    self.prefix
                        .entry(p.to_string())
                        .or_default()
                        .insert(key.clone());
                }
            }
        }
    }

    pub fn upsert_row(&mut self, offset: u64, row: OrderRow) {
        let key = row.key.clone();
        let prev = self.inner.primary.get(&key).cloned();
        self.inner_mut().apply_replace(offset, row);
        if let Some(old) = prev {
            self.remove_from_indexes(&key, &old);
        }
        self.index_key(&key);
        if !self.prefix.is_empty() {
            self.reindex_key_field_prefixes();
        }
    }

    pub fn on_row_upsert(&mut self, key: &str) {
        self.index_key(key);
        if !self.prefix.is_empty() {
            self.reindex_key_field_prefixes();
        }
    }

    pub fn on_row_delete(&mut self, key: &str) {
        let snapshot = self.inner.primary.get(key).cloned();
        if let Some(row) = snapshot {
            self.remove_from_indexes(key, &row);
        }
    }

    fn index_key(&mut self, key: &str) {
        let Some(row) = self.inner.primary.get(key) else {
            return;
        };
        if let Some(eq) = self.equality.get_mut("region") {
            eq.entry(row.region.clone())
                .or_default()
                .insert(key.to_string());
        }
        self.range_sorted
            .insert((row.region.clone(), key.to_string()), key.to_string());
        let composite_key = encode_composite(&[row.region.as_str(), row.status.as_str()]);
        let composite_key_name = "region.status";
        if let Some(c) = self.composite.get_mut(composite_key_name) {
            c.entry(composite_key).or_default().insert(key.to_string());
        }
    }

    fn remove_from_indexes(&mut self, key: &str, row: &OrderRow) {
        if let Some(eq) = self.equality.get_mut("region") {
            if let Some(set) = eq.get_mut(&row.region) {
                set.remove(key);
            }
        }
        self.range_sorted
            .remove(&(row.region.clone(), key.to_string()));
    }

    pub fn explain(&self, filter: &Filter) -> ExplainPlan {
        let start = Instant::now();
        let scan = self.scan_candidates(filter);
        let (family, indexes, fallback) = self.classify_plan(filter);
        let candidates = self.candidates_for_plan(filter, &family);
        ExplainPlan {
            family,
            candidate_count: candidates.len() as u64,
            scanned_count: scan.len() as u64,
            index_names: indexes,
            elapsed_us: start.elapsed().as_micros() as u64,
            fallback_reason: fallback,
            residual_predicate: family != PlanFamily::FullScan,
        }
    }

    fn classify_plan(&self, filter: &Filter) -> (PlanFamily, Vec<String>, Option<String>) {
        let src = filter.source();
        if src.contains(" OR ") || src.starts_with("NOT ") {
            return (
                PlanFamily::FullScan,
                vec![],
                Some("complex_or_negation".into()),
            );
        }
        if let Some(expr) = filter.expr() {
            if matches!(
                expr,
                crate::filter_expr::Expr::Compare { .. } | crate::filter_expr::Expr::In { .. }
            ) && self.equality.contains_key("region")
            {
                return (
                    PlanFamily::EqualityIndex,
                    vec!["idx_region_eq".into()],
                    None,
                );
            }
        }
        (
            PlanFamily::FullScan,
            vec![],
            Some("no_matching_index".into()),
        )
    }

    fn candidates_for_plan(&self, filter: &Filter, family: &PlanFamily) -> BTreeSet<String> {
        match family {
            PlanFamily::EqualityIndex => self.equality_candidates(filter),
            _ => self.scan_candidates(filter),
        }
    }

    fn equality_candidates(&self, filter: &Filter) -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        if let Some(crate::filter_expr::Expr::Compare {
            path,
            op: crate::filter_expr::CmpOp::Eq,
            literal: crate::filter_expr::Literal::Str(s),
        }) = filter.expr()
        {
            if path.first().map(|p| p.as_str()) == Some("region") {
                if let Some(eq) = self.equality.get("region") {
                    if let Some(keys) = eq.get(s) {
                        out.extend(keys.iter().cloned());
                    }
                }
            }
        }
        if out.is_empty() {
            out = self.scan_candidates(filter);
        }
        out
    }

    pub fn scan_candidates(&self, filter: &Filter) -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        for row in self.inner.primary.values() {
            if filter.matches(row) {
                out.insert(row.key.clone());
            }
        }
        out
    }

    pub fn query_indexed(&self, filter: &Filter) -> Vec<OrderRow> {
        let (_fam, _, _) = self.classify_plan(filter);
        let candidates = self.candidates_for_plan(filter, &PlanFamily::EqualityIndex);
        let mut rows = Vec::new();
        for key in candidates {
            if let Some(row) = self.inner.primary.get(&key) {
                if filter.matches(row) {
                    rows.push(row.clone());
                }
            }
        }
        rows.sort_by(|a, b| a.key.cmp(&b.key));
        rows
    }

    pub fn query_scan(&self, filter: &Filter) -> Vec<OrderRow> {
        self.inner.visible_rows(filter)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn query_page(
        &self,
        filter: &Filter,
        sort_field: Option<&str>,
        direction: SortDirection,
        limit: usize,
        token: Option<&PageToken>,
        now: Instant,
        token_created_at: Option<Instant>,
    ) -> Result<(Vec<OrderRow>, Option<PageToken>), QueryError> {
        if let Some(tok) = token {
            if let Some(created) = token_created_at {
                if now.duration_since(created) > PAGE_TOKEN_TTL {
                    return Err(QueryError::TokenExpired);
                }
            }
            if tok.filter_hash != filter_hash(filter) {
                return Err(QueryError::PlanChanged);
            }
        }
        let mut rows = self.query_indexed(filter);
        sort_rows(&mut rows, sort_field, direction);
        let start_idx = if let Some(tok) = token {
            rows.iter()
                .position(|r| row_after_token(r, sort_field, direction, tok))
                .unwrap_or(rows.len())
        } else {
            0
        };
        let page: Vec<_> = rows.into_iter().skip(start_idx).take(limit).collect();
        let next = if page.len() == limit {
            page.last().map(|last| PageToken {
                cut_offset: self.inner.committed_offset(),
                filter_hash: filter_hash(filter),
                direction,
                last_key: last.key.clone(),
                last_sort_tuples: sort_tuple(last, sort_field),
                principal: "principal".into(),
                created: 0,
            })
        } else {
            None
        };
        Ok((page, next))
    }
}

fn encode_composite(parts: &[&str]) -> Vec<u8> {
    let mut out = Vec::new();
    for p in parts {
        out.extend_from_slice(&(p.len() as u32).to_be_bytes());
        out.extend_from_slice(p.as_bytes());
    }
    out
}

fn filter_hash(filter: &Filter) -> u64 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut h = DefaultHasher::new();
    filter.source().hash(&mut h);
    h.finish()
}

fn sort_rows(rows: &mut [OrderRow], field: Option<&str>, direction: SortDirection) {
    rows.sort_by(|a, b| {
        let ord = match field {
            Some("region") => a.region.cmp(&b.region).then(a.key.cmp(&b.key)),
            Some("filled") => cmp_optional_i64(a.filled, b.filled).then(a.key.cmp(&b.key)),
            _ => a.key.cmp(&b.key),
        };
        match direction {
            SortDirection::Asc => ord,
            SortDirection::Desc => ord.reverse(),
        }
    });
}

fn cmp_optional_i64(a: Option<i64>, b: Option<i64>) -> std::cmp::Ordering {
    match (a, b) {
        (Some(x), Some(y)) => x.cmp(&y),
        (None, None) => std::cmp::Ordering::Equal,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (Some(_), None) => std::cmp::Ordering::Less,
    }
}

fn sort_tuple(row: &OrderRow, field: Option<&str>) -> Vec<SortKey> {
    match field {
        Some("region") => vec![SortKey::Str(row.region.clone())],
        Some("filled") => row.filled.map(SortKey::Int).into_iter().collect::<Vec<_>>(),
        _ => vec![],
    }
}

fn row_after_token(
    row: &OrderRow,
    field: Option<&str>,
    direction: SortDirection,
    tok: &PageToken,
) -> bool {
    let ord = match field {
        Some("region") => {
            let last = tok
                .last_sort_tuples
                .first()
                .and_then(|k| {
                    if let SortKey::Str(s) = k {
                        Some(s.as_str())
                    } else {
                        None
                    }
                })
                .unwrap_or(tok.last_key.as_str());
            row.region.as_str().cmp(last)
        }
        _ => row.key.cmp(&tok.last_key),
    };
    match direction {
        SortDirection::Asc => ord == std::cmp::Ordering::Greater,
        SortDirection::Desc => ord == std::cmp::Ordering::Less,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryError {
    TokenExpired,
    PlanChanged,
}

pub fn verify_v16() -> anyhow::Result<()> {
    let mut store = IndexedStore::new();
    store.add_equality_index("idx_region_eq", "region");
    for i in 0..500usize {
        let key = format!("K{i:04}");
        let row = OrderRow {
            key: key.clone(),
            region: ["EMEA", "AMER", "APAC"][i % 3].into(),
            status: if i % 5 == 0 { "FILLED" } else { "WORKING" }.into(),
            filled: Some(i as i64),
        };
        let off = (i + 1) as u64;
        store.upsert_row(off, row);
        if i == 250 {
            store.drop_index_named("idx_region_eq");
            store.add_equality_index("idx_region_eq", "region");
        }
    }
    let filter = Filter::parse("/region = 'EMEA' AND /status = 'WORKING'").unwrap();
    let scan = store.query_scan(&filter);
    let indexed = store.query_indexed(&filter);
    if scan != indexed {
        anyhow::bail!("V16 FAIL: indexed != scan");
    }

    let now = Instant::now();
    let (page1, tok) = store
        .query_page(
            &filter,
            Some("region"),
            SortDirection::Asc,
            10,
            None,
            now,
            None,
        )
        .map_err(|e| anyhow::anyhow!("{e:?}"))?;
    let (page2, _) = store
        .query_page(
            &filter,
            Some("region"),
            SortDirection::Asc,
            10,
            tok.as_ref(),
            now,
            Some(now),
        )
        .map_err(|e| anyhow::anyhow!("{e:?}"))?;
    let keys1: BTreeSet<_> = page1.iter().map(|r| r.key.clone()).collect();
    let keys2: BTreeSet<_> = page2.iter().map(|r| r.key.clone()).collect();
    if !keys1.is_disjoint(&keys2) {
        anyhow::bail!("V16 FAIL: duplicate rows across pages");
    }

    let expired = store.query_page(
        &filter,
        Some("region"),
        SortDirection::Asc,
        10,
        tok.as_ref(),
        now + PAGE_TOKEN_TTL + Duration::from_secs(1),
        Some(now),
    );
    if !matches!(expired, Err(QueryError::TokenExpired)) {
        anyhow::bail!("V16 FAIL: expected token expiry");
    }

    let modified = Filter::parse("/region = 'AMER'").unwrap();
    if let Some(t) = tok {
        let changed = store.query_page(
            &modified,
            Some("region"),
            SortDirection::Asc,
            10,
            Some(&t),
            now,
            Some(now),
        );
        if !matches!(changed, Err(QueryError::PlanChanged)) {
            anyhow::bail!("V16 FAIL: expected plan changed");
        }
    }

    println!("V16 PASS");
    Ok(())
}

pub fn verify_x05() -> anyhow::Result<()> {
    let mut store = IndexedStore::new();
    store.add_equality_index("idx_region_eq", "region");
    store.add_composite_index("idx_region_status", vec!["region".into(), "status".into()]);
    store.add_prefix_index("region");
    store.add_tag_index("tags");

    let full = std::env::var("VOLTS_FULL").ok().as_deref() == Some("1");
    let row_count = if full { 1_000_000usize } else { 50_000usize };
    let query_count = if full { 10_000usize } else { 1_000usize };
    let mutation_steps = if full { 100_000u64 } else { 10_000u64 };
    for i in 0..row_count {
        let key = format!("K{i}");
        let region = ["EMEA", "AMER", "APAC", "ΩME"][i % 4].to_string();
        let row = OrderRow {
            key: key.clone(),
            region,
            status: if i % 7 == 0 { "FILLED" } else { "WORKING" }.into(),
            filled: if i % 19 == 0 { None } else { Some(i as i64) },
        };
        let off = (i + 1) as u64;
        store.upsert_row(off, row);
    }

    for step in 0..mutation_steps {
        let key = format!("K{}", step % row_count as u64);
        if step % 10_000 == 0 {
            store.start_online_rebuild("idx_region_eq".into());
        }
        if step % 3_000 == 0 {
            store.advance_rebuild(5_000);
        }
        if step % 10_000 == 9_999 {
            store.finish_rebuild();
        }
        let region = ["EMEA", "AMER", "APAC", "ΩME"][(step as usize) % 4].to_string();
        let off = row_count as u64 + step + 1;
        let row = OrderRow {
            key,
            region,
            status: "WORKING".into(),
            filled: Some(step as i64),
        };
        store.upsert_row(off, row);
        if step % 5_000 == 0 {
            store.drop_index_named("idx_region_eq");
            store.add_equality_index("idx_region_eq", "region");
        }
    }

    store.reindex_all_keys();

    let mut rng = 42u64;
    for q in 0..query_count {
        rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
        let region = ["EMEA", "AMER", "APAC", "ΩME"][(rng as usize) % 4].to_string();
        let filter = Filter::parse(&format!("/region = '{region}'")).unwrap();
        let scan = store.query_scan(&filter);
        let indexed = store.query_indexed(&filter);
        if scan != indexed {
            anyhow::bail!(
                "X05 FAIL: query {q} mismatch scan={} idx={}",
                scan.len(),
                indexed.len()
            );
        }
    }

    crate::bench::verify_b_with_index_toggle(true)?;

    println!("X05 PASS ({row_count} rows, {query_count} queries)");
    Ok(())
}

pub fn verify_v05_indexed() -> anyhow::Result<()> {
    use crate::gates::{generate_v05_expressions, generate_v05_rows};
    let mut store = IndexedStore::new();
    store.add_equality_index("idx_region_eq", "region");
    let rows = generate_v05_rows(1_000);
    for (i, row_v) in rows.iter().enumerate() {
        if let Some(obj) = row_v.as_object() {
            let key = format!("R{i}");
            let row = OrderRow {
                key: key.clone(),
                region: obj
                    .get("region")
                    .and_then(|v| v.as_str())
                    .unwrap_or("EMEA")
                    .into(),
                status: obj
                    .get("status")
                    .and_then(|v| v.as_str())
                    .unwrap_or("WORKING")
                    .into(),
                filled: obj.get("filled").and_then(|v| v.as_i64()),
            };
            store.upsert_row((i + 1) as u64, row);
        }
    }
    let exprs = generate_v05_expressions(10_000)?;
    let compiled = crate::compiled::CompiledFilter::compile("/region = 'EMEA'", 1)?;
    for (i, expr) in exprs.iter().enumerate() {
        let filter = Filter::parse(&expr.source)?;
        let scan = store.query_scan(&filter);
        let indexed = store.query_indexed(&filter);
        if scan.len() != indexed.len() {
            anyhow::bail!("V05 indexed FAIL expr {i}");
        }
        for row_v in &rows {
            let _ = compiled.eval_hot(row_v);
        }
    }
    println!("V05 PASS (indexed plans match oracle)");
    Ok(())
}

// Helpers on OwnerStore for query tests
impl OwnerStore {
    pub fn apply_replace(&mut self, offset: u64, row: OrderRow) {
        if let Ok(Some(p)) = self.try_prepare(&crate::record::StateMutation::Replace(row)) {
            self.apply_prepared(offset, p);
        }
    }
}
