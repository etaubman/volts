//! Bounded reuse of parse + compile results for identical filter sources (E29).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use crate::compiled::CompiledPlan;
use crate::filter_expr::{parse_expr, Expr};

const CACHE_CAP: usize = 4_096;

#[derive(Clone)]
pub(crate) struct CachedArtifacts {
    pub ast: Expr,
    pub plan: Option<Arc<CompiledPlan>>,
}

struct Cache {
    map: HashMap<String, Arc<CachedArtifacts>>,
    lru: Vec<String>,
}

impl Cache {
    fn get(&mut self, key: &str) -> Option<Arc<CachedArtifacts>> {
        let hit = self.map.get(key)?.clone();
        if let Some(pos) = self.lru.iter().position(|k| k == key) {
            self.lru.remove(pos);
        }
        self.lru.push(key.to_string());
        Some(hit)
    }

    fn insert(&mut self, key: String, value: Arc<CachedArtifacts>) {
        if self.map.contains_key(&key) {
            let _ = self.get(&key);
            self.map.insert(key.clone(), value);
            return;
        }
        while self.map.len() >= CACHE_CAP {
            let Some(old) = self.lru.first().cloned() else {
                break;
            };
            self.lru.remove(0);
            self.map.remove(&old);
        }
        self.lru.push(key.clone());
        self.map.insert(key, value);
    }
}

fn cache() -> &'static Mutex<Cache> {
    static CELL: OnceLock<Mutex<Cache>> = OnceLock::new();
    CELL.get_or_init(|| {
        Mutex::new(Cache {
            map: HashMap::new(),
            lru: Vec::new(),
        })
    })
}

/// Parse and optionally compile `trimmed` filter source, reusing prior work when possible.
pub(crate) fn cached_artifacts(
    trimmed: &str,
) -> Result<Arc<CachedArtifacts>, crate::filter::FilterError> {
    if let Some(hit) = cache().lock().unwrap().get(trimmed) {
        return Ok(hit);
    }
    let ast = parse_expr(trimmed)?;
    let plan = CompiledPlan::compile(&ast, 0).ok().map(Arc::new);
    let value = Arc::new(CachedArtifacts { ast, plan });
    cache()
        .lock()
        .unwrap()
        .insert(trimmed.to_string(), value.clone());
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filter::Filter;

    #[test]
    fn cache_reuses_parse_and_compile() {
        let src = "/desk = 'A' AND /sym IN ('X', 'Y', 'Z')";
        let a = Filter::parse(src).unwrap();
        let b = Filter::parse(src).unwrap();
        assert!(a.is_compiled() && b.is_compiled());
        assert_eq!(a.expr().unwrap(), b.expr().unwrap(), "same AST from cache");
        let c1 = cached_artifacts(src).unwrap();
        let c2 = cached_artifacts(src).unwrap();
        assert!(Arc::ptr_eq(&c1, &c2));
    }
}
