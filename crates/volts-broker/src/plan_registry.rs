//! Broker-scoped shared-plan registry. Shadow mode records joins without
//! serving shared output. Lookups compare full descriptors after a hash hit.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::sync::watch;

use crate::plan_identity::{FragmentReason, PlanIdentity};

const DEFAULT_MAX_ENTRIES: usize = 256;
const DEFAULT_IDLE: Duration = Duration::from_secs(2);
const DEFAULT_BUILD_DEADLINE: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryState {
    Building,
    Ready,
    Retiring,
    Failed,
}

#[derive(Clone, Debug)]
pub enum AttachDecision {
    Private { reason: FragmentReason },
    Join { token: u64 },
    Build { token: u64 },
    Wait { token: u64 },
}

struct Waiter {
    id: u64,
}

struct Entry {
    token: u64,
    identity: PlanIdentity,
    state: EntryState,
    waiters: Vec<Waiter>,
    users: usize,
    pins: usize,
    idle_since: Option<Instant>,
    ready: watch::Sender<EntryState>,
    /// Keep one receiver so the watch stays open after construction.
    _ready_rx: watch::Receiver<EntryState>,
}

struct Inner {
    buckets: HashMap<u64, Vec<Entry>>,
    runtimes: HashMap<u64, Arc<Mutex<crate::shared_cursor::SharedWorker>>>,
}

#[derive(Default)]
struct Metrics {
    attaches: AtomicU64,
    joins: AtomicU64,
    builds: AtomicU64,
    waits: AtomicU64,
    private: AtomicU64,
    collisions: AtomicU64,
    cancels: AtomicU64,
    evictions: AtomicU64,
    failed: AtomicU64,
    fragments: Mutex<HashMap<&'static str, u64>>,
    shadow_comparisons: AtomicU64,
    shadow_mismatches: AtomicU64,
    predicate_calls: AtomicU64,
}

static NEXT_BROKER_ID: AtomicU64 = AtomicU64::new(1);

pub fn next_broker_id() -> u64 {
    NEXT_BROKER_ID.fetch_add(1, Ordering::Relaxed)
}

/// Process-local registry owned by one broker runtime.
pub struct PlanRegistry {
    broker_id: u64,
    next_token: AtomicU64,
    next_waiter: AtomicU64,
    force_private: AtomicBool,
    force_hash: Mutex<Option<u64>>,
    max_entries: usize,
    idle_ms: AtomicU64,
    build_deadline: Duration,
    inner: Mutex<Inner>,
    metrics: Metrics,
}

impl PlanRegistry {
    pub fn new(broker_id: u64) -> Arc<Self> {
        Arc::new(Self {
            broker_id,
            next_token: AtomicU64::new(1),
            next_waiter: AtomicU64::new(1),
            force_private: AtomicBool::new(
                std::env::var("VOLTS_DX_FORCE_PRIVATE_PLANS")
                    .ok()
                    .as_deref()
                    == Some("1"),
            ),
            force_hash: Mutex::new(None),
            max_entries: DEFAULT_MAX_ENTRIES,
            idle_ms: AtomicU64::new(DEFAULT_IDLE.as_millis() as u64),
            build_deadline: DEFAULT_BUILD_DEADLINE,
            inner: Mutex::new(Inner {
                buckets: HashMap::new(),
                runtimes: HashMap::new(),
            }),
            metrics: Metrics::default(),
        })
    }

    pub fn broker_id(&self) -> u64 {
        self.broker_id
    }

    pub fn set_force_private(&self, on: bool) {
        self.force_private.store(on, Ordering::Relaxed);
    }

    pub fn force_private(&self) -> bool {
        self.force_private.load(Ordering::Relaxed)
    }

    pub fn force_hash_for_test(&self, hash: Option<u64>) {
        *self.force_hash.lock().unwrap_or_else(|p| p.into_inner()) = hash;
    }

    pub fn set_idle_for_test(&self, idle: Duration) {
        self.idle_ms
            .store(idle.as_millis() as u64, Ordering::Relaxed);
    }

    pub fn identify(&self, mut identity: PlanIdentity) -> PlanIdentity {
        if let Some(hash) = *self.force_hash.lock().unwrap_or_else(|p| p.into_inner()) {
            identity = identity.with_forced_hash(hash);
        }
        identity
    }

    pub fn next_waiter_id(&self) -> u64 {
        self.next_waiter.fetch_add(1, Ordering::Relaxed)
    }

    /// Lookup or reserve one builder. Release the registry lock before waiting.
    pub fn begin_attach(
        &self,
        identity: PlanIdentity,
        waiter: u64,
        sharing_enabled: bool,
    ) -> AttachDecision {
        self.metrics.attaches.fetch_add(1, Ordering::Relaxed);
        self.evict_idle();
        if !sharing_enabled {
            return self.private(FragmentReason::SharingDisabled);
        }
        if self.force_private() {
            return self.private(FragmentReason::ForcedPrivate);
        }
        if identity.descriptor.access.isolated_principal.is_some() {
            return self.private(FragmentReason::UncertainAccess);
        }
        let identity = self.identify(identity);
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(entry) = find_equivalent_mut(&mut inner, &identity) {
            match entry.state {
                EntryState::Ready => {
                    entry.users += 1;
                    entry.waiters.push(Waiter { id: waiter });
                    entry.idle_since = None;
                    self.metrics.joins.fetch_add(1, Ordering::Relaxed);
                    return AttachDecision::Join { token: entry.token };
                }
                EntryState::Building => {
                    entry.waiters.push(Waiter { id: waiter });
                    self.metrics.waits.fetch_add(1, Ordering::Relaxed);
                    return AttachDecision::Wait { token: entry.token };
                }
                EntryState::Retiring => {
                    entry.state = EntryState::Ready;
                    entry.users += 1;
                    entry.waiters.push(Waiter { id: waiter });
                    entry.idle_since = None;
                    self.metrics.joins.fetch_add(1, Ordering::Relaxed);
                    return AttachDecision::Join { token: entry.token };
                }
                EntryState::Failed => {}
            }
        } else if inner
            .buckets
            .get(&identity.hash)
            .is_some_and(|bucket| !bucket.is_empty())
        {
            self.metrics.collisions.fetch_add(1, Ordering::Relaxed);
        }
        if entry_count(&inner) >= self.max_entries {
            return self.private(FragmentReason::RegistrySaturated);
        }
        let token = self.next_token.fetch_add(1, Ordering::Relaxed);
        let (ready, ready_rx) = watch::channel(EntryState::Building);
        inner.buckets.entry(identity.hash).or_default().push(Entry {
            token,
            identity,
            state: EntryState::Building,
            waiters: vec![Waiter { id: waiter }],
            users: 0,
            pins: 1,
            idle_since: None,
            ready,
            _ready_rx: ready_rx,
        });
        self.metrics.builds.fetch_add(1, Ordering::Relaxed);
        AttachDecision::Build { token }
    }

    pub async fn wait_ready(&self, token: u64) -> Result<(), FragmentReason> {
        let mut rx = {
            let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            find_token(&inner, token)
                .map(|entry| entry.ready.subscribe())
                .ok_or(FragmentReason::DistinctPlan)?
        };
        let deadline = Instant::now() + self.build_deadline;
        loop {
            match *rx.borrow() {
                EntryState::Ready => return Ok(()),
                EntryState::Failed | EntryState::Retiring => {
                    return Err(FragmentReason::DistinctPlan)
                }
                EntryState::Building => {}
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                self.fail(token);
                return Err(FragmentReason::DistinctPlan);
            }
            tokio::select! {
                changed = rx.changed() => {
                    if changed.is_err() {
                        return Err(FragmentReason::DistinctPlan);
                    }
                }
                _ = tokio::time::sleep(remaining) => {
                    self.fail(token);
                    return Err(FragmentReason::DistinctPlan);
                }
            }
        }
    }

    pub fn mark_ready(&self, token: u64) {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(entry) = find_token_mut(&mut inner, token) {
            if entry.state == EntryState::Building {
                entry.state = EntryState::Ready;
                entry.users = entry.waiters.len();
                entry.pins = entry.pins.saturating_sub(1);
                let _ = entry.ready.send(EntryState::Ready);
            }
        }
    }

    pub fn fail(&self, token: u64) {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(entry) = find_token_mut(&mut inner, token) {
            entry.state = EntryState::Failed;
            let _ = entry.ready.send(EntryState::Failed);
            self.metrics.failed.fetch_add(1, Ordering::Relaxed);
        }
        drop(inner);
        self.remove_if_token(token);
    }

    pub fn cancel_waiter(&self, token: u64, waiter: u64) {
        self.metrics.cancels.fetch_add(1, Ordering::Relaxed);
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let Some(entry) = find_token_mut(&mut inner, token) else {
            return;
        };
        entry.waiters.retain(|item| item.id != waiter);
        if entry.state == EntryState::Ready {
            entry.users = entry.users.saturating_sub(1);
        }
        let abandoned_build = entry.waiters.is_empty() && entry.state == EntryState::Building;
        let last_ready =
            entry.waiters.is_empty() && entry.users == 0 && entry.state == EntryState::Ready;
        if abandoned_build {
            entry.state = EntryState::Failed;
            let _ = entry.ready.send(EntryState::Failed);
        } else if last_ready {
            entry.state = EntryState::Retiring;
            entry.idle_since = Some(Instant::now());
            entry.pins = 0;
        }
        let drop_now = abandoned_build;
        drop(inner);
        if drop_now {
            self.remove_if_token(token);
        }
    }

    /// Drop a stale handle only when the instance token still matches.
    pub fn release_token(&self, token: u64) {
        self.remove_if_token(token);
    }

    pub fn evict_idle(&self) {
        let now = Instant::now();
        let idle = Duration::from_millis(self.idle_ms.load(Ordering::Relaxed));
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let mut removed = 0u64;
        inner.buckets.retain(|_, bucket| {
            bucket.retain(|entry| {
                let idle = entry.state == EntryState::Retiring
                    && entry.users == 0
                    && entry.pins == 0
                    && entry.waiters.is_empty()
                    && entry
                        .idle_since
                        .is_some_and(|since| now.duration_since(since) >= idle);
                if idle {
                    removed += 1;
                    false
                } else {
                    true
                }
            });
            !bucket.is_empty()
        });
        if removed > 0 {
            self.metrics.evictions.fetch_add(removed, Ordering::Relaxed);
        }
    }

    pub fn snapshot(&self) -> Value {
        let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let mut building = 0u64;
        let mut ready = 0u64;
        let mut retiring = 0u64;
        let mut failed = 0u64;
        let mut users = 0u64;
        for bucket in inner.buckets.values() {
            for entry in bucket {
                match entry.state {
                    EntryState::Building => building += 1,
                    EntryState::Ready => ready += 1,
                    EntryState::Retiring => retiring += 1,
                    EntryState::Failed => failed += 1,
                }
                users += entry.users as u64;
            }
        }
        let fragments = self
            .metrics
            .fragments
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        json!({
            "brokerId": self.broker_id,
            "entries": entry_count(&inner),
            "building": building,
            "ready": ready,
            "retiring": retiring,
            "failed": failed,
            "users": users,
            "attaches": self.metrics.attaches.load(Ordering::Relaxed),
            "joins": self.metrics.joins.load(Ordering::Relaxed),
            "builds": self.metrics.builds.load(Ordering::Relaxed),
            "waits": self.metrics.waits.load(Ordering::Relaxed),
            "private": self.metrics.private.load(Ordering::Relaxed),
            "collisions": self.metrics.collisions.load(Ordering::Relaxed),
            "cancels": self.metrics.cancels.load(Ordering::Relaxed),
            "evictions": self.metrics.evictions.load(Ordering::Relaxed),
            "forcePrivate": self.force_private(),
            "fragments": fragments,
            "shadowComparisons": self.metrics.shadow_comparisons.load(Ordering::Relaxed),
            "shadowMismatches": self.metrics.shadow_mismatches.load(Ordering::Relaxed),
            "predicateCalls": self.metrics.predicate_calls.load(Ordering::Relaxed),
        })
    }

    pub fn install_runtime(
        &self,
        token: u64,
        worker: crate::shared_cursor::SharedWorker,
    ) -> Arc<Mutex<crate::shared_cursor::SharedWorker>> {
        let runtime = Arc::new(Mutex::new(worker));
        self.inner
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .runtimes
            .insert(token, runtime.clone());
        runtime
    }

    pub fn runtime(&self, token: u64) -> Option<Arc<Mutex<crate::shared_cursor::SharedWorker>>> {
        self.inner
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .runtimes
            .get(&token)
            .cloned()
    }

    pub fn record_shadow_compare(&self, matched: bool, predicate_calls: u64) {
        self.metrics
            .shadow_comparisons
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .predicate_calls
            .fetch_add(predicate_calls, Ordering::Relaxed);
        if !matched {
            self.metrics
                .shadow_mismatches
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn entry_state(&self, token: u64) -> Option<(EntryState, u64)> {
        let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        find_token(&inner, token).map(|entry| (entry.state, entry.token))
    }

    pub fn live_tokens(&self) -> Vec<u64> {
        let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        inner
            .buckets
            .values()
            .flatten()
            .map(|entry| entry.token)
            .collect()
    }

    fn private(&self, reason: FragmentReason) -> AttachDecision {
        self.metrics.private.fetch_add(1, Ordering::Relaxed);
        let mut fragments = self
            .metrics
            .fragments
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        *fragments.entry(reason.as_str()).or_insert(0) += 1;
        AttachDecision::Private { reason }
    }

    fn remove_if_token(&self, token: u64) {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        inner.buckets.retain(|_, bucket| {
            bucket.retain(|entry| entry.token != token);
            !bucket.is_empty()
        });
        inner.runtimes.remove(&token);
    }
}

fn entry_count(inner: &Inner) -> usize {
    inner.buckets.values().map(Vec::len).sum()
}

fn find_equivalent_mut<'a>(inner: &'a mut Inner, identity: &PlanIdentity) -> Option<&'a mut Entry> {
    inner
        .buckets
        .get_mut(&identity.hash)?
        .iter_mut()
        .find(|entry| entry.identity.structurally_eq(identity))
}

fn find_token(inner: &Inner, token: u64) -> Option<&Entry> {
    inner
        .buckets
        .values()
        .flatten()
        .find(|entry| entry.token == token)
}

fn find_token_mut(inner: &mut Inner, token: u64) -> Option<&mut Entry> {
    inner
        .buckets
        .values_mut()
        .flatten()
        .find(|entry| entry.token == token)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan_identity::{AccessIdentity, PlanDescriptor, PlanIdentity, SortIdentity};

    fn identity(plan: &str) -> PlanIdentity {
        PlanIdentity::from_descriptor(PlanDescriptor {
            broker_id: 9,
            topic: "events".into(),
            partition: "0".into(),
            generation: "g1".into(),
            engine_incarnation: "inc".into(),
            schema_hash: None,
            access: AccessIdentity::unrestricted(1),
            predicate: json!(plan),
            select: vec!["qty".into()],
            sort: vec![SortIdentity {
                field: "qty".into(),
                dir: "asc".into(),
                nulls: "last".into(),
                exact: false,
            }],
            limit: 10,
            comparator_version: 1,
        })
    }

    #[tokio::test]
    async fn fifty_waiters_share_one_builder_and_survive_first_cancel() {
        let registry = PlanRegistry::new(9);
        let plan = identity("same");
        let first = registry.next_waiter_id();
        let decision = registry.begin_attach(plan.clone(), first, true);
        let AttachDecision::Build { token } = decision else {
            panic!("expected builder, got {decision:?}");
        };
        let mut waiters = Vec::new();
        for _ in 0..49 {
            let id = registry.next_waiter_id();
            match registry.begin_attach(plan.clone(), id, true) {
                AttachDecision::Wait { token: seen } => {
                    assert_eq!(seen, token);
                    waiters.push(id);
                }
                other => panic!("expected wait, got {other:?}"),
            }
        }
        registry.cancel_waiter(token, first);
        registry.mark_ready(token);
        assert_eq!(
            registry.entry_state(token).map(|(state, _)| state),
            Some(EntryState::Ready)
        );
        for id in &waiters {
            registry.wait_ready(token).await.unwrap();
            let _ = id;
        }
        let snap = registry.snapshot();
        assert_eq!(snap["builds"], 1);
        assert_eq!(snap["ready"], 1);
        for id in waiters {
            registry.cancel_waiter(token, id);
        }
        registry.set_idle_for_test(Duration::ZERO);
        registry.evict_idle();
        assert_eq!(registry.snapshot()["building"], 0);
        assert_eq!(registry.snapshot()["entries"], 0);
    }

    #[tokio::test]
    async fn colliding_hashes_do_not_join_and_stale_release_keeps_replacement() {
        let registry = PlanRegistry::new(9);
        registry.force_hash_for_test(Some(1));
        let a = registry.next_waiter_id();
        let AttachDecision::Build { token: first } =
            registry.begin_attach(identity("alpha"), a, true)
        else {
            panic!("builder");
        };
        registry.mark_ready(first);
        let b = registry.next_waiter_id();
        let AttachDecision::Build { token: second } =
            registry.begin_attach(identity("beta"), b, true)
        else {
            panic!("collision must not join");
        };
        assert_ne!(first, second);
        registry.mark_ready(second);
        registry.cancel_waiter(first, a);
        registry.release_token(first);
        assert_eq!(
            registry.entry_state(second).map(|(state, _)| state),
            Some(EntryState::Ready)
        );
        registry.cancel_waiter(second, b);
    }

    #[test]
    fn last_waiter_cancels_the_builder() {
        let registry = PlanRegistry::new(9);
        let waiter = registry.next_waiter_id();
        let AttachDecision::Build { token } = registry.begin_attach(identity("solo"), waiter, true)
        else {
            panic!("builder");
        };
        registry.cancel_waiter(token, waiter);
        assert!(registry.entry_state(token).is_none());
        assert_eq!(registry.snapshot()["building"], 0);
    }
}
