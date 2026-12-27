//! Bounded thread-local reuse for wire-body scratch buffers (issue #158 / T07).
//!
//! Immutable fan-out bodies remain [`std::sync::Arc<str>`]; this pool recycles the UTF-8
//! `Vec<u8>` scratch used to assemble each body so burst traffic does not allocate a fresh
//! buffer per message. Strict count and byte caps bound retained memory when readers are slow.

use std::cell::RefCell;
#[cfg(test)]
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

#[cfg(test)]
static TEST_POOL_MODE: AtomicU8 = AtomicU8::new(0);

fn env_pool_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        match std::env::var("VOLTS_WIRE_BUFFER_POOL")
            .ok()
            .as_deref()
            .map(str::trim)
        {
            None | Some("") | Some("1") | Some("true") | Some("TRUE") | Some("yes")
            | Some("on") => true,
            Some("0") | Some("false") | Some("FALSE") | Some("no") | Some("off") => false,
            Some(other) => !other.eq_ignore_ascii_case("false") && other != "0",
        }
    })
}

/// Default-on; set `VOLTS_WIRE_BUFFER_POOL=0` to disable pooling for A/B checks.
pub(crate) fn wire_buffer_pool_enabled() -> bool {
    #[cfg(test)]
    {
        match TEST_POOL_MODE.load(Ordering::SeqCst) {
            1 => return true,
            2 => return false,
            _ => {}
        }
    }
    env_pool_enabled()
}

#[cfg(test)]
pub(crate) fn set_pool_enabled_for_test(enabled: Option<bool>) {
    TEST_POOL_MODE.store(
        match enabled {
            None => 0,
            Some(true) => 1,
            Some(false) => 2,
        },
        Ordering::SeqCst,
    );
}

const DEFAULT_MAX_BUFFERS: usize = 128;
const DEFAULT_MAX_BUFFER_BYTES: usize = 64 * 1024;
const DEFAULT_MAX_POOL_BYTES: usize = 2 * 1024 * 1024;

pub(crate) fn max_buffers() -> usize {
    static V: OnceLock<usize> = OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("VOLTS_WIRE_BUFFER_POOL_MAX_BUFFERS")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|n: &usize| *n > 0)
            .unwrap_or(DEFAULT_MAX_BUFFERS)
    })
}

fn max_buffer_bytes() -> usize {
    static V: OnceLock<usize> = OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("VOLTS_WIRE_BUFFER_POOL_MAX_BUFFER_BYTES")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|n: &usize| *n > 0)
            .unwrap_or(DEFAULT_MAX_BUFFER_BYTES)
    })
}

pub(crate) fn max_pool_bytes() -> usize {
    static V: OnceLock<usize> = OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("VOLTS_WIRE_BUFFER_POOL_MAX_BYTES")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|n: &usize| *n > 0)
            .unwrap_or(DEFAULT_MAX_POOL_BYTES)
    })
}

#[derive(Default)]
struct ShardPool {
    free: Vec<Vec<u8>>,
    retained_bytes: usize,
}

impl ShardPool {
    fn acquire(&mut self, capacity_hint: usize) -> Vec<u8> {
        let cap = capacity_hint.min(max_buffer_bytes());
        while let Some(mut buf) = self.free.pop() {
            self.retained_bytes = self.retained_bytes.saturating_sub(buf.capacity());
            buf.clear();
            if buf.capacity() >= cap || buf.capacity() >= cap / 2 {
                if buf.capacity() < cap {
                    buf.reserve(cap);
                }
                return buf;
            }
        }
        Vec::with_capacity(cap)
    }

    fn release(&mut self, mut buf: Vec<u8>) {
        buf.clear();
        if !wire_buffer_pool_enabled() {
            return;
        }
        let cap = buf.capacity();
        if cap > max_buffer_bytes() {
            return;
        }
        if self.free.len() >= max_buffers() {
            return;
        }
        if self.retained_bytes.saturating_add(cap) > max_pool_bytes() {
            return;
        }
        self.retained_bytes += cap;
        self.free.push(buf);
    }
}

thread_local! {
    static POOL: RefCell<ShardPool> = RefCell::new(ShardPool::default());
}

#[cfg(test)]
static ACQUIRE_GENERATION: AtomicUsize = AtomicUsize::new(0);

/// Borrow a cleared scratch buffer sized for `capacity_hint` (capped).
pub(crate) fn acquire(capacity_hint: usize) -> Vec<u8> {
    if !wire_buffer_pool_enabled() {
        return Vec::with_capacity(capacity_hint.min(max_buffer_bytes()));
    }
    let buf = POOL.with(|pool| pool.borrow_mut().acquire(capacity_hint));
    #[cfg(test)]
    {
        ACQUIRE_GENERATION.fetch_add(1, Ordering::SeqCst);
    }
    buf
}

pub(crate) fn release(buf: Vec<u8>) {
    POOL.with(|pool| pool.borrow_mut().release(buf));
}

/// Build an immutable wire body from UTF-8 bytes in `buf`, returning scratch to the pool.
pub(crate) fn freeze_utf8(buf: Vec<u8>, invalid_tail: &'static str) -> Arc<str> {
    match std::str::from_utf8(&buf) {
        Ok(s) => {
            let out: Arc<str> = Arc::from(s);
            release(buf);
            out
        }
        Err(_) => {
            release(buf);
            Arc::from(invalid_tail)
        }
    }
}

#[cfg(test)]
pub(crate) fn stats_for_test() -> (usize, usize) {
    POOL.with(|pool| {
        let p = pool.borrow();
        (p.free.len(), p.retained_bytes)
    })
}

#[cfg(test)]
pub(crate) fn reset_for_test() {
    set_pool_enabled_for_test(None);
    POOL.with(|pool| {
        *pool.borrow_mut() = ShardPool::default();
    });
    ACQUIRE_GENERATION.store(0, Ordering::SeqCst);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::thread;

    fn with_pool_enabled<T, F: FnOnce() -> T>(f: F) -> T {
        set_pool_enabled_for_test(Some(true));
        reset_for_test();
        let out = f();
        reset_for_test();
        out
    }

    fn with_pool_disabled<T, F: FnOnce() -> T>(f: F) -> T {
        set_pool_enabled_for_test(Some(false));
        reset_for_test();
        let out = f();
        reset_for_test();
        out
    }

    #[test]
    fn acquire_grows_pooled_buffer_to_capacity_hint() {
        with_pool_enabled(|| {
            let mut v = acquire(32);
            assert!(v.capacity() >= 32);
            v.extend_from_slice(b"x".repeat(32).as_slice());
            release(v);
            let again = acquire(128);
            assert!(
                again.capacity() >= 128,
                "reserve(cap) after clear must reach the hint, got {}",
                again.capacity()
            );
        });
    }

    #[test]
    fn released_scratch_is_cleared_before_reuse() {
        with_pool_enabled(|| {
            let mut first = acquire(64);
            first.extend_from_slice(b"secret-payload");
            release(first);
            let second = acquire(64);
            assert!(second.is_empty());
            assert!(second.capacity() >= 64);
        });
    }

    #[test]
    fn live_arc_body_does_not_alias_pooled_scratch() {
        with_pool_enabled(|| {
            let mut v = acquire(128);
            v.extend_from_slice(b"\"p\":1,\"data\":{}}");
            let live = freeze_utf8(v, "");
            let live_ptr = live.as_ptr();
            for _ in 0..max_buffers() + 4 {
                let scratch = acquire(256);
                assert!(scratch.is_empty());
                release(scratch);
            }
            let mut other = acquire(128);
            other.extend_from_slice(b"\"p\":2,\"data\":{}}");
            let other_body = freeze_utf8(other, "");
            assert_ne!(other_body.as_ptr(), live_ptr);
            assert_eq!(other_body.as_bytes(), b"\"p\":2,\"data\":{}}");
            assert_eq!(live.as_bytes(), b"\"p\":1,\"data\":{}}");
        });
    }

    #[test]
    fn recycle_returns_unique_scratch_after_drop() {
        with_pool_enabled(|| {
            let mut v = acquire(128);
            let scratch_cap = v.capacity();
            let scratch_ptr = v.as_ptr();
            v.extend_from_slice(b"\"n\":1}");
            let live = freeze_utf8(v, "");
            assert_eq!(live.as_bytes(), b"\"n\":1}");
            assert!(
                stats_for_test().0 >= 1,
                "freeze_utf8 must return scratch to the pool while the Arc body is independent"
            );
            let mut again = acquire(128);
            assert_eq!(
                stats_for_test().0,
                0,
                "acquire should take the only pooled buffer"
            );
            assert_eq!(again.capacity(), scratch_cap);
            assert_eq!(
                again.as_ptr(),
                scratch_ptr,
                "re-acquired scratch should reuse the same backing allocation"
            );
            assert!(again.is_empty());
            again.extend_from_slice(b"\"n\":2}");
            let next = freeze_utf8(again, "");
            assert_eq!(next.as_bytes(), b"\"n\":2}");
            drop(live);
            drop(next);
        });
    }

    #[test]
    fn pool_memory_stays_bounded_under_burst() {
        with_pool_enabled(|| {
            let cap_buffers = max_buffers();
            let cap_bytes = max_pool_bytes();
            for i in 0..10_000 {
                let mut v = acquire(512);
                v.extend_from_slice(format!("\"n\":{i}}}").as_bytes());
                release(v);
            }
            let (count, bytes) = stats_for_test();
            assert!(count <= cap_buffers, "count cap: {count} vs {cap_buffers}");
            assert!(bytes <= cap_bytes, "byte cap: {bytes} vs {cap_bytes}");
        });
    }

    #[test]
    fn slow_reader_hold_does_not_grow_pool() {
        with_pool_enabled(|| {
            let held: Vec<Arc<str>> = (0..64)
                .map(|i| {
                    let mut v = acquire(96);
                    v.extend_from_slice(format!("\"slow\":{i}}}").as_bytes());
                    freeze_utf8(v, "")
                })
                .collect();
            for _ in 0..256 {
                let mut v = acquire(96);
                v.push(b'x');
                release(v);
            }
            let (count, bytes) = stats_for_test();
            assert!(count <= max_buffers(), "freelist count: {count}");
            assert!(bytes <= max_pool_bytes(), "retained bytes: {bytes}");
            assert!(
                count < held.len() / 2,
                "slow readers must not pin one pool slot per held body"
            );
            drop(held);
        });
    }

    #[test]
    fn shared_arc_holders_do_not_corrupt_scratch_pool() {
        with_pool_enabled(|| {
            let mut v = acquire(64);
            v.extend_from_slice(b"\"hold\":true}");
            let shared = freeze_utf8(v, "");
            let a = shared.clone();
            let b = shared.clone();
            for _ in 0..32 {
                let mut scratch = acquire(64);
                scratch.extend_from_slice(b"\"x\":1}");
                release(scratch);
            }
            assert!(stats_for_test().0 <= max_buffers());
            assert_eq!(a.as_bytes(), b"\"hold\":true}");
            drop((a, b, shared));
        });
    }

    #[test]
    fn freeze_is_byte_identical_with_pool_on_and_off() {
        let payload =
            b"\"p\":0,\"offset\":\"7\",\"key\":\"k\",\"version\":\"7\",\"data\":{\"a\":1}}";
        let pooled = with_pool_enabled(|| {
            let mut v = acquire(payload.len());
            v.extend_from_slice(payload);
            freeze_utf8(v, "\"data\":null}")
        });
        let direct = with_pool_disabled(|| {
            let mut v = acquire(payload.len());
            v.extend_from_slice(payload);
            freeze_utf8(v, "\"data\":null}")
        });
        assert_eq!(&*pooled, &*direct);
    }

    #[test]
    fn thread_local_pools_do_not_cross_threads() {
        with_pool_enabled(|| {
            let barrier = Arc::new(Barrier::new(2));
            let b0 = barrier.clone();
            let h = thread::spawn(move || {
                b0.wait();
                let mut v = acquire(32);
                v.extend_from_slice(b"worker");
                freeze_utf8(v, "")
            });
            barrier.wait();
            let mut main_v = acquire(32);
            main_v.extend_from_slice(b"main");
            let main_body = freeze_utf8(main_v, "");
            let worker_body = h.join().unwrap();
            assert_ne!(main_body.as_ptr(), worker_body.as_ptr());
            assert_eq!(main_body.as_bytes(), b"main");
            assert_eq!(worker_body.as_bytes(), b"worker");
        });
    }
}
