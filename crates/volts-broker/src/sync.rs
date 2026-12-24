//! Mutex helpers for broker runtime paths (poisoned locks are treated as intact data).

use std::sync::{Mutex, MutexGuard};

/// Lock `mutex`, recovering the inner value if a previous holder panicked.
pub(crate) fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}
