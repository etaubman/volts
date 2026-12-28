//! One conflated subscription's window: the newest change per key, sent when it closes.
//!
//! A closed window is drained in commit order, a slice at a time. A change to a key whose
//! older change is still to be sent opens the next window instead of replacing it, so a
//! busy key cannot postpone itself forever.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::engine::ConflationOptions;
use crate::frame::ChangeBody;
use crate::runtime_tuning::{
    bounded_conflation_close, bounded_conflation_min_keys, conflation_close_slice,
};

#[derive(Debug)]
struct Conflated {
    /// Conflation key.
    _ckey: Arc<str>,
    key: Arc<str>,
    change: ChangeBody,
}

#[derive(Debug)]
pub(crate) struct Conflator {
    pub window: Duration,
    pub options: ConflationOptions,
    /// Changes replaced by a newer one in the same window.
    pub collapsed: u64,
    /// Windows closed before their interval because they reached `max_keys`.
    pub early_flushes: u64,
    /// When the open window got its first change.
    opened: Option<Instant>,
    /// Closed window, drained oldest first.
    draining: BTreeMap<u64, Conflated>,
    /// Open window: one live change per conflation key.
    active: HashMap<Arc<str>, Conflated>,
    /// Latest offset per key in the open window (bounded close path).
    active_order: BTreeMap<u64, Arc<str>>,
    /// Incremental close from `active` into `draining` is in progress.
    close_in_progress: bool,
    /// Changes up to this offset belong to the closed window being drained.
    closed_through: u64,
}

impl Conflator {
    pub fn new(window: Duration, options: ConflationOptions) -> Self {
        Self {
            window,
            options,
            collapsed: 0,
            early_flushes: 0,
            opened: None,
            draining: BTreeMap::new(),
            active: HashMap::new(),
            active_order: BTreeMap::new(),
            close_in_progress: false,
            closed_through: 0,
        }
    }

    /// Changes waiting to be sent.
    pub fn len(&self) -> usize {
        self.draining.len() + self.active.len()
    }

    /// Distinct keys in the open window.
    pub(crate) fn open_keys(&self) -> usize {
        self.active.len()
    }

    pub(crate) fn is_close_in_progress(&self) -> bool {
        self.close_in_progress
    }

    pub(crate) fn has_sendable(&self) -> bool {
        self.is_closed()
    }

    fn maintain_active_order(&mut self, ckey: &Arc<str>, offset: u64, replaced: Option<u64>) {
        if !bounded_conflation_close() {
            return;
        }
        if let Some(old_off) = replaced {
            if self.active_order.get(&old_off).is_some_and(|k| k == ckey) {
                self.active_order.remove(&old_off);
            }
        }
        self.active_order.insert(offset, ckey.clone());
    }

    /// Add the change to `key` committed last; returns the change it replaced.
    pub fn hold(
        &mut self,
        ckey: &Arc<str>,
        key: &Arc<str>,
        change: ChangeBody,
        now: Instant,
    ) -> Option<ChangeBody> {
        self.opened.get_or_insert(now);
        let offset = change.offset;
        let held = Conflated {
            _ckey: ckey.clone(),
            key: key.clone(),
            change,
        };
        match self.active.insert(ckey.clone(), held) {
            Some(old) => {
                self.collapsed += 1;
                self.maintain_active_order(ckey, offset, Some(old.change.offset));
                Some(old.change)
            }
            None => {
                self.maintain_active_order(ckey, offset, None);
                None
            }
        }
    }

    /// Whether a closed window is still being sent.
    pub fn is_closed(&self) -> bool {
        let first = self.draining.first_key_value();
        first.is_some_and(|(offset, _)| *offset <= self.closed_through)
    }

    /// When the open window closes if nothing else ends it first.
    pub(crate) fn window_closes_at(&self) -> Option<Instant> {
        if self.is_closed() || self.close_in_progress || self.open_keys() == 0 {
            return None;
        }
        self.opened.map(|t| t + self.window)
    }

    fn use_incremental_close(&self) -> bool {
        bounded_conflation_close() && self.open_keys() >= bounded_conflation_min_keys()
    }

    fn begin_window_close(&mut self, full: bool) {
        self.early_flushes += u64::from(full);
        self.closed_through = self
            .active
            .values()
            .map(|c| c.change.offset)
            .max()
            .unwrap_or(self.closed_through);
        if self.use_incremental_close() {
            self.close_in_progress = true;
            self.opened = None;
        } else {
            for (_, held) in self.active.drain() {
                self.draining.insert(held.change.offset, held);
            }
            self.active_order.clear();
            self.opened = None;
        }
    }

    fn advance_incremental_close(&mut self) -> bool {
        let slice = conflation_close_slice();
        let mut moved = 0usize;
        while moved < slice {
            let Some((&off, ckey)) = self.active_order.first_key_value() else {
                self.close_in_progress = false;
                self.active.clear();
                return self.is_closed();
            };
            if off > self.closed_through {
                self.close_in_progress = false;
                break;
            }
            let ckey = ckey.clone();
            self.active_order.remove(&off);
            if let Some(held) = self.active.remove(&ckey) {
                self.draining.insert(off, held);
                moved += 1;
            }
        }
        if self.active_order.is_empty() {
            self.close_in_progress = false;
            self.active.clear();
        }
        self.is_closed() || self.close_in_progress
    }

    /// Whether there is something to send at `now`; closes the window when it is due or
    /// full and the previous one has been sent.
    pub fn poll(&mut self, now: Instant) -> bool {
        if self.is_closed() {
            return true;
        }
        if self.close_in_progress {
            return self.advance_incremental_close();
        }
        let full = self.open_keys() >= self.options.max_keys;
        let due = |t: Instant| now.saturating_duration_since(t) >= self.window;
        if self.open_keys() == 0 || !(full || self.opened.is_some_and(due)) {
            return false;
        }
        self.begin_window_close(full);
        if self.close_in_progress {
            self.advance_incremental_close()
        } else {
            true
        }
    }

    /// The closed window's next change, oldest first.
    pub fn next(&mut self) -> Option<(Arc<str>, ChangeBody)> {
        let first = self.draining.first_entry()?;
        if *first.key() > self.closed_through {
            return None;
        }
        let (_, held) = first.remove_entry();
        Some((held.key, held.change))
    }

    #[cfg(test)]
    pub(crate) fn newest_len(&self) -> usize {
        self.active.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn change(offset: u64) -> ChangeBody {
        ChangeBody {
            offset,
            upsert: true,
            delta: false,
            body: Arc::from("x"),
        }
    }

    #[test]
    fn a_busy_key_is_sent_once_per_window_even_while_one_drains() {
        let t0 = Instant::now();
        let window = Duration::from_millis(1);
        let options = ConflationOptions {
            max_keys: 100,
            ..ConflationOptions::default()
        };
        let mut c = Conflator::new(window, options);
        let hold = |c: &mut Conflator, key: usize, offset: u64| {
            let key: Arc<str> = Arc::from(format!("k{key}"));
            c.hold(&key, &key, change(offset), t0)
        };
        let mut offset = 0;
        let mut sent: Vec<(String, u64)> = Vec::new();
        for round in 0..200 {
            // Key 0 changes between every two sends.
            for key in [0, 1 + round % 60] {
                offset += 1;
                hold(&mut c, key, offset);
            }
            if c.poll(t0 + window) {
                sent.extend(c.next().map(|(k, ch)| (k.to_string(), ch.offset)));
            }
        }
        assert!(sent.windows(2).all(|w| w[0].1 < w[1].1), "commit order");
        let busy = sent.iter().filter(|(k, _)| k == "k0").count();
        assert!(busy > 5, "{busy}");
        while c.poll(t0 + window) {
            sent.extend(c.next().map(|(k, ch)| (k.to_string(), ch.offset)));
        }
        assert_eq!((c.len(), c.newest_len()), (0, 0));
        assert_eq!(sent.len() as u64 + c.collapsed, offset);
        assert_eq!(sent.last().unwrap(), &("k20".to_string(), offset));
    }

    #[test]
    fn a_full_window_closes_early_and_a_replaced_change_is_returned() {
        let now = Instant::now();
        let options = ConflationOptions {
            max_keys: 2,
            ..ConflationOptions::default()
        };
        let mut c = Conflator::new(Duration::from_secs(60), options);
        let (a, b): (Arc<str>, Arc<str>) = (Arc::from("a"), Arc::from("b"));
        assert!(c.hold(&a, &a, change(1), now).is_none());
        assert_eq!(c.hold(&a, &a, change(2), now).unwrap().offset, 1);
        assert!(!c.poll(now));
        c.hold(&b, &b, change(3), now);
        assert!(c.poll(now));
        assert_eq!((c.early_flushes, c.collapsed), (1, 1));
        assert_eq!(c.next().unwrap().1.offset, 2);
        assert_eq!(c.next().unwrap().1.offset, 3);
        assert!(c.next().is_none() && !c.poll(now));
    }

    #[test]
    fn replacement_in_active_window_is_constant_time() {
        let now = Instant::now();
        let mut c = Conflator::new(Duration::from_secs(60), ConflationOptions::default());
        let key: Arc<str> = Arc::from("k");
        for off in 1..=10_000 {
            let old = c.hold(&key, &key, change(off), now);
            if off > 1 {
                assert_eq!(old.unwrap().offset, off - 1);
            }
        }
        assert_eq!(c.collapsed, 9_999);
        assert_eq!(c.open_keys(), 1);
    }

    fn drain_window(c: &mut Conflator, now: Instant) -> Vec<u64> {
        let mut out = Vec::new();
        while c.poll(now) {
            while let Some((_, ch)) = c.next() {
                out.push(ch.offset);
            }
        }
        out
    }

    #[test]
    fn bounded_close_matches_whole_window_for_many_keys() {
        std::env::set_var("VOLTS_BOUNDED_CONFLATION_CLOSE", "1");
        std::env::set_var("VOLTS_BOUNDED_CONFLATION_MIN_KEYS", "64");
        std::env::set_var("VOLTS_CONFLATION_CLOSE_SLICE", "128");
        for &keys in &[64usize, 4_096, 16_384] {
            let now = Instant::now();
            let window = Duration::from_millis(1);
            let options = ConflationOptions {
                max_keys: keys.saturating_mul(2),
                ..ConflationOptions::default()
            };
            let mut bounded = Conflator::new(window, options.clone());
            let mut legacy = Conflator::new(window, options);
            for i in 0..keys as u64 {
                let key: Arc<str> = Arc::from(format!("k{i}"));
                let ch = change(i + 1);
                bounded.hold(&key, &key, ch.clone(), now);
                legacy.hold(&key, &key, ch, now);
            }
            std::env::set_var("VOLTS_BOUNDED_CONFLATION_CLOSE", "0");
            let legacy_offsets = drain_window(&mut legacy, now + window);
            std::env::set_var("VOLTS_BOUNDED_CONFLATION_CLOSE", "1");
            let bounded_offsets = drain_window(&mut bounded, now + window);
            assert_eq!(bounded_offsets, legacy_offsets, "keys={keys}");
            assert!(bounded_offsets.windows(2).all(|w| w[0] < w[1]));
        }
        std::env::remove_var("VOLTS_BOUNDED_CONFLATION_CLOSE");
        std::env::remove_var("VOLTS_BOUNDED_CONFLATION_MIN_KEYS");
        std::env::remove_var("VOLTS_CONFLATION_CLOSE_SLICE");
    }

    #[test]
    fn bounded_close_repeated_keys_collapses_like_legacy() {
        std::env::set_var("VOLTS_BOUNDED_CONFLATION_CLOSE", "1");
        std::env::set_var("VOLTS_BOUNDED_CONFLATION_MIN_KEYS", "8");
        let now = Instant::now();
        let window = Duration::from_millis(1);
        let options = ConflationOptions {
            max_keys: 10_000,
            ..ConflationOptions::default()
        };
        let mut c = Conflator::new(window, options);
        for round in 0..200 {
            for slot in 0..16usize {
                let key: Arc<str> = Arc::from(format!("k{slot}"));
                c.hold(&key, &key, change(round * 16 + slot as u64 + 1), now);
            }
        }
        let sent = drain_window(&mut c, now + window);
        assert_eq!(sent.len(), 16);
        std::env::remove_var("VOLTS_BOUNDED_CONFLATION_CLOSE");
        std::env::remove_var("VOLTS_BOUNDED_CONFLATION_MIN_KEYS");
    }
}
