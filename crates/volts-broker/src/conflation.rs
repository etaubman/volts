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
            closed_through: 0,
        }
    }

    /// Changes waiting to be sent.
    pub fn len(&self) -> usize {
        self.draining.len() + self.active.len()
    }

    /// Distinct keys in the open window.
    fn open_keys(&self) -> usize {
        self.active.len()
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
        let held = Conflated {
            _ckey: ckey.clone(),
            key: key.clone(),
            change,
        };
        match self.active.insert(ckey.clone(), held) {
            Some(old) => {
                self.collapsed += 1;
                Some(old.change)
            }
            None => None,
        }
    }

    /// Whether a closed window is still being sent.
    pub fn is_closed(&self) -> bool {
        let first = self.draining.first_key_value();
        first.is_some_and(|(offset, _)| *offset <= self.closed_through)
    }

    /// When the open window closes if nothing else ends it first.
    pub(crate) fn window_closes_at(&self) -> Option<Instant> {
        if self.is_closed() || self.open_keys() == 0 {
            return None;
        }
        self.opened.map(|t| t + self.window)
    }

    /// Whether there is something to send at `now`; closes the window when it is due or
    /// full and the previous one has been sent.
    pub fn poll(&mut self, now: Instant) -> bool {
        if self.is_closed() {
            return true;
        }
        let full = self.open_keys() >= self.options.max_keys;
        let due = |t: Instant| now.saturating_duration_since(t) >= self.window;
        if self.open_keys() == 0 || !(full || self.opened.is_some_and(due)) {
            return false;
        }
        self.early_flushes += u64::from(full);
        self.closed_through = self
            .active
            .values()
            .map(|c| c.change.offset)
            .max()
            .unwrap_or(self.closed_through);
        for (_, held) in self.active.drain() {
            self.draining.insert(held.change.offset, held);
        }
        self.opened = None;
        true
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
}
