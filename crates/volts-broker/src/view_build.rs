//! Building a topic's live views beside its live commits.
//!
//! The build reads the SOW in key order, a bounded number of keys per write-lock hold. A
//! commit to a key the build has passed is applied to the unfinished views; any other key
//! is read, as it is by then, when the build reaches it. View state depends only on the
//! newest version of each key, so the views are exact the moment the last key is read.

use std::ops::Bound;

use volts_model::{OrderRow, OwnerStore};
use volts_views::{LiveViewStack, SecurityRef, TradeOrder};

use crate::join_feed::FeedCursor;

/// Rows applied per write-lock hold.
pub(crate) const VIEW_BUILD_STEP_ROWS: usize = 256;

pub(crate) type RightSide = (FeedCursor, Vec<(u64, SecurityRef)>);

pub(crate) struct ViewBuild {
    views: LiveViewStack,
    right_cursor: FeedCursor,
    right: std::vec::IntoIter<(u64, SecurityRef)>,
    /// Last SOW key read.
    through: Option<String>,
}

impl ViewBuild {
    /// Views over `right` and a SOW of about `rows` records.
    pub fn new((right_cursor, right): RightSide, rows: usize) -> Self {
        Self {
            views: LiveViewStack::with_capacity(rows, right.len()),
            right_cursor,
            right: right.into_iter(),
            through: None,
        }
    }

    /// Whether a commit to `key` must be applied here.
    pub fn has_passed(&self, key: &str) -> bool {
        self.through.as_deref().is_some_and(|t| key <= t)
    }

    /// Apply a commit to a key the build has passed (`None`: removed).
    pub fn apply(&mut self, offset: u64, key: &str, order: Option<TradeOrder>) {
        let _ = match order {
            Some(order) => self.views.apply_order(offset, order),
            None => self.views.remove_order(offset, key).map(drop),
        };
    }

    /// Read up to `max_rows` more rows; `true` once every row has been read.
    pub fn step(
        &mut self,
        store: &OwnerStore,
        order: impl Fn(&str, &OrderRow) -> Option<TradeOrder>,
        max_rows: usize,
    ) -> bool {
        let mut left = max_rows.max(1);
        for (version, sec) in self.right.by_ref().take(left) {
            let _ = self.views.apply_security_versioned(0, version, sec);
            left -= 1;
        }
        if left == 0 {
            return false;
        }
        let after = match self.through.as_deref() {
            Some(k) => Bound::Excluded(k),
            None => Bound::Unbounded,
        };
        let mut rows = store.primary.range::<str, _>((after, Bound::Unbounded));
        let mut last = None;
        for (key, row) in rows.by_ref().take(left) {
            if let Some(order) = order(key, row) {
                let version = store.versions.get(key).copied().unwrap_or(0);
                let _ = self.views.apply_order(version, order);
            }
            last = Some(key);
        }
        let done = rows.next().is_none();
        if let Some(key) = last {
            self.through = Some(key.clone());
        }
        done
    }

    /// The finished views, complete through `cut`, and the right-side changes they hold.
    pub fn finish(mut self, cut: u64) -> (LiveViewStack, FeedCursor) {
        self.views.set_watermark(cut);
        (self.views, self.right_cursor)
    }
}

/// Start maintaining `engine`'s live views, letting commits in between steps of the build.
pub(crate) async fn activate_live_views(engine: &crate::engine::SharedEngine) {
    let feed = {
        let eng = engine.read().await;
        if eng.live_views_active() {
            return;
        }
        eng.left_join_feed()
    };
    let mut right = feed.map(|f| f.rows());
    loop {
        if engine
            .write()
            .await
            .step_view_build(&mut right, VIEW_BUILD_STEP_ROWS)
        {
            return;
        }
        tokio::task::yield_now().await;
    }
}
