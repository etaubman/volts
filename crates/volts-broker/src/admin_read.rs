//! Operator reads of a topic's rows (`/admin/v1/sow`, `/admin/v1/sql`): they cost what they
//! return, and hold the topic only for a bounded number of rows at a time.

use volts_model::{Filter, OrderRow};

use crate::engine::SharedEngine;

/// Rows examined per read-lock hold.
const PAGE_KEYS: usize = 4_096;

pub(crate) struct RowPage {
    pub topic: String,
    /// Committed offset when the read began. Every returned row is at least this new; when
    /// the read took several holds, rows may be newer.
    pub offset: u64,
    /// Rows in the topic when the read began.
    pub keys: usize,
    pub rows: Vec<OrderRow>,
}

/// The first `limit` rows matching `filter`, in key order.
pub(crate) async fn read_rows(engine: &SharedEngine, filter: &Filter, limit: usize) -> RowPage {
    let mut page: Option<RowPage> = None;
    let mut after: Option<String> = None;
    loop {
        {
            let eng = engine.read().await;
            let page = page.get_or_insert_with(|| RowPage {
                topic: eng.topic_name.clone(),
                offset: eng.committed_offset(),
                keys: eng.state.primary_key_count(),
                rows: Vec::new(),
            });
            after = eng.state.inner().visible_page(
                filter,
                after.as_deref(),
                PAGE_KEYS,
                limit,
                &mut page.rows,
            );
        }
        if after.is_none() {
            break;
        }
        tokio::task::yield_now().await;
    }
    page.expect("the first pass fills it")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::Engine;
    use serde_json::json;
    use std::sync::Arc;

    fn topic(rows: usize) -> SharedEngine {
        let mut eng = Engine::new(
            "g".into(),
            "orders".into(),
            "orders-id".into(),
            Default::default(),
            100_000,
            16,
            16,
        );
        for i in 0..rows {
            let region = if i % 5_000 == 4_999 { "APAC" } else { "EMEA" };
            let doc = json!({"region": region, "status": "NEW", "filled": i});
            eng.publish(format!("k{i:06}"), Some(doc), false, None, "p")
                .unwrap();
        }
        Arc::new(tokio::sync::RwLock::new(eng))
    }

    #[tokio::test]
    async fn pages_return_the_first_matches_in_key_order() {
        let engine = topic(12_000);
        let apac = Filter::parse("/region = 'APAC'").unwrap();
        for (filter, limit) in [
            (Filter::match_all(), 0),
            (Filter::match_all(), 1),
            (Filter::match_all(), 10_000),
            (apac.clone(), 1),
            (apac, 500),
        ] {
            let page = read_rows(&engine, &filter, limit).await;
            let mut want = engine.read().await.state.visible_rows(&filter);
            want.truncate(limit);
            assert_eq!(page.rows, want, "limit {limit}");
            assert_eq!((page.keys, page.offset), (12_000, 12_000));
        }
    }

    #[tokio::test]
    async fn a_writer_gets_in_between_pages() {
        let engine = topic(12_000);
        let filter = Filter::parse("/region = 'NONE'").unwrap();
        let read = async { read_rows(&engine, &filter, 10).await.offset };
        let write = async {
            let mut eng = engine.write().await;
            eng.publish(
                "z".into(),
                Some(json!({"region": "NONE"})),
                false,
                None,
                "p",
            )
            .unwrap();
        };
        tokio::pin!(read, write);
        // The reader is polled first, so the write can only land between its pages.
        let (mut wrote, mut offset) = (false, None);
        while offset.is_none() {
            tokio::select! {
                biased;
                at = &mut read => offset = Some(at),
                () = &mut write, if !wrote => wrote = true,
            }
        }
        assert!(wrote);
        assert_eq!(offset, Some(12_000));
    }
}
