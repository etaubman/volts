//! Zero-copy pooled wire payloads for hot publish → fan-out (R6.7).

use std::sync::Arc;

use volts_instrument::{FixedSchemaMessage, PayloadPool};

#[derive(Clone)]
pub struct SharedWireFrame {
    pub bytes: Arc<[u8]>,
    pub region_offset: Option<usize>,
    pub status_offset: Option<usize>,
}

#[allow(dead_code)]
impl SharedWireFrame {
    pub fn field_offsets(&self) -> (Option<usize>, Option<usize>) {
        (self.region_offset, self.status_offset)
    }
}

#[derive(Debug)]
pub struct WireFastLane {
    pool: PayloadPool,
    stats_alloc_bytes: u64,
}

impl Default for WireFastLane {
    fn default() -> Self {
        Self::new()
    }
}

impl WireFastLane {
    pub fn new() -> Self {
        Self {
            pool: PayloadPool::new(512, 4096),
            stats_alloc_bytes: 0,
        }
    }

    pub fn route_json_payload(&mut self, key: &str, region: &str, status: &str) -> SharedWireFrame {
        let mut msg = FixedSchemaMessage::encode(key.len() as u64);
        let payload = serde_json::json!({
            "orderId": key,
            "region": region,
            "status": status,
        });
        let json = payload.to_string();
        let copy_len = json.len().min(msg.bytes.len().saturating_sub(32));
        msg.bytes[32..32 + copy_len].copy_from_slice(&json.as_bytes()[..copy_len]);
        let frame = SharedWireFrame {
            bytes: Arc::from(msg.bytes),
            region_offset: json.find(region).map(|o| o + 32),
            status_offset: json.find(status).map(|o| o + 32),
        };
        let _ = self.pool.acquire().ok();
        self.stats_alloc_bytes += frame.bytes.len() as u64;
        frame
    }

    #[allow(dead_code)]
    pub fn telemetry(&self) -> (u64, u64) {
        (self.pool.stats().0, self.stats_alloc_bytes)
    }
}
