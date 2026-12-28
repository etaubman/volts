//! Publisher credit and WebSocket batch limits for the stress harness (R4 / issue #85).

use std::time::Duration;

use serde_json::Value;

/// CLI-backed publisher window and batch tuning. Defaults match the historical harness.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PublisherCredit {
    /// Outstanding-write window per publisher when the offered rate is fixed and positive.
    pub window_paced: u64,
    /// Outstanding-write window per publisher when the offered rate is unthrottled (`0` msg/s).
    pub window_unthrottled: u64,
    /// WebSocket text frames to queue before flushing (`0` = flush only at the end of a burst).
    pub send_batch_frames: usize,
    /// Encoded bytes to queue before flushing (`0` = no byte cap).
    pub send_batch_bytes: usize,
    /// Oldest queued frame age that forces a flush (microseconds in JSON; `0` = no age cap).
    #[serde(with = "duration_us")]
    pub send_batch_age: Duration,
}

mod duration_us {
    use serde::{Deserialize, Deserializer, Serializer};
    use std::time::Duration;

    pub fn serialize<S: Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_u64(d.as_micros() as u64)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        let us = u64::deserialize(d)?;
        Ok(Duration::from_micros(us))
    }
}

impl Default for PublisherCredit {
    fn default() -> Self {
        Self {
            window_paced: 16_384,
            window_unthrottled: 2_048,
            send_batch_frames: 0,
            send_batch_bytes: 0,
            send_batch_age: Duration::ZERO,
        }
    }
}

impl PublisherCredit {
    pub fn window_for_offered_rate(&self, offered_rate: f64) -> u64 {
        if offered_rate == 0.0 {
            self.window_unthrottled
        } else {
            self.window_paced
        }
    }

    pub fn into_json(self) -> Value {
        serde_json::to_value(self).expect("publisher credit")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_legacy_harness_windows() {
        let c = PublisherCredit::default();
        assert_eq!((c.window_paced, c.window_unthrottled), (16_384, 2_048));
        assert_eq!(c.window_for_offered_rate(10_000.0), 16_384);
        assert_eq!(c.window_for_offered_rate(0.0), 2_048);
    }

    #[test]
    fn manifest_json_round_trips_tuning_fields() {
        let c = PublisherCredit {
            window_paced: 512,
            window_unthrottled: 64,
            send_batch_frames: 8,
            send_batch_bytes: 32_768,
            send_batch_age: Duration::from_micros(500),
        };
        let v = c.into_json();
        assert_eq!(v["windowPaced"], 512);
        assert_eq!(v["windowUnthrottled"], 64);
        assert_eq!(v["sendBatchFrames"], 8);
        assert_eq!(v["sendBatchBytes"], 32_768);
        assert_eq!(v["sendBatchAge"], 500);
        let back: PublisherCredit = serde_json::from_value(v).unwrap();
        assert_eq!(back, c);
    }
}
