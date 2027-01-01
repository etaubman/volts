#[derive(Debug, Clone)]
pub struct ByteScheduler {
    lanes: Vec<String>,
    weights: Vec<usize>,
    cursor: usize,
    spent: usize,
}

impl ByteScheduler {
    pub fn new(lanes: Vec<String>) -> Self {
        let weights = vec![1; lanes.len()];
        Self {
            lanes,
            weights,
            cursor: 0,
            spent: 0,
        }
    }

    pub fn next(&mut self, bytes: usize) -> Option<&str> {
        if self.lanes.is_empty() {
            return None;
        }
        let lane = &self.lanes[self.cursor];
        self.spent = self.spent.saturating_add(bytes.max(1));
        if self.spent >= self.weights[self.cursor].saturating_mul(1024) {
            self.spent = 0;
            self.cursor = (self.cursor + 1) % self.lanes.len();
        }
        Some(lane.as_str())
    }
}

pub fn retry_delay_ms(seed: u64, attempt: u32) -> u64 {
    let exp = 100u64.saturating_mul(1u64 << attempt.min(8));
    let capped = exp.min(30_000);
    let mixed = seed
        .wrapping_mul(6364136223846793005)
        .wrapping_add(u64::from(attempt) + 1);
    mixed % (capped + 1)
}
