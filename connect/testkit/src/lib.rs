//! Independent source ledger and externally observed effects for the local lab.
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    pub id: u64,
    pub topic: String,
    pub key: String,
    pub value: Option<u64>,
}

pub fn event(seed: u64, id: u64) -> Event {
    let index = (id - 1) % 16;
    let cycle = (id - 1) / 16;
    Event {
        id,
        topic: format!("connect.lab.{seed}"),
        key: format!("order-{}", (index + seed % 16) % 16),
        value: if cycle % 4 == 3 {
            None
        } else {
            Some(seed.wrapping_mul(6364136223846793005).wrapping_add(id) % 100000)
        },
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Observation {
    pub event: Event,
    pub receipt: Option<u64>,
    pub observed_offset: u64,
}

#[derive(Default)]
pub struct Oracle {
    next: u64,
    digest: Sha256,
    pub state: BTreeMap<String, (u64, u64)>,
}
impl Oracle {
    pub fn accept(&mut self, expected: &Event, actual: &Observation) -> Result<(), u64> {
        let next = self.next + 1;
        if expected.id != next
            || expected != &actual.event
            || actual.receipt != Some(next)
            || actual.observed_offset != next
        {
            return Err(if actual.event.id < next {
                actual.event.id
            } else {
                next
            });
        }
        self.next = next;
        self.digest.update(serde_json::to_vec(&actual).unwrap());
        if let Some(v) = expected.value {
            self.state.insert(expected.key.clone(), (expected.id, v));
        } else if self.state.remove(&expected.key).is_none() {
            return Err(next);
        }
        Ok(())
    }
    pub fn finish(&self, count: u64) -> Result<String, u64> {
        if self.next != count || count == 0 {
            return Err(self.next.min(count) + 1);
        }
        Ok(hex::encode(self.digest.clone().finalize()))
    }
}

pub fn verify(seed: u64, count: u64, observations: &[Observation]) -> Result<String, u64> {
    let mut oracle = Oracle::default();
    for (i, obs) in observations.iter().enumerate() {
        oracle.accept(&event(seed, i as u64 + 1), obs)?;
    }
    oracle.finish(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn generate() -> Vec<Observation> {
        (1..=128)
            .map(|id| Observation {
                event: event(17, id),
                receipt: Some(id),
                observed_offset: id,
            })
            .collect()
    }
    #[test]
    fn repeatable_and_detects_first_bad_source() {
        let a = generate();
        assert_eq!(
            verify(17, 128, &a).unwrap(),
            verify(17, 128, &generate()).unwrap()
        );
        for mutation in 0..6 {
            let mut b = generate();
            match mutation {
                0 => {
                    b.remove(10);
                }
                1 => b.insert(11, b[10].clone()),
                2 => b[10].event.value = b[9].event.value,
                3 => b[10].receipt = None,
                4 => b.swap(10, 11),
                _ => b[10].observed_offset = 8,
            }
            assert_eq!(verify(17, 128, &b), Err(11));
        }
        assert_eq!(verify(17, 128, &a[..127]), Err(128));
    }
}
