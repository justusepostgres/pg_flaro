//! Redis-style client memory budgets and FIFO size buckets.
mod config;
use std::collections::HashMap;

const MIN_LOG: u32 = 15;
const MAX_LOG: u32 = 33;
const BUCKETS: usize = (MAX_LOG - MIN_LOG + 1) as usize;
const MIN_LIMIT: usize = 128 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Limit {
    Disabled,
    Bytes(usize),
    Percent(u8),
}
impl Limit {
    pub(super) fn from_bytes(value: &[u8]) -> Result<Self, &'static str> {
        let value = config::parse(value)?;
        Ok(Self::from_config(value).expect("validated client limit"))
    }
    pub(super) fn configuration_value(self) -> String {
        match self {
            Self::Disabled => "0".to_owned(),
            Self::Bytes(bytes) => bytes.to_string(),
            Self::Percent(percent) => format!("{percent}%"),
        }
    }
    /// Redis stores percentages as negative integers after CONFIG parsing.
    pub(super) fn from_config(value: i64) -> Option<Self> {
        match value {
            0 => Some(Self::Disabled),
            -100..=-1 => Some(Self::Percent((-value) as u8)),
            1.. => usize::try_from(value).ok().map(Self::Bytes),
            _ => None,
        }
    }
    pub(super) fn bytes(self, maxmemory: usize) -> Option<usize> {
        let bytes = match self {
            Self::Disabled => return None,
            Self::Percent(_) if maxmemory == 0 => return None,
            // Redis computes the percentage through double, not integer division.
            Self::Percent(percent) => (maxmemory as f64 * f64::from(percent) / 100.0) as usize,
            Self::Bytes(bytes) => bytes,
        };
        Some(bytes.max(MIN_LIMIT))
    }
}

fn bucket(bytes: usize) -> usize {
    (usize::BITS - bytes.leading_zeros()).clamp(MIN_LOG, MAX_LOG) as usize - MIN_LOG as usize
}

#[derive(Default)]
struct Chain {
    head: Option<u64>,
    tail: Option<u64>,
}
struct Entry {
    bytes: usize,
    bucket: Option<usize>,
    previous: Option<u64>,
    next: Option<u64>,
}

/// An ID-indexed intrusive list gives expected O(1) updates/removal and keeps
/// native FIFO order within each size class. Exempt clients remain accounted
/// for but have no list membership. Callers supply their last measured usage.
pub(super) struct Index {
    entries: HashMap<u64, Entry>,
    chains: [Chain; BUCKETS],
    occupied: u32,
    total: u128,
}
impl Default for Index {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            chains: std::array::from_fn(|_| Chain::default()),
            occupied: 0,
            total: 0,
        }
    }
}
impl Index {
    pub(super) fn update(&mut self, id: u64, bytes: usize, eligible: bool) {
        let target = eligible.then(|| bucket(bytes));
        if let Some(entry) = self.entries.get(&id) {
            self.total -= entry.bytes as u128;
            if entry.bucket != target {
                self.unlink(id);
            }
        } else {
            self.entries.insert(
                id,
                Entry {
                    bytes: 0,
                    bucket: None,
                    previous: None,
                    next: None,
                },
            );
        }
        self.total += bytes as u128;
        self.entries.get_mut(&id).unwrap().bytes = bytes;
        if let Some(target) = target {
            if self.entries[&id].bucket.is_none() {
                let tail = self.chains[target].tail;
                if let Some(tail) = tail {
                    self.entries.get_mut(&tail).unwrap().next = Some(id);
                } else {
                    self.chains[target].head = Some(id);
                }
                let entry = self.entries.get_mut(&id).unwrap();
                entry.previous = tail;
                entry.bucket = Some(target);
                self.chains[target].tail = Some(id);
                self.occupied |= 1 << target;
            }
        }
    }
    fn unlink(&mut self, id: u64) {
        let entry = self.entries.get_mut(&id).unwrap();
        let Some(bucket) = entry.bucket.take() else {
            return;
        };
        let previous = entry.previous.take();
        let next = entry.next.take();
        if let Some(previous) = previous {
            self.entries.get_mut(&previous).unwrap().next = next;
        } else {
            self.chains[bucket].head = next;
        }
        if let Some(next) = next {
            self.entries.get_mut(&next).unwrap().previous = previous;
        } else {
            self.chains[bucket].tail = previous;
        }
        if self.chains[bucket].head.is_none() {
            self.occupied &= !(1 << bucket);
        }
    }
    pub(super) fn remove(&mut self, id: u64) {
        if self.entries.contains_key(&id) {
            self.unlink(id);
            self.total -= self.entries.remove(&id).unwrap().bytes as u128;
        }
    }
    /// Exactly reaching the limit triggers eviction in Redis. Selection alone
    /// does not remove a client: callers must recheck current memory/eligibility
    /// and remove its registry/socket state before updating this index.
    #[cfg(test)]
    pub(super) fn candidate(&self, limit: Option<usize>) -> Option<u64> {
        self.candidate_where(limit, |_| true)
    }
    pub(super) fn candidate_where(
        &self,
        limit: Option<usize>,
        mut available: impl FnMut(u64) -> bool,
    ) -> Option<u64> {
        if self.total < limit? as u128 {
            return None;
        }
        let mut occupied = self.occupied;
        while occupied != 0 {
            let bucket = (u32::BITS - 1 - occupied.leading_zeros()) as usize;
            let mut candidate = self.chains[bucket].head;
            while let Some(id) = candidate {
                if available(id) {
                    return Some(id);
                }
                candidate = self.entries[&id].next;
            }
            occupied &= !(1 << bucket);
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_limit_and_bucket_boundaries() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("client-eviction-fixtures.json")).unwrap();
        for row in fixture["buckets"].as_array().unwrap() {
            assert_eq!(
                bucket(row[0].as_u64().unwrap() as usize),
                row[1].as_u64().unwrap() as usize
            );
        }
        for row in fixture["limits"].as_array().unwrap() {
            let actual = Limit::from_config(row[0].as_i64().unwrap())
                .unwrap()
                .bytes(row[1].as_u64().unwrap() as usize);
            let expected = row[2].as_u64().unwrap() as usize;
            assert_eq!(actual, (expected != 0).then_some(expected), "{row}");
        }
        assert_eq!(Limit::from_config(-101), None);
        assert_eq!(Limit::from_config(i64::MIN), None);
    }

    #[test]
    fn membership_updates_preserve_native_bucket_order_and_exempt_accounting() {
        let mut index = Index::default();
        index.update(1, 70_000, true);
        index.update(2, 120_000, true); // Same bucket: exact size does not rank it first.
        index.update(3, 200_000, false);
        assert_eq!(index.total, 390_000);
        assert_eq!(index.candidate(Some(390_000)), Some(1));
        assert_eq!(index.candidate(Some(390_001)), None);
        assert_eq!(index.candidate(None), None);
        index.update(1, 100_000, true); // Staying in the bucket retains its position.
        assert_eq!(index.candidate(Some(1)), Some(1));
        index.update(1, 140_000, true);
        assert_eq!(index.candidate(Some(1)), Some(1));
        index.update(1, 70_000, true); // Re-enter at the tail behind client 2.
        assert_eq!(index.candidate(Some(1)), Some(2));
        index.update(2, 120_000, false);
        assert_eq!(index.candidate(Some(1)), Some(1));
        index.remove(1);
        assert_eq!(index.total, 320_000);
        assert_eq!(index.candidate(Some(1)), None); // Only exempt clients remain.
        index.update(3, 200_000, true);
        assert_eq!(index.candidate(Some(1)), Some(3));
        index.remove(3);
        index.remove(3); // Repeated disconnect cleanup is harmless.
        index.remove(2);
        assert_eq!(index.total, 0);
        assert_eq!(index.occupied, 0);
        assert!(index.entries.is_empty());
    }

    #[test]
    fn mixed_updates_match_an_independent_ordered_model() {
        let mut index = Index::default();
        let mut model = HashMap::<u64, (usize, bool, u64)>::new();
        let mut random = 0x8f37_27ba_1234_5678u64;
        for order in 0..20_000 {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            let id = random % 100;
            if random & 7 == 0 {
                index.remove(id);
                model.remove(&id);
            } else {
                let bytes = ((random >> 12) % 1_000_000) as usize;
                let eligible = random & 8 != 0;
                let arrival = model
                    .get(&id)
                    .filter(|(old, was_eligible, _)| {
                        *was_eligible && eligible && bucket(*old) == bucket(bytes)
                    })
                    .map_or(order, |entry| entry.2);
                model.insert(id, (bytes, eligible, arrival));
                index.update(id, bytes, eligible);
            }
            let total: u128 = model.values().map(|entry| entry.0 as u128).sum();
            assert_eq!(index.total, total);
            let expected = model
                .iter()
                .filter(|(_, entry)| entry.1)
                .min_by_key(|(_, entry)| (std::cmp::Reverse(bucket(entry.0)), entry.2))
                .map(|(id, _)| *id);
            assert_eq!(index.candidate(Some(1)), expected);
        }
    }
}
