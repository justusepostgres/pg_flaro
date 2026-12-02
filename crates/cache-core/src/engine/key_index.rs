//! Dense key slots with persistent snapshots for constant-time transaction setup.
use super::{Bytes, Engine};
use crate::{protocol::Reply, random::Random};

#[derive(Clone, Default)]
pub(super) struct KeyIndex {
    keys: im::Vector<Bytes>,
    positions: im::HashMap<Bytes, usize>,
    scan_order: im::OrdSet<(u64, Bytes)>,
    #[cfg(test)]
    pub(super) scan_visits: std::cell::Cell<usize>,
}
impl KeyIndex {
    pub fn scan(&self, cursor: u64) -> impl Iterator<Item = &(u64, Bytes)> {
        #[cfg(test)]
        self.scan_visits.set(0);
        self.scan_order
            .range((cursor, Bytes::from(&b""[..]))..)
            .inspect(|_| {
                #[cfg(test)]
                self.scan_visits.set(self.scan_visits.get() + 1);
            })
    }
    pub fn insert(&mut self, key: &[u8]) {
        debug_assert!(!self.positions.contains_key(key));
        let key = Bytes::from(key);
        self.positions.insert(key.clone(), self.keys.len());
        self.scan_order
            .insert((super::scan::hash(&key), key.clone()));
        self.keys.push_back(key);
    }
    pub fn remove(&mut self, key: &[u8]) {
        let Some(position) = self.positions.remove(key) else {
            return;
        };
        self.scan_order
            .remove(&(super::scan::hash(key), self.keys[position].clone()));
        let last = self.keys.pop_back().expect("indexed key has a slot");
        if position < self.keys.len() {
            self.keys.set(position, last.clone());
            self.positions.insert(last, position);
        }
    }
}
impl Engine {
    pub(super) fn random_key(&mut self, now: i64) -> Reply {
        let mut random = Random::new();
        while !self.key_index.keys.is_empty() {
            let position = random.below(self.key_index.keys.len());
            let key = self.key_index.keys[position].clone();
            if self.get(&key, now).is_some() {
                return Reply::Bulk(Some(key.to_vec()));
            }
            // Remove expired samples so an all-expired database terminates and
            // subsequent calls do not revisit the same dead keys. Deadlines are
            // durable already; this needs no new persistence admission.
            self.touch_watch_deletion(&key);
            self.sync_indices(&key, None);
            if let Some(entry) = self.entries.remove(&key) {
                self.used -= super::cost(&key, &entry);
            }
        }
        Reply::Bulk(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn assert_consistent(engine: &Engine) {
        assert_eq!(engine.key_index.keys.len(), engine.entries.len());
        assert_eq!(engine.key_index.scan_order.len(), engine.entries.len());
        assert_eq!(engine.key_index.positions.len(), engine.entries.len());
        for (position, key) in engine.key_index.keys.iter().enumerate() {
            assert!(engine.entries.contains_key(key));
            assert!(engine
                .key_index
                .scan_order
                .contains(&(super::super::scan::hash(key), key.clone())));
            assert_eq!(engine.key_index.positions.get(key), Some(&position));
        }
    }
    #[test]
    fn writes_deletes_renames_and_expirations_keep_dense_slots_consistent() {
        let mut engine = Engine::new(4 << 20);
        for i in 0..2000 {
            let key = format!("key:{i}");
            engine.execute(&[b"SET", key.as_bytes(), b"v"], 0, |_| true);
        }
        for i in (0..2000).step_by(3) {
            let key = format!("key:{i}");
            engine.execute(&[b"DEL", key.as_bytes()], 0, |_| true);
            assert_consistent(&engine);
        }
        for command in [
            vec![b"COPY".as_slice(), b"key:1", b"copy"],
            vec![b"RENAME", b"copy", b"renamed"],
            vec![b"UNLINK", b"renamed", b"key:2"],
            vec![b"SET", b"key:4", b"replacement"],
            vec![b"PEXPIREAT", b"key:4", b"5"],
            vec![b"HSET", b"hash", b"f", b"v"],
            vec![b"HPEXPIREAT", b"hash", b"5", b"FIELDS", b"1", b"f"],
        ] {
            assert!(!matches!(
                engine.execute(&command, 0, |_| true),
                Reply::Error(_) | Reply::OwnedError(_)
            ));
            assert_consistent(&engine);
        }
        engine.reap(5);
        assert_consistent(&engine);
        assert!(engine.snapshot(b"hash").is_none());
        assert!(engine.snapshot(b"key:4").is_none());
        for _ in 0..100 {
            let Reply::Bulk(Some(key)) = engine.random_key(5) else {
                panic!("live keys remain")
            };
            assert!(engine.get(&key, 5).is_some());
        }
    }
    #[test]
    fn rollback_restores_index_after_reordering_and_expired_sampling() {
        let mut engine = Engine::new(1 << 20);
        engine.execute(&[b"SET", b"a", b"v", b"PX", b"1"], 0, |_| true);
        engine.execute(&[b"SET", b"b", b"v", b"PX", b"1"], 0, |_| true);
        let original = engine.key_index.keys.clone();
        let used = engine.used;
        let absent_watch = engine.watch(b"a", 2);
        assert!(engine
            .transact(
                |engine, submit| {
                    assert_eq!(engine.random_key(2), Reply::Bulk(None));
                    assert_consistent(engine);
                    vec![engine.execute(&[b"SET", b"new", b"v"], 2, submit)]
                },
                |_| false
            )
            .is_err());
        assert_eq!(engine.key_index.keys, original);
        assert_eq!(engine.used, used);
        assert_consistent(&engine);
        assert!(!engine.watch_dirty(b"a", &absent_watch, 2));
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = engine.transact(
                |engine, _| {
                    engine.random_key(2);
                    panic!("abandon speculative expiration");
                },
                |_| true,
            );
        }));
        assert!(result.is_err());
        assert_eq!(engine.key_index.keys, original);
        assert_consistent(&engine);
        assert_eq!(engine.random_key(2), Reply::Bulk(None));
        assert_consistent(&engine);
        assert_eq!(engine.used, 0);
        assert!(!engine.watch_dirty(b"a", &absent_watch, 2));
    }
}
