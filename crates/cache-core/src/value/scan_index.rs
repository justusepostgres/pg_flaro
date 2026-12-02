//! Stable member-hash ordering shared by keyspace and collection cursors.
use super::Bytes;
use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
};
pub(crate) fn hash(key: &[u8]) -> u64 {
    let mut state = DefaultHasher::new();
    key.hash(&mut state);
    state.finish()
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ScanIndex(im::OrdSet<(u64, Bytes)>);
impl ScanIndex {
    pub fn insert(&mut self, key: Bytes) {
        self.0.insert((hash(&key), key));
    }
    pub fn remove(&mut self, key: &Bytes) {
        self.0.remove(&(hash(key), key.clone()));
    }
    pub fn range(&self, cursor: u64) -> impl Iterator<Item = &(u64, Bytes)> {
        self.0.range((cursor, Bytes::from(&b""[..]))..)
    }
}
