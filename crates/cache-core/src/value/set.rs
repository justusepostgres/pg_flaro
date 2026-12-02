use super::{scan_index::ScanIndex, Bytes};
use std::{borrow::Borrow, collections::HashSet, hash::Hash, ops::Deref};
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Set {
    members: HashSet<Bytes>,
    pub(crate) scan: ScanIndex,
}
impl Deref for Set {
    type Target = HashSet<Bytes>;
    fn deref(&self) -> &Self::Target {
        &self.members
    }
}
impl Set {
    pub fn insert(&mut self, member: Bytes) -> bool {
        if !self.members.insert(member.clone()) {
            return false;
        }
        self.scan.insert(member);
        true
    }
    pub fn remove<Q>(&mut self, member: &Q) -> bool
    where
        Bytes: Borrow<Q>,
        Q: ?Sized + Hash + Eq,
    {
        if let Some(stored) = self.members.take(member) {
            self.scan.remove(&stored);
            true
        } else {
            false
        }
    }
    pub fn retain(&mut self, mut keep: impl FnMut(&Bytes) -> bool) {
        self.members.retain(|member| {
            if keep(member) {
                true
            } else {
                self.scan.remove(member);
                false
            }
        });
    }
}
impl Extend<Bytes> for Set {
    fn extend<T: IntoIterator<Item = Bytes>>(&mut self, values: T) {
        for value in values {
            self.insert(value);
        }
    }
}
impl FromIterator<Bytes> for Set {
    fn from_iter<T: IntoIterator<Item = Bytes>>(values: T) -> Self {
        let mut set = Self::default();
        set.extend(values);
        set
    }
}
impl<'a> IntoIterator for &'a Set {
    type Item = &'a Bytes;
    type IntoIter = std::collections::hash_set::Iter<'a, Bytes>;
    fn into_iter(self) -> Self::IntoIter {
        self.members.iter()
    }
}
