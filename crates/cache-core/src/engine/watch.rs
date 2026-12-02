//! Key-local WATCH versions. Transaction rollback restores touched versions,
//! so failed admission cannot invalidate another connection's watches.
use super::{Bytes, Engine};
use std::sync::{Arc, Weak};
#[derive(Clone)]
pub(super) struct Version {
    revision: u64,
    last_key_change: u64,
    observed_at: i64,
    life: Weak<()>,
    // Expired-at-WATCH observers ignore changes until physical deletion. Keep
    // state in the version snapshot so rejected transactions restore it too.
    expired: Vec<(Weak<()>, Expired)>,
}
#[derive(Clone, Copy, PartialEq)]
enum Expired {
    Present,
    Deleted,
    Dirty,
}
#[derive(Clone)]
pub(crate) struct Watch {
    revision: u64,
    expires: Option<i64>,
    _life: Arc<()>,
    expired: Option<Arc<()>>,
}
impl Engine {
    pub(super) fn refresh_expired_watches(&mut self, now: i64) {
        let expired: Vec<_> =
            self.expired_watch_keys
                .iter()
                .filter(|key| {
                    self.watches.get(*key).is_some_and(|version| {
                        version
                            .expired
                            .iter()
                            .any(|(_, state)| *state == Expired::Present)
                    }) && self.entries.get(*key).is_none_or(|entry| {
                        entry.expires_at_ms.is_some_and(|deadline| deadline <= now)
                    })
                })
                .cloned()
                .collect();
        for key in expired {
            self.record_change(&key);
            for (_, state) in &mut self.watches.get_mut(&key).unwrap().expired {
                if *state == Expired::Present {
                    *state = Expired::Deleted;
                }
            }
        }
    }
    pub(crate) fn watch(&mut self, key: &[u8], now: i64) -> Watch {
        self.expire_hash_fields(now);
        self.watch_without_expiring(key, now)
    }
    /// A busy-script observer uses current time without mutating the script's
    /// frozen view of the dataset, especially its hash-field expiration state.
    pub(crate) fn watch_without_expiring(&mut self, key: &[u8], now: i64) -> Watch {
        let expired = self
            .entries
            .get(key)
            .is_some_and(|entry| entry.expires_at_ms.is_some_and(|deadline| deadline <= now));
        let expires = self.get(key, now).and_then(|entry| {
            entry
                .expires_at_ms
                .into_iter()
                .chain(entry.value.hash_expiration())
                .min()
        });
        let version = self
            .watches
            .entry(Bytes::from(key))
            .or_insert_with(|| Version {
                revision: 0,
                last_key_change: 0,
                observed_at: now,
                life: Weak::new(),
                expired: Vec::new(),
            });
        version.observed_at = version.observed_at.max(now);
        let life = version.life.upgrade().unwrap_or_else(|| {
            let life = Arc::new(());
            version.life = Arc::downgrade(&life);
            life
        });
        let expired = expired.then(|| {
            self.expired_watch_keys.insert(Bytes::from(key));
            version.expired.retain(|(life, _)| life.strong_count() > 0);
            let life = Arc::new(());
            version
                .expired
                .push((Arc::downgrade(&life), Expired::Present));
            life
        });
        Watch {
            revision: version.revision,
            expires,
            _life: life,
            expired,
        }
    }
    pub(crate) fn watch_dirty(&self, key: &[u8], watch: &Watch, now: i64) -> bool {
        (watch.expired.is_none() && watch.expires.is_some_and(|expiry| expiry <= now))
            || self.watch_changed(key, watch)
    }
    /// Queue admission observes published modifications, not merely a deadline
    /// passing. EXEC separately checks logical expiration with watch_dirty.
    pub(crate) fn watch_changed(&self, key: &[u8], watch: &Watch) -> bool {
        if let Some(life) = &watch.expired {
            return self.watches.get(key).is_none_or(|version| {
                version
                    .expired
                    .iter()
                    .find(|(observer, _)| observer.as_ptr() == Arc::as_ptr(life))
                    .is_none_or(|(_, state)| *state == Expired::Dirty)
            });
        }
        // Reaping can remove an expired entry without changing its version.
        // Observers registered after expiration were handled separately above.
        (watch.expires.is_some() && !self.entries.contains_key(key))
            || self
                .watches
                .get(key)
                .is_none_or(|v| v.revision != watch.revision)
    }
    /// Ordinary changes detach every WATCH registration for that client.
    /// FLUSH only dirties it; its revisions do not advance last_key_change.
    pub(crate) fn watch_detached(&self, key: &[u8], watch: &Watch) -> bool {
        self.watch_changed(key, watch)
            && self.watches.get(key).is_none_or(|version| {
                version.last_key_change > watch.revision || version.revision == watch.revision
            })
    }
    pub(super) fn capture_flush_watches(&self) -> Vec<(Bytes, u64, u64)> {
        self.watches
            .iter()
            .filter(|(key, _)| self.entries.contains_key(*key))
            .map(|(key, version)| (key.clone(), version.last_key_change, version.revision))
            .collect()
    }
    pub(super) fn retain_flush_watches(&mut self, before: Vec<(Bytes, u64, u64)>) {
        for (key, last_key_change, revision) in before {
            if let Some(version) = self.watches.get_mut(&key) {
                version.last_key_change = last_key_change;
                // Expired-at-WATCH observers ignore revision changes. Earlier
                // observers still need to distinguish this FLUSH from reaping.
                if version.revision == revision {
                    version.revision = revision.checked_add(1).expect("WATCH revision exhausted");
                }
            }
        }
    }
    pub(super) fn touch_watch(&mut self, key: &[u8]) {
        self.record_change(key);
        if let Some(version) = self.watches.get_mut(key) {
            version.expired.retain(|(life, _)| life.strong_count() > 0);
            for (_, state) in &mut version.expired {
                if *state == Expired::Deleted {
                    *state = Expired::Dirty;
                }
            }
            version.revision = version
                .revision
                .checked_add(1)
                .expect("WATCH revision exhausted");
            version.last_key_change = version.revision;
        }
    }
    pub(super) fn touch_watch_deletion(&mut self, key: &[u8]) {
        self.record_change(key);
        let Some(entry) = self.entries.get(key) else {
            return;
        };
        if let Some(version) = self.watches.get_mut(key) {
            version.expired.retain(|(life, _)| life.strong_count() > 0);
            for (_, state) in &mut version.expired {
                *state = match state {
                    Expired::Present | Expired::Deleted => Expired::Deleted,
                    Expired::Dirty => Expired::Dirty,
                };
            }
        }
        if self.watches.get(key).is_some_and(|version| {
            entry
                .expires_at_ms
                .is_some_and(|expiry| expiry <= version.observed_at)
        }) {
            // Earlier watchers already fail their captured expiration check;
            // watchers registered after expiration observed an absent key.
            return;
        }
        if let Some(version) = self.watches.get_mut(key) {
            version.revision = version
                .revision
                .checked_add(1)
                .expect("WATCH revision exhausted");
            version.last_key_change = version.revision;
        }
    }
    pub(super) fn prune_watches(&mut self) {
        self.watches.retain(|_, v| v.life.strong_count() > 0);
        self.expired_watch_keys.retain(|key| {
            self.watches.get(key).is_some_and(|version| {
                version
                    .expired
                    .iter()
                    .any(|(life, _)| life.strong_count() > 0)
            })
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn flush_retains_registrations_without_erasing_earlier_key_changes() {
        for command in [b"FLUSHDB".as_slice(), b"FLUSHALL"] {
            let mut engine = Engine::new(1024 * 1024);
            engine.execute(&[b"SET", b"key", b"value"], 0, |_| true);
            let older = engine.watch(b"key", 0);
            engine.execute(&[b"SET", b"key", b"value"], 1, |_| true);
            let newer = engine.watch(b"key", 1);
            engine.execute(&[command], 2, |_| true);
            assert!(engine.watch_changed(b"key", &older));
            assert!(engine.watch_detached(b"key", &older));
            assert!(engine.watch_changed(b"key", &newer));
            assert!(!engine.watch_detached(b"key", &newer));
            engine.execute(&[b"SET", b"key", b"again"], 3, |_| true);
            assert!(engine.watch_detached(b"key", &newer));
        }
    }
    #[test]
    fn flush_watch_reason_rolls_back_and_preserves_expired_observers() {
        let mut engine = Engine::new(1024 * 1024);
        engine.execute(&[b"SET", b"key", b"value", b"PX", b"10"], 0, |_| true);
        let before = engine.watch(b"key", 1);
        assert!(engine
            .transact(
                |staged, submit| {
                    staged.execute(&[b"FLUSHDB"], 2, submit);
                    assert!(staged.watch_changed(b"key", &before));
                    assert!(!staged.watch_detached(b"key", &before));
                    vec![]
                },
                |_| false
            )
            .is_err());
        assert!(!engine.watch_changed(b"key", &before));
        let after = engine.watch_without_expiring(b"key", 11);
        engine.execute(&[b"FLUSHDB"], 12, |_| true);
        assert!(engine.watch_changed(b"key", &before));
        assert!(!engine.watch_detached(b"key", &before));
        assert!(!engine.watch_changed(b"key", &after));
    }
    #[test]
    fn queue_invalidation_requires_a_change_while_exec_also_checks_expiration() {
        let mut engine = Engine::new(1024 * 1024);
        engine.execute(&[b"SET", b"key", b"value", b"PX", b"10"], 0, |_| true);
        let watch = engine.watch(b"key", 1);
        assert!(!engine.watch_changed(b"key", &watch));
        assert!(engine.watch_dirty(b"key", &watch, 11));
        // Merely inspecting an elapsed deadline must not drop later queued commands.
        assert!(!engine.watch_changed(b"key", &watch));
        let already_expired = engine.watch_without_expiring(b"key", 11);
        engine.reap(11);
        assert!(engine.watch_changed(b"key", &watch));
        assert!(!engine.watch_changed(b"key", &already_expired));
        engine.execute(&[b"SET", b"key", b"again"], 12, |_| true);
        assert!(engine.watch_changed(b"key", &already_expired));
    }
    #[test]
    fn aba_and_same_value_writes_invalidate_but_rejected_admission_does_not() {
        let mut e = Engine::new(1024 * 1024);
        e.execute(&[b"SET", b"k", b"old"], 0, |_| true);
        let first = e.watch(b"k", 0);
        e.execute(&[b"SET", b"k", b"old"], 1, |_| false);
        assert!(!e.watch_dirty(b"k", &first, 1));
        e.execute(&[b"SET", b"k", b"old"], 1, |_| true);
        assert!(e.watch_dirty(b"k", &first, 1));
        let second = e.watch(b"k", 1);
        e.execute(&[b"SET", b"k", b"new"], 2, |_| true);
        e.execute(&[b"SET", b"k", b"old"], 2, |_| true);
        assert!(e.watch_dirty(b"k", &second, 2));
    }
    #[test]
    fn expiry_after_watch_aborts_but_already_expired_keys_and_reaping_do_not() {
        let mut e = Engine::new(1024 * 1024);
        e.execute(&[b"SET", b"k", b"v", b"PX", b"10"], 0, |_| true);
        let before = e.watch(b"k", 1);
        let after = e.watch(b"k", 11);
        e.execute(&[b"SORT", b"missing", b"STORE", b"k"], 11, |_| true);
        e.reap(11);
        assert!(e.watch_dirty(b"k", &before, 11));
        assert!(!e.watch_dirty(b"k", &after, 11));
        drop(before);
        drop(after);
        e.prune_watches();
        assert!(e.watches.is_empty());
    }
    #[test]
    fn expired_observer_state_rolls_back_and_tracks_recreation() {
        let mut e = Engine::new(1024 * 1024);
        e.execute(&[b"SET", b"k", b"v", b"PX", b"10"], 0, |_| true);
        let observer = e.watch_without_expiring(b"k", 11);
        for accepted in [false, true] {
            let result = e.transact(
                |staged, submit| vec![staged.execute(&[b"SET", b"k", b"new"], 12, submit)],
                |_| accepted,
            );
            assert_eq!(result.is_ok(), accepted);
            assert_eq!(e.watch_dirty(b"k", &observer, 12), accepted);
        }
    }
    #[test]
    fn expired_busy_observer_ignores_frozen_time_overwrite_until_deletion() {
        let mut e = Engine::new(1024 * 1024);
        e.execute(&[b"SET", b"k", b"v", b"PX", b"10"], 0, |_| true);
        let observer = e.watch_without_expiring(b"k", 11);
        // The active Lua script still sees the key as unexpired.
        e.execute(&[b"SET", b"k", b"new"], 0, |_| true);
        assert!(!e.watch_dirty(b"k", &observer, 12));
        e.execute(&[b"DEL", b"k"], 12, |_| true);
        assert!(!e.watch_dirty(b"k", &observer, 12));
        e.execute(&[b"SET", b"k", b"again"], 12, |_| true);
        assert!(e.watch_dirty(b"k", &observer, 12));
    }
    #[test]
    fn speculative_versions_publish_only_after_transaction_admission() {
        let mut e = Engine::new(1024 * 1024);
        let token = e.watch(b"k", 0);
        for accepted in [false, true] {
            let result = e.transact(
                |staged, submit| vec![staged.execute(&[b"SET", b"k", b"v"], 1, submit)],
                |_| accepted,
            );
            assert_eq!(result.is_ok(), accepted);
            assert_eq!(e.watch_dirty(b"k", &token, 1), accepted);
        }
    }
}
