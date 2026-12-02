//! Redis's packed access clock and resident-only metadata.
#![allow(dead_code)]
const LRU_MAX: u32 = (1 << 24) - 1;
const LFU_INITIAL: u8 = 5;

#[derive(Clone, Copy, Debug)]
pub(super) enum Policy {
    Lru,
    Lfu { log_factor: u32, decay_minutes: u32 },
}

/// Like Redis's object field, these 24 bits are interpreted by the active
/// policy; switching policies does not rewrite existing objects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Access(u32);

/// Runtime metadata stays beside the value, outside persistence mutations.
/// Cloning a resident entry gives transaction undo an independent access clock.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Resident {
    pub entry: super::Entry,
    pub access: std::cell::Cell<Access>,
}
impl Resident {
    /// In-place writes bypass transactional lookup; their caller guarantees
    /// that no undo scope is active and that execution will not fall back.
    pub(super) fn touch_in_place(&self, policy: Policy, now: i64, no_touch: bool) {
        if no_touch {
            return;
        }
        let mut access = self.access.get();
        access.touch(policy, now, sample(policy));
        self.access.set(access);
    }
}
fn sample(policy: Policy) -> f64 {
    if matches!(policy, Policy::Lfu { .. }) {
        crate::random::Random::new().below(1 << 31) as f64 / 2_147_483_647.0
    } else {
        0.0
    }
}
impl std::ops::Deref for Resident {
    type Target = super::Entry;
    fn deref(&self) -> &Self::Target {
        &self.entry
    }
}
impl std::ops::DerefMut for Resident {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.entry
    }
}

impl super::Engine {
    pub(crate) fn access_checkpoint(&self, key: &[u8]) -> Option<Access> {
        self.entries.get(key).map(|entry| entry.access.get())
    }
    pub(crate) fn restore_access(&self, key: &[u8], checkpoint: Option<Access>) {
        if let (Some(entry), Some(access)) = (self.entries.get(key), checkpoint) {
            entry.access.set(access);
        }
    }
    pub(crate) fn set_access_time(&mut self, now: i64) {
        self.access_time = now;
    }
    pub(super) fn store_entry(&mut self, key: super::Bytes, entry: super::Entry) {
        match self.entries.entry(key) {
            std::collections::hash_map::Entry::Occupied(mut slot) => {
                let resident = slot.get_mut();
                if resident
                    .expires_at_ms
                    .is_some_and(|deadline| deadline <= self.access_time)
                {
                    resident
                        .access
                        .set(Access::new(self.access_policy, self.access_time));
                }
                resident.entry = entry;
            }
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(Resident {
                    entry,
                    access: std::cell::Cell::new(Access::new(self.access_policy, self.access_time)),
                });
            }
        }
    }

    /// Explicit user lookups can touch metadata; routing, WATCH and background
    /// maintenance must continue to use the non-touching `get` path.
    pub(super) fn lookup_access(
        &self,
        key: &[u8],
        now: i64,
        touch: bool,
        sample: f64,
    ) -> Option<&super::Entry> {
        let (stored_key, resident) = self.entries.get_key_value(key)?;
        if !self.entry_visible(&resident.entry, now) {
            return None;
        }
        if touch {
            if let Some(undo) = &self.undo {
                undo.record_access(stored_key, resident);
            }
            let mut access = resident.access.get();
            access.touch(self.access_policy, now, sample);
            resident.access.set(access);
        }
        Some(&resident.entry)
    }
    pub(crate) fn lookup_key(&self, key: &[u8], now: i64) -> Option<&super::Entry> {
        self.lookup_access(
            key,
            now,
            !self.access_no_touch,
            if self.access_no_touch {
                0.0
            } else {
                sample(self.access_policy)
            },
        )
    }
}
impl Access {
    pub(super) fn new(policy: Policy, now_ms: i64) -> Self {
        match policy {
            Policy::Lru => Self(Self::lru_clock(now_ms)),
            Policy::Lfu { .. } => Self::with_frequency(now_ms, LFU_INITIAL),
        }
    }
    pub(super) fn restored(
        policy: Policy,
        now_ms: i64,
        idle: Option<i64>,
        frequency: Option<u8>,
    ) -> Self {
        match policy {
            Policy::Lfu { .. } => frequency.map_or_else(
                || Self::new(policy, now_ms),
                |n| Self::with_frequency(now_ms, n),
            ),
            Policy::Lru => {
                let Some(idle) = idle else {
                    return Self::new(policy, now_ms);
                };
                // Match native signed scaling and assignment to a 24-bit field.
                let scaled = idle.wrapping_mul(1000) / 1000;
                let mut clock = i64::from(Self::lru_clock(now_ms)).wrapping_sub(scaled);
                if clock < 0 {
                    clock = clock.wrapping_add(i64::from(LRU_MAX));
                }
                Self(clock as u32 & LRU_MAX)
            }
        }
    }

    fn lru_clock(now_ms: i64) -> u32 {
        (now_ms / 1000) as u32 & LRU_MAX
    }
    fn lfu_clock(now_ms: i64) -> u32 {
        (now_ms / 60_000) as u32 & 65535
    }
    pub(super) fn with_frequency(now_ms: i64, frequency: u8) -> Self {
        Self((Self::lfu_clock(now_ms) << 8) | u32::from(frequency))
    }
    pub(super) fn idle_seconds(self, now_ms: i64) -> u32 {
        let now = Self::lru_clock(now_ms);
        if now >= self.0 {
            now - self.0
        } else {
            now + LRU_MAX - self.0
        }
    }
    pub(super) fn frequency(self, now_ms: i64, decay_minutes: u32) -> u8 {
        let then = self.0 >> 8;
        let now = Self::lfu_clock(now_ms);
        // Redis subtracts the maximum clock value, not the modulus, on wrap.
        let elapsed = if now >= then {
            now - then
        } else {
            65535 - then + now
        };
        let decay = if decay_minutes == 0 {
            0
        } else {
            elapsed / decay_minutes
        };
        (self.0 & 255).saturating_sub(decay) as u8
    }
    /// The caller supplies an independent uniform sample in [0, 1], matching
    /// Redis's rand()/RAND_MAX boundary. Inspecting frequency never stores decay.
    pub(super) fn touch(&mut self, policy: Policy, now_ms: i64, sample: f64) {
        match policy {
            Policy::Lru => self.0 = Self::lru_clock(now_ms),
            Policy::Lfu {
                log_factor,
                decay_minutes,
            } => {
                let mut count = self.frequency(now_ms, decay_minutes);
                let base = f64::from(count.saturating_sub(LFU_INITIAL));
                let probability = 1.0 / (base * f64::from(log_factor) + 1.0);
                if count != 255 && sample < probability {
                    count += 1;
                }
                *self = Self::with_frequency(now_ms, count);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{engine::Engine, protocol::Reply};

    #[test]
    fn hash_and_collection_scan_access_matches_native_including_errors() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("access-metadata-fixtures.json")).unwrap();
        let decode = |value: &serde_json::Value| {
            value
                .as_str()
                .unwrap()
                .as_bytes()
                .chunks_exact(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect::<Vec<_>>()
        };
        for case in fixture["cases"].as_array().unwrap() {
            let args: Vec<_> = case["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(decode)
                .collect();
            // Encoding fixtures remain for their pending implementation.
            if args[0] == b"OBJECT"
                && ![b"IDLETIME".as_slice(), b"FREQ", b"REFCOUNT"].contains(&args[1].as_slice())
            {
                continue;
            }
            if !case["kind"].as_str().unwrap().starts_with("sort_")
                && case["kind"] != "geo"
                && case["kind"] != "hll"
                && case["kind"] != "hash"
                && case["kind"] != "list"
                && case["kind"] != "set"
                && case["kind"] != "zset"
                && case["kind"] != "list_many"
                && case["kind"] != "zset_many"
                && ![
                    b"OBJECT".as_slice(),
                    b"HEXPIRE",
                    b"HPEXPIRE",
                    b"HEXPIREAT",
                    b"HPEXPIREAT",
                    b"HTTL",
                    b"HPTTL",
                    b"HEXPIRETIME",
                    b"HPEXPIRETIME",
                    b"HPERSIST",
                    b"HGETEX",
                    b"HSETEX",
                    b"HGET".as_slice(),
                    b"SSCAN",
                    b"ZSCAN",
                    b"GETDEL",
                    b"GETSET",
                    b"SETNX",
                    b"MSETNX",
                    b"MSET",
                    b"SETRANGE",
                    b"SET",
                    b"SETEX",
                    b"PSETEX",
                    b"GETEX",
                    b"INCR",
                    b"INCRBY",
                    b"DECR",
                    b"DECRBY",
                    b"APPEND",
                    b"INCRBYFLOAT",
                    b"GETBIT",
                    b"SETBIT",
                    b"BITCOUNT",
                    b"BITPOS",
                    b"BITFIELD",
                    b"BITFIELD_RO",
                    b"BITOP",
                    b"EXPIRE",
                    b"PEXPIREAT",
                    b"PERSIST",
                    b"RENAME",
                    b"RENAMENX",
                    b"COPY",
                    b"RESTORE",
                    b"LCS",
                    b"PFADD",
                    b"PFCOUNT",
                    b"PFDEBUG",
                ]
                .contains(&args[0].as_slice())
            {
                continue;
            }
            let mut engine = Engine::new(1 << 20);
            let lfu = case["policy"] == "allkeys-lfu";
            engine.access_policy = if lfu {
                Policy::Lfu {
                    log_factor: 0,
                    decay_minutes: 0,
                }
            } else {
                Policy::Lru
            };
            for command in std::iter::once(&case["setup"])
                .chain(case["extra_setup"].as_array().into_iter().flatten())
            {
                let setup: Vec<_> = command.as_array().unwrap().iter().map(decode).collect();
                let reply = engine.execute(
                    &setup.iter().map(Vec::as_slice).collect::<Vec<_>>(),
                    0,
                    |_| true,
                );
                assert!(
                    !matches!(reply, Reply::Error(_) | Reply::OwnedError(_)),
                    "fixture setup failed: {case:?}: {reply:?}"
                );
            }
            if lfu {
                engine
                    .entries
                    .get(b"key".as_slice())
                    .unwrap()
                    .access
                    .set(Access::with_frequency(0, 100));
            }
            if let Some(initial) = case["destination_before"].as_u64() {
                engine
                    .entries
                    .get(b"dest".as_slice())
                    .unwrap()
                    .access
                    .set(if lfu {
                        Access::with_frequency(1_000_000, initial as u8)
                    } else {
                        Access::new(Policy::Lru, 1_000_000 - initial as i64 * 1000)
                    });
            }
            engine.access_no_touch = case["no_touch"].as_bool().unwrap();
            let reply = engine.execute(
                &args.iter().map(Vec::as_slice).collect::<Vec<_>>(),
                1_000_000,
                |_| true,
            );
            if let Some(error) = case["reply"]
                .get("error")
                .and_then(serde_json::Value::as_str)
            {
                let mut wire = Vec::new();
                reply.encode(&mut wire);
                assert_eq!(wire, format!("-{error}\r\n").as_bytes(), "{args:?}");
            }
            if args[0] == b"OBJECT" {
                if let Some(expected) = case["reply"].as_i64() {
                    let Reply::Integer(actual) = reply else {
                        panic!("expected OBJECT integer: {reply:?}")
                    };
                    assert!(
                        actual.abs_diff(expected) <= if args[1] == b"IDLETIME" { 2 } else { 0 },
                        "{case:?}"
                    );
                }
            }
            if case["reply"].is_null() {
                assert_eq!(reply, Reply::Bulk(None), "{args:?}");
            }
            if let Some(expected) = case["destination"].as_u64() {
                let access = engine.entries.get(b"dest".as_slice()).unwrap().access.get();
                let actual = if lfu {
                    u32::from(access.frequency(1_000_000, 0))
                } else {
                    access.idle_seconds(1_000_000)
                };
                assert_eq!(u64::from(actual), expected, "{case:?}");
            }
            if case["after"].is_null() {
                assert!(!engine.entries.contains_key(b"key".as_slice()));
                continue;
            }
            let access = engine.entries.get(b"key".as_slice()).unwrap().access.get();
            let actual = if lfu {
                u32::from(access.frequency(1_000_000, 0))
            } else {
                access.idle_seconds(1_000_000)
            };
            assert!(
                u64::from(actual).abs_diff(case["after"].as_u64().unwrap())
                    <= if lfu { 0 } else { 2 },
                "{case:?}: {actual}"
            );
        }
    }

    #[test]
    fn hash_write_admission_failure_does_not_count_retries() {
        for fast in [false, true] {
            let mut engine = Engine::new(1 << 20);
            engine.access_policy = Policy::Lfu {
                log_factor: 0,
                decay_minutes: 0,
            };
            engine.execute(&[b"HSET", b"key", b"field", b"value"], 0, |_| true);
            let initial = engine.entries.get(b"key".as_slice()).unwrap().clone();
            let args: &[&[u8]] = &[b"HSET", b"key", b"field", b"changed"];
            let (mut full, _receiver) = crate::server::channel_with_limit(0, false, 1);
            let reply = if fast {
                engine
                    .execute_collection_in_place(args, 60_000, &mut full)
                    .unwrap()
            } else {
                engine.execute(args, 60_000, |_| false)
            };
            assert!(matches!(reply, Reply::Error(_)));
            assert_eq!(engine.entries.get(b"key".as_slice()).unwrap(), &initial);
            let (mut available, _receiver) = crate::server::channel(0);
            let reply = if fast {
                engine
                    .execute_collection_in_place(args, 60_000, &mut available)
                    .unwrap()
            } else {
                engine.execute(args, 60_000, |_| true)
            };
            assert_eq!(reply, Reply::Integer(0));
            assert_eq!(
                engine
                    .entries
                    .get(b"key".as_slice())
                    .unwrap()
                    .access
                    .get()
                    .frequency(60_000, 0),
                6
            );
        }
    }

    #[test]
    fn field_expiry_admission_restores_hash_metadata() {
        let cases: &[&[&[u8]]] = &[
            &[b"HEXPIRE", b"key", b"20", b"FIELDS", b"1", b"field"],
            &[b"HPEXPIREAT", b"key", b"0", b"FIELDS", b"1", b"field"],
            &[b"HPERSIST", b"key", b"FIELDS", b"1", b"field"],
            &[b"HGETEX", b"key", b"PERSIST", b"FIELDS", b"1", b"field"],
            &[b"HSETEX", b"key", b"FIELDS", b"1", b"field", b"new"],
        ];
        for args in cases {
            let mut engine = Engine::new(1 << 20);
            engine.access_policy = Policy::Lfu {
                log_factor: 0,
                decay_minutes: 0,
            };
            engine.execute(
                &[
                    b"HSETEX", b"key", b"PX", b"10000", b"FIELDS", b"1", b"field", b"old",
                ],
                0,
                |_| true,
            );
            let original = engine.entries.clone();
            assert!(
                matches!(engine.execute(args, 1000, |_| false), Reply::Error(_)),
                "{args:?}"
            );
            assert_eq!(engine.entries, original, "{args:?}");
            assert!(
                !matches!(engine.execute(args, 1000, |_| true), Reply::Error(_)),
                "{args:?}"
            );
            assert_eq!(
                engine
                    .access_checkpoint(b"key")
                    .map(|a| a.frequency(1000, 0)),
                if args[0] == b"HPEXPIREAT" {
                    None
                } else {
                    Some(6)
                },
                "{args:?}"
            );
        }
    }

    #[test]
    fn sort_store_restores_dynamic_pattern_access_on_rejection() {
        for hash in [false, true] {
            for same_source in [false, true] {
                let mut engine = Engine::new(1 << 20);
                engine.access_policy = Policy::Lfu {
                    log_factor: 0,
                    decay_minutes: 0,
                };
                engine.execute(&[b"RPUSH", b"key", b"dest", b"dest"], 0, |_| true);
                if hash {
                    engine.execute(&[b"HSET", b"dest", b"field", b"2"], 0, |_| true);
                } else {
                    engine.execute(&[b"SET", b"dest", b"2"], 0, |_| true);
                }
                let pattern: &[u8] = if hash { b"*->field" } else { b"*" };
                let target: &[u8] = if same_source { b"key" } else { b"dest" };
                let args: &[&[u8]] = &[
                    b"SORT", b"key", b"BY", pattern, b"GET", pattern, b"STORE", target,
                ];
                let original = engine.entries.clone();
                assert!(matches!(
                    engine.execute(args, 1000, |_| false),
                    Reply::Error(_)
                ));
                assert_eq!(engine.entries, original);
                assert!(engine
                    .transact(|e, submit| vec![e.execute(args, 1000, submit)], |_| false)
                    .is_err());
                assert_eq!(engine.entries, original);
                assert_eq!(engine.execute(args, 1000, |_| true), Reply::Integer(2));
                assert_eq!(
                    engine.access_checkpoint(b"key").unwrap().frequency(1000, 0),
                    if same_source { 7 } else { 6 }
                );
                assert_eq!(
                    engine
                        .access_checkpoint(b"dest")
                        .unwrap()
                        .frequency(1000, 0),
                    if same_source { 9 } else { 10 }
                );
            }
        }
    }

    #[test]
    fn geo_store_admission_restores_overlapping_source_metadata() {
        type Case<'a> = (&'a [&'a [u8]], Option<u8>, u8);
        let cases: &[Case<'_>] = &[
            (
                &[
                    b"GEOSEARCHSTORE",
                    b"key",
                    b"key",
                    b"FROMMEMBER",
                    b"value",
                    b"BYRADIUS",
                    b"100",
                    b"km",
                ],
                Some(7),
                5,
            ),
            (
                &[
                    b"GEOSEARCHSTORE",
                    b"dest",
                    b"key",
                    b"FROMMEMBER",
                    b"value",
                    b"BYRADIUS",
                    b"100",
                    b"km",
                ],
                Some(6),
                6,
            ),
            (
                &[
                    b"GEORADIUS",
                    b"key",
                    b"13.36",
                    b"38.11",
                    b"100",
                    b"km",
                    b"STORE",
                    b"key",
                ],
                Some(7),
                5,
            ),
            (
                &[
                    b"GEORADIUSBYMEMBER",
                    b"key",
                    b"value",
                    b"100",
                    b"km",
                    b"STOREDIST",
                    b"dest",
                ],
                Some(6),
                6,
            ),
            (
                &[
                    b"GEOSEARCHSTORE",
                    b"key",
                    b"missing",
                    b"FROMLONLAT",
                    b"0",
                    b"0",
                    b"BYRADIUS",
                    b"1",
                    b"km",
                ],
                None,
                5,
            ),
        ];
        for (args, source_count, dest_count) in cases {
            let mut engine = Engine::new(1 << 20);
            engine.access_policy = Policy::Lfu {
                log_factor: 0,
                decay_minutes: 0,
            };
            for key in [b"key".as_slice(), b"dest"] {
                engine.execute(&[b"GEOADD", key, b"13.36", b"38.11", b"value"], 0, |_| true);
            }
            let original = engine.entries.clone();
            assert!(
                matches!(engine.execute(args, 1000, |_| false), Reply::Error(_)),
                "{args:?}"
            );
            assert_eq!(engine.entries, original, "{args:?}");
            assert!(
                matches!(engine.execute(args, 1000, |_| true), Reply::Integer(_)),
                "{args:?}"
            );
            assert_eq!(
                engine
                    .access_checkpoint(b"key")
                    .map(|a| a.frequency(1000, 0)),
                *source_count,
                "{args:?}"
            );
            assert_eq!(
                engine
                    .access_checkpoint(b"dest")
                    .unwrap()
                    .frequency(1000, 0),
                *dest_count,
                "{args:?}"
            );
        }
    }

    #[test]
    fn hll_admission_retries_restore_lookup_metadata() {
        let cases: &[(&[&[u8]], u8, u8)] = &[
            (&[b"PFADD", b"key", b"new"], 6, 5),
            (&[b"PFCOUNT", b"key"], 6, 5),
            (&[b"PFMERGE", b"key", b"key"], 8, 5),
            (&[b"PFMERGE", b"dest", b"key", b"key"], 7, 7),
            (&[b"PFDEBUG", b"TODENSE", b"key"], 6, 5),
        ];
        for (args, key_count, dest_count) in cases {
            let mut engine = Engine::new(1 << 20);
            engine.access_policy = Policy::Lfu {
                log_factor: 0,
                decay_minutes: 0,
            };
            for key in [b"key".as_slice(), b"dest"] {
                engine.execute(&[b"PFADD", key, b"one", b"two"], 0, |_| true);
            }
            let original = engine.entries.clone();
            assert!(
                matches!(engine.execute(args, 1000, |_| false), Reply::Error(_)),
                "{args:?}"
            );
            assert_eq!(engine.entries, original, "{args:?}");
            assert!(
                !matches!(engine.execute(args, 1000, |_| true), Reply::Error(_)),
                "{args:?}"
            );
            assert_eq!(
                engine.access_checkpoint(b"key").unwrap().frequency(1000, 0),
                *key_count,
                "{args:?}"
            );
            assert_eq!(
                engine
                    .access_checkpoint(b"dest")
                    .unwrap()
                    .frequency(1000, 0),
                *dest_count,
                "{args:?}"
            );
        }
    }

    #[test]
    fn restore_metadata_is_policy_specific_and_admitted_atomically() {
        for lfu in [false, true] {
            for frequency in [false, true] {
                let mut engine = Engine::new(1 << 20);
                engine.access_policy = if lfu {
                    Policy::Lfu {
                        log_factor: 0,
                        decay_minutes: 0,
                    }
                } else {
                    Policy::Lru
                };
                engine.execute(&[b"SET", b"key", b"value"], 0, |_| true);
                let Reply::Bulk(Some(payload)) = engine.execute(&[b"DUMP", b"key"], 0, |_| true)
                else {
                    panic!("expected dump")
                };
                engine
                    .entries
                    .get(b"key".as_slice())
                    .unwrap()
                    .access
                    .set(Access::restored(
                        engine.access_policy,
                        1_000_000,
                        Some(1000),
                        Some(77),
                    ));
                let args: &[&[u8]] = &[
                    b"RESTORE",
                    b"key",
                    b"0",
                    &payload,
                    b"REPLACE",
                    if frequency { b"FREQ" } else { b"IDLETIME" },
                    if frequency { b"42" } else { b"100" },
                ];
                let original = engine.entries.clone();
                assert!(matches!(
                    engine.execute(args, 1_000_000, |_| false),
                    Reply::Error(_)
                ));
                assert_eq!(engine.entries, original);
                assert!(engine
                    .transact(
                        |e, submit| vec![e.execute(args, 1_000_000, submit)],
                        |_| false
                    )
                    .is_err());
                assert_eq!(engine.entries, original);
                assert_eq!(
                    engine.execute(args, 1_000_000, |_| true),
                    Reply::Simple("OK")
                );
                let access = engine.access_checkpoint(b"key").unwrap();
                if lfu {
                    assert_eq!(
                        access.frequency(1_000_000, 0),
                        if frequency { 42 } else { 5 }
                    );
                } else {
                    assert_eq!(
                        access.idle_seconds(1_000_000),
                        if frequency { 0 } else { 100 }
                    );
                }
            }
        }
    }

    #[test]
    fn key_transfer_resets_destination_access_only_after_admission() {
        for command in [b"RENAME".as_slice(), b"COPY"] {
            let mut engine = Engine::new(1 << 20);
            engine.access_policy = Policy::Lfu {
                log_factor: 0,
                decay_minutes: 0,
            };
            engine.execute(&[b"SET", b"key", b"source"], 0, |_| true);
            engine.execute(&[b"SET", b"dest", b"target"], 0, |_| true);
            engine
                .entries
                .get(b"dest".as_slice())
                .unwrap()
                .access
                .set(Access::with_frequency(0, 77));
            let args: Vec<&[u8]> = if command == b"COPY" {
                vec![command, b"key", b"dest", b"REPLACE"]
            } else {
                vec![command, b"key", b"dest"]
            };
            let original = engine.entries.clone();
            assert!(matches!(
                engine.execute(&args, 1000, |_| false),
                Reply::Error(_)
            ));
            assert_eq!(engine.entries, original);
            assert!(engine
                .transact(|e, submit| vec![e.execute(&args, 1000, submit)], |_| false)
                .is_err());
            assert_eq!(engine.entries, original);
            assert!(!matches!(
                engine.execute(&args, 1000, |_| true),
                Reply::Error(_)
            ));
            assert_eq!(
                engine
                    .access_checkpoint(b"dest")
                    .unwrap()
                    .frequency(1000, 0),
                5
            );
            assert_eq!(engine.snapshot(b"dest").unwrap().value.as_ref(), b"source");
            assert_eq!(
                engine
                    .access_checkpoint(b"key")
                    .map(|a| a.frequency(1000, 0)),
                if command == b"COPY" { Some(6) } else { None }
            );
        }
    }

    #[test]
    fn expiry_writes_restore_access_on_rejection() {
        let cases: &[&[&[u8]]] = &[
            &[b"EXPIRE", b"key", b"10"],
            &[b"PEXPIREAT", b"key", b"0"],
            &[b"PERSIST", b"key"],
        ];
        for args in cases {
            let mut engine = Engine::new(1 << 20);
            engine.access_policy = Policy::Lfu {
                log_factor: 0,
                decay_minutes: 0,
            };
            engine.execute(&[b"SET", b"key", b"value", b"PX", b"10000"], 0, |_| true);
            let original = engine.entries.clone();
            assert!(matches!(
                engine.execute(args, 1000, |_| false),
                Reply::Error(_)
            ));
            assert_eq!(engine.entries, original);
            assert_eq!(engine.execute(args, 1000, |_| true), Reply::Integer(1));
            assert_eq!(
                engine
                    .access_checkpoint(b"key")
                    .map(|a| a.frequency(1000, 0)),
                if args[0] == b"PEXPIREAT" {
                    None
                } else {
                    Some(6)
                }
            );
        }
    }

    #[test]
    fn bitmap_write_retries_restore_source_and_destination_metadata() {
        let cases: &[(&[&[u8]], Option<u8>)] = &[
            (&[b"SETBIT", b"key", b"0", b"1"], Some(6)),
            (&[b"BITFIELD", b"key", b"SET", b"u8", b"0", b"42"], Some(6)),
            (&[b"BITOP", b"OR", b"key", b"key", b"key"], Some(8)),
            (&[b"BITOP", b"OR", b"dest", b"key", b"key"], Some(7)),
            (&[b"BITOP", b"OR", b"key", b"missing"], None),
        ];
        for (args, expected) in cases {
            let mut engine = Engine::new(1 << 20);
            engine.access_policy = Policy::Lfu {
                log_factor: 0,
                decay_minutes: 0,
            };
            for key in [b"key".as_slice(), b"dest"] {
                engine.execute(&[b"SET", key, b"123"], 0, |_| true);
            }
            let original = engine.entries.clone();
            assert!(
                matches!(engine.execute(args, 1000, |_| false), Reply::Error(_)),
                "{args:?}"
            );
            assert_eq!(engine.entries, original, "{args:?}");
            assert!(
                !matches!(engine.execute(args, 1000, |_| true), Reply::Error(_)),
                "{args:?}"
            );
            assert_eq!(
                engine
                    .access_checkpoint(b"key")
                    .map(|a| a.frequency(1000, 0)),
                *expected,
                "{args:?}"
            );
            assert_eq!(
                engine
                    .access_checkpoint(b"dest")
                    .unwrap()
                    .frequency(1000, 0),
                if args[0] == b"BITOP" && args[2] == b"dest" {
                    6
                } else {
                    5
                }
            );
        }
    }

    #[test]
    fn mset_counts_duplicate_pairs_only_after_admission() {
        let mut engine = Engine::new(1 << 20);
        engine.access_policy = Policy::Lfu {
            log_factor: 0,
            decay_minutes: 0,
        };
        engine.execute(&[b"SET", b"key", b"old"], 0, |_| true);
        let args: &[&[u8]] = &[
            b"MSET", b"key", b"one", b"new", b"first", b"key", b"two", b"new", b"last",
        ];
        let original = engine.entries.clone();
        assert!(matches!(
            engine.execute(args, 1000, |_| false),
            Reply::Error(_)
        ));
        assert_eq!(engine.entries, original);
        assert_eq!(engine.execute(args, 1000, |_| true), Reply::Simple("OK"));
        assert_eq!(
            engine.access_checkpoint(b"key").unwrap().frequency(1000, 0),
            7
        );
        assert_eq!(
            engine.access_checkpoint(b"new").unwrap().frequency(1000, 0),
            6
        );
        assert_eq!(engine.snapshot(b"key").unwrap().value.as_ref(), b"two");
        assert_eq!(engine.snapshot(b"new").unwrap().value.as_ref(), b"last");
        let original = engine.entries.clone();
        let reply = engine.transact(|e, submit| vec![e.execute(args, 1000, submit)], |_| false);
        assert!(reply.is_err());
        assert_eq!(engine.entries, original);
    }

    #[test]
    fn numeric_writes_restore_access_before_admission_retry() {
        let cases: &[&[&[u8]]] = &[
            &[b"INCR", b"key"],
            &[b"DECR", b"key"],
            &[b"INCRBY", b"key", b"0"],
            &[b"DECRBY", b"key", b"2"],
            &[b"APPEND", b"key", b""],
            &[b"APPEND", b"key", b"4"],
            &[b"INCRBYFLOAT", b"key", b"0.5"],
            &[b"HINCRBYFLOAT", b"key", b"field", b"0.5"],
        ];
        for args in cases {
            let mut engine = Engine::new(1 << 20);
            engine.access_policy = Policy::Lfu {
                log_factor: 0,
                decay_minutes: 0,
            };
            let setup: &[&[u8]] = if args[0] == b"HINCRBYFLOAT" {
                &[b"HSET", b"key", b"field", b"123"]
            } else {
                &[b"SET", b"key", b"123"]
            };
            engine.execute(setup, 0, |_| true);
            let original = engine.entries.clone();
            assert!(
                matches!(engine.execute(args, 1000, |_| false), Reply::Error(_)),
                "{args:?}"
            );
            assert_eq!(engine.entries, original, "{args:?}");
            assert!(
                !matches!(engine.execute(args, 1000, |_| true), Reply::Error(_)),
                "{args:?}"
            );
            assert_eq!(
                engine.access_checkpoint(b"key").unwrap().frequency(1000, 0),
                6,
                "{args:?}"
            );
        }
    }

    #[test]
    fn string_replacement_access_rolls_back_on_rejected_admission() {
        let cases: &[(&[&[u8]], u8)] = &[
            (&[b"SET", b"key", b"replacement"], 1),
            (&[b"SET", b"key", b"replacement", b"GET"], 2),
            (&[b"SET", b"key", b"replacement", b"XX"], 1),
            (&[b"SETEX", b"key", b"10", b"replacement"], 1),
            (&[b"PSETEX", b"key", b"10000", b"replacement"], 1),
            (&[b"GETEX", b"key", b"PX", b"10000"], 1),
            (&[b"GETSET", b"key", b"replacement"], 2),
            (&[b"SETRANGE", b"key", b"1", b"x"], 1),
            (&[b"GETDEL", b"key"], 1),
        ];
        for (args, touches) in cases {
            let mut engine = Engine::new(1 << 20);
            engine.access_policy = Policy::Lfu {
                log_factor: 0,
                decay_minutes: 0,
            };
            engine.execute(&[b"SET", b"key", b"value"], 0, |_| true);
            let original = engine.entries.clone();
            assert!(matches!(
                engine.execute(args, 1000, |_| false),
                Reply::Error(_)
            ));
            assert_eq!(engine.entries, original);
            assert!(!matches!(
                engine.execute(args, 1000, |_| true),
                Reply::Error(_)
            ));
            if args[0] == b"GETDEL" {
                assert!(engine.access_checkpoint(b"key").is_none());
            } else {
                assert_eq!(
                    engine.access_checkpoint(b"key").unwrap().frequency(1000, 0),
                    5 + touches
                );
            }
        }
    }

    #[test]
    fn blocking_pop_access_is_retry_safe_and_matches_native_lookup_counts() {
        let cases: &[(&[&[u8]], bool, u8)] = &[
            (
                &[b"BLMOVE", b"key", b"key", b"RIGHT", b"LEFT", b"0"],
                false,
                3,
            ),
            (&[b"BRPOPLPUSH", b"key", b"key", b"0"], false, 3),
            (&[b"BLPOP", b"missing", b"key", b"later", b"0"], false, 1),
            (&[b"BRPOP", b"key", b"0"], false, 1),
            (
                &[b"BLMPOP", b"0", b"2", b"key", b"later", b"LEFT"],
                false,
                1,
            ),
            (&[b"BZPOPMIN", b"missing", b"key", b"later", b"0"], true, 2),
            (&[b"BZPOPMAX", b"key", b"0"], true, 2),
            (&[b"BZMPOP", b"0", b"2", b"key", b"later", b"MIN"], true, 2),
        ];
        for (args, sorted, touches) in cases {
            let mut engine = Engine::new(1 << 20);
            engine.access_policy = Policy::Lfu {
                log_factor: 0,
                decay_minutes: 0,
            };
            for key in [b"key".as_slice(), b"later"] {
                let setup: Vec<&[u8]> = if *sorted {
                    vec![b"ZADD", key, b"1", b"one", b"2", b"two"]
                } else {
                    vec![b"RPUSH", key, b"one", b"two"]
                };
                engine.execute(&setup, 0, |_| true);
            }
            let original = engine.entries.clone();
            assert!(
                matches!(engine.execute(args, 1000, |_| false), Reply::Error(_)),
                "{args:?}"
            );
            assert_eq!(engine.entries, original, "{args:?}");
            assert!(
                matches!(
                    engine.execute(args, 1000, |_| true),
                    Reply::Array(_) | Reply::Bulk(Some(_))
                ),
                "{args:?}"
            );
            assert_eq!(
                engine.access_checkpoint(b"key").unwrap().frequency(1000, 0),
                5 + touches,
                "{args:?}"
            );
            assert_eq!(
                engine
                    .access_checkpoint(b"later")
                    .unwrap()
                    .frequency(1000, 0),
                5
            );
        }
    }

    #[test]
    fn multi_pop_restores_metadata_before_retry_and_stops_at_first_candidate() {
        for sorted in [false, true] {
            let mut engine = Engine::new(1 << 20);
            engine.access_policy = Policy::Lfu {
                log_factor: 0,
                decay_minutes: 0,
            };
            for key in [b"key".as_slice(), b"later"] {
                let setup: Vec<&[u8]> = if sorted {
                    vec![b"ZADD", key, b"1", b"one", b"2", b"two"]
                } else {
                    vec![b"RPUSH", key, b"one", b"two"]
                };
                engine.execute(&setup, 0, |_| true);
            }
            let args: &[&[u8]] = &[
                if sorted { b"ZMPOP" } else { b"LMPOP" },
                b"3",
                b"missing",
                b"key",
                b"later",
                if sorted { b"MIN" } else { b"LEFT" },
            ];
            let original = engine.entries.clone();
            assert!(matches!(
                engine.execute(args, 1000, |_| false),
                Reply::Error(_)
            ));
            assert_eq!(engine.entries, original);
            assert!(matches!(
                engine.execute(args, 1000, |_| true),
                Reply::Array(_)
            ));
            assert_eq!(
                engine.access_checkpoint(b"key").unwrap().frequency(1000, 0),
                6
            );
            assert_eq!(
                engine
                    .access_checkpoint(b"later")
                    .unwrap()
                    .frequency(1000, 0),
                5
            );
        }
    }

    #[test]
    fn sorted_set_stores_restore_all_accesses_when_admission_fails() {
        let commands: &[&[&[u8]]] = &[
            &[b"ZUNIONSTORE", b"key", b"2", b"key", b"key"],
            &[b"ZINTERSTORE", b"key", b"2", b"key", b"key"],
            &[b"ZDIFFSTORE", b"key", b"2", b"key", b"missing"],
            &[b"ZRANGESTORE", b"key", b"key", b"0", b"-1"],
            &[b"ZUNIONSTORE", b"dest", b"2", b"key", b"dest"],
            &[b"ZRANGESTORE", b"dest", b"key", b"0", b"-1"],
            &[b"ZDIFFSTORE", b"dest", b"2", b"key", b"key"],
        ];
        for args in commands {
            let mut engine = Engine::new(1 << 20);
            engine.access_policy = Policy::Lfu {
                log_factor: 0,
                decay_minutes: 0,
            };
            engine.execute(&[b"ZADD", b"key", b"1", b"value"], 0, |_| true);
            engine.execute(&[b"ZADD", b"dest", b"2", b"value"], 0, |_| true);
            let original = engine.entries.clone();
            assert!(
                matches!(engine.execute(args, 1000, |_| false), Reply::Error(_)),
                "{args:?}"
            );
            assert_eq!(engine.entries, original, "{args:?}");
            assert!(
                matches!(engine.execute(args, 1000, |_| true), Reply::Integer(_)),
                "{args:?}"
            );
            let expected =
                if args[1] == b"key" && matches!(args[0], b"ZUNIONSTORE" | b"ZINTERSTORE") {
                    8
                } else if args[1] == b"key" || args[0] == b"ZDIFFSTORE" {
                    7
                } else {
                    6
                };
            assert_eq!(
                engine.access_checkpoint(b"key").unwrap().frequency(1000, 0),
                expected,
                "{args:?}"
            );
        }
    }

    #[test]
    fn sorted_set_access_counts_noops_but_not_rejected_admission() {
        for fast in [false, true] {
            let mut engine = Engine::new(1 << 20);
            engine.access_policy = Policy::Lfu {
                log_factor: 0,
                decay_minutes: 0,
            };
            engine.execute(&[b"ZADD", b"key", b"1", b"value"], 0, |_| true);
            let (mut sink, _receiver) = crate::server::channel(0);
            let no_op: &[&[u8]] = &[b"ZINCRBY", b"key", b"0", b"value"];
            let reply = if fast {
                engine
                    .execute_collection_in_place(no_op, 1000, &mut sink)
                    .unwrap()
            } else {
                engine.execute(no_op, 1000, |_| true)
            };
            assert_eq!(reply, Reply::Bulk(Some(b"1".to_vec())));
            assert_eq!(
                engine.access_checkpoint(b"key").unwrap().frequency(1000, 0),
                6
            );
            let original = engine.entries.clone();
            let args: &[&[u8]] = &[b"ZINCRBY", b"key", b"2", b"value"];
            let (mut full, _receiver) = crate::server::channel_with_limit(0, false, 1);
            let reply = if fast {
                engine
                    .execute_collection_in_place(args, 1000, &mut full)
                    .unwrap()
            } else {
                engine.execute(args, 1000, |_| false)
            };
            assert!(matches!(reply, Reply::Error(_)));
            assert_eq!(engine.entries, original);
            let reply = if fast {
                engine
                    .execute_collection_in_place(args, 1000, &mut sink)
                    .unwrap()
            } else {
                engine.execute(args, 1000, |_| true)
            };
            assert_eq!(reply, Reply::Bulk(Some(b"3".to_vec())));
            assert_eq!(
                engine.access_checkpoint(b"key").unwrap().frequency(1000, 0),
                7
            );
        }
    }

    #[test]
    fn set_fast_path_counts_noops_and_restores_rejected_mutations() {
        let mut engine = Engine::new(1 << 20);
        engine.access_policy = Policy::Lfu {
            log_factor: 0,
            decay_minutes: 0,
        };
        engine.execute(&[b"SADD", b"key", b"value", b"other"], 0, |_| true);
        let (mut sink, _receiver) = crate::server::channel(0);
        for args in [
            [b"SADD".as_slice(), b"key", b"value"],
            [b"SREM", b"key", b"missing"],
        ] {
            assert_eq!(
                engine.execute_collection_in_place(&args, 1000, &mut sink),
                Some(Reply::Integer(0))
            );
        }
        assert_eq!(
            engine.access_checkpoint(b"key").unwrap().frequency(1000, 0),
            7
        );
        let original = engine.entries.clone();
        let (mut full, _receiver) = crate::server::channel_with_limit(0, false, 1);
        assert!(matches!(
            engine.execute_collection_in_place(&[b"SADD", b"key", b"new"], 1000, &mut full),
            Some(Reply::Error(_))
        ));
        assert_eq!(engine.entries, original);
        assert!(matches!(
            engine.execute(&[b"SMOVE", b"key", b"dest", b"value"], 1000, |_| false),
            Reply::Error(_)
        ));
        assert_eq!(engine.entries, original);
        assert_eq!(
            engine.execute(&[b"SMOVE", b"key", b"dest", b"value"], 1000, |_| true),
            Reply::Integer(1)
        );
        assert_eq!(
            engine.access_checkpoint(b"key").unwrap().frequency(1000, 0),
            8
        );
        let before = engine.access_checkpoint(b"dest").unwrap();
        assert!(engine
            .execute_collection_in_place(&[b"SREM", b"dest", b"value"], 1000, &mut sink)
            .is_none());
        assert_eq!(engine.access_checkpoint(b"dest"), Some(before));
        let original = engine.entries.clone();
        let args: &[&[u8]] = &[b"SUNIONSTORE", b"key", b"key", b"key"];
        assert!(matches!(
            engine.execute(args, 1000, |_| false),
            Reply::Error(_)
        ));
        assert_eq!(engine.entries, original);
        assert_eq!(engine.execute(args, 1000, |_| true), Reply::Integer(1));
        // Two source lookups plus the destination overwrite lookup.
        assert_eq!(
            engine.access_checkpoint(b"key").unwrap().frequency(1000, 0),
            11
        );
    }

    #[test]
    fn list_fast_set_and_move_restore_access_on_rejected_admission() {
        for same_key in [false, true] {
            let mut engine = Engine::new(1 << 20);
            engine.access_policy = Policy::Lfu {
                log_factor: 0,
                decay_minutes: 0,
            };
            engine.execute(&[b"RPUSH", b"key", b"a", b"b"], 0, |_| true);
            engine.execute(&[b"RPUSH", b"dest", b"c"], 0, |_| true);
            let original = engine.entries.clone();
            let target = if same_key { b"key".as_slice() } else { b"dest" };
            let args: &[&[u8]] = &[b"LMOVE", b"key", target, b"RIGHT", b"LEFT"];
            assert!(matches!(
                engine.execute(args, 60_000, |_| false),
                Reply::Error(_)
            ));
            assert_eq!(engine.entries, original);
            assert_eq!(
                engine.execute(args, 60_000, |_| true),
                Reply::Bulk(Some(b"b".to_vec()))
            );
            assert_eq!(
                engine
                    .entries
                    .get(b"key".as_slice())
                    .unwrap()
                    .access
                    .get()
                    .frequency(60_000, 0),
                if same_key { 7 } else { 6 }
            );
            let original = engine.entries.clone();
            let (mut full, _receiver) = crate::server::channel_with_limit(0, false, 1);
            let args: &[&[u8]] = &[b"LSET", b"key", b"0", b"changed"];
            assert!(matches!(
                engine.execute_collection_in_place(args, 120_000, &mut full),
                Some(Reply::Error(_))
            ));
            assert_eq!(engine.entries, original);
            let (mut available, _receiver) = crate::server::channel(0);
            assert_eq!(
                engine.execute_collection_in_place(args, 120_000, &mut available),
                Some(Reply::Simple("OK"))
            );
            assert_eq!(
                engine
                    .entries
                    .get(b"key".as_slice())
                    .unwrap()
                    .access
                    .get()
                    .frequency(120_000, 0),
                if same_key { 8 } else { 7 }
            );
        }
    }

    #[test]
    fn string_read_and_inspection_access_matches_native() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("access-metadata-fixtures.json")).unwrap();
        let decode = |value: &serde_json::Value| {
            value
                .as_str()
                .unwrap()
                .as_bytes()
                .chunks_exact(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect::<Vec<_>>()
        };
        for case in fixture["cases"].as_array().unwrap() {
            let args: Vec<_> = case["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(decode)
                .collect();
            if case["kind"] != "string"
                || ![
                    b"GET".as_slice(),
                    b"MGET",
                    b"STRLEN",
                    b"GETRANGE",
                    b"DUMP",
                    b"EXISTS",
                    b"TYPE",
                    b"TTL",
                    b"PTTL",
                    b"EXPIRETIME",
                    b"PEXPIRETIME",
                    b"KEYS",
                    b"SCAN",
                    b"RANDOMKEY",
                    b"DBSIZE",
                ]
                .contains(&args[0].as_slice())
            {
                continue;
            }
            let mut engine = Engine::new(1 << 20);
            let lfu = case["policy"] == "allkeys-lfu";
            engine.access_policy = if lfu {
                Policy::Lfu {
                    log_factor: 0,
                    decay_minutes: 0,
                }
            } else {
                Policy::Lru
            };
            engine.execute(&[b"SET", b"key", b"123"], 0, |_| true);
            if lfu {
                engine
                    .entries
                    .get(b"key".as_slice())
                    .unwrap()
                    .access
                    .set(Access::with_frequency(0, 100));
            }
            engine.access_no_touch = case["no_touch"].as_bool().unwrap();
            let refs: Vec<_> = args.iter().map(Vec::as_slice).collect();
            engine.execute(&refs, 1_000_000, |_| panic!("read must not persist"));
            let access = engine.entries.get(b"key".as_slice()).unwrap().access.get();
            let actual = if lfu {
                u32::from(access.frequency(1_000_000, 0))
            } else {
                access.idle_seconds(1_000_000)
            };
            let expected = case["after"].as_u64().unwrap();
            assert!(
                u64::from(actual).abs_diff(expected) <= if lfu { 0 } else { 2 },
                "{case:?}: {actual}"
            );
        }
    }

    #[test]
    fn fast_get_and_multi_get_count_actual_lookups_once() {
        let mut engine = Engine::new(1 << 20);
        engine.access_policy = Policy::Lfu {
            log_factor: 0,
            decay_minutes: 0,
        };
        engine.execute(&[b"SET", b"key", b"value"], 0, |_| true);
        let mut output = Vec::new();
        engine.get_into(b"key", 1000, &mut output);
        assert_eq!(output, b"$5\r\nvalue\r\n");
        assert_eq!(
            engine
                .entries
                .get(b"key".as_slice())
                .unwrap()
                .access
                .get()
                .frequency(1000, 0),
            6
        );
        engine.execute(&[b"MGET", b"key", b"missing", b"key"], 1000, |_| true);
        assert_eq!(
            engine
                .entries
                .get(b"key".as_slice())
                .unwrap()
                .access
                .get()
                .frequency(1000, 0),
            8
        );
        engine.execute(&[b"HSET", b"hash", b"f", b"v"], 0, |_| true);
        output.clear();
        engine.get_into(b"hash", 1000, &mut output);
        assert!(output.starts_with(b"-WRONGTYPE"));
        assert_eq!(
            engine
                .entries
                .get(b"hash".as_slice())
                .unwrap()
                .access
                .get()
                .frequency(1000, 0),
            6
        );
    }

    #[test]
    fn rollback_handles_access_before_or_after_replacement_and_new_keys() {
        for read_first in [false, true] {
            let mut engine = Engine::new(1 << 20);
            engine.execute(&[b"SET", b"key", b"original"], 0, |_| true);
            let original = engine.entries.get(b"key".as_slice()).unwrap().clone();
            assert!(engine
                .transact_with_final_admission(
                    |staged, submit| {
                        if read_first {
                            staged.lookup_key(b"key", 10_000);
                        }
                        staged.execute(&[b"DEL", b"key"], 10_000, &mut *submit);
                        staged.execute(&[b"SET", b"key", b"replacement"], 10_000, &mut *submit);
                        staged.lookup_key(b"key", 20_000);
                        staged.execute(&[b"SET", b"new", b"new"], 10_000, submit);
                        staged.lookup_key(b"new", 20_000);
                        vec![]
                    },
                    |_| false
                )
                .is_err());
            assert_eq!(engine.entries.get(b"key".as_slice()).unwrap(), &original);
            assert!(!engine.entries.contains_key(b"new".as_slice()));
        }
    }

    #[test]
    fn resident_access_is_separate_from_values_watches_and_persistence() {
        let mut engine = Engine::new(1 << 20);
        engine.execute(&[b"SET", b"key", b"value"], 0, |_| true);
        let watch = engine.watch(b"key", 0);
        let snapshot = engine.snapshot(b"key");
        let used = engine.used;
        assert_eq!(
            engine
                .entries
                .get(b"key".as_slice())
                .unwrap()
                .access
                .get()
                .idle_seconds(10_000),
            10
        );
        assert!(engine.lookup_access(b"key", 10_000, false, 0.5).is_some());
        assert_eq!(
            engine
                .entries
                .get(b"key".as_slice())
                .unwrap()
                .access
                .get()
                .idle_seconds(10_000),
            10
        );
        assert!(engine.lookup_access(b"key", 10_000, true, 0.5).is_some());
        assert_eq!(
            engine
                .entries
                .get(b"key".as_slice())
                .unwrap()
                .access
                .get()
                .idle_seconds(10_000),
            0
        );
        assert_eq!(engine.snapshot(b"key"), snapshot);
        assert_eq!(engine.used, used);
        assert!(!engine.watch_dirty(b"key", &watch, 10_000));
        engine
            .transact(
                |staged, _submit| {
                    staged.lookup_access(b"key", 20_000, true, 0.5);
                    vec![]
                },
                |_| panic!("access-only transaction must not submit persistence mutations"),
            )
            .unwrap();
        assert_eq!(
            engine
                .entries
                .get(b"key".as_slice())
                .unwrap()
                .access
                .get()
                .idle_seconds(20_000),
            0
        );
    }

    #[test]
    fn rejected_transaction_restores_access_and_deletion_lifecycle() {
        let mut engine = Engine::new(1 << 20);
        engine.access_policy = Policy::Lfu {
            log_factor: 0,
            decay_minutes: 0,
        };
        engine.execute(&[b"SET", b"key", b"value"], 0, |_| true);
        let original = engine.entries.get(b"key".as_slice()).unwrap().clone();
        assert!(engine
            .transact_with_final_admission(
                |staged, submit| {
                    staged.lookup_access(b"key", 60_000, true, 0.5);
                    staged.execute(&[b"SET", b"key", b"changed"], 60_000, &mut *submit);
                    staged.execute(&[b"UNLINK", b"key"], 60_000, &mut *submit);
                    staged.execute(&[b"SET", b"new", b"new"], 60_000, submit);
                    vec![]
                },
                |_| false
            )
            .is_err());
        assert_eq!(engine.entries.get(b"key".as_slice()).unwrap(), &original);
        assert!(!engine.entries.contains_key(b"new".as_slice()));
        for deletion in [b"DEL".as_slice(), b"UNLINK", b"FLUSHDB"] {
            engine.lookup_access(b"key", 120_000, true, 0.5);
            let args: Vec<&[u8]> = if deletion == b"FLUSHDB" {
                vec![deletion]
            } else {
                vec![deletion, b"key"]
            };
            engine.execute(&args, 120_000, |_| true);
            assert!(engine.entries.is_empty());
            assert_eq!(
                engine.execute(&[b"SET", b"key", b"value"], 120_000, |_| true),
                Reply::Simple("OK")
            );
            assert_eq!(
                engine
                    .entries
                    .get(b"key".as_slice())
                    .unwrap()
                    .access
                    .get()
                    .frequency(120_000, 0),
                5
            );
        }
        engine.execute(&[b"PEXPIRE", b"key", b"1"], 120_000, |_| true);
        assert!(engine.lookup_access(b"key", 120_001, true, 0.5).is_none());
        engine.reap(120_001);
        assert!(engine.entries.is_empty());
    }
    #[test]
    fn all_native_frequency_values_increment_and_saturate() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("access-metadata-fixtures.json")).unwrap();
        let policy = Policy::Lfu {
            log_factor: 0,
            decay_minutes: 0,
        };
        for case in fixture["frequency_cases"].as_array().unwrap() {
            let mut access = Access::with_frequency(0, case["initial"].as_u64().unwrap() as u8);
            access.touch(policy, 60_000, 0.5);
            assert_eq!(
                u64::from(access.frequency(60_000, 0)),
                case["after"].as_u64().unwrap()
            );
        }
    }
    #[test]
    fn touch_updates_resident_metadata_like_native_observations() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("access-metadata-fixtures.json")).unwrap();
        for case in fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|case| case["args"][0] == "544f554348")
        {
            let mut engine = Engine::new(1 << 20);
            let lfu = case["policy"] == "allkeys-lfu";
            engine.access_policy = if lfu {
                Policy::Lfu {
                    log_factor: 0,
                    decay_minutes: 0,
                }
            } else {
                Policy::Lru
            };
            engine.execute(&[b"SET", b"key", b"value"], 0, |_| true);
            if lfu {
                engine
                    .entries
                    .get(b"key".as_slice())
                    .unwrap()
                    .access
                    .set(Access::with_frequency(0, 100));
            }
            assert_eq!(
                engine.execute(&[b"TOUCH", b"key"], 1_000_000, |_| panic!(
                    "TOUCH must not persist"
                )),
                Reply::Integer(1)
            );
            let access = engine.entries.get(b"key".as_slice()).unwrap().access.get();
            let observed = if lfu {
                u32::from(access.frequency(1_000_000, 0))
            } else {
                access.idle_seconds(1_000_000)
            };
            assert_eq!(u64::from(observed), case["after"].as_u64().unwrap());
        }
    }
    #[test]
    fn clock_wrap_decay_and_probability_boundaries_match_redis_source() {
        let mut lru = Access::new(Policy::Lru, i64::from(LRU_MAX) * 1000);
        assert_eq!(lru.idle_seconds(i64::from(LRU_MAX + 1) * 1000), 0);
        assert_eq!(lru.idle_seconds(i64::from(LRU_MAX + 2) * 1000), 1);
        lru.touch(Policy::Lru, 123_456, 0.0);
        assert_eq!(lru.idle_seconds(125_000), 2);
        let mut lfu = Access::with_frequency(65534 * 60_000, 100);
        assert_eq!(lfu.frequency(65537 * 60_000, 1), 98);
        assert_eq!(lfu.frequency(65537 * 60_000, 1), 98); // inspection is read-only
        lfu.touch(
            Policy::Lfu {
                log_factor: 10,
                decay_minutes: 1,
            },
            65537 * 60_000,
            1.0,
        );
        assert_eq!(lfu.frequency(65537 * 60_000, 1), 98);
        assert_eq!(lfu.frequency(65700 * 60_000, 1), 0);
        let policy = Policy::Lfu {
            log_factor: 10,
            decay_minutes: 0,
        };
        let mut lfu = Access::new(policy, 0);
        lfu.touch(policy, 0, 1.0);
        assert_eq!(lfu.frequency(0, 0), 5);
        lfu.touch(policy, 0, 0.0);
        assert_eq!(lfu.frequency(0, 0), 6);
        lfu.touch(policy, 0, 1.0 / 11.0);
        assert_eq!(lfu.frequency(0, 0), 6);
    }
}
