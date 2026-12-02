//! Non-touching inspection of resident access metadata.
mod help;
use super::{access::Policy, eq, Engine};
use crate::protocol::Reply;

pub(super) fn execute(engine: &Engine, args: &[&[u8]], now: i64) -> Reply {
    if let Err(error) = crate::cluster::validate_command(args) {
        return error;
    }
    if eq(args[1], b"HELP") {
        return Reply::Array(help::HELP.iter().map(|line| Reply::Simple(line)).collect());
    }
    // Absence precedes the policy error, and inspection must never record a read.
    if engine.get(args[2], now).is_none() {
        return Reply::Bulk(None);
    }
    if eq(args[1], b"REFCOUNT") {
        // Each resident object has one owning dictionary entry. Persistence,
        // COPY and transaction snapshots can share immutable payloads, but
        // clone the resident itself, just as Redis 8.2 uses a distinct kvobj.
        return Reply::Integer(1);
    }
    let access = engine.access_checkpoint(args[2]).expect("visible resident");
    match (eq(args[1], b"IDLETIME"), engine.access_policy) {
        (true, Policy::Lru) => Reply::Integer(i64::from(access.idle_seconds(now))),
        (false, Policy::Lfu { decay_minutes, .. }) => {
            Reply::Integer(i64::from(access.frequency(now, decay_minutes)))
        }
        (true, Policy::Lfu { .. }) => Reply::Error("ERR An LFU maxmemory policy is selected, idle time not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust."),
        (false, Policy::Lru) => Reply::Error("ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust."),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reference_count_describes_the_resident_not_shared_payload_snapshots() {
        let mut engine = Engine::new(1024 * 1024);
        let mut pending = Vec::new();
        engine.execute(&[b"HSET", b"key", b"field", b"value"], 0, |mutations| {
            pending.push(mutations);
            true
        });
        let snapshot = engine.snapshot(b"key").unwrap();
        engine.execute(&[b"COPY", b"key", b"copy"], 0, |mutations| {
            pending.push(mutations);
            true
        });
        let before = engine.access_checkpoint(b"key");
        for key in [b"key".as_slice(), b"copy"] {
            assert_eq!(
                engine.execute(&[b"OBJECT", b"REFCOUNT", key], 1000, |_| panic!(
                    "read submitted"
                )),
                Reply::Integer(1)
            );
        }
        assert_eq!(engine.access_checkpoint(b"key"), before);
        let replies = engine
            .transact(
                |staged, submit| {
                    vec![
                        staged.execute(
                            &[b"HSET", b"key", b"field", b"changed"],
                            2000,
                            &mut *submit,
                        ),
                        staged.execute(&[b"OBJECT", b"REFCOUNT", b"key"], 2000, &mut *submit),
                        staged.execute(&[b"OBJECT", b"REFCOUNT", b"copy"], 2000, &mut *submit),
                    ]
                },
                |_| true,
            )
            .unwrap();
        assert_eq!(
            replies,
            vec![Reply::Integer(0), Reply::Integer(1), Reply::Integer(1)]
        );
        assert_eq!(snapshot, engine.snapshot(b"copy").unwrap());
        assert_eq!(pending.len(), 2);
    }

    #[test]
    fn inspection_does_not_touch_and_missing_precedes_policy_errors() {
        let mut engine = Engine::new(1024 * 1024);
        engine.execute(&[b"SET", b"key", b"value", b"PX", b"20000"], 0, |_| true);
        let original = engine.access_checkpoint(b"key");
        for now in [1000, 2000, 19000] {
            assert_eq!(
                engine.execute(&[b"OBJECT", b"IDLETIME", b"key"], now, |_| panic!(
                    "read submitted"
                )),
                Reply::Integer(now / 1000)
            );
            assert_eq!(engine.access_checkpoint(b"key"), original);
            assert!(matches!(
                engine.execute(&[b"OBJECT", b"FREQ", b"key"], now, |_| true),
                Reply::Error(_)
            ));
            assert_eq!(engine.access_checkpoint(b"key"), original);
        }
        for name in [b"IDLETIME".as_slice(), b"FREQ", b"REFCOUNT"] {
            assert_eq!(
                engine.execute(&[b"OBJECT", name, b"missing"], 19000, |_| true),
                Reply::Bulk(None)
            );
            assert_eq!(
                engine.execute(&[b"OBJECT", name, b"key"], 20000, |_| true),
                Reply::Bulk(None)
            );
        }
    }

    #[test]
    fn frequency_inspection_decays_without_mutating_the_resident() {
        let mut engine = Engine::new(1024 * 1024);
        engine.access_policy = Policy::Lfu {
            log_factor: 0,
            decay_minutes: 1,
        };
        engine.execute(&[b"SET", b"key", b"value"], 0, |_| true);
        let original = engine.access_checkpoint(b"key");
        for (now, expected) in [(0, 5), (60_000, 4), (120_000, 3), (600_000, 0)] {
            assert_eq!(
                engine.execute(&[b"OBJECT", b"FREQ", b"key"], now, |_| true),
                Reply::Integer(expected)
            );
            assert_eq!(engine.access_checkpoint(b"key"), original);
        }
        assert!(matches!(
            engine.execute(&[b"OBJECT", b"IDLETIME", b"key"], 0, |_| true),
            Reply::Error(_)
        ));
        assert_eq!(engine.access_checkpoint(b"key"), original);
    }
}
