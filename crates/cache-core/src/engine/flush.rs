//! Database-wide deletion uses the ordinary atomic persistence admission path.
use super::{Engine, Mutations, SYNTAX};
use crate::protocol::Reply;

pub(super) fn execute(
    engine: &mut Engine,
    args: &[&[u8]],
    submit: &mut impl FnMut(Mutations) -> bool,
) -> Reply {
    let asynchronous = match args {
        [_] => false,
        [_, mode] => {
            // Redis parses this option as a C string.
            let mode = mode.split(|byte| *byte == 0).next().unwrap();
            if mode.eq_ignore_ascii_case(b"ASYNC") {
                true
            } else if mode.eq_ignore_ascii_case(b"SYNC") {
                false
            } else {
                return SYNTAX;
            }
        }
        _ => return SYNTAX,
    };
    if engine.entries.is_empty() {
        return Reply::Simple("OK");
    }
    let retained = if asynchronous {
        if let Err(error) = super::lazyfree::prepare() {
            return Reply::Error(error);
        }
        engine
            .entries
            .values()
            .map(|resident| resident.entry.clone())
            .collect()
    } else {
        Vec::new()
    };
    // Include physically resident expired entries, just as Redis emptyData does.
    let changes = engine
        .entries
        .keys()
        .map(|key| (key.to_vec(), None))
        .collect();
    let watches = engine.capture_flush_watches();
    let reply = engine.apply_typed(changes, Reply::Simple("OK"), submit);
    if reply == Reply::Simple("OK") {
        engine.retain_flush_watches(watches);
    }
    if reply == Reply::Simple("OK") && asynchronous {
        if let Some(undo) = &mut engine.undo {
            undo.unlinked.extend(retained);
        } else {
            super::lazyfree::reclaim(retained);
        }
    }
    reply
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn flush_admission_and_transaction_rollback_preserve_indexes_and_watches() {
        for command in [b"FLUSHDB".as_slice(), b"FLUSHALL"] {
            for mode in [b"SYNC".as_slice(), b"ASYNC"] {
                let mut engine = Engine::new(1 << 20);
                engine.execute(&[b"SET", b"s", b"v"], 0, |_| true);
                engine.execute(&[b"HSET", b"h", b"f", b"v"], 0, |_| true);
                engine.execute(
                    &[b"HPEXPIREAT", b"h", b"100", b"FIELDS", b"1", b"f"],
                    0,
                    |_| true,
                );
                let watch = engine.watch(b"s", 0);
                let missing = engine.watch(b"absent", 0);
                let before = engine.used;
                let args = &[command, mode];
                assert!(matches!(
                    engine.execute(args, 0, |_| false),
                    Reply::Error(_)
                ));
                assert_eq!(engine.used, before);
                assert!(!engine.watch_dirty(b"s", &watch, 0));
                assert!(engine
                    .transact(
                        |engine, submit| {
                            assert_eq!(engine.execute(args, 0, &mut *submit), Reply::Simple("OK"));
                            vec![engine.execute(&[b"SET", b"new", b"value"], 0, submit)]
                        },
                        |_| false
                    )
                    .is_err());
                assert_eq!(engine.used, before);
                assert_eq!(engine.entries.len(), 2);
                assert_eq!(engine.hash_expirations.len(), 1);
                assert!(!engine.watch_dirty(b"s", &watch, 0));
                assert_eq!(
                    engine.execute(args, 0, |batch| {
                        assert_eq!(batch.len(), 2);
                        assert!(batch.iter().all(|mutation| mutation.entry.is_none()));
                        true
                    }),
                    Reply::Simple("OK")
                );
                assert!(engine.entries.is_empty());
                assert!(engine.hash_expirations.is_empty());
                assert_eq!(engine.used, 0);
                assert!(engine.watch_dirty(b"s", &watch, 0));
                assert!(!engine.watch_dirty(b"absent", &missing, 0));
                assert_eq!(
                    engine.execute(args, 0, |_| panic!("empty flush")),
                    Reply::Simple("OK")
                );
            }
        }
    }
}
