//! Paused expiration retains physical entries while reads observe deadlines.
#[cfg(test)]
mod tests {
    use crate::{engine::Engine, protocol::Reply};
    fn bulk(value: &[u8]) -> Reply {
        Reply::Bulk(Some(value.to_vec()))
    }
    #[test]
    fn paused_keys_and_hash_fields_match_native_visibility_without_deletion() {
        let mut engine = Engine::new(1024 * 1024);
        for args in [
            vec![b"SET".as_slice(), b"key", b"v", b"PX", b"10"],
            vec![b"HSET", b"hash", b"dead", b"v", b"live", b"keep"],
            vec![b"HPEXPIRE", b"hash", b"10", b"FIELDS", b"1", b"dead"],
            vec![b"HSET", b"all", b"dead", b"v"],
            vec![b"HPEXPIRE", b"all", b"10", b"FIELDS", b"1", b"dead"],
        ] {
            engine.execute(&args, 0, |_| true);
        }
        let before: Vec<_> = [b"key".as_slice(), b"hash", b"all"]
            .iter()
            .map(|key| engine.snapshot(key))
            .collect();
        let used = engine.used;
        engine.expiration_paused = true;
        engine.reap(20);
        // Reference: Redis 8.2.11, same setup followed by CLIENT PAUSE WRITE.
        let cases = [
            (vec![b"DBSIZE".as_slice()], Reply::Integer(3)),
            (vec![b"GET", b"key"], Reply::Bulk(None)),
            (vec![b"EXISTS", b"all"], Reply::Integer(1)),
            (vec![b"TYPE", b"all"], Reply::Simple("hash")),
            (vec![b"HLEN", b"hash"], Reply::Integer(2)),
            (vec![b"HLEN", b"all"], Reply::Integer(1)),
            (vec![b"HGET", b"hash", b"dead"], Reply::Bulk(None)),
            (
                vec![b"HGETALL", b"hash"],
                Reply::Array(vec![bulk(b"live"), bulk(b"keep")]),
            ),
            (
                vec![b"HSCAN", b"hash", b"0"],
                Reply::Array(vec![
                    bulk(b"0"),
                    Reply::Array(vec![bulk(b"live"), bulk(b"keep")]),
                ]),
            ),
            (
                vec![b"HPTTL", b"hash", b"FIELDS", b"2", b"dead", b"live"],
                Reply::Array(vec![Reply::Integer(-2), Reply::Integer(-1)]),
            ),
            (vec![b"HRANDFIELD", b"all"], bulk(b"dead")),
            (vec![b"HKEYS", b"all"], Reply::Array(vec![])),
        ];
        for (args, expected) in cases {
            assert_eq!(
                engine.execute(&args, 20, |_| panic!("paused read must not persist")),
                expected,
                "command {args:?}"
            );
            assert_eq!(engine.used, used);
            for (key, before) in [b"key".as_slice(), b"hash", b"all"].iter().zip(&before) {
                assert_eq!(
                    engine.snapshot(key),
                    *before,
                    "resident data changed for {args:?}"
                );
            }
        }
        engine.expiration_paused = false;
        engine.reap(20);
        assert!(engine.snapshot(b"key").is_none());
        assert!(engine.snapshot(b"all").is_none());
        assert_eq!(
            engine.execute(&[b"HLEN", b"hash"], 20, |_| true),
            Reply::Integer(1)
        );
        assert!(engine.used < used);
    }
}
