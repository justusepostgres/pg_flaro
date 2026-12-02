//! Stateless cursors ordered by stable key hash. No server-side scan sessions.
pub(crate) mod glob;
use super::{eq, integer, Engine, ARITY, SYNTAX};
use crate::{
    collections::WRONGTYPE,
    protocol::{Reply, MAX_FRAME},
    value::Collection,
};
use std::collections::BTreeMap;

enum Value<'a> {
    Bytes(&'a [u8]),
    Score(f64),
}
struct Row<'a> {
    key: &'a [u8],
    value: Option<Value<'a>>,
    kind: &'static str,
}

pub(super) fn hash(key: &[u8]) -> u64 {
    crate::value::scan_index::hash(key)
}
fn select_indexed<'a>(
    order: impl Iterator<Item = &'a (u64, super::Bytes)>,
    count: usize,
    mut row: impl FnMut(&'a super::Bytes) -> Option<Row<'a>>,
) -> BTreeMap<u64, Vec<Row<'a>>> {
    let mut selected = BTreeMap::new();
    for (hash, key) in order {
        if selected.len() == count + 1 && !selected.contains_key(hash) {
            break;
        }
        // Empty groups still advance the cursor, including expired key groups.
        let group: &mut Vec<Row<'a>> = selected.entry(*hash).or_default();
        if let Some(row) = row(key) {
            group.push(row);
        }
    }
    selected
}
fn response(cursor: u64, rows: Vec<Reply>) -> Reply {
    Reply::Array(vec![
        Reply::Bulk(Some(cursor.to_string().into_bytes())),
        Reply::Array(rows),
    ])
}
fn cursor(raw: &[u8]) -> Option<u64> {
    // Redis's cursor parser first tries canonical signed decimal, then C's
    // strtoull fallback, including leading whitespace/zeros and a plus sign.
    let raw = raw.split(|c| *c == 0).next()?;
    if let Some(n) = integer(raw) {
        return u64::try_from(n).ok();
    }
    let raw = raw.trim_ascii_start();
    let (negative, digits) = match raw.first()? {
        b'-' => (true, &raw[1..]),
        b'+' => (false, &raw[1..]),
        _ => (false, raw),
    };
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let n: u64 = std::str::from_utf8(digits).ok()?.parse().ok()?;
    Some(if negative { n.wrapping_neg() } else { n })
}

pub(super) fn execute(engine: &Engine, args: &[&[u8]], now: i64) -> Option<Reply> {
    let kind = if eq(args[0], b"SCAN") {
        0
    } else if eq(args[0], b"HSCAN") {
        1
    } else if eq(args[0], b"SSCAN") {
        3
    } else if eq(args[0], b"ZSCAN") {
        4
    } else {
        return None;
    };
    Some(run(engine, args, now, kind).unwrap_or_else(|error| error))
}
fn run(engine: &Engine, args: &[&[u8]], now: i64, kind: u8) -> Result<Reply, Reply> {
    let index = if kind == 0 { 1 } else { 2 };
    if args.len() <= index {
        return Err(ARITY);
    }
    let cursor = cursor(args[index]).ok_or(Reply::Error("ERR invalid cursor"))?;
    // Redis validates the cursor first, but missing collection keys return the
    // empty result before option validation, and wrong types precede options.
    let collection = if kind != 0 {
        let Some(entry) = engine.lookup_key(args[1], now) else {
            return Ok(response(0, vec![]));
        };
        if entry.value.kind() != kind {
            return Err(WRONGTYPE);
        }
        entry.value.collection()
    } else {
        None
    };
    let (mut count, mut pattern, mut type_name, mut no_values) = (10usize, None, None, false);
    let mut i = index + 1;
    while i < args.len() {
        if eq(args[i], b"COUNT") && i + 1 < args.len() {
            let n = integer(args[i + 1])
                .ok_or(Reply::Error("ERR value is not an integer or out of range"))?;
            if n < 1 {
                return Err(SYNTAX);
            }
            // COUNT is a hint. Bound selection memory independently of it.
            count = (n as usize).min(1024);
            i += 2;
        } else if eq(args[i], b"MATCH") && i + 1 < args.len() {
            pattern = (args[i + 1] != b"*").then(|| glob::Pattern::new(args[i + 1]));
            i += 2;
        } else if kind == 0 && eq(args[i], b"TYPE") && i + 1 < args.len() {
            type_name = Some(args[i + 1]);
            i += 2;
        } else if eq(args[i], b"NOVALUES") {
            if kind != 1 {
                return Err(Reply::Error(
                    "ERR NOVALUES option can only be used in HSCAN",
                ));
            }
            no_values = true;
            i += 1;
        } else {
            return Err(SYNTAX);
        }
    }
    // Range over stable hash groups, keeping collisions together at boundaries.
    let selected = match collection {
        Some(Collection::Hash(values)) => select_indexed(values.scan.range(cursor), count, |key| {
            if values
                .expiration(key)
                .is_some_and(|deadline| deadline <= now)
            {
                return None;
            }
            Some(Row {
                key,
                value: (!no_values).then(|| Value::Bytes(values.get(key).unwrap())),
                kind: "hash",
            })
        }),
        Some(Collection::Set(values)) => select_indexed(values.scan.range(cursor), count, |key| {
            Some(Row {
                key,
                value: None,
                kind: "set",
            })
        }),
        Some(Collection::ZSet(values)) => select_indexed(values.scan.range(cursor), count, |key| {
            Some(Row {
                key,
                value: Some(Value::Score(values.scores.get(key).unwrap().0)),
                kind: "zset",
            })
        }),
        None => select_indexed(engine.key_index.scan(cursor), count, |key| {
            engine.get(key, now).map(|entry| Row {
                key,
                value: None,
                kind: entry.value.type_name(),
            })
        }),
        _ => unreachable!(),
    };
    let mut rows = Vec::new();
    let mut bytes = 64;
    for (visited, (h, group)) in selected.into_iter().enumerate() {
        if visited == count {
            return Ok(response(h, rows));
        }
        let mut batch = Vec::new();
        let mut size = 0;
        for row in group {
            if type_name.is_some_and(|t| !eq(t, row.kind.as_bytes()))
                || pattern.as_ref().is_some_and(|p| !p.matches(row.key))
            {
                continue;
            }
            size += row.key.len() + 32;
            batch.push(Reply::Bulk(Some(row.key.to_vec())));
            if let Some(value) = row.value {
                let value = match value {
                    Value::Bytes(v) => v.to_vec(),
                    Value::Score(v) => {
                        if v == 0.0 {
                            b"0".to_vec()
                        } else {
                            v.to_string().into_bytes()
                        }
                    }
                };
                size += value.len() + 32;
                batch.push(Reply::Bulk(Some(value)));
            }
        }
        if bytes + size > 2 * MAX_FRAME - 32 {
            if rows.is_empty() {
                return Err(Reply::Error("ERR scan response exceeds maximum size"));
            }
            return Ok(response(h, rows));
        }
        bytes += size;
        rows.extend(batch);
    }
    Ok(response(0, rows))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn member_page_bounds_work_and_keeps_collision_groups_whole() {
        let entries: Vec<_> = (0..10_000)
            .map(|n| (n / 2, super::super::Bytes::from(n.to_string().into_bytes())))
            .collect();
        let visited = std::cell::Cell::new(0);
        let selected = select_indexed(
            entries.iter().inspect(|_| visited.set(visited.get() + 1)),
            3,
            |key| {
                Some(Row {
                    key,
                    value: None,
                    kind: "set",
                })
            },
        );
        assert_eq!(visited.get(), 9);
        assert_eq!(selected.len(), 4);
        assert!(selected.values().all(|group| group.len() == 2));
    }
    #[test]
    fn collection_indexes_track_mutations_and_roundtrip_storage() {
        use crate::value::{Hash as Fields, Set, SortedSet, Value as Stored};
        let mut hash = Fields::default();
        let mut set = Set::default();
        let mut zset = SortedSet::default();
        for n in 0..200 {
            let key: super::super::Bytes = format!("member:{n}").into_bytes().into();
            hash.insert(key.clone(), b"v".as_slice().into());
            set.insert(key.clone());
            zset.insert(key, n as f64);
        }
        let old = (hash.clone(), set.clone(), zset.clone());
        for n in 0..200 {
            let key = format!("member:{n}");
            if n % 3 == 0 {
                hash.remove(key.as_bytes());
                set.remove(key.as_bytes());
                zset.remove(key.as_bytes());
            } else {
                hash.insert(key.as_bytes().into(), b"new".as_slice().into());
                zset.insert(key.as_bytes().into(), -(n as f64));
            }
        }
        set.retain(|key| !key.ends_with(b"5"));
        hash.set_expiration(b"member:1", Some(1));
        hash.remove_expired(1);
        for data in [
            Collection::Hash(hash),
            Collection::Set(set),
            Collection::ZSet(zset),
            Collection::Hash(old.0),
            Collection::Set(old.1),
            Collection::ZSet(old.2),
        ] {
            let (actual, expected): (HashSet<_>, HashSet<_>) = match &data {
                Collection::Hash(h) => (
                    h.scan.range(0).map(|(_, k)| k.clone()).collect(),
                    h.keys().cloned().collect(),
                ),
                Collection::Set(s) => (
                    s.scan.range(0).map(|(_, k)| k.clone()).collect(),
                    s.iter().cloned().collect(),
                ),
                Collection::ZSet(z) => (
                    z.scan.range(0).map(|(_, k)| k.clone()).collect(),
                    z.scores.keys().cloned().collect(),
                ),
                _ => unreachable!(),
            };
            assert_eq!(actual, expected);
            let value = Stored::from_collection(data).unwrap();
            assert_eq!(
                Stored::from_stored(value.kind(), value.as_ref()).unwrap(),
                value
            );
        }
    }
    #[test]
    fn keyspace_page_visits_only_its_index_range() {
        let mut engine = Engine::new(8 << 20);
        for n in 0..10_000 {
            engine.execute(&[b"SET", format!("key:{n}").as_bytes(), b"v"], 0, |_| true);
        }
        let Reply::Array(page) =
            engine.execute(&[b"SCAN", b"0", b"COUNT", b"7"], 0, |_| panic!("read only"))
        else {
            panic!("page")
        };
        assert_eq!(engine.key_index.scan_visits.get(), 9);
        let Reply::Array(keys) = &page[1] else {
            panic!("keys")
        };
        assert_eq!(keys.len(), 7);
        let Reply::Bulk(Some(cursor)) = &page[0] else {
            panic!("cursor")
        };
        assert_ne!(cursor, b"0");
        let Reply::Array(page) = engine.execute(
            &[b"SCAN", cursor, b"COUNT", b"7", b"MATCH", b"absent:*"],
            0,
            |_| panic!("read only"),
        ) else {
            panic!("page")
        };
        assert_eq!(engine.key_index.scan_visits.get(), 9);
        assert_eq!(page[1], Reply::Array(vec![]));
        assert_ne!(page[0], Reply::Bulk(Some(b"0".to_vec())));
    }
    #[test]
    fn empty_expired_pages_still_reach_later_live_keys() {
        let mut engine = Engine::new(1 << 20);
        let mut keys: Vec<_> = (0..20).map(|n| format!("key:{n}").into_bytes()).collect();
        keys.sort_by_key(|key| hash(key));
        for key in &keys {
            engine.execute(&[b"SET", key, b"v"], 0, |_| true);
        }
        for key in &keys[..10] {
            engine.execute(&[b"PEXPIREAT", key, b"1"], 0, |_| true);
        }
        let mut cursor = b"0".to_vec();
        let mut seen = HashSet::new();
        for page in 0..30 {
            let Reply::Array(result) =
                engine.execute(&[b"SCAN", &cursor, b"COUNT", b"3"], 2, |_| {
                    panic!("read only")
                })
            else {
                panic!("page")
            };
            let Reply::Bulk(Some(next)) = &result[0] else {
                panic!("cursor")
            };
            let Reply::Array(values) = &result[1] else {
                panic!("keys")
            };
            if page == 0 {
                assert!(values.is_empty());
                assert_ne!(next, b"0");
            }
            for value in values {
                let Reply::Bulk(Some(key)) = value else {
                    panic!("key")
                };
                seen.insert(key.clone());
            }
            cursor = next.clone();
            if cursor == b"0" {
                break;
            }
        }
        assert_eq!(cursor, b"0");
        assert_eq!(seen, keys[10..].iter().cloned().collect());
    }
    #[test]
    fn scan_keeps_continuously_present_keys_across_mutations() {
        let mut engine = Engine::new(1_000_000);
        let survivors: HashSet<Vec<u8>> =
            (0..100).map(|n| format!("keep:{n}").into_bytes()).collect();
        for key in &survivors {
            engine.execute(&[b"SET", key, b"v"], 0, |_| true);
        }
        engine.execute(&[b"SET", b"expired", b"v", b"PX", b"1"], 0, |_| true);
        let mut cursor = b"0".to_vec();
        let mut seen = HashSet::new();
        for page in 0..500 {
            let result = engine.execute(&[b"SCAN", &cursor, b"COUNT", b"3"], 2, |_| {
                panic!("read only")
            });
            let Reply::Array(reply) = result else {
                panic!("{result:?}");
            };
            let Reply::Bulk(Some(next)) = &reply[0] else {
                panic!("cursor");
            };
            let Reply::Array(keys) = &reply[1] else {
                panic!("keys");
            };
            for key in keys {
                let Reply::Bulk(Some(key)) = key else {
                    panic!("key");
                };
                seen.insert(key.clone());
            }
            cursor = next.clone();
            if cursor == b"0" {
                break;
            }
            // Resize the underlying map and remove transient entries between pages.
            for n in 0..20 {
                let key = format!("transient:{n}");
                if page % 2 == 0 {
                    engine.execute(&[b"SET", key.as_bytes(), b"x"], 2, |_| true);
                } else {
                    engine.execute(&[b"DEL", key.as_bytes()], 2, |_| true);
                }
            }
        }
        assert_eq!(cursor, b"0");
        assert!(survivors.is_subset(&seen));
        assert!(!seen.contains(b"expired".as_slice()));
    }
}
