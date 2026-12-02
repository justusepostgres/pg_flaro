//! FUNCTION LIST preserves RESP3 maps/sets and RESP2 array fallbacks.
use super::Registry;
use crate::{engine::scan::glob::Pattern, protocol::Reply};

fn bulk(value: &[u8]) -> Reply {
    Reply::Bulk(Some(value.to_vec()))
}

impl Registry {
    pub(super) fn list(&self, args: &[&[u8]]) -> Reply {
        let mut with_code = false;
        let mut pattern = None;
        let mut index = 2;
        while let Some(option) = args.get(index) {
            let option = option.split(|byte| *byte == 0).next().unwrap();
            if !with_code && option.eq_ignore_ascii_case(b"WITHCODE") {
                with_code = true;
            } else if pattern.is_none() && option.eq_ignore_ascii_case(b"LIBRARYNAME") {
                index += 1;
                let Some(value) = args.get(index) else {
                    return super::error(b"library name argument was not given");
                };
                pattern = Some(Pattern::nocase(value));
            } else {
                let mut message = b"Unknown argument ".to_vec();
                message.extend_from_slice(option);
                return super::error(&message);
            }
            index += 1;
        }
        Reply::Array(
            self.libraries
                .iter()
                .filter_map(|(name, library)| {
                    if pattern
                        .as_ref()
                        .is_some_and(|pattern| !pattern.matches(name))
                    {
                        return None;
                    }
                    let functions = library
                        .staged
                        .functions
                        .values()
                        .map(|function| {
                            let flags = [
                                "no-writes",
                                "allow-oom",
                                "allow-stale",
                                "no-cluster",
                                "allow-cross-slot-keys",
                            ]
                            .into_iter()
                            .enumerate()
                            .filter_map(|(bit, name)| {
                                (function.flags & (1 << bit) != 0).then_some(Reply::Simple(name))
                            })
                            .collect();
                            Reply::Map(vec![
                                (bulk(b"name"), bulk(&function.name)),
                                (
                                    bulk(b"description"),
                                    Reply::Bulk(function.description.clone()),
                                ),
                                (bulk(b"flags"), Reply::Set(flags)),
                            ])
                        })
                        .collect();
                    let mut fields = vec![
                        (bulk(b"library_name"), bulk(name)),
                        (bulk(b"engine"), bulk(b"LUA")),
                        (bulk(b"functions"), Reply::Array(functions)),
                    ];
                    if with_code {
                        fields.push((bulk(b"library_code"), bulk(&library.source)));
                    }
                    Some(Reply::Map(fields))
                })
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn library_discovery_matches_native_redis_in_both_protocols() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../function-list-fixtures.json")).unwrap();
        let bytes = |hex: &str| -> Vec<u8> {
            (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect()
        };
        let cases = fixture["cases"].as_array().unwrap();
        assert!(cases.len() >= 200);
        for case in cases {
            let mut registry = Registry::new().unwrap();
            for source in case["sources"].as_array().unwrap() {
                let source = bytes(source.as_str().unwrap());
                assert!(matches!(
                    registry
                        .load(&[b"FUNCTION", b"LOAD", &source], |_, _| Ok(()))
                        .unwrap(),
                    Reply::Bulk(Some(_))
                ));
            }
            let owned: Vec<Vec<u8>> = case["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|value| bytes(value.as_str().unwrap()))
                .collect();
            let args: Vec<&[u8]> = owned.iter().map(Vec::as_slice).collect();
            let reply = registry
                .manage(&args, |_| panic!("discovery must not persist"))
                .unwrap();
            let mut wire = Vec::new();
            if case["protocol"] == 3 {
                crate::protocol::resp3::encode(&args, &reply, &mut wire);
            } else {
                reply.encode(&mut wire);
            }
            assert_eq!(wire, bytes(case["wire"].as_str().unwrap()), "{case}");
        }
    }
}
