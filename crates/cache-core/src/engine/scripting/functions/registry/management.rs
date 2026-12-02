//! Management admission always receives the complete prospective catalog.
//! This keeps persistence independent of command-specific mutation details.
use super::{Registry, StoredLibrary};
use crate::protocol::Reply;

impl Registry {
    pub fn manage(
        &mut self,
        args: &[&[u8]],
        admit: impl FnOnce(Vec<u8>) -> Result<(), Reply>,
    ) -> mlua::Result<Reply> {
        let Some(command) = args.get(1) else {
            return Ok(super::error(
                b"wrong number of arguments for 'function' command",
            ));
        };
        if command.eq_ignore_ascii_case(b"LOAD") {
            let mut sources = self.sources();
            self.load(args, |name, source| {
                sources.retain(|library| library.name != name);
                sources.push(StoredLibrary {
                    name: name.to_vec(),
                    source: source.to_vec(),
                });
                admit(encode(sources))
            })
        } else if command.eq_ignore_ascii_case(b"RESTORE") {
            self.restore_dump(args, |sources| admit(encode(sources.to_vec())))
        } else if command.eq_ignore_ascii_case(b"DELETE") {
            if args.len() != 3 {
                return Ok(arity(b"delete"));
            }
            let mut sources = self.sources();
            Ok(self.delete(args[2], |name| {
                sources.retain(|library| library.name != name);
                admit(encode(sources))
            }))
        } else if command.eq_ignore_ascii_case(b"FLUSH") {
            if args.len() > 3 {
                return Ok(unknown(command, true));
            }
            if let Some(mode) = args.get(2) {
                let mode = mode.split(|byte| *byte == 0).next().unwrap();
                if !mode.eq_ignore_ascii_case(b"SYNC") && !mode.eq_ignore_ascii_case(b"ASYNC") {
                    return Ok(super::error(
                        b"FUNCTION FLUSH only supports SYNC|ASYNC option",
                    ));
                }
            }
            Ok(self.clear(|| admit(encode(Vec::new()))))
        } else if command.eq_ignore_ascii_case(b"DUMP") {
            if args.len() != 2 {
                return Ok(arity(b"dump"));
            }
            Ok(Reply::Bulk(Some(self.dump())))
        } else if command.eq_ignore_ascii_case(b"HELP") {
            if args.len() != 2 {
                return Ok(arity(b"help"));
            }
            Ok(super::help_reply())
        } else if command.eq_ignore_ascii_case(b"STATS") {
            if args.len() != 2 {
                return Ok(arity(b"stats"));
            }
            Ok(crate::engine::scripting::function_stats::reply(
                None,
                (self.libraries.len(), self.function_count),
            ))
        } else if command.eq_ignore_ascii_case(b"LIST") {
            Ok(self.list(args))
        } else {
            Ok(unknown(command, false))
        }
    }
}

fn encode(mut sources: Vec<StoredLibrary>) -> Vec<u8> {
    sources.sort_by(|a, b| a.name.cmp(&b.name));
    super::super::dump::encode(sources.iter().map(|library| library.source.as_slice()))
}
fn arity(command: &[u8]) -> Reply {
    let mut message = b"wrong number of arguments for 'function|".to_vec();
    message.extend_from_slice(command);
    message.extend_from_slice(b"' command");
    super::error(&message)
}
fn unknown(command: &[u8], syntax: bool) -> Reply {
    let command = command.split(|byte| *byte == 0).next().unwrap();
    let mut message = if syntax {
        b"unknown subcommand or wrong number of arguments for '".to_vec()
    } else {
        b"unknown subcommand '".to_vec()
    };
    message.extend_from_slice(&command[..command.len().min(128)]);
    message.extend_from_slice(b"'. Try FUNCTION HELP.");
    super::error(&message)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn management_dispatch_matches_native_errors_and_state_changes() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../function-management-fixtures.json")).unwrap();
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 106);
        let bytes = |hex: &str| -> Vec<u8> {
            (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect()
        };
        let wire = |reply: Reply| {
            let mut result = Vec::new();
            reply.encode(&mut result);
            result
        };
        for case in cases {
            let mut registry = Registry::new().unwrap();
            for source in case["initial"].as_array().unwrap() {
                registry
                    .load(
                        &[b"FUNCTION", b"LOAD", &bytes(source.as_str().unwrap())],
                        |_, _| Ok(()),
                    )
                    .unwrap();
            }
            let owned: Vec<Vec<u8>> = case["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|value| bytes(value.as_str().unwrap()))
                .collect();
            let args: Vec<&[u8]> = owned.iter().map(Vec::as_slice).collect();
            let mut admissions = 0;
            let reply = registry
                .manage(&args, |_| {
                    admissions += 1;
                    Ok(())
                })
                .unwrap();
            if let Some(expected) = case["wire3"].as_str() {
                let mut encoded = Vec::new();
                crate::protocol::resp3::encode(&args, &reply, &mut encoded);
                assert_eq!(encoded, bytes(expected));
            }
            assert_eq!(wire(reply), bytes(case["wire"].as_str().unwrap()), "{case}");
            assert!(admissions <= 1);
            let cancel = std::sync::atomic::AtomicBool::new(false);
            let reply = registry
                .call(
                    &[b"FCALL", b"f", b"0"],
                    false,
                    super::super::super::super::limits::Limits {
                        instructions: Some(100_000),
                        deadline: None,
                        cancel: &cancel,
                        policy: None,
                        control: None,
                        service: None,
                    },
                    |_| panic!("pure callback"),
                )
                .unwrap();
            assert_eq!(wire(reply), bytes(case["call"].as_str().unwrap()), "{case}");
        }
    }
    #[test]
    fn every_mutation_admits_the_complete_recoverable_catalog_before_publication() {
        let one = b"#!lua name=one\nredis.register_function('f',function() return 1 end)";
        let two = b"#!lua name=two\nredis.register_function('g',function() return 2 end)";
        let replacement = b"#!lua name=one\nredis.register_function('h',function() return 3 end)";
        let restored = super::super::super::dump::encode([two.as_slice()]);
        let commands: Vec<Vec<&[u8]>> = vec![
            vec![b"FUNCTION", b"LOAD", one],
            vec![b"FUNCTION", b"LOAD", two],
            vec![b"FUNCTION", b"LOAD", b"REPLACE", replacement],
            vec![b"FUNCTION", b"DELETE", b"two"],
            vec![b"FUNCTION", b"RESTORE", &restored],
            vec![b"FUNCTION", b"FLUSH", b"ASYNC"],
        ];
        let mut registry = Registry::new().unwrap();
        for command in commands {
            let before = registry.dump();
            let mut rejected = None;
            let reply = registry
                .manage(&command, |payload| {
                    rejected = Some(payload);
                    Err(Reply::Error("MISCONF admission rejected"))
                })
                .unwrap();
            assert_eq!(reply, Reply::Error("MISCONF admission rejected"));
            assert_eq!(registry.dump(), before);
            let mut accepted = None;
            registry
                .manage(&command, |payload| {
                    accepted = Some(payload);
                    Ok(())
                })
                .unwrap();
            assert_eq!(accepted, rejected);
            assert_eq!(accepted.as_ref().unwrap(), &registry.dump());
            let mut recovered = Registry::new().unwrap();
            assert_eq!(
                recovered
                    .restore_dump(
                        &[b"FUNCTION", b"RESTORE", accepted.as_ref().unwrap()],
                        |_| Ok(())
                    )
                    .unwrap(),
                Reply::Simple("OK")
            );
            assert_eq!(recovered.sources(), registry.sources());
        }
    }
}
