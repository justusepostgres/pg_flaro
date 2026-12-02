//! Whole-payload staging and atomic restore policies on the owner's Lua VM.
use super::{Registry, StoredLibrary};
use crate::protocol::Reply;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Policy {
    Append,
    Replace,
    Flush,
}

impl Registry {
    pub fn restore_dump(
        &mut self,
        args: &[&[u8]],
        admit: impl FnOnce(&[StoredLibrary]) -> Result<(), Reply>,
    ) -> mlua::Result<Reply> {
        if args.len() < 3 {
            return Ok(super::error(
                b"wrong number of arguments for 'function|restore' command",
            ));
        }
        if args.len() > 4 {
            let subcommand = args[1].split(|b| *b == 0).next().unwrap();
            let mut message = b"unknown subcommand or wrong number of arguments for '".to_vec();
            message.extend_from_slice(&subcommand[..subcommand.len().min(128)]);
            message.extend_from_slice(b"'. Try FUNCTION HELP.");
            return Ok(super::error(&message));
        }
        let policy = if let Some(policy) = args.get(3) {
            let policy = policy.split(|b| *b == 0).next().unwrap();
            if policy.eq_ignore_ascii_case(b"append") {
                Policy::Append
            } else if policy.eq_ignore_ascii_case(b"replace") {
                Policy::Replace
            } else if policy.eq_ignore_ascii_case(b"flush") {
                Policy::Flush
            } else {
                return Ok(super::error(
                    b"Wrong restore policy given, value should be either FLUSH, APPEND or REPLACE.",
                ));
            }
        } else {
            Policy::Append
        };
        let mut decoder = match super::super::dump::Decoder::new(args[2]) {
            Ok(decoder) => decoder,
            Err(error) => return Ok(error),
        };
        // Share the VM, not the catalog. Published callbacks must belong to the
        // owner's VM, and untouched libraries must retain their existing upvalues.
        let mut incoming = Self {
            function_count: 0,
            lua: self.lua.clone(),
            runtime: None,
            libraries: Default::default(),
            owners: Default::default(),
        };
        loop {
            let source = match decoder.next_source() {
                Ok(Some(source)) => source,
                Ok(None) => break,
                Err(error) => return Ok(error),
            };
            // Redis RDB function loading disables FUNCTION LOAD's 500 ms timer.
            match incoming.load_with_timeout(
                &[b"FUNCTION", b"LOAD", &source],
                |_, _| Ok(()),
                None,
            )? {
                Reply::Bulk(Some(_)) => {}
                error => return Ok(error),
            }
        }
        if policy == Policy::Append {
            for name in incoming.libraries.keys() {
                if self.libraries.contains_key(name) {
                    return Ok(super::error(
                        format!("Library {} already exists", String::from_utf8_lossy(name))
                            .as_bytes(),
                    ));
                }
            }
        }
        if policy != Policy::Flush {
            for (key, (library, function)) in &incoming.owners {
                if let Some((owner, _)) = self.owners.get(key) {
                    if policy != Policy::Replace || !incoming.libraries.contains_key(owner) {
                        let name = &incoming.libraries[library].staged.functions[function].name;
                        return Ok(super::error(
                            format!("Function {} already exists", String::from_utf8_lossy(name))
                                .as_bytes(),
                        ));
                    }
                }
            }
        }
        let mut sources = incoming.sources();
        if policy != Policy::Flush {
            sources.extend(
                self.sources()
                    .into_iter()
                    .filter(|library| !incoming.libraries.contains_key(&library.name)),
            );
        }
        sources.sort_by(|a, b| a.name.cmp(&b.name));
        if let Err(error) = admit(&sources) {
            return Ok(error);
        }
        if policy == Policy::Flush {
            self.libraries.clear();
            self.function_count = 0;
            self.owners.clear();
        } else {
            for name in incoming.libraries.keys() {
                self.unlink(name);
            }
        }
        self.function_count += incoming.function_count;
        self.owners.append(&mut incoming.owners);
        self.libraries.append(&mut incoming.libraries);
        Ok(Reply::Simple("OK"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn bytes(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    }
    fn wire(reply: Reply) -> Vec<u8> {
        let mut out = Vec::new();
        reply.encode(&mut out);
        out
    }
    fn call(registry: &Registry, name: &[u8]) -> Reply {
        let Some((library, function)) = registry.owners.get(&name.to_ascii_lowercase()) else {
            return Reply::Error("ERR Function not found");
        };
        Reply::Integer(
            registry.libraries[library].staged.functions[function]
                .callback
                .call(())
                .unwrap(),
        )
    }
    #[test]
    fn restore_policies_and_error_precedence_match_redis() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../function-dump-fixtures.json")).unwrap();
        assert_eq!(fixtures["restores"].as_array().unwrap().len(), 29);
        for case in fixtures["restores"].as_array().unwrap() {
            let mut registry = Registry::new().unwrap();
            for source in case["initial"].as_array().unwrap() {
                registry
                    .load(
                        &[b"FUNCTION", b"LOAD", &bytes(source.as_str().unwrap())],
                        |_, _| Ok(()),
                    )
                    .unwrap();
            }
            call(&registry, b"f");
            call(&registry, b"g");
            let owned: Vec<Vec<u8>> = case["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|s| bytes(s.as_str().unwrap()))
                .collect();
            let args: Vec<&[u8]> = owned.iter().map(Vec::as_slice).collect();
            let mut admitted = None;
            let reply = registry
                .restore_dump(&args, |sources| {
                    admitted = Some(sources.to_vec());
                    Ok(())
                })
                .unwrap();
            let actual = wire(reply);
            if let Some(alternatives) = case["wire_alternatives"].as_array() {
                assert!(
                    alternatives
                        .iter()
                        .any(|expected| actual == bytes(expected.as_str().unwrap())),
                    "{case}"
                );
            } else {
                assert_eq!(actual, bytes(case["wire"].as_str().unwrap()), "{case}");
            }
            if let Some(admitted) = admitted {
                assert_eq!(registry.sources(), admitted);
            }
            for expected in case["calls"].as_array().unwrap() {
                assert_eq!(
                    wire(call(
                        &registry,
                        expected["name"].as_str().unwrap().as_bytes()
                    )),
                    bytes(expected["wire"].as_str().unwrap()),
                    "{case}"
                );
            }
        }
    }
    #[test]
    fn rejected_restore_admission_preserves_old_upvalues() {
        let mut registry = Registry::new().unwrap();
        let source=b"#!lua name=one\nlocal n=0; redis.register_function('f',function() n=n+1; return n end)";
        registry
            .load(&[b"FUNCTION", b"LOAD", source], |_, _| Ok(()))
            .unwrap();
        let before = registry.sources();
        let payload = super::super::super::dump::encode([
            b"#!lua name=one\nredis.register_function('h',function() return 99 end)".as_slice(),
        ]);
        for (index, policy) in [b"REPLACE".as_slice(), b"FLUSH"].into_iter().enumerate() {
            let mut admissions = 0;
            let result = registry
                .restore_dump(&[b"FUNCTION", b"RESTORE", &payload, policy], |_| {
                    admissions += 1;
                    Err(Reply::Error("MISCONF test"))
                })
                .unwrap();
            assert_eq!(wire(result), b"-MISCONF test\r\n");
            assert_eq!(admissions, 1);
            assert_eq!(registry.sources(), before);
            assert_eq!(
                wire(call(&registry, b"f")),
                format!(":{}\r\n", index + 1).as_bytes()
            );
        }
    }
}
