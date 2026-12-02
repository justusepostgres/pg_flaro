//! FCALL request validation before entering the Lua runtime.
use super::Registry;
use crate::{engine::integer, protocol::Reply};

pub(in crate::engine::scripting) struct Prepared<'a> {
    pub name: Vec<u8>,
    pub callback: mlua::Function,
    pub keys: &'a [&'a [u8]],
    pub args: &'a [&'a [u8]],
    pub flags: u8,
    pub read_only: bool,
}
impl Prepared<'_> {
    pub fn allow_oom(&self) -> bool {
        self.flags & 3 != 0
    }
    pub fn allow_stale(&self) -> bool {
        self.flags & 4 != 0
    }
    pub fn allow_cross_slot_keys(&self) -> bool {
        self.flags & 16 != 0
    }
}

impl Registry {
    pub fn prepare<'a>(&self, args: &'a [&'a [u8]], cluster: bool) -> Result<Prepared<'a>, Reply> {
        let command = args.first().copied().unwrap_or_default();
        let read_only = command.eq_ignore_ascii_case(b"FCALL_RO");
        if !read_only && !command.eq_ignore_ascii_case(b"FCALL") {
            return Err(super::error(b"unsupported function invocation"));
        }
        if args.len() < 3 {
            return Err(super::error(if read_only {
                b"wrong number of arguments for 'fcall_ro' command"
            } else {
                b"wrong number of arguments for 'fcall' command"
            }));
        }
        let (library, function) = self
            .owners
            .get(&args[1].to_ascii_lowercase())
            .ok_or(Reply::Error("ERR Function not found"))?;
        let registration = &self.libraries[library].staged.functions[function];
        let count = integer(args[2]).ok_or(Reply::Error("ERR Bad number of keys provided"))?;
        if count > (args.len() - 3) as i64 {
            return Err(super::error(
                b"Number of keys can't be greater than number of args",
            ));
        }
        if count < 0 {
            return Err(super::error(b"Number of keys can't be negative"));
        }
        let flags = registration.flags;
        if cluster && flags & 8 != 0 {
            return Err(super::error(
                b"Can not run script on cluster, 'no-cluster' flag is set.",
            ));
        }
        if read_only && flags & 1 == 0 {
            return Err(super::error(
                b"Can not execute a script with write flag using *_ro command.",
            ));
        }
        Ok(Prepared {
            name: registration.name.clone(),
            callback: registration.callback.clone(),
            keys: &args[3..3 + count as usize],
            args: &args[3 + count as usize..],
            flags,
            read_only: read_only || flags & 1 != 0,
        })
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
    #[test]
    fn native_fcall_validation_and_argument_partitioning() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../function-call-fixtures.json")).unwrap();
        assert_eq!(fixtures["redis_version"], "8.2.11");
        assert_eq!(fixtures["cases"].as_array().unwrap().len(), 220);
        let mut registry = Registry::new().unwrap();
        let source = bytes(fixtures["source"].as_str().unwrap());
        assert!(matches!(
            registry
                .load(&[b"FUNCTION", b"LOAD", &source], |_, _| Ok(()))
                .unwrap(),
            Reply::Bulk(Some(_))
        ));
        for case in fixtures["cases"].as_array().unwrap() {
            let owned: Vec<_> = case["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|s| bytes(s.as_str().unwrap()))
                .collect();
            let args: Vec<&[u8]> = owned.iter().map(Vec::as_slice).collect();
            let reply = match registry.prepare(&args, false) {
                Ok(prepared) => {
                    let keys = registry
                        .lua
                        .create_sequence_from(
                            prepared
                                .keys
                                .iter()
                                .map(|key| registry.lua.create_string(key).unwrap()),
                        )
                        .unwrap();
                    let values = registry
                        .lua
                        .create_sequence_from(
                            prepared
                                .args
                                .iter()
                                .map(|arg| registry.lua.create_string(arg).unwrap()),
                        )
                        .unwrap();
                    let value: mlua::Value = prepared.callback.call((keys, values)).unwrap();
                    crate::engine::scripting::reply::from_lua(
                        value,
                        crate::engine::scripting::reply::Resp::Two,
                    )
                    .unwrap()
                }
                Err(error) => error,
            };
            let mut wire = Vec::new();
            reply.encode(&mut wire);
            assert_eq!(wire, bytes(case["wire"].as_str().unwrap()), "{case}");
        }
        for (name, flags) in [
            (b"plain".as_slice(), 0),
            (b"readonly", 1),
            (b"oom", 2),
            (b"stale", 4),
            (b"nocluster", 8),
            (b"cross", 16),
        ] {
            let args = [b"FCALL".as_slice(), name, b"0"];
            let prepared = registry.prepare(&args, false).unwrap();
            assert_eq!(prepared.name, name);
            assert_eq!(prepared.flags, flags);
            assert_eq!(prepared.read_only, flags & 1 != 0);
            assert_eq!(prepared.allow_oom(), flags & 3 != 0);
            assert_eq!(prepared.allow_stale(), flags & 4 != 0);
            assert_eq!(prepared.allow_cross_slot_keys(), flags & 16 != 0);
            assert_eq!(registry.prepare(&args, true).is_err(), flags & 8 != 0);
        }
    }
}
