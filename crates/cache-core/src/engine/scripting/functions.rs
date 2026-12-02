//! Redis Function library input. The command is not advertised until library
//! execution, persistence and FCALL are wired to this validated input.
use crate::protocol::Reply;
mod dump;
mod loader;
mod registration;
pub(super) mod registry;

pub(super) struct Load<'a> {
    pub replace: bool,
    pub name: Vec<u8>,
    pub source: &'a [u8],
    pub code: &'a [u8],
}
pub(super) fn error(message: &[u8]) -> Reply {
    let mut bytes = b"ERR ".to_vec();
    bytes.extend_from_slice(message);
    for byte in &mut bytes {
        if matches!(byte, b'\r' | b'\n') {
            *byte = b' ';
        }
    }
    Reply::BinaryError(bytes)
}
pub(super) fn valid_name(name: &[u8]) -> bool {
    !name.is_empty()
        && name
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
}
impl<'a> Load<'a> {
    /// Arguments include FUNCTION LOAD. Option parsing deliberately permits
    /// repeated REPLACE and uses Redis's C-string comparison for options.
    pub fn parse(args: &[&'a [u8]]) -> Result<Self, Reply> {
        if args.len() < 3 {
            return Err(error(
                b"wrong number of arguments for 'function|load' command",
            ));
        }
        let mut replace = false;
        for option in &args[2..args.len() - 1] {
            let option = option.split(|byte| *byte == 0).next().unwrap();
            if !option.eq_ignore_ascii_case(b"replace") {
                let mut message = b"Unknown option given: ".to_vec();
                message.extend_from_slice(option);
                return Err(error(&message));
            }
            replace = true;
        }
        let source = args[args.len() - 1];
        if !source.starts_with(b"#!") {
            return Err(error(b"Missing library metadata"));
        }
        let offset = source
            .iter()
            .take_while(|byte| **byte != 0)
            .position(|byte| *byte == b'\n')
            .ok_or_else(|| error(b"Invalid library metadata"))?;
        let parts = crate::protocol::inline::split_line(&source[..offset])
            .map_err(|_| error(b"Invalid library metadata"))?;
        let first = parts
            .first()
            .ok_or_else(|| error(b"Invalid library metadata"))?;
        let engine = first.get(2..).unwrap_or_default();
        let mut name = None;
        for part in &parts[1..] {
            if part
                .get(..5)
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"name="))
            {
                if name.is_some() {
                    return Err(error(
                        b"Invalid metadata value, name argument was given multiple times",
                    ));
                }
                name = Some(part[5..].to_vec());
            } else {
                let mut message = b"Invalid metadata value given: ".to_vec();
                message.extend_from_slice(part.split(|byte| *byte == 0).next().unwrap());
                return Err(error(&message));
            }
        }
        let name = name.ok_or_else(|| error(b"Library name was not given"))?;
        if !valid_name(&name) {
            return Err(error(b"Library names can only contain letters, numbers, or underscores(_) and must be at least one character long"));
        }
        if !engine.eq_ignore_ascii_case(b"lua") {
            let mut message = b"Engine '".to_vec();
            message.extend_from_slice(engine);
            message.extend_from_slice(b"' not found");
            return Err(error(&message));
        }
        Ok(Self {
            replace,
            name,
            source,
            code: &source[offset..],
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn library_input_matches_native_redis_before_compilation() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("function-input-fixtures.json")).unwrap();
        assert_eq!(fixtures["redis_version"], "8.2.11");
        assert_eq!(fixtures["cases"].as_array().unwrap().len(), 90);
        for case in fixtures["cases"].as_array().unwrap() {
            let owned: Vec<Vec<u8>> = case["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|value| {
                    let hex = value.as_str().unwrap();
                    (0..hex.len())
                        .step_by(2)
                        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                        .collect()
                })
                .collect();
            let args: Vec<_> = owned.iter().map(Vec::as_slice).collect();
            let reply = match Load::parse(&args) {
                Ok(load) => {
                    assert_eq!(load.replace, case["replace"].as_bool().unwrap());
                    assert_eq!(load.source, *args.last().unwrap());
                    assert!(load.code.starts_with(b"\n"));
                    // Valid fixture bodies all register the same simple callback.
                    // Actual Lua compilation/registration is a separate phase.
                    Reply::Bulk(Some(load.name))
                }
                Err(reply) => reply,
            };
            let mut wire = Vec::new();
            reply.encode(&mut wire);
            let wire: String = wire.iter().map(|byte| format!("{byte:02x}")).collect();
            assert_eq!(wire, case["wire"].as_str().unwrap(), "{case}");
        }
    }
    #[test]
    fn registration_arguments_match_native_redis() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("function-input-fixtures.json")).unwrap();
        let lua = super::super::sandbox::new().unwrap();
        assert_eq!(fixtures["registrations"].as_array().unwrap().len(), 58);
        for case in fixtures["registrations"].as_array().unwrap() {
            let args: mlua::Variadic<mlua::Value> = lua
                .load(format!("return {}", case["expression"].as_str().unwrap()))
                .eval()
                .unwrap();
            let reply = match registration::parse(&lua, args).unwrap() {
                Ok(function) => {
                    assert!(valid_name(&function.name));
                    assert_eq!(
                        function
                            .callback
                            .call::<i64>((lua.create_table().unwrap(), lua.create_table().unwrap()))
                            .unwrap(),
                        42
                    );
                    let hex = |bytes: &[u8]| -> String {
                        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
                    };
                    assert_eq!(hex(&function.name), case["name"].as_str().unwrap());
                    assert_eq!(
                        function.description.as_deref().map(hex),
                        case["description"].as_str().map(str::to_owned)
                    );
                    let mut flags: Vec<_> = [
                        ("no-writes", 1),
                        ("allow-oom", 2),
                        ("allow-stale", 4),
                        ("no-cluster", 8),
                        ("allow-cross-slot-keys", 16),
                    ]
                    .into_iter()
                    .filter_map(|(name, bit)| (function.flags & bit != 0).then_some(name))
                    .collect();
                    flags.sort_unstable();
                    assert_eq!(serde_json::json!(flags), case["flags"]);
                    Reply::Bulk(Some(b"lib".to_vec()))
                }
                Err(message) => {
                    error(format!("Error registering functions: ERR {message}").as_bytes())
                }
            };
            let mut wire = Vec::new();
            reply.encode(&mut wire);
            let wire: String = wire.iter().map(|byte| format!("{byte:02x}")).collect();
            assert_eq!(wire, case["wire"].as_str().unwrap(), "{case}");
        }
    }
}
