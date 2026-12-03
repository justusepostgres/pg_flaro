//! Redis's script-local hashing and reply constructors.
use mlua::{Lua, Table, Value, Variadic};
use sha1::{Digest, Sha1};

fn field(lua: &Lua, key: &str, bytes: &[u8]) -> mlua::Result<Value> {
    let result = lua.create_table_with_capacity(0, 1)?;
    result.raw_set(key, lua.create_string(bytes)?)?;
    Ok(Value::Table(result))
}
fn error_message(bytes: &[u8]) -> Vec<u8> {
    // error_reply uses C-string semantics and accepts an optional RESP '-'.
    let bytes = bytes.split(|byte| *byte == 0).next().unwrap();
    let bytes = bytes.strip_prefix(b"-").unwrap_or(bytes);
    let (code, message) = match bytes.iter().position(|byte| *byte == b' ') {
        Some(index) => (&bytes[..index], &bytes[index + 1..]),
        None => (b"ERR".as_slice(), bytes),
    };
    let start = message
        .iter()
        .position(|byte| !matches!(byte, b'\r' | b'\n'))
        .unwrap_or(message.len());
    let end = message
        .iter()
        .rposition(|byte| !matches!(byte, b'\r' | b'\n'))
        .map_or(start, |index| index + 1);
    let mut result = Vec::with_capacity(code.len() + 1 + end - start);
    result.extend_from_slice(code);
    result.push(b' ');
    result.extend_from_slice(&message[start..end]);
    result
}
pub(super) fn install(lua: &Lua, redis: &Table) -> mlua::Result<()> {
    super::logging::install(lua, redis)?;
    // Since Redis 7 this deprecated API is an unconditional true-valued no-op,
    // including after writes. It does not change persistence admission.
    redis.raw_set(
        "replicate_commands",
        lua.create_function(|_, (): ()| Ok(true))?,
    )?;
    // Normal (non-debugger) execution accepts arbitrary arguments without
    // stringifying them. debug returns zero Lua values, breakpoint one false.
    redis.raw_set("debug", lua.create_function(|_, (): ()| Ok(()))?)?;
    redis.raw_set("breakpoint", lua.create_function(|_, (): ()| Ok(false))?)?;
    // The Redis API compatibility target, not the extension package version.
    redis.raw_set("REDIS_VERSION", "8.2.11")?;
    redis.raw_set("REDIS_VERSION_NUM", 0x0008_020b)?;
    for (name, key) in [("status_reply", "ok"), ("error_reply", "err")] {
        let function = lua.create_function(move |lua, args: Variadic<Value>| {
            if args.len() != 1 {
                return field(lua, "err", b"ERR wrong number or type of arguments");
            }
            let Value::String(text) = &args[0] else {
                return field(lua, "err", b"ERR wrong number or type of arguments");
            };
            if key == "err" {
                field(lua, key, &error_message(&text.as_bytes()))
            } else {
                field(lua, key, &text.as_bytes())
            }
        })?;
        redis.raw_set(name, function)?;
    }
    let hash = lua.create_function(|lua, args: Variadic<Value>| {
        if args.len() != 1 {
            return field(lua, "err", b"ERR wrong number of arguments");
        }
        // lua_tolstring coerces numbers with Lua's own formatting. Other types
        // have a null pointer and zero length, so Redis hashes the empty string.
        // Canonicalize NaN across x86_64 (-nan) and arm64 (nan).
        let digest = match &args[0] {
            Value::Number(n) if n.is_nan() => Sha1::digest(b"nan"),
            _ => match lua.coerce_string(args[0].clone())? {
                Some(text) => Sha1::digest(text.as_bytes()),
                None => Sha1::digest([]),
            },
        };
        Ok(Value::String(lua.create_string(format!("{digest:x}"))?))
    })?;
    redis.raw_set("sha1hex", super::errors::raising(lua, hash, false)?)?;
    Ok(())
}
