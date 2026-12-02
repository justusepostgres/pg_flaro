//! Redis Lua logging, directed to the embedding process's stderr.
use mlua::{Lua, Table, Value, Variadic};
use std::io::Write;

pub(super) fn install(lua: &Lua, redis: &Table) -> mlua::Result<()> {
    for (level, name) in ["LOG_DEBUG", "LOG_VERBOSE", "LOG_NOTICE", "LOG_WARNING"]
        .iter()
        .enumerate()
    {
        redis.raw_set(*name, level)?;
    }
    let log = lua.create_function(|lua, args: Variadic<Value>| {
        let level = if args.len() < 2 {
            return error(lua, "ERR redis.log() requires two arguments or more.");
        } else if let Some(level) = lua.coerce_number(args[0].clone())? {
            level as i32
        } else {
            return error(lua, "ERR First argument must be a number (log level).");
        };
        if !(0..=3).contains(&level) {
            return error(lua, "ERR Invalid log level.");
        }
        // Match Redis's default notice threshold. No CONFIG verbosity API yet.
        if level < 2 {
            return Ok(Value::Nil);
        }
        let mut bytes = Vec::new();
        for (index, arg) in args.iter().skip(1).enumerate() {
            if let Some(text) = lua.coerce_string(arg.clone())? {
                if bytes
                    .len()
                    .saturating_add(text.as_bytes().len())
                    .saturating_add(1)
                    > crate::protocol::MAX_FRAME
                {
                    return error(lua, "ERR Lua log message exceeds configured size limit");
                }
                // Spacing follows argument position even if earlier values are
                // non-coercible. tostring/metamethods are deliberately unused.
                if index != 0 {
                    bytes.push(b' ');
                }
                bytes.extend_from_slice(&text.as_bytes());
            }
        }
        let mut output = std::io::stderr().lock();
        emit(&mut output, level, &bytes);
        Ok(Value::Nil)
    })?;
    redis.raw_set("log", super::errors::raising(lua, log, true)?)?;
    Ok(())
}
fn error(lua: &Lua, message: &str) -> mlua::Result<Value> {
    let value = lua.create_table_with_capacity(0, 1)?;
    value.raw_set("err", message)?;
    Ok(Value::Table(value))
}
fn emit(output: &mut impl Write, level: i32, bytes: &[u8]) {
    let bytes = bytes.split(|byte| *byte == 0).next().unwrap();
    // A failed log destination must not abort a script, matching serverLogRaw.
    let _ = (|| -> std::io::Result<()> {
        write!(
            output,
            "pg_cache lua {}: ",
            if level == 3 { "warning" } else { "notice" }
        )?;
        output.write_all(bytes)?;
        output.write_all(b"\n")?;
        output.flush()
    })();
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn logs_preserve_bytes_and_truncate_at_c_terminator() {
        let mut output = Vec::new();
        emit(&mut output, 3, b"a\xff\nline\0ignored");
        assert_eq!(output, b"pg_cache lua warning: a\xff\nline\n");
        // Logging failure is intentionally non-fatal.
        emit(
            &mut std::io::Cursor::new(&mut [0u8; 0][..]),
            2,
            b"unwritable",
        );
    }
}
