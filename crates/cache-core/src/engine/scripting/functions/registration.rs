//! Registration argument validation, independent of library publication.
use mlua::{Function, Lua, Table, Value, Variadic};

#[derive(Clone)]
pub(super) struct Registration {
    pub name: Vec<u8>,
    pub description: Option<Vec<u8>>,
    pub callback: Function,
    pub flags: u8,
}
fn string(lua: &Lua, value: Value) -> mlua::Result<Option<Vec<u8>>> {
    Ok(lua
        .coerce_string(value)?
        .map(|value| value.as_bytes().to_vec()))
}
fn flags(lua: &Lua, table: Table) -> mlua::Result<Option<u8>> {
    let mut flags = 0;
    for index in 1..=crate::protocol::MAX_FRAME {
        let value: Value = table.get(index)?;
        if value == Value::Nil {
            return Ok(Some(flags));
        }
        let Some(value) = string(lua, value)? else {
            return Ok(None);
        };
        let value = value.split(|byte| *byte == 0).next().unwrap();
        let Some((_, bit)) = [
            (b"no-writes".as_slice(), 1),
            (b"allow-oom", 2),
            (b"allow-stale", 4),
            (b"no-cluster", 8),
            (b"allow-cross-slot-keys", 16),
        ]
        .into_iter()
        .find(|(name, _)| value.eq_ignore_ascii_case(name)) else {
            return Ok(None);
        };
        flags |= bit;
    }
    Ok(None)
}
pub(super) fn parse(
    lua: &Lua,
    args: Variadic<Value>,
) -> mlua::Result<Result<Registration, &'static str>> {
    let mut name = None;
    let mut description = None;
    let mut callback = None;
    let mut bits = 0;
    match args.len() {
        1 => {
            let Value::Table(table) = &args[0] else {
                return Ok(Err("calling redis.register_function with a single argument is only applicable to Lua table (representing named arguments)."));
            };
            for pair in table.clone().pairs::<Value, Value>() {
                let (key, value) = pair?;
                let Some(key) = string(lua, key)? else {
                    return Ok(Err(
                        "named argument key given to redis.register_function is not a string",
                    ));
                };
                let key = key.split(|byte| *byte == 0).next().unwrap();
                if key.eq_ignore_ascii_case(b"function_name") {
                    name = string(lua, value)?;
                    if name.is_none() {
                        return Ok(Err("function_name argument given to redis.register_function must be a string"));
                    }
                } else if key.eq_ignore_ascii_case(b"description") {
                    description = string(lua, value)?;
                    if description.is_none() {
                        return Ok(Err("description argument given to redis.register_function must be a string"));
                    }
                } else if key.eq_ignore_ascii_case(b"callback") {
                    let Value::Function(function) = value else {
                        return Ok(Err(
                            "callback argument given to redis.register_function must be a function",
                        ));
                    };
                    callback = Some(function);
                } else if key.eq_ignore_ascii_case(b"flags") {
                    let Value::Table(table) = value else {
                        return Ok(Err("flags argument to redis.register_function must be a table representing function flags"));
                    };
                    let Some(flags) = flags(lua, table)? else {
                        return Ok(Err("unknown flag given"));
                    };
                    bits = flags;
                } else {
                    return Ok(Err("unknown argument given to redis.register_function"));
                }
            }
            if name.is_none() {
                return Ok(Err(
                    "redis.register_function must get a function name argument",
                ));
            }
            if callback.is_none() {
                return Ok(Err("redis.register_function must get a callback argument"));
            }
        }
        2 => {
            name = string(lua, args[0].clone())?;
            if name.is_none() {
                return Ok(Err(
                    "first argument to redis.register_function must be a string",
                ));
            }
            let Value::Function(function) = &args[1] else {
                return Ok(Err(
                    "second argument to redis.register_function must be a function",
                ));
            };
            callback = Some(function.clone());
        }
        _ => return Ok(Err("wrong number of arguments to redis.register_function")),
    }
    let name = name.unwrap();
    if !super::valid_name(&name) {
        return Ok(Err("Library names can only contain letters, numbers, or underscores(_) and must be at least one character long"));
    }
    Ok(Ok(Registration {
        name,
        description,
        callback: callback.unwrap(),
        flags: bits,
    }))
}
