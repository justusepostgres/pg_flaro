//! Redis Lua value/reply boundary. Raw table access never invokes user metamethods.
//! Resource limits bound both cyclic tables and exponentially repeated subtrees.
#[path = "command_reply.rs"]
pub(super) mod command;
use crate::protocol::{Reply, MAX_FRAME};
use mlua::{Lua, Table, Value};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Resp {
    Two,
    Three,
}
const MAX_DEPTH: usize = 64;
const MAX_BYTES: usize = 2 * MAX_FRAME;

struct Budget(usize);
impl Budget {
    fn take(&mut self, bytes: usize, depth: usize) -> mlua::Result<()> {
        if depth > MAX_DEPTH {
            return Err(mlua::Error::runtime(
                "Lua reply nesting exceeds configured limit",
            ));
        }
        self.0 = self
            .0
            .checked_sub(bytes)
            .ok_or_else(|| mlua::Error::runtime("Lua reply exceeds configured memory limit"))?;
        Ok(())
    }
}
fn wrapper(lua: &Lua, key: &str, value: Value) -> mlua::Result<Value> {
    let table = lua.create_table_with_capacity(0, 1)?;
    table.raw_set(key, value)?;
    Ok(Value::Table(table))
}

/// Convert a canonical reply to the script's selected RESP view. Command-specific
/// RESP3 shapes must be normalized before this boundary, independently of the
/// calling connection's protocol.
pub(super) fn to_lua(lua: &Lua, reply: &Reply, resp: Resp) -> mlua::Result<Value> {
    into_lua(lua, reply, resp, &mut Budget(MAX_BYTES), 0)
}
fn into_lua(
    lua: &Lua,
    reply: &Reply,
    resp: Resp,
    budget: &mut Budget,
    depth: usize,
) -> mlua::Result<Value> {
    budget.take(32, depth)?;
    let string = |bytes: &[u8], budget: &mut Budget| {
        budget.take(bytes.len(), depth)?;
        lua.create_string(bytes).map(Value::String)
    };
    Ok(match reply {
        Reply::Simple(s) => wrapper(lua, "ok", string(s.as_bytes(), budget)?)?,
        Reply::Error(s) => wrapper(lua, "err", string(s.as_bytes(), budget)?)?,
        Reply::OwnedSimple(s) => wrapper(lua, "ok", string(s.as_bytes(), budget)?)?,
        Reply::OwnedError(s) => wrapper(lua, "err", string(s.as_bytes(), budget)?)?,
        Reply::BinarySimple(s) => wrapper(lua, "ok", string(s, budget)?)?,
        Reply::BinaryError(s) => wrapper(lua, "err", string(s, budget)?)?,
        Reply::Bulk(Some(s)) => string(s, budget)?,
        Reply::Bulk(None) | Reply::NullArray => {
            if resp == Resp::Two {
                Value::Boolean(false)
            } else {
                Value::Nil
            }
        }
        Reply::Integer(n) => Value::Number(*n as f64),
        Reply::Boolean(b) => {
            if resp == Resp::Two {
                Value::Number(i64::from(*b) as f64)
            } else {
                Value::Boolean(*b)
            }
        }
        Reply::Double(s) => {
            if resp == Resp::Two {
                string(s.as_bytes(), budget)?
            } else {
                wrapper(
                    lua,
                    "double",
                    Value::Number(s.parse().map_err(mlua::Error::external)?),
                )?
            }
        }
        Reply::BigNumber(s) => {
            let value = string(s, budget)?;
            if resp == Resp::Two {
                value
            } else {
                wrapper(lua, "big_number", value)?
            }
        }
        Reply::Verbatim { format, text } => {
            let value = string(text, budget)?;
            if resp == Resp::Two {
                value
            } else {
                let table = lua.create_table_with_capacity(0, 2)?;
                table.raw_set("format", string(format, budget)?)?;
                table.raw_set("string", value)?;
                wrapper(lua, "verbatim_string", Value::Table(table))?
            }
        }
        Reply::Array(values) | Reply::Set(values) => {
            // Avoid reserving the entire untrusted container before accounting it.
            let table = lua.create_table()?;
            for (i, value) in values.iter().enumerate() {
                let value = into_lua(lua, value, resp, budget, depth + 1)?;
                if matches!(reply, Reply::Set(_)) && resp == Resp::Three {
                    table.raw_set(value, true)?;
                } else {
                    table.raw_set(i + 1, value)?;
                }
            }
            if matches!(reply, Reply::Set(_)) && resp == Resp::Three {
                wrapper(lua, "set", Value::Table(table))?
            } else {
                Value::Table(table)
            }
        }
        Reply::Map(pairs) => {
            let table = lua.create_table()?;
            for (i, (key, value)) in pairs.iter().enumerate() {
                let key = into_lua(lua, key, resp, budget, depth + 1)?;
                let value = into_lua(lua, value, resp, budget, depth + 1)?;
                if resp == Resp::Three {
                    table.raw_set(key, value)?;
                } else {
                    table.raw_set(i * 2 + 1, key)?;
                    table.raw_set(i * 2 + 2, value)?;
                }
            }
            if resp == Resp::Three {
                wrapper(lua, "map", Value::Table(table))?
            } else {
                Value::Table(table)
            }
        }
    })
}

/// Convert a returned Lua value, observing the script protocol (not the socket
/// protocol). Encoders subsequently down-convert canonical types for RESP2.
pub(super) fn from_lua(value: Value, resp: Resp) -> mlua::Result<Reply> {
    into_reply(value, resp, &mut Budget(MAX_BYTES), 0)
}
fn line(bytes: &[u8], c_string: bool) -> Vec<u8> {
    let bytes = if c_string {
        bytes.split(|b| *b == 0).next().unwrap()
    } else {
        bytes
    };
    bytes
        .iter()
        .map(|b| if matches!(b, b'\r' | b'\n') { b' ' } else { *b })
        .collect()
}
fn into_reply(value: Value, resp: Resp, budget: &mut Budget, depth: usize) -> mlua::Result<Reply> {
    budget.take(32, depth)?;
    Ok(match value {
        Value::String(s) => {
            budget.take(s.as_bytes().len(), depth)?;
            Reply::Bulk(Some(s.as_bytes().to_vec()))
        }
        Value::Boolean(b) if resp == Resp::Three => Reply::Boolean(b),
        Value::Boolean(true) => Reply::Integer(1),
        Value::Boolean(false) => Reply::Bulk(None),
        Value::Integer(n) => Reply::Integer(n),
        Value::Number(n) => Reply::Integer(n as i64),
        Value::Table(table) => table_reply(table, resp, budget, depth)?,
        _ => Reply::Bulk(None),
    })
}
fn table_reply(table: Table, resp: Resp, budget: &mut Budget, depth: usize) -> mlua::Result<Reply> {
    for (name, error) in [("err", true), ("ok", false)] {
        if let Value::String(s) = table.raw_get::<Value>(name)? {
            budget.take(s.as_bytes().len(), depth)?;
            let bytes = line(&s.as_bytes(), true);
            return Ok(if error {
                Reply::BinaryError(bytes)
            } else {
                Reply::BinarySimple(bytes)
            });
        }
    }
    let number = match table.raw_get::<Value>("double")? {
        Value::Number(n) => Some(n),
        Value::Integer(n) => Some(n as f64),
        _ => None,
    };
    if let Some(number) = number {
        return Ok(Reply::Double(if number.is_nan() {
            "nan".into()
        } else {
            crate::protocol::number::double(number)
        }));
    }
    if let Value::String(s) = table.raw_get::<Value>("big_number")? {
        budget.take(s.as_bytes().len(), depth)?;
        return Ok(Reply::BigNumber(line(&s.as_bytes(), false)));
    }
    if let Value::Table(verbatim) = table.raw_get::<Value>("verbatim_string")? {
        if let (Value::String(format), Value::String(text)) =
            (verbatim.raw_get("format")?, verbatim.raw_get("string")?)
        {
            budget.take(text.as_bytes().len(), depth)?;
            let mut tag = [b' '; 3];
            for (out, byte) in tag
                .iter_mut()
                .zip(format.as_bytes().iter().take_while(|b| **b != 0))
            {
                *out = *byte;
            }
            return Ok(Reply::Verbatim {
                format: tag,
                text: text.as_bytes().to_vec(),
            });
        }
    }
    if let Value::Table(map) = table.raw_get::<Value>("map")? {
        let mut pairs = Vec::new();
        for pair in map.pairs::<Value, Value>() {
            let (key, value) = pair?;
            pairs.push((
                into_reply(key, resp, budget, depth + 1)?,
                into_reply(value, resp, budget, depth + 1)?,
            ));
        }
        return Ok(Reply::Map(pairs));
    }
    if let Value::Table(set) = table.raw_get::<Value>("set")? {
        let mut values = Vec::new();
        for pair in set.pairs::<Value, Value>() {
            let (key, _) = pair?;
            values.push(into_reply(key, resp, budget, depth + 1)?);
        }
        return Ok(Reply::Set(values));
    }
    let mut values = Vec::new();
    for index in 1.. {
        let value = table.raw_get::<Value>(index)?;
        if value.is_nil() {
            break;
        }
        values.push(into_reply(value, resp, budget, depth + 1)?);
    }
    Ok(Reply::Array(values))
}

#[cfg(test)]
mod tests {
    use super::*;
    use mlua::{LuaOptions, StdLib};

    fn lua() -> Lua {
        let lua = Lua::new_with(
            StdLib::TABLE | StdLib::STRING | StdLib::MATH,
            LuaOptions::default(),
        )
        .unwrap();
        lua.set_memory_limit(16 * MAX_FRAME).unwrap();
        lua
    }
    fn eval(lua: &Lua, source: &str, resp: Resp) -> mlua::Result<Reply> {
        from_lua(lua.load(source).eval::<Value>()?, resp)
    }
    #[test]
    fn return_values_match_native_redis_8211_in_both_protocols() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("reply-fixtures.json")).unwrap();
        assert_eq!(fixtures["redis_version"], "8.2.11");
        let lua = lua();
        let cases = fixtures["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 244);
        for case in cases {
            let script_resp = if case["script_resp"] == 3 {
                Resp::Three
            } else {
                Resp::Two
            };
            let source = format!("return {}", case["expression"].as_str().unwrap());
            let reply = eval(&lua, &source, script_resp).unwrap();
            let mut wire = Vec::new();
            if case["client_resp"] == 3 {
                crate::protocol::resp3::encode(&[b"EVAL"], &reply, &mut wire);
            } else {
                reply.encode(&mut wire);
            }
            let wire: String = wire.iter().map(|b| format!("{b:02x}")).collect();
            assert_eq!(wire, case["wire"].as_str().unwrap(), "{case}");
        }
    }
    #[test]
    fn command_reply_conversion_observes_script_protocol_and_preserves_binary() {
        let lua = lua();
        let replies = [
            Reply::Simple("OK"),
            Reply::Error("WRONGTYPE test"),
            Reply::Bulk(Some(vec![0, 255, 13, 10])),
            Reply::Bulk(None),
            Reply::Integer(9007199254740993),
            Reply::Boolean(false),
            Reply::Double("1.25".into()),
            Reply::BigNumber(b"12345678901234567890".to_vec()),
            Reply::Verbatim {
                format: *b"txt",
                text: vec![0, 255],
            },
            Reply::Array(vec![
                Reply::Integer(2),
                Reply::Bulk(None),
                Reply::Integer(3),
            ]),
            Reply::Map(vec![(
                Reply::Bulk(Some(b"field".to_vec())),
                Reply::Integer(42),
            )]),
            Reply::Set(vec![Reply::Bulk(Some(b"member".to_vec()))]),
        ];
        for resp in [Resp::Two, Resp::Three] {
            let table = lua.create_table().unwrap();
            for (i, reply) in replies.iter().enumerate() {
                table
                    .raw_set(i + 1, to_lua(&lua, reply, resp).unwrap())
                    .unwrap();
            }
            lua.globals().set("replies", table).unwrap();
            let checks = if resp == Resp::Two {
                "return {replies[1].ok,replies[2].err,replies[3],replies[4]==false,replies[5],replies[6],type(replies[7]),replies[8],replies[9],replies[10][2]==false,replies[11][1],replies[12][1]}"
            } else {
                "return {replies[1].ok,replies[2].err,replies[3],replies[4]==nil,replies[5],replies[6],type(replies[7].double),replies[8].big_number,replies[9].verbatim_string.string,replies[10][2]==nil,replies[11].map.field,replies[12].set.member}"
            };
            let Reply::Array(values) = eval(&lua, checks, Resp::Two).unwrap() else {
                panic!()
            };
            assert_eq!(values[0], Reply::Bulk(Some(b"OK".to_vec())));
            assert_eq!(values[1], Reply::Bulk(Some(b"WRONGTYPE test".to_vec())));
            assert_eq!(values[2], Reply::Bulk(Some(vec![0, 255, 13, 10])));
            assert_eq!(values[3], Reply::Integer(1));
            // Lua 5.1 uses doubles, including for Redis integer replies.
            assert_eq!(values[4], Reply::Integer(9007199254740992));
            assert_eq!(
                values[5],
                if resp == Resp::Two {
                    Reply::Integer(0)
                } else {
                    Reply::Bulk(None)
                }
            );
            assert_eq!(
                values[6],
                Reply::Bulk(Some(if resp == Resp::Two {
                    b"string".to_vec()
                } else {
                    b"number".to_vec()
                }))
            );
            assert_eq!(
                values[7],
                Reply::Bulk(Some(b"12345678901234567890".to_vec()))
            );
            assert_eq!(values[8], Reply::Bulk(Some(vec![0, 255])));
            assert_eq!(values[9], Reply::Integer(1));
            assert_eq!(
                values[10],
                if resp == Resp::Two {
                    Reply::Bulk(Some(b"field".to_vec()))
                } else {
                    Reply::Integer(42)
                }
            );
            assert_eq!(
                values[11],
                if resp == Resp::Two {
                    Reply::Bulk(Some(b"member".to_vec()))
                } else {
                    Reply::Integer(1)
                }
            );
        }
    }
    #[test]
    fn cycles_exponential_aliases_and_large_strings_are_bounded() {
        let lua = lua();
        for source in [
            "local a={};a[1]=a;return a",
            "local a={map={}};a.map.x=a;return a",
            "local a={set={}};a.set[a]=true;return a",
            "local a={1};for i=1,20 do a={a,a} end;return a",
            "return string.rep('x',2097152)",
        ] {
            assert!(eval(&lua, source, Resp::Three).is_err(), "{source}");
        }
        // A repeated acyclic table is allowed and converted independently.
        assert_eq!(
            eval(&lua, "local a={1};return {a,a}", Resp::Three).unwrap(),
            Reply::Array(vec![
                Reply::Array(vec![Reply::Integer(1)]),
                Reply::Array(vec![Reply::Integer(1)])
            ])
        );
        assert!(to_lua(&lua, &Reply::Bulk(Some(vec![0; MAX_BYTES])), Resp::Two).is_err());
    }
}
