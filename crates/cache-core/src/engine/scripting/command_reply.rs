//! Build Lua values directly from the shared RESP3 shape traversal.
use super::{to_lua, wrapper, Budget, Resp, MAX_BYTES};
use crate::protocol::{
    resp3::{self, Container, Sink},
    Reply,
};
use mlua::{Lua, Table, Value};

struct Frame {
    kind: Container,
    table: Table,
    next: usize,
    key: Option<Value>,
}
struct LuaSink<'a> {
    lua: &'a Lua,
    budget: Budget,
    stack: Vec<Frame>,
    root: Option<Value>,
}
impl LuaSink<'_> {
    fn push(&mut self, value: Value) -> mlua::Result<()> {
        if let Some(frame) = self.stack.last_mut() {
            match frame.kind {
                Container::Array => {
                    frame.table.raw_set(frame.next, value)?;
                    frame.next += 1;
                }
                Container::Map => {
                    if let Some(key) = frame.key.take() {
                        frame.table.raw_set(key, value)?;
                    } else {
                        frame.key = Some(value);
                    }
                }
                Container::Set => frame.table.raw_set(value, true)?,
            }
        } else {
            self.root = Some(value);
        }
        Ok(())
    }
}
impl Sink for LuaSink<'_> {
    type Error = mlua::Error;
    fn start(&mut self, kind: Container, _len: usize) -> mlua::Result<()> {
        self.budget.take(128, self.stack.len())?;
        self.stack.push(Frame {
            kind,
            table: self.lua.create_table()?,
            next: 1,
            key: None,
        });
        Ok(())
    }
    fn end(&mut self) -> mlua::Result<()> {
        let frame = self
            .stack
            .pop()
            .ok_or_else(|| mlua::Error::runtime("unbalanced reply container"))?;
        if frame.key.is_some() {
            return Err(mlua::Error::runtime("incomplete reply map"));
        }
        let table = Value::Table(frame.table);
        let value = match frame.kind {
            Container::Array => table,
            Container::Map => wrapper(self.lua, "map", table)?,
            Container::Set => wrapper(self.lua, "set", table)?,
        };
        self.push(value)
    }
    fn scalar(&mut self, reply: &Reply) -> mlua::Result<()> {
        let bytes = match reply {
            Reply::Simple(s) | Reply::Error(s) => s.len(),
            Reply::OwnedSimple(s) | Reply::OwnedError(s) | Reply::Double(s) => s.len(),
            Reply::BinarySimple(s)
            | Reply::BinaryError(s)
            | Reply::BigNumber(s)
            | Reply::Bulk(Some(s)) => s.len(),
            Reply::Verbatim { text, .. } => text.len() + 3,
            _ => 0,
        };
        self.budget.take(128 + bytes, self.stack.len())?;
        self.push(to_lua(self.lua, reply, Resp::Three)?)
    }
    fn double(&mut self, text: &[u8]) -> mlua::Result<()> {
        self.budget.take(128, self.stack.len())?;
        let number = std::str::from_utf8(text)
            .map_err(mlua::Error::external)?
            .parse::<f64>()
            .map_err(mlua::Error::external)?;
        self.push(wrapper(self.lua, "double", Value::Number(number))?)
    }
}
/// The script's RESP version controls this conversion, never the client socket.
/// Reuses the network encoder's shape definitions without copying the reply tree
/// or allocating/parsing a wire buffer.
pub(in crate::engine::scripting) fn to_lua_command(
    lua: &Lua,
    args: &[&[u8]],
    reply: &Reply,
    resp: Resp,
) -> mlua::Result<Value> {
    if resp == Resp::Two {
        return to_lua(lua, reply, resp);
    }
    let mut sink = LuaSink {
        lua,
        budget: Budget(MAX_BYTES),
        stack: Vec::new(),
        root: None,
    };
    resp3::visit(args, reply, &mut sink)?;
    sink.root
        .ok_or_else(|| mlua::Error::runtime("missing command reply"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::Engine;
    use mlua::{LuaOptions, StdLib};

    #[test]
    fn command_values_match_native_redis_lua_in_both_protocols() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("command-reply-fixtures.json")).unwrap();
        assert_eq!(fixtures["redis_version"], "8.2.11");
        let cases = fixtures["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 168);
        let lua = Lua::new_with(StdLib::NONE, LuaOptions::default()).unwrap();
        lua.set_memory_limit(16 * 1024 * 1024).unwrap();
        for case in cases {
            let mut engine = Engine::new(4 * 1024 * 1024);
            for setup in fixtures["setup"].as_array().unwrap() {
                let args: Vec<_> = setup
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|s| s.as_str().unwrap().as_bytes())
                    .collect();
                let reply = engine.execute(&args, 0, |_| true);
                assert!(
                    !matches!(reply, Reply::Error(_) | Reply::OwnedError(_)),
                    "setup: {setup}"
                );
            }
            let args: Vec<_> = case["command"]
                .as_array()
                .unwrap()
                .iter()
                .map(|s| s.as_str().unwrap().as_bytes())
                .collect();
            let reply = engine.execute(&args, 0, |_| true);
            let resp = if case["script_resp"] == 3 {
                Resp::Three
            } else {
                Resp::Two
            };
            let value = to_lua_command(&lua, &args, &reply, resp).unwrap();
            let returned = super::super::from_lua(value, resp).unwrap();
            let mut wire = Vec::new();
            if case["client_resp"] == 3 {
                resp3::encode(&[b"EVAL"], &returned, &mut wire);
            } else {
                returned.encode(&mut wire);
            }
            let wire: String = wire.iter().map(|b| format!("{b:02x}")).collect();
            assert_eq!(wire, case["wire"].as_str().unwrap(), "{case}");
        }
    }
    #[test]
    fn resp3_conversion_stops_at_budget_and_depth_limits() {
        let lua = Lua::new();
        let reply = Reply::Array(
            (0..20000)
                .map(|_| Reply::Bulk(Some(vec![b'x'; 128])))
                .collect(),
        );
        assert!(to_lua_command(&lua, &[b"SMEMBERS", b"set"], &reply, Resp::Three).is_err());
        let mut nested = Reply::Integer(1);
        for _ in 0..80 {
            nested = Reply::Array(vec![nested]);
        }
        assert!(to_lua_command(&lua, &[b"EVAL"], &nested, Resp::Three).is_err());
        // Conversion failure leaves the VM usable for the next request.
        assert_eq!(
            super::super::from_lua(
                to_lua_command(&lua, &[b"GET", b"k"], &Reply::Bulk(None), Resp::Three).unwrap(),
                Resp::Three
            )
            .unwrap(),
            Reply::Bulk(None)
        );
    }
}
