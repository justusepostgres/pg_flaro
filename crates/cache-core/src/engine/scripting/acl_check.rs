//! Permission probing for the current invocation, without command dispatch. This catalog
//! describes Redis command identities, not the extension's executable subset.
use mlua::{Lua, Table, Value, Variadic};
use std::{collections::HashMap, sync::OnceLock};

pub(super) const POLICY: &str = "pgflaro.script.acl_policy";

type Commands = HashMap<String, (i64, HashMap<String, i64>)>;
fn arity(args: &[Vec<u8>]) -> Option<i64> {
    static COMMANDS: OnceLock<Commands> = OnceLock::new();
    let commands = COMMANDS.get_or_init(|| {
        serde_json::from_str(include_str!("acl-commands.json")).expect("generated Redis catalog")
    });
    let name = std::str::from_utf8(&args[0]).ok()?.to_ascii_lowercase();
    let (arity, children) = commands.get(&name)?;
    if args.len() > 1 && !children.is_empty() {
        let child = std::str::from_utf8(&args[1]).ok()?.to_ascii_lowercase();
        children.get(&child).copied()
    } else {
        Some(*arity)
    }
}
pub(super) fn install(lua: &Lua, redis: &Table) -> mlua::Result<()> {
    let check = lua.create_function(|lua, values: Variadic<Value>| {
        let mut permitted = true;
        let error = match super::runtime::arguments(values) {
            Err(error) => Some(error),
            Ok(args) => match arity(&args) {
                None => Some("ERR Invalid command passed to redis.acl_check_cmd()"),
                Some(arity)
                    if (arity > 0 && args.len() != arity as usize)
                        || (arity < 0 && args.len() < arity.unsigned_abs() as usize) =>
                {
                    Some("ERR Wrong number of args for redis.acl_check_cmd()")
                }
                Some(_) => {
                    if let Value::Function(check) = lua.named_registry_value::<Value>(POLICY)? {
                        let values = args
                            .iter()
                            .map(|arg| lua.create_string(arg))
                            .collect::<mlua::Result<Vec<_>>>()?;
                        permitted = check.call(values)?;
                    }
                    None
                }
            },
        };
        if let Some(error) = error {
            let table = lua.create_table()?;
            table.raw_set("err", error)?;
            Ok(Value::Table(table))
        } else {
            Ok(Value::Boolean(permitted))
        }
    })?;
    redis.raw_set("acl_check_cmd", super::errors::raising(lua, check, false)?)
}
