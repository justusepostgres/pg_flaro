//! Compile and stage a library without publishing any functions to callers.
use super::{registration, Load};
use crate::protocol::Reply;
use mlua::{Function, Lua, Table, Value, Variadic};
use std::{
    cell::RefCell,
    collections::BTreeMap,
    rc::Rc,
    sync::atomic::AtomicBool,
    time::{Duration, Instant},
};

unsafe extern "C-unwind" {
    fn lua_pgcache_load_library(state: *mut mlua::ffi::lua_State) -> std::ffi::c_int;
    fn lua_pgcache_library_lookup(state: *mut mlua::ffi::lua_State) -> std::ffi::c_int;
}

#[derive(Clone)]
pub(super) struct Staged {
    pub functions: BTreeMap<Vec<u8>, registration::Registration>,
    // Private indirection lets the owner install the runtime API after loading,
    // without exposing a mutable table or changing the frozen environment.
    pub lookup: Table,
}

fn failure(lua: &Lua, message: &str) -> mlua::Result<Value> {
    let table = lua.create_table()?;
    table.raw_set("err", format!("ERR {message}"))?;
    Ok(Value::Table(table))
}

pub(super) fn stage(lua: &Lua, load: &Load<'_>) -> mlua::Result<Result<Staged, Reply>> {
    stage_with_timeout(lua, load, Some(Duration::from_millis(500)))
}

pub(super) fn stage_with_timeout(
    lua: &Lua,
    load: &Load<'_>,
    timeout: Option<Duration>,
) -> mlua::Result<Result<Staged, Reply>> {
    let pending = Rc::new(RefCell::new(Some(BTreeMap::new())));
    let registrations = pending.clone();
    let register = lua.create_function(move |lua, args: Variadic<Value>| {
        if registrations.borrow().is_none() {
            return failure(
                lua,
                "redis.register_function can only be called on FUNCTION LOAD command",
            );
        }
        let function = match registration::parse(lua, args)? {
            Ok(function) => function,
            Err(message) => return failure(lua, message),
        };
        let mut pending = registrations.borrow_mut();
        let pending = pending.as_mut().expect("active registration context");
        let key = function.name.clone();
        if pending.contains_key(&key) {
            return failure(lua, "Function already exists in the library");
        }
        pending.insert(key, function);
        Ok(Value::Nil)
    })?;
    let redis = lua.create_table()?;
    redis.raw_set(
        "register_function",
        super::super::errors::raising(lua, register, true)?,
    )?;
    super::super::logging::install(lua, &redis)?;
    redis.raw_set("REDIS_VERSION", "8.2.11")?;
    redis.raw_set("REDIS_VERSION_NUM", 0x0008_020b)?;
    let api = lua.create_table()?;
    api.raw_set("redis", redis.clone())?;
    let lookup = lua.create_table()?;
    lookup.raw_set(1, api.clone())?;
    // SAFETY: both factories use the pinned Lua ABI under protected calls.
    let index: Function =
        unsafe { lua.create_c_function(lua_pgcache_library_lookup)? }.call(lookup.clone())?;
    let meta = lua.create_table()?;
    meta.raw_set("__index", index)?;
    let env = lua.create_table()?;
    env.set_metatable(Some(meta))?;
    let redis_lookup = lua.create_table()?;
    redis_lookup.raw_set(1, redis.clone())?;
    let redis_meta = lua.create_table()?;
    let index: Function =
        unsafe { lua.create_c_function(lua_pgcache_library_lookup)? }.call(redis_lookup)?;
    redis_meta.raw_set("__index", index)?;
    redis.set_metatable(Some(redis_meta))?;
    super::super::sandbox::freeze_table(lua, api)?;
    super::super::sandbox::freeze_table(lua, env.clone())?;
    let function = match lua
        .load(load.code)
        .set_name("@user_function")
        .set_environment(env)
        .into_function()
    {
        Ok(function) => function,
        Err(mlua::Error::SyntaxError { message, .. }) => {
            return Ok(Err(super::error(
                format!("Error compiling function: {message}").as_bytes(),
            )));
        }
        Err(error) => return Err(error),
    };
    let runner = unsafe { lua.create_c_function(lua_pgcache_load_library)? };
    let cancel = AtomicBool::new(false);
    let result = super::super::limits::run_recorded(
        lua,
        super::super::limits::Limits {
            instructions: None,
            deadline: timeout.map(|duration| Instant::now() + duration),
            cancel: &cancel,
            policy: None,
            control: None,
            service: None,
        },
        || runner.call::<(bool, Value)>(function),
    )
    .0;
    // Close registration before inspecting errors, and release staged callbacks
    // on every failure. A callback retaining the registration API cannot use it.
    let functions = pending.borrow_mut().take().unwrap();
    match result {
        Ok((true, _)) if functions.is_empty() => Ok(Err(super::error(b"No functions registered"))),
        Ok((true, _)) => Ok(Ok(Staged { functions, lookup })),
        Ok((false, value)) => {
            if let Value::Error(error) = value {
                return Err(*error);
            }
            let message = if let Value::Table(table) = value {
                lua.coerce_string(table.get::<Value>("err")?)?
                    .map(|s| s.as_bytes().to_vec())
                    .unwrap_or_else(|| b"ERR unknown error".to_vec())
            } else {
                let mut message = b"ERR ".to_vec();
                if let Some(text) = lua.coerce_string(value)? {
                    message.extend_from_slice(&text.as_bytes());
                }
                message
            };
            let mut output = b"Error registering functions: ".to_vec();
            output.extend_from_slice(message.split(|byte| *byte == 0).next().unwrap());
            Ok(Err(super::error(&output)))
        }
        Err(super::super::limits::Error::Interrupted(super::super::limits::Reason::Deadline)) => {
            Ok(Err(super::error(
                b"Error registering functions: ERR FUNCTION LOAD timeout",
            )))
        }
        Err(super::super::limits::Error::Lua(error)) => Err(error),
        Err(_) => Err(mlua::Error::RuntimeError(
            "unexpected library loading interruption".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn staged_loading_matches_native_and_recovers_after_failure() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../function-input-fixtures.json")).unwrap();
        let lua = super::super::super::sandbox::new().unwrap();
        let mut cases: Vec<(String, String)> = fixtures["registrations"]
            .as_array()
            .unwrap()
            .iter()
            .map(|case| {
                (
                    format!(
                        "#!lua name=lib\nredis.register_function({})",
                        case["expression"].as_str().unwrap()
                    ),
                    case["wire"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        cases.extend(
            fixtures["libraries"]
                .as_array()
                .unwrap()
                .iter()
                .map(|case| {
                    (
                        case["source"].as_str().unwrap().to_owned(),
                        case["wire"].as_str().unwrap().to_owned(),
                    )
                }),
        );
        assert_eq!(cases.len(), 83);
        for (source, expected) in cases {
            let load = Load::parse(&[b"FUNCTION", b"LOAD", source.as_bytes()]).unwrap();
            let reply = match stage(&lua, &load).unwrap() {
                Ok(staged) => {
                    assert!(!staged.functions.is_empty());
                    Reply::Bulk(Some(load.name))
                }
                Err(error) => error,
            };
            let mut wire = Vec::new();
            reply.encode(&mut wire);
            let wire: String = wire.iter().map(|byte| format!("{byte:02x}")).collect();
            assert_eq!(wire, expected, "{source}");
        }
        let load = Load::parse(&[
            b"FUNCTION",
            b"LOAD",
            b"#!lua name=lib\nredis.register_function('f',function() return answer end)",
        ])
        .unwrap();
        let staged = stage(&lua, &load).unwrap().unwrap();
        let runtime = lua.create_table().unwrap();
        runtime.raw_set("answer", 42).unwrap();
        staged.lookup.raw_set(1, runtime).unwrap();
        assert_eq!(
            staged.functions[b"f".as_slice()]
                .callback
                .call::<i64>(())
                .unwrap(),
            42
        );
        let load = Load::parse(&[b"FUNCTION", b"LOAD", b"#!lua name=lib\nlocal register=redis.register_function; register('f',function() register('g',function() end) end)"]).unwrap();
        let staged = stage(&lua, &load).unwrap().unwrap();
        // Retaining the C registration closure cannot reopen a finished load.
        let runner = unsafe { lua.create_c_function(lua_pgcache_load_library).unwrap() };
        let (ok, result): (bool, Table) = runner
            .call(staged.functions[b"f".as_slice()].callback.clone())
            .unwrap();
        assert!(!ok);
        assert_eq!(
            result.get::<String>("err").unwrap(),
            "ERR redis.register_function can only be called on FUNCTION LOAD command"
        );
        assert_eq!(staged.functions.len(), 1);
    }
}
