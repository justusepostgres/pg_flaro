//! Host-controlled Lua initialization. Seal after installing the Redis API,
//! before allowing user code to execute. No proxy tables are involved.
use mlua::{Lua, LuaOptions, StdLib, Table, Value};
use std::collections::HashSet;

unsafe extern "C" {
    fn lua_pgcache_freeze(state: *mut mlua::ffi::lua_State, index: i32);
    fn lua_pgcache_setargs(state: *mut mlua::ffi::lua_State) -> i32;
}
unsafe extern "C-unwind" {
    fn luaopen_pgcache_random(state: *mut mlua::ffi::lua_State) -> std::ffi::c_int;
    fn luaopen_bit(state: *mut mlua::ffi::lua_State) -> std::ffi::c_int;
    fn luaopen_cjson(state: *mut mlua::ffi::lua_State) -> std::ffi::c_int;
    fn luaopen_cmsgpack(state: *mut mlua::ffi::lua_State) -> std::ffi::c_int;
    fn luaopen_struct(state: *mut mlua::ffi::lua_State) -> std::ffi::c_int;
}
const BUILTINS: &[&str] = &[
    "xpcall",
    "tostring",
    "setmetatable",
    "next",
    "assert",
    "tonumber",
    "rawequal",
    "collectgarbage",
    "getmetatable",
    "rawset",
    "pcall",
    "coroutine",
    "type",
    "_G",
    "select",
    "unpack",
    "gcinfo",
    "pairs",
    "rawget",
    "loadstring",
    "ipairs",
    "_VERSION",
    "load",
    "error",
    "string",
    "math",
    "table",
    "os",
];

pub(super) fn new() -> mlua::Result<Lua> {
    let lua = Lua::new_with(
        StdLib::TABLE | StdLib::STRING | StdLib::MATH | StdLib::OS,
        LuaOptions::default(),
    )?;
    lua.set_memory_limit(16 * 1024 * 1024)?;
    let globals = lua.globals();
    // Do not rely on the default library set to remain constant across upgrades.
    let keys: Vec<Value> = globals
        .clone()
        .pairs::<Value, Value>()
        .map(|p| p.map(|(k, _)| k))
        .collect::<mlua::Result<_>>()?;
    for key in keys {
        let keep = match &key {
            Value::String(s) => BUILTINS
                .iter()
                .any(|name| s.as_bytes().as_ref() == name.as_bytes()),
            _ => false,
        };
        if !keep {
            globals.raw_set(key, Value::Nil)?;
        }
    }
    let os: Table = globals.raw_get("os")?;
    let clock: Value = os.raw_get("clock")?;
    let restricted = lua.create_table()?;
    restricted.raw_set("clock", clock)?;
    globals.raw_set("os", restricted)?;
    // SAFETY: these pinned Lua libraries use the same VM ABI and allocator.
    // Function::call supplies the protected Lua boundary for allocation/errors.
    for (name, open) in [
        ("bit", luaopen_bit as mlua::ffi::lua_CFunction),
        ("cjson", luaopen_cjson as mlua::ffi::lua_CFunction),
        ("cmsgpack", luaopen_cmsgpack as mlua::ffi::lua_CFunction),
        ("struct", luaopen_struct as mlua::ffi::lua_CFunction),
    ] {
        let library = unsafe { lua.create_c_function(open)? }.call::<Table>(())?;
        globals.raw_set(name, library)?;
    }
    // SAFETY: this initializer installs Lua C closures sharing VM-owned state.
    unsafe { lua.create_c_function(luaopen_pgcache_random)? }.call::<()>(())?;
    Ok(lua)
}

fn freeze(lua: &Lua, table: Table, visited: &mut HashSet<usize>) -> mlua::Result<()> {
    if !visited.insert(table.to_pointer() as usize) {
        return Ok(());
    }
    // SAFETY: exec_raw pushes this VM's table on the protected Lua stack. The
    // pinned C API only sets its flag, without allocation, callbacks or longjmp.
    unsafe {
        lua.exec_raw::<()>(table.clone(), |state| lua_pgcache_freeze(state, -1))?;
    }
    for pair in table.clone().pairs::<Value, Value>() {
        if let (_, Value::Table(child)) = pair? {
            freeze(lua, child, visited)?;
        }
    }
    if let Some(meta) = table.metatable() {
        freeze(lua, meta, visited)?;
    }
    Ok(())
}

pub(super) fn freeze_table(lua: &Lua, table: Table) -> mlua::Result<()> {
    freeze(lua, table, &mut HashSet::new())
}

pub(super) fn seal(lua: &Lua) -> mlua::Result<()> {
    // Reserve slots before freezing globals. Actual per-run arrays are installed
    // afterward and remain mutable, matching Redis's argument tables.
    lua.globals().raw_set("KEYS", lua.create_table()?)?;
    lua.globals().raw_set("ARGV", lua.create_table()?)?;
    seal_functions(lua)
}

pub(super) fn seal_functions(lua: &Lua) -> mlua::Result<()> {
    // Stock Lua 5.1 gives strings a metatable even when the string library table
    // itself has no metatable. Seal that separate access path as Redis does.
    let string_meta: Table = lua.load("return getmetatable('')").eval()?;
    let meta = lua.create_table()?;
    let missing:mlua::Function=lua.load("return function(_, key) error(\"Script attempted to access nonexistent global variable '\" .. tostring(key) .. \"'\", 2) end").set_name("@global_guard").eval()?;
    super::errors::mark(lua, &missing)?;
    meta.raw_set("__index", missing)?;
    lua.globals().set_metatable(Some(meta))?;
    let mut visited = HashSet::new();
    freeze(lua, lua.globals(), &mut visited)?;
    freeze(lua, string_meta, &mut visited)
}

pub(super) fn set_arguments(lua: &Lua, keys: &[&[u8]], args: &[&[u8]]) -> mlua::Result<()> {
    let keys = argument_table(lua, keys)?;
    let args = argument_table(lua, args)?;
    let mut installed = false;
    // SAFETY: exec_raw prepares all values under a protected Lua boundary. The
    // host API updates existing slots only, without allocation or callbacks.
    unsafe {
        lua.exec_raw::<()>(("KEYS", "ARGV", keys, args), |state| {
            installed = lua_pgcache_setargs(state) != 0;
        })?;
    }
    if !installed {
        return Err(mlua::Error::RuntimeError(
            "argument slots are not initialized".into(),
        ));
    }
    Ok(())
}

pub(super) fn argument_table(lua: &Lua, values: &[&[u8]]) -> mlua::Result<Table> {
    let table = lua.create_table_with_capacity(values.len(), 0)?;
    for (index, bytes) in values.iter().enumerate() {
        table.raw_set(index + 1, lua.create_string(bytes)?)?;
    }
    Ok(table)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn arguments_are_binary_mutable_and_replaced_between_calls() {
        let lua = new().unwrap();
        seal(&lua).unwrap();
        set_arguments(&lua, &[b"key\0\xff", b""], &[b"value\0\xff"]).unwrap();
        let first: mlua::LuaString = lua.load("return KEYS[1]").eval().unwrap();
        assert_eq!(first.as_bytes().as_ref(), b"key\0\xff");
        let arg: mlua::LuaString = lua.load("return ARGV[1]").eval().unwrap();
        assert_eq!(arg.as_bytes().as_ref(), b"value\0\xff");
        let old: Table = lua
            .load("KEYS[1]='changed'; ARGV.extra=42; return KEYS")
            .eval()
            .unwrap();
        assert!(lua.load("KEYS={}").exec().is_err());
        assert!(lua.load("rawset(_G,'ARGV',{})").exec().is_err());
        set_arguments(&lua, &[b"next"], &[]).unwrap();
        assert_eq!(old.raw_get::<String>(1).unwrap(), "changed");
        assert!(lua
            .load("return #KEYS==1 and KEYS[1]=='next' and #ARGV==0 and ARGV.extra==nil")
            .eval::<bool>()
            .unwrap());
        set_arguments(&lua, &[], &[]).unwrap();
        assert!(lua
            .load("return #KEYS==0 and #ARGV==0")
            .eval::<bool>()
            .unwrap());
    }

    #[test]
    fn argument_allocation_failure_preserves_both_slots_and_global_protection() {
        let lua = new().unwrap();
        seal(&lua).unwrap();
        set_arguments(&lua, &[b"oldkey"], &[b"oldarg"]).unwrap();
        lua.gc_collect().unwrap();
        let limit = lua.used_memory() + 4096;
        lua.set_memory_limit(limit).unwrap();
        let large = vec![b'x'; 65536];
        // Failure in either array must publish neither of them.
        for (keys, args) in [
            (vec![large.as_slice()], vec![b"newarg".as_slice()]),
            (vec![b"newkey".as_slice()], vec![large.as_slice()]),
        ] {
            assert!(set_arguments(&lua, &keys, &args).is_err());
            lua.gc_collect().unwrap();
        }
        lua.set_memory_limit(16 * 1024 * 1024).unwrap();
        assert!(lua
            .load("return KEYS[1]=='oldkey' and ARGV[1]=='oldarg'")
            .eval::<bool>()
            .unwrap());
        assert!(lua.load("rawset(_G,'ARGV',{})").exec().is_err());
        set_arguments(&lua, &[b"recovered"], &[]).unwrap();
        assert_eq!(
            lua.load("return KEYS[1]").eval::<String>().unwrap(),
            "recovered"
        );
    }

    #[test]
    fn sandbox_contract_matches_native_redis_8211() {
        compare_fixtures(include_str!("sandbox-fixtures.json"), 46);
    }
    #[test]
    fn bit_and_struct_match_native_redis_8211() {
        compare_fixtures(include_str!("library-fixtures.json"), 780);
    }
    #[test]
    fn messagepack_matches_native_redis_8211() {
        compare_fixtures(include_str!("msgpack-fixtures.json"), 728);
    }
    #[test]
    fn messagepack_failed_growth_is_collected_and_vm_recovers() {
        let lua = new().unwrap();
        let payload = lua.create_string(vec![b'x'; 1024]).unwrap();
        let rows = lua
            .create_sequence_from((0..1000).map(|_| payload.clone()))
            .unwrap();
        lua.globals().raw_set("rows", rows).unwrap();
        seal(&lua).unwrap();
        lua.gc_collect().unwrap();
        let baseline = lua.used_memory();
        lua.set_memory_limit(baseline + 65536).unwrap();
        for _ in 0..32 {
            let error = lua
                .load("return cmsgpack.pack(rows)")
                .eval::<Value>()
                .unwrap_err();
            assert!(matches!(error, mlua::Error::MemoryError(_)), "{error}");
            lua.gc_collect().unwrap();
            assert!(
                lua.used_memory() < baseline + 16384,
                "temporary buffers were retained"
            );
        }
        lua.set_memory_limit(16 * 1024 * 1024).unwrap();
        assert_eq!(
            lua.load("return #cmsgpack.unpack(cmsgpack.pack(rows))")
                .eval::<usize>()
                .unwrap(),
            1000
        );
    }
    #[test]
    fn messagepack_decoder_bounds_c_stack_and_recovers_from_invalid_keys() {
        let lua = new().unwrap();
        seal(&lua).unwrap();
        let error = lua
            .load("return cmsgpack.unpack(string.rep(string.char(0x91),129)..string.char(0xc0))")
            .eval::<Value>()
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("MessagePack nesting exceeds configured limit"));
        assert!(lua
            .load("return cmsgpack.unpack(string.char(0x81,0xc0,1))")
            .eval::<Value>()
            .is_err());
        assert_eq!(
            lua.load("return cmsgpack.unpack(cmsgpack.pack(42))")
                .eval::<i64>()
                .unwrap(),
            42
        );
    }
    #[test]
    fn cjson_matches_native_redis_8211() {
        compare_fixtures(include_str!("cjson-fixtures.json"), 228);
    }
    #[test]
    fn cjson_buffers_recover_from_memory_errors_and_release_retained_storage() {
        let lua = new().unwrap();
        lua.globals()
            .raw_set("payload", lua.create_string(vec![b'x'; 200000]).unwrap())
            .unwrap();
        let mut json = vec![b'"'];
        json.extend(vec![b'x'; 200000]);
        json.push(b'"');
        lua.globals()
            .raw_set("json", lua.create_string(json).unwrap())
            .unwrap();
        seal(&lua).unwrap();
        lua.gc_collect().unwrap();
        let baseline = lua.used_memory();
        lua.set_memory_limit(baseline + 65536).unwrap();
        for keep in [true, false] {
            lua.load(if keep {
                "cjson.encode_keep_buffer(true)"
            } else {
                "cjson.encode_keep_buffer(false)"
            })
            .exec()
            .unwrap();
            for _ in 0..16 {
                for script in ["return cjson.encode(payload)", "return cjson.decode(json)"] {
                    let error = lua.load(script).eval::<Value>().unwrap_err();
                    assert!(
                        matches!(error, mlua::Error::MemoryError(_)),
                        "{script}: {error}"
                    );
                    lua.gc_collect().unwrap();
                    assert!(lua.used_memory() < baseline + 16384, "CJSON buffer leak");
                }
            }
        }
        lua.set_memory_limit(16 * 1024 * 1024).unwrap();
        assert_eq!(
            lua.load("cjson.encode_keep_buffer(true);return #cjson.encode(payload)")
                .eval::<usize>()
                .unwrap(),
            200002
        );
        assert_eq!(
            lua.load("return #cjson.decode(json)")
                .eval::<usize>()
                .unwrap(),
            200000
        );
        lua.load("cjson.encode_keep_buffer(false)").exec().unwrap();
        lua.gc_collect().unwrap();
        assert!(
            lua.used_memory() < baseline + 16384,
            "retained buffer was not released"
        );
    }
    #[test]
    fn cjson_recovers_when_reenabling_its_buffer_fails() {
        let lua = new().unwrap();
        seal(&lua).unwrap();
        let library: Table = lua.globals().raw_get("cjson").unwrap();
        let keep: mlua::Function = library.raw_get("encode_keep_buffer").unwrap();
        keep.call::<Value>(false).unwrap();
        lua.gc_collect().unwrap();
        lua.set_memory_limit(lua.used_memory() + 32).unwrap();
        let error = keep.call::<Value>(true).unwrap_err();
        assert!(matches!(error, mlua::Error::MemoryError(_)), "{error}");
        lua.set_memory_limit(16 * 1024 * 1024).unwrap();
        assert_eq!(
            lua.load("return cjson.encode({42})")
                .eval::<String>()
                .unwrap(),
            "[42]"
        );
    }
    #[test]
    fn cjson_native_recursion_is_bounded_and_errors_leave_vm_usable() {
        let lua = new().unwrap();
        seal(&lua).unwrap();
        for source in [
            "local a=0;for i=1,129 do a={a} end;return cjson.encode(a)",
            "return cjson.decode(string.rep('[',129)..'0'..string.rep(']',129))",
        ] {
            assert!(lua
                .load(source)
                .eval::<Value>()
                .unwrap_err()
                .to_string()
                .contains("nest"));
        }
        assert_eq!(
            lua.load("return cjson.encode(cjson.decode('[42]'))")
                .eval::<String>()
                .unwrap(),
            "[42]"
        );
    }
    #[test]
    fn random_sequences_and_arguments_match_native_redis_8211() {
        compare_fixtures(include_str!("random-fixtures.json"), 147);
    }
    #[test]
    fn random_state_persists_across_calls_and_is_isolated_between_vms() {
        let first = new().unwrap();
        seal(&first).unwrap();
        let second = new().unwrap();
        seal(&second).unwrap();
        let draw = "return string.format('%.17g',math.random())";
        let initial = first.load(draw).eval::<String>().unwrap();
        let next = first.load(draw).eval::<String>().unwrap();
        assert_ne!(initial, next);
        assert_eq!(second.load(draw).eval::<String>().unwrap(), initial);
        assert_eq!(second.load(draw).eval::<String>().unwrap(), next);
        first.load("math.randomseed(123)").exec().unwrap();
        second.load("math.randomseed(123)").exec().unwrap();
        for _ in 0..128 {
            assert_eq!(
                first.load(draw).eval::<String>().unwrap(),
                second.load(draw).eval::<String>().unwrap()
            );
        }
        // Failed random calls consume a draw; failed seeding does not.
        first.load("pcall(math.random,0)").exec().unwrap();
        second.load(draw).exec().unwrap();
        assert_eq!(
            first.load(draw).eval::<String>().unwrap(),
            second.load(draw).eval::<String>().unwrap()
        );
        first.load("pcall(math.randomseed,{})").exec().unwrap();
        assert_eq!(
            first.load(draw).eval::<String>().unwrap(),
            second.load(draw).eval::<String>().unwrap()
        );
    }
    fn compare_fixtures(source: &str, count: usize) {
        let fixtures: serde_json::Value = serde_json::from_str(source).unwrap();
        assert_eq!(fixtures["redis_version"], "8.2.11");
        let cases = fixtures["cases"].as_array().unwrap();
        assert_eq!(cases.len(), count);
        for case in cases {
            let lua = new().unwrap();
            seal(&lua).unwrap();
            let value = lua
                .load(case["script"].as_str().unwrap())
                .set_name("@user_script")
                .eval::<Value>()
                .unwrap();
            let reply =
                super::super::reply::from_lua(value, super::super::reply::Resp::Two).unwrap();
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
    fn struct_allocation_failure_is_recoverable_with_the_vm_memory_limit() {
        let lua = new().unwrap();
        let payload = lua.create_string(vec![b'x'; 200000]).unwrap();
        lua.globals().raw_set("payload", payload).unwrap();
        seal(&lua).unwrap();
        lua.set_memory_limit(lua.used_memory() + 65536).unwrap();
        let error = lua
            .load("return struct.pack('c0',payload)")
            .eval::<Value>()
            .unwrap_err();
        assert!(matches!(error, mlua::Error::MemoryError(_)), "{error}");
        lua.set_memory_limit(16 * 1024 * 1024).unwrap();
        lua.gc_collect().unwrap();
        assert_eq!(lua.load("return bit.band(15,3)").eval::<i64>().unwrap(), 3);
    }
    #[test]
    fn frozen_globals_libraries_and_metatables_reject_every_write_path() {
        let lua = new().unwrap();
        let shared = lua.create_table().unwrap();
        shared.raw_set("self", shared.clone()).unwrap();
        shared.raw_set(1, 2).unwrap();
        shared.raw_set(2, 1).unwrap();
        lua.globals().raw_set("shared", shared).unwrap();
        seal(&lua).unwrap();
        for script in [
            "new_global=1",
            "math=1",
            "math.pi=1",
            "math.newfield=1",
            "rawset(_G,'x',1)",
            "rawset(math,'pi',1)",
            "setmetatable(math,{})",
            "setmetatable(_G,{})",
            "table.insert(shared,3)",
            "table.remove(shared,1)",
            "table.sort(shared)",
            "getmetatable('').__index={}",
            "rawset(getmetatable(''),'__index',{})",
            "shared.self[1]=9",
            "getmetatable(_G).__index=nil",
            "loadstring('math.pi=0')()",
        ] {
            let error = lua
                .load(script)
                .set_name("@user_script")
                .exec()
                .unwrap_err()
                .to_string();
            assert!(
                error.contains("Attempt to modify a readonly table"),
                "{script}: {error}"
            );
        }
        assert_eq!(
            lua.load("return math.pi").eval::<f64>().unwrap(),
            std::f64::consts::PI
        );
        assert!(lua
            .load("return unknown")
            .eval::<Value>()
            .unwrap_err()
            .to_string()
            .contains("Script attempted to access nonexistent global variable 'unknown'"));
    }
    #[test]
    fn user_tables_are_mutable_and_host_capabilities_are_absent() {
        let lua = new().unwrap();
        seal(&lua).unwrap();
        for name in [
            "dofile", "loadfile", "print", "io", "debug", "package", "require", "newproxy",
            "setfenv", "getfenv",
        ] {
            assert!(
                lua.globals().raw_get::<Value>(name).unwrap().is_nil(),
                "{name}"
            );
        }
        let os: Table = lua.globals().raw_get("os").unwrap();
        let entries: Vec<_> = os
            .pairs::<String, Value>()
            .collect::<mlua::Result<_>>()
            .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].0, "clock");
        assert_eq!(lua.load("local t={3,1};rawset(t,3,2);table.sort(t);table.insert(t,4);return table.concat(t,',')").eval::<String>().unwrap(),"1,2,3,4");
        assert_eq!(
            lua.load("return loadstring('return 42')()")
                .eval::<i64>()
                .unwrap(),
            42
        );
        assert!(lua
            .load("return load(function() return nil end)() == nil")
            .eval::<bool>()
            .unwrap());
    }
    #[test]
    fn bytecode_is_rejected_through_every_loader() {
        let lua = new().unwrap();
        let bytes: mlua::LuaString = lua
            .load("return string.dump(function() return 42 end)")
            .eval()
            .unwrap();
        lua.globals().raw_set("bytecode", bytes.clone()).unwrap();
        seal(&lua).unwrap();
        assert!(lua.load(bytes.as_bytes().as_ref()).eval::<Value>().is_err());
        assert!(lua
            .load("return loadstring(bytecode)==nil")
            .eval::<bool>()
            .unwrap());
        assert!(lua.load("local done=false; return load(function() if not done then done=true;return bytecode end end)==nil").eval::<bool>().unwrap());
    }
}
