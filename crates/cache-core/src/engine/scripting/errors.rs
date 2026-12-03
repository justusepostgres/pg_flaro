//! Capture error objects before mlua stringifies them, preserving Redis codes
//! and user source locations while leaving host failures at the Rust boundary.
use crate::protocol::Reply;
use mlua::{Function, Lua, Value};
pub(super) fn killed(sha: &[u8], location: super::limits::Location) -> Reply {
    let mut message = b"ERR Script killed by user with SCRIPT KILL... script: ".to_vec();
    message.extend_from_slice(sha);
    message.extend_from_slice(b", on ");
    message.extend_from_slice(&location.source);
    message.push(b':');
    message.extend_from_slice(location.line.to_string().as_bytes());
    message.push(b'.');
    for byte in &mut message {
        if matches!(byte, b'\r' | b'\n') {
            *byte = b' ';
        }
    }
    Reply::BinaryError(message)
}
unsafe extern "C-unwind" {
    fn lua_pgflaro_mark_internal(state: *mut mlua::ffi::lua_State) -> std::ffi::c_int;
    fn lua_pgflaro_raising_wrapper(state: *mut mlua::ffi::lua_State) -> std::ffi::c_int;
    fn lua_pgflaro_set_error_fields(state: *mut mlua::ffi::lua_State) -> std::ffi::c_int;
    fn lua_pgflaro_run(state: *mut mlua::ffi::lua_State) -> std::ffi::c_int;
}
pub(super) fn mark(lua: &Lua, function: &Function) -> mlua::Result<()> {
    // SAFETY: host-only pinned ABI; Function::call supplies the protected boundary.
    unsafe { lua.create_c_function(lua_pgflaro_mark_internal)? }.call(function.clone())
}
pub(super) fn runner(lua: &Lua) -> mlua::Result<Function> {
    // Assigning fields must honor __newindex and readonly tables. Redis's own
    // handler performs these assignments at err_handler_def lines 10 and 11;
    // preserve those locations when the error handler itself encounters an error.
    let fields: Function = lua.load("return function(err, source, line)\n\n\n\n\n\n\n\n\nerr.source = source\nerr.line = line\nreturn err\nend")
        .set_name("@err_handler_def").eval()?;
    // SAFETY: registry installation runs at a protected Lua call boundary.
    unsafe { lua.create_c_function(lua_pgflaro_set_error_fields)? }.call::<()>(fields)?;
    // SAFETY: the pinned implementation catches errors wholly within Lua/C.
    unsafe { lua.create_c_function(lua_pgflaro_run) }
}
pub(super) fn raising(lua: &Lua, function: Function, no_result: bool) -> mlua::Result<Function> {
    // SAFETY: host factory uses the pinned ABI under Function::call protection.
    unsafe { lua.create_c_function(lua_pgflaro_raising_wrapper)? }.call((function, no_result))
}
fn c_string(lua: &Lua, value: Value) -> mlua::Result<Option<Vec<u8>>> {
    Ok(lua.coerce_string(value)?.map(|text| {
        text.as_bytes()
            .split(|byte| *byte == 0)
            .next()
            .unwrap()
            .to_vec()
    }))
}
pub(super) fn format(lua: &Lua, value: Value, sha: &[u8]) -> mlua::Result<Reply> {
    if let Value::Error(error) = value {
        return Err(*error);
    }
    let mut message = if let Value::Table(error) = value {
        let mut message =
            c_string(lua, error.get("err")?)?.unwrap_or_else(|| b"ERR unknown error".to_vec());
        let source = c_string(lua, error.get("source")?)?;
        let line = c_string(lua, error.get("line")?)?;
        if let (Some(source), Some(line)) = (source, line) {
            message.extend_from_slice(b" script: ");
            message.extend_from_slice(sha);
            message.extend_from_slice(b", on ");
            message.extend_from_slice(&source);
            message.push(b':');
            message.extend_from_slice(&line);
            message.push(b'.');
        }
        message
    } else {
        let detail = c_string(lua, value)?.unwrap_or_else(|| b"execution failure".to_vec());
        let mut message = b"ERR Error running script ".to_vec();
        message.extend_from_slice(sha);
        message.extend_from_slice(b", ");
        message.extend_from_slice(&detail[..detail.len().min(100)]);
        message.push(b'\n');
        message
    };
    for byte in &mut message {
        if matches!(byte, b'\r' | b'\n') {
            *byte = b' ';
        }
    }
    Ok(Reply::BinaryError(message))
}
