/* Host-only script error capture. Same MIT license as the bundled Lua runtime. */
#include "lua.h"
#include "lauxlib.h"
#include "lstate.h"
static char internal_functions;
static char error_fields;
void lua_pgflaro_kill_hook(lua_State *L, lua_Debug *ar) {
    (void)ar;
    if (!G(L)->pgflaro_native_kill || !G(L)->pgflaro_kill_requested) return;
    /* Redis changes only the interrupted thread to a line hook. Other
     * coroutines keep their instruction-count hook and may still finish. */
    lua_sethook(L, lua_pgflaro_kill_hook, LUA_MASKLINE, 0);
    lua_newtable(L);
    lua_pushliteral(L, "ERR Script killed by user with SCRIPT KILL...");
    lua_setfield(L, -2, "err");
    lua_error(L);
}

int lua_pgflaro_set_error_fields(lua_State *L) {
    luaL_checktype(L, 1, LUA_TFUNCTION);
    lua_pushlightuserdata(L, &error_fields);
    lua_pushvalue(L, 1);
    lua_rawset(L, LUA_REGISTRYINDEX);
    return 0;
}

/* Called only by the host during VM construction. No capability is exposed to
 * scripts. Identify wrapper functions by identity, not user-spoofable names. */
int lua_pgflaro_mark_internal(lua_State *L) {
    luaL_checktype(L, 1, LUA_TFUNCTION);
    lua_pushlightuserdata(L, &internal_functions);
    lua_rawget(L, LUA_REGISTRYINDEX);
    if (lua_isnil(L, -1)) {
        lua_pop(L, 1);
        lua_newtable(L);
        lua_pushlightuserdata(L, &internal_functions);
        lua_pushvalue(L, -2);
        lua_rawset(L, LUA_REGISTRYINDEX);
    }
    lua_pushvalue(L, 1);
    lua_pushboolean(L, 1);
    lua_rawset(L, -3);
    return 0;
}
static int is_internal(lua_State *L) {
    int marked = 0;
    lua_pushlightuserdata(L, &internal_functions);
    lua_rawget(L, LUA_REGISTRYINDEX);
    if (lua_istable(L, -1)) {
        lua_pushvalue(L, -2); /* function pushed by lua_getinfo */
        lua_rawget(L, -2);
        marked = lua_toboolean(L, -1);
        lua_pop(L, 1);
    }
    lua_pop(L, 1);
    return marked;
}
void lua_pgflaro_report_interrupt(lua_State *L) {
    lua_Debug frame;
    int level, top = lua_gettop(L);
    if (!G(L)->pgflaro_interrupt_location || !lua_checkstack(L, 8)) return;
    /* Identify private helpers by function identity, never by a source name
     * that user code can spoof. No Lua code runs during this stack walk. */
    for (level = 0; lua_getstack(L, level, &frame); level++) {
        int found, fields_helper;
        lua_getinfo(L, "Slf", &frame);
        lua_pushlightuserdata(L, &error_fields);
        lua_rawget(L, LUA_REGISTRYINDEX);
        fields_helper = lua_rawequal(L, -1, -2);
        lua_pop(L, 1);
        /* The fields helper is hidden only for interruption. Ordinary failures
         * inside that helper must still report err_handler_def, as Redis does. */
        found = frame.what[0] != 'C' && !fields_helper && !is_internal(L);
        lua_pop(L, 1);
        if (found) {
            G(L)->pgflaro_interrupt_location(G(L)->pgflaro_poll_context,
                                             frame.source, frame.currentline);
            break;
        }
    }
    lua_settop(L, top);
}
static int capture(lua_State *L) {
    lua_Debug frame;
    int level, found = 0;
    /* Preserve mlua host failures, including Rust panics, for its boundary. */
    if (lua_type(L, 1) == LUA_TUSERDATA) return 1;
    for (level = 1; lua_getstack(L, level, &frame); level++) {
        lua_getinfo(L, "Slf", &frame);
        found = frame.what[0] != 'C' && !is_internal(L);
        lua_pop(L, 1); /* function */
        if (found) break;
    }
    if (!lua_istable(L, 1)) {
        lua_newtable(L);
        lua_pushliteral(L, "ERR ");
        lua_getglobal(L, "tostring");
        lua_pushvalue(L, 1);
        lua_call(L, 1, 1);
        lua_concat(L, 2);
        lua_setfield(L, -2, "err");
        lua_replace(L, 1);
    }
    if (found) {
        lua_pushlightuserdata(L, &error_fields);
        lua_rawget(L, LUA_REGISTRYINDEX);
        lua_pushvalue(L, 1);
        lua_pushstring(L, frame.source);
        lua_pushinteger(L, frame.currentline);
        lua_call(L, 3, 1);
        lua_replace(L, 1);
    }
    lua_settop(L, 1);
    return 1;
}
int lua_pgflaro_run(lua_State *L) {
    int status;
    int nargs = lua_gettop(L) - 1;
    luaL_checktype(L, 1, LUA_TFUNCTION);
    lua_pushcfunction(L, capture);
    lua_insert(L, 1);
    status = lua_pcall(L, nargs, 1, 1);
    lua_remove(L, 1);
    lua_pushboolean(L, status == 0);
    lua_insert(L, 1);
    return 2;
}

/* Library loading has no script error handler and discards return values. */
int lua_pgflaro_load_library(lua_State *L) {
    int status;
    luaL_checktype(L, 1, LUA_TFUNCTION);
    lua_settop(L, 1);
    status = lua_pcall(L, 0, 0, 0);
    if (status == 0) lua_pushnil(L);
    lua_pushboolean(L, status == 0);
    lua_insert(L, 1);
    return 2;
}

static int library_lookup(lua_State *L) {
    const char *name;
    lua_rawgeti(L, lua_upvalueindex(1), 1);
    lua_pushvalue(L, 2);
    lua_rawget(L, -2);
    if (!lua_isnil(L, -1)) return 1;
    name = lua_tostring(L, 2);
    if (!name) return luaL_error(L,
        "Second argument to luaProtectedTableError must be a string or number");
    return luaL_error(L, "Script attempted to access nonexistent global variable '%s'",
                     name);
}
int lua_pgflaro_library_lookup(lua_State *L) {
    luaL_checktype(L, 1, LUA_TTABLE);
    lua_pushvalue(L, 1);
    lua_pushcclosure(L, library_lookup, 1);
    return 1;
}

/* Raise command/helper error tables in a C frame, as Redis does. A Lua wrapper
 * would replace a tail-calling user's frame before the error can be captured. */
static int invoke(lua_State *L) {
    int nargs = lua_gettop(L);
    lua_pushvalue(L, lua_upvalueindex(1));
    lua_insert(L, 1);
    lua_call(L, nargs, 1);
    if (lua_istable(L, -1)) {
        lua_getfield(L, -1, "err");
        if (lua_toboolean(L, -1)) {
            lua_pop(L, 1);
            return lua_error(L);
        }
        lua_pop(L, 1);
    }
    return lua_toboolean(L, lua_upvalueindex(2)) ? 0 : 1;
}
int lua_pgflaro_raising_wrapper(lua_State *L) {
    luaL_checktype(L, 1, LUA_TFUNCTION);
    lua_pushvalue(L, 1);
    lua_pushvalue(L, 2);
    lua_pushcclosure(L, invoke, 2);
    return 1;
}
