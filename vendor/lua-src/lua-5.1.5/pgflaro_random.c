/* Redis-compatible Lua math.random behavior using the POSIX 48-bit LCG.
 * The Lua argument/interval conventions follow Lua 5.1 lmathlib.c (MIT;
 * see the copyright notice in lua.h). State belongs to this Lua VM and is
 * shared by the two closures, including calls made from coroutines. */
#include <stdint.h>
#include <math.h>
#include "lua.h"
#include "lauxlib.h"

static uint64_t *random_state(lua_State *l) {
    return (uint64_t *)lua_touserdata(l, lua_upvalueindex(1));
}
static int pgflaro_random(lua_State *l) {
    uint64_t *state = random_state(l);
    uint32_t sample;
    lua_Number unit;
    *state = (*state * UINT64_C(0x5deece66d) + 11) & UINT64_C(0xffffffffffff);
    sample = (uint32_t)(*state >> 17);
    unit = (lua_Number)(sample % UINT32_C(0x7fffffff)) / (lua_Number)UINT32_C(0x7fffffff);
    /* The draw above is intentional even when argument validation fails. */
    switch (lua_gettop(l)) {
        case 0:
            lua_pushnumber(l, unit);
            break;
        case 1: {
            int upper = luaL_checkint(l, 1);
            luaL_argcheck(l, upper >= 1, 1, "interval is empty");
            lua_pushnumber(l, floor(unit * upper) + 1);
            break;
        }
        case 2: {
            int lower = luaL_checkint(l, 1);
            int upper = luaL_checkint(l, 2);
            int32_t width;
            luaL_argcheck(l, lower <= upper, 2, "interval is empty");
            /* Match Redis's 32-bit interval arithmetic without signed overflow. */
            width = (int32_t)((uint32_t)upper - (uint32_t)lower + 1u);
            lua_pushnumber(l, floor(unit * width) + lower);
            break;
        }
        default:
            return luaL_error(l, "wrong number of arguments");
    }
    return 1;
}
static int pgflaro_randomseed(lua_State *l) {
    lua_Number raw = luaL_checknumber(l, 1);
    int64_t seed;
    if (isnan(raw)) {
        seed = 0;
    } else if (raw >= 9223372036854775808.0) {
        seed = INT64_MAX;
    } else if (raw <= -9223372036854775808.0) {
        seed = INT64_MIN;
    } else {
        seed = (int64_t)raw;
    }
    *random_state(l) = ((uint64_t)(uint32_t)(uint64_t)seed << 16) | UINT64_C(0x330e);
    return 0;
}
LUALIB_API int luaopen_pgflaro_random(lua_State *l) {
    uint64_t *state;
    lua_getglobal(l, "math");
    state = (uint64_t *)lua_newuserdata(l, sizeof(*state));
    *state = UINT64_C(0x1234abcd330e);
    lua_pushvalue(l, -1);
    lua_pushcclosure(l, pgflaro_random, 1);
    lua_setfield(l, -3, "random");
    lua_pushvalue(l, -1);
    lua_pushcclosure(l, pgflaro_randomseed, 1);
    lua_setfield(l, -3, "randomseed");
    return 0;
}
