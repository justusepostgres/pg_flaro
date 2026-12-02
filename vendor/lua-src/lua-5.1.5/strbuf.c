/* strbuf - String buffer routines
 *
 * Copyright (c) 2010-2012  Mark Pulford <mark@kyne.com.au>
 *
 * Permission is hereby granted, free of charge, to any person obtaining
 * a copy of this software and associated documentation files (the
 * "Software"), to deal in the Software without restriction, including
 * without limitation the rights to use, copy, modify, merge, publish,
 * distribute, sublicense, and/or sell copies of the Software, and to
 * permit persons to whom the Software is furnished to do so, subject to
 * the following conditions:
 *
 * The above copyright notice and this permission notice shall be
 * included in all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND,
 * EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
 * MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.
 * IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY
 * CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT,
 * TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE
 * SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
 */


#include <string.h>
#include "strbuf.h"

/* The owner's userdata environment retains the byte userdata in slot 1.
 * Owner is either a call-local absolute stack slot or the config upvalue.
 * No external allocations or GC finalizers are needed. */
void strbuf_resize(strbuf_t *s, size_t len) {
    lua_State *l = s->lua;
    size_t size, required;
    char *grown;
    if (len == SIZE_MAX) luaL_error(l, "CJSON buffer exceeds addressable size");
    required = len + 1;
    size = s->size ? s->size : STRBUF_DEFAULT_SIZE;
    while (size < required) {
        if (size > SIZE_MAX / 2) { size = required; break; }
        size *= 2;
    }
    luaL_checkstack(l, 2, "in CJSON buffer growth");
    lua_getfenv(l, s->owner);
    grown = (char *)lua_newuserdata(l, size);
    if (s->length) memcpy(grown, s->buf, s->length);
    grown[s->length] = 0;
    lua_rawseti(l, -2, 1);
    lua_pop(l, 1);
    s->buf = grown;
    s->size = size;
    s->reallocs++;
}
void strbuf_init(lua_State *l, strbuf_t *s, size_t len, int owner) {
    memset(s, 0, sizeof(*s));
    s->lua = l;
    s->owner = owner;
    strbuf_resize(s, len ? len : STRBUF_DEFAULT_SIZE - 1);
}
strbuf_t *strbuf_new(lua_State *l, size_t len) {
    strbuf_t *s;
    int owner;
    luaL_checkstack(l, 2, "in CJSON buffer initialization");
    s = (strbuf_t *)lua_newuserdata(l, sizeof(*s));
    owner = lua_gettop(l);
    lua_newtable(l);
    lua_setfenv(l, owner);
    strbuf_init(l, s, len, owner);
    return s;
}
void strbuf_free(strbuf_t *s) {
    lua_State *l = s->lua;
    luaL_checkstack(l, 2, "in CJSON buffer release");
    lua_getfenv(l, s->owner);
    lua_pushnil(l);
    lua_rawseti(l, -2, 1);
    lua_pop(l, 1);
    s->buf = NULL;
    s->size = s->length = 0;
}
void strbuf_append_string(strbuf_t *s, const char *str) {
    strbuf_append_mem(s, str, strlen(str));
}
