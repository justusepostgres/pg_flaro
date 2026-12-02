/* Match the host libc conversion used by Redis's memory configuration parser. */
#include <errno.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>

int pgcache_config_unsigned(const unsigned char *bytes, size_t length,
                            unsigned long long *value) {
    if (length >= 128) return 0;
    char text[128];
    memcpy(text, bytes, length);
    text[length] = 0;
    char *end;
    errno = 0;
    *value = strtoull(text, &end, 10);
    /* ERANGE is deliberately accepted, as in native memtoull. */
    return !(*value == 0 && errno == EINVAL) && *end == 0;
}
