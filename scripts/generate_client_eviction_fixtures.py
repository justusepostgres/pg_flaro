#!/usr/bin/env python3
"""Run unmodified Redis 8.2.11 limit/bucket functions in a small C harness."""
import json
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / '.local/redis-8.2.11/src'


def function(path, signature):
    text = path.read_text()
    start = text.index(signature)
    opening = text.index('{', start)
    depth = 1
    end = opening + 1
    while depth:
        depth += (text[end] == '{') - (text[end] == '}')
        end += 1
    return text[start:end]


def main():
    source = '''#include <stdint.h>
#include <stddef.h>
#include <stdio.h>
#include <sys/types.h>
#define CLIENT_MEM_USAGE_BUCKET_MIN_LOG 15
#define CLIENT_MEM_USAGE_BUCKET_MAX_LOG 33
#define CLIENT_MEM_USAGE_BUCKETS 19
typedef struct { size_t unused; } clientMemUsageBucket;
static clientMemUsageBucket buckets[CLIENT_MEM_USAGE_BUCKETS];
static struct { clientMemUsageBucket *client_mem_usage_buckets; ssize_t maxmemory_clients; size_t maxmemory; } server;
'''
    source += function(SOURCE / 'server.c', 'static inline clientMemUsageBucket *getMemUsageBucket(size_t mem)')
    source += '\n' + function(SOURCE / 'networking.c', 'size_t getClientEvictionLimit(void)')
    source += '''
int main(void) {
    char kind; long long config; unsigned long long memory;
    server.client_mem_usage_buckets = buckets;
    while (scanf(" %c %lld %llu", &kind, &config, &memory) == 3) {
        server.maxmemory_clients = config;
        server.maxmemory = memory;
        if (kind == 'B') printf("%td\\n", getMemUsageBucket((size_t)memory) - buckets);
        else printf("%zu\\n", getClientEvictionLimit());
    }
    return 0;
}
'''
    sizes = sorted({0, 1, (1 << 64) - 1} | {max(0, (1 << bit) + delta) for bit in range(1, 64) for delta in [-1, 0, 1]})
    limits = [(config, memory) for config in [0, 1, 131071, 131072, 131073, (1 << 63)-1, -1, -10, -99, -100]
              for memory in [0, 1, 131072, 1_000_000, (1 << 53)-1, (1 << 53)+1, (1 << 63)-1]]
    lines = [f'B 0 {size}' for size in sizes] + [f'L {config} {memory}' for config, memory in limits]
    with tempfile.TemporaryDirectory(prefix='client-eviction-', dir=ROOT / '.local') as directory:
        work = Path(directory)
        (work / 'reference.c').write_text(source)
        subprocess.run(['cc', '-O2', '-Wall', '-Wextra', '-Werror', str(work / 'reference.c'), '-o', str(work / 'reference')], check=True)
        output = subprocess.check_output([str(work / 'reference')], input='\n'.join(lines) + '\n', text=True)
    values = [int(line) for line in output.splitlines()]
    assert len(values) == len(lines)
    result = {'reference': 'Redis 8.2.11 source functions, 64-bit',
              'buckets': [[size, value] for size, value in zip(sizes, values)],
              'limits': [[config, memory, value] for (config, memory), value in zip(limits, values[len(sizes):])]}
    (ROOT / 'crates/cache-core/src/server/client-eviction-fixtures.json').write_text(json.dumps(result, indent=2) + '\n')
    print(f'Captured {len(sizes)} native bucket boundaries and {len(limits)} limits')


if __name__ == '__main__':
    main()
