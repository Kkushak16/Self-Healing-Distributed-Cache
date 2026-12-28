#!/bin/bash
# Measures a real server with redis-benchmark. Needs redis-tools. Client and server share the
# machine, so compare results only with other results from the same machine.
set -euo pipefail
cd "$(dirname "$0")/.."
server=${1:-target/release/cache-node}
port=7403
"$server" --listen "127.0.0.1:$port" 2>/dev/null &
trap 'kill $!' EXIT
sleep 0.5
for args in "-P 1 -n 600000" "-P 16 -n 5000000"; do
    # shellcheck disable=SC2086
    redis-benchmark -p "$port" -t set,get -d 100 -r 100000 -c 50 --threads 4 --csv $args 2>/dev/null |
        awk -F'"' -v args="$args" '$2 != "test" {printf "%-18s %s %9.0f/s  p50 %s ms  p99 %s ms\n", args, $2, $4, $10, $14}'
done
