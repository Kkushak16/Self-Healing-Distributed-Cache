#!/bin/bash
# Checks a real server with the real redis-cli. Needs redis-tools.
set -euo pipefail
cd "$(dirname "$0")/.."
port=${PORT:-7401}
cargo build --release --locked -p cache-node
target/release/cache-node --listen "127.0.0.1:$port" &
trap 'kill $!' EXIT
cli() { redis-cli -p "$port" "$@"; }
for _ in $(seq 50); do cli ping >/dev/null 2>&1 && break; sleep 0.1; done

expect() {
    local want=$1 got
    shift
    got=$(cli "$@")
    [ "$got" = "$want" ] || { echo "FAIL: $*: want '$want', got '$got'"; exit 1; }
}
expect PONG ping
expect OK set greeting "hello world" EX 100
expect "hello world" get greeting
expect 100 ttl greeting
expect 1 del greeting
expect "" get greeting
expect 11058 cluster keyslot somekey
token=$(cli fill.get user | tail -1)
expect $'WAIT\n20' fill.get user
expect OK fill.set user "$token" ann PX 60000
expect $'HIT\nann' fill.get user
head -c 1000000 /dev/zero | tr '\0' x | cli -x set big >/dev/null
[ "$(cli get big | wc -c)" = 1000001 ] || { echo "FAIL: large value"; exit 1; }
echo "smoke test passed"
