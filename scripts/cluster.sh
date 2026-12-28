#!/bin/bash
# Runs a local cluster until Ctrl-C. Usage: cluster.sh [number of nodes] [first port]
# The nodes also use the ports 10000 higher.
set -euo pipefail
cd "$(dirname "$0")/.."
count=${1:-3} first=${2:-7001}
nodes=$(seq -s, -f "127.0.0.1:%.0f" "$first" $((first + count - 1)))
cargo build --release --locked -p cache-node
data=$(mktemp -d)
trap 'kill $(jobs -p) 2>/dev/null; wait; rm -rf "$data"' EXIT
for node in ${nodes//,/ }; do
    target/release/cache-node --listen "$node" --nodes "$nodes" --data-dir "$data/$node" \
        --memory-mb "${MEMORY_MB:-128}" &
done
wait # One node may be killed by hand to see the others take over.
