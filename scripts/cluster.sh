#!/bin/bash
# Runs a local cluster until Ctrl-C. Usage: cluster.sh [number of nodes] [first port]
set -euo pipefail
cd "$(dirname "$0")/.."
count=${1:-3} first=${2:-7001}
nodes=$(seq -s, -f "127.0.0.1:%.0f" "$first" $((first + count - 1)))
cargo build --release --locked -p cache-node
trap 'kill $(jobs -p) 2>/dev/null' EXIT
for node in ${nodes//,/ }; do
    target/release/cache-node --listen "$node" --nodes "$nodes" --memory-mb "${MEMORY_MB:-128}" &
done
wait -n # Stops everything if one node fails to start.
