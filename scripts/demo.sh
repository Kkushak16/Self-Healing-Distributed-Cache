#!/bin/bash
# Builds the cache and starts the demo. Then open http://127.0.0.1:8080. Ctrl-C stops everything.
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --release --locked -p cache-node
python=target/demo-venv/bin/python
if ! "$python" -c "import redis" 2>/dev/null; then
    python3 -m venv target/demo-venv
    "$python" -m pip install -q redis==8.2.1
fi
exec "$python" scripts/demo.py "$@"
