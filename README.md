# Self-Healing Distributed Cache

A distributed in-memory cache in Rust. When a node dies, hangs or is cut off, the cluster is designed to move its data to a healthy copy, bring the failed node back safely, and protect the database behind it while it heals.

**Status:** early development. Keys are spread over several nodes, and standard Redis Cluster clients can use them. The list of nodes is fixed at start. There is no replication, failover or healing yet, so while a node is down its keys are unavailable.

![Planned architecture](docs/diagrams/architecture.svg)

## Documents

- [Contract](docs/contract.md): which failures the cache is designed to survive, what it promises and what it does not
- [Protocol](docs/protocol.md): client commands, leases, failover, replication and repair

## Run one node

```bash
cargo run --release -p cache-node -- --memory-mb 256
redis-cli set greeting hello EX 60
redis-cli get greeting
```

It listens on `127.0.0.1:6379` unless you pass `--listen`. There is no authentication, so use only a private address.

Working commands: `GET`, `SET` (with `EX`, `PX`, `EXAT`, `PXAT`), `DEL`, `EXISTS`, `TTL`, `PTTL`, `EXPIRE`, `PEXPIRE`, `PING`, `HELLO 2`, `INFO`, `COMMAND`, and `CLUSTER` with `SLOTS`, `SHARDS`, `NODES`, `INFO`, `MYID` or `KEYSLOT`. As in Redis Cluster, all keys in one command must be in the same slot.

**Memory:** each shard has a fixed pool of 128-byte slots, and long entries span several. The pool cannot fragment, so the limit holds for any mix of sizes. `scripts/memory.py` checks this by filling a server with twice its limit, five times, with values from 8 bytes to 100 KB. With a 256 MB limit the process stayed at 260 MB. An earlier version with ordinary allocations reached 526 MB in the same test.

## Run a cluster

```bash
scripts/cluster.sh 3 7001       # three nodes on ports 7001 to 7003, Ctrl-C stops them
redis-cli -c -p 7001 set greeting hello
redis-cli -c -p 7002 get greeting
redis-cli --cluster check 127.0.0.1:7001
```

To start nodes yourself, give each one the same list in the same order: `--nodes 10.0.0.1:7001,10.0.0.2:7001,10.0.0.3:7001`. A node finds itself in the list by its `--listen` address. If clients reach it at a different address, add `--announce`.

Each node serves one range of slots, and answers `MOVED` for the others. Tested with redis-py 8.2, ioredis 6.2, node-redis 6.4 and `redis-cli`. redis-py and node-redis start with RESP3, which is not supported: set `protocol=2` in redis-py and `RESP: 2` in node-redis.

## Develop

You need Linux or WSL2, a C compiler and [rustup](https://rustup.rs). The Rust version is pinned in `rust-toolchain.toml`.

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
scripts/smoke.sh                # needs redis-cli
python3 scripts/memory.py       # after a release build
python3 scripts/cluster_test.py # needs redis-cli and pip install redis
scripts/bench.sh                # needs redis-benchmark
cargo +nightly fuzz run commands  # needs cargo-fuzz
```

`crates/node` is the network server. `crates/core` holds the parser, the store, the slot map and the commands. It never reads the clock, random numbers or the network itself, so that a failing simulation can be replayed from its seed. `crates/core/clippy.toml` enforces most of this.
