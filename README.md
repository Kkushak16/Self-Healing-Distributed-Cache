# Self-Healing Distributed Cache

A distributed in-memory cache in Rust. When a node dies, hangs or is cut off, the cluster is designed to move its data to a healthy copy, bring the failed node back safely, and protect the database behind it while it heals.

**Status:** early development. Keys are spread over several nodes, and every shard has a copy on a second node. When a node dies or hangs, its shards move to their copies in a few seconds. Every shard then gets a new copy, and a node that comes back gets its share of the work again. A node that is slow but alive loses its shards as well. Optional commands keep a cache failure from overloading the database behind it. **Not built yet:** a dashboard, tests with random faults on real processes, and a comparison with other caches.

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

Working commands: `GET`, `SET` (with `EX`, `PX`, `EXAT`, `PXAT`), `DEL`, `EXISTS`, `TTL`, `PTTL`, `EXPIRE`, `PEXPIRE`, `FILL.GET`, `FILL.SET`, `PING`, `HELLO 2`, `INFO`, `COMMAND`, and `CLUSTER` with `SLOTS`, `SHARDS`, `NODES`, `INFO`, `MYID` or `KEYSLOT`. As in Redis Cluster, all keys in one command must be in the same slot.

**Memory:** each shard has a fixed pool of 128-byte slots, and long entries span several. The pool cannot fragment, so the limit holds for any mix of sizes. `scripts/memory.py` checks this by filling a server with twice its limit, five times, with values from 8 bytes to 100 KB. With a 256 MB limit the process stayed at 260 MB. An earlier version with ordinary allocations reached 526 MB in the same test.

## Run a cluster

```bash
scripts/cluster.sh 3 7001       # three nodes on ports 7001 to 7003, Ctrl-C stops them
redis-cli -c -p 7001 set greeting hello
redis-cli -c -p 7002 get greeting
redis-cli --cluster check 127.0.0.1:7001
```

To start nodes yourself, give each one the same list in the same order, and a directory of its own: `--nodes 10.0.0.1:7001,10.0.0.2:7001,10.0.0.3:7001 --data-dir /var/lib/cache`. A cluster needs at least 3 nodes. The first 3 decide who serves what, and at least 2 of them must run. Nodes talk to each other on their port plus 10000, over TCP and UDP. A node finds itself in the list by its `--listen` address. If clients reach it at a different address, add `--announce`.

Each node answers `MOVED` for slots that it does not serve.

**Failover:** `scripts/failover_test.py` starts real clusters of three nodes, stops one node, and measures the time until every shard takes writes again. It does this for each node, once with `SIGKILL` and once with `SIGSTOP`. No key that had reached its copy was lost, and a paused node that woke up served no old data. The test also kills every node once, one after the other, and waits for the cluster to heal in between: all 40,000 keys were still there. On one machine, it took between 1.8 and 4.3 seconds. If the stopped node also leads the control group, a new leader must be elected first, and it waits until old leases have ended.

A write is confirmed before the copy has it, so a crash can lose the most recent ones. The [contract](docs/contract.md) gives the limits.

**Slow nodes:** the same test also stops a node for 300 of every 350 ms. Such a node still renews its lease, but clients wait. The others notice, and it hands over all its shards. That took 2 to 3 seconds, and the slowest of 64 reads fell from over 300 ms to under 10 ms.

## Protect the database

If a cache with a 95% hit rate fails, its database gets 20 times its normal load. Slow answers make clients retry, which adds more load. This can go on long after the cache works again.

With `FILL.GET`, a client that misses gets either a token to load the value, or the advice to wait. Each node issues at most `--fill-limit` tokens in any second. [`examples/fill_cache.py`](examples/fill_cache.py) is a small Python client that uses this.

`scripts/overload_test.py` sends 500 requests per second to a real cluster in front of a simulated database. The database can do 100 loads per second, and before the failure it gets about 14. After 5 seconds, the test kills nodes and restarts them, and it watches for 20 more seconds:

| Killed | Clients use | Most loads in a second | Database timeouts | Failed requests |
|---|---|---|---|---|
| One of 3 nodes | `GET` and `SET`, then the database | 524 | 6,324, until the test ended | 2,108 |
| One of 3 nodes | Fill commands, limit 75 | 36 | 0 | 256 |
| All nodes | `GET` and `SET`, then the database | 1,756 | 29,718, until the test ended | 9,906 |
| All nodes | Fill commands, limit 75 | 74 | 0 | 6,670 |

Requests fail in both cases. With the fill commands, the database keeps working, and an empty cache fills as fast as the limit allows.

**Clients:** Tested with redis-py 8.2, ioredis 6.2, node-redis 6.4 and `redis-cli`. redis-py and node-redis start with RESP3, which is not supported: set `protocol=2` in redis-py and `RESP: 2` in node-redis.

## Develop

You need Linux or WSL2, a C compiler and [rustup](https://rustup.rs). The Rust version is pinned in `rust-toolchain.toml`.

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
scripts/smoke.sh                # needs redis-cli
python3 scripts/memory.py       # after a release build
python3 scripts/cluster_test.py # needs redis-cli and pip install redis
python3 scripts/failover_test.py # needs a release build and pip install redis
python3 scripts/overload_test.py # the same
scripts/bench.sh                # needs redis-benchmark
cargo +nightly fuzz run commands  # needs cargo-fuzz
```

`crates/node` is the network server. `crates/core` holds the parser, the store, the slot map and the commands. It never reads the clock, random numbers or the network itself, so that a failing simulation can be replayed from its seed. `crates/core/clippy.toml` enforces most of this.

The simulation in `crates/core/tests/simulation.rs` runs whole clusters in one thread, with crashes, pauses, network splits, lost and late messages, and clocks that drift. `SEEDS=1000` runs more of them, and `SEED=123` replays one. It runs the real code for leases, failover, replication and failure detection. Raft is a small model there; the real `openraft` runs only in the tests with real processes.

`model/lease.qnt` describes the lease rules in [Quint](https://quint-lang.org):

```bash
quint run model/lease.qnt --main=safe --invariant=onePrimary --max-steps=40   # finds nothing
quint run model/lease.qnt --main=hasty --invariant=onePrimary --max-steps=40  # finds two primaries
quint run model/lease.qnt --main=careless --invariant=onePrimary --max-steps=40 --max-samples=1000000  # finds two primaries
```
