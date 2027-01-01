# Self-Healing Distributed Cache

A distributed in-memory cache in Rust. When a node dies, hangs or is cut off, the cluster is designed to move its data to a healthy copy, bring the failed node back safely, and protect the database behind it while it heals.

**Status:** a portfolio project, not for production. All planned parts are built. Keys are spread over several nodes, and every shard has a copy on a second node. When a node dies or hangs, its shards move to their copies in a few seconds. Every shard then gets a new copy, and a node that comes back gets its share of the work again. A node that is slow but alive loses its shards as well. Optional commands keep a cache failure from overloading the database behind it.

## Try to break it

```bash
scripts/demo.sh    # Linux or WSL2, with rustup and Python 3
```

This builds the cache, starts five nodes with load and a simulated database, and serves a page on <http://127.0.0.1:8080>. There you can kill, pause and slow down nodes, and turn the database protection off.

![The demo after all five nodes were killed and restarted: every shard has two copies again, and the database gets 66 loads per second, below its limit of 100](docs/diagrams/demo.png)

## Results

All numbers come from one laptop (Intel i7-13620H, WSL2) that was busy with other programs. Each one has a script that you can run.

| Question | Answer | Script |
|---|---|---|
| How long does a shard take no writes after its node is killed? | Median 2.2 s, 90% within 4.1 s, at most 4.4 s (30 kills, 637 shards) | `scripts/failover_times.py` |
| Does the contract hold under random faults on real processes? | Yes, in 12 runs of one minute with different faults: 493,590 confirmed writes, 2,379 failovers and moves | `scripts/chaos_test.py` |
| How much load reaches the database when all nodes die? | At most 70 loads per second with the fill commands, 1,766 without | `scripts/overload_test.py` |
| Does memory stay within its limit? | 262 MB for a limit of 256 MB | `scripts/memory.py` |
| How fast is it? | See [Comparison with Valkey](#comparison-with-valkey) | `scripts/compare.py` |

The failover times form two groups, around 2 seconds and around 4 seconds. The second group is what the design predicts if the killed node also led the control group: a new leader must be elected first, and it waits until old leases have ended.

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

Working commands: `GET`, `SET` (with `EX`, `PX`, `EXAT`, `PXAT`), `DEL`, `EXISTS`, `TTL`, `PTTL`, `EXPIRE`, `PEXPIRE`, `FILL.GET`, `FILL.SET`, `WAIT`, `PING`, `HELLO 2`, `INFO`, `COMMAND`, and `CLUSTER` with `SLOTS`, `SHARDS`, `NODES`, `INFO`, `MYID` or `KEYSLOT`. As in Redis Cluster, all keys in one command must be in the same slot.

**Memory:** each shard has a fixed pool of 128-byte slots, and long entries span several. The pool cannot fragment, so the limit holds for any mix of sizes. `scripts/memory.py` checks this by filling a server with twice its limit, five times, with values from 8 bytes to 100 KB. With a 256 MB limit the process stayed at 262 MB. An earlier version with ordinary allocations reached 526 MB in the same test.

## Run a cluster

```bash
scripts/cluster.sh 3 7001       # three nodes on ports 7001 to 7003, Ctrl-C stops them
redis-cli -c -p 7001 set greeting hello
redis-cli -c -p 7002 get greeting
redis-cli --cluster check 127.0.0.1:7001
```

To start nodes yourself, give each one the same list in the same order, and a directory of its own: `--nodes 10.0.0.1:7001,10.0.0.2:7001,10.0.0.3:7001 --data-dir /var/lib/cache`. A cluster needs at least 3 nodes. The first 3 decide who serves what, and at least 2 of them must run. Nodes talk to each other on their port plus 10000, over TCP and UDP. A node finds itself in the list by its `--listen` address. If clients reach it at a different address, add `--announce`.

Each node answers `MOVED` for slots that it does not serve.

**Failover:** `scripts/failover_test.py` starts real clusters of three nodes, stops one node, and measures the time until every shard takes writes again. It does this for each node, once with `SIGKILL` and once with `SIGSTOP`. No key that had reached its copy was lost, and a paused node that woke up served no old data. The test also kills every node once, one after the other, and waits for the cluster to heal in between: all 40,000 keys were still there.

A write is confirmed before the copy has it, so a crash can lose the most recent ones. The [contract](docs/contract.md) gives the limits.

**Safer writes:** send `WAIT 1 200` on the same connection after a write. The reply is 1 once the copy has the write, and 0 if that takes more than 200 ms. After a 1, a failover does not lose the write, unless the shard has no good copy left and restarts empty. In the failover test, one client wrote this way until its node was killed or paused. All 16,159 writes of six such failures were still there. A write with its `WAIT` took 0.16 to 0.20 ms (median) on an otherwise idle cluster.

**Slow nodes:** the same test also stops a node for 300 of every 350 ms. Such a node still renews its lease, but clients wait. The others notice, and it hands over all its shards. That took 2 to 3 seconds, and the slowest of 64 reads fell from over 300 ms to under 10 ms.

**Random faults:** `scripts/chaos_test.py` gives five real nodes a network of their own. For a minute, it crashes, pauses and slows down nodes, cuts links in one or both directions, splits the cluster and delays messages, often several at once. Eight clients check every answer against the [contract](docs/contract.md): only writes from the last 3 seconds may be missing, and a lost write never comes back. Then the cluster must heal within a minute; it took 12 to 30 seconds. The oldest write that a failover lost was made 1.9 seconds before the old primary's last answer. To check the test itself, I planted three bugs: nodes that ignore the end of their lease, promotion of incomplete copies, and promotion of copies that had fallen behind. It found each of them, although not with every seed. In four later runs, half of the writes also used `WAIT`. It returned 1 for 27,488 of them, and no failover lost one of those.

## Protect the database

If a cache with a 95% hit rate fails, its database gets 20 times its normal load. Slow answers make clients retry, which adds more load. This can go on long after the cache works again.

With `FILL.GET`, a client that misses gets either a token to load the value, or the advice to wait. Each node issues at most `--fill-limit` tokens in any second. [`examples/fill_cache.py`](examples/fill_cache.py) is a small Python client that uses this.

`scripts/overload_test.py` sends 500 requests per second to a real cluster in front of a simulated database. The database can do 100 loads per second, and before the failure it gets about 13. After 5 seconds, the test kills nodes and restarts them, and it watches for 20 more seconds:

| Killed | Clients use | Most loads in a second | Database timeouts | Failed requests | Hit rate 90% again |
|---|---|---|---|---|---|
| One of 3 nodes | `GET` and `SET`, then the database | 521 | 6,411, until the test ended | 2,137 | Not within 20 s |
| One of 3 nodes | Fill commands, limit 75 | 35 | 0 | 336 | After 3 s |
| All nodes | `GET` and `SET`, then the database | 1,766 | 29,817, until the test ended | 9,939 | Not within 20 s |
| All nodes | Fill commands, limit 75 | 70 | 0 | 6,725 | Not within 20 s |

Requests fail in both cases. With the fill commands, the database keeps working, and an empty cache fills as fast as the limit allows. For 1,500 keys and a limit of 75, that takes at least 20 seconds.

**Clients:** Tested with redis-py 8.2, ioredis 6.2, node-redis 6.4 and `redis-cli`. redis-py and node-redis start with RESP3, which is not supported: set `protocol=2` in redis-py and `RESP: 2` in node-redis.

## Comparison with Valkey

`scripts/compare.py` runs `redis-benchmark` with 50 connections and 100-byte values against this cache and Valkey 9.0.6, in turns on the same machine. The table shows the best of five runs, because other programs only make results worse. The last column is the median processor time that the servers used for each command.

| | Requests/s | p50 | p99 | p99.9 | Processor time |
|---|---|---|---|---|---|
| **Write, 1 at once** | | | | | |
| One server, this cache | 319,744 | 0.095 ms | 0.263 ms | 0.327 ms | 9.80 µs |
| One server, Valkey | 133,289 | 0.327 ms | 0.671 ms | 0.855 ms | 7.08 µs |
| One server, Valkey, 4 I/O threads | 399,600 | 0.071 ms | 0.239 ms | 0.375 ms | 9.03 µs |
| 3 shares with copies, this cache | 319,744 | 0.095 ms | 0.359 ms | 0.543 ms | 20.15 µs |
| 3 shares with copies, Valkey | 319,744 | 0.103 ms | 0.391 ms | 1.087 ms | 13.83 µs |
| **Read, 1 at once** | | | | | |
| One server, this cache | 319,744 | 0.103 ms | 0.271 ms | 0.335 ms | 10.28 µs |
| One server, Valkey | 145,402 | 0.303 ms | 0.607 ms | 0.759 ms | 6.95 µs |
| One server, Valkey, 4 I/O threads | 399,600 | 0.063 ms | 0.207 ms | 0.311 ms | 8.75 µs |
| 3 shares with copies, this cache | 319,744 | 0.079 ms | 0.263 ms | 0.415 ms | 13.57 µs |
| 3 shares with copies, Valkey | 400,000 | 0.063 ms | 0.343 ms | 0.559 ms | 6.10 µs |
| **Write, 16 at once** | | | | | |
| One server, this cache | 3,197,442 | 0.143 ms | 0.495 ms | 1.199 ms | 1.77 µs |
| One server, Valkey | 1,141,552 | 0.671 ms | 1.207 ms | 1.535 ms | 0.90 µs |
| One server, Valkey, 4 I/O threads | 1,452,960 | 0.495 ms | 0.975 ms | 1.167 ms | 2.75 µs |
| 3 shares with copies, this cache | 2,281,802 | 0.223 ms | 1.303 ms | 2.487 ms | 4.60 µs |
| 3 shares with copies, Valkey | 1,229,256 | 0.455 ms | 1.703 ms | 2.447 ms | 4.13 µs |
| **Read, 16 at once** | | | | | |
| One server, this cache | 3,197,442 | 0.135 ms | 0.367 ms | 0.503 ms | 1.41 µs |
| One server, Valkey | 1,229,256 | 0.575 ms | 1.103 ms | 1.479 ms | 0.81 µs |
| One server, Valkey, 4 I/O threads | 1,776,199 | 0.375 ms | 0.799 ms | 1.015 ms | 2.18 µs |
| 3 shares with copies, this cache | 3,197,442 | 0.119 ms | 0.327 ms | 0.455 ms | 1.36 µs |
| 3 shares with copies, Valkey | 2,664,890 | 0.199 ms | 0.663 ms | 0.823 ms | 1.01 µs |

- **Valkey does more with less.** Without extra I/O threads, it needs less processor time per command in every row. It handles all commands on one thread, without locks between threads.
- **This cache is faster for large batches** because it spreads the work over all processor cores. That costs more processor time in total.
- **For single requests,** one Valkey server with 4 I/O threads has lower latency than this cache.
- Client and servers share one machine here. `redis-benchmark` looks at the clock every 0.25 s, and the fastest runs took only 1 to 1.25 s, so those rates can be off by about 25%. The latencies are more exact. Valkey has many features that this cache does not have.

## What I would do next

- **Faster failover:** most of the 2 seconds is the lease. A shorter one means more false alarms on a busy machine.
- **Tests on several machines.** Everything here ran on one, so real networks, clocks and disks are not tested.
- **Changing the cluster while it runs.** The list of nodes is fixed at the start.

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
python3 scripts/chaos_test.py 60 1 # the same. The numbers are seconds and the seed
python3 scripts/failover_times.py # the same
scripts/demo.sh --check         # tests the demo
scripts/bench.sh                # needs redis-benchmark
python3 scripts/compare.py      # needs redis-benchmark and Valkey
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
