# Contract

What the cache promises, which failures it is designed to survive, and what it does not promise. Each promise names the check that tests it. All of them are tested now.

## Terms

- **Slot:** one of 16,384 buckets. A key always maps to the same slot.
- **Shard:** 256 consecutive slots. There are 64 shards. A shard is the unit of ownership, replication and repair.
- **Primary:** the one node that serves a shard. **Replica:** a node that holds a copy and serves no clients.
- **Control group:** three nodes that agree, by majority, on who owns each shard.
- **Lease:** permission for a node to serve for a short time.
- **Epoch:** a number for each shard that rises every time its primary changes.

## Failures we design for

| Failure | Expected behaviour |
|---|---|
| A node crashes | Its shards move to their replicas |
| A node restarts with empty memory | It rejoins as a replica and copies the data. Then some shards move back to it |
| The network splits | Only the side with a control majority can keep serving |
| Messages are lost, delayed, repeated or reordered | No effect on the promises below |
| A process pauses for seconds | It finds its lease expired and stops serving |
| A node is slow but alive | The other nodes notice, and its shards move to healthy nodes without losing writes |
| The control leader fails | A new leader is elected; serving continues if this takes less than the remaining lease time |

## Assumptions

- Clocks used for leases drift by at most 4.7% each. Clocks do not need to agree on the time of day for safety.
- The lease clock keeps running while a machine is suspended. On Linux this means `CLOCK_BOOTTIME`, because `CLOCK_MONOTONIC` stops.
- The first three nodes keep their `--data-dir`. If one of them loses it, it must not come back at the same address while the cluster is in use.
- Nodes are not malicious, and the network between them is private. There is no authentication or encryption. Do not expose a node to the internet.
- The application has a database that holds the true data.

## Promises

| # | Promise | How it is checked |
|---|---|---|
| P1 | At most one node holds the right to serve a shard at any moment | Checked after every step of the [simulation](../crates/core/tests/simulation.rs); [formal model](../model/lease.qnt) of the lease rules; [random faults on real processes](../scripts/chaos_test.py) |
| P2 | A failover loses only recent writes: those acknowledged within the last 3 seconds before the old primary stopped serving | The simulation compares each promoted copy with all confirmed writes; so does the [test with random faults](../scripts/chaos_test.py) on real processes, whose network links are really cut |
| P3 | A copy that is not up to date is never promoted. If no good copy exists, the shard restarts empty | Checked at every promotion in the simulation |
| P4 | When faults stop, both copies of a shard become identical, ignoring expired keys | Checksums of both copies of every shard at the end of each simulation; [real nodes](../scripts/failover_test.py) are killed one after the other |
| P5 | Clients that load only with a token from the fill commands start at most `--fill-limit` database loads in any second for each node | Tests of the limit; [counted at a simulated database](../scripts/overload_test.py) while real nodes are killed |
| P6 | A value loaded with a token is never stored if the key was written or deleted after the token was issued, unless a failover lost that write | Checked at every fill in the simulation |
| P7 | A write for which `WAIT` returned 1 is not lost when its shard moves to its copy | Checked at every promotion in the simulation; random faults and [failovers](../scripts/failover_test.py) on real processes |

P2 relies on the replica being less than 1 second behind when the last lease was requested, plus the 2-second lease. See [Protocol](protocol.md#replication).

## Not promised

- **Durability.** Data lives only in memory. If a shard has no good copy left, it starts empty. That also loses writes for which `WAIT` returned 1.
- **No lost writes.** A write is acknowledged before the replica has it, unless the client asks for more with [`WAIT`](protocol.md#wait). Losing a new key causes a miss. Losing an overwrite can bring back the older value until it expires or is written again. Losing a delete can bring back the deleted value in the same way.
- **Linearizability across failover.** This follows from the point above.
- **Availability without a control majority.** If two of the three control nodes are down, every primary stops serving within 2 seconds. The application must then use its database directly.
- **Exact expiry.** Expiry uses the time of day, so after a failover it can be off by the difference between two nodes' clocks.
- **Database protection for plain `GET`.** A plain miss returns nil, and the cache cannot see what the client does next.
- **An answer for every request.** With the fill commands, requests can fail while the cache recovers. That is the price for a database that keeps working.
