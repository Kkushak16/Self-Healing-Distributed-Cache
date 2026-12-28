# Protocol

Draft 0.1. The numbers are starting values and will be tuned with measurements. Not built yet: the fill commands, planned moves, slow-node reports, and everything under "Rejoin and repair".

## Clients

Clients speak RESP2, the Redis protocol, and find nodes the way Redis Cluster clients do.

**Key to slot:** `CRC16(key) mod 16384`. If the key contains a non-empty `{tag}`, only the tag is hashed. Shard = slot / 256.

| Group | Commands |
|---|---|
| Data | `GET`, `SET` with `EX`, `PX`, `EXAT` or `PXAT`, `DEL`, `EXISTS`, `TTL`, `PTTL`, `EXPIRE`, `PEXPIRE` |
| Cluster | `CLUSTER SLOTS`, `CLUSTER SHARDS`, `CLUSTER NODES`, `CLUSTER INFO`, `CLUSTER MYID`, `CLUSTER KEYSLOT` |
| Connection | `PING`, `HELLO 2`, `CLIENT SETINFO`, `COMMAND`, `INFO` |
| Fill | `FILL.GET`, `FILL.SET` |

| Reply | When |
|---|---|
| `-MOVED <slot> <host>:<port>` | Another node is the primary |
| `-CLUSTERDOWN` | The shard has no primary, or this node's lease has expired |
| `-CROSSSLOT` | One command names keys in different slots |

`COMMAND` lists only the commands that name keys. Some clients read it to find the key in a command.

Every node is started with the same list of nodes. A node's ID is its position in the list, counted from 1, as 40 hexadecimal digits. `CLUSTER SLOTS` lists only primaries, because replicas serve no reads. `CLUSTER NODES` calls every node a master, because each one can be primary for some shards and replica for others.

Limits: keys up to 1 KiB, values up to 1 MiB. The server checks lengths before it allocates memory.

### Fill commands

These stop many clients from loading the same missing key at once.

- `FILL.GET key` returns one of:
  - `["HIT", value]`
  - `["LOAD", token]`: load the value from the database, then call `FILL.SET`
  - `["WAIT", ms]`: someone else is loading it, or the load limit is reached; ask again later
- `FILL.SET key token value [PX ms]` stores the value only if the token is still valid. Any write or delete of the key cancels its token, so a slow loader cannot overwrite newer data.

A token lasts 10 seconds. Each node limits how many tokens it issues per second, so the whole cluster starts at most `limit x nodes` loads per second. Tokens are not replicated: a failover cancels them.

## Control group

The first three nodes of the list run Raft (`openraft`) and store one small state: the shard map. For each shard it holds the primary, the epoch, the replica, whether the replica is `ready` or `syncing`, and `since`: the map version that chose this replica. The map has a version that only goes up.

Every change is a complete new map. It is applied only if its version is exactly one higher than the current one, and if the leader that proposed it still leads in the same Raft term. So a decision based on an outdated map has no effect.

The three nodes keep their Raft log and vote on disk, in `--data-dir`. A node that loses this directory could vote twice in one term, so it must not return under the same address while the cluster is in use.

Each process picks a random **run ID** when it starts. The control group treats a new run ID as a new, empty node, even if the address is the same.

**First placement:** a new cluster waits until all nodes have joined, or 10 seconds. Then each node gets one range of slots, and replicas are spread evenly over the other nodes.

### Leases

One lease covers a whole node. Values: lease 2 s, renewal every 500 ms, control wait 2.2 s.

1. A node notes its clock as `t0` and sends a renewal request to all three control nodes. Only the leader answers.
2. The control leader confirms with a majority that it is still the leader. The confirmation must start after the request arrives.
3. The leader replies with the current shard map and notes its own clock as the last grant time.
4. The node's lease is valid until `t0 + 2 s` on its own clock.

A node serves a shard only if its lease is valid **and** the newest map it has seen names it, with its current run ID, as primary. It learns the map before it extends the lease, so a shard that moved away stops first.

It reads the lease before each batch of commands and checks it again just before it sends the replies. If the lease ran out in between, for example because the process was suspended, it closes the connection instead. The client then knows that the outcome is unknown.

**Why this is safe**

- The node counts from before it sent the request. The leader counts from after it granted it. So the node always stops first, as long as clock drift stays within bounds: `2.2 / (1 + d) >= 2.0 / (1 - d)` holds for `d` up to 4.7%.
- While a new map is being committed, the leader grants no lease, because the reply would carry the old map.
- Step 2 stops a replaced leader from granting leases that the new leader does not know about.
- A new leader does not know the last grant times. It waits 2.2 s after its election before it takes a shard from any node. It can renew existing leases at once.

### Failover

1. The leader has granted a node no lease for 2.2 s, so that node's lease has expired.
2. For each shard the node owned, the leader commits a new map with the epoch raised by one:
   - If the replica is `ready` and is renewing its own lease, it becomes primary.
   - Otherwise a healthy node becomes primary with an **empty** shard. An empty shard causes misses; an outdated copy would return old values.
3. The control nodes learn the new map through Raft, and the others with their next renewal, at most 500 ms later. Clients learn it from `MOVED` or `CLUSTER SLOTS`.

The new primary then needs a new replica. Until repair is built, that replica stays `syncing` unless the shard was empty, so a second failure can empty the shard.

### Planned moves

To move a shard from a live node, the leader first commits a map in which the shard has no primary. It commits the new primary only after the old one confirms it has stopped, or after 2.2 s.

## Failure detection

Losing a lease already detects a dead primary. SWIM covers what leases cannot see:

- which replicas are dead and need replacing
- a primary that can reach the control group but not the other nodes

Each node probes one random member every 500 ms. After 200 ms without a reply it asks three others to probe. If they also fail, it marks the member as suspect. Every message carries what its sender believes about all nodes, which is small enough for one packet. A suspected member can clear itself by raising its incarnation number. After 2 seconds without that, it is considered dead.

SWIM never changes ownership. Each node sends its list of dead nodes with its renewals. If most of the other live nodes call a node dead, the leader stops renewing its lease, which starts a normal failover. If half the cluster or more is accused, the probes themselves are the likely problem, and the leader ignores them.

**Slow nodes** (not built yet)**:** nodes also report the latency and error rate of real requests, because a node can answer probes while its requests hang.

## Replication

Each shard has a log of writes. The primary gives each write the next offset, applies it, replies to the client, and then sends it to the replica with the shard, epoch, `since` and offset. The pair `(epoch, offset)` is the version of the entry. Only one batch per pair of nodes is on the way at a time, so a slow replica gets larger batches, not more of them.

- A replica ignores messages with another epoch or `since`. If its own epoch is newer, it says so, and the sender stops acting as primary for that shard.
- Operations carry absolute expiry times, never durations.
- When the primary evicts a key or frees an expired one, it logs a delete. The replica never evicts or expires by itself. It does exactly what the log says, so both copies use the same slots.
- Each shard has a fixed memory pool that is the same size on every node, so a replica always has room for what its primary holds. With `n` nodes, each one has room for `128 / (n - 1)` copies, at most 64: all shards twice, with one node gone.
- One eighth of a node's memory, and at least 4 MiB, is for changes that wait for a replica. If this is full, the primary gives up the replica that would need more. That replica counts as `syncing` until it is repaired.

**Lag limit:** with every renewal, a primary lists the replicas that have not confirmed all writes older than 1 second. The leader marks them as `syncing` before it grants the lease. This gives the bound in promise P2: a promoted replica was at most 1 second behind when the last lease was requested, and the old primary served for at most 2 seconds after that.

## Rejoin and repair

A replica tells the primary the last version it has. The primary then chooses:

| Situation | Action |
|---|---|
| Same epoch, and the log still holds the next offset | Replay the log |
| Previous epoch, offset not beyond the point where the new epoch began, and the log still holds the next offset | Replay the log |
| Anything else, including writes the new primary never received | Drop the shard and copy it |

**Copy:** the primary sends entries with their versions, most used first, at a limited rate, while new writes keep flowing through the log. The replica keeps the newer version of each key. Until the copy ends it also remembers the versions of deleted keys, so an old copied entry cannot bring a deleted key back.

The primary reports the replica as caught up only when the copy is finished and the replica is within the lag limit. The leader then marks it `ready`.

## Between nodes

- **TCP** for control, replication and copies: 4-byte length, 1-byte protocol version, then a `postcard` message. The length is checked against a limit before memory is allocated.
- **UDP** for SWIM probes and gossip.

![Failover sequence](diagrams/failover.svg)
