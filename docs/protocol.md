# Protocol

Draft 0.1. The numbers are starting values and will be tuned with measurements.

## Clients

Clients speak RESP2, the Redis protocol, and find nodes the way Redis Cluster clients do.

**Key to slot:** `CRC16(key) mod 16384`. If the key contains a non-empty `{tag}`, only the tag is hashed. Shard = slot / 256.

| Group | Commands |
|---|---|
| Data | `GET`, `SET` with `EX`, `PX`, `EXAT` or `PXAT`, `DEL`, `EXISTS`, `TTL`, `PTTL`, `EXPIRE`, `PEXPIRE` |
| Cluster | `CLUSTER SLOTS`, `CLUSTER SHARDS`, `CLUSTER NODES`, `CLUSTER INFO`, `CLUSTER MYID`, `CLUSTER KEYSLOT` |
| Connection | `PING`, `HELLO 2`, `CLIENT SETINFO`, `COMMAND`, `INFO`, and `INFO shards` for the shard map as this node knows it |
| Fill | `FILL.GET`, `FILL.SET` |
| Safer writes | `WAIT` |

| Reply | When |
|---|---|
| `-MOVED <slot> <host>:<port>` | Another node is the primary |
| `-CLUSTERDOWN` | The shard has no primary, or this node's lease has expired |
| `-TRYAGAIN` | The shard is moving to another node; ask again in a moment |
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
- `FILL.SET key token value [PX ms]` stores the value only if the token is still valid. It takes the same expiry options as `SET`. It replies `OK`, or nil if the token is no longer valid. The client can use the value it loaded in both cases.

Any write or delete of the key cancels its token, also a `DEL` of a key that is missing. So if the application deletes the key after each change in the database, a slow loader cannot store an outdated value. A client whose load failed can use `DEL` too, so that the next client may try at once.

A token lasts 10 seconds. Tokens are not replicated: a failover or a move cancels them.

**Limit:** `--fill-limit` is the most tokens that a node issues in any second. Up to a tenth of them can come at once, and the rest are spread evenly, so the limit is exact, but a steady flow reaches only about 91% of it. It holds at the moment a node issues the tokens: network delays can push a few loads together. The cluster as a whole starts at most `limit x nodes` loads per second. If one node has most of the busy keys, the cluster allows less.

**What clients must do:** the limit works only if clients never go to the database without a token, also when the cache does not answer. During a failover, some requests then fail. `examples/fill_cache.py` shows such a client. It retries, but each request earns only a tenth of a retry, so that a long outage does not cause a flood of them.

### WAIT

`WAIT replicas ms` waits until the replica has everything that this connection has written so far, or until the time is over. It replies with the number of replicas that have it: 1 or 0, because each shard has one replica. Send it on the same connection as the writes. The server answers nothing else on that connection in the meantime.

- **1:** the writes survive a failover. They are still lost if no good copy is left and the shard restarts empty.
- **0:** the time is over. The writes are in place, but a failover may lose them.
- **An error:** one of the shards has moved since the write, so nobody knows if its copy had it. Write again.

The replica counts only if the control group may promote it: the map says `ready`, and the primary still sends it changes. The primary must also hold a valid lease, because otherwise another node may have taken over already.

A time of 0 means no limit in Redis. Here, no `WAIT` takes longer than 60 seconds.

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

The same map gives the shard a new replica, which starts as `syncing` and gets a copy. If only the shard's own primary has room left, the replica of another shard goes there, and this shard gets the place that becomes free. If possible, that is a replica without data yet. Otherwise the other shard has only one copy until its new one is ready.

### Planned moves

A node that comes back has no shards. The leader then moves some to it, until no node has two more than another. It starts a move only while fewer than four shards lack a ready replica, so repair after a failure comes first.

A copy moves first: the leader chooses another replica, which gets a copy. Until that is `ready`, the shard has only one copy. Later, a primary can hand over to its `ready` replica:

1. The leader commits a map that marks the shard as `moving`.
2. The primary learns this map, stops serving the shard, and sends the rest of its log. Clients get `TRYAGAIN`.
3. When the replica has confirmed everything, the primary says so in its next lease request. The leader accepts that only if the request was made with the current map. Otherwise it could be left over from an earlier move that was cancelled.
4. The leader commits the replica as primary, with the epoch raised by one, and the old primary as its replica. The old primary keeps its data, because both have the same, so no copy is needed.

While a shard is moving, nodes that know about it ask for leases every 50 ms instead of every 500 ms. If the replica falls behind or either node fails, the move is cancelled or becomes a normal failover.

## Failure detection

Losing a lease already detects a dead primary. SWIM covers what leases cannot see:

- which replicas are dead and need replacing
- a primary that can reach the control group but not the other nodes

Each node probes one random member every 500 ms. After 200 ms without a reply it asks three others to probe. If they also fail, it marks the member as suspect. Every message carries what its sender believes about all nodes, which is small enough for one packet. A suspected member can clear itself by raising its incarnation number. After 2 seconds without that, it is considered dead.

SWIM never changes ownership. Each node sends its list of dead nodes with its renewals. If most of the other live nodes call a node dead, the leader stops renewing its lease, which starts a normal failover. If half the cluster or more is accused, the probes themselves are the likely problem, and the leader ignores them.

### Slow nodes

A node can answer probes and renew its lease while requests hang. So every node also sends each other node a request over TCP every 200 ms, which takes the same locks as commands. A node is slow for its peer if at least 5 of the last 10 requests took 100 ms or more. A refused connection says nothing about speed and does not count.

Nodes send the list of slow nodes with their renewals. If most of the other live nodes call a node slow, the leader takes everything from it:

1. All its shards with a `ready` replica on a healthy node move there at once, as described under "Planned moves". No confirmed write is lost, and nothing has to be copied.
2. Its replicas are then replaced by new ones on healthy nodes, a few at a time. If the healthy nodes have no room, some stay.

It gets shards again 10 seconds after the last such report. A slow node also sees all others as slow, but that is only one vote. If half the cluster or more looks slow, the network or the machine is the likely cause, and nothing moves.

## Replication

Each shard has a log of writes. The primary gives each write the next offset, applies it, replies to the client, and then sends it to the replica with the shard, epoch, `since` and offset. The pair `(epoch, offset)` is the version of the entry. Only one batch per pair of nodes is on the way at a time, so a slow replica gets larger batches, not more of them.

- A replica ignores messages with another epoch or `since`. If its own epoch is newer, it says so, and the sender stops acting as primary for that shard.
- Operations carry absolute expiry times, never durations.
- When the primary evicts a key or frees an expired one, it logs a delete. The replica never evicts or expires by itself. It does exactly what the log says, so both copies use the same slots.
- Each shard has a fixed memory pool that is the same size on every node, so a replica always has room for what its primary holds. With `n` nodes, each one has room for `128 / (n - 1)` copies, at most 64: all shards twice, with one node gone.
- One eighth of a node's memory, and at least 4 MiB, is for changes that wait for a replica. If this is full, the primary gives up the replica that would need more. The leader then assigns a replica again, which gets a new copy.

**Lag limit:** with every renewal, a primary lists the replicas that have not confirmed all writes older than 1 second. The leader marks them as `syncing` before it grants the lease. This gives the bound in promise P2: a promoted replica was at most 1 second behind when the last lease was requested, and the old primary served for at most 2 seconds after that.

## Rejoin and repair

A restarted node has a new run ID and is empty. A node that was removed while it was cut off drops its data when it learns that. Both join again without shards and get new ones as described under "Planned moves".

When a primary gets a replica, it first asks for the offset of the last change the replica has:

| Situation | Action |
|---|---|
| The log still holds the next offset | Send the rest of the log |
| The replica is empty | Copy the shard |
| Anything else | Report the replica as lost. The leader then assigns one again, which starts empty |

The first case covers lost connections and pauses that are shorter than a lease, and a primary that has just handed over its shard. A longer absence always needs a copy, because the leader has given the shard to another node by then.

**Copy:** the primary goes through its hash table and puts every entry into the log, between the new changes. It adds about 256 KiB at a time, when the replica has confirmed the last part, and no more while the log uses over half of its memory. The replica applies the log in order. So at every offset it holds a part of what the primary held then:

- An old copied entry cannot replace a newer value or bring back a deleted key. No versions of single keys are needed.
- The replica never needs more memory than the primary.

An entry stays in its hash bucket for as long as it exists, so a change during the copy cannot make the primary miss one. Hot entries do not go first, because a replica takes over only when it has everything. Each entry carries how often it was used instead, so that a promoted copy evicts the right ones.

A replica is reported `ready` only when it has confirmed the whole copy and is within the lag limit. Every assignment of a replica gets at most one copy. If the log runs out of memory later, the replica is lost and assigned again, so a `ready` replica is never emptied.

One late message needs care: a request that calls the replica `ready` could arrive after a later one that did not. If the map version has changed since, the leader ignores it. If not, the primary reports the replica as lost, which makes the late request invalid.

## Between nodes

- **TCP** for control, replication and copies: 4-byte length, 1-byte protocol version, then a `postcard` message. The length is checked against a limit before memory is allocated.
- **UDP** for SWIM probes and gossip.

![Failover sequence](diagrams/failover.svg)
