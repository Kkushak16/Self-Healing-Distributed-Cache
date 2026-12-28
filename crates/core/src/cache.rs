//! One node's data: runs client commands on the shards it serves, and keeps replicas up to date.
//!
//! Each shard is locked by itself. Its role changes under the same lock that commands take, so a
//! command never runs on a shard that has moved away.

use crate::control::{Grant, LAG_MS, LEASE_MS, Renew, ReplicaReport, copies_per_node};
use crate::map::{self, Assignment, Node, Nodes, ShardMap};
use crate::resp;
use crate::slot::{SHARDS, shard_of, slot_of};
use crate::store::{Change, NEVER, Shard, Stats, memory_for};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

pub const MAX_KEY: usize = 1024;

/// Commands that name keys: name, number of arguments as Redis counts them, flag, position of the
/// last key. Cluster clients read this to learn which node to ask.
const KEY_COMMANDS: [(&str, i64, &str, i64); 8] = [
    ("get", 2, "readonly", 1),
    ("set", -3, "write", 1),
    ("del", -2, "write", -1),
    ("exists", -2, "readonly", -1),
    ("ttl", 2, "readonly", 1),
    ("pttl", 2, "readonly", 1),
    ("expire", 3, "write", 1),
    ("pexpire", 3, "write", 1),
];

const WRONG_ARGS: &str = "ERR wrong number of arguments";
const SYNTAX: &str = "ERR syntax error";
const NOT_INTEGER: &str = "ERR value is not an integer or out of range";
const BAD_EXPIRY: &str = "ERR invalid expire time";

/// Data that waits for a replica may use this much memory, or an eighth of the node's memory if
/// that is more.
const MIN_LOG: usize = 4 << 20;
/// A replication message ends after this many bytes, or after one longer change.
const BATCH: usize = 1 << 20;

pub struct Cache {
    nodes: Nodes,
    me: usize,
    /// Tells this process apart from others that ran on the same address.
    run: u64,
    memory: usize,
    shard_memory: usize,
    seed: u64,
    copies: Vec<Mutex<Copy>>,
    /// Always locked before a copy, never after.
    map: RwLock<Arc<ShardMap>>,
    /// This node may serve clients until its clock shows this time.
    lease: AtomicU64,
    log_bytes: AtomicUsize,
    log_limit: usize,
}

#[derive(Debug, Clone, core::marker::Copy, PartialEq, Eq)]
enum Role {
    None,
    Primary,
    Replica,
}

/// This node's copy of one shard.
struct Copy {
    role: Role,
    epoch: u32,
    /// Which assignment of the replica this is about. 0 if there is no replica.
    since: u64,
    /// Changes made to the shard since it started empty. A primary without a replica does not count
    /// them, but the number is never 0 if the shard may hold data.
    offset: u64,
    data: Option<Shard>,
    /// Primary only: the newest changes, which the replica has not confirmed, and when they were
    /// made.
    log: VecDeque<(u64, Change)>,
    link: Link,
}

/// What a primary knows about its replica.
#[derive(Debug, Clone, core::marker::Copy, PartialEq, Eq)]
enum Link {
    /// The replica has not answered yet.
    Unknown,
    Synced,
    /// The log no longer reaches back to what the replica has, or there is no replica.
    // shortcut: such a replica stays behind until the shard moves; phase 4 copies the shard to it.
    Lost,
}

/// Changes to one shard, from its primary to its replica.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Append {
    pub shard: usize,
    pub epoch: u32,
    pub since: u64,
    /// The offset of the first change.
    pub first: u64,
    #[serde(with = "serde_bytes")]
    pub changes: Vec<u8>,
}

/// The replica's answer: the last change it has.
#[derive(Debug, Clone, core::marker::Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Have {
    pub shard: usize,
    /// If this is newer than the primary's epoch, the primary has been replaced.
    pub epoch: u32,
    pub since: u64,
    pub offset: u64,
}

/// When a batch of commands runs, and whether the node may serve clients then.
#[derive(Debug, Clone, core::marker::Copy)]
pub struct Moment {
    /// Milliseconds since the Unix epoch, for expiry.
    pub wall: u64,
    /// Milliseconds on a clock that never jumps and runs during sleep, for leases.
    pub mono: u64,
    lease: u64,
}

impl Moment {
    pub fn leased(&self) -> bool {
        self.mono < self.lease
    }
}

enum Failure {
    Message(&'static str),
    Moved { slot: u16, owner: usize },
}

impl From<&'static str> for Failure {
    fn from(message: &'static str) -> Self {
        Self::Message(message)
    }
}

const DOWN: &str = "CLUSTERDOWN This node may not serve the slot now";

impl Cache {
    /// A node that serves every slot alone, for ever.
    pub fn standalone(node: Node, memory: usize, seed: u64) -> Self {
        let nodes = Nodes::new(vec![node]).expect("one node is a valid list");
        let cache = Self::build(nodes, 0, 1, memory, memory / usize::from(SHARDS), seed);
        let mut map = ShardMap::empty(1);
        (map.version, map.runs[0]) = (1, 1);
        for shard in &mut map.shards {
            (shard.primary, shard.epoch, shard.born) = (Some(0), 1, 1);
        }
        cache.apply(&map);
        cache.lease.store(NEVER, Ordering::Release);
        cache
    }

    /// Node `me` of a cluster. It serves nothing until it gets a lease. `run` must be random and
    /// not 0. All nodes need the same `memory`, so that a replica has room for what its primary has.
    pub fn clustered(nodes: Nodes, me: usize, run: u64, memory: usize, seed: u64) -> Self {
        let each = memory / 8 * 7 / copies_per_node(nodes.count());
        Self::build(nodes, me, run, memory, each, seed)
    }

    fn build(nodes: Nodes, me: usize, run: u64, memory: usize, each: usize, seed: u64) -> Self {
        let copy = |_| {
            Mutex::new(Copy {
                role: Role::None,
                epoch: 0,
                since: 0,
                offset: 0,
                data: None,
                log: VecDeque::new(),
                link: Link::Lost,
            })
        };
        Self {
            map: RwLock::new(Arc::new(ShardMap::empty(nodes.count()))),
            nodes,
            me,
            run,
            memory,
            shard_memory: each,
            seed,
            copies: (0..SHARDS).map(copy).collect(),
            lease: AtomicU64::new(0),
            log_bytes: AtomicUsize::new(0),
            log_limit: (memory / 8).max(MIN_LOG),
        }
    }

    /// With less memory, the largest allowed value would not fit in a shard.
    pub fn min_memory(nodes: usize) -> usize {
        let shard = memory_for(MAX_KEY + resp::MAX_BULK);
        if nodes == 1 {
            return usize::from(SHARDS) * shard;
        }
        (copies_per_node(nodes) * shard).div_ceil(7) * 8
    }

    /// Starts a batch of commands.
    ///
    /// The lease is read once. A process that is suspended after this may run the batch when the
    /// lease is over, so the caller must drop the replies unless `still_valid` agrees at the end.
    pub fn begin(&self, wall: u64, mono: u64) -> Moment {
        let lease = self.lease.load(Ordering::Acquire);
        Moment { wall, mono, lease }
    }

    /// Whether replies from a batch that began at `began` may be sent now.
    pub fn still_valid(began: &Moment, mono: u64) -> bool {
        !began.leased() || mono < began.lease
    }

    pub fn map(&self) -> Arc<ShardMap> {
        Arc::clone(&self.map.read().expect(POISONED))
    }

    /// Takes over a newer map from the control group.
    pub fn apply(&self, map: &ShardMap) {
        let mut current = self.map.write().expect(POISONED);
        if map.version <= current.version || map.runs.len() != self.nodes.count() {
            return;
        }
        let mine = map.runs[self.me] == self.run;
        for (copy, assignment) in self.copies.iter().zip(&map.shards) {
            self.adopt(&mut lock(copy), assignment, mine);
        }
        *current = Arc::new(map.clone());
    }

    /// Changes the role of one copy, and keeps its data only if it is the right data.
    fn adopt(&self, copy: &mut Copy, new: &Assignment, mine: bool) {
        let replica = new.replica.filter(|r| mine && r.node == self.me);
        let (role, since, keep) = if mine && new.primary == Some(self.me) {
            let keep = match copy.role {
                Role::Primary => copy.epoch == new.epoch,
                Role::Replica => copy.epoch + 1 == new.epoch && new.born != new.epoch,
                Role::None => false,
            };
            (Role::Primary, new.replica.map_or(0, |r| r.since), keep)
        } else if let Some(replica) = replica {
            let same = (copy.epoch, copy.since) == (new.epoch, replica.since);
            (
                Role::Replica,
                replica.since,
                copy.role == Role::Replica && same,
            )
        } else {
            (Role::None, 0, false)
        };
        if !keep {
            // The old data goes first, so that both never exist at once.
            copy.data = None;
            copy.offset = 0;
            copy.data = (role != Role::None).then(|| Shard::new(self.shard_memory, self.seed));
        }
        if (copy.role, copy.epoch, copy.since) != (role, new.epoch, since) || !keep {
            self.cut_log(copy, Link::Lost);
            let data = copy
                .data
                .as_mut()
                .filter(|_| role == Role::Primary && since != 0);
            if let Some(data) = data {
                copy.offset = copy.offset.max(u64::from(!data.is_empty()));
                data.journal = Some(Vec::new());
                copy.link = Link::Unknown;
            }
        }
        (copy.role, copy.epoch, copy.since) = (role, new.epoch, since);
    }

    fn cut_log(&self, copy: &mut Copy, link: Link) {
        let bytes = copy.log.drain(..).map(|(_, change)| change.len()).sum();
        self.log_bytes.fetch_sub(bytes, Ordering::Relaxed);
        copy.link = link;
        if let Some(data) = &mut copy.data {
            data.journal = None;
        }
    }

    /// Prepares a lease request.
    pub fn renewal(&self, mono: u64, failed: Vec<usize>) -> Renew {
        let version = self.map().version;
        let report = |(shard, copy): (usize, &Mutex<Copy>)| {
            let copy = lock(copy);
            let oldest = copy.log.front().map_or(mono, |(made, _)| *made);
            (copy.role == Role::Primary && copy.since != 0).then(|| ReplicaReport {
                shard,
                epoch: copy.epoch,
                since: copy.since,
                ready: copy.link == Link::Synced && mono.saturating_sub(oldest) <= LAG_MS,
            })
        };
        Renew {
            node: self.me,
            run: self.run,
            sent: mono,
            version,
            replicas: self.copies.iter().enumerate().filter_map(report).collect(),
            failed,
        }
    }

    /// Takes a lease. The map goes first: a shard that moved away must stop before the lease grows.
    pub fn grant(&self, grant: &Grant) {
        self.apply(&grant.map);
        if grant.map.runs.get(self.me) == Some(&self.run) {
            self.lease
                .fetch_max(grant.sent + LEASE_MS, Ordering::AcqRel);
        }
    }

    /// Collects changes for a replica node. `cursor` is where to start, so that one busy shard does
    /// not hold up the others; the caller keeps it between calls.
    pub fn changes_for(&self, node: usize, cursor: &mut usize) -> Vec<Append> {
        let (mut batch, mut bytes) = (Vec::new(), 0);
        let map = self.map();
        let start = *cursor;
        for shard in (0..self.copies.len()).map(|i| (start + i) % self.copies.len()) {
            if map.shards[shard].replica.is_none_or(|r| r.node != node) {
                continue;
            }
            let copy = lock(&self.copies[shard]);
            let nothing_new = copy.link == Link::Synced && copy.log.is_empty();
            if copy.role != Role::Primary || copy.link == Link::Lost || nothing_new {
                continue;
            }
            let mut changes = Vec::new();
            // Until the replica has said what it has, only ask.
            if copy.link == Link::Synced {
                for (_, change) in &copy.log {
                    if bytes > 0 && bytes + change.len() > BATCH {
                        break;
                    }
                    bytes += change.len();
                    changes.extend_from_slice(change);
                }
            }
            batch.push(Append {
                shard,
                epoch: copy.epoch,
                since: copy.since,
                first: copy.offset + 1 - copy.log.len() as u64,
                changes,
            });
            *cursor = shard + 1;
            if bytes >= BATCH {
                break;
            }
        }
        batch
    }

    /// Whether changes wait for a replica.
    pub fn has_changes(&self) -> bool {
        self.log_bytes.load(Ordering::Relaxed) > 0
    }

    /// Applies changes from a primary.
    pub fn replicate(&self, append: &Append) -> Option<Have> {
        let mut copy = lock(self.copies.get(append.shard)?);
        let copy = &mut *copy;
        let known = (copy.epoch, copy.since) == (append.epoch, append.since);
        if copy.role == Role::Replica && known && append.first <= copy.offset + 1 {
            let data = copy.data.as_mut()?;
            let (mut at, mut offset) = (0, append.first);
            while let Ok(Some(change)) = resp::parse(&append.changes[at..]) {
                if offset > copy.offset {
                    data.replay(&change.args);
                    copy.offset = offset;
                }
                at += change.used;
                offset += 1;
            }
        }
        // Without the same map, the numbers mean nothing to the primary, unless it is outdated.
        (copy.role == Role::Replica && known || copy.epoch > append.epoch).then_some(Have {
            shard: append.shard,
            epoch: copy.epoch,
            since: copy.since,
            offset: copy.offset,
        })
    }

    /// Takes a replica's answer.
    pub fn confirmed(&self, have: &Have) {
        let Some(copy) = self.copies.get(have.shard) else {
            return;
        };
        let copy = &mut *lock(copy);
        if copy.role != Role::Primary {
            return;
        }
        if have.epoch > copy.epoch {
            self.cut_log(copy, Link::Lost);
            (copy.role, copy.data) = (Role::None, None);
            return;
        }
        if (have.epoch, have.since) != (copy.epoch, copy.since) || copy.link == Link::Lost {
            return;
        }
        let missing = copy.offset.saturating_sub(have.offset);
        if have.offset > copy.offset || missing > copy.log.len() as u64 {
            // An old answer can arrive late. It says less than what is already confirmed.
            if copy.link == Link::Unknown {
                self.cut_log(copy, Link::Lost);
            }
            return;
        }
        let confirmed = copy.log.len() - missing as usize;
        let bytes = copy.log.drain(..confirmed).map(|(_, c)| c.len()).sum();
        self.log_bytes.fetch_sub(bytes, Ordering::Relaxed);
        copy.link = Link::Synced;
    }

    /// The shards this node would serve at this time, one bit each.
    pub fn serving(&self, mono: u64) -> u64 {
        if !self.begin(0, mono).leased() {
            return 0;
        }
        let bit =
            |(i, copy): (usize, &Mutex<Copy>)| u64::from(lock(copy).role == Role::Primary) << i;
        self.copies.iter().enumerate().map(bit).sum()
    }

    /// Runs one command and appends exactly one reply to `out`. An empty command gets no reply.
    pub fn execute(&self, args: &[&[u8]], now: &Moment, out: &mut Vec<u8>) {
        let Some((name, args)) = args.split_first() else {
            return;
        };
        match self.run(name, args, now, out) {
            Ok(()) => {}
            Err(Failure::Message(message)) => resp::error(out, message),
            Err(Failure::Moved { slot, owner }) => self.nodes.write_moved(slot, owner, out),
        }
    }

    /// Must not write to `out` before returning an error.
    fn run(
        &self,
        name: &[u8],
        args: &[&[u8]],
        now: &Moment,
        out: &mut Vec<u8>,
    ) -> Result<(), Failure> {
        let time = now.wall;
        let mut upper = [0; 8];
        let Some(upper) = upper.get_mut(..name.len()) else {
            return Err("ERR unknown command".into());
        };
        upper.copy_from_slice(name);
        upper.make_ascii_uppercase();

        match (&*upper, args) {
            (b"GET", [key]) => self.with(&[key], now, |shard| match shard.get(key, time) {
                Some(value) => resp::bulk_pieces(out, value.len(), value),
                None => resp::nil(out),
            })?,
            (b"SET", [key, value, options @ ..]) => {
                let expires_at = set_options(options, time)?;
                self.with(&[key], now, |shard| shard.set(key, value, expires_at, time))?
                    .map_err(|_| "OOM value does not fit in the shard memory")?;
                resp::simple(out, "OK");
            }
            (b"DEL", keys @ [_, ..]) => {
                let deleted = self.with(keys, now, |shard| {
                    keys.iter().filter(|key| shard.delete(key, time)).count()
                })?;
                resp::integer(out, deleted as i64);
            }
            (b"EXISTS", keys @ [_, ..]) => {
                let found = self.with(keys, now, |shard| {
                    let exists = |key: &&&[u8]| shard.expires_at(key, time).is_some();
                    keys.iter().filter(exists).count()
                })?;
                resp::integer(out, found as i64);
            }
            (b"TTL" | b"PTTL", [key]) => {
                let left = match self.with(&[key], now, |shard| shard.expires_at(key, time))? {
                    None => -2,
                    Some(NEVER) => -1,
                    Some(at) if &*upper == b"PTTL" => (at - time) as i64,
                    Some(at) => ((at - time + 500) / 1000) as i64,
                };
                resp::integer(out, left);
            }
            (b"EXPIRE" | b"PEXPIRE", [key, amount]) => {
                let unit = if &*upper == b"EXPIRE" { 1000 } else { 1 };
                let expires_at = deadline(number(amount)?, unit, time)?;
                let existed =
                    self.with(&[key], now, |shard| shard.set_expiry(key, expires_at, time))?;
                resp::integer(out, i64::from(existed));
            }
            (b"CLUSTER", [sub, key]) if sub.eq_ignore_ascii_case(b"KEYSLOT") => {
                resp::integer(out, i64::from(slot_of(key)));
            }
            (b"CLUSTER", [sub]) => match sub.to_ascii_uppercase().as_slice() {
                b"SLOTS" => self.nodes.write_slots(&self.map(), out),
                b"SHARDS" => self.nodes.write_shards(&self.map(), out),
                b"NODES" => {
                    resp::bulk(out, self.nodes.nodes_text(&self.map(), self.me).as_bytes());
                }
                b"INFO" => {
                    let text = self.nodes.info_text(&self.map(), now.leased());
                    resp::bulk(out, text.as_bytes());
                }
                b"MYID" => resp::bulk(out, map::id(self.me).as_bytes()),
                _ => return Err("ERR unknown subcommand".into()),
            },
            (b"PING", []) => resp::simple(out, "PONG"),
            (b"PING", [message]) => resp::bulk(out, message),
            (b"HELLO", []) => hello(out),
            (b"HELLO", [version]) if *version == b"2" => hello(out),
            (b"HELLO", [_]) => return Err("NOPROTO unsupported protocol version".into()),
            (b"HELLO", _) => return Err(SYNTAX.into()),
            (b"CLIENT", [sub, _, _]) if sub.eq_ignore_ascii_case(b"SETINFO") => {
                resp::simple(out, "OK");
            }
            (b"CLIENT" | b"CLUSTER", [_, ..]) => {
                return Err("ERR unknown subcommand or wrong number of arguments".into());
            }
            (b"COMMAND", []) => {
                resp::array(out, KEY_COMMANDS.len());
                for (name, arity, flag, last_key) in KEY_COMMANDS {
                    resp::array(out, 6);
                    resp::bulk(out, name.as_bytes());
                    resp::integer(out, arity);
                    resp::array(out, 1);
                    resp::simple(out, flag);
                    for position in [1, last_key, 1] {
                        resp::integer(out, position);
                    }
                }
            }
            // Help texts for redis-cli, which accepts an empty list.
            (b"COMMAND", _) => resp::array(out, 0),
            (b"INFO", _) => resp::bulk(out, self.info().as_bytes()),
            (
                b"GET" | b"SET" | b"DEL" | b"EXISTS" | b"TTL" | b"PTTL" | b"EXPIRE" | b"PEXPIRE"
                | b"PING" | b"CLIENT" | b"CLUSTER",
                _,
            ) => return Err(WRONG_ARGS.into()),
            _ => return Err("ERR unknown command".into()),
        }
        Ok(())
    }

    /// Runs `action` on the shard that holds all of `keys`, if this node may serve it.
    fn with<T>(
        &self,
        keys: &[&[u8]],
        now: &Moment,
        action: impl FnOnce(&mut Shard) -> T,
    ) -> Result<T, Failure> {
        if keys.iter().any(|key| key.len() > MAX_KEY) {
            return Err("ERR key is longer than 1024 bytes".into());
        }
        let slot = slot_of(keys[0]);
        if keys[1..].iter().any(|key| slot_of(key) != slot) {
            return Err("CROSSSLOT Keys in request don't hash to the same slot".into());
        }
        let shard = usize::from(shard_of(slot));
        let mut guard = lock(&self.copies[shard]);
        let copy = &mut *guard;
        let Some(data) = copy.data.as_mut().filter(|_| copy.role == Role::Primary) else {
            drop(guard);
            return Err(match self.map().shards[shard].primary {
                Some(owner) if owner != self.me => Failure::Moved { slot, owner },
                _ => DOWN.into(),
            });
        };
        if !now.leased() {
            return Err(DOWN.into());
        }
        let result = action(data);
        if data.journal.as_ref().is_some_and(|j| !j.is_empty()) {
            self.log_changes(copy, now.mono);
        }
        Ok(result)
    }

    /// Moves the journal to the log, from where it goes to the replica.
    fn log_changes(&self, copy: &mut Copy, mono: u64) {
        let journal = copy.data.as_mut().and_then(|data| data.journal.as_mut());
        let mut bytes = 0;
        for change in journal.into_iter().flat_map(|journal| journal.drain(..)) {
            bytes += change.len();
            copy.offset += 1;
            copy.log.push_back((mono, change));
        }
        let before = self.log_bytes.fetch_add(bytes, Ordering::Relaxed);
        if before + bytes > self.log_limit {
            self.cut_log(copy, Link::Lost);
        }
    }

    fn info(&self) -> String {
        let (mut keys, mut used, mut total) = (0, 0, Stats::default());
        let (mut primaries, mut replicas, mut unsafe_shards) = (0, 0, 0);
        let map = self.map();
        for (copy, assignment) in self.copies.iter().zip(&map.shards) {
            let copy = lock(copy);
            let Some(data) = &copy.data else { continue };
            used += data.used();
            if copy.role == Role::Replica {
                replicas += 1;
                continue;
            }
            primaries += 1;
            unsafe_shards += u32::from(assignment.replica.is_none_or(|r| !r.ready));
            let stats = data.stats();
            keys += data.len();
            total.hits += stats.hits;
            total.misses += stats.misses;
            total.evictions += stats.evictions;
        }
        format!(
            "# Memory\r\nused_memory:{used}\r\nmaxmemory:{}\r\n\
             # Stats\r\nkeyspace_hits:{}\r\nkeyspace_misses:{}\r\nevicted_keys:{}\r\n\
             # Keyspace\r\nkeys:{keys}\r\n\
             # Cluster\r\ncluster_enabled:1\r\nmap_version:{}\r\nprimary_shards:{primaries}\r\n\
             replica_shards:{replicas}\r\nshards_without_ready_replica:{unsafe_shards}\r\n\
             replication_log_bytes:{}\r\n",
            self.memory,
            total.hits,
            total.misses,
            total.evictions,
            map.version,
            self.log_bytes.load(Ordering::Relaxed)
        )
    }

    /// For tests and fuzzing.
    #[doc(hidden)]
    pub fn check(&self) {
        let mut bytes = 0;
        for copy in &self.copies {
            let copy = lock(copy);
            copy.data.iter().for_each(Shard::check);
            bytes += copy
                .log
                .iter()
                .map(|(_, change)| change.len())
                .sum::<usize>();
        }
        assert_eq!(bytes, self.log_bytes.load(Ordering::Relaxed));
    }

    /// For tests: reads a key whatever the role and the lease are.
    #[doc(hidden)]
    pub fn peek(&self, key: &[u8]) -> Option<Vec<u8>> {
        let copy = lock(&self.copies[usize::from(shard_of(slot_of(key)))]);
        copy.data.as_ref()?.peek(key)
    }
}

const POISONED: &str = "a panic while holding a lock stops the node";

fn lock(copy: &Mutex<Copy>) -> MutexGuard<'_, Copy> {
    copy.lock().expect(POISONED)
}

fn hello(out: &mut Vec<u8>) {
    resp::array(out, 8);
    for (name, value) in [
        ("server", "self-healing-cache"),
        ("version", env!("CARGO_PKG_VERSION")),
    ] {
        resp::bulk(out, name.as_bytes());
        resp::bulk(out, value.as_bytes());
    }
    resp::bulk(out, b"proto");
    resp::integer(out, 2);
    resp::bulk(out, b"mode");
    resp::bulk(out, b"cluster");
}

fn number(text: &[u8]) -> Result<i64, &'static str> {
    std::str::from_utf8(text)
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or(NOT_INTEGER)
}

/// Turns an amount of time from `start` into an absolute time. A time in the past becomes 0.
fn deadline(amount: i64, unit: i64, start: u64) -> Result<u64, &'static str> {
    let at = amount
        .checked_mul(unit)
        .and_then(|ms| ms.checked_add(i64::try_from(start).ok()?))
        .ok_or(BAD_EXPIRY)?;
    Ok(u64::try_from(at).unwrap_or(0))
}

fn set_options(options: &[&[u8]], now: u64) -> Result<u64, &'static str> {
    let [option, amount] = options else {
        return if options.is_empty() {
            Ok(NEVER)
        } else {
            Err(SYNTAX)
        };
    };
    let (unit, start) = match option.to_ascii_uppercase().as_slice() {
        b"EX" => (1000, now),
        b"PX" => (1, now),
        b"EXAT" => (1000, 0),
        b"PXAT" => (1, 0),
        _ => return Err(SYNTAX),
    };
    match number(amount)? {
        ..=0 => Err(BAD_EXPIRY),
        amount => deadline(amount, unit, start),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::map::Replica;

    fn standalone() -> Cache {
        let node = "10.0.0.1:7000".parse().unwrap();
        Cache::standalone(node, Cache::min_memory(1), 1)
    }

    /// Nodes that all have a lease until time 2000. Shard `s` has its primary on node `s % count`
    /// and its replica on the next node.
    fn cluster(count: usize) -> (Vec<Cache>, ShardMap) {
        let nodes = (0..count).map(|i| format!("10.0.0.1:{}", 7000 + i).parse().unwrap());
        let nodes = Nodes::new(nodes.collect()).unwrap();
        let mut map = ShardMap::empty(count);
        map.version = 1;
        map.runs = (1..=count as u64).collect();
        for (i, shard) in map.shards.iter_mut().enumerate() {
            (shard.primary, shard.epoch, shard.born) = (Some(i % count), 1, 1);
            shard.replica = Some(Replica {
                node: (i + 1) % count,
                since: 1,
                ready: false,
            });
        }
        let cache = |me| Cache::clustered(nodes.clone(), me, me as u64 + 1, 1 << 20, 1);
        let caches: Vec<Cache> = (0..count).map(cache).collect();
        for cache in &caches {
            cache.grant(&Grant {
                sent: 0,
                map: map.clone(),
            });
        }
        (caches, map)
    }

    /// Sends everything that waits for replicas.
    fn sync(caches: &[Cache]) {
        for (from, to) in (0..caches.len()).flat_map(|i| (0..caches.len()).map(move |j| (i, j))) {
            let mut cursor = 0;
            loop {
                let batch = caches[from].changes_for(to, &mut cursor);
                if batch.is_empty() {
                    break;
                }
                for append in &batch {
                    caches[from].confirmed(&caches[to].replicate(append).unwrap());
                }
            }
        }
    }

    /// Runs a space-separated command at time `now` and returns the raw reply.
    fn run(cache: &Cache, now: u64, command: &str) -> String {
        let args: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
        let mut out = Vec::new();
        cache.execute(&args, &cache.begin(now, now), &mut out);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn commands_reply_like_redis() {
        let cache = &standalone();
        for (now, command, reply) in [
            (0, "PING", "+PONG\r\n"),
            (0, "ping hi", "$2\r\nhi\r\n"),
            (0, "GET a", "$-1\r\n"),
            (0, "SET a 1", "+OK\r\n"),
            (0, "get a", "$1\r\n1\r\n"),
            (0, "TTL a", ":-1\r\n"),
            (0, "TTL none", ":-2\r\n"),
            (0, "EXPIRE a 10", ":1\r\n"),
            (0, "EXPIRE none 10", ":0\r\n"),
            (4_000, "TTL a", ":6\r\n"),
            (4_000, "PTTL a", ":6000\r\n"),
            (9_999, "EXISTS a a", ":2\r\n"),
            (10_000, "EXISTS a", ":0\r\n"),
            (0, "SET b 1 PX 5", "+OK\r\n"),
            (4, "GET b", "$1\r\n1\r\n"),
            (5, "GET b", "$-1\r\n"),
            (5, "SET c 1 exat 1", "+OK\r\n"),
            (999, "PTTL c", ":1\r\n"),
            (2_000, "SET d 1", "+OK\r\n"),
            (2_000, "SET d 2 PXAT 1000", "+OK\r\n"),
            (2_000, "EXISTS d", ":0\r\n"),
            (0, "SET e 1 EX 10", "+OK\r\n"),
            (0, "SET e 2", "+OK\r\n"),
            (0, "TTL e", ":-1\r\n"),
            (0, "PEXPIRE e -1", ":1\r\n"),
            (0, "EXISTS e", ":0\r\n"),
            (0, "SET {t}1 x", "+OK\r\n"),
            (0, "SET {t}2 x", "+OK\r\n"),
            (0, "DEL {t}1 {t}2 {t}3", ":2\r\n"),
            (0, "CLUSTER KEYSLOT somekey", ":11058\r\n"),
            (0, "CLIENT SETINFO LIB-NAME x", "+OK\r\n"),
            (0, "COMMAND DOCS", "*0\r\n"),
            (
                0,
                "CLUSTER MYID",
                "$40\r\n0000000000000000000000000000000000000001\r\n",
            ),
        ] {
            assert_eq!(run(cache, now, command), reply, "{command} at {now}");
        }
        cache.check();
    }

    #[test]
    fn bad_commands_get_one_error() {
        let cache = &standalone();
        let long_key = format!("GET {}", "k".repeat(MAX_KEY + 1));
        for (command, start) in [
            ("GET", "-ERR wrong number"),
            ("GET a b", "-ERR wrong number"),
            ("NOPE", "-ERR unknown command"),
            ("AVERYLONGCOMMAND", "-ERR unknown command"),
            ("SET a 1 EX", "-ERR syntax"),
            ("SET a 1 NX 5", "-ERR syntax"),
            ("SET a 1 EX 0", "-ERR invalid expire"),
            ("SET a 1 EX x", "-ERR value is not an integer"),
            ("SET a 1 EX 9223372036854775807", "-ERR invalid expire"),
            ("EXPIRE a 9223372036854775807", "-ERR invalid expire"),
            ("DEL a b", "-CROSSSLOT"),
            ("HELLO 3", "-NOPROTO"),
            ("CLUSTER RESET", "-ERR unknown subcommand"),
            (&long_key, "-ERR key is longer"),
        ] {
            let reply = run(cache, 0, command);
            assert!(reply.starts_with(start), "{command}: {reply}");
            assert_eq!(reply.matches("\r\n").count(), 1, "{command}: {reply}");
        }
    }

    #[test]
    fn exactly_one_node_serves_a_key_and_the_others_point_to_it() {
        let (nodes, _) = cluster(3);
        let mut served = [0; 3];
        for n in 0..300 {
            let replies: Vec<_> = nodes
                .iter()
                .map(|node| run(node, 0, &format!("SET key:{n} x")))
                .collect();
            let owner = replies.iter().position(|reply| reply == "+OK\r\n").unwrap();
            let slot = slot_of(format!("key:{n}").as_bytes());
            let moved = format!("-MOVED {slot} 10.0.0.1:{}\r\n", 7000 + owner);
            for (node, reply) in replies.iter().enumerate() {
                assert!(node == owner || *reply == moved, "{reply}");
            }
            served[owner] += 1;
        }
        assert!(served.iter().all(|&count| count > 70), "{served:?}");
    }

    #[test]
    fn cluster_replies_match_the_redis_format() {
        let (nodes, mut map) = cluster(2);
        for (i, shard) in map.shards.iter_mut().enumerate() {
            shard.primary = Some(usize::from(i >= 32));
            shard.replica = None;
        }
        map.version = 2;
        nodes[1].apply(&map);
        let (a, b) = (map::id(0), map::id(1));
        assert_eq!(
            run(&nodes[1], 0, "CLUSTER SLOTS"),
            format!(
                "*2\r\n*3\r\n:0\r\n:8191\r\n*4\r\n$8\r\n10.0.0.1\r\n:7000\r\n$40\r\n{a}\r\n*0\r\n\
                 *3\r\n:8192\r\n:16383\r\n*4\r\n$8\r\n10.0.0.1\r\n:7001\r\n$40\r\n{b}\r\n*0\r\n"
            )
        );
        (map.version, map.runs[0]) = (3, 0);
        assert_eq!(
            nodes[1].nodes.nodes_text(&map, 1),
            format!(
                "{a} 10.0.0.1:7000@17000 master,fail - 0 0 3 disconnected 0-8191\n\
                 {b} 10.0.0.1:7001@17001 myself,master - 0 0 3 connected 8192-16383\n"
            )
        );
    }

    /// Shard 0 of `cluster(3)`: primary on node 0, replica on node 1.
    const KEY: &str = "{a52}k";

    #[test]
    fn a_node_serves_only_while_its_lease_is_valid() {
        let (nodes, map) = cluster(3);
        assert_eq!(shard_of(slot_of(KEY.as_bytes())), 0);
        let get = format!("GET {KEY}");
        assert_eq!(run(&nodes[0], LEASE_MS - 1, &get), "$-1\r\n");
        assert!(run(&nodes[0], LEASE_MS, &get).starts_with("-CLUSTERDOWN"));
        let began = nodes[0].begin(0, LEASE_MS - 1);
        nodes[0].grant(&Grant { sent: 1_000, map });
        assert_eq!(run(&nodes[0], LEASE_MS, &get), "$-1\r\n");
        assert!(
            !Cache::still_valid(&began, LEASE_MS),
            "began with the old lease"
        );
    }

    #[test]
    fn a_promoted_replica_has_the_data_and_the_old_primary_drops_it() {
        let (nodes, mut map) = cluster(3);
        for command in [
            format!("SET {KEY} old"),
            format!("SET {KEY} new"),
            format!("SET {KEY}2 x"),
            format!("DEL {KEY}2"),
        ] {
            run(&nodes[0], 0, &command);
        }
        assert!(!nodes[0].renewal(0, vec![]).replicas[0].ready, "not synced");
        sync(&nodes);
        assert!(nodes[0].renewal(0, vec![]).replicas[0].ready);
        nodes.iter().for_each(Cache::check);

        run(&nodes[0], 0, &format!("SET {KEY} unsent"));
        assert!(nodes[0].renewal(LAG_MS, vec![]).replicas[0].ready);
        assert!(!nodes[0].renewal(LAG_MS + 1, vec![]).replicas[0].ready);
        let late = nodes[0].changes_for(1, &mut 0);

        map.version = 2;
        (map.shards[0].primary, map.shards[0].epoch) = (Some(1), 2);
        map.shards[0].replica = None;
        nodes[1].apply(&map);
        let get = format!("GET {KEY}");
        assert_eq!(run(&nodes[1], 0, &get), "$3\r\nnew\r\n");
        // The old primary has not seen the new map. Its replica's answer stops it.
        let answer = nodes[1].replicate(&late[0]).unwrap();
        assert_eq!(nodes[1].peek(KEY.as_bytes()), Some(b"new".to_vec()));
        nodes[0].confirmed(&answer);
        assert!(run(&nodes[0], 0, &get).starts_with("-CLUSTERDOWN"));
        nodes[0].apply(&map);
        assert!(run(&nodes[0], 0, &get).starts_with("-MOVED"));
        assert_eq!(nodes[0].peek(KEY.as_bytes()), None);
    }

    #[test]
    fn a_shard_that_was_reborn_starts_empty_even_on_its_old_replica() {
        let (nodes, mut map) = cluster(3);
        run(&nodes[0], 0, &format!("SET {KEY} x"));
        sync(&nodes);
        map.version = 2;
        let shard = &mut map.shards[0];
        (shard.primary, shard.replica) = (Some(1), None);
        (shard.epoch, shard.born) = (2, 2);
        nodes[1].apply(&map);
        assert_eq!(run(&nodes[1], 0, &format!("GET {KEY}")), "$-1\r\n");
    }

    #[test]
    fn a_replica_without_the_start_of_the_log_is_never_ready() {
        let (nodes, mut map) = cluster(3);
        run(&nodes[0], 0, &format!("SET {KEY} x"));
        sync(&nodes);
        // The same node is chosen again, but it has dropped its copy in between.
        for (version, replica) in [
            (2, None),
            (
                3,
                Some(Replica {
                    node: 1,
                    since: 3,
                    ready: false,
                }),
            ),
        ] {
            (map.version, map.shards[0].replica) = (version, replica);
            nodes.iter().for_each(|node| node.apply(&map));
        }
        sync(&nodes);
        assert!(!nodes[0].renewal(0, vec![]).replicas[0].ready);
        assert_eq!(nodes[1].peek(KEY.as_bytes()), None);
    }

    #[test]
    fn a_replica_that_does_not_answer_cannot_fill_the_memory() {
        let (nodes, _) = cluster(3);
        sync(&nodes);
        let command = format!("SET {KEY} {}", "v".repeat(5_000));
        for _ in 0..2 * MIN_LOG / 5_000 {
            assert_eq!(run(&nodes[0], 0, &command), "+OK\r\n");
        }
        assert!(nodes[0].log_bytes.load(Ordering::Relaxed) <= MIN_LOG);
        assert!(!nodes[0].renewal(0, vec![]).replicas[0].ready);
        nodes[0].check();
    }

    #[test]
    fn repeated_and_reordered_messages_change_nothing() {
        let (nodes, _) = cluster(3);
        sync(&nodes);
        run(&nodes[0], 0, &format!("SET {KEY} 1"));
        let first = nodes[0].changes_for(1, &mut 0).remove(0);
        let early = nodes[1].replicate(&first).unwrap();
        run(&nodes[0], 0, &format!("SET {KEY} 2"));
        let both = nodes[0].changes_for(1, &mut 0).remove(0);
        let last = nodes[1].replicate(&both).unwrap();
        assert_eq!(nodes[1].replicate(&first).unwrap(), last);
        assert_eq!(nodes[1].peek(KEY.as_bytes()), Some(b"2".to_vec()));
        nodes[0].confirmed(&last);
        nodes[0].confirmed(&early);
        assert!(nodes[0].renewal(9_999, vec![]).replicas[0].ready);
        nodes[0].check();
    }

    #[test]
    fn the_largest_value_fits_at_the_minimum_memory() {
        let cache = &standalone();
        let (key, value) = (vec![b'k'; MAX_KEY], vec![b'v'; resp::MAX_BULK]);
        let mut out = Vec::new();
        cache.execute(&[b"SET", &key, &value], &cache.begin(0, 0), &mut out);
        assert_eq!(out, b"+OK\r\n");
    }
}
