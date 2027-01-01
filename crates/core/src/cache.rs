//! One node's data: runs client commands on the shards it serves, and keeps replicas up to date.
//!
//! Each shard is locked by itself. Its role changes under the same lock that commands take, so a
//! command never runs on a shard that has moved away.

use crate::control::{
    Grant, HURRY_MS, LAG_MS, LEASE_MS, RENEW_MS, Renew, ReplicaReport, ReplicaState,
    copies_per_node,
};
use crate::map::{self, Assignment, Node, Nodes, ShardMap};
use crate::resp;
use crate::slot::{SHARDS, shard_of, slot_of};
use crate::store::{Change, NEVER, Shard, Stats, memory_for};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

pub const MAX_KEY: usize = 1024;

/// Commands that name keys: name, number of arguments as Redis counts them, flag, position of the
/// last key. Cluster clients read this to learn which node to ask.
const KEY_COMMANDS: [(&str, i64, &str, i64); 10] = [
    ("get", 2, "readonly", 1),
    ("set", -3, "write", 1),
    ("del", -2, "write", -1),
    ("exists", -2, "readonly", -1),
    ("ttl", 2, "readonly", 1),
    ("pttl", 2, "readonly", 1),
    ("expire", 3, "write", 1),
    ("pexpire", 3, "write", 1),
    ("fill.get", 2, "write", 1),
    ("fill.set", -4, "write", 1),
];

const WRONG_ARGS: &str = "ERR wrong number of arguments";
const SYNTAX: &str = "ERR syntax error";
const NOT_INTEGER: &str = "ERR value is not an integer or out of range";
const TOO_LARGE: &str = "OOM value does not fit in the shard memory";
const BAD_EXPIRY: &str = "ERR invalid expire time";

/// Data that waits for a replica may use this much memory, or an eighth of the node's memory if
/// that is more.
const MIN_LOG: usize = 4 << 20;
/// A replication message ends after this many bytes, or after one longer change.
const BATCH: usize = 1 << 20;
/// A copy reads this many bytes at a time, while commands for the shard wait.
const COPY_BATCH: usize = 256 << 10;

/// How long a client may take to load a value from the database.
const FILL_MS: u64 = 10_000;
/// When to ask again while another client loads the value.
const WAIT_LOAD_MS: i64 = 20;
/// When to ask again if the node may not start more loads now.
const WAIT_LIMIT_MS: i64 = 250;
/// The most loads that each node starts in any second, unless it is told otherwise.
pub const FILL_LIMIT: u32 = 1_000;
/// Loads may bunch up as much as if they had been saved for this long.
const FILL_BURST_NS: u64 = 100_000_000;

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
    /// Fill tokens are numbers from here on.
    first_token: u64,
    loads: AtomicU64,
    /// The time between two loads if they come evenly.
    load_ns: u64,
    /// When the next load would be due if they came evenly.
    next_load: AtomicU64,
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
    /// Primary only: the shard is moving to its replica, so it takes no commands.
    stopped: bool,
    /// The map version in which this primary last called its replica ready.
    claimed: u64,
}

/// What a primary knows about its replica.
#[derive(Debug, Clone, core::marker::Copy, PartialEq, Eq)]
enum Link {
    /// The replica has not answered yet.
    Unknown,
    /// The replica started empty and gets every entry through the log, between the new changes.
    Copying {
        /// The offset at which the copy began.
        start: u64,
        /// The next bucket to copy, or `None` if all are in the log.
        bucket: Option<usize>,
        /// The offset of the last copied entry.
        until: u64,
    },
    /// The replica has everything except what is in the log.
    Synced,
    /// The log no longer reaches back to what the replica has, or there is no replica. The control
    /// group must assign one again.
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
    /// If this equals `first`, an empty replica may start here. Otherwise it needs offset 1.
    pub start: u64,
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

/// What one connection has written, and the `WAIT` it may be in.
#[derive(Clone)]
pub struct Session {
    /// For each shard, the epoch and the offset after the last write. Epoch 0 means no write.
    writes: [(u32, u64); SHARDS as usize],
    /// Set by a `WAIT`, which gets its reply from `answer_wait`.
    pub wait: Option<Wait>,
}

impl Default for Session {
    fn default() -> Self {
        Self {
            writes: [(0, 0); SHARDS as usize],
            wait: None,
        }
    }
}

#[derive(Debug, Clone, core::marker::Copy, PartialEq, Eq)]
pub struct Wait {
    replicas: i64,
    /// How long the client wants to wait. 0 means without a limit.
    pub ms: u64,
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

const MOVING: &str = "TRYAGAIN The slot is moving to another node";
const UNCERTAIN: &str =
    "ERR a shard moved after the write, so nobody knows if its copy had it. Write again";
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
                stopped: false,
                claimed: 0,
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
            // Tokens of the process that ran here before must not match. Clients see them, so they
            // must not reveal the seed.
            first_token: {
                let mut hasher = DefaultHasher::new();
                (seed, run, "tokens").hash(&mut hasher);
                hasher.finish() >> 1
            },
            loads: AtomicU64::new(0),
            load_ns: 0,
            next_load: AtomicU64::new(0),
        }
        .with_fill_limit(FILL_LIMIT)
    }

    /// Sets how many database loads this node may start in any second, at least 1.
    pub fn with_fill_limit(mut self, per_second: u32) -> Self {
        // A second holds a second's worth of loads and the burst, so the sum must be the limit.
        self.load_ns = (1_000_000_000 + FILL_BURST_NS).div_ceil(u64::from(per_second));
        self
    }

    /// Takes one load from this node's share, if there is one.
    fn may_load(&self, mono: u64) -> bool {
        let now = mono * 1_000_000;
        let burst = FILL_BURST_NS.saturating_sub(self.load_ns);
        let take = |next: u64| (next <= now + burst).then(|| next.max(now) + self.load_ns);
        let order = Ordering::Relaxed;
        self.next_load.try_update(order, order, take).is_ok()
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
        let was_primary = copy.role == Role::Primary;
        let (role, since, keep) = if mine && new.primary == Some(self.me) {
            let keep = match copy.role {
                Role::Primary => copy.epoch == new.epoch,
                Role::Replica => copy.epoch + 1 == new.epoch && new.born != new.epoch,
                Role::None => false,
            };
            (Role::Primary, new.replica.map_or(0, |r| r.since), keep)
        } else if let Some(replica) = replica {
            let keep = match copy.role {
                Role::Replica => (copy.epoch, copy.since) == (new.epoch, replica.since),
                // After a move, the old primary has the same data as the new one had at the start.
                Role::Primary => {
                    copy.stopped
                        && copy.link == Link::Synced
                        && copy.log.is_empty()
                        && copy.epoch + 1 == new.epoch
                        && new.born != new.epoch
                }
                Role::None => false,
            };
            (Role::Replica, replica.since, keep)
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
            if copy.epoch != new.epoch
                && let Some(data) = &mut copy.data
            {
                data.cancel_fills();
            }
            let data = copy
                .data
                .as_mut()
                .filter(|_| role == Role::Primary && since != 0);
            if let Some(data) = data {
                copy.offset = copy.offset.max(u64::from(!data.is_empty()));
                // It may have changed without counting. No replica may then seem up to date.
                copy.offset += u64::from(keep && was_primary);
                data.journal = Some(Vec::new());
                copy.link = Link::Unknown;
            }
        }
        (copy.role, copy.epoch, copy.since) = (role, new.epoch, since);
        copy.stopped = role == Role::Primary && new.moving;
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
    pub fn renewal(&self, mono: u64, failed: Vec<usize>, slow: Vec<usize>) -> Renew {
        let map = self.map();
        let version = map.version;
        let report = |(shard, copy): (usize, &Mutex<Copy>)| {
            let copy = &mut *lock(copy);
            if copy.role != Role::Primary || copy.since == 0 {
                return None;
            }
            let oldest = copy.log.front().map_or(mono, |(made, _)| *made);
            let in_time = mono.saturating_sub(oldest) <= LAG_MS;
            let known_ready = map.shards[shard].replica.is_some_and(|r| r.ready);
            if copy.link == Link::Synced && !in_time && !known_ready && copy.claimed == version {
                // A request that calls this replica ready may still be on its way, and nothing
                // would show that it is outdated. A new assignment does.
                self.cut_log(copy, Link::Lost);
            }
            let state = match copy.link {
                Link::Lost => ReplicaState::Lost,
                Link::Synced if copy.stopped && copy.log.is_empty() => ReplicaState::Drained,
                Link::Synced if in_time => ReplicaState::Ready,
                _ => ReplicaState::Behind,
            };
            if matches!(state, ReplicaState::Ready | ReplicaState::Drained) {
                copy.claimed = version;
            }
            Some(ReplicaReport {
                shard,
                epoch: copy.epoch,
                since: copy.since,
                state,
            })
        };
        Renew {
            node: self.me,
            run: self.run,
            sent: mono,
            version,
            replicas: self.copies.iter().enumerate().filter_map(report).collect(),
            failed,
            slow,
        }
    }

    /// How long to wait before the next lease request. A moving shard serves nobody, so its nodes
    /// ask more often.
    pub fn renew_delay(&self) -> u64 {
        let moving = self.map().shards.iter().any(|shard| shard.moving);
        if moving { HURRY_MS } else { RENEW_MS }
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
            let copy = &mut *lock(&self.copies[shard]);
            self.copy_more(copy);
            let nothing_new = copy.link != Link::Unknown && copy.log.is_empty();
            if copy.role != Role::Primary || copy.link == Link::Lost || nothing_new {
                continue;
            }
            let mut changes = Vec::new();
            // Until the replica has said what it has, only ask.
            if copy.link != Link::Unknown {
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
                start: match copy.link {
                    Link::Copying { start, .. } => start,
                    _ => 1,
                },
                changes,
            });
            *cursor = shard + 1;
            if bytes >= BATCH {
                break;
            }
        }
        batch
    }

    /// Puts the next entries of a copy in the log when the replica has the last ones.
    ///
    /// They go through the same log as new changes. So the replica always holds a part of what the
    /// primary held at that offset: a copied entry cannot replace a newer value or bring back a
    /// deleted key, and the replica never needs more memory than the primary.
    fn copy_more(&self, copy: &mut Copy) {
        let Link::Copying {
            start,
            mut bucket,
            until,
        } = copy.link
        else {
            return;
        };
        let confirmed = copy.offset - copy.log.len() as u64;
        // The other half of the log's memory stays free for new changes.
        let full = self.log_bytes.load(Ordering::Relaxed) > self.log_limit / 2;
        let Some(data) = copy.data.as_ref() else {
            return;
        };
        if bucket.is_none() || confirmed < until || full {
            return;
        }
        for change in data.export(&mut bucket, COPY_BATCH) {
            self.log_bytes.fetch_add(change.len(), Ordering::Relaxed);
            copy.offset += 1;
            // The time does not matter: all of these are confirmed before the replica is ready.
            copy.log.push_back((0, change));
        }
        copy.link = if bucket.is_none() && confirmed == copy.offset {
            // The last buckets were empty, so there is no answer to wait for.
            Link::Synced
        } else {
            Link::Copying {
                start,
                bucket,
                until: copy.offset,
            }
        };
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
        let may_start = copy.offset == 0 && append.first == append.start;
        if copy.role == Role::Replica && known && (may_start || append.first <= copy.offset + 1) {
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
                if have.offset == 0 {
                    self.start_copy(copy);
                }
            }
            return;
        }
        let confirmed = copy.log.len() - missing as usize;
        let bytes = copy.log.drain(..confirmed).map(|(_, c)| c.len()).sum();
        self.log_bytes.fetch_sub(bytes, Ordering::Relaxed);
        match copy.link {
            Link::Copying { bucket, until, .. } if bucket.is_some() || have.offset < until => {}
            _ => copy.link = Link::Synced,
        }
    }

    fn start_copy(&self, copy: &mut Copy) {
        if let Some(data) = &mut copy.data {
            data.journal = Some(Vec::new());
            // Something to confirm, even if the shard is empty. `replay` ignores it.
            copy.offset += 1;
            let marker: Change = (*b"*1\r\n$1\r\nN\r\n").into();
            self.log_bytes.fetch_add(marker.len(), Ordering::Relaxed);
            copy.log.push_back((0, marker));
            copy.link = Link::Copying {
                start: copy.offset,
                bucket: Some(0),
                until: copy.offset,
            };
        }
    }

    /// The shards this node would serve at this time, one bit each.
    pub fn serving(&self, mono: u64) -> u64 {
        if !self.begin(0, mono).leased() {
            return 0;
        }
        let bit = |(i, copy): (usize, &Mutex<Copy>)| {
            let copy = lock(copy);
            u64::from(copy.role == Role::Primary && !copy.stopped) << i
        };
        self.copies.iter().enumerate().map(bit).sum()
    }

    /// Runs one command and appends exactly one reply to `out`. An empty command gets no reply, and
    /// a `WAIT` does not wait.
    pub fn execute(&self, args: &[&[u8]], now: &Moment, out: &mut Vec<u8>) {
        let mut session = Session::default();
        self.execute_in(&mut session, args, now, out);
        self.answer_wait(&mut session, now, true, out);
    }

    /// Like `execute`, for a connection that may send `WAIT`. That command gets no reply here but
    /// sets `session.wait`. No other command may run until `answer_wait` has replied.
    pub fn execute_in(
        &self,
        session: &mut Session,
        args: &[&[u8]],
        now: &Moment,
        out: &mut Vec<u8>,
    ) {
        let Some((name, args)) = args.split_first() else {
            return;
        };
        match self.run(session, name, args, now, out) {
            Ok(()) => {}
            Err(Failure::Message(message)) => resp::error(out, message),
            Err(Failure::Moved { slot, owner }) => self.nodes.write_moved(slot, owner, out),
        }
    }

    /// Replies to the session's `WAIT` if enough copies have its writes, or if this is the last
    /// chance. Returns whether the `WAIT` is over.
    pub fn answer_wait(
        &self,
        session: &mut Session,
        now: &Moment,
        last: bool,
        out: &mut Vec<u8>,
    ) -> bool {
        let Some(wait) = session.wait else {
            return true;
        };
        match self.copied(session, now) {
            Some(copied) if !last && i64::from(copied) < wait.replicas => return false,
            Some(copied) => resp::integer(out, i64::from(copied)),
            None => {
                // Otherwise every later `WAIT` of this connection would fail too.
                *session = Session::default();
                resp::error(out, UNCERTAIN);
            }
        }
        session.wait = None;
        true
    }

    /// Whether a copy that may be promoted has everything this session wrote. `None` if one of the
    /// shards has changed hands since, because its new primary may lack the write.
    fn copied(&self, session: &Session, now: &Moment) -> Option<bool> {
        let map = self.map();
        let mut all = self.nodes.count() > 1 && now.leased();
        for (shard, &(epoch, offset)) in session.writes.iter().enumerate() {
            if epoch == 0 {
                continue;
            }
            let copy = lock(&self.copies[shard]);
            if copy.role != Role::Primary || copy.epoch != epoch {
                return None;
            }
            let replica = map.shards[shard].replica;
            all &= replica.is_some_and(|r| r.ready && r.since == copy.since)
                && copy.link == Link::Synced
                && copy.offset - copy.log.len() as u64 >= offset;
        }
        Some(all)
    }

    /// Must not write to `out` before returning an error.
    fn run(
        &self,
        session: &mut Session,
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
            (b"GET", [key]) => {
                self.with(&[key], now, None, |shard| match shard.get(key, time) {
                    Some(value) => resp::bulk_pieces(out, value.len(), value),
                    None => resp::nil(out),
                })?
            }
            (b"SET", [key, value, options @ ..]) => {
                let expires_at = set_options(options, time)?;
                self.with(&[key], now, Some(session), |shard| {
                    shard.set(key, value, expires_at, time)
                })?
                .map_err(|_| TOO_LARGE)?;
                resp::simple(out, "OK");
            }
            (b"FILL.GET", [key]) => self.with(&[key], now, None, |shard| {
                resp::array(out, 2);
                if let Some(value) = shard.get(key, time) {
                    resp::bulk(out, b"HIT");
                    return resp::bulk_pieces(out, value.len(), value);
                }
                let wait = if shard.is_filling(key, now.mono) {
                    WAIT_LOAD_MS
                } else if !self.may_load(now.mono) {
                    WAIT_LIMIT_MS
                } else {
                    let token = self.first_token + self.loads.fetch_add(1, Ordering::Relaxed);
                    shard.start_fill(key, token, now.mono, now.mono + FILL_MS);
                    resp::bulk(out, b"LOAD");
                    return resp::bulk(out, token.to_string().as_bytes());
                };
                resp::bulk(out, b"WAIT");
                resp::integer(out, wait);
            })?,
            (b"FILL.SET", [key, token, value, options @ ..]) => {
                let expires_at = set_options(options, time)?;
                let token = u64::try_from(number(token)?).map_err(|_| NOT_INTEGER)?;
                let stored = self.with(&[key], now, Some(session), |shard| {
                    let valid = shard.may_fill(key, token, now.mono);
                    valid.then(|| shard.set(key, value, expires_at, time))
                })?;
                match stored {
                    Some(Ok(())) => resp::simple(out, "OK"),
                    Some(Err(_)) => return Err(TOO_LARGE.into()),
                    None => resp::nil(out),
                }
            }
            (b"DEL", keys @ [_, ..]) => {
                let deleted = self.with(keys, now, Some(session), |shard| {
                    keys.iter().filter(|key| shard.delete(key, time)).count()
                })?;
                resp::integer(out, deleted as i64);
            }
            (b"EXISTS", keys @ [_, ..]) => {
                let found = self.with(keys, now, None, |shard| {
                    let exists = |key: &&&[u8]| shard.expires_at(key, time).is_some();
                    keys.iter().filter(exists).count()
                })?;
                resp::integer(out, found as i64);
            }
            (b"TTL" | b"PTTL", [key]) => {
                let left =
                    match self.with(&[key], now, None, |shard| shard.expires_at(key, time))? {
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
                let existed = self.with(&[key], now, Some(session), |shard| {
                    shard.set_expiry(key, expires_at, time)
                })?;
                resp::integer(out, i64::from(existed));
            }
            (b"WAIT", [replicas, ms]) => {
                let replicas = number(replicas)?;
                let ms = u64::try_from(number(ms)?).map_err(|_| "ERR timeout is negative")?;
                session.wait = Some(Wait { replicas, ms });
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
            (b"INFO", [section]) if section.eq_ignore_ascii_case(b"SHARDS") => {
                resp::bulk(out, self.map().text().as_bytes());
            }
            (b"INFO", _) => resp::bulk(out, self.info().as_bytes()),
            (
                b"FILL.GET" | b"FILL.SET" | b"GET" | b"SET" | b"DEL" | b"EXISTS" | b"TTL" | b"PTTL"
                | b"EXPIRE" | b"PEXPIRE" | b"PING" | b"WAIT" | b"CLIENT" | b"CLUSTER",
                _,
            ) => return Err(WRONG_ARGS.into()),
            _ => return Err("ERR unknown command".into()),
        }
        Ok(())
    }

    /// Runs `action` on the shard that holds all of `keys`, if this node may serve it. A command
    /// that writes passes its session.
    fn with<T>(
        &self,
        keys: &[&[u8]],
        now: &Moment,
        writer: Option<&mut Session>,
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
        if copy.stopped {
            return Err(MOVING.into());
        }
        let result = action(data);
        if data.journal.as_ref().is_some_and(|j| !j.is_empty()) {
            self.log_changes(copy, now.mono);
        }
        if let Some(session) = writer {
            session.writes[shard] = (copy.epoch, copy.offset);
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
             fill_loads:{}\r\n\
             # Keyspace\r\nkeys:{keys}\r\n\
             # Cluster\r\ncluster_enabled:1\r\nmap_version:{}\r\nprimary_shards:{primaries}\r\n\
             replica_shards:{replicas}\r\nshards_without_ready_replica:{unsafe_shards}\r\n\
             replication_log_bytes:{}\r\n",
            self.memory,
            total.hits,
            total.misses,
            total.evictions,
            self.loads.load(Ordering::Relaxed),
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

    /// For tests: whether this node's copy of a shard equals another node's.
    #[doc(hidden)]
    pub fn same_copy(&self, other: &Self, shard: usize) -> bool {
        let sum = |cache: &Self| {
            lock(&cache.copies[shard])
                .data
                .as_ref()
                .map(Shard::checksum)
        };
        sum(self).is_some() && sum(self) == sum(other)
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

    #[test]
    fn a_node_tells_what_it_knows_about_every_shard() {
        let (nodes, _) = cluster(3);
        let text = run(&nodes[1], 0, "INFO shards");
        assert!(
            text.contains("\r\nshard1:epoch=1,born=1,primary=1,replica=2,ready=0,moving=0\r\n")
        );
        assert_eq!(text.matches("shard").count(), 64);
        let alone = run(&standalone(), 0, "info SHARDS");
        assert!(
            alone.contains("\r\nshard0:epoch=1,born=1,primary=0,replica=,ready=0,moving=0\r\n")
        );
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

    /// What a node says about the replica of shard 0.
    fn state(node: &Cache, mono: u64) -> ReplicaState {
        node.renewal(mono, vec![], vec![]).replicas[0].state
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
            (0, "WAIT 0 0", ":0\r\n"),
            (0, "WAIT 1 0", ":0\r\n"),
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
            ("FILL.GET", "-ERR wrong number"),
            ("FILL.SET a 1", "-ERR wrong number"),
            ("FILL.SET a x 1", "-ERR value is not an integer"),
            ("FILL.SET a 1 1 EX", "-ERR syntax"),
            ("WAIT 1", "-ERR wrong number"),
            ("WAIT x 1", "-ERR value is not an integer"),
            ("WAIT 1 -1", "-ERR timeout is negative"),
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
    fn a_wait_ends_when_a_copy_that_may_be_promoted_has_the_write() {
        let (nodes, mut map) = cluster(3);
        let key = (0..).map(|n| n.to_string().into_bytes());
        let key = &*key.into_iter().find(|k| shard_of(slot_of(k)) == 0).unwrap();
        let mut session = Session::default();
        let now = nodes[0].begin(0, 0);
        let set = |session: &mut Session| {
            let mut out = Vec::new();
            nodes[0].execute_in(session, &[b"SET", key, b"1"], &now, &mut out);
            nodes[0].execute_in(session, &[b"WAIT", b"1", b"0"], &now, &mut out);
            assert_eq!(out, b"+OK\r\n", "no reply to WAIT yet");
        };
        let answer = |session: &mut Session, now: &Moment| {
            let mut out = Vec::new();
            let over = nodes[0].answer_wait(session, now, false, &mut out);
            assert_eq!(over, !out.is_empty());
            String::from_utf8(out).unwrap()
        };

        set(&mut session);
        assert_eq!(answer(&mut session, &now), "");
        sync(&nodes);
        // The copy is complete, but the control group would not promote it yet.
        assert_eq!(answer(&mut session, &now), "");
        map.version += 1;
        map.shards[0].replica.as_mut().unwrap().ready = true;
        nodes.iter().for_each(|node| node.apply(&map));
        // This node may not know that another one has taken over.
        assert_eq!(answer(&mut session, &nodes[0].begin(0, 2_000)), "");
        assert_eq!(answer(&mut session, &now), ":1\r\n");

        set(&mut session);
        assert_eq!(answer(&mut session, &now), "");
        let mut out = Vec::new();
        assert!(nodes[0].answer_wait(&mut session, &now, true, &mut out));
        assert_eq!(out, b":0\r\n", "the time is over");

        // Too much waits for the copy, so the primary gives it up. Nothing waits then.
        set(&mut session);
        for _ in 0..MIN_LOG / 4_000 {
            nodes[0].execute(&[b"SET", key, &[0; 4_000]], &now, &mut Vec::new());
        }
        assert!(!nodes[0].has_changes());
        assert_eq!(answer(&mut session, &now), "");

        map.version += 1;
        (map.shards[0].epoch, map.shards[0].born) = (2, 2);
        nodes.iter().for_each(|node| node.apply(&map));
        assert!(answer(&mut session, &now).starts_with("-ERR a shard moved"));
    }

    /// The token of a `LOAD` reply, or nothing for the other replies.
    fn load(cache: &Cache, now: u64, key: &str) -> Option<String> {
        let reply = run(cache, now, &format!("FILL.GET {key}"));
        let token = reply.strip_prefix("*2\r\n$4\r\nLOAD\r\n")?;
        token.split("\r\n").nth(1).map(str::to_string)
    }

    #[test]
    fn one_client_loads_a_missing_key_and_the_others_wait() {
        let cache = &standalone();
        let fill = |now, token: &str| run(cache, now, &format!("FILL.SET a {token} new PX 50"));
        let token = load(cache, 0, "a").unwrap();
        let wait = "*2\r\n$4\r\nWAIT\r\n:20\r\n";
        assert_eq!(run(cache, 1, "FILL.GET a"), wait);
        assert_eq!(fill(1, "1"), "$-1\r\n");
        assert_eq!(run(cache, 1, "GET a"), "$-1\r\n");
        assert_eq!(fill(2, &token), "+OK\r\n");
        let hit = "*2\r\n$3\r\nHIT\r\n$3\r\nnew\r\n";
        assert_eq!(run(cache, 3, "FILL.GET a"), hit);
        assert_eq!(fill(3, &token), "$-1\r\n", "a token works once");

        // After its expiry the key is missing again. A client that never answers holds it up for
        // 10 seconds.
        let lost = load(cache, 52, "a").unwrap();
        assert_eq!(load(cache, 52 + FILL_MS - 1, "a"), None);
        assert_eq!(fill(52 + FILL_MS, &lost), "$-1\r\n", "too late");
        let next = load(cache, 52 + FILL_MS, "a").unwrap();
        assert_eq!(fill(52 + FILL_MS, &lost), "$-1\r\n");
        assert_eq!(fill(52 + FILL_MS, &next), "+OK\r\n");
    }

    #[test]
    fn a_write_or_delete_cancels_a_load() {
        for change in ["SET a 1", "DEL a", "SET a 1 PXAT 1"] {
            let cache = &standalone();
            let token = load(cache, 5, "a").unwrap();
            run(cache, 5, change);
            let before = run(cache, 5, "GET a");
            let reply = run(cache, 5, &format!("FILL.SET a {token} old"));
            assert_eq!(reply, "$-1\r\n", "{change}");
            assert_eq!(run(cache, 5, "GET a"), before);
        }
    }

    #[test]
    fn a_node_never_starts_more_loads_in_a_second_than_allowed() {
        for limit in [1, 2, 9, 10, 11, 50, 999, 5_000] {
            let cache = standalone().with_fill_limit(limit);
            let mut rng = crate::rng::Rng(u64::from(limit));
            let (mut starts, mut now) = (Vec::new(), 7);
            for n in 0..60_000 {
                // Pauses let it save up as much as it can.
                now += if n % 9_000 == 0 {
                    1_500
                } else {
                    u64::from(rng.below(3) == 0)
                };
                starts.extend(cache.may_load(now).then_some(now));
            }
            let limit = limit as usize;
            let busiest = starts.windows(limit + 1).map(|w| w[limit] - w[0]).min();
            assert!(busiest.is_none_or(|ms| ms > 1_000), "{limit}: {busiest:?}");
            let expected = (now / 1_000) as usize * limit * 3 / 5;
            assert!(
                starts.len() >= expected.min(40_000),
                "{limit}: too few, {}",
                starts.len()
            );
        }
    }

    #[test]
    fn a_token_ends_with_the_epoch_and_unused_ones_are_removed() {
        let (nodes, mut map) = cluster(3);
        let token = load(&nodes[0], 1, KEY).unwrap();
        // The shard leaves and comes back. Another node may have changed the key in between.
        for (version, primary) in [(2, 1), (3, 0)] {
            (map.version, map.shards[0].replica) = (version, None);
            (map.shards[0].primary, map.shards[0].epoch) = (Some(primary), version as u32);
            nodes[0].apply(&map);
        }
        let reply = run(&nodes[0], 1, &format!("FILL.SET {KEY} {token} old"));
        assert_eq!(reply, "$-1\r\n");

        let mut shard = Shard::new(1 << 16, 1);
        for n in 0..100_000 {
            shard.start_fill(n.to_string().as_bytes(), n, n, n + 100);
        }
        assert!(shard.fills() <= 400, "{} are left", shard.fills());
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
        assert_eq!(state(&nodes[0], 0), ReplicaState::Behind, "not synced");
        sync(&nodes);
        assert_eq!(state(&nodes[0], 0), ReplicaState::Ready);
        nodes.iter().for_each(Cache::check);

        run(&nodes[0], 0, &format!("SET {KEY} unsent"));
        let late = nodes[0].changes_for(1, &mut 0);
        map.version = 2;
        map.shards[0].replica.as_mut().unwrap().ready = true;
        nodes[0].apply(&map);
        assert_eq!(state(&nodes[0], LAG_MS), ReplicaState::Ready);
        assert_eq!(state(&nodes[0], LAG_MS + 1), ReplicaState::Behind);

        map.version = 3;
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

    /// Gives shard 0 a new replica.
    fn assign(nodes: &[Cache], map: &mut ShardMap, node: usize) {
        map.version += 1;
        map.shards[0].replica = Some(Replica {
            node,
            since: map.version,
            ready: false,
        });
        nodes.iter().for_each(|node| node.apply(map));
    }

    /// Keys of shard 0.
    fn keys() -> impl Iterator<Item = String> {
        let keys = (0..).map(|i| format!("key:{i}"));
        keys.filter(|key| shard_of(slot_of(key.as_bytes())) == 0)
    }

    #[test]
    fn a_new_replica_gets_a_copy_while_the_shard_changes() {
        for seed in 0..50 {
            let mut rng = crate::rng::Rng(seed);
            let (nodes, mut map) = cluster(3);
            sync(&nodes);
            let keys: Vec<String> = keys().take(60).collect();
            let mut change = |time: u64| {
                let key = &keys[rng.below(60) as usize];
                let command = match rng.below(10) {
                    0 => format!("DEL {key}"),
                    1 => format!("PEXPIRE {key} {}", 1 + rng.below(50)),
                    2 => format!("GET {key}"),
                    n => format!("SET {key} {time}{}", "v".repeat((n * n * 20) as usize)),
                };
                run(&nodes[0], time, &command);
                rng.below(3) == 0
            };
            for time in 0..200 {
                change(time);
            }
            assign(&nodes, &mut map, 2);
            let mut time = 200;
            // Messages of many sizes: the copy goes on only after each answer.
            while state(&nodes[0], 0) != ReplicaState::Ready {
                assert!(time < 2_000, "the copy never ends");
                while !change(time) {
                    time += 1;
                }
                time += 1;
                for append in nodes[0].changes_for(2, &mut 0) {
                    if time.is_multiple_of(5) {
                        continue; // Lost.
                    }
                    nodes[0].confirmed(&nodes[2].replicate(&append).unwrap());
                }
            }
            sync(&nodes);
            assert!(nodes[0].same_copy(&nodes[2], 0), "seed {seed}");
            nodes.iter().for_each(Cache::check);
        }
    }

    #[test]
    fn a_replica_that_falls_behind_after_a_claim_must_start_again() {
        let (nodes, _) = cluster(3);
        sync(&nodes);
        assert_eq!(state(&nodes[0], 0), ReplicaState::Ready);
        run(&nodes[0], 0, &format!("SET {KEY} unsent"));
        // The map does not call it ready yet, so the claim may still arrive after this.
        assert_eq!(state(&nodes[0], LAG_MS + 1), ReplicaState::Lost);
    }

    #[test]
    fn an_old_primary_keeps_its_data_only_if_it_is_still_the_same() {
        let write = |node: &Cache, value: u8| run(node, 0, &format!("SET {KEY} {value}"));
        // A failover: the old primary has a write that the new one never got.
        let (nodes, mut map) = cluster(3);
        sync(&nodes);
        write(&nodes[0], 1);
        (map.shards[0].primary, map.shards[0].epoch) = (Some(1), 2);
        assign(&nodes, &mut map, 0);
        assert_eq!(nodes[0].peek(KEY.as_bytes()), None);

        // A move: it is the same at first, but it hears of the move only after another write.
        let (nodes, mut map) = cluster(3);
        write(&nodes[0], 1);
        sync(&nodes);
        (map.version, map.shards[0].moving) = (2, true);
        nodes.iter().for_each(|node| node.apply(&map));
        (map.version, map.shards[0].moving) = (3, false);
        (map.shards[0].primary, map.shards[0].epoch) = (Some(1), 2);
        map.shards[0].replica = None;
        nodes[1].apply(&map);
        write(&nodes[1], 2);
        assign(&nodes, &mut map, 0);
        sync(&nodes);
        let ready = state(&nodes[1], 0) == ReplicaState::Ready;
        assert!(!ready || nodes[0].same_copy(&nodes[1], 0));
    }

    #[test]
    fn a_moved_shard_loses_nothing_and_needs_no_copy() {
        let (nodes, mut map) = cluster(3);
        let key = keys().next().unwrap();
        run(&nodes[0], 0, &format!("SET {key} 1"));
        sync(&nodes);
        run(&nodes[0], 0, &format!("SET {key} 2"));
        map.version = 2;
        map.shards[0].moving = true;
        nodes.iter().for_each(|node| node.apply(&map));
        assert!(run(&nodes[0], 0, &format!("SET {key} 3")).starts_with("-TRYAGAIN"));
        assert_eq!(state(&nodes[0], 0), ReplicaState::Ready, "one change waits");
        sync(&nodes);
        assert_eq!(state(&nodes[0], 0), ReplicaState::Drained);

        (map.version, map.shards[0].epoch) = (3, 2);
        (map.shards[0].primary, map.shards[0].moving) = (Some(1), false);
        map.shards[0].replica = Some(Replica {
            node: 0,
            since: 3,
            ready: false,
        });
        nodes.iter().for_each(|node| node.apply(&map));
        assert_eq!(run(&nodes[1], 0, &format!("GET {key}")), "$1\r\n2\r\n");
        for append in nodes[1].changes_for(0, &mut 0) {
            nodes[1].confirmed(&nodes[0].replicate(&append).unwrap());
        }
        let link = lock(&nodes[1].copies[0]).link;
        assert_eq!(link, Link::Synced, "the old primary still has everything");

        // If the shard changed without a replica, the old primary must not seem up to date.
        map.version = 4;
        map.shards[0].replica = None;
        nodes[1].apply(&map);
        run(&nodes[1], 0, &format!("SET {key} 4"));
        assign(&nodes[1..2], &mut map, 2);
        assign(&nodes, &mut map, 0);
        sync(&nodes);
        assert!(nodes[0].same_copy(&nodes[1], 0));
    }

    #[test]
    fn a_token_does_not_survive_a_move_there_and_back() {
        let (nodes, mut map) = cluster(3);
        let missing = keys().find(|key| key != KEY).unwrap();
        run(&nodes[0], 0, &format!("SET {KEY} 1"));
        sync(&nodes);
        let token = load(&nodes[0], 0, &missing).unwrap();
        for (from, to) in [(0, 1), (1, 0)] {
            map.version += 1;
            map.shards[0].moving = true;
            nodes.iter().for_each(|node| node.apply(&map));
            sync(&nodes);
            assert_eq!(state(&nodes[from], 0), ReplicaState::Drained);
            map.shards[0].moving = false;
            (map.shards[0].primary, map.shards[0].epoch) = (Some(to), map.shards[0].epoch + 1);
            assign(&nodes, &mut map, from);
            sync(&nodes);
            assert!(nodes[0].peek(KEY.as_bytes()).is_some(), "the data was kept");
            if to == 1 {
                // The key is missing, so this changes nothing that node 0 could hear of.
                run(&nodes[1], 0, &format!("DEL {missing}"));
            }
        }
        let reply = run(&nodes[0], 0, &format!("FILL.SET {missing} {token} old"));
        assert_eq!(reply, "$-1\r\n");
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
        assert_eq!(state(&nodes[0], 0), ReplicaState::Lost);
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
        assert_eq!(state(&nodes[0], 9_999), ReplicaState::Ready);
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
