//! What the leader of the control group decides: who gets a lease, and when a shard moves.
//!
//! This code only proposes new maps. The control group commits them, one at a time. Times are
//! milliseconds of the leader's own clock.
//!
//! Two rules keep a shard from having two primaries:
//! - A node loses its shards only when the leader has granted it no lease for `WAIT_MS`.
//! - While a new map is being committed, nobody gets a lease, because the reply would carry a map
//!   that is about to be replaced.

use crate::map::{Assignment, Replica, ShardMap};
use crate::slot::SHARDS;
use serde::{Deserialize, Serialize};

/// How long a node may serve after it asked for a lease, on the node's clock.
pub const LEASE_MS: u64 = 2_000;
/// How long the leader waits after its last grant, on the leader's clock. The difference covers
/// clocks that drift by up to 4.7% each.
pub const WAIT_MS: u64 = 2_200;
pub const RENEW_MS: u64 = 500;
/// Replaces `RENEW_MS` while a shard moves.
pub const HURRY_MS: u64 = 50;
/// A replica that has not confirmed a write for this long may not be promoted.
pub const LAG_MS: u64 = 1_000;
/// How long a new cluster waits for all its nodes before it gives out the shards.
const FIRST_PLACEMENT_MS: u64 = 10_000;
/// Shards are moved to balance the nodes only while fewer than this many lack a ready replica.
const MAX_MOVES: usize = 4;
/// A node gets no shards for this long after the others last called it slow.
const SLOW_HOLD_MS: u64 = 10_000;

/// A node asks for a lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Renew {
    pub node: usize,
    pub run: u64,
    /// When the node prepared this request, on its own clock.
    pub sent: u64,
    /// The version of the newest map the node knows.
    pub version: u64,
    /// The replicas of the shards this node serves.
    pub replicas: Vec<ReplicaReport>,
    /// Nodes that the failure detector considers dead.
    pub failed: Vec<usize>,
    /// Nodes that answer, but slowly.
    pub slow: Vec<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaReport {
    pub shard: usize,
    pub epoch: u32,
    pub since: u64,
    pub state: ReplicaState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplicaState {
    /// It lacks writes older than `LAG_MS`, but it is catching up.
    Behind,
    /// It has confirmed every write older than `LAG_MS`.
    Ready,
    /// The shard is moving: the primary has stopped, and the replica has everything.
    Drained,
    /// It cannot catch up. It has to start again.
    Lost,
}

/// The leader's answer. The node may serve until `sent + LEASE_MS` on its own clock.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Grant {
    pub sent: u64,
    pub map: ShardMap,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Answer {
    Grant(Grant),
    /// Commit this map, call `finished`, then ask again.
    Propose(ShardMap),
    /// Another map is being committed. Ask again after that.
    Wait,
    Refuse,
}

/// How many shard copies a node must have room for: all of them, two per shard, with one node gone.
pub fn copies_per_node(nodes: usize) -> usize {
    let shards = usize::from(SHARDS);
    (2 * shards).div_ceil((nodes - 1).max(1)).min(shards)
}

pub struct Leader {
    /// The Raft term in which this node leads. Everything below is forgotten when it changes.
    term: u64,
    started: u64,
    last_grant: Vec<u64>,
    joining: Vec<Option<u64>>,
    failed: Vec<Vec<usize>>,
    slow: Vec<Vec<usize>>,
    /// Until when each node gets no shards.
    slow_until: Vec<u64>,
    committing: bool,
}

impl Leader {
    pub fn new(nodes: usize) -> Self {
        Self {
            term: 0,
            started: 0,
            last_grant: vec![0; nodes],
            joining: vec![None; nodes],
            failed: vec![Vec::new(); nodes],
            slow: vec![Vec::new(); nodes],
            slow_until: vec![0; nodes],
            committing: false,
        }
    }

    /// Must be called with the current term before every other call. A new leader does not know
    /// what the last one granted, so it acts as if every node got a lease just now.
    pub fn enter(&mut self, term: u64, now: u64) {
        if term != self.term {
            let nodes = self.last_grant.len();
            *self = Self::new(nodes);
            self.term = term;
            self.started = now;
            self.last_grant = vec![now; nodes];
        }
    }

    /// The outcome of the last proposal is known: committed or refused.
    pub fn finished(&mut self, term: u64) {
        if term == self.term {
            self.committing = false;
        }
    }

    /// Answers a lease request. After the request arrived, the caller must have confirmed with a
    /// majority that this node still leads. `map` is the newest committed map.
    pub fn renew(&mut self, map: &ShardMap, now: u64, request: &Renew) -> Answer {
        let node = request.node;
        if node >= map.runs.len() {
            return Answer::Refuse;
        }
        self.failed[node].clone_from(&request.failed);
        self.slow[node].clone_from(&request.slow);
        if self.committing {
            return Answer::Wait;
        }
        let accused = is_accused(map, &self.failed, node);
        if map.runs[node] != request.run {
            // An older process on this address may still hold a lease, so wait until it is removed.
            if map.runs[node] == 0 && !accused {
                self.joining[node] = Some(request.run);
            }
            return Answer::Refuse;
        }
        if accused {
            return Answer::Refuse;
        }
        let mut next = map.clone();
        for report in &request.replicas {
            let Some(shard) = next.shards.get_mut(report.shard) else {
                continue;
            };
            let same = shard.primary == Some(node) && shard.epoch == report.epoch;
            let Some(replica) = &mut shard.replica else {
                continue;
            };
            if !same || replica.since != report.since {
                continue;
            }
            // A delayed request must not undo a newer "behind", which changed the version, or end a
            // move for which the primary has not stopped yet.
            let current = request.version == map.version;
            match report.state {
                ReplicaState::Drained if shard.moving && current => {
                    shard.primary = Some(replica.node);
                    shard.epoch += 1;
                    shard.moving = false;
                    *replica = Replica {
                        node,
                        since: map.version + 1,
                        ready: false,
                    };
                }
                ReplicaState::Ready | ReplicaState::Drained => replica.ready |= current,
                ReplicaState::Behind => (replica.ready, shard.moving) = (false, false),
                ReplicaState::Lost => (shard.replica, shard.moving) = (None, false),
            }
        }
        if next != *map {
            return self.propose(next);
        }
        self.last_grant[node] = now;
        Answer::Grant(Grant {
            sent: request.sent,
            map: next,
        })
    }

    fn propose(&mut self, mut next: ShardMap) -> Answer {
        next.version += 1;
        self.committing = true;
        Answer::Propose(next)
    }

    /// The nodes that should serve nothing, because they are or were slow.
    pub fn avoided(&self, now: u64) -> Vec<bool> {
        let avoided: Vec<bool> = self.slow_until.iter().map(|&until| now < until).collect();
        let too_many = avoided.iter().filter(|&&avoid| avoid).count() * 2 >= avoided.len();
        avoided
            .into_iter()
            .map(|avoid| avoid && !too_many)
            .collect()
    }

    /// Called regularly. Returns a map to commit if nodes came or went.
    pub fn plan(&mut self, map: &ShardMap, now: u64) -> Option<ShardMap> {
        if self.committing {
            return None;
        }
        let mut next = map.clone();
        for (node, run) in next.runs.iter_mut().enumerate() {
            let joining = self.joining[node].take();
            if *run != 0 {
                if now.saturating_sub(self.last_grant[node]) >= WAIT_MS {
                    *run = 0;
                }
            } else if let Some(new_run) = joining {
                *run = new_run;
                self.last_grant[node] = now;
            }
        }
        for shard in &mut next.shards {
            if shard.replica.is_some_and(|r| next.runs[r.node] == 0) {
                shard.replica = None;
            }
            if shard.primary.is_some_and(|node| next.runs[node] == 0) {
                shard.primary = None;
                // A copy that is not ready may hold outdated values. An empty shard is safer.
                if let Some(replica) = shard.replica.take()
                    && replica.ready
                {
                    shard.primary = Some(replica.node);
                    shard.epoch += 1;
                }
            }
            shard.moving &= shard.primary.is_some() && shard.replica.is_some();
        }
        for node in 0..next.runs.len() {
            if next.runs[node] != 0 && is_accused(&next, &self.slow, node) {
                self.slow_until[node] = now + SLOW_HOLD_MS;
            }
        }
        let avoid = self.avoided(now);
        self.place(&mut next, now, &avoid);
        if next == *map {
            balance(&mut next, &avoid);
        }
        if next == *map {
            return None;
        }
        match self.propose(next) {
            Answer::Propose(next) => Some(next),
            _ => None,
        }
    }

    /// Finds nodes for shards without a primary or replica.
    fn place(&self, next: &mut ShardMap, now: u64, avoid: &[bool]) {
        let live: Vec<usize> = (0..next.runs.len())
            .filter(|&i| next.runs[i] != 0)
            .collect();
        let first = next.shards.iter().all(|shard| shard.epoch == 0);
        let waiting = live.len() < next.runs.len() && now - self.started < FIRST_PLACEMENT_MS;
        if live.is_empty() || first && waiting {
            return;
        }
        let capacity = copies_per_node(next.runs.len());
        let mut primaries = vec![0; next.runs.len()];
        let mut copies = vec![0; next.runs.len()];
        for shard in &next.shards {
            if let Some(node) = shard.primary {
                primaries[node] += 1;
                copies[node] += 1;
            }
            if let Some(replica) = shard.replica {
                copies[replica.node] += 1;
            }
        }
        for (i, shard) in next.shards.iter_mut().enumerate() {
            if shard.primary.is_some() {
                continue;
            }
            let chosen = if first {
                // Gives every node one unbroken range of slots.
                Some(live[i * live.len() / usize::from(SHARDS)])
            } else {
                let free = live.iter().copied().filter(|&n| copies[n] < capacity);
                free.min_by_key(|&n| (avoid[n], primaries[n], copies[n]))
            };
            let Some(node) = chosen else { continue };
            primaries[node] += 1;
            copies[node] += 1;
            shard.primary = Some(node);
            shard.epoch += 1;
            shard.born = shard.epoch;
        }
        // Spreading the replicas of one node's shards evenly also spreads the work when it fails.
        let mut pairs = vec![vec![0; next.runs.len()]; next.runs.len()];
        for shard in &next.shards {
            if let (Some(primary), Some(replica)) = (shard.primary, shard.replica) {
                pairs[primary][replica.node] += 1;
            }
        }
        for shard in &mut next.shards {
            let Some(primary) = shard.primary else {
                continue;
            };
            if shard.replica.is_some() {
                continue;
            }
            let free = live
                .iter()
                .copied()
                .filter(|&n| n != primary && copies[n] < capacity);
            if let Some(node) = free.min_by_key(|&n| (avoid[n], pairs[primary][n], copies[n])) {
                copies[node] += 1;
                pairs[primary][node] += 1;
                shard.replica = Some(Replica {
                    node,
                    since: next.version + 1,
                    ready: false,
                });
            }
        }
        // The last free room can be on the primary of the shard that needs it. Then another shard's
        // copy goes there, and its old place becomes free. One without data yet, if possible.
        for i in 0..next.shards.len() {
            let shard = &next.shards[i];
            let Some(room) = shard.primary.filter(|&n| copies[n] < capacity) else {
                continue;
            };
            if shard.replica.is_some() {
                continue;
            }
            let others = next.shards.iter().enumerate().filter_map(|(j, other)| {
                let replica = other.replica.filter(|r| r.node != room)?;
                (other.primary != Some(room) && !other.moving).then_some((j, replica))
            });
            if let Some((j, old)) = others.min_by_key(|(_, replica)| replica.ready) {
                copies[room] += 1;
                for (shard, node) in [(j, room), (i, old.node)] {
                    next.shards[shard].replica = Some(Replica {
                        node,
                        since: next.version + 1,
                        ready: false,
                    });
                }
            }
        }
    }
}

/// Whether most of the other nodes accuse this node. If half the cluster is accused, the network is
/// the likely cause, and nobody is.
fn is_accused(map: &ShardMap, accused_by: &[Vec<usize>], node: usize) -> bool {
    let live: Vec<usize> = (0..map.runs.len()).filter(|&i| map.runs[i] != 0).collect();
    let accused = |node: usize| {
        let others = live.iter().filter(|&&i| i != node);
        let votes = others.clone().filter(|&&i| accused_by[i].contains(&node));
        votes.count() * 2 > others.count()
    };
    let total = (0..map.runs.len()).filter(|&i| accused(i)).count();
    accused(node) && total * 2 < map.runs.len()
}

/// Takes the shards from the nodes in `avoid`. If there are none, it starts one move if a node has
/// at least two shards more than another. A copy moves first, by choosing another replica. Later
/// that replica can take over from the primary.
// shortcut: until the new replica is ready, the shard has one copy; let a shard have two replicas
// if a crash in that time is seen to lose data that matters.
fn balance(next: &mut ShardMap, avoid: &[bool]) {
    let settled = |shard: &Assignment| !shard.moving && shard.replica.is_some_and(|r| r.ready);
    // All at once: clients of a slow node are already waiting, and no data has to be copied.
    let mut handed_over = false;
    for shard in &mut next.shards {
        let healthy = shard.replica.is_some_and(|replica| !avoid[replica.node]);
        if shard.primary.is_some_and(|node| avoid[node]) && healthy && settled(shard) {
            (shard.moving, handed_over) = (true, true);
        }
    }
    if handed_over {
        return;
    }
    // A slow node may never get its copies ready, so they need not be.
    let leaving =
        |shard: &Assignment| !shard.moving && shard.replica.is_some_and(|r| avoid[r.node]);
    let busy = |shard: &&Assignment| !settled(shard) && !leaving(shard);
    if next.shards.iter().filter(busy).count() >= MAX_MOVES {
        return;
    }
    let capacity = copies_per_node(next.runs.len()) as i32;
    let nodes = next.runs.len();
    let (mut primaries, mut copies) = (vec![0_i32; nodes], vec![0_i32; nodes]);
    let mut pairs = vec![vec![0_i32; nodes]; nodes];
    let mut settled_shards = Vec::new();
    for (i, shard) in next.shards.iter().enumerate() {
        if let Some(primary) = shard.primary {
            copies[primary] += 1;
            // Counts a moving shard where it is going. Otherwise too many would follow it.
            let target = shard.replica.filter(|_| shard.moving);
            primaries[target.map_or(primary, |replica| replica.node)] += 1;
            if let Some(replica) = shard.replica {
                copies[replica.node] += 1;
                pairs[primary][replica.node] += 1;
                if settled(shard) || leaving(shard) {
                    settled_shards.push((i, primary, replica.node));
                }
            }
        }
    }
    let live: Vec<usize> = (0..nodes)
        .filter(|&n| next.runs[n] != 0 && !avoid[n] && copies[n] < capacity)
        .collect();
    let targets = |&(i, primary, from): &(usize, usize, usize)| {
        let others = live.iter().filter(move |&&to| to != primary && to != from);
        others.map(move |&to| (i, primary, from, to))
    };
    let best = settled_shards
        .iter()
        .flat_map(targets)
        .filter(|&(_, _, from, to)| avoid[from] || copies[from] - copies[to] >= 2)
        .max_by_key(|&(_, primary, from, to)| {
            // Among equals, keep the replicas of each node spread over the others.
            let spread = pairs[primary][from] - pairs[primary][to];
            (avoid[from], copies[from] - copies[to], spread)
        });
    if let Some((i, _, _, node)) = best {
        next.shards[i].replica = Some(Replica {
            node,
            since: next.version + 1,
            ready: false,
        });
        return;
    }
    let best = settled_shards
        .iter()
        .filter(|&&(_, _, replica)| !avoid[replica])
        .map(|&(i, primary, replica)| (primaries[primary] - primaries[replica], i))
        .max();
    if let Some((2.., i)) = best {
        next.shards[i].moving = true;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn renew(node: usize, map: &ShardMap) -> Renew {
        Renew {
            node,
            run: node as u64 + 1,
            sent: 0,
            version: map.version,
            replicas: Vec::new(),
            failed: Vec::new(),
            slow: Vec::new(),
        }
    }

    /// A cluster in which every node has joined, at time 0.
    fn placed(nodes: usize) -> (Leader, ShardMap) {
        let mut leader = Leader::new(nodes);
        leader.enter(1, 0);
        let mut map = ShardMap::empty(nodes);
        for node in 0..nodes {
            assert_eq!(leader.renew(&map, 0, &renew(node, &map)), Answer::Refuse);
        }
        map = leader.plan(&map, 0).unwrap();
        leader.finished(1);
        (leader, map)
    }

    fn granted(leader: &mut Leader, map: &ShardMap, now: u64, request: &Renew) -> bool {
        matches!(leader.renew(map, now, request), Answer::Grant(_))
    }

    #[test]
    fn copies_are_spread_evenly_over_different_nodes() {
        for nodes in 2..=64 {
            let (_, map) = placed(nodes);
            let mut copies = vec![0; nodes];
            for shard in &map.shards {
                let (primary, replica) = (shard.primary.unwrap(), shard.replica.unwrap());
                assert_ne!(primary, replica.node);
                assert!(!replica.ready);
                copies[primary] += 1;
                copies[replica.node] += 1;
            }
            let (min, max) = (copies.iter().min().unwrap(), copies.iter().max().unwrap());
            assert!(
                max - min <= 2 && *max <= copies_per_node(nodes),
                "{copies:?}"
            );
        }
    }

    #[test]
    fn only_a_ready_replica_is_promoted_and_only_after_the_wait() {
        let (mut leader, mut map) = placed(3);
        let lost: Vec<usize> = (0..64)
            .filter(|&s| map.shards[s].primary == Some(0))
            .collect();
        let (good, bad) = (lost[0], lost[1]);
        map.shards[good].replica.as_mut().unwrap().ready = true;
        let old = map.clone();
        for node in [1, 2] {
            assert!(granted(&mut leader, &map, 1_000, &renew(node, &map)));
        }
        assert_eq!(leader.plan(&map, WAIT_MS - 1), None);
        let map = leader.plan(&map, WAIT_MS).unwrap();
        assert_eq!(map.runs, [0, 2, 3]);
        let (kept, emptied) = (&map.shards[good], &map.shards[bad]);
        assert_eq!(kept.primary, Some(old.shards[good].replica.unwrap().node));
        assert_eq!((kept.epoch, kept.born), (2, 1));
        assert_eq!((emptied.epoch, emptied.born), (2, 2));
        assert!(map.shards.iter().all(|shard| shard.primary != Some(0)));
    }

    #[test]
    fn nobody_gets_a_lease_while_a_map_is_being_committed() {
        let (mut leader, map) = placed(3);
        assert!(leader.plan(&map, WAIT_MS).is_some());
        assert_eq!(leader.renew(&map, WAIT_MS, &renew(1, &map)), Answer::Wait);
        leader.finished(0);
        assert_eq!(leader.renew(&map, WAIT_MS, &renew(1, &map)), Answer::Wait);
        leader.finished(1);
        assert!(granted(&mut leader, &map, WAIT_MS, &renew(1, &map)));
    }

    #[test]
    fn a_new_leader_waits_before_it_takes_shards() {
        let (mut leader, map) = placed(3);
        leader.enter(2, 9_000);
        assert_eq!(leader.plan(&map, 9_000 + WAIT_MS - 1), None);
        assert!(leader.plan(&map, 9_000 + WAIT_MS).is_some());
    }

    #[test]
    fn a_late_report_cannot_make_a_replica_ready_again() {
        let (mut leader, map) = placed(3);
        let mut request = renew(0, &map);
        request.replicas = vec![ReplicaReport {
            shard: 0,
            epoch: 1,
            since: 1,
            state: ReplicaState::Ready,
        }];
        let Answer::Propose(ready) = leader.renew(&map, 1, &request) else {
            panic!("the replica becomes ready");
        };
        leader.finished(1);
        assert!(ready.shards[0].replica.unwrap().ready);
        let late = request.clone();
        (request.version, request.replicas[0].state) = (ready.version, ReplicaState::Behind);
        let Answer::Propose(behind) = leader.renew(&ready, 2, &request) else {
            panic!("the replica stops being ready");
        };
        leader.finished(1);
        assert!(granted(&mut leader, &behind, 3, &late), "no change");
    }

    #[test]
    fn a_restarted_node_joins_only_after_its_old_run_is_removed() {
        let (mut leader, map) = placed(3);
        let mut restarted = renew(0, &map);
        restarted.run = 99;
        assert_eq!(leader.renew(&map, 100, &restarted), Answer::Refuse);
        assert_eq!(leader.plan(&map, 100), None);
        for node in [1, 2] {
            assert!(granted(&mut leader, &map, 1_000, &renew(node, &map)));
        }
        let map = leader.plan(&map, WAIT_MS).unwrap();
        leader.finished(1);
        assert_eq!(leader.renew(&map, WAIT_MS, &restarted), Answer::Refuse);
        assert_eq!(leader.plan(&map, WAIT_MS).unwrap().runs, [99, 2, 3]);
    }

    #[test]
    fn a_node_that_most_others_call_dead_gets_no_lease() {
        let (mut leader, map) = placed(3);
        let accuse = |node: usize, failed: &[usize]| Renew {
            failed: failed.to_vec(),
            ..renew(node, &map)
        };
        assert!(granted(&mut leader, &map, 1, &accuse(1, &[0])));
        assert!(granted(&mut leader, &map, 1, &renew(0, &map)), "one voice");
        assert!(granted(&mut leader, &map, 1, &accuse(2, &[0])));
        assert_eq!(leader.renew(&map, 1, &renew(0, &map)), Answer::Refuse);
        // Everybody accuses everybody: the detector is broken, not the nodes.
        for (node, failed) in [(1, [0, 2]), (2, [0, 1]), (0, [1, 2])] {
            leader.renew(&map, 2, &accuse(node, &failed));
        }
        assert!(granted(&mut leader, &map, 3, &accuse(0, &[1, 2])));
    }

    #[test]
    fn a_shard_moves_only_when_its_primary_has_stopped() {
        let (mut leader, mut map) = placed(3);
        map.shards[0].replica.as_mut().unwrap().ready = true;
        let old = map.shards[0].clone();
        let mut request = renew(0, &map);
        request.replicas = vec![ReplicaReport {
            shard: 0,
            epoch: 1,
            since: 1,
            state: ReplicaState::Drained,
        }];
        assert!(granted(&mut leader, &map, 1, &request), "nothing moves");
        map.version += 1;
        map.shards[0].moving = true;
        assert!(granted(&mut leader, &map, 1, &request), "from an old move");
        request.version = map.version;
        let Answer::Propose(next) = leader.renew(&map, 1, &request) else {
            panic!("the replica takes over");
        };
        let shard = &next.shards[0];
        assert_eq!((shard.epoch, shard.born, shard.moving), (2, 1, false));
        assert_eq!(shard.primary, Some(old.replica.unwrap().node));
        assert_eq!(shard.replica.unwrap().node, 0);
    }

    /// All `live` nodes ask for a lease, and the leader plans once.
    fn step(
        leader: &mut Leader,
        map: &mut ShardMap,
        now: u64,
        live: impl Iterator<Item = usize>,
        slow: &[usize],
        drained: bool,
    ) {
        for node in live {
            loop {
                let mut request = renew(node, map);
                request.slow = slow.iter().copied().filter(|&n| n != node).collect();
                request.replicas = (map.shards.iter().enumerate())
                    .filter(|(_, shard)| shard.primary == Some(node))
                    .filter_map(|(i, shard)| {
                        Some(ReplicaReport {
                            shard: i,
                            epoch: shard.epoch,
                            since: shard.replica?.since,
                            state: if drained {
                                ReplicaState::Drained
                            } else {
                                shard.replica?.ready.then_some(ReplicaState::Ready)?
                            },
                        })
                    })
                    .collect();
                match leader.renew(map, now, &request) {
                    Answer::Propose(next) => *map = next,
                    _ => break,
                }
                leader.finished(1);
            }
        }
        if let Some(next) = leader.plan(map, now) {
            for (old, new) in map.shards.iter().zip(&next.shards) {
                let ready = old.replica.is_some_and(|replica| replica.ready);
                assert!(
                    ready || old.moving || !new.moving,
                    "moves to an unready copy"
                );
            }
            *map = next;
            leader.finished(1);
        }
        let mut copies = vec![0; map.runs.len()];
        for shard in &map.shards {
            shard.primary.into_iter().for_each(|n| copies[n] += 1);
            shard.replica.iter().for_each(|r| copies[r.node] += 1);
        }
        let most = copies_per_node(copies.len());
        assert!(copies.iter().all(|&n| n <= most), "{copies:?}");
    }

    /// With one node gone, the others have room for all copies, but in some cases only just.
    #[test]
    fn every_shard_gets_a_new_copy_when_a_node_is_gone() {
        for nodes in 3..=16 {
            for victim in 0..nodes {
                let (mut leader, mut map) = placed(nodes);
                for now in (100..30_000).step_by(100) {
                    let live = (0..nodes).filter(|&n| n != victim || now < 5_000);
                    step(&mut leader, &mut map, now, live, &[], now % 500 == 0);
                }
                let good = |shard: &&Assignment| shard.replica.is_some_and(|r| r.ready);
                let count = map.shards.iter().filter(good).count();
                assert_eq!(count, 64, "node {victim} of {nodes} is gone");
            }
        }
    }

    #[test]
    fn a_slow_node_loses_its_shards_and_gets_them_back_later() {
        for nodes in 3..=7 {
            let (mut leader, mut map) = placed(nodes);
            let copies = |map: &ShardMap| {
                let has = |shard: &&Assignment| {
                    shard.primary == Some(0) || shard.replica.is_some_and(|r| r.node == 0)
                };
                map.shards.iter().filter(has).count()
            };
            let mut run = |map: &mut ShardMap, from: u64, to: u64, slow: &[usize]| {
                for now in (from..to).step_by(100) {
                    step(&mut leader, map, now, 0..nodes, slow, now % 500 == 0);
                }
            };
            run(&mut map, 100, 5_000, &[]);
            let fair = copies(&map);
            run(&mut map, 5_000, 60_000, &[0]);
            assert_eq!(copies(&map), 0, "{nodes} nodes");
            let settled = map.clone();
            run(&mut map, 60_000, 60_000 + SLOW_HOLD_MS - 200, &[]);
            assert_eq!(map, settled, "it may be slow again soon");
            run(&mut map, 70_000, 140_000, &[]);
            assert!(copies(&map).abs_diff(fair) <= 2, "{nodes} nodes");
            assert!(
                map.shards.iter().all(|shard| shard.born == 1),
                "no data lost"
            );
            // If half of the cluster looks slow, nothing moves.
            let settled = map.clone();
            let many: Vec<usize> = (0..nodes.div_ceil(2)).collect();
            run(&mut map, 140_000, 160_000, &many);
            assert_eq!(map, settled);
        }
    }

    #[test]
    fn a_slow_node_helps_out_if_the_others_have_no_room() {
        let (mut leader, mut map) = placed(5);
        let on = |map: &ShardMap| {
            let slow = |shard: &&Assignment| shard.primary == Some(0);
            map.shards.iter().filter(slow).count()
        };
        for now in (100..60_000).step_by(100) {
            // Three healthy nodes have room for 96 of the 128 copies.
            let live = (0..5).filter(|&node| node != 1 || now < 5_000);
            step(&mut leader, &mut map, now, live, &[0], now % 500 == 0);
        }
        assert_eq!(on(&map), 0, "it only holds replicas");
        for now in (60_000..62_000).step_by(100) {
            step(
                &mut leader,
                &mut map,
                now,
                [0, 2, 3, 4].into_iter(),
                &[0],
                true,
            );
            assert_eq!(on(&map), 0);
        }
        assert!(map.shards.iter().all(|shard| shard.replica.is_some()));
    }

    #[test]
    fn nodes_that_look_slow_one_after_the_other_are_not_all_avoided() {
        let (mut leader, mut map) = placed(3);
        step(&mut leader, &mut map, 100, 0..3, &[0], true);
        assert_eq!(leader.avoided(100), [true, false, false]);
        step(&mut leader, &mut map, 200, 0..3, &[1], true);
        assert_eq!(leader.avoided(200), [false; 3]);
    }

    #[test]
    fn nodes_that_come_back_get_their_share_again() {
        for nodes in 3..=9 {
            let (mut leader, mut map) = placed(nodes);
            let mut now = 0;
            let mut gone = 0;
            for round in 0..1_000 + 100 * nodes {
                now += 100;
                // Every node leaves once, then all stay.
                gone = if round % 20 == 0 { gone + 1 } else { gone };
                let live = (0..nodes).filter(|&node| gone - 1 != node);
                // Seldom, so that several moves overlap.
                step(&mut leader, &mut map, now, live, &[], round % 10 == 0);
            }
            assert_eq!(
                leader.plan(&map, now),
                None,
                "{nodes} nodes: it never settles"
            );
            let mut primaries = vec![0; nodes];
            let mut copies = vec![0; nodes];
            for shard in &map.shards {
                assert_eq!(shard.born, 1, "{nodes} nodes: a shard was emptied");
                primaries[shard.primary.unwrap()] += 1;
                copies[shard.primary.unwrap()] += 1;
                copies[shard.replica.unwrap().node] += 1;
            }
            for counts in [&primaries, &copies] {
                let spread = counts.iter().max().unwrap() - counts.iter().min().unwrap();
                assert!(spread <= 1, "{nodes} nodes: {primaries:?} {copies:?}");
            }
        }
    }
}
