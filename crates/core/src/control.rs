//! What the leader of the control group decides: who gets a lease, and when a shard moves.
//!
//! This code only proposes new maps. The control group commits them, one at a time. Times are
//! milliseconds of the leader's own clock.
//!
//! Two rules keep a shard from having two primaries:
//! - A node loses its shards only when the leader has granted it no lease for `WAIT_MS`.
//! - While a new map is being committed, nobody gets a lease, because the reply would carry a map
//!   that is about to be replaced.

use crate::map::{Replica, ShardMap};
use crate::slot::SHARDS;
use serde::{Deserialize, Serialize};

/// How long a node may serve after it asked for a lease, on the node's clock.
pub const LEASE_MS: u64 = 2_000;
/// How long the leader waits after its last grant, on the leader's clock. The difference covers
/// clocks that drift by up to 4.7% each.
pub const WAIT_MS: u64 = 2_200;
pub const RENEW_MS: u64 = 500;
/// A replica that has not confirmed a write for this long may not be promoted.
pub const LAG_MS: u64 = 1_000;
/// How long a new cluster waits for all its nodes before it gives out the shards.
const FIRST_PLACEMENT_MS: u64 = 10_000;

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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaReport {
    pub shard: usize,
    pub epoch: u32,
    pub since: u64,
    /// Whether the replica has confirmed every write older than `LAG_MS`.
    pub ready: bool,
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
        if self.committing {
            return Answer::Wait;
        }
        let accused = self.is_accused(map, node);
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
            if let Some(replica) = &mut shard.replica
                && same
                && replica.since == report.since
            {
                // A delayed request must not undo a newer "not ready", which changed the version.
                replica.ready = report.ready && (replica.ready || request.version == map.version);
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

    /// Whether most of the other nodes call this node dead. If half the cluster is accused, the
    /// detector's network is the likely cause, and nobody is.
    fn is_accused(&self, map: &ShardMap, node: usize) -> bool {
        let live: Vec<usize> = (0..map.runs.len()).filter(|&i| map.runs[i] != 0).collect();
        let accused = |node: usize| {
            let others = live.iter().filter(|&&i| i != node);
            let votes = others.clone().filter(|&&i| self.failed[i].contains(&node));
            votes.count() * 2 > others.count()
        };
        let total = (0..map.runs.len()).filter(|&i| accused(i)).count();
        accused(node) && total * 2 < map.runs.len()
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
        }
        self.place(&mut next, now);
        if next == *map {
            return None;
        }
        match self.propose(next) {
            Answer::Propose(next) => Some(next),
            _ => None,
        }
    }

    /// Finds nodes for shards without a primary or replica.
    fn place(&self, next: &mut ShardMap, now: u64) {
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
                free.min_by_key(|&n| (primaries[n], copies[n]))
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
            if let Some(node) = free.min_by_key(|&n| (pairs[primary][n], copies[n])) {
                copies[node] += 1;
                pairs[primary][node] += 1;
                shard.replica = Some(Replica {
                    node,
                    since: next.version + 1,
                    ready: false,
                });
            }
        }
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
            ready: true,
        }];
        let Answer::Propose(ready) = leader.renew(&map, 1, &request) else {
            panic!("the replica becomes ready");
        };
        leader.finished(1);
        assert!(ready.shards[0].replica.unwrap().ready);
        let late = request.clone();
        (request.version, request.replicas[0].ready) = (ready.version, false);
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
}
