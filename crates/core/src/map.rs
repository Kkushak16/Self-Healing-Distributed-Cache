//! Which node serves which slot, and how clients are told.

use crate::resp;
use crate::slot::{SHARDS, SLOTS_PER_SHARD};
use serde::{Deserialize, Serialize};
use std::str::FromStr;

/// Nodes talk to each other on their client port plus this, as in Redis Cluster.
pub const PEER_PORT_OFFSET: u16 = 10_000;

/// The shard map. The control group agrees on each version of it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardMap {
    /// Goes up by one with every change.
    pub version: u64,
    /// The run ID of each node that is part of the cluster now, or 0.
    pub runs: Vec<u64>,
    pub shards: Vec<Assignment>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Assignment {
    /// Goes up by one with every new primary.
    pub epoch: u32,
    /// The epoch in which the shard last started empty.
    pub born: u32,
    pub primary: Option<usize>,
    pub replica: Option<Replica>,
    /// The primary must stop serving and send its last changes, so that the replica can take over.
    pub moving: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Replica {
    pub node: usize,
    /// The map version that chose this replica. It tells apart two assignments of one node, between
    /// which the node may have dropped its copy.
    pub since: u64,
    /// Whether it may be promoted.
    pub ready: bool,
}

impl ShardMap {
    pub fn empty(nodes: usize) -> Self {
        Self {
            version: 0,
            runs: vec![0; nodes],
            shards: vec![Assignment::default(); usize::from(SHARDS)],
        }
    }

    /// The answer to `INFO shards`: one line for each shard, for tests and the dashboard.
    pub fn text(&self) -> String {
        let mut out = format!("# Shards\r\nmap_version:{}\r\n", self.version);
        for (shard, a) in self.shards.iter().enumerate() {
            let node = |n: Option<usize>| n.map_or(String::new(), |n| n.to_string());
            out += &format!(
                "shard{shard}:epoch={},born={},primary={},replica={},ready={},moving={}\r\n",
                a.epoch,
                a.born,
                node(a.primary),
                node(a.replica.map(|r| r.node)),
                u8::from(a.replica.is_some_and(|r| r.ready)),
                u8::from(a.moving),
            );
        }
        out
    }

    /// The slots a node serves, as first and last slot of each unbroken range.
    fn ranges(&self, node: usize) -> Vec<(u16, u16)> {
        let mut ranges: Vec<(u16, u16)> = Vec::new();
        for (shard, assignment) in (0..SHARDS).zip(&self.shards) {
            if assignment.primary != Some(node) {
                continue;
            }
            let first = shard * SLOTS_PER_SHARD;
            let last = first + (SLOTS_PER_SHARD - 1);
            match ranges.last_mut() {
                Some(range) if range.1 + 1 == first => range.1 = last,
                _ => ranges.push((first, last)),
            }
        }
        ranges
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Node {
    pub host: String,
    pub port: u16,
}

impl FromStr for Node {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let bad = || format!("'{text}' is not host:port");
        let (host, port) = text.rsplit_once(':').ok_or_else(bad)?;
        let host = host.trim_start_matches('[').trim_end_matches(']');
        // The host is copied into replies, where a space or line break would change the meaning.
        if host.is_empty() || !host.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(bad());
        }
        match port.parse() {
            Ok(port) if port > 0 => Ok(Self {
                host: host.into(),
                port,
            }),
            _ => Err(bad()),
        }
    }
}

/// The addresses of all nodes. Fixed at start and the same on every node.
#[derive(Debug, Clone)]
pub struct Nodes(Vec<Node>);

impl Nodes {
    pub fn new(nodes: Vec<Node>) -> Result<Self, String> {
        if nodes.is_empty() || nodes.len() > usize::from(SHARDS) {
            return Err(format!("a cluster has 1 to {SHARDS} nodes"));
        }
        if let Some(twice) = (1..nodes.len()).find(|&i| nodes[..i].contains(&nodes[i])) {
            let Node { host, port } = &nodes[twice];
            return Err(format!("{host}:{port} is listed twice"));
        }
        Ok(Self(nodes))
    }

    pub fn count(&self) -> usize {
        self.0.len()
    }

    pub fn get(&self, node: usize) -> &Node {
        &self.0[node]
    }

    pub fn position(&self, node: &Node) -> Option<usize> {
        self.0.iter().position(|other| other == node)
    }

    pub fn write_moved(&self, slot: u16, owner: usize, out: &mut Vec<u8>) {
        let Node { host, port } = &self.0[owner];
        out.extend_from_slice(format!("-MOVED {slot} {host}:{port}\r\n").as_bytes());
    }

    pub fn write_slots(&self, map: &ShardMap, out: &mut Vec<u8>) {
        let nodes = self.0.iter().enumerate();
        let ranges: Vec<_> = nodes
            .flat_map(|(i, node)| map.ranges(i).into_iter().map(move |range| (i, node, range)))
            .collect();
        resp::array(out, ranges.len());
        for (i, node, (first, last)) in ranges {
            resp::array(out, 3);
            resp::integer(out, first.into());
            resp::integer(out, last.into());
            resp::array(out, 4);
            resp::bulk(out, node.host.as_bytes());
            resp::integer(out, node.port.into());
            resp::bulk(out, id(i).as_bytes());
            resp::array(out, 0);
        }
    }

    pub fn write_shards(&self, map: &ShardMap, out: &mut Vec<u8>) {
        resp::array(out, self.0.len());
        for (i, node) in self.0.iter().enumerate() {
            let ranges = map.ranges(i);
            resp::array(out, 4);
            resp::bulk(out, b"slots");
            resp::array(out, ranges.len() * 2);
            for (first, last) in ranges {
                resp::integer(out, first.into());
                resp::integer(out, last.into());
            }
            resp::bulk(out, b"nodes");
            resp::array(out, 1);
            resp::array(out, 14);
            let health = if map.runs[i] == 0 { "fail" } else { "online" };
            for (name, value) in [
                ("id", id(i).as_str()),
                ("ip", &node.host),
                ("endpoint", &node.host),
                ("role", "master"),
                ("health", health),
            ] {
                resp::bulk(out, name.as_bytes());
                resp::bulk(out, value.as_bytes());
            }
            for (name, value) in [("port", node.port.into()), ("replication-offset", 0)] {
                resp::bulk(out, name.as_bytes());
                resp::integer(out, value);
            }
        }
    }

    /// The text of `CLUSTER NODES`, as seen by node `me`. Every node is shown as a master, because
    /// this format cannot say that a node is primary for some shards and replica for others.
    pub fn nodes_text(&self, map: &ShardMap, me: usize) -> String {
        let mut text = String::new();
        for (i, Node { host, port }) in self.0.iter().enumerate() {
            let myself = if i == me { "myself," } else { "" };
            let (failed, link) = if map.runs[i] == 0 {
                (",fail", "disconnected")
            } else {
                ("", "connected")
            };
            let (id, peer_port) = (id(i), u32::from(*port) + u32::from(PEER_PORT_OFFSET));
            text += &format!(
                "{id} {host}:{port}@{peer_port} {myself}master{failed} - 0 0 {} {link}",
                map.version
            );
            for (first, last) in map.ranges(i) {
                text += &format!(" {first}-{last}");
            }
            text += "\n";
        }
        text
    }

    /// The text of `CLUSTER INFO`. `leased` tells whether this node may serve clients.
    pub fn info_text(&self, map: &ShardMap, leased: bool) -> String {
        let served = map.shards.iter().filter(|a| a.primary.is_some()).count();
        let slots = served * usize::from(SLOTS_PER_SHARD);
        let ok = leased && served == usize::from(SHARDS);
        let size = (0..self.0.len())
            .filter(|&i| !map.ranges(i).is_empty())
            .count();
        format!(
            "cluster_enabled:1\r\ncluster_state:{}\r\ncluster_slots_assigned:{slots}\r\n\
             cluster_slots_ok:{slots}\r\ncluster_slots_pfail:0\r\ncluster_slots_fail:0\r\n\
             cluster_known_nodes:{}\r\ncluster_size:{size}\r\ncluster_current_epoch:{}\r\n",
            if ok { "ok" } else { "fail" },
            self.0.len(),
            map.version
        )
    }
}

/// Redis node IDs are 40 hexadecimal digits. Every node must give the same ID for the same node.
pub fn id(node: usize) -> String {
    format!("{:040x}", node + 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn neighbouring_shards_become_one_range() {
        let mut map = ShardMap::empty(2);
        for shard in [0, 1, 3, 63] {
            map.shards[shard].primary = Some(1);
        }
        assert_eq!(map.ranges(1), [(0, 511), (768, 1023), (16128, 16383)]);
        assert_eq!(map.ranges(0), []);
    }

    #[test]
    fn bad_node_lists_are_refused() {
        for text in [
            "",
            "host",
            "host:",
            ":7000",
            "host:0",
            "host:70000",
            "a b:1",
            "a\r\nb:1",
        ] {
            assert!(text.parse::<Node>().is_err(), "{text:?}");
        }
        let node: Node = "[::1]:7000".parse().unwrap();
        assert_eq!((node.host.as_str(), node.port), ("::1", 7000));
        assert!(Nodes::new(vec![]).is_err());
        assert!(Nodes::new(vec![node.clone(), node]).is_err());
    }
}
