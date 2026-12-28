//! Which node serves which slot, and how clients are told.
//!
//! The map is fixed for now: every node is started with the same list of nodes and works out the
//! same answer. Replicas, epochs and changes at run time come with the control group.

use crate::resp;
use crate::slot::{SHARDS, SLOTS_PER_SHARD};
use std::ops::Range;
use std::str::FromStr;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Node {
    host: String,
    port: u16,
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

#[derive(Debug, Clone)]
pub struct ShardMap {
    nodes: Vec<Node>,
}

impl ShardMap {
    pub fn new(nodes: Vec<Node>) -> Result<Self, String> {
        if nodes.is_empty() || nodes.len() > usize::from(SHARDS) {
            return Err(format!("a cluster has 1 to {SHARDS} nodes"));
        }
        if let Some(twice) = (1..nodes.len()).find(|&i| nodes[..i].contains(&nodes[i])) {
            let Node { host, port } = &nodes[twice];
            return Err(format!("{host}:{port} is listed twice"));
        }
        Ok(Self { nodes })
    }

    pub fn position(&self, node: &Node) -> Option<usize> {
        self.nodes.iter().position(|other| other == node)
    }

    pub fn owner(&self, shard: u16) -> usize {
        usize::from(shard) * self.nodes.len() / usize::from(SHARDS)
    }

    /// The most shards any node serves. Nodes differ by at most one.
    pub fn most_shards(&self) -> usize {
        usize::from(SHARDS).div_ceil(self.nodes.len())
    }

    /// The slots of a node, which are always next to each other.
    fn slots(&self, node: usize) -> Range<u16> {
        let first_shard = |node: usize| (node * usize::from(SHARDS)).div_ceil(self.nodes.len());
        let slot = |node| first_shard(node) as u16 * SLOTS_PER_SHARD;
        slot(node)..slot(node + 1)
    }

    pub fn write_moved(&self, slot: u16, owner: usize, out: &mut Vec<u8>) {
        let Node { host, port } = &self.nodes[owner];
        out.extend_from_slice(format!("-MOVED {slot} {host}:{port}\r\n").as_bytes());
    }

    pub fn write_slots(&self, out: &mut Vec<u8>) {
        resp::array(out, self.nodes.len());
        for (i, node) in self.nodes.iter().enumerate() {
            let slots = self.slots(i);
            resp::array(out, 3);
            resp::integer(out, slots.start.into());
            resp::integer(out, (slots.end - 1).into());
            resp::array(out, 4);
            resp::bulk(out, node.host.as_bytes());
            resp::integer(out, node.port.into());
            resp::bulk(out, id(i).as_bytes());
            resp::array(out, 0);
        }
    }

    pub fn write_shards(&self, out: &mut Vec<u8>) {
        resp::array(out, self.nodes.len());
        for (i, node) in self.nodes.iter().enumerate() {
            let slots = self.slots(i);
            resp::array(out, 4);
            resp::bulk(out, b"slots");
            resp::array(out, 2);
            resp::integer(out, slots.start.into());
            resp::integer(out, (slots.end - 1).into());
            resp::bulk(out, b"nodes");
            resp::array(out, 1);
            resp::array(out, 14);
            for (name, value) in [
                ("id", id(i).as_str()),
                ("ip", &node.host),
                ("endpoint", &node.host),
                ("role", "master"),
                ("health", "online"),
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

    /// The text of `CLUSTER NODES`, as seen by node `me`.
    pub fn nodes_text(&self, me: usize) -> String {
        let line = |(i, Node { host, port }): (usize, &Node)| {
            let (id, slots) = (id(i), self.slots(i));
            let flags = if i == me { "myself,master" } else { "master" };
            let last = slots.end - 1;
            format!(
                "{id} {host}:{port}@0 {flags} - 0 0 0 connected {}-{last}\n",
                slots.start
            )
        };
        self.nodes.iter().enumerate().map(line).collect()
    }

    pub fn info_text(&self) -> String {
        let (slots, nodes) = (SHARDS * SLOTS_PER_SHARD, self.nodes.len());
        format!(
            "cluster_enabled:1\r\ncluster_state:ok\r\ncluster_slots_assigned:{slots}\r\n\
             cluster_slots_ok:{slots}\r\ncluster_slots_pfail:0\r\ncluster_slots_fail:0\r\n\
             cluster_known_nodes:{nodes}\r\ncluster_size:{nodes}\r\n"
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

    fn map(count: usize) -> ShardMap {
        let nodes = (0..count).map(|i| format!("10.0.0.1:{}", 7000 + i).parse().unwrap());
        ShardMap::new(nodes.collect()).unwrap()
    }

    #[test]
    fn slot_ranges_match_owners_for_every_cluster_size() {
        for count in 1..=usize::from(SHARDS) {
            let map = map(count);
            let mut next = 0;
            for node in 0..count {
                let slots = map.slots(node);
                assert_eq!(slots.start, next, "no gap and no overlap");
                assert!(
                    slots
                        .clone()
                        .all(|s| map.owner(s / SLOTS_PER_SHARD) == node)
                );
                let shards = slots.len() / usize::from(SLOTS_PER_SHARD);
                assert!([map.most_shards(), map.most_shards() - 1].contains(&shards));
                next = slots.end;
            }
            assert_eq!(next, SHARDS * SLOTS_PER_SHARD);
        }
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
        assert!(ShardMap::new(vec![]).is_err());
        assert!(ShardMap::new(vec![node.clone(), node]).is_err());
    }
}
