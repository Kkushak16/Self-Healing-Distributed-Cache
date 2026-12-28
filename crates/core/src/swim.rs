//! SWIM failure detection: nodes probe each other at random and spread what they learn.
//!
//! It never decides who serves a shard. It only tells the control leader which nodes look dead.

use crate::rng::Rng;
use serde::{Deserialize, Serialize};

const PERIOD_MS: u64 = 500;
const ACK_MS: u64 = 200;
const SUSPECT_MS: u64 = 2_000;
const HELPERS: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Health {
    Alive,
    Suspect,
    Dead,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    pub from: usize,
    pub kind: Kind,
    /// What the sender believes about every node.
    // shortcut: the whole list goes in every message, which is about 130 bytes for 64 nodes; send
    // only recent changes if clusters grow beyond that.
    pub members: Vec<(u32, Health)>,
}

/// `origin` is the node that wants to know, which differs from the sender when a helper asks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kind {
    Ping { seq: u64, origin: usize },
    Ack { seq: u64, origin: usize },
    PleasePing { seq: u64, target: usize },
}

struct Member {
    /// Only the member itself raises this, to prove that news of its death is outdated.
    incarnation: u32,
    health: Health,
    since: u64,
}

struct Probe {
    target: usize,
    seq: u64,
    sent: u64,
    asked_helpers: bool,
}

pub struct Swim {
    me: usize,
    members: Vec<Member>,
    /// The nodes still to be probed in this round.
    round: Vec<usize>,
    probe: Option<Probe>,
    next_probe: u64,
    seq: u64,
    rng: Rng,
}

impl Swim {
    pub fn new(me: usize, nodes: usize, seed: u64) -> Self {
        let member = |_| Member {
            incarnation: 0,
            health: Health::Alive,
            since: 0,
        };
        Self {
            me,
            members: (0..nodes).map(member).collect(),
            round: Vec::new(),
            probe: None,
            next_probe: 0,
            // Acks for a process that ran on this address before must not match.
            seq: seed,
            rng: Rng(seed),
        }
    }

    /// The nodes that look dead.
    pub fn failed(&self) -> Vec<usize> {
        let dead = |&i: &usize| i != self.me && self.members[i].health == Health::Dead;
        (0..self.members.len()).filter(dead).collect()
    }

    /// Call this at least every 100 ms. Adds messages to send, with their receiver.
    pub fn tick(&mut self, now: u64, out: &mut Vec<(usize, Message)>) {
        for member in &mut self.members {
            if member.health == Health::Suspect && now - member.since >= SUSPECT_MS {
                (member.health, member.since) = (Health::Dead, now);
            }
        }
        if let Some(probe) = &mut self.probe
            && !probe.asked_helpers
            && now - probe.sent >= ACK_MS
        {
            probe.asked_helpers = true;
            let (target, seq) = (probe.target, probe.seq);
            let mut helpers: Vec<usize> = (0..self.members.len())
                .filter(|&i| i != self.me && i != target)
                .collect();
            self.rng.shuffle(&mut helpers);
            for helper in helpers.into_iter().take(HELPERS) {
                out.push((helper, self.message(Kind::PleasePing { seq, target })));
            }
        }
        if now < self.next_probe {
            return;
        }
        self.next_probe = now + PERIOD_MS;
        if let Some(Probe { target, .. }) = self.probe.take() {
            let incarnation = self.members[target].incarnation;
            self.learn(target, incarnation, Health::Suspect, now);
        }
        if self.round.is_empty() {
            self.round = (0..self.members.len()).filter(|&i| i != self.me).collect();
            self.rng.shuffle(&mut self.round);
        }
        // Dead nodes are probed too, so that they can come back.
        if let Some(target) = self.round.pop() {
            self.seq = self.seq.wrapping_add(1);
            let seq = self.seq;
            self.probe = Some(Probe {
                target,
                seq,
                sent: now,
                asked_helpers: false,
            });
            let origin = self.me;
            out.push((target, self.message(Kind::Ping { seq, origin })));
        }
    }

    pub fn receive(&mut self, now: u64, message: &Message, out: &mut Vec<(usize, Message)>) {
        let nodes = self.members.len();
        let (Kind::Ping { origin: other, .. }
        | Kind::Ack { origin: other, .. }
        | Kind::PleasePing { target: other, .. }) = message.kind;
        if message.members.len() != nodes || message.from >= nodes || other >= nodes {
            return;
        }
        for (node, &(incarnation, health)) in message.members.iter().enumerate() {
            self.learn(node, incarnation, health, now);
        }
        match message.kind {
            Kind::Ping { seq, origin } => {
                out.push((message.from, self.message(Kind::Ack { seq, origin })));
            }
            Kind::PleasePing { seq, target } => {
                let origin = message.from;
                out.push((target, self.message(Kind::Ping { seq, origin })));
            }
            Kind::Ack { seq, origin } if origin == self.me => {
                if self.probe.as_ref().is_some_and(|probe| probe.seq == seq) {
                    self.probe = None;
                }
            }
            Kind::Ack { seq, origin } => {
                out.push((origin, self.message(Kind::Ack { seq, origin })));
            }
        }
    }

    /// Newer incarnations win. Within one incarnation, worse news wins.
    fn learn(&mut self, node: usize, incarnation: u32, health: Health, now: u64) {
        let member = &mut self.members[node];
        if (incarnation, health) <= (member.incarnation, member.health) {
            return;
        }
        if node == self.me {
            member.incarnation = incarnation.saturating_add(1);
            return;
        }
        if health != member.health {
            member.since = now;
        }
        (member.incarnation, member.health) = (incarnation, health);
    }

    fn message(&self, kind: Kind) -> Message {
        let believed = self.members.iter().map(|m| (m.incarnation, m.health));
        Message {
            from: self.me,
            kind,
            members: believed.collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs five nodes. `cut` says which direct links lose every message.
    struct Net {
        nodes: Vec<Swim>,
        now: u64,
    }

    impl Net {
        fn new() -> Self {
            let nodes = (0..5).map(|i| Swim::new(i, 5, i as u64 * 1_000)).collect();
            Self { nodes, now: 0 }
        }

        fn run(&mut self, ms: u64, cut: impl Fn(usize, usize) -> bool) {
            for _ in 0..ms / 50 {
                self.now += 50;
                let mut mail = Vec::new();
                for node in &mut self.nodes {
                    node.tick(self.now, &mut mail);
                }
                while let Some((to, message)) = mail.pop() {
                    if !cut(message.from, to) {
                        self.nodes[to].receive(self.now, &message, &mut mail);
                    }
                }
            }
        }

        fn failed(&self, node: usize) -> Vec<usize> {
            self.nodes[node].failed()
        }
    }

    #[test]
    fn a_dead_node_is_found_by_all_and_can_come_back() {
        let mut net = Net::new();
        net.run(5_000, |_, _| false);
        assert!((0..5).all(|i| net.failed(i).is_empty()));
        net.run(8_000, |from, to| from == 3 || to == 3);
        assert!([0, 1, 2, 4].iter().all(|&i| net.failed(i) == [3]));
        net.nodes[3] = Swim::new(3, 5, 77);
        net.run(8_000, |_, _| false);
        assert!((0..5).all(|i| net.failed(i).is_empty()));
    }

    #[test]
    fn one_broken_link_does_not_make_a_node_look_dead() {
        let mut net = Net::new();
        for _ in 0..200 {
            net.run(500, |from, to| (from, to) == (0, 3) || (from, to) == (3, 0));
            assert!((0..5).all(|i| net.failed(i).is_empty()), "at {}", net.now);
        }
    }

    #[test]
    fn malformed_messages_are_ignored() {
        let mut node = Swim::new(0, 3, 1);
        let good = Swim::new(1, 3, 1).message(Kind::Ping { seq: 1, origin: 1 });
        let mut out = Vec::new();
        for bad in [
            Message {
                from: 9,
                ..good.clone()
            },
            Message {
                members: vec![],
                ..good.clone()
            },
            Message {
                kind: Kind::PleasePing { seq: 1, target: 9 },
                ..good.clone()
            },
        ] {
            node.receive(0, &bad, &mut out);
        }
        assert!(out.is_empty());
        node.receive(0, &good, &mut out);
        assert_eq!(out.len(), 1);
    }
}
