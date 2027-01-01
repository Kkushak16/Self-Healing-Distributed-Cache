//! Runs whole clusters in one thread with a simulated network, clocks and failures.
//!
//! The nodes run the real code for leases, failover, replication and failure detection. Raft is a
//! small model here: it stores one value, the shard map, and its messages suffer the same faults.
//! Every run follows from its seed. To replay one: `SEED=123 cargo test --test simulation`.
//!
//! - After every step: no shard has two serving primaries (promise P1).
//! - At every promotion: the new primary lacks only writes from the last 3 seconds (P2, P3), and no
//!   write for which a `WAIT` got the answer 1 (P7).
//! - At the end: the cluster has recovered, its shards are spread evenly, and both copies of every
//!   shard are equal (P4).

use cache_core::cache::{Append, Cache, Have, Moment, Session};
use cache_core::control::{Answer, Grant, Leader, Renew};
use cache_core::latency::{Latency, PROBE_MS};
use cache_core::map::{Nodes, ShardMap};
use cache_core::rng::Rng;
use cache_core::slot::{shard_of, slot_of};
use cache_core::swim::{Message, Swim};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap};
use std::sync::atomic::{AtomicU64, Ordering};

const NODES: usize = 5;
const VOTERS: usize = 3;
const KEYS: u64 = 300;
/// Simulated time is in microseconds.
const MS: u64 = 1_000;
const FAULTS_END: u64 = 40_000 * MS;
/// The longest faults go on for 24 seconds after that, and then the nodes are balanced.
const END: u64 = 130_000 * MS;
/// A stuttering node runs for 50 ms, then stops for 300 ms.
const STUTTER: (u64, u64) = (350 * MS, 50 * MS);
/// Losing writes older than this breaks the contract. Clocks here run up to 4.5% wrong.
const MAX_LOSS: u64 = 3_150 * MS;

#[derive(Clone)]
enum Raft {
    Vote,
    Voted(u64, ShardMap),
    /// `round` numbers the leadership checks.
    Beat {
        round: u64,
        committed: ShardMap,
    },
    BeatSeen(u64),
    Store(ShardMap),
    Stored(u64),
}

#[derive(Clone)]
enum Mail {
    Swim(Message),
    Renew(Renew),
    Grant(Grant),
    Append(Append),
    Have(Have),
    /// When it was sent, on the sender's clock.
    Probe(u64),
    Probed(u64),
    Raft(u64, Raft),
}

#[derive(Clone)]
enum Step {
    Mail(usize, Mail),
    Tick,
    Renew,
    Replicate,
    Election,
    Heartbeat,
    // A client command, in the three parts between which a process can be suspended.
    Begin,
    Execute(Moment, Command, u64),
    Reply(Moment, u64, u64),
    /// The client waits until a copy has the write, and asks a few times.
    Wait(Box<Session>, u64, u64, u32),
    Probe,
    Ask(u64),
    /// A client has loaded a key and stores it. It also knows the newest write when it asked.
    Fill {
        k: u64,
        token: String,
        newest: Option<u64>,
    },
}

#[derive(Clone, Copy)]
enum Command {
    Get,
    Set,
    Delete,
}

enum Event {
    /// Happens only if process `run` still exists. A suspended process gets it later.
    At {
        node: usize,
        run: u64,
        step: Step,
    },
    Fault,
    Heal(u32),
    Restart(usize),
}
/// Mail goes to whatever process runs on the node by then.
const ANY: u64 = 0;

/// The volatile state of a candidate or leader. Two of three voters are a majority, so the first
/// answer is always enough.
struct Leading {
    /// `None` until the first value of this term is stored. Only then does it act as leader.
    committed: Option<ShardMap>,
    storing: Option<ShardMap>,
    round: u64,
    /// Lease requests that wait for a leadership check.
    checks: BTreeMap<u64, Renew>,
    confirmed: Vec<Renew>,
}

struct Host {
    up: bool,
    run: u64,
    paused_until: u64,
    stutters_until: u64,
    latency: Latency,
    clock_offset: u64,
    clock_rate: f64,
    cache: Cache,
    cursors: [usize; NODES],
    renewed: u64,
    swim: Swim,
    leader: Leader,
    leading: Option<Leading>,
    heard_leader: u64,
    /// The shards it served when it last did something.
    serving: u64,
    /// On disk, so a crash does not lose it: the Raft term, the stored map and the term it is from.
    term: u64,
    stored: (u64, ShardMap),
}

struct Write {
    version: u64,
    deleted: bool,
    replied: Option<u64>,
    /// A `WAIT` confirmed that a copy has it.
    copied: bool,
}

struct Sim {
    now: u64,
    order: u64,
    queue: BinaryHeap<Reverse<(u64, u64)>>,
    events: BTreeMap<u64, Event>,
    rng: Rng,
    nodes: Nodes,
    hosts: Vec<Host>,
    /// Links that lose everything now, and the fault that did it.
    cuts: Vec<(usize, usize, u32)>,
    faults: u32,
    loss_percent: u64,
    /// Messages that take up to 3 seconds.
    late_percent: u64,
    /// The writes to each key, in the order in which primaries ran them.
    history: Vec<Vec<Write>>,
    version: u64,
    /// For each shard: who served it last, in which epoch, and until when.
    served: Vec<(usize, u32, u64)>,
    promotions: u64,
    resets: u64,
    replies: u64,
    fills: u64,
    waits: u64,
}

fn key(k: u64) -> Vec<u8> {
    format!("key:{k}").into_bytes()
}

fn shard(k: u64) -> usize {
    usize::from(shard_of(slot_of(&key(k))))
}

impl Sim {
    fn new(seed: u64) -> Self {
        let list = (0..NODES).map(|i| format!("10.0.0.{i}:7000").parse().unwrap());
        let nodes = Nodes::new(list.collect()).unwrap();
        let mut rng = Rng(seed);
        let hosts = (0..NODES)
            .map(|me| Host {
                up: false,
                run: 0,
                paused_until: 0,
                stutters_until: 0,
                latency: Latency::new(NODES),
                clock_offset: rng.below(1_000_000) * MS,
                clock_rate: 0.955 + rng.below(91) as f64 / 1_000.0,
                cache: Cache::clustered(nodes.clone(), me, 1, 1 << 20, 1),
                cursors: [0; NODES],
                renewed: 0,
                swim: Swim::new(me, NODES, 0),
                leader: Leader::new(NODES),
                leading: None,
                heard_leader: 0,
                serving: 0,
                term: 0,
                stored: (0, ShardMap::empty(NODES)),
            })
            .collect();
        let mut sim = Self {
            now: 0,
            order: 0,
            queue: BinaryHeap::new(),
            events: BTreeMap::new(),
            loss_percent: rng.below(4) * 5,
            late_percent: 1 + rng.below(10),
            rng,
            nodes,
            hosts,
            cuts: Vec::new(),
            faults: 0,
            history: (0..KEYS).map(|_| Vec::new()).collect(),
            version: 0,
            served: vec![(0, 0, 0); 64],
            promotions: 0,
            resets: 0,
            replies: 0,
            fills: 0,
            waits: 0,
        };
        (0..NODES).for_each(|node| sim.start(node));
        sim.push(5_000 * MS, Event::Fault);
        sim
    }

    fn start(&mut self, node: usize) {
        let run = self.rng.number() | 1;
        let mono = self.mono(node);
        let host = &mut self.hosts[node];
        (host.up, host.run, host.paused_until) = (true, run, 0);
        let known = host.cache.map();
        host.cache = Cache::clustered(self.nodes.clone(), node, run, 1 << 20, 1);
        host.stutters_until = 0;
        host.latency = Latency::new(NODES);
        host.swim = Swim::new(node, NODES, run);
        host.leader = Leader::new(NODES);
        (host.leading, host.heard_leader) = (None, mono);
        let mut steps = vec![
            Step::Tick,
            Step::Renew,
            Step::Replicate,
            Step::Begin,
            Step::Probe,
        ];
        if node < VOTERS {
            // A voter remembers the last committed map, but not whether the last stored one was
            // committed. The old map may still name this node, with its old run.
            host.cache.apply(&known);
            steps.extend([Step::Election, Step::Heartbeat]);
        }
        for step in steps {
            let delay = self.rng.below(50 * MS);
            self.after(node, delay, step);
        }
    }

    fn push(&mut self, delay: u64, event: Event) {
        self.order += 1;
        self.queue.push(Reverse((self.now + delay, self.order)));
        self.events.insert(self.order, event);
    }

    fn after(&mut self, node: usize, delay: u64, step: Step) {
        let run = self.hosts[node].run;
        self.push(delay, Event::At { node, run, step });
    }

    /// The node's own clock, in milliseconds.
    fn mono(&self, node: usize) -> u64 {
        let host = &self.hosts[node];
        ((host.clock_offset + self.now) as f64 * host.clock_rate) as u64 / MS
    }

    fn send(&mut self, from: usize, to: usize, mail: Mail) {
        let copies = match self.rng.below(100) {
            _ if self.cuts.iter().any(|&(a, b, _)| (a, b) == (from, to)) => 0,
            n if n < self.loss_percent => 0,
            98.. => 2,
            _ => 1,
        };
        for _ in 0..copies {
            let late = self.rng.below(100) < self.late_percent;
            let delay = 100 + self.rng.below(if late { 3_000 * MS } else { 10 * MS });
            let step = Step::Mail(from, mail.clone());
            let (node, run) = (to, ANY);
            self.push(delay, Event::At { node, run, step });
        }
    }

    fn run(&mut self) {
        self.run_until(END);
        self.check_recovered();
    }

    fn run_until(&mut self, end: u64) {
        while let Some(&Reverse((time, id))) = self.queue.peek() {
            if time > end {
                break;
            }
            self.queue.pop();
            self.now = time;
            let Some(event) = self.events.remove(&id) else {
                continue;
            };
            match event {
                Event::Fault => self.fault(),
                Event::Heal(fault) => self.cuts.retain(|cut| cut.2 != fault),
                Event::Restart(node) => self.start(node),
                Event::At { node, run, step } => {
                    let host = &self.hosts[node];
                    if !host.up || run != ANY && run != host.run {
                        continue;
                    }
                    let into = time % STUTTER.0;
                    if time < host.stutters_until && into >= STUTTER.1 {
                        self.push(STUTTER.0 - into, Event::At { node, run, step });
                        continue;
                    }
                    if host.paused_until > time {
                        self.push(host.paused_until - time, Event::At { node, run, step });
                        continue;
                    }
                    self.step(node, step);
                    self.check(node);
                }
            }
        }
    }

    fn fault(&mut self) {
        if self.now > FAULTS_END {
            (self.loss_percent, self.late_percent) = (0, 0);
            return;
        }
        self.faults += 1;
        let node = self.rng.below(NODES as u64) as usize;
        // Half of the time about as long as a lease, where mistakes in the timing would show.
        let long = match self.rng.below(2) {
            0 => self.rng.below(6_000 * MS),
            _ => (1_800 + self.rng.below(1_000)) * MS,
        };
        match self.rng.below(8) {
            0 | 1 => {
                if self.hosts[node].up {
                    self.hosts[node].up = false;
                    self.push(500 * MS + long, Event::Restart(node));
                }
            }
            2 | 3 => self.hosts[node].paused_until = self.now + long,
            4 => {
                // Nobody hears this node, but it hears the others.
                for to in 0..NODES {
                    self.cuts.push((node, to, self.faults));
                }
                self.push(long, Event::Heal(self.faults));
            }
            5 => {
                // Two nodes cannot talk to each other, while both can reach the control group.
                let other = self.rng.below(NODES as u64) as usize;
                self.cuts.push((node, other, self.faults));
                self.cuts.push((other, node, self.faults));
                self.push(4 * long, Event::Heal(self.faults));
            }
            6 => self.hosts[node].stutters_until = self.now + 4 * long,
            _ => {
                let side = self.rng.below(1 << NODES);
                for (a, b) in (0..NODES).flat_map(|a| (0..NODES).map(move |b| (a, b))) {
                    if ((side >> a) ^ (side >> b)) & 1 == 1 {
                        self.cuts.push((a, b, self.faults));
                    }
                }
                self.push(long, Event::Heal(self.faults));
            }
        }
        let next = self.rng.below(5_000 * MS);
        self.push(next, Event::Fault);
    }

    fn step(&mut self, node: usize, step: Step) {
        let mono = self.mono(node);
        match step {
            Step::Mail(from, mail) => self.receive(node, from, mail),
            Step::Tick => {
                let mut out = Vec::new();
                self.hosts[node].swim.tick(mono, &mut out);
                self.send_swim(node, out);
                self.plan(node);
                self.after(node, 50 * MS, Step::Tick);
            }
            Step::Renew => {
                let host = &mut self.hosts[node];
                if mono - host.renewed >= host.cache.renew_delay() {
                    host.renewed = mono;
                    let renew = host
                        .cache
                        .renewal(mono, host.swim.failed(), host.latency.slow());
                    for voter in 0..VOTERS {
                        self.send(node, voter, Mail::Renew(renew.clone()));
                    }
                }
                self.after(node, 50 * MS, Step::Renew);
            }
            Step::Replicate => {
                for to in 0..NODES {
                    let host = &mut self.hosts[node];
                    for append in host.cache.changes_for(to, &mut host.cursors[to]) {
                        self.send(node, to, Mail::Append(append));
                    }
                }
                self.after(node, 20 * MS, Step::Replicate);
            }
            Step::Election => {
                if !self.leads(node) && mono - self.hosts[node].heard_leader > 500 {
                    self.hosts[node].term += 1;
                    self.hosts[node].leading = None;
                    self.tell_voters(node, &Raft::Vote);
                }
                let delay = 500 * MS + self.rng.below(500 * MS);
                self.after(node, delay, Step::Election);
            }
            Step::Heartbeat => {
                self.beat(node, None);
                let leading = self.hosts[node].leading.as_ref();
                if let Some(map) = leading.and_then(|leading| leading.storing.clone()) {
                    self.tell_voters(node, &Raft::Store(map));
                }
                self.after(node, 100 * MS, Step::Heartbeat);
            }
            Step::Begin => {
                let moment = self.hosts[node].cache.begin(self.now / MS, mono);
                let command = match self.rng.below(10) {
                    0..3 => Command::Get,
                    3..9 => Command::Set,
                    _ => Command::Delete,
                };
                let (k, delay) = (self.rng.below(KEYS), self.rng.below(MS));
                self.after(node, delay, Step::Execute(moment, command, k));
                if self.rng.below(8) == 0 {
                    self.after(node, 0, Step::Ask(k));
                }
                let next = self.rng.below(4 * MS);
                self.after(node, next, Step::Begin);
            }
            Step::Execute(moment, command, k) => {
                let mut session = Box::<Session>::default();
                if let Some(version) = self.execute(node, &mut session, &moment, command, k) {
                    if version % 4 == 0 {
                        let wait: [&[u8]; 3] = [b"WAIT", b"1", b"0"];
                        let cache = &self.hosts[node].cache;
                        cache.execute_in(&mut session, &wait, &moment, &mut Vec::new());
                        self.after(node, 0, Step::Wait(session, k, version, 40));
                    }
                    let delay = self.rng.below(MS);
                    self.after(node, delay, Step::Reply(moment, k, version));
                }
            }
            Step::Probe => {
                for to in (0..NODES).filter(|&to| to != node) {
                    self.send(node, to, Mail::Probe(mono));
                }
                self.after(node, PROBE_MS * MS, Step::Probe);
            }
            Step::Ask(k) => {
                let moment = self.hosts[node].cache.begin(self.now / MS, mono);
                let mut out = Vec::new();
                let cache = &self.hosts[node].cache;
                cache.execute(&[b"FILL.GET", &key(k)], &moment, &mut out);
                let reply = String::from_utf8(out).unwrap();
                if self.is_current(node, k)
                    && let Some(token) = reply.strip_prefix("*2\r\n$4\r\nLOAD\r\n")
                {
                    let token = token.split("\r\n").nth(1).unwrap().to_string();
                    let newest = self.history[k as usize].last().map(|write| write.version);
                    // Some loads take longer than the token lasts.
                    let slow = self.rng.below(4) == 0;
                    let delay = self.rng.below(if slow { 12_000 * MS } else { 50 * MS });
                    // The client may have to ask another node by then.
                    for to in 0..NODES {
                        let (token, run) = (token.clone(), ANY);
                        let step = Step::Fill { k, token, newest };
                        self.push(
                            delay,
                            Event::At {
                                node: to,
                                run,
                                step,
                            },
                        );
                    }
                }
            }
            Step::Fill { k, token, newest } => {
                self.version += 1;
                let moment = self.hosts[node].cache.begin(self.now / MS, mono);
                let (value, mut out) = (self.version.to_string(), Vec::new());
                let command: [&[u8]; 4] =
                    [b"FILL.SET", &key(k), token.as_bytes(), value.as_bytes()];
                self.hosts[node].cache.execute(&command, &moment, &mut out);
                if self.is_current(node, k) && out == b"+OK\r\n" {
                    let writes = &mut self.history[k as usize];
                    let now = writes.last().map(|write| write.version);
                    assert_eq!(now, newest, "{} µs: key {k}: an outdated fill", self.now);
                    writes.push(Write {
                        version: self.version,
                        deleted: false,
                        replied: None,
                        copied: false,
                    });
                    self.fills += 1;
                }
            }
            Step::Wait(mut session, k, version, tries) => {
                let cache = &self.hosts[node].cache;
                let now = cache.begin(self.now / MS, mono);
                let mut out = Vec::new();
                if !cache.answer_wait(&mut session, &now, tries == 0, &mut out) {
                    self.after(node, 20 * MS, Step::Wait(session, k, version, tries - 1));
                } else if out == b":1\r\n" {
                    let mut writes = self.history[k as usize].iter_mut();
                    let write = writes.find(|write| write.version == version);
                    write.expect("a lost write is called copied").copied = true;
                    self.waits += 1;
                }
            }
            Step::Reply(moment, k, version) => {
                if Cache::still_valid(&moment, mono) {
                    let mut writes = self.history[k as usize].iter_mut();
                    let write = writes.find(|write| write.version == version);
                    let write = write.expect("a write is confirmed after a new primary lost it");
                    write.replied = Some(self.now);
                    self.replies += 1;
                }
            }
        }
    }

    /// A process that was suspended may still act on a shard that has a new primary. That must stay
    /// without effect: the reply is dropped, and so is its copy.
    fn is_current(&self, node: usize, k: u64) -> bool {
        let (owner, epoch, _) = self.served[shard(k)];
        owner == node && self.hosts[node].cache.map().shards[shard(k)].epoch == epoch
    }

    /// Returns the version of a write that was carried out.
    fn execute(
        &mut self,
        node: usize,
        session: &mut Session,
        at: &Moment,
        command: Command,
        k: u64,
    ) -> Option<u64> {
        self.version += 1;
        let (key, value, mut out) = (key(k), self.version.to_string(), Vec::new());
        let cache = &self.hosts[node].cache;
        match command {
            Command::Get => cache.execute(&[b"GET", &key], at, &mut out),
            Command::Set => {
                cache.execute_in(session, &[b"SET", &key, value.as_bytes()], at, &mut out);
            }
            Command::Delete => cache.execute_in(session, &[b"DEL", &key], at, &mut out),
        }
        if out.starts_with(b"-") || !self.is_current(node, k) {
            return Cache::still_valid(at, self.mono(node))
                .then_some(self.version)
                .filter(|_| !out.starts_with(b"-") && !matches!(command, Command::Get));
        }
        let writes = &mut self.history[k as usize];
        let deleted = match command {
            Command::Get => {
                let latest = writes.last().filter(|write| !write.deleted);
                let expected = latest.map(|write| write.version.to_string());
                let expected =
                    expected.map_or("$-1\r\n".into(), |v| format!("${}\r\n{v}\r\n", v.len()));
                assert_eq!(String::from_utf8(out).unwrap(), expected, "key {k}");
                return None;
            }
            Command::Set => false,
            Command::Delete => true,
        };
        writes.push(Write {
            version: self.version,
            deleted,
            replied: None,
            copied: false,
        });
        Some(self.version)
    }

    fn send_swim(&mut self, from: usize, out: Vec<(usize, Message)>) {
        for (to, message) in out {
            self.send(from, to, Mail::Swim(message));
        }
    }

    fn receive(&mut self, node: usize, from: usize, mail: Mail) {
        let mono = self.mono(node);
        match mail {
            Mail::Swim(message) => {
                let mut out = Vec::new();
                self.hosts[node].swim.receive(mono, &message, &mut out);
                self.send_swim(node, out);
            }
            Mail::Append(append) => {
                if let Some(have) = self.hosts[node].cache.replicate(&append) {
                    self.send(node, from, Mail::Have(have));
                }
            }
            Mail::Have(have) => self.hosts[node].cache.confirmed(&have),
            Mail::Probe(sent) => self.send(node, from, Mail::Probed(sent)),
            Mail::Probed(sent) => self.hosts[node].latency.record(from, mono - sent),
            Mail::Grant(grant) => self.hosts[node].cache.grant(&grant),
            Mail::Renew(renew) => self.beat(node, Some(renew)),
            Mail::Raft(term, message) => self.raft(node, from, term, message),
        }
    }

    // The Raft model.

    fn leads(&self, node: usize) -> bool {
        let leading = self.hosts[node].leading.as_ref();
        leading.is_some_and(|leading| leading.committed.is_some())
    }

    fn tell_voters(&mut self, from: usize, message: &Raft) {
        let term = self.hosts[from].term;
        for to in (0..VOTERS).filter(|&to| to != from) {
            self.send(from, to, Mail::Raft(term, message.clone()));
        }
    }

    /// A heartbeat, which also checks for a lease request that this node still leads.
    fn beat(&mut self, node: usize, check: Option<Renew>) {
        if let Some(leading) = &mut self.hosts[node].leading
            && let Some(committed) = leading.committed.clone()
        {
            leading.round += 1;
            let round = leading.round;
            leading.checks.extend(check.map(|renew| (round, renew)));
            self.tell_voters(node, &Raft::Beat { round, committed });
        }
    }

    fn store(&mut self, node: usize, map: ShardMap) {
        let host = &mut self.hosts[node];
        host.stored = (host.term, map.clone());
        host.leading.as_mut().unwrap().storing = Some(map.clone());
        self.tell_voters(node, &Raft::Store(map));
    }

    fn raft(&mut self, node: usize, from: usize, term: u64, message: Raft) {
        let mono = self.mono(node);
        let host = &mut self.hosts[node];
        let newer = term > host.term;
        if newer {
            (host.term, host.leading) = (term, None);
        }
        if term < host.term {
            return;
        }
        let answer = match message {
            Raft::Vote if newer => {
                host.heard_leader = mono;
                Raft::Voted(host.stored.0, host.stored.1.clone())
            }
            Raft::Vote => return,
            Raft::Beat { round, committed } => {
                host.heard_leader = mono;
                host.cache.apply(&committed);
                Raft::BeatSeen(round)
            }
            Raft::Store(map) => {
                host.heard_leader = mono;
                if (host.stored.0, host.stored.1.version) < (term, map.version) {
                    host.stored = (term, map.clone());
                }
                Raft::Stored(map.version)
            }
            Raft::Voted(their_term, theirs) => {
                if host.leading.is_none() {
                    host.leading = Some(Leading {
                        committed: None,
                        storing: None,
                        round: 0,
                        checks: BTreeMap::new(),
                        confirmed: Vec::new(),
                    });
                    let mine = (host.stored.0, host.stored.1.version);
                    let newest = if (their_term, theirs.version) > mine {
                        theirs
                    } else {
                        host.stored.1.clone()
                    };
                    // Like the first entry of a Raft term: it commits what came before.
                    self.store(node, newest);
                }
                return;
            }
            Raft::BeatSeen(round) => {
                if let Some(leading) = &mut host.leading
                    && let Some(renew) = leading.checks.remove(&round)
                {
                    leading.confirmed.push(renew);
                    self.answer_renewals(node);
                }
                return;
            }
            Raft::Stored(version) => {
                if let Some(leading) = &mut host.leading
                    && let Some(map) = leading.storing.take_if(|map| map.version == version)
                {
                    host.cache.apply(&map);
                    leading.committed = Some(map);
                    host.leader.finished(term);
                    host.leader.enter(term, mono);
                    self.answer_renewals(node);
                }
                return;
            }
        };
        self.send(node, from, Mail::Raft(term, answer));
    }

    /// Answers the lease requests for which a majority has confirmed the leader.
    fn answer_renewals(&mut self, node: usize) {
        let mono = self.mono(node);
        let leading = self.hosts[node].leading.as_mut().unwrap();
        let Some(map) = leading.committed.clone() else {
            return;
        };
        for renew in std::mem::take(&mut leading.confirmed) {
            let answer = self.hosts[node].leader.renew(&map, mono, &renew);
            if matches!(answer, Answer::Propose(_) | Answer::Wait) {
                let leading = self.hosts[node].leading.as_mut().unwrap();
                leading.confirmed.push(renew.clone());
            }
            match answer {
                Answer::Grant(grant) => self.send(node, renew.node, Mail::Grant(grant)),
                Answer::Propose(next) => self.store(node, next),
                Answer::Wait | Answer::Refuse => {}
            }
        }
    }

    fn plan(&mut self, node: usize) {
        let mono = self.mono(node);
        let host = &mut self.hosts[node];
        let map = host.leading.as_ref().and_then(|l| l.committed.as_ref());
        if let Some(next) = map.and_then(|map| host.leader.plan(map, mono)) {
            self.store(node, next);
        }
    }

    // The checks.

    /// Called after a node did something. Without that, a node can only stop serving.
    fn check(&mut self, node: usize) {
        let serving = self.serving(node);
        self.hosts[node].serving = serving;
        for other in (0..NODES).filter(|&other| other != node) {
            if self.hosts[other].serving & serving != 0 {
                let both = self.serving(other) & serving;
                assert_eq!(both, 0, "{} µs: two primaries", self.now);
            }
        }
        let map = self.hosts[node].cache.map();
        for shard in (0..64).filter(|shard| (serving >> shard) & 1 == 1) {
            let (owner, epoch, until) = self.served[shard];
            let new = &map.shards[shard];
            assert!(new.epoch >= epoch, "{} µs: an old epoch is back", self.now);
            if (node, new.epoch) != (owner, epoch) {
                // It may have restarted empty on a node that failed before it served.
                self.check_new_primary(node, shard, new.born > epoch, until);
            }
            self.served[shard] = (node, new.epoch, self.now);
        }
    }

    fn serving(&self, node: usize) -> u64 {
        let host = &self.hosts[node];
        if host.up {
            host.cache.serving(self.mono(node))
        } else {
            0
        }
    }

    fn check_new_primary(&mut self, node: usize, moved: usize, empty: bool, old_until: u64) {
        if empty {
            self.resets += 1;
        } else {
            self.promotions += 1;
        }
        for k in (0..KEYS).filter(|&k| shard(k) == moved) {
            let found = self.hosts[node].cache.peek(&key(k));
            let found: Option<u64> = found.map(|v| String::from_utf8(v).unwrap().parse().unwrap());
            let writes = &mut self.history[k as usize];
            if empty {
                assert_eq!(found, None);
                writes.clear();
                continue;
            }
            let old = |w: &Write| w.replied.is_some_and(|at| at + MAX_LOSS < old_until);
            if let Some(needed) = writes.iter().rfind(|w| w.copied || old(w)) {
                let kept = match found {
                    Some(version) => version >= needed.version,
                    None => writes
                        .iter()
                        .any(|w| w.deleted && w.version >= needed.version),
                };
                let (now, lost) = (self.now, needed.version);
                assert!(kept, "{now} µs: key {k} lost {lost}, has {found:?}");
            }
            writes.retain(|w| Some(w.version) == found);
            assert_eq!(writes.len(), usize::from(found.is_some()), "unknown value");
        }
    }

    fn check_recovered(&self) {
        let mut served = 0;
        for (node, host) in self.hosts.iter().enumerate() {
            assert_eq!(host.cache.map(), self.hosts[0].cache.map(), "maps differ");
            assert_eq!(host.swim.failed(), [], "node {node} suspects others");
            host.cache.check();
            served |= self.serving(node);
        }
        assert_eq!(served, u64::MAX, "shards without a primary");

        let map = self.hosts[0].cache.map();
        // Sends what is still on its way.
        for from in 0..NODES {
            for to in 0..NODES {
                let (source, target) = (&self.hosts[from].cache, &self.hosts[to].cache);
                for append in std::iter::from_fn(|| source.changes_for(to, &mut 0).pop()) {
                    source.confirmed(&target.replicate(&append).unwrap());
                }
            }
        }
        let mut primaries = [0; NODES];
        for (i, shard) in map.shards.iter().enumerate() {
            let (primary, replica) = (shard.primary.unwrap(), shard.replica.unwrap());
            assert!(replica.ready && !shard.moving, "shard {i} has not healed");
            let (primary_copy, copy) =
                (&self.hosts[primary].cache, &self.hosts[replica.node].cache);
            assert!(
                primary_copy.same_copy(copy, i),
                "shard {i}: the copies differ"
            );
            primaries[primary] += 1;
        }
        let spread = primaries.iter().max().unwrap() - primaries.iter().min().unwrap();
        assert!(spread <= 2, "uneven: {primaries:?}");
    }
}

#[test]
fn faults_never_break_a_promise() {
    let number = |name: &str| std::env::var(name).ok().map(|v| v.parse::<u64>().unwrap());
    let seeds = match number("SEED") {
        Some(seed) => seed..seed + 1,
        None => 0..number("SEEDS").unwrap_or(32),
    };
    let next = AtomicU64::new(seeds.start);
    let totals = [const { AtomicU64::new(0) }; 5];
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get().min(8));
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, Ordering::Relaxed);
                    if seed >= seeds.end {
                        return;
                    }
                    let mut sim = Sim::new(seed);
                    let run = std::panic::AssertUnwindSafe(|| sim.run());
                    if std::panic::catch_unwind(run).is_err() {
                        panic!("failed with SEED={seed}");
                    }
                    let counts = [
                        sim.promotions,
                        sim.resets,
                        sim.replies,
                        sim.fills,
                        sim.waits,
                    ];
                    for (total, count) in totals.iter().zip(counts) {
                        total.fetch_add(count, Ordering::Relaxed);
                    }
                }
            });
        }
    });
    let [promotions, resets, replies, fills, waits] = totals.map(AtomicU64::into_inner);
    println!(
        "{promotions} promotions, {resets} empty starts, {replies} confirmed writes, {fills} fills, {waits} waits"
    );
    // Without failovers that carry data, the checks above would mean little.
    assert!(promotions.min(fills).min(waits) > seeds.end - seeds.start);
}

/// Without other faults, a slow node loses all its shards, no write is lost, and later it gets
/// shards again.
#[test]
fn a_slow_node_hands_over_everything() {
    for slow in 0..NODES {
        let mut sim = Sim::new(slow as u64);
        // Late messages would sometimes look like slow nodes.
        (sim.loss_percent, sim.late_percent) = (0, 0);
        sim.events.retain(|_, event| !matches!(event, Event::Fault));
        sim.run_until(5_000 * MS);
        sim.hosts[slow].stutters_until = 25_000 * MS;
        sim.run_until(15_000 * MS);
        for (node, host) in sim.hosts.iter().enumerate() {
            let used = host
                .cache
                .map()
                .shards
                .iter()
                .any(|shard| shard.primary == Some(slow));
            assert!(
                !used,
                "node {node} thinks that slow node {slow} still has shards"
            );
        }
        sim.run_until(END);
        sim.check_recovered();
        assert_eq!(sim.resets, 64, "only the first placement starts empty");
    }
}
