//! The tasks that make a node part of a cluster.

use crate::clock::mono;
use crate::peer::{self, Link, Reply, Request, VERSION};
use crate::raft::{self, Proposal, Raft, Store, VOTERS};
use cache_core::cache::Cache;
use cache_core::control::{Answer, Grant, HURRY_MS, Leader, RENEW_MS, Renew};
use cache_core::latency::{Latency, PROBE_MS};
use cache_core::map::{Nodes, PEER_PORT_OFFSET};
use cache_core::swim::{Message, Swim};
use openraft::async_runtime::WatchReceiver;
use openraft::raft::ReadPolicy;
use std::io::{self, Error};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::Notify;
use tokio::sync::futures::Notified;
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};

const fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// Wakes the tasks that send changes to replicas, and the clients that wait for them.
#[derive(Default)]
pub struct Replicators {
    nodes: Vec<Notify>,
    confirmed: Notify,
}

impl Replicators {
    pub fn wake(&self) {
        self.nodes.iter().for_each(Notify::notify_one);
    }

    /// Ends when a replica confirms something after this was called.
    pub fn confirmed(&self) -> Notified<'_> {
        self.confirmed.notified()
    }
}

/// Starts all tasks and returns. `host` and `port` are where clients connect.
pub async fn join(
    cache: Arc<Cache>,
    nodes: Nodes,
    me: usize,
    (host, port): (&str, u16),
    directory: &Path,
    seed: u64,
) -> io::Result<Arc<Replicators>> {
    let address = (host, port + PEER_PORT_OFFSET);
    let listener = TcpListener::bind(address).await?;
    let socket = UdpSocket::bind(address).await?;

    let control = if me < VOTERS {
        let store = Store::open(directory, Arc::clone(&cache))?;
        let control = Arc::new(Control {
            raft: raft::start(me, &nodes, store.clone()).await?,
            store,
            leader: Mutex::new(Leader::new(nodes.count())),
        });
        tokio::spawn(plan(Arc::clone(&control)));
        Some(control)
    } else {
        None
    };
    tokio::spawn(accept(listener, Arc::clone(&cache), control));

    let swim = Arc::new(Mutex::new(Swim::new(me, nodes.count(), seed)));
    tokio::spawn(gossip(socket, nodes.clone(), Arc::clone(&swim)));
    let latency = Arc::new(Mutex::new(Latency::new(nodes.count())));
    for voter in 0..VOTERS {
        let link = Link::new(nodes.get(voter));
        let (swim, latency) = (Arc::clone(&swim), Arc::clone(&latency));
        tokio::spawn(renew(Arc::clone(&cache), swim, latency, link));
    }
    let replicators = Arc::new(Replicators {
        nodes: (0..nodes.count()).map(|_| Notify::new()).collect(),
        confirmed: Notify::new(),
    });
    for node in (0..nodes.count()).filter(|&node| node != me) {
        let link = Link::new(nodes.get(node));
        tokio::spawn(replicate(
            Arc::clone(&cache),
            Arc::clone(&replicators),
            node,
            link,
        ));
        // Not the same connection: a large batch of changes would make a healthy node look slow.
        let link = Link::new(nodes.get(node));
        tokio::spawn(probe(Arc::clone(&latency), node, link));
    }
    Ok(replicators)
}

async fn accept(listener: TcpListener, cache: Arc<Cache>, control: Option<Arc<Control>>) {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                let (cache, control) = (Arc::clone(&cache), control.clone());
                tokio::spawn(async move {
                    // An error only means that this connection is over. The other side reconnects.
                    let _ = serve_peer(stream, &cache, control.as_ref()).await;
                });
            }
            Err(error) => {
                eprintln!("accept from peer failed: {error}");
                sleep(ms(50)).await;
            }
        }
    }
}

async fn serve_peer(
    mut stream: TcpStream,
    cache: &Cache,
    control: Option<&Arc<Control>>,
) -> io::Result<()> {
    stream.set_nodelay(true)?;
    loop {
        let reply = match (peer::read(&mut stream).await?, control) {
            (Request::Append(batch), _) => Reply::Have(
                batch
                    .iter()
                    .filter_map(|append| cache.replicate(append))
                    .collect(),
            ),
            (Request::Renew(request), Some(control)) => Reply::Grant(control.renew(request).await),
            (Request::Raft(request), Some(control)) => {
                let reply = raft::handle(&control.raft, request).await;
                reply.map_or(Reply::Failed, Reply::Raft)
            }
            (Request::Probe, _) => {
                // Takes the lock of every shard, as commands do.
                cache.serving(mono());
                Reply::Probed
            }
            (Request::Renew(_) | Request::Raft(_), None) => Reply::Failed,
        };
        peer::write(&mut stream, &reply).await?;
    }
}

/// Keeps asking one voter for a lease. Only the leader grants it.
async fn renew(
    cache: Arc<Cache>,
    swim: Arc<Mutex<Swim>>,
    latency: Arc<Mutex<Latency>>,
    mut link: Link,
) {
    let mut last = 0;
    loop {
        // Short sleeps, because a new map can make the next request urgent.
        while mono() < last + cache.renew_delay() {
            sleep(ms(HURRY_MS / 2)).await;
        }
        last = mono();
        let failed = swim.lock().expect("a panic stops the node").failed();
        let slow = latency.lock().expect("a panic stops the node").slow();
        let request = Request::Renew(cache.renewal(mono(), failed, slow));
        if let Ok(Reply::Grant(Some(grant))) = link.call(&request, ms(RENEW_MS)).await {
            cache.grant(&grant);
        }
    }
}

/// Measures how long one node takes to answer.
async fn probe(latency: Arc<Mutex<Latency>>, node: usize, mut link: Link) {
    loop {
        sleep(ms(PROBE_MS)).await;
        let sent = mono();
        let reply = link.call(&Request::Probe, ms(1_000)).await;
        let took = mono() - sent;
        let mut latency = latency.lock().expect("a panic stops the node");
        match reply {
            Err(error) if error.kind() != io::ErrorKind::TimedOut => latency.forget(node),
            _ => latency.record(node, took),
        }
    }
}

/// Sends changes to one node, one batch at a time.
async fn replicate(cache: Arc<Cache>, wake: Arc<Replicators>, node: usize, mut link: Link) {
    let mut cursor = 0;
    loop {
        let batch = cache.changes_for(node, &mut cursor);
        if batch.is_empty() {
            // The time limit also finds replicas that were assigned since.
            let _ = timeout(ms(100), wake.nodes[node].notified()).await;
            continue;
        }
        let sent = batch.len();
        let confirmed = match link.call(&Request::Append(batch), ms(2_000)).await {
            Ok(Reply::Have(confirmed)) => confirmed,
            _ => Vec::new(),
        };
        confirmed.iter().for_each(|have| cache.confirmed(have));
        wake.confirmed.notify_waiters();
        if confirmed.len() < sent {
            sleep(ms(50)).await;
        }
    }
}

async fn gossip(socket: UdpSocket, nodes: Nodes, swim: Arc<Mutex<Swim>>) {
    let mut timer = interval(ms(50));
    timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut buffer = [0; 2_048];
    loop {
        let mut out = Vec::new();
        tokio::select! {
            _ = timer.tick() => swim.lock().expect("a panic stops the node").tick(mono(), &mut out),
            Ok((len, _)) = socket.recv_from(&mut buffer) => {
                if let Some((&VERSION, message)) = buffer[..len].split_first()
                    && let Ok(message) = postcard::from_bytes::<Message>(message)
                {
                    let mut swim = swim.lock().expect("a panic stops the node");
                    swim.receive(mono(), &message, &mut out);
                }
            }
        }
        for (to, message) in out {
            let bytes = postcard::to_extend(&message, vec![VERSION]).expect("a plain message");
            // A lost message is what this protocol is made for.
            let _ = socket.send_to(&bytes, peer::address(nodes.get(to))).await;
        }
    }
}

/// The part of a voter that acts while it leads the control group.
struct Control {
    raft: Raft,
    store: Store,
    leader: Mutex<Leader>,
}

impl Control {
    /// Runs `action` as the leader of the current term, if this node leads.
    fn lead<T>(&self, action: impl FnOnce(&mut Leader, u64) -> T) -> Option<(u64, T)> {
        let term = {
            let metrics = self.raft.metrics();
            let metrics = metrics.borrow_watched();
            metrics.state.is_leader().then_some(metrics.current_term)?
        };
        let mut leader = self.leader.lock().expect("a panic stops the node");
        let now = mono();
        leader.enter(term, now);
        Some((term, action(&mut leader, now)))
    }

    async fn renew(self: &Arc<Self>, request: Renew) -> Option<Grant> {
        self.lead(|_, _| ())?;
        // Asks a majority whether this node still leads, after the request arrived.
        self.raft
            .ensure_linearizable(ReadPolicy::ReadIndex)
            .await
            .ok()?;
        for _ in 0..(RENEW_MS / 5) {
            let (term, answer) =
                self.lead(|leader, now| leader.renew(&self.store.map(), now, &request))?;
            match answer {
                Answer::Grant(grant) => return Some(grant),
                Answer::Refuse => return None,
                Answer::Wait => sleep(ms(5)).await,
                Answer::Propose(map) => self.commit(Proposal { term, map }).await,
            }
        }
        None
    }

    /// Returns when the outcome is known. Until then, or until another term, nobody gets a lease.
    async fn commit(self: &Arc<Self>, proposal: Proposal) {
        let control = Arc::clone(self);
        // Runs on even if the caller goes away.
        let commit = tokio::spawn(async move {
            let term = proposal.term;
            let _ = control.raft.client_write(proposal).await;
            control
                .leader
                .lock()
                .expect("a panic stops the node")
                .finished(term);
        });
        let _ = commit.await;
    }
}

/// Looks for nodes that came or went.
async fn plan(control: Arc<Control>) {
    loop {
        sleep(ms(100)).await;
        if let Err(error) = &control.raft.metrics().borrow_watched().running_state {
            // Without a working log this node must not vote.
            eprintln!("the control group stopped: {error}");
            std::process::exit(1);
        }
        let next = control.lead(|leader, now| {
            let map = leader.plan(&control.store.map(), now);
            Some((map?, leader.avoided(now)))
        });
        if let Some((term, Some((map, avoided)))) = next {
            eprintln!("map {}: nodes {:?}", map.version, live(&map.runs));
            if avoided.contains(&true) {
                eprintln!("slow nodes: {avoided:?}");
            }
            // Without a majority this may take forever. The loop must still notice a stopped Raft.
            let _ = timeout(ms(1_000), control.commit(Proposal { term, map })).await;
        }
    }
}

fn live(runs: &[u64]) -> Vec<usize> {
    (0..runs.len()).filter(|&node| runs[node] != 0).collect()
}

/// Checks what `join` needs. Returns the host and port to listen on.
pub fn check(nodes: &Nodes, listen: &str) -> io::Result<(String, u16)> {
    let bad = |message: &str| Err(Error::new(io::ErrorKind::InvalidInput, message));
    if nodes.count() < VOTERS {
        return bad("a cluster needs at least 3 nodes, because a majority must survive a failure");
    }
    let listen: cache_core::map::Node = listen.parse().map_err(Error::other)?;
    let ports = (0..nodes.count()).map(|node| nodes.get(node).port);
    if ports
        .chain([listen.port])
        .any(|port| port > u16::MAX - PEER_PORT_OFFSET)
    {
        return bad("ports must be at most 55535, because nodes talk on the port plus 10000");
    }
    Ok((listen.host, listen.port))
}
