//! Connects `openraft` to the disk, the network and the shard map.
//!
//! Raft stores one value: the shard map. The log is short, so every change rewrites one small file.

use crate::peer::{Link, Reply, Request};
use cache_core::cache::Cache;
use cache_core::map::{Nodes, ShardMap};
use futures_util::{Stream, TryStreamExt};
use openraft::alias::{EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf};
use openraft::entry::RaftEntry;
use openraft::errors::{NetworkError, RPCError, ReplicationClosed, StreamingError};
use openraft::impls::{EmptyNode, leader_id_std};
use openraft::network::{RPCOption, RaftNetworkFactory, v2::RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendError, AppendResult, ConflictHint, SnapshotResponse, VoteRequest,
    VoteResponse,
};
use openraft::storage::{EntryResponder, IOFlushed, RaftLogStorage, RaftStateMachine};
use openraft::{
    Config, EntryPayload, LogState, OptionalSend, RaftLogReader, RaftSnapshotBuilder,
    SnapshotPolicy,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt::{self, Debug, Display};
use std::fs::{self, File};
use std::io::{self, Write};
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

/// Nodes 0 to 2 form the control group.
pub const VOTERS: usize = 3;

/// A new shard map from the leader of `term`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Proposal {
    pub term: u64,
    pub map: ShardMap,
}

impl Display for Proposal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "map {} of term {}", self.map.version, self.term)
    }
}

openraft::declare_raft_types!(
    /// The standard kind of leader ID allows only one leader per term, which `Leader` relies on.
    pub Types:
        D = Proposal,
        R = (),
        Node = EmptyNode,
        LeaderId = leader_id_std::LeaderId<Self::Term, Self::NodeId>,
);

pub type Raft = openraft::Raft<Types, Store>;

#[derive(Default, Serialize, Deserialize)]
struct Disk {
    vote: Option<VoteOf<Types>>,
    purged: Option<LogIdOf<Types>>,
    log: BTreeMap<u64, EntryOf<Types>>,
    snapshot: Option<(SnapshotMetaOf<Types>, ShardMap)>,
}

struct Inner {
    path: PathBuf,
    disk: Disk,
    applied: Option<LogIdOf<Types>>,
    membership: StoredMembershipOf<Types>,
    map: ShardMap,
    cache: Arc<Cache>,
}

/// Raft's log and the newest committed shard map.
#[derive(Clone)]
pub struct Store(Arc<Mutex<Inner>>);

impl Store {
    pub fn open(directory: &Path, cache: Arc<Cache>) -> io::Result<Self> {
        fs::create_dir_all(directory)?;
        let path = directory.join("control");
        let disk: Disk = match fs::read(&path) {
            Ok(bytes) => postcard::from_bytes(&bytes).map_err(|error| {
                let message = format!("{} is damaged: {error}", path.display());
                io::Error::new(io::ErrorKind::InvalidData, message)
            })?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => Disk::default(),
            Err(error) => return Err(error),
        };
        let empty = (*cache.map()).clone();
        let mut inner = Inner {
            path,
            applied: None,
            membership: StoredMembershipOf::<Types>::default(),
            map: empty,
            cache,
            disk,
        };
        if let Some((meta, map)) = inner.disk.snapshot.clone() {
            inner.restore(&meta, map);
        }
        Ok(Self(Arc::new(Mutex::new(inner))))
    }

    pub fn map(&self) -> ShardMap {
        self.lock().map.clone()
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.0.lock().expect("a panic stops the node")
    }

    /// Changes the disk state and returns after it is safely stored.
    fn save(&self, change: impl FnOnce(&mut Disk)) -> io::Result<()> {
        tokio::task::block_in_place(|| {
            let mut inner = self.lock();
            change(&mut inner.disk);
            let bytes = postcard::to_stdvec(&inner.disk).map_err(io::Error::other)?;
            let new = inner.path.with_extension("new");
            let mut file = File::create(&new)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            fs::rename(&new, &inner.path)?;
            let directory = inner.path.parent().expect("the path has a directory");
            File::open(directory)?.sync_all()
        })
    }
}

impl Inner {
    fn restore(&mut self, meta: &SnapshotMetaOf<Types>, map: ShardMap) {
        self.applied = meta.last_log_id;
        self.membership = meta.last_membership.clone();
        self.cache.apply(&map);
        self.map = map;
    }
}

impl RaftLogReader<Types> for Store {
    async fn try_get_log_entries<R: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: R,
    ) -> io::Result<Vec<EntryOf<Types>>> {
        let inner = self.lock();
        Ok(inner
            .disk
            .log
            .range(range)
            .map(|(_, e)| e.clone())
            .collect())
    }

    async fn read_vote(&mut self) -> io::Result<Option<VoteOf<Types>>> {
        Ok(self.lock().disk.vote)
    }
}

impl RaftLogStorage<Types> for Store {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> io::Result<LogState<Types>> {
        let disk = &self.lock().disk;
        let last = disk.log.last_key_value().map(|(_, entry)| entry.log_id());
        Ok(LogState {
            last_purged_log_id: disk.purged,
            last_log_id: last.or(disk.purged),
        })
    }

    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<Types>) -> io::Result<()> {
        self.save(|disk| disk.vote = Some(*vote))
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<Types>) -> io::Result<()>
    where
        I: IntoIterator<Item = EntryOf<Types>> + OptionalSend,
    {
        let entries: Vec<_> = entries.into_iter().map(|e| (e.index(), e)).collect();
        self.save(|disk| disk.log.extend(entries))?;
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last: Option<LogIdOf<Types>>) -> io::Result<()> {
        let first = last.map_or(0, |id| id.index() + 1);
        self.save(|disk| drop(disk.log.split_off(&first)))
    }

    async fn purge(&mut self, id: LogIdOf<Types>) -> io::Result<()> {
        self.save(|disk| {
            disk.log = disk.log.split_off(&(id.index() + 1));
            disk.purged = Some(id);
        })
    }
}

impl RaftSnapshotBuilder<Types> for Store {
    type SnapshotData = ShardMap;

    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<Types, ShardMap>> {
        let (meta, map) = {
            let inner = self.lock();
            let meta = SnapshotMetaOf::<Types> {
                last_log_id: inner.applied,
                last_membership: inner.membership.clone(),
            };
            (meta, inner.map.clone())
        };
        self.save(|disk| disk.snapshot = Some((meta.clone(), map.clone())))?;
        Ok(SnapshotOf::<Types, ShardMap> {
            meta,
            snapshot: map,
        })
    }
}

impl RaftStateMachine<Types> for Store {
    type SnapshotData = ShardMap;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> io::Result<(Option<LogIdOf<Types>>, StoredMembershipOf<Types>)> {
        let inner = self.lock();
        Ok((inner.applied, inner.membership.clone()))
    }

    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<Types>>> + Unpin + OptionalSend,
    {
        while let Some((entry, responder)) = entries.try_next().await? {
            let mut inner = self.lock();
            let id = entry.log_id;
            inner.applied = Some(id);
            match entry.payload {
                EntryPayload::Blank => {}
                // A proposal counts only if its leader still leads and nothing changed since.
                EntryPayload::Normal(Proposal { term, map }) => {
                    if term == id.committed_leader_id().term && map.version == inner.map.version + 1
                    {
                        inner.cache.apply(&map);
                        inner.map = map;
                    }
                }
                EntryPayload::Membership(membership) => {
                    inner.membership = StoredMembershipOf::<Types>::new(Some(id), membership);
                }
            }
            drop(inner);
            if let Some(responder) = responder {
                responder.send(());
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<Types>,
        map: ShardMap,
    ) -> io::Result<()> {
        self.save(|disk| disk.snapshot = Some((meta.clone(), map.clone())))?;
        self.lock().restore(meta, map);
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<SnapshotOf<Types, ShardMap>>> {
        let snapshot = self.lock().disk.snapshot.clone();
        Ok(snapshot.map(|(meta, snapshot)| SnapshotOf::<Types, ShardMap> { meta, snapshot }))
    }
}

#[derive(Serialize, Deserialize)]
pub enum RaftRequest {
    Append(AppendEntriesRequest<Types>),
    Vote(VoteRequest<Types>),
    PreVote(VoteRequest<Types>),
    Snapshot(VoteOf<Types>, SnapshotMetaOf<Types>, ShardMap),
}

#[derive(Serialize, Deserialize)]
pub enum RaftReply {
    Appended(Option<LogIdOf<Types>>),
    Conflict(LogIdOf<Types>, Option<Vec<LogIdOf<Types>>>),
    HigherVote(VoteOf<Types>),
    Vote(VoteResponse<Types>),
    Snapshot(SnapshotResponse<Types>),
}

/// Handles a request from another voter.
pub async fn handle(raft: &Raft, request: RaftRequest) -> Option<RaftReply> {
    Some(match request {
        RaftRequest::Append(request) => match raft.append_entries(request).await.ok()? {
            Ok(id) => RaftReply::Appended(id),
            Err(AppendError::Conflict { log_id, hint }) => {
                RaftReply::Conflict(log_id, hint.map(|hint| hint.log_ids))
            }
            Err(AppendError::HigherVote(vote)) => RaftReply::HigherVote(vote),
        },
        RaftRequest::Vote(request) => RaftReply::Vote(raft.vote(request).await.ok()?),
        RaftRequest::PreVote(request) => RaftReply::Vote(raft.pre_vote(request).await.ok()?),
        RaftRequest::Snapshot(vote, meta, snapshot) => {
            let snapshot = SnapshotOf::<Types, ShardMap> { meta, snapshot };
            RaftReply::Snapshot(raft.install_full_snapshot(vote, snapshot).await.ok()?)
        }
    })
}

struct Network(Nodes);

impl RaftNetworkFactory<Types> for Network {
    type Network = Link;

    async fn new_client(&mut self, target: u64, _: &EmptyNode) -> Link {
        Link::new(self.0.get(target as usize))
    }
}

fn unexpected() -> RPCError<Types> {
    NetworkError::from_string("unexpected reply").into()
}

impl Link {
    async fn raft(
        &mut self,
        request: RaftRequest,
        option: &RPCOption,
    ) -> Result<RaftReply, RPCError<Types>> {
        match self.call(&Request::Raft(request), option.soft_ttl()).await {
            Ok(Reply::Raft(reply)) => Ok(reply),
            Ok(_) => Err(unexpected()),
            Err(error) => Err(NetworkError::new(&error).into()),
        }
    }
}

impl RaftNetworkV2<Types> for Link {
    type SnapshotData = ShardMap;

    async fn append_entries(
        &mut self,
        request: AppendEntriesRequest<Types>,
        option: RPCOption,
    ) -> Result<AppendResult<Types>, RPCError<Types>> {
        match self.raft(RaftRequest::Append(request), &option).await? {
            RaftReply::Appended(id) => Ok(Ok(id)),
            RaftReply::Conflict(log_id, hint) => {
                let hint = hint.map(ConflictHint::new);
                Ok(Err(AppendError::Conflict { log_id, hint }))
            }
            RaftReply::HigherVote(vote) => Ok(Err(AppendError::HigherVote(vote))),
            _ => Err(unexpected()),
        }
    }

    async fn vote(
        &mut self,
        request: VoteRequest<Types>,
        option: RPCOption,
    ) -> Result<VoteResponse<Types>, RPCError<Types>> {
        match self.raft(RaftRequest::Vote(request), &option).await? {
            RaftReply::Vote(reply) => Ok(reply),
            _ => Err(unexpected()),
        }
    }

    async fn pre_vote(
        &mut self,
        request: VoteRequest<Types>,
        option: RPCOption,
    ) -> Result<VoteResponse<Types>, RPCError<Types>> {
        match self.raft(RaftRequest::PreVote(request), &option).await? {
            RaftReply::Vote(reply) => Ok(reply),
            _ => Err(unexpected()),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<Types>,
        snapshot: SnapshotOf<Types, ShardMap>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<Types>, StreamingError<Types>> {
        let request = RaftRequest::Snapshot(vote, snapshot.meta, snapshot.snapshot);
        tokio::select! {
            closed = cancel => Err(closed.into()),
            reply = self.raft(request, &option) => match reply? {
                RaftReply::Snapshot(reply) => Ok(reply),
                _ => Err(unexpected().into()),
            },
        }
    }
}

pub async fn start(me: usize, nodes: &Nodes, store: Store) -> io::Result<Raft> {
    let config = Config {
        cluster_name: "control".into(),
        heartbeat_interval: 100,
        // A new leader must be found well within a lease of 2 seconds.
        election_timeout_min: 500,
        election_timeout_max: 1_000,
        enable_pre_vote: Some(true),
        snapshot_policy: SnapshotPolicy::LogsSinceLast(200),
        max_in_snapshot_log_to_keep: 50,
        ..Config::default()
    };
    let config = Arc::new(config.validate().map_err(io::Error::other)?);
    let network = Network(nodes.clone());
    let raft = Raft::new(me as u64, config, network, store.clone(), store)
        .await
        .map_err(io::Error::other)?;
    if !raft.is_initialized().await.map_err(io::Error::other)? {
        // All voters do this with the same list, which Raft allows.
        let voters: std::collections::BTreeSet<u64> = (0..VOTERS as u64).collect();
        // An error means that another voter was faster.
        let _ = raft.initialize(voters).await;
    }
    Ok(raft)
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::testing::log_id;

    #[tokio::test(flavor = "multi_thread")]
    async fn the_log_survives_a_restart() {
        let directory = std::env::temp_dir().join(format!("cache-raft-{}", std::process::id()));
        let open = || {
            let nodes = "127.0.0.1:1,127.0.0.1:2,127.0.0.1:3".split(',');
            let nodes = Nodes::new(nodes.map(|node| node.parse().unwrap()).collect()).unwrap();
            let cache = Cache::clustered(nodes, 0, 1, Cache::min_memory(3), 1);
            Store::open(&directory, Arc::new(cache))
        };
        let entry = |index| {
            let mut map = ShardMap::empty(3);
            map.version = index;
            let id = log_id::<Types>(1, 0, index);
            EntryOf::<Types>::new(id, EntryPayload::Normal(Proposal { term: 1, map }))
        };

        let mut store = open().unwrap();
        let entries = [1, 2, 3, 4].map(entry);
        store.append(entries, IOFlushed::noop()).await.unwrap();
        store.truncate_after(Some(entry(3).log_id)).await.unwrap();
        store.purge(entry(1).log_id).await.unwrap();
        let vote = VoteOf::<Types>::new_committed(1, 0);
        store.save_vote(&vote).await.unwrap();

        let mut store = open().unwrap();
        assert_eq!(store.read_vote().await.unwrap(), Some(vote));
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id, Some(entry(1).log_id));
        assert_eq!(state.last_log_id, Some(entry(3).log_id));
        let entries = store.try_get_log_entries(..).await.unwrap();
        assert_eq!(entries, [2, 3].map(entry));

        // A damaged file must stop the node, because an empty log could vote twice in one term.
        fs::write(directory.join("control"), [255; 40]).unwrap();
        assert!(open().is_err());
        fs::remove_dir_all(&directory).unwrap();
    }
}
