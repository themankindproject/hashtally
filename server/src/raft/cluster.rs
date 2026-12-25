//! Groups of nodes in one process: openraft over the log store and the state
//! machine, with a router in place of the network.
//!
//! The router delivers each message to the other node's `Raft` directly, and
//! can cut a node off. A snapshot is sent as a peer would send a checkpoint
//! (out of band): the files of the sender's pin are copied, verified, into a
//! directory of the receiver ([`replica::sync`]), which is then handed to
//! openraft to install.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use hashtally::{
    Key, Keys, Query, ReferenceDigest, ReferenceDigests, Scratch, SearchOptions, replica,
};
use openraft::errors::{NetworkError, RPCError, StreamingError, Unreachable};
use openraft::impls::BasicNode;
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse,
};
use openraft::storage::RaftLogStorage;
use openraft::type_config::alias::{SnapshotOf, VoteOf};
use openraft::{Config as RaftConfig, SnapshotPolicy};

use super::*;
use crate::apply::Applier;
use crate::config::{Config, Source};
use crate::log::Log;
use crate::ops::Batch;
use crate::source::Loaded;
use crate::wal;

/// The router: who is up, and who is cut off.
#[derive(Default)]
pub(super) struct Net {
    nodes: Mutex<HashMap<u64, (Raft, StateMachine)>>,
    cut: Mutex<HashSet<u64>>,
    /// Checkpoints sent: (from, to, files copied, bytes copied).
    pub(super) sent: Mutex<Vec<(u64, u64, usize, u64)>>,
}

impl Net {
    pub(super) fn register(&self, id: u64, raft: Raft, machine: StateMachine) {
        self.nodes.lock().unwrap().insert(id, (raft, machine));
    }

    pub(super) fn unregister(&self, id: u64) {
        self.nodes.lock().unwrap().remove(&id);
    }

    /// Cut `id` off: nothing reaches it, nothing leaves it.
    pub(super) fn cut(&self, id: u64) {
        self.cut.lock().unwrap().insert(id);
    }

    pub(super) fn heal(&self, id: u64) {
        self.cut.lock().unwrap().remove(&id);
    }

    fn route(&self, from: u64, to: u64) -> Result<(Raft, StateMachine), io::Error> {
        let cut = self.cut.lock().unwrap();
        if cut.contains(&from) || cut.contains(&to) {
            return Err(io::Error::new(io::ErrorKind::ConnectionRefused, "cut off"));
        }
        drop(cut);
        self.nodes
            .lock()
            .unwrap()
            .get(&to)
            .cloned()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotConnected, "down"))
    }
}

/// A node's way to the router.
pub(super) struct Factory {
    pub(super) net: Arc<Net>,
    pub(super) from: u64,
}

pub(super) struct Link {
    net: Arc<Net>,
    from: u64,
    to: u64,
}

#[allow(clippy::unused_async_trait_impl)]
impl RaftNetworkFactory<TypeConfig> for Factory {
    type Network = Link;

    async fn new_client(&mut self, target: u64, _node: &BasicNode) -> Link {
        Link {
            net: self.net.clone(),
            from: self.from,
            to: target,
        }
    }
}

fn unreachable(e: &io::Error) -> RPCError<TypeConfig> {
    RPCError::Unreachable(Unreachable::new(e))
}

impl RaftNetworkV2<TypeConfig> for Link {
    type SnapshotData = Arc<Pinned>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let (raft, _) = self
            .net
            .route(self.from, self.to)
            .map_err(|e| unreachable(&e))?;
        raft.append_entries(rpc)
            .await
            .map_err(|e| RPCError::Network(NetworkError::new(&e)))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let (raft, _) = self
            .net
            .route(self.from, self.to)
            .map_err(|e| unreachable(&e))?;
        raft.vote(rpc)
            .await
            .map_err(|e| RPCError::Network(NetworkError::new(&e)))
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, Arc<Pinned>>,
        _cancel: impl std::future::Future<Output = openraft::errors::ReplicationClosed> + Send + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let (raft, machine) = self
            .net
            .route(self.from, self.to)
            .map_err(|e| StreamingError::Unreachable(Unreachable::new(&e)))?;
        // Out of band: the files of the pin, copied and checked one by one
        // into a directory of the receiver's, on its file system.
        let dir = machine.receive_dir();
        let from = snapshot.snapshot.path().to_path_buf();
        let copy = dir.clone();
        let synced = tokio::task::spawn_blocking(move || replica::sync(from, copy))
            .await
            .expect("the copy runs")
            .map_err(|e| StreamingError::Network(NetworkError::new(&e)))?;
        self.net.sent.lock().unwrap().push((
            self.from,
            self.to,
            synced.files_copied,
            synced.bytes_copied,
        ));
        let received = Snapshot {
            meta: snapshot.meta,
            snapshot: Pinned::received(dir),
        };
        raft.install_full_snapshot(vote, received)
            .await
            .map_err(|e| StreamingError::Network(NetworkError::new(&e)))
    }
}

/// One node of a group in the process.
#[derive(Clone)]
pub(super) struct Node {
    pub(super) id: u64,
    pub(super) raft: Raft,
    pub(super) machine: StateMachine,
    /// The log, to read what was committed.
    pub(super) reader: LogReader,
}

/// The configuration of the state machine of every node: small buffers and
/// merge limits, so that segments are flushed and merged and merges leave the
/// apply thread, with the few thousand postings a test writes.
pub(super) fn server_config(store: &Path, log: &Path) -> Config {
    let mut config = Config::new(Source::Store {
        path: store.to_path_buf(),
        wal: log.to_path_buf(),
    });
    config.log = Log::off();
    config.buffer_postings = 160;
    config.merge_limit = 500;
    config.max_segments = 6;
    config
}

/// The most that the timers and the waits of the tests are stretched.
const MOST_SLOW: u32 = 8;

/// How many times slower than at rest the machine has been found to be, in
/// this process: 1 on a machine at rest, up to [`MOST_SLOW`]. It only grows.
static SLOWNESS: AtomicU32 = AtomicU32::new(1);

/// The factor that the waits of a test are multiplied by: the machine's, as
/// [`raft_config`] last found it.
pub(super) fn slowness() -> u32 {
    SLOWNESS.load(Relaxed)
}

/// `wait` for a machine as slow as this one has been found to be.
pub(super) fn patience(wait: Duration) -> Duration {
    wait * slowness()
}

/// Look at how busy the machine is and raise [`slowness`] to match: a group
/// whose election timers are a few hundred milliseconds is replaced by a
/// scheduler that makes a node wait that long for a thread or a disk (the
/// tests of many crates at once, load averages of 14 and more on 8 cores),
/// and a test that asserts a stable leader then fails for reasons that are not
/// its own. Two readings: the run queue per core (the load average; 2 or more
/// is a machine that is oversubscribed) and the longest a short sleep and a
/// sync of a small file took over the last moments (what a node's core waits
/// for between two heartbeats). The factor is the larger of what each says: a
/// machine at rest reads 1 and the tests run at full speed.
#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "a small positive whole number of steps, at most MOST_SLOW"
)]
fn measure_slowness() -> u32 {
    let cores = f64::from(
        std::thread::available_parallelism()
            .map_or(1, std::num::NonZero::get)
            .try_into()
            .unwrap_or(u32::MAX),
    );
    let load = std::fs::read_to_string("/proc/loadavg")
        .ok()
        .and_then(|text| text.split_whitespace().next()?.parse::<f64>().ok())
        .unwrap_or(0.0);
    // 4 at a load of 2 for each core, 2 at one for each, 1 at half or less.
    let by_load = (load * 2.0 / cores).ceil().max(1.0);
    let mut stall = Duration::ZERO;
    for _ in 0..10 {
        let began = std::time::Instant::now();
        std::thread::sleep(Duration::from_millis(2));
        stall = stall.max(began.elapsed().saturating_sub(Duration::from_millis(2)));
    }
    let probe = std::env::temp_dir().join(format!("hashtally-slowness-{}", std::process::id()));
    if let Ok(file) = std::fs::File::create(&probe) {
        use std::io::Write as _;
        let mut file = file;
        for _ in 0..3 {
            let began = std::time::Instant::now();
            if file.write_all(&[0xA5; 4096]).is_ok() {
                let _ = file.sync_data();
            }
            stall = stall.max(began.elapsed());
        }
        let _ = std::fs::remove_file(&probe);
    }
    // 100 ms of stall is taken as one step: a node that is held a tenth of the
    // longest election is not an election.
    let by_stall = (stall.as_secs_f64() / 0.1).ceil().max(1.0);
    by_load.max(by_stall).min(f64::from(MOST_SLOW)) as u32
}

/// openraft's configuration: fast timers, a snapshot every `snapshot_every`
/// entries, and the log kept `keep` entries behind a snapshot. The timers are
/// 40 ms, and 200 to 400 ms, on a machine at rest, and as many times that as
/// the machine is found to be slow (see [`measure_slowness`]); the waits of the
/// tests that depend on them are stretched by the same factor ([`patience`]).
pub(super) fn raft_config(snapshot_every: u64, keep: u64) -> Arc<RaftConfig> {
    let measured = measure_slowness();
    let before = SLOWNESS.fetch_max(measured, Relaxed);
    if measured > before {
        eprintln!(
            "the machine is {measured} times slower than at rest: the timers and the waits of the tests are stretched by that"
        );
    }
    let slow = u64::from(before.max(measured));
    Arc::new(
        RaftConfig {
            heartbeat_interval: 40 * slow,
            election_timeout_min: 200 * slow,
            election_timeout_max: 400 * slow,
            snapshot_policy: SnapshotPolicy::LogsSinceLast(snapshot_every),
            max_in_snapshot_log_to_keep: keep,
            purge_batch_size: 8,
            // As a node runs (see `group`).
            enable_pre_vote: Some(true),
            ..RaftConfig::default()
        }
        .validate()
        .expect("a valid configuration"),
    )
}

/// Start node `id` in `root`, opening what is there.
pub(super) async fn start(id: u64, root: &Path, net: &Arc<Net>, config: &Arc<RaftConfig>) -> Node {
    let log_dir = root.join(format!("node{id}")).join("log");
    let store_dir = root.join(format!("node{id}")).join("store");
    let mut store = LogStore::open(
        &log_dir,
        wal::Options {
            segment_bytes: 16 << 10,
            ..wal::Options::default()
        },
    )
    .expect("the log opens");
    let reader = store.get_log_reader().await;
    let machine = StateMachine::open(&server_config(&store_dir, &log_dir), &store_dir)
        .expect("the state machine opens");
    let raft = Raft::new(
        id,
        config.clone(),
        Factory {
            net: net.clone(),
            from: id,
        },
        store,
        machine.clone(),
    )
    .await
    .expect("the node starts");
    net.register(id, raft.clone(), machine.clone());
    Node {
        id,
        raft,
        machine,
        reader,
    }
}

impl Node {
    /// Stop the node as a node is stopped: openraft first, then the state
    /// machine, which makes a last checkpoint.
    pub(super) async fn stop(self, net: &Net) {
        net.unregister(self.id);
        self.raft.shutdown().await.expect("the node shuts down");
        let machine = self.machine.clone();
        tokio::task::spawn_blocking(move || machine.stop())
            .await
            .expect("the state machine stops");
    }

    /// Stop the node as a crash would: openraft first, then the state
    /// machine with no last checkpoint, so that what was applied since the
    /// last one is only in the log.
    pub(super) async fn crash(self, net: &Net) {
        net.unregister(self.id);
        self.raft.shutdown().await.expect("the node shuts down");
        let machine = self.machine.clone();
        tokio::task::spawn_blocking(move || machine.crash())
            .await
            .expect("the state machine stops");
    }
}

/// The members of a group of `ids`.
pub(super) fn members(ids: &[u64]) -> BTreeMap<u64, BasicNode> {
    ids.iter()
        .map(|&id| (id, BasicNode::new(format!("node{id}"))))
        .collect()
}

/// A group of the nodes `ids`, started and initialized by the first, with a
/// leader elected.
pub(super) async fn group(
    root: &Path,
    ids: &[u64],
    config: &Arc<RaftConfig>,
) -> (Arc<Net>, Vec<Node>) {
    let net = Arc::new(Net::default());
    let mut nodes = Vec::new();
    for &id in ids {
        nodes.push(start(id, root, &net, config).await);
    }
    nodes[0]
        .raft
        .initialize(members(ids))
        .await
        .expect("the group is initialized");
    nodes[0]
        .raft
        .wait(Some(Duration::from_secs(10)))
        .current_leader(ids[0], "the first node leads")
        .await
        .expect("a leader");
    (net, nodes)
}

// What a node holds: the same for every node of a group that applied the same
// log.

/// A candidate of a search: the key, the votes, the votes in all and the delta.
pub(super) type Candidate = (Option<Key>, u32, u32, i64);

/// Everything a catalog and its keys say that a reader could ask: every
/// reference id with its key, version and liveness (removals included), the
/// digest of every live reference, and the candidates of some searches.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Held {
    pub(super) references: Vec<(Option<Key>, Option<u64>, bool)>,
    pub(super) digests: Vec<ReferenceDigest>,
    pub(super) searches: Vec<Vec<Candidate>>,
}

/// What the catalog and keys `copy` hold, searched with each of `clips`.
pub(super) fn held(copy: &(hashtally::Catalog, Keys), clips: &[Vec<(u32, u32)>]) -> Held {
    let (catalog, keys) = copy;
    let references = (0..catalog.reference_count() as u32)
        .map(|id| {
            (
                keys.key(id).copied(),
                keys.version_of(id),
                catalog.is_live(id),
            )
        })
        .collect();
    let digests = ReferenceDigests::compute(catalog, keys, 1).iter().collect();
    let searches = clips
        .iter()
        .map(|clip| {
            let found = catalog
                .search(
                    &Query::from_pairs(clip.iter().copied(), None),
                    &SearchOptions::default(),
                    &mut Scratch::new(),
                )
                .expect("a search");
            found
                .iter()
                .map(|c| {
                    (
                        keys.key(c.reference).copied(),
                        c.votes,
                        c.total_votes,
                        c.delta,
                    )
                })
                .collect()
        })
        .collect();
    Held {
        references,
        digests,
        searches,
    }
}

/// What a reader sees of what the node published: the searches it would run
/// with `clips`, the keys of the candidates, and for each reference the rows
/// the published row counts say it has. Every live reference's digest is
/// checked against them.
pub(super) fn read_side(loaded: &Loaded, held: &Held, clips: &[Vec<(u32, u32)>]) {
    let keys = loaded.keys.reader();
    for digest in &held.digests {
        let id = (0..loaded.catalog.reference_count() as u32)
            .find(|&id| loaded.catalog.is_live(id) && keys.key(id) == Some(digest.key))
            .expect("a live reference with the key");
        assert_eq!(
            u64::from(loaded.rows_of(id)),
            digest.rows,
            "rows of a published reference"
        );
    }
    for (clip, want) in clips.iter().zip(&held.searches) {
        let found = loaded
            .catalog
            .search(
                &Query::from_pairs(clip.iter().copied(), None),
                &SearchOptions::default(),
                &mut Scratch::new(),
            )
            .expect("a search");
        let got: Vec<_> = found
            .iter()
            .map(|c| (keys.key(c.reference), c.votes, c.total_votes, c.delta))
            .collect();
        assert_eq!(&got, want, "a search of what was published");
    }
}

impl Node {
    /// The catalog and keys the node's apply path holds now.
    pub(super) async fn copy(&self) -> (hashtally::Catalog, Keys) {
        self.machine
            .inspect(Applier::snapshot)
            .await
            .expect("the state machine runs")
    }
}

/// A pseudo-random sequence: the tests print their seed, so a failure repeats.
pub(super) struct Rng(pub(super) u64);

impl Rng {
    pub(super) fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    pub(super) fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// The key of reference `n`.
pub(super) fn key_of(n: u64) -> Key {
    let mut key = [0x5C; 16];
    key[8..].copy_from_slice(&n.to_be_bytes());
    key
}

/// An operation: a write of reference `key` at `version`, of `rows`, or its
/// removal.
pub(super) fn operation(key: &Key, version: u64, rows: Option<&[(u32, u32)]>) -> Operation {
    let batch = match rows {
        Some(rows) => {
            let bytes: Vec<u8> = rows
                .iter()
                .flat_map(|&(h, t)| h.to_le_bytes().into_iter().chain(t.to_le_bytes()))
                .collect();
            Batch::upsert(key, version, &bytes)
        }
        None => Batch::removal(key, version),
    };
    let (tag, payload) = batch.iter().next().expect("one operation");
    Operation::new(tag, Bytes::copy_from_slice(payload))
}

/// A random operation over `keys` keys: mostly new versions, some old ones,
/// some removals, rows from a small alphabet so that searches find several
/// references. `versions` holds the highest version issued for each key.
pub(super) fn random_operation(
    rng: &mut Rng,
    keys: u64,
    versions: &mut HashMap<u64, u64>,
) -> (Operation, Vec<(u32, u32)>) {
    let n = rng.below(keys);
    let top = versions.entry(n).or_insert(0);
    let version = match rng.below(10) {
        0 | 1 if *top > 0 => 1 + rng.below(*top),
        _ => {
            *top += 1 + rng.below(3);
            *top
        }
    };
    if rng.below(8) == 0 {
        return (operation(&key_of(n), version, None), Vec::new());
    }
    let count = 1 + rng.below(40);
    let mut rows: Vec<(u32, u32)> = (0..count)
        .map(|_| (rng.below(300) as u32, rng.below(3000) as u32))
        .collect();
    if rng.below(2) == 0 {
        rows.sort_unstable();
    }
    (operation(&key_of(n), version, Some(&rows)), rows)
}
