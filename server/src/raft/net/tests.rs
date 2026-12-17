//! Tests of the peer transport: the wire, the TLS of the port, and groups of
//! nodes in one process that talk to each other over loopback sockets.
//!
//! The groups are the ones of [`cluster`](crate::raft::cluster) with this
//! transport in place of its router: the same nodes, the same checks that they
//! end equal.

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{
    AtomicBool, AtomicU64,
    Ordering::{Relaxed, SeqCst},
};
use std::time::Duration;

use bytes::Bytes;
use openraft::Config as RaftConfig;
use openraft::entry::RaftEntry;
use openraft::impls::BasicNode;
use openraft::impls::EntryPayload;
use openraft::impls::leader_id_adv::LeaderId;
use openraft::raft::{AppendEntriesRequest, AppendError, ConflictHint};
use openraft::storage::RaftLogStorage;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use super::client::Factory;
use super::server::{Server, Shared};
use super::tls::Tls;
use super::wire::{self, Frame, MAX_FRAME, Out, PROTOCOL, Role, kind, read_frame};
use super::{Net, Options, Stats};
use crate::log::Log;
use crate::raft::cluster::{self, Node, Rng};
use crate::raft::machine_tests::{
    applied_everywhere, assert_equal, clips, random_ops, seed, write, write_all,
};
use crate::raft::tests::TempDir;
use crate::raft::{Entry, LogId, LogStore, Membership, Operation, Raft, StateMachine, Vote};
use crate::wal;

#[path = "../../../tests/group/certs.rs"]
mod certs;

// The wire.

fn at(term: u64, index: u64) -> LogId {
    LogId::new(LeaderId { term, node_id: 3 }, index)
}

fn vote(term: u64, node: u64, committed: bool) -> Vote {
    Vote {
        leader_id: LeaderId {
            term,
            node_id: node,
        },
        committed,
    }
}

fn operation_entry(index: u64, tag: u8, len: usize) -> Entry {
    let payload: Vec<u8> = (0..len)
        .map(|j| (index as u8).wrapping_add(j as u8))
        .collect();
    Entry::new(
        at(2, index),
        EntryPayload::Normal(Operation::new(tag, Bytes::from(payload))),
    )
}

/// Whether two entries are the same, which entries do not say for themselves.
fn same(a: &Entry, b: &Entry) -> bool {
    a.log_id == b.log_id
        && match (&a.payload, &b.payload) {
            (EntryPayload::Blank, EntryPayload::Blank) => true,
            (EntryPayload::Normal(x), EntryPayload::Normal(y)) => {
                x.tag() == y.tag() && x.payload() == y.payload()
            }
            (EntryPayload::Membership(x), EntryPayload::Membership(y)) => x == y,
            _ => false,
        }
}

fn request(entries: Vec<Entry>) -> AppendEntriesRequest<crate::raft::TypeConfig> {
    AppendEntriesRequest {
        vote: vote(2, 3, true),
        prev_log_id: Some(at(1, 9)),
        entries,
        leader_commit: Some(at(2, 11)),
    }
}

/// A frame as the bytes that go over the wire, and read back.
async fn through(mut out: Out) -> Frame {
    let mut bytes = Vec::new();
    out.write(&mut bytes).await.expect("the frame is written");
    assert_eq!(bytes.len(), out.len(), "the frame is as long as it says");
    read_frame(&mut bytes.as_slice())
        .await
        .expect("the frame is read")
        .expect("a frame")
}

#[tokio::test]
async fn an_append_request_is_the_same_after_the_wire_and_its_payloads_are_slices_of_the_frame() {
    let members: BTreeMap<u64, BasicNode> = (1..=3)
        .map(|id| (id, BasicNode::new(format!("10.0.0.{id}:7000"))))
        .collect();
    let entries = vec![
        Entry::new(at(2, 10), EntryPayload::Blank),
        operation_entry(11, 1, 28),
        operation_entry(12, 2, 4_150 * 8 + 28),
        operation_entry(13, 16, 0),
        Entry::new(
            at(2, 14),
            EntryPayload::Membership(Membership::from(members)),
        ),
        operation_entry(15, 1, 1_024),
        operation_entry(16, 1, 1_025),
    ];
    let sent = request(entries);
    let frame = through(wire::encode_append(&sent).expect("encoded")).await;
    assert_eq!(frame.kind, kind::APPEND);
    let body = frame.body.clone();
    let got = wire::decode_append(frame.body).expect("decoded");
    assert_eq!(got.vote, sent.vote);
    assert_eq!(got.prev_log_id, sent.prev_log_id);
    assert_eq!(got.leader_commit, sent.leader_commit);
    assert_eq!(got.entries.len(), sent.entries.len());
    for (a, b) in sent.entries.iter().zip(&got.entries) {
        assert!(same(a, b), "{a} is {b}");
    }
    // The big payload is a slice of the frame's own buffer: no copy was made
    // to hold it.
    let EntryPayload::Normal(big) = &got.entries[2].payload else {
        panic!("an operation");
    };
    let range = body.as_ptr_range();
    let at = big.payload().as_ptr();
    assert!(
        range.contains(&at),
        "the payload lies in the frame's buffer"
    );
}

#[tokio::test]
async fn an_append_request_that_is_cut_short_or_lies_is_refused_not_followed() {
    let sent = request(vec![
        operation_entry(11, 1, 28),
        operation_entry(12, 2, 3_000),
    ]);
    let frame = through(wire::encode_append(&sent).expect("encoded")).await;
    let whole = frame.body;
    for cut in 0..whole.len() {
        assert!(
            wire::decode_append(whole.slice(..cut)).is_err(),
            "a body cut at {cut} of {} is refused",
            whole.len()
        );
    }
    let mut longer = whole.to_vec();
    longer.push(0);
    assert!(
        wire::decode_append(Bytes::from(longer)).is_err(),
        "trailing bytes"
    );

    // A count of entries that the body cannot hold costs nothing to refuse.
    let mut lying = whole.to_vec();
    let count_at = 17 + 25 + 25;
    lying[count_at..count_at + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(
        wire::decode_append(Bytes::from(lying)).is_err(),
        "a count too big"
    );

    // A payload longer than the body.
    let mut long_payload = whole.to_vec();
    let first_len = count_at + 4 + 24 + 1;
    long_payload[first_len..first_len + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(
        wire::decode_append(Bytes::from(long_payload)).is_err(),
        "a payload too long"
    );
}

#[tokio::test]
async fn append_answers_are_the_same_after_the_wire() {
    let answers = [
        Ok(None),
        Ok(Some(at(2, 40))),
        Err(AppendError::Conflict {
            log_id: at(2, 41),
            hint: None,
        }),
        Err(AppendError::Conflict {
            log_id: at(2, 41),
            hint: Some(ConflictHint::new(vec![at(1, 10), at(2, 20), at(2, 30)])),
        }),
        Err(AppendError::HigherVote(vote(9, 2, false))),
    ];
    for answer in answers {
        let frame = through(wire::encode_append_result(&answer)).await;
        assert_eq!(frame.kind, kind::APPEND | kind::REPLY);
        let got = wire::decode_append_result(frame.body).expect("decoded");
        match (&answer, &got) {
            (Ok(a), Ok(b)) => assert_eq!(a, b),
            (
                Err(AppendError::Conflict { log_id: a, hint: x }),
                Err(AppendError::Conflict { log_id: b, hint: y }),
            ) => {
                assert_eq!(a, b);
                assert_eq!(
                    x.as_ref().map(|h| &h.log_ids),
                    y.as_ref().map(|h| &h.log_ids)
                );
            }
            (Err(AppendError::HigherVote(a)), Err(AppendError::HigherVote(b))) => assert_eq!(a, b),
            _ => panic!("{answer:?} came back as {got:?}"),
        }
    }
    assert!(wire::decode_append_result(Bytes::from_static(&[7])).is_err());
    assert!(wire::decode_append_result(Bytes::new()).is_err());
}

#[tokio::test]
async fn a_hello_says_the_protocol_the_node_and_the_role() {
    for role in [Role::Replication, Role::Heartbeat, Role::Snapshot] {
        let frame = through(wire::encode_hello(7, role)).await;
        assert_eq!(frame.kind, kind::HELLO);
        assert_eq!(wire::decode_hello(frame.body).unwrap(), (PROTOCOL, 7, role));
    }
    assert!(wire::decode_hello(Bytes::from_static(&[1, 0, 7, 0, 0, 0, 0, 0, 0, 0, 9])).is_err());
}

#[tokio::test]
async fn a_frame_over_the_limit_is_refused_before_anything_is_reserved_for_it() {
    let mut header = vec![kind::APPEND, 0, 0, 0];
    header.extend_from_slice(&(MAX_FRAME as u32 + 1).to_le_bytes());
    let error = read_frame(&mut header.as_slice()).await.unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    // Reserved bytes must be zero.
    let mut header = vec![kind::APPEND, 1, 0, 0];
    header.extend_from_slice(&0u32.to_le_bytes());
    assert!(read_frame(&mut header.as_slice()).await.is_err());
    // A frame the stream ends in the middle of is an error, one it ends
    // between is the end.
    let mut cut = vec![kind::APPEND, 0, 0, 0];
    cut.extend_from_slice(&10u32.to_le_bytes());
    cut.extend_from_slice(&[1, 2, 3]);
    assert_eq!(
        read_frame(&mut cut.as_slice()).await.unwrap_err().kind(),
        std::io::ErrorKind::UnexpectedEof
    );
    assert!(read_frame(&mut [].as_slice()).await.unwrap().is_none());
    // And a frame of the limit's size is written only if it fits.
    let mut out = Out::new(kind::APPEND, 0);
    out.put_shared(&Bytes::from(vec![0u8; MAX_FRAME + 1]));
    assert!(out.write(&mut Vec::new()).await.is_err());
}

// The window.

#[tokio::test]
async fn the_window_holds_the_requests_in_flight_to_its_number_and_its_bytes() {
    use super::append::Window;
    let window = Arc::new(Window::new(3, 100));
    // Three small requests fill the window by number.
    for _ in 0..3 {
        window.room().await;
        window.push(10);
    }
    let waiting = {
        let window = window.clone();
        tokio::spawn(async move { window.room().await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiting.is_finished(), "a fourth request waits");
    assert_eq!(window.pop(), Some(10));
    waiting.await.unwrap();
    // One larger than the window's bytes goes when none is in flight, and
    // then nothing goes until it is answered.
    while window.pop().is_some() {}
    window.room().await;
    window.push(1_000);
    let blocked = {
        let window = window.clone();
        tokio::spawn(async move { window.room().await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!blocked.is_finished(), "the big request holds the window");
    assert_eq!(window.pop(), Some(1_000));
    blocked.await.unwrap();
}

// The groups.

/// A group of nodes in this process, on loopback, with a certificate of the
/// same authority each.
struct Harness {
    dir: TempDir,
    authority: certs::Authority,
    config: Arc<RaftConfig>,
    options: Options,
    /// Where each node's peer port listens.
    listen: BTreeMap<u64, SocketAddr>,
    /// The addresses of the membership: those of the peer ports, unless a
    /// test stands something in between.
    dial: BTreeMap<u64, SocketAddr>,
    spare: BTreeMap<u64, TcpListener>,
    files: BTreeMap<u64, certs::Files>,
    running: BTreeMap<u64, Running>,
}

struct Running {
    node: Node,
    net: Arc<Net>,
    server: Server,
}

impl Harness {
    async fn new(name: &str, ids: &[u64], config: Arc<RaftConfig>, options: Options) -> Self {
        let mut listen = BTreeMap::new();
        let mut spare = BTreeMap::new();
        for &id in ids {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
            listen.insert(id, listener.local_addr().expect("an address"));
            spare.insert(id, listener);
        }
        Self {
            dir: TempDir::new(name),
            authority: certs::Authority::new("hashtally test authority"),
            config,
            options,
            dial: listen.clone(),
            listen,
            spare,
            files: BTreeMap::new(),
            running: BTreeMap::new(),
        }
    }

    fn files(&mut self, id: u64) -> certs::Files {
        let dir = self.dir.path().join("certs");
        let authority = &self.authority;
        self.files
            .entry(id)
            .or_insert_with(|| authority.write(&dir, &format!("node{id}"), &["hashtally-peer"]))
            .clone()
    }

    fn net(&mut self, id: u64) -> Arc<Net> {
        let files = self.files(id);
        let tls = Tls::load(&files.ca, &files.cert, &files.key, "hashtally-peer").expect("TLS");
        Arc::new(Net {
            node: id,
            tls,
            options: self.options.clone(),
            stats: Stats::default(),
            log: Log::off(),
        })
    }

    /// Start (or start again) node `id`, opening what is in its directories.
    async fn start(&mut self, id: u64) {
        let listener = match self.spare.remove(&id) {
            Some(listener) => listener,
            None => TcpListener::bind(self.listen[&id])
                .await
                .expect("the port binds again"),
        };
        let net = self.net(id);
        let root = self.dir.path().join(format!("node{id}"));
        let (log_dir, store_dir) = (root.join("log"), root.join("store"));
        let mut store = LogStore::open(
            &log_dir,
            wal::Options {
                segment_bytes: 16 << 10,
                ..wal::Options::default()
            },
        )
        .expect("the log opens");
        let reader = store.get_log_reader().await;
        let machine = StateMachine::open(&cluster::server_config(&store_dir, &log_dir), &store_dir)
            .expect("the state machine opens");
        let raft = Raft::new(
            id,
            self.config.clone(),
            Factory::new(net.clone()),
            store,
            machine.clone(),
        )
        .await
        .expect("the node starts");
        let shared = Arc::new(Shared {
            net: net.clone(),
            raft: raft.clone(),
            machine: machine.clone(),
            receiving: Semaphore::new(1),
        });
        let server = Server::start(listener, shared);
        let node = Node {
            id,
            raft,
            machine,
            reader,
        };
        self.running.insert(id, Running { node, net, server });
    }

    async fn start_all(&mut self) {
        let ids: Vec<u64> = self.listen.keys().copied().collect();
        for id in ids {
            self.start(id).await;
        }
    }

    /// Stop node `id` as the service stops it.
    async fn stop(&mut self, id: u64) {
        let running = self.running.remove(&id).expect("a running node");
        running.server.stop().await;
        running
            .node
            .raft
            .shutdown()
            .await
            .expect("the node shuts down");
        let machine = running.node.machine.clone();
        tokio::task::spawn_blocking(move || machine.stop())
            .await
            .expect("the state machine stops");
    }

    async fn stop_all(&mut self) {
        let ids: Vec<u64> = self.running.keys().copied().collect();
        for id in ids {
            self.stop(id).await;
        }
    }

    fn members(&self) -> BTreeMap<u64, BasicNode> {
        self.dial
            .iter()
            .map(|(&id, addr)| (id, BasicNode::new(addr.to_string())))
            .collect()
    }

    /// Initialize the group at its first node and wait for a leader.
    async fn initialize(&self) {
        let first = self.running.values().next().expect("a node");
        first
            .node
            .raft
            .initialize(self.members())
            .await
            .expect("the group is initialized");
        first
            .node
            .raft
            .wait(Some(Duration::from_secs(20)))
            .metrics(|m| m.current_leader.is_some(), "a leader is elected")
            .await
            .expect("a leader");
    }

    fn nodes(&self) -> Vec<Node> {
        self.running.values().map(|r| r.node.clone()).collect()
    }

    fn leader(&self) -> &Running {
        self.running
            .values()
            .find(|r| r.node.raft.is_leader())
            .expect("a leader")
    }

    fn stats(&self, id: u64) -> &Stats {
        &self.running[&id].net.stats
    }
}

fn counter(c: &AtomicU64) -> u64 {
    c.load(Relaxed)
}

/// Wait for `c` to reach `n`: a checkpoint is counted when its installation
/// is over, and the node may have applied what follows it a moment before.
async fn reaches(c: &AtomicU64, n: u64, what: &str) {
    for _ in 0..300 {
        if counter(c) >= n {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("{what}: {} of {n}", counter(c));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_nodes_over_mutual_tls_elect_replicate_and_end_equal() {
    let mut rng = Rng(seed());
    let mut h = Harness::new(
        "equal",
        &[1, 2, 3],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let nodes = Arc::new(h.nodes());

    let mut versions = HashMap::new();
    let (mut ops, mut rows) = random_ops(&mut rng, 150, 40, &mut versions);
    // The largest write the service takes, and a few: 4150 rows.
    for n in 0..3u64 {
        let big: Vec<(u32, u32)> = (0..4_150).map(|i| (rng.below(300) as u32, i)).collect();
        ops.push(cluster::operation(
            &cluster::key_of(1_000 + n),
            1,
            Some(&big),
        ));
        rows.push(big);
    }
    let answers = write_all(&nodes, ops, 4).await;
    applied_everywhere(&nodes, *answers.keys().max().expect("answers")).await;
    let queries = clips(&mut rng, &rows);
    assert_equal(&nodes, &queries).await;

    let leader = h.leader();
    let lead = leader.node.id;
    assert!(
        counter(&leader.net.stats.appends_sent) > 0,
        "the leader sent appends"
    );
    assert!(counter(&leader.net.stats.append_bytes_sent) > 3 * 4_150 * 8);
    for id in [1, 2, 3].into_iter().filter(|&id| id != lead) {
        assert!(
            counter(&h.stats(id).appends_received) > 0,
            "node {id} took appends"
        );
        assert!(counter(&h.stats(id).accepted) > 0);
    }
    for id in [1, 2, 3] {
        assert_eq!(
            counter(&h.stats(id).snapshots_sent),
            0,
            "no checkpoint was needed"
        );
    }
    h.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_hands_leadership_to_a_peer_that_takes_it_at_once() {
    let mut h = Harness::new(
        "transfer",
        &[1, 2, 3],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let nodes = h.nodes();
    let first = h.leader().node.clone();
    let to = nodes
        .iter()
        .find(|n| n.id != first.id)
        .expect("a peer")
        .clone();
    // Writes have been made, as a group in service has.
    let mut rng = Rng(seed());
    let (ops, _) = random_ops(&mut rng, 10, 5, &mut HashMap::new());
    for op in &ops {
        write(&nodes, op).await;
    }
    first
        .raft
        .trigger()
        .transfer_leader(to.id)
        .await
        .expect("the request is taken");
    to.raft
        .wait(Some(Duration::from_secs(30)))
        .metrics(
            |m| m.current_leader == Some(to.id) && m.state.is_leader(),
            "the peer leads",
        )
        .await
        .expect("the peer takes leadership");
    // The group takes writes under the new leader.
    let (ops, _) = random_ops(&mut rng, 10, 5, &mut HashMap::new());
    for op in &ops {
        let (lsn, _) = write(&nodes, op).await;
        assert!(lsn > 0);
    }
    assert!(to.raft.is_leader() && !first.raft.is_leader());
    h.stop_all().await;
}

/// Write `n` operations of one reference each, of 4150 rows, through `leader`;
/// the position of the last.
async fn write_big(leader: &Node, rng: &mut Rng, from: u64, n: u64) -> (u64, Vec<Vec<(u32, u32)>>) {
    let mut last = 0;
    let mut all = Vec::new();
    for key in from..from + n {
        let rows: Vec<(u32, u32)> = (0..4_150)
            .map(|i| (rng.below(5_000) as u32, i * 3))
            .collect();
        let response = leader
            .raft
            .client_write(cluster::operation(&cluster::key_of(key), 1, Some(&rows)))
            .await
            .expect("a write with a quorum");
        last = response.log_id.index;
        all.push(rows);
    }
    (last, all)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_fell_behind_is_sent_a_checkpoint_over_tls_and_installs_it() {
    let mut rng = Rng(seed());
    let mut h = Harness::new(
        "behind",
        &[1, 2, 3],
        cluster::raft_config(25, 5),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let nodes = Arc::new(h.nodes());
    let mut versions = HashMap::new();
    let (ops, mut rows) = random_ops(&mut rng, 60, 40, &mut versions);
    let answers = write_all(&nodes, ops, 2).await;
    let behind = *answers.keys().max().expect("answers");
    applied_everywhere(&nodes, behind).await;

    // One follower is stopped while the leader and the other write far past
    // what the leader keeps of its log.
    let victim = h
        .running
        .values()
        .find(|r| !r.node.raft.is_leader())
        .expect("a follower")
        .node
        .id;
    h.stop(victim).await;
    let leader = h.leader().node.clone();
    let (ops, r) = random_ops(&mut rng, 200, 40, &mut versions);
    rows.extend(r);
    let mut last = 0;
    for op in &ops {
        last = leader
            .raft
            .client_write(op.clone())
            .await
            .expect("a write with a quorum")
            .log_id
            .index;
    }
    leader
        .raft
        .wait(Some(Duration::from_secs(60)))
        .metrics(
            |m| m.purged.is_some_and(|p| p.index > behind),
            "the leader purges what the node needs",
        )
        .await
        .expect("the log is purged");

    // It comes back, and is sent what it needs.
    h.start(victim).await;
    let victim_node = h.running[&victim].node.clone();
    victim_node
        .raft
        .wait(Some(Duration::from_secs(60)))
        .applied_index_at_least(Some(last), "the node catches up")
        .await
        .expect("it catches up");
    let lead = h.leader().node.id;
    reaches(&h.stats(lead).snapshots_sent, 1, "checkpoints sent").await;
    assert!(counter(&h.stats(lead).snapshot_files_sent) >= 1);
    assert!(counter(&h.stats(lead).snapshot_bytes_sent) > 0);
    reaches(
        &h.stats(victim).snapshots_installed,
        1,
        "checkpoints installed",
    )
    .await;
    assert_eq!(counter(&h.stats(victim).snapshots_installed), 1);
    assert!(counter(&h.stats(victim).snapshot_files_received) >= 1);
    assert_eq!(counter(&h.stats(victim).snapshot_faults), 0);

    // Writes go on, to everyone, and everyone holds the same.
    let (ops, r) = random_ops(&mut rng, 40, 40, &mut versions);
    rows.extend(r);
    let nodes = Arc::new(h.nodes());
    let answers = write_all(&nodes, ops, 2).await;
    applied_everywhere(&nodes, *answers.keys().max().expect("answers")).await;
    let queries = clips(&mut rng, &rows);
    assert_equal(&nodes, &queries).await;
    h.stop_all().await;
}

/// A TCP proxy in front of a node, which cuts a connection once it has passed
/// `limit` bytes towards the node, and then holds every connection off until
/// it is told to go on.
struct Proxy {
    addr: SocketAddr,
    limit: Arc<AtomicU64>,
    held: Arc<AtomicBool>,
    cuts: Arc<AtomicU64>,
    task: JoinHandle<()>,
}

impl Proxy {
    async fn start(target: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let addr = listener.local_addr().expect("an address");
        let limit = Arc::new(AtomicU64::new(u64::MAX));
        let held = Arc::new(AtomicBool::new(false));
        let cuts = Arc::new(AtomicU64::new(0));
        let (l, hd, c) = (limit.clone(), held.clone(), cuts.clone());
        let task = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                if hd.load(SeqCst) {
                    continue;
                }
                let Ok(server) = TcpStream::connect(target).await else {
                    continue;
                };
                tokio::spawn(pipe(client, server, l.clone(), hd.clone(), c.clone()));
            }
        });
        Self {
            addr,
            limit,
            held,
            cuts,
            task,
        }
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn pipe(
    client: TcpStream,
    server: TcpStream,
    limit: Arc<AtomicU64>,
    held: Arc<AtomicBool>,
    cuts: Arc<AtomicU64>,
) {
    let (mut from_client, mut to_client) = client.into_split();
    let (mut from_server, mut to_server) = server.into_split();
    let upstream = async {
        let mut buf = vec![0u8; 16 << 10];
        let mut passed = 0u64;
        loop {
            let n = from_client.read(&mut buf).await?;
            if n == 0 {
                return Ok::<bool, std::io::Error>(false);
            }
            let room = limit.load(SeqCst).saturating_sub(passed);
            if (n as u64) > room {
                to_server.write_all(&buf[..room as usize]).await?;
                return Ok(true);
            }
            passed += n as u64;
            to_server.write_all(&buf[..n]).await?;
        }
    };
    let downstream = tokio::io::copy(&mut from_server, &mut to_client);
    tokio::select! {
        cut = upstream => {
            if matches!(cut, Ok(true)) {
                // The first cut holds the proxy: the test looks at what
                // arrived, and says when the copy may go on.
                held.store(true, SeqCst);
                cuts.fetch_add(1, SeqCst);
            }
        }
        _ = downstream => {}
    }
}

/// The names and lengths of the files of the newest checkpoint pinned in
/// `pins`, in the order they are sent.
fn newest_pin(pins: &std::path::Path) -> (Vec<(String, u64)>, usize) {
    let mut best: Option<(u64, PathBuf)> = None;
    for entry in std::fs::read_dir(pins).expect("the pins") {
        let path = entry.expect("an entry").path();
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
            .to_owned();
        if name.starts_with("recv-") || !path.join("MANIFEST").exists() {
            continue;
        }
        let index: u64 = name
            .split('-')
            .next()
            .and_then(|n| n.parse().ok())
            .unwrap_or(0);
        if best.as_ref().is_none_or(|(i, _)| index > *i) {
            best = Some((index, path));
        }
    }
    let (_, dir) = best.expect("a pinned checkpoint");
    let manifest = std::fs::metadata(dir.join("MANIFEST"))
        .expect("a manifest")
        .len() as usize;
    let mut files: Vec<(String, u64)> = std::fs::read_dir(&dir)
        .expect("the pin")
        .filter_map(Result::ok)
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            super::copy::is_catalog_file(&name)
                .then(|| (name, e.metadata().expect("metadata").len()))
        })
        .collect();
    files.sort();
    (files, manifest)
}

/// The catalog files a copy in progress has under their names, in the
/// directories of copies in `pins`, with their lengths.
fn received_files(pins: &std::path::Path) -> Vec<(PathBuf, u64)> {
    let mut arrived = Vec::new();
    for entry in std::fs::read_dir(pins).expect("the pins") {
        let path = entry.expect("an entry").path();
        if !path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("recv-"))
        {
            continue;
        }
        for file in std::fs::read_dir(&path).expect("the copy") {
            let file = file.expect("a file");
            let name = file.file_name().into_string().expect("a name");
            if super::copy::is_catalog_file(&name) {
                arrived.push((path.join(&name), file.metadata().expect("metadata").len()));
            }
        }
    }
    arrived
}

/// The files of [`received_files`] when they have stopped changing: the
/// receiver finishes the file it was on when the connection broke (a sync and
/// a rename, slow on a slow disk) before it gives the copy up.
async fn settled_files(pins: &std::path::Path) -> Vec<(PathBuf, u64)> {
    let mut arrived = received_files(pins);
    for _ in 0..600 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let now = received_files(pins);
        let settled = now == arrived && !now.is_empty();
        arrived = now;
        if settled {
            break;
        }
    }
    arrived
}

/// Flip a byte of the file at `path`.
fn damage(path: &std::path::Path, at: u64) {
    use std::os::unix::fs::FileExt;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("the file");
    let mut byte = [0u8; 1];
    file.read_exact_at(&mut byte, at).expect("a byte");
    byte[0] ^= 0x5a;
    file.write_all_at(&byte, at).expect("the byte is written");
    file.sync_all().expect("synced");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_checkpoint_copy_that_is_cut_goes_on_with_the_files_that_arrived_and_resends_a_damaged_one()
 {
    let mut rng = Rng(seed());
    let mut h = Harness::new(
        "resume",
        &[1, 2, 3],
        cluster::raft_config(10, 5),
        Options::default(),
    )
    .await;
    // Node 3 is reached through a proxy that will cut the copy.
    let proxy = Proxy::start(h.listen[&3]).await;
    h.dial.insert(3, proxy.addr);
    h.start_all().await;
    h.initialize().await;
    let nodes = Arc::new(h.nodes());
    let (ops, _) = random_ops(&mut rng, 30, 20, &mut HashMap::new());
    let answers = write_all(&nodes, ops, 2).await;
    let behind = *answers.keys().max().expect("answers");
    applied_everywhere(&nodes, behind).await;

    h.stop(3).await;
    let leader = h.leader().node.clone();
    let (last, rows) = write_big(&leader, &mut rng, 100, 60).await;
    leader
        .raft
        .wait(Some(Duration::from_secs(120)))
        .metrics(
            |m| m.purged.is_some_and(|p| p.index > behind),
            "the log node 3 needs is purged",
        )
        .await
        .expect("the log is purged");
    // Let the leader's last checkpoint settle: it is the one that is copied.
    leader
        .raft
        .wait(Some(Duration::from_secs(120)))
        .metrics(
            |m| m.snapshot.is_some_and(|s| s.index + 10 > last),
            "a recent checkpoint",
        )
        .await
        .expect("a checkpoint");

    // Cut the copy inside the first file big enough to cut in, past at least
    // one whole file.
    let (files, manifest) = newest_pin(leader.machine.pins_dir());
    eprintln!("the checkpoint: {files:?}, manifest {manifest} bytes");
    let big = files
        .iter()
        .position(|(_, len)| *len >= 64 << 10)
        .filter(|&k| k >= 1)
        .expect("a file of 64 KiB after another file");
    let before: u64 = files[..big].iter().map(|(_, len)| len).sum();
    let offer = manifest as u64 + files.len() as u64 * 160 + 2_048;
    proxy.limit.store(offer + before + files[big].1 / 2, SeqCst);

    h.start(3).await;
    let lead = leader.id;
    for _ in 0..600 {
        if proxy.cuts.load(SeqCst) >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(proxy.cuts.load(SeqCst), 1, "the copy was cut");
    assert_eq!(counter(&h.stats(3).snapshots_installed), 0);

    // What arrived: whole files under their names, and not the rest. One of
    // them is damaged, in the middle, where the plan does not look.
    let victim = h.running[&3].node.machine.clone();
    let arrived = settled_files(victim.pins_dir()).await;
    assert!(!arrived.is_empty(), "files arrived whole before the cut");
    assert!(arrived.len() < files.len(), "and not all of them");
    let (path, len) = arrived
        .iter()
        .max_by_key(|(_, len)| *len)
        .expect("a file")
        .clone();
    damage(&path, len / 2);

    // The copy may go on.
    proxy.limit.store(u64::MAX, SeqCst);
    proxy.held.store(false, SeqCst);
    h.running[&3]
        .node
        .raft
        .wait(Some(Duration::from_secs(120)))
        .applied_index_at_least(Some(last), "node 3 catches up")
        .await
        .expect("node 3 catches up");

    assert!(
        counter(&h.stats(lead).snapshot_files_skipped) >= 1,
        "files that had arrived were not sent again"
    );
    assert_eq!(
        counter(&h.stats(3).snapshot_faults),
        1,
        "the damaged file was found by its checksum"
    );
    reaches(&h.stats(3).snapshots_installed, 1, "checkpoints installed").await;
    assert_eq!(counter(&h.stats(3).snapshots_installed), 1);
    reaches(&h.stats(lead).snapshots_sent, 1, "checkpoints sent").await;
    // The copy that was installed is the checkpoint, the group goes on from
    // it, and the node holds what the others do.
    let nodes = Arc::new(h.nodes());
    applied_everywhere(&nodes, last).await;
    let queries = clips(&mut rng, &rows);
    assert_equal(&nodes, &queries).await;
    h.stop_all().await;
}

// The port's TLS.

/// A node's peer port alone, nothing initialized: what the handshakes meet.
async fn lone_port() -> (Harness, SocketAddr) {
    let mut h = Harness::new(
        "port",
        &[1],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    let addr = h.listen[&1];
    (h, addr)
}

/// A dialing identity: `ca` to trust, `cert` and `key` to present, `name`
/// to check the other end's certificate for.
fn dialer(ca: &std::path::Path, cert: &std::path::Path, key: &std::path::Path, name: &str) -> Net {
    Net {
        node: 9,
        tls: Tls::load(ca, cert, key, name).expect("TLS"),
        options: Options::default(),
        stats: Stats::default(),
        log: Log::off(),
    }
}

async fn opens(net: &Net, addr: SocketAddr) -> std::io::Result<()> {
    tokio::time::timeout(
        Duration::from_secs(10),
        super::client::Conn::open(net, &addr.to_string(), Role::Replication),
    )
    .await
    .expect("an answer in time")
    .map(|_| ())
}

/// A TLS stream to `addr` that has made its handshake as `net` would.
async fn raw(
    net: &Net,
    addr: SocketAddr,
) -> std::io::Result<tokio_rustls::client::TlsStream<TcpStream>> {
    let tcp = TcpStream::connect(addr).await?;
    net.tls.connector.connect(net.tls.name.clone(), tcp).await
}

/// What the other end does with the connection after `write`: it answers
/// with a frame, or closes it. Never hangs.
async fn answer<S: tokio::io::AsyncRead + Unpin>(stream: &mut S) -> Option<Frame> {
    let read = tokio::time::timeout(Duration::from_secs(10), read_frame(stream)).await;
    // An error is a connection closed in a way that is not an end of stream.
    read.expect("the connection was neither answered nor closed")
        .unwrap_or(None)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_peer_with_a_certificate_of_the_groups_authority_gets_a_connection() {
    let (mut h, addr) = lone_port().await;
    let files = h.files(1);
    let dir = h.dir.path().join("others");
    let name = "hashtally-peer";

    // A member: the authority's certificate, checked for the group's name.
    let member = h.authority.write(&dir, "member", &[name]);
    let good = dialer(&member.ca, &member.cert, &member.key, name);
    opens(&good, addr).await.expect("a member connects");
    assert!(counter(&h.stats(1).accepted) >= 1);

    // Not a member: a certificate of another authority, with the right name.
    let stranger = certs::Authority::new("another authority");
    let theirs = stranger.write(&dir, "stranger", &[name]);
    let net = dialer(&files.ca, &theirs.cert, &theirs.key, name);
    assert!(
        opens(&net, addr).await.is_err(),
        "a certificate of another authority is refused"
    );

    // A member that trusts another authority does not trust this node.
    let net = dialer(&theirs.ca, &member.cert, &member.key, name);
    assert!(
        opens(&net, addr).await.is_err(),
        "a node that is not of the group is not trusted"
    );

    // A node whose certificate is for another name than the group's is not
    // taken for one of the group.
    let net = dialer(&member.ca, &member.cert, &member.key, "some-other-name");
    assert!(opens(&net, addr).await.is_err(), "the name is checked");

    // No certificate at all: the handshake is the client's to finish, so the
    // refusal shows at its first read.
    let roots = {
        let mut roots = rustls::RootCertStore::empty();
        for root in
            <rustls_pki_types::CertificateDer as rustls_pki_types::pem::PemObject>::pem_file_iter(
                &files.ca,
            )
            .expect("the authority")
        {
            roots.add(root.expect("a certificate")).expect("a root");
        }
        roots
    };
    let bare = rustls::ClientConfig::builder_with_provider(super::tls::provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .expect("TLS 1.3")
        .with_root_certificates(roots)
        .with_no_client_auth();
    let tcp = TcpStream::connect(addr).await.expect("a connection");
    let connector = tokio_rustls::TlsConnector::from(Arc::new(bare));
    if let Ok(mut stream) = connector
        .connect(
            rustls_pki_types::ServerName::try_from(name).expect("a name"),
            tcp,
        )
        .await
    {
        let _ = wire::encode_hello(9, Role::Replication)
            .write(&mut stream)
            .await;
        assert!(
            answer(&mut stream).await.is_none(),
            "no certificate, no answer"
        );
    }

    // Not TLS at all: closed, with nothing made of it.
    let mut plain = TcpStream::connect(addr).await.expect("a connection");
    plain
        .write_all(b"GET / HTTP/1.1\r\nhost: peer\r\n\r\n")
        .await
        .expect("written");
    let mut rest = Vec::new();
    let read = tokio::time::timeout(Duration::from_secs(10), plain.read_to_end(&mut rest)).await;
    assert!(read.is_ok(), "the connection is closed");
    assert!(!rest.starts_with(b"HTTP/"), "nothing of HTTP is answered");

    // And the port is as it was for the members.
    opens(&good, addr)
        .await
        .expect("a member connects after all of it");
    h.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hello_of_a_protocol_two_away_or_a_frame_out_of_turn_is_refused() {
    let (mut h, addr) = lone_port().await;
    let net = h.net(9);
    let hello = |protocol: u16| {
        let mut out = Out::new(kind::HELLO, 11);
        out.put_slice(&protocol.to_le_bytes());
        out.put_u64(9);
        out.put_u8(Role::Replication as u8);
        out
    };
    // The same protocol, and the one before and after, are taken: nodes of
    // two releases are in a group while it is upgraded.
    for protocol in [PROTOCOL, PROTOCOL + 1, PROTOCOL.saturating_sub(1)] {
        let mut stream = raw(&net, addr).await.expect("a TLS connection");
        hello(protocol).write(&mut stream).await.expect("written");
        let frame = answer(&mut stream).await.expect("a hello back");
        assert_eq!(frame.kind, kind::HELLO | kind::REPLY, "protocol {protocol}");
    }
    let mut stream = raw(&net, addr).await.expect("a TLS connection");
    hello(PROTOCOL + 2)
        .write(&mut stream)
        .await
        .expect("written");
    match answer(&mut stream).await {
        None => {}
        Some(frame) => assert_eq!(frame.kind, kind::ERROR, "a refusal"),
    }
    // A request before the hello.
    let mut stream = raw(&net, addr).await.expect("a TLS connection");
    wire::encode_append_result(&Ok(None))
        .write(&mut stream)
        .await
        .expect("written");
    match answer(&mut stream).await {
        None => {}
        Some(frame) => assert_eq!(frame.kind, kind::ERROR),
    }
    // A frame the protocol does not have, after a hello.
    let mut stream = raw(&net, addr).await.expect("a TLS connection");
    hello(PROTOCOL).write(&mut stream).await.expect("written");
    assert!(answer(&mut stream).await.is_some());
    Out::with_body(0x2f, b"x")
        .write(&mut stream)
        .await
        .expect("written");
    match answer(&mut stream).await {
        None => {}
        Some(frame) => assert_eq!(frame.kind, kind::ERROR),
    }
    // The port is still up.
    opens(&h.net(8), addr).await.expect("a member connects");
    h.stop_all().await;
}

#[test]
fn certificates_and_keys_that_cannot_be_used_are_refused_with_the_name_of_the_file() {
    let dir = TempDir::new("tlsfiles");
    let authority = certs::Authority::new("authority");
    let a = authority.write(dir.path(), "a", &["hashtally-peer"]);
    let b = authority.write(dir.path(), "b", &["hashtally-peer"]);
    Tls::load(&a.ca, &a.cert, &a.key, "hashtally-peer").expect("the files are good");

    let missing = dir.path().join("missing.pem");
    for (ca, cert, key, culprit) in [
        (&missing, &a.cert, &a.key, &missing),
        (&a.ca, &missing, &a.key, &missing),
        (&a.ca, &a.cert, &missing, &missing),
        // A key where a certificate is, and the other way round.
        (&a.key, &a.cert, &a.key, &a.key),
        (&a.ca, &a.key, &a.key, &a.key),
        (&a.ca, &a.cert, &a.cert, &a.cert),
        // A key that is not the certificate's.
        (&a.ca, &a.cert, &b.key, &a.cert),
    ] {
        let error = Tls::load(ca, cert, key, "hashtally-peer").expect_err("refused");
        assert!(
            error.contains(&culprit.display().to_string()),
            "{error} names {}",
            culprit.display()
        );
    }
    let error =
        Tls::load(&a.ca, &a.cert, &a.key, "not a name!").expect_err("a name that is no DNS name");
    assert!(error.contains("not a name"), "{error}");
}
