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
use openraft::Instant as _;
use openraft::entry::RaftEntry;
use openraft::impls::BasicNode;
use openraft::impls::EntryPayload;
use openraft::impls::leader_id_adv::LeaderId;
use openraft::network::{RPCOption, RaftNetworkFactory as _, RaftNetworkV2 as _};
use openraft::raft::{AppendEntriesRequest, AppendError, ConflictHint, VoteRequest, VoteResponse};
use openraft::storage::RaftLogStorage;
use openraft::type_config::async_runtime::WatchReceiver;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use super::client::Factory;
use super::forward::Members as _;
use super::server::{Server, Shared};
use super::tls::Tls;
use super::wire::{self, Frame, MAX_FRAME, Out, PROTOCOL, Role, kind, read_frame};
use super::{Net, Options, Stats, Versions};
use crate::disk::{Disk, Usage};
use crate::log::Log;
use crate::ops::{Batch, BatchBuilder, MAX_ROWS};
use crate::raft::admin::{Admin, Behind, Finalized, Handoff, Refused};
use crate::raft::cluster::{self, Node, Rng};
use crate::raft::contact::Contact;
use crate::raft::machine_tests::{
    applied_everywhere, assert_equal, clips, random_ops, seed, write, write_all,
};
use crate::raft::{
    Answer, Applied, Done, Entry, LogId, LogStore, Membership, Operation, Raft, Refusal,
    StateMachine, TypeConfig, Vote, Writes,
};
use crate::release::{self, Level};
use crate::room::Room;
use crate::test_dir::TempDir;
use crate::wal;

#[allow(dead_code, reason = "the integration tests use the rest of it")]
#[path = "../../../tests/support/certs.rs"]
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

/// What a release says to its peers is frozen with its number: a node of the
/// release before cannot decode a frame, a role, an entry or an answer that this
/// build has and it has not, so each of them is a release of its own and is sent
/// only to a peer that said it is that release. Reply 6 of a forwarded write (the
/// refusal for a full disk, or for ids that are all given) was the last to be
/// added before release 1 was frozen, and is release 1's. A change to what is
/// held here changes `release::RELEASE`, and this test with it.
#[tokio::test]
async fn the_frames_roles_entries_and_answers_of_a_release_are_the_ones_it_was_frozen_with() {
    assert_eq!(
        release::RELEASE,
        2,
        "a new release freezes what it says to its peers: list it here"
    );
    assert_eq!(
        [
            kind::HELLO,
            kind::APPEND,
            kind::VOTE,
            kind::PRE_VOTE,
            kind::TRANSFER_LEADER,
            kind::SNAPSHOT_OFFER,
            kind::SNAPSHOT_DATA,
            kind::SNAPSHOT_COMMIT,
            kind::FORWARD,
            kind::REPLY,
            kind::ERROR,
        ],
        [1, 2, 3, 4, 5, 6, 7, 8, 9, 0x80, 0xFF],
        "a frame kind that is added is a release of its own"
    );
    let roles: Vec<u8> = (0..=u8::MAX)
        .filter(|&byte| Role::from_byte(byte).is_some())
        .collect();
    assert_eq!(
        roles,
        [1, 2, 3, 4],
        "a role that is added is a release of its own"
    );

    // The answers to a forwarded write, 0 to 6 and no more: the bodies that are
    // whole for each, and an answer of any other kind refused.
    let reply = |answer: u8, rest: &[u8]| {
        let mut body = 7u64.to_le_bytes().to_vec();
        body.push(answer);
        body.extend_from_slice(rest);
        Bytes::from(body)
    };
    let mut known = vec![0u8];
    known.extend_from_slice(&0u64.to_le_bytes());
    let whole: [(u8, Vec<u8>); 7] = [
        (0, 0u32.to_le_bytes().to_vec()),
        (1, known.clone()),
        (2, known),
        (3, b"stopped".to_vec()),
        (4, b"failed".to_vec()),
        (5, [&[0u8][..], b"too large"].concat()),
        (6, b"the disk is full".to_vec()),
    ];
    for (answer, rest) in &whole {
        assert!(
            wire::decode_forward_reply(reply(*answer, rest)).is_ok(),
            "answer {answer}"
        );
    }
    for answer in 7..=u8::MAX {
        assert!(
            wire::decode_forward_reply(reply(answer, &[0; 16])).is_err(),
            "answer {answer}"
        );
    }
    // The kinds of an entry of the log: operations, and 3 to 5 for the group's
    // own; 6 to 15 are not given, and 0 is a record that was never written.
    for tag in (6..=15).chain([0]) {
        let sent = request(vec![operation_entry(12, tag, 4)]);
        let frame = through(wire::encode_append(&sent).expect("encoded")).await;
        assert!(wire::decode_append(frame.body).is_err(), "entry kind {tag}");
    }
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
    /// The nodes the group is initialized with: the others are spares, which
    /// start as nodes of no group and are added to it.
    initial: Vec<u64>,
    /// Where each node's peer port listens.
    listen: BTreeMap<u64, SocketAddr>,
    /// The addresses of the membership: those of the peer ports, unless a
    /// test stands something in between.
    dial: BTreeMap<u64, SocketAddr>,
    spare: BTreeMap<u64, TcpListener>,
    files: BTreeMap<u64, certs::Files>,
    running: BTreeMap<u64, Running>,
    /// Where the nodes log: nowhere, unless a test says.
    log: Log,
    /// Nodes whose log fails every sync while the flag is set.
    failing: BTreeMap<u64, Arc<AtomicBool>>,
    /// The disks of the nodes, as the tests say they are.
    disks: BTreeMap<u64, Arc<Disk>>,
    /// The release a node says it is of, where a test makes it another.
    releases: BTreeMap<u64, u16>,
}

struct Running {
    node: Node,
    net: Arc<Net>,
    /// What openraft gets its links from.
    factory: Factory,
    server: Server,
    /// Its disk, and its reference ids, of which there are enough unless a test
    /// says.
    room: Room,
    /// What a write to this node goes through.
    writes: Arc<Writes>,
    /// What a change of the membership through this node goes through.
    admin: Arc<Admin>,
}

impl Harness {
    async fn new(name: &str, ids: &[u64], config: Arc<RaftConfig>, options: Options) -> Self {
        Self::with_spares(name, ids, &[], config, options).await
    }

    /// A harness of the nodes `ids`, which the group starts with, and `spares`,
    /// which are started to be added to it.
    async fn with_spares(
        name: &str,
        ids: &[u64],
        spares: &[u64],
        config: Arc<RaftConfig>,
        options: Options,
    ) -> Self {
        let mut listen = BTreeMap::new();
        let mut spare = BTreeMap::new();
        for &id in ids.iter().chain(spares) {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
            listen.insert(id, listener.local_addr().expect("an address"));
            spare.insert(id, listener);
        }
        Self {
            dir: TempDir::absent(name),
            authority: certs::Authority::new("hashtally test authority"),
            config,
            options,
            initial: ids.to_vec(),
            dial: listen.clone(),
            listen,
            spare,
            files: BTreeMap::new(),
            running: BTreeMap::new(),
            log: Log::off(),
            failing: BTreeMap::new(),
            disks: BTreeMap::new(),
            releases: BTreeMap::new(),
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
        self.net_at(id, Level::default())
    }

    /// The transport of node `id`, whose level is shared with what else on the
    /// node writes a format.
    fn net_at(&mut self, id: u64, level: Level) -> Arc<Net> {
        let files = self.files(id);
        let tls = Tls::load(&files.ca, &files.cert, &files.key, "hashtally-peer").expect("TLS");
        let release = self.releases.get(&id).copied().unwrap_or(release::RELEASE);
        Arc::new(Net {
            node: id,
            tls,
            options: self.options.clone(),
            stats: Stats::default(),
            versions: Versions::of_release(level, release),
            log: self.log.clone(),
        })
    }

    /// Make node `id` say it is of `release` in its hellos from its next start:
    /// a node of the release before this one, or of another that is not beside it.
    fn run_as_release(&mut self, id: u64, release: u16) {
        self.releases.insert(id, release);
    }

    /// Start (or start again) node `id`, opening what is in its directories.
    async fn start(&mut self, id: u64) {
        let listener = match self.spare.remove(&id) {
            Some(listener) => listener,
            None => TcpListener::bind(self.listen[&id])
                .await
                .expect("the port binds again"),
        };
        // One level for everything on the node that writes a format.
        let level = Level::default();
        let net = self.net_at(id, level.clone());
        let root = self.dir.path().join(format!("node{id}"));
        let (log_dir, store_dir) = (root.join("log"), root.join("store"));
        let failing = self.failing.entry(id).or_default().clone();
        let disk = self
            .disks
            .entry(id)
            .or_insert_with(|| Disk::fixed(95, &["store"]))
            .clone();
        let space = Room {
            disk,
            ids: Arc::default(),
        };
        let mut store = LogStore::open(
            &log_dir,
            wal::Options {
                segment_bytes: 16 << 10,
                // A disk that goes away: every sync fails while the flag is set.
                sync_hook: Some(Arc::new(move |handle| {
                    if failing.load(SeqCst) {
                        return Err(std::io::Error::other("the disk went away"));
                    }
                    handle.file.sync_data()
                })),
                level: level.clone(),
                ..wal::Options::default()
            },
        )
        .expect("the log opens");
        let reader = store.get_log_reader().await;
        let mut node_config = cluster::server_config(&store_dir, &log_dir);
        node_config.level = level.clone();
        let machine =
            StateMachine::open(&node_config, &store_dir).expect("the state machine opens");
        let factory = Factory::new(net.clone());
        let raft = Raft::new(
            id,
            self.config.clone(),
            factory.clone(),
            store,
            machine.clone(),
        )
        .await
        .expect("the node starts");
        let shared = Arc::new(Shared {
            net: net.clone(),
            raft: raft.clone(),
            machine: machine.clone(),
            max_rows: crate::ops::MAX_ROWS,
            forwards: Arc::new(Semaphore::new(super::server::MAX_FORWARDS)),
            receiving: Semaphore::new(1),
            room: space.clone(),
        });
        let server = Server::start(listener, shared);
        let (min, max) = (
            Duration::from_millis(self.config.election_timeout_min),
            Duration::from_millis(self.config.election_timeout_max),
        );
        // A hand-off, and a node that hears nothing from its leader, wait as
        // long as the test machine may need: six of the longest elections, not
        // two.
        let writes = Arc::new(
            Writes::new(id, &raft, net.clone(), Contact::new(max * 3)).with_room(space.clone()),
        );
        let admin = Arc::new(
            Admin::new(id, &raft, Log::off())
                .timed(min, max * 3)
                .asking(net.clone()),
        );
        let node = Node {
            id,
            raft,
            machine,
            reader,
        };
        self.running.insert(
            id,
            Running {
                node,
                net,
                factory,
                server,
                room: space,
                writes,
                admin,
            },
        );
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

    /// Stop node `id` as a crash would: what it applied last is only in its log,
    /// with no last checkpoint.
    async fn crash(&mut self, id: u64) {
        let running = self.running.remove(&id).expect("a running node");
        running.server.stop().await;
        running
            .node
            .raft
            .shutdown()
            .await
            .expect("the node shuts down");
        let machine = running.node.machine.clone();
        tokio::task::spawn_blocking(move || machine.crash())
            .await
            .expect("the state machine crashes");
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
            .filter(|(id, _)| self.initial.contains(id))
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
            .wait(Some(cluster::patience(Duration::from_secs(20))))
            .metrics(|m| m.current_leader.is_some(), "a leader is elected")
            .await
            .expect("a leader");
    }

    fn nodes(&self) -> Vec<Node> {
        self.running.values().map(|r| r.node.clone()).collect()
    }

    /// The running nodes that are not spares.
    fn members_running(&self) -> Vec<Node> {
        self.running
            .values()
            .filter(|r| self.initial.contains(&r.node.id))
            .map(|r| r.node.clone())
            .collect()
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
        .wait(Some(cluster::patience(Duration::from_secs(30))))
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
        // A leader that a busy machine made late with a heartbeat may have lost
        // its place: the write is sent again (its version decides), to whoever leads.
        let started = std::time::Instant::now();
        last = loop {
            let node = h
                .running
                .values()
                .find(|r| r.node.raft.is_leader())
                .map(|r| r.node.clone());
            let answer = match node {
                Some(node) => node
                    .raft
                    .client_write(op.clone())
                    .await
                    .map_err(|e| e.to_string()),
                None => Err("no node leads".to_owned()),
            };
            match answer {
                Ok(done) => break done.log_id.index,
                Err(e) if started.elapsed() < cluster::patience(Duration::from_secs(20)) => {
                    eprintln!("a write with a quorum was refused, sent again: {e}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(e) => panic!("a write with a quorum: {e}"),
            }
        };
    }
    leader
        .raft
        .wait(Some(cluster::patience(Duration::from_secs(60))))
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
        .wait(Some(cluster::patience(Duration::from_secs(60))))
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
    /// Connections passed on to the node.
    accepted: Arc<AtomicU64>,
    task: JoinHandle<()>,
}

impl Proxy {
    async fn start(target: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let addr = listener.local_addr().expect("an address");
        let limit = Arc::new(AtomicU64::new(u64::MAX));
        let held = Arc::new(AtomicBool::new(false));
        let cuts = Arc::new(AtomicU64::new(0));
        let accepted = Arc::new(AtomicU64::new(0));
        let (l, hd, c, a) = (limit.clone(), held.clone(), cuts.clone(), accepted.clone());
        let task = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                if hd.load(SeqCst) {
                    continue;
                }
                let Ok(server) = TcpStream::connect(target).await else {
                    continue;
                };
                a.fetch_add(1, SeqCst);
                tokio::spawn(pipe(client, server, l.clone(), hd.clone(), c.clone()));
            }
        });
        Self {
            addr,
            limit,
            held,
            cuts,
            accepted,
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
        .wait(Some(cluster::patience(Duration::from_secs(120))))
        .metrics(
            |m| m.purged.is_some_and(|p| p.index > behind),
            "the log node 3 needs is purged",
        )
        .await
        .expect("the log is purged");
    // Let the leader's last checkpoint settle: it is the one that is copied.
    leader
        .raft
        .wait(Some(cluster::patience(Duration::from_secs(120))))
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
    // Not all of the files the leader holds: the leader may have made a newer
    // checkpoint since they were listed (a busy machine holds an election
    // now and then, and each takes an entry), so it is the longer list that counts.
    let (sent, _) = newest_pin(leader.machine.pins_dir());
    assert!(
        arrived.len() < files.len().max(sent.len()),
        "and not all of them"
    );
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
        .wait(Some(cluster::patience(Duration::from_secs(120))))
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
        versions: Versions::new(Level::default()),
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

/// The last frame of an exchange arrives, though the connection was full when it
/// was written and nothing is written after it: TLS takes bytes the connection
/// has no room for yet and says they are written, and only a flush, or the next
/// write, sends them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_last_frame_arrives_whole_over_a_connection_that_was_full() {
    /// Send `frames` from `near`, which then stays open and quiet, and check
    /// that `far` reads all of each.
    async fn check<N, R>(mut near: N, mut far: R, frames: &[usize])
    where
        N: tokio::io::AsyncWrite + Unpin + Send + 'static,
        R: tokio::io::AsyncRead + Unpin,
    {
        let (out, mut queue) = tokio::sync::mpsc::channel(4);
        let writing =
            tokio::spawn(async move { wire::write_queue(&mut near, &mut queue).await.is_ok() });
        for &len in frames {
            let mut frame = Out::new(kind::SNAPSHOT_DATA, 0);
            frame.put_shared(&Bytes::from(vec![7u8; len]));
            out.send(frame).await.expect("queued");
        }
        for &len in frames {
            let frame = tokio::time::timeout(Duration::from_secs(5), read_frame(&mut far))
                .await
                .unwrap_or_else(|_| panic!("the end of a frame of {len} bytes never came"))
                .expect("a frame")
                .expect("not the end");
            assert_eq!(frame.body.len(), len);
        }
        drop(out);
        assert!(writing.await.expect("the writer"), "it ends with its queue");
    }

    let dir = TempDir::absent("fullpipe");
    let name = "hashtally-peer";
    let files = certs::Authority::new("authority").write(dir.path(), "a", &[name]);
    let tls = Tls::load(&files.ca, &files.cert, &files.key, name).expect("TLS");
    for frames in [
        &[1 << 20][..],
        &[100_000],
        &[1 << 20, 1 << 20, 300_000, 100],
    ] {
        for dialer_writes in [true, false] {
            // Room for less than one TLS record: full after every write.
            let (near, far) = tokio::io::duplex(4 << 10);
            let (near, far) = tokio::join!(
                tls.connector.connect(tls.name.clone(), near),
                tls.acceptor.accept(far)
            );
            let (near, far) = (near.expect("a client"), far.expect("a server"));
            if dialer_writes {
                check(near, far, frames).await;
            } else {
                check(far, near, frames).await;
            }
        }
    }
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

/// A buffer the log writes to, and the test reads.
#[derive(Clone, Default)]
struct Written(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Written {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Written {
    fn text(&self) -> String {
        String::from_utf8_lossy(
            &self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
        .into_owned()
    }
}

/// A connection that fails, to the peer port, is logged without where it came
/// from: no line of the log names an address of a peer or of whoever dialed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_peer_connection_is_logged_without_an_address() {
    let written = Written::default();
    let mut h = Harness::new(
        "port-log",
        &[1],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.log = Log::to(written.clone());
    h.start_all().await;
    let addr = h.listen[&1];

    // Not TLS at all, and a hello that is not one: two failures.
    let mut plain = TcpStream::connect(addr).await.expect("a connection");
    plain
        .write_all(
            b"GET / HTTP/1.1
host: peer

",
        )
        .await
        .expect("written");
    let mut rest = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(10), plain.read_to_end(&mut rest)).await;
    let dir = h.dir.path().join("others");
    let member = h.authority.write(&dir, "member", &["hashtally-peer"]);
    let dialing = dialer(&member.ca, &member.cert, &member.key, "hashtally-peer");
    let mut stream = raw(&dialing, addr).await.expect("a member's handshake");
    wire::Out::with_body(wire::kind::VOTE, b"{}")
        .write(&mut stream)
        .await
        .expect("written");
    let _ = answer(&mut stream).await;

    let by = std::time::Instant::now() + Duration::from_secs(10);
    while written.text().matches("peer_connection_failed").count() < 2 {
        assert!(std::time::Instant::now() < by, "{}", written.text());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    h.stop_all().await;
    let text = written.text();
    assert!(text.contains("peer_connection_failed"), "{text}");
    for line in text.lines() {
        // The node says where it listens, once: its own address.
        if line.contains("\"peer_listening\"") {
            continue;
        }
        assert!(
            !line.contains("127.0.0.1") && !line.contains("::1") && !line.contains("\"from\""),
            "{line}"
        );
    }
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
    let dir = TempDir::absent("tlsfiles");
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
} // Forwarded writes.

fn row_bytes(rows: &[(u32, u32)]) -> Vec<u8> {
    rows.iter()
        .flat_map(|&(h, t)| h.to_le_bytes().into_iter().chain(t.to_le_bytes()))
        .collect()
}

/// A batch of one upsert of reference `n`.
fn upsert(n: u64, version: u64, rows: &[(u32, u32)]) -> Batch {
    Batch::upsert(&cluster::key_of(n), version, &row_bytes(rows))
}

/// Wait until every node of `h` takes the same node to lead, and say which.
async fn agree_on_the_leader(h: &Harness) -> u64 {
    let started = std::time::Instant::now();
    while started.elapsed() < cluster::patience(Duration::from_secs(20)) {
        let seen: Vec<Option<u64>> = h.running.values().map(|r| r.writes.leader()).collect();
        if let Some(Some(leader)) = seen.first().copied()
            && seen.iter().all(|&s| s == Some(leader))
        {
            return leader;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the nodes do not agree on a leader");
}

/// Write `batch` through `writes`, sending it again while it is refused for
/// a reason that says to: a leader that was just elected takes no write until
/// a quorum has answered it.
async fn made_eventually(writes: &Writes, batch: &Batch) -> Vec<Done> {
    let started = std::time::Instant::now();
    loop {
        match writes.write(batch).await {
            Err(
                Refusal::NoLeader
                | Refusal::Unreachable(_)
                | Refusal::NotLeader(_)
                | Refusal::Discarded(_),
            ) if started.elapsed() < cluster::patience(Duration::from_secs(20)) => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            answer => return made(answer),
        }
    }
}

/// What `answer` is when it is a write that was made.
fn made(answer: Answer) -> Vec<Done> {
    match answer {
        Ok(done) => done,
        Err(refused) => panic!("the write was refused: {refused:?}"),
    }
}

#[tokio::test]
async fn a_forwarded_write_and_its_answers_are_the_same_after_the_wire() {
    use super::wire::{decode_forward, decode_forward_reply, encode_forward, encode_forward_reply};

    // Small, copied into the frame; and large, written from its own buffer.
    for rows in [2, 4_150] {
        let rows: Vec<(u32, u32)> = (0..rows).map(|i| (i * 7, i)).collect();
        let batch = upsert(7, 3, &rows).shared_body();
        let frame = through(encode_forward(41, &batch)).await;
        assert_eq!(frame.kind, kind::FORWARD);
        let (id, body) = decode_forward(frame.body).expect("a forward");
        assert_eq!(id, 41);
        assert_eq!(body, batch);
    }

    let done = vec![
        Done {
            applied: Applied::Added,
            lsn: 9,
        },
        Done {
            applied: Applied::Replaced,
            lsn: 10,
        },
        Done {
            applied: Applied::Removed,
            lsn: 11,
        },
        Done {
            applied: Applied::Ignored,
            lsn: u64::MAX,
        },
    ];
    let same = |answer: Answer| async move {
        let frame = through(encode_forward_reply(5, &answer)).await;
        assert_eq!(frame.kind, kind::FORWARD | kind::REPLY);
        let (id, decoded) = decode_forward_reply(frame.body).expect("an answer");
        assert_eq!(id, 5);
        decoded
    };
    assert_eq!(same(Ok(done.clone())).await.expect("done"), done);
    assert_eq!(
        same(Ok(Vec::new())).await.expect("done"),
        Vec::<Done>::new()
    );
    assert!(matches!(
        same(Err(Refusal::NotLeader(Some(3)))).await,
        Err(Refusal::NotLeader(Some(3)))
    ));
    assert!(matches!(
        same(Err(Refusal::NotLeader(None))).await,
        Err(Refusal::NotLeader(None))
    ));
    assert!(matches!(
        same(Err(Refusal::Discarded(Some(2)))).await,
        Err(Refusal::Discarded(Some(2)))
    ));
    assert!(matches!(
        same(Err(Refusal::Stopped("going down".into()))).await,
        Err(Refusal::Stopped(text)) if text == "going down"
    ));
    assert!(matches!(
        same(Err(Refusal::Failed("no disk".into()))).await,
        Err(Refusal::Failed(text)) if text == "no disk"
    ));
    assert!(matches!(
        same(Err(Refusal::Invalid { too_large: true, message: "big".into() })).await,
        Err(Refusal::Invalid { too_large: true, message }) if message == "big"
    ));
    assert!(matches!(
        same(Err(Refusal::Invalid {
            too_large: false,
            message: "odd".into()
        }))
        .await,
        Err(Refusal::Invalid {
            too_large: false,
            ..
        })
    ));
    // What only a forwarding node can say is a failure on the wire.
    assert!(matches!(
        same(Err(Refusal::NoLeader)).await,
        Err(Refusal::Failed(_))
    ));
    assert!(matches!(
        same(Err(Refusal::Unreachable("x".into()))).await,
        Err(Refusal::Failed(_))
    ));
}

#[tokio::test]
async fn a_forwarded_answer_that_is_cut_short_or_lies_is_refused_not_followed() {
    use super::wire::{decode_forward, decode_forward_reply, encode_forward_reply};

    let done = vec![
        Done {
            applied: Applied::Added,
            lsn: 9,
        },
        Done {
            applied: Applied::Replaced,
            lsn: 10,
        },
        Done {
            applied: Applied::Removed,
            lsn: 11,
        },
        Done {
            applied: Applied::Ignored,
            lsn: u64::MAX,
        },
    ];
    let whole = through(encode_forward_reply(5, &Ok(done))).await.body;
    for len in 0..whole.len() {
        assert!(
            decode_forward_reply(whole.slice(..len)).is_err(),
            "{len} of {} bytes",
            whole.len()
        );
    }
    let mut lying = whole.to_vec();
    lying[9..13].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(decode_forward_reply(Bytes::from(lying)).is_err());
    let mut odd = whole.to_vec();
    odd[13] = 9;
    assert!(
        decode_forward_reply(Bytes::from(odd)).is_err(),
        "a status that is none"
    );
    let mut odd = whole.to_vec();
    odd[8] = 77;
    assert!(
        decode_forward_reply(Bytes::from(odd)).is_err(),
        "an answer of no kind"
    );
    assert!(decode_forward(Bytes::from_static(&[1, 2, 3])).is_err());
}

/// Bring a group that has just agreed on its leader to where writes are taken:
/// the leader takes none until a quorum has answered it, and a follower
/// forwards none until it knows the members. A write of the leader's own and
/// one through each follower are made, and the counters of forwarded writes are
/// set to 0 again, so that a test counts only its own.
async fn warmed_up(h: &Harness, leader: u64, followers: &[u64]) {
    made_eventually(&h.running[&leader].writes, &upsert(9_999, 1, &[(9, 9)])).await;
    for &id in followers {
        made_eventually(&h.running[&id].writes, &upsert(9_990 + id, 1, &[(9, 9)])).await;
    }
    for id in [1, 2, 3] {
        let stats = h.stats(id);
        for counted in [
            &stats.forwards_sent,
            &stats.forward_failures,
            &stats.forwards_received,
            &stats.forwards_refused,
        ] {
            counted.store(0, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_forwards_writes_to_the_leader_and_answers_as_the_leader_does() {
    let mut h = Harness::new(
        "forwarding",
        &[1, 2, 3],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let leader = agree_on_the_leader(&h).await;
    let followers: Vec<u64> = [1, 2, 3].into_iter().filter(|&id| id != leader).collect();
    warmed_up(&h, leader, &followers).await;
    let mut rng = Rng(seed());
    let mut rows = Vec::new();
    let rows_of = |n: usize, rng: &mut Rng| -> Vec<(u32, u32)> {
        (0..n as u32).map(|i| (rng.below(300) as u32, i)).collect()
    };

    // Written through each node in turn: the same answers, at positions that
    // grow; written again, ignored, at later ones.
    let mut last = 0;
    for (n, id) in [leader, followers[0], followers[1]].into_iter().enumerate() {
        let these = rows_of(30 + n, &mut rng);
        let batch = upsert(n as u64, 1, &these);
        let first = made(h.running[&id].writes.write(&batch).await);
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].applied, Applied::Added, "through node {id}");
        assert!(first[0].lsn > last, "positions grow");
        last = first[0].lsn;
        let again = made(h.running[&id].writes.write(&batch).await);
        assert_eq!(again[0].applied, Applied::Ignored, "through node {id}");
        assert!(again[0].lsn > last);
        last = again[0].lsn;
        rows.push(these);
    }

    // A batch through a follower: each operation's answer, in order, at the
    // positions the leader gave them.
    let mut builder = BatchBuilder::new();
    builder
        .upsert(&cluster::key_of(10), 1, rows_of(20, &mut rng))
        .upsert(&cluster::key_of(11), 1, rows_of(20, &mut rng))
        .remove(&cluster::key_of(10), 2)
        .remove(&cluster::key_of(12), 1);
    let batch = Batch::parse(Bytes::from(builder.finish()), MAX_ROWS).expect("a batch");
    let done = made(h.running[&followers[0]].writes.write(&batch).await);
    let statuses: Vec<Applied> = done.iter().map(|d| d.applied).collect();
    assert_eq!(
        statuses,
        [
            Applied::Added,
            Applied::Added,
            Applied::Removed,
            Applied::Removed
        ]
    );
    for pair in done.windows(2) {
        assert_eq!(pair[1].lsn, pair[0].lsn + 1, "consecutive positions");
    }
    assert!(done[0].lsn > last);
    last = done[3].lsn;

    // Many at once through one follower share its connection to the leader.
    let writes = h.running[&followers[0]].writes.clone();
    let mut tasks = Vec::new();
    for n in 0..100u64 {
        let writes = writes.clone();
        let batch = upsert(100 + n, 1, &rows_of(25, &mut rng));
        tasks.push(tokio::spawn(
            async move { made(writes.write(&batch).await) },
        ));
    }
    let mut positions = std::collections::BTreeSet::new();
    for task in tasks {
        let done = task.await.expect("a write");
        assert_eq!(done[0].applied, Applied::Added);
        assert!(
            positions.insert(done[0].lsn),
            "every write has a position of its own"
        );
        last = last.max(done[0].lsn);
    }
    assert_eq!(positions.len(), 100);

    let nodes = Arc::new(h.nodes());
    applied_everywhere(&nodes, last).await;
    let queries = clips(&mut rng, &rows);
    assert_equal(&nodes, &queries).await;

    // What was counted: this follower sent 2 + 1 + 100, the other 2, and the
    // leader took all 105 and sent none.
    assert_eq!(counter(&h.stats(followers[0]).forwards_sent), 103);
    assert_eq!(counter(&h.stats(followers[1]).forwards_sent), 2);
    assert_eq!(counter(&h.stats(leader).forwards_received), 105);
    assert_eq!(counter(&h.stats(leader).forwards_sent), 0);
    for id in [1, 2, 3] {
        assert_eq!(counter(&h.stats(id).forward_failures), 0);
        assert_eq!(counter(&h.stats(id).forwards_refused), 0);
    }
    h.stop_all().await;
}

/// A forward frame for the batch body `batch`, id 1.
fn forward_frame(batch: &[u8]) -> Out {
    super::wire::encode_forward(1, &Bytes::copy_from_slice(batch))
}

/// The answer to a forward frame on `conn`.
async fn forward_answer(conn: &mut super::client::Conn, frame: Out) -> Answer {
    conn.send(frame).await.expect("sent");
    let reply = conn.recv(Duration::from_secs(10)).await.expect("a reply");
    assert_eq!(reply.kind, kind::FORWARD | kind::REPLY);
    let (id, answer) = super::wire::decode_forward_reply(reply.body).expect("an answer");
    assert_eq!(id, 1);
    answer
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_leader_appends_nothing_it_has_not_decoded() {
    let mut h = Harness::new(
        "undecodable",
        &[1, 2, 3],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let leader = agree_on_the_leader(&h).await;
    let follower = [1, 2, 3]
        .into_iter()
        .find(|&id| id != leader)
        .expect("a follower");
    let last_log = |h: &Harness| {
        h.running[&leader]
            .node
            .raft
            .metrics()
            .borrow_watched()
            .last_log_index
    };
    // A peer's connection, as a follower makes it.
    let mut conn = super::client::Conn::open(
        &h.running[&follower].net,
        &h.listen[&leader].to_string(),
        Role::Forward,
    )
    .await
    .expect("a connection");

    let good = upsert(1, 1, &[(1, 1), (2, 2)]);
    let good = good.as_bytes();
    let mut removal_with_rows = vec![2u8];
    removal_with_rows.extend_from_slice(&[0; 16]);
    removal_with_rows.extend_from_slice(&1u64.to_le_bytes());
    removal_with_rows.extend_from_slice(&1u32.to_le_bytes());
    removal_with_rows.extend_from_slice(&[0; 8]);
    let mut no_rows = good[..29].to_vec();
    no_rows[25..29].copy_from_slice(&0u32.to_le_bytes());
    let mut too_many = good[..29].to_vec();
    too_many[25..29].copy_from_slice(&(MAX_ROWS as u32 + 1).to_le_bytes());
    let mut after = good.to_vec();
    after.push(1);
    let bad: [(&str, Vec<u8>, bool); 7] = [
        ("an empty batch", Vec::new(), false),
        ("cut short", good[..good.len() - 1].to_vec(), false),
        (
            "an operation that is none",
            [vec![9u8], good[1..].to_vec()].concat(),
            false,
        ),
        ("a removal with rows", removal_with_rows, false),
        ("an upsert with no rows", no_rows, false),
        ("a tag and nothing after it", after, false),
        ("more rows than the limit", too_many, true),
    ];
    // The leader takes no write until a quorum has answered it.
    made_eventually(&h.running[&leader].writes, &upsert(9_998, 1, &[(9, 9)])).await;
    let before = last_log(&h);
    for (what, body, big) in bad {
        match forward_answer(&mut conn, forward_frame(&body)).await {
            Err(Refusal::Invalid { too_large, message }) => {
                assert_eq!(too_large, big, "{what}: {message}");
            }
            other => panic!("{what}: {other:?}"),
        }
    }
    assert_eq!(last_log(&h), before, "nothing was appended");
    assert_eq!(counter(&h.stats(leader).forwards_refused), 7);

    // The connection is as good as it was: a whole batch is written.
    let answer = forward_answer(&mut conn, forward_frame(good)).await;
    assert_eq!(made(answer)[0].applied, Applied::Added);
    assert_eq!(last_log(&h), before.map(|n| n + 1));

    // A frame that is not even a forward of an id is no write, and ends the
    // connection with a reason.
    conn.send(Out::with_body(kind::FORWARD, &[1, 2, 3]))
        .await
        .expect("sent");
    assert!(conn.recv(Duration::from_secs(10)).await.is_err());
    // And a forwarded write on a connection that is not for writes ends it.
    let mut replication = super::client::Conn::open(
        &h.running[&follower].net,
        &h.listen[&leader].to_string(),
        Role::Replication,
    )
    .await
    .expect("a connection");
    replication.send(forward_frame(good)).await.expect("sent");
    assert!(replication.recv(Duration::from_secs(10)).await.is_err());
    assert_eq!(last_log(&h), before.map(|n| n + 1), "still nothing else");
    h.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_knows_no_leader_refuses_a_write_at_once_and_one_whose_leader_is_gone_does_not_dial_again_and_again()
 {
    let mut h = Harness::new(
        "no-leader",
        &[1, 2, 3],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    // Started, not initialized: nobody leads and nobody will.
    h.start_all().await;
    let batch = upsert(1, 1, &[(1, 1)]);
    let started = std::time::Instant::now();
    assert!(matches!(
        h.running[&1].writes.write(&batch).await,
        Err(Refusal::NoLeader)
    ));
    assert!(
        started.elapsed() < cluster::patience(Duration::from_millis(200)),
        "refused at once"
    );
    h.stop_all().await;

    // A leader that nobody answers for: the first write dials and fails; the
    // ones that follow are refused without a dial for a moment.
    let net = h.net(1);
    let forwarder = super::forward::Forwarder::new(net.clone());
    let nowhere = |_: u64| Some("127.0.0.1:1".to_string());
    let body = batch.shared_body();
    for _ in 0..3 {
        assert!(matches!(
            forwarder.forward(2, &nowhere, &body).await,
            Err(Refusal::Unreachable(_))
        ));
    }
    assert_eq!(
        counter(&net.stats.dial_failures),
        1,
        "one dial for three writes"
    );
    assert_eq!(counter(&net.stats.forwards_sent), 3);
    assert_eq!(counter(&net.stats.forward_failures), 3);
    // Another leader is another matter, and so is a leader that is not a member.
    assert!(matches!(
        forwarder.forward(3, &nowhere, &body).await,
        Err(Refusal::Unreachable(_))
    ));
    assert_eq!(counter(&net.stats.dial_failures), 2);
    assert!(matches!(
        forwarder.forward(4, &|_: u64| None, &body).await,
        Err(Refusal::Unreachable(why)) if why.contains("not a member")
    ));
    // After the moment, the dial is tried again.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(matches!(
        forwarder.forward(2, &nowhere, &body).await,
        Err(Refusal::Unreachable(_))
    ));
    assert_eq!(counter(&net.stats.dial_failures), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_to_a_follower_while_the_leader_is_replaced_are_refused_to_be_tried_again_and_then_succeed()
 {
    let mut h = Harness::new(
        "election",
        &[1, 2, 3],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let leader = agree_on_the_leader(&h).await;
    let survivors: Vec<u64> = [1, 2, 3].into_iter().filter(|&id| id != leader).collect();
    made_eventually(&h.running[&survivors[0]].writes, &upsert(1, 1, &[(1, 1)])).await;

    // Something is in flight to the leader as it stops: its answer is a
    // refusal that says to try again, or the leader's own; never a loss the
    // caller is not told of.
    // The writer goes on until the new leader is known (an election takes as
    // long as the machine makes it), and the leader is stopped once one write
    // has been answered, so that "some were written before" holds on a busy
    // machine too.
    let writes = h.running[&survivors[0]].writes.clone();
    let (over, answered) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicU64::new(0)),
    );
    let pending = tokio::spawn({
        let (over, answered) = (over.clone(), answered.clone());
        async move {
            let mut seen = Vec::new();
            for n in 0..5_000u64 {
                if over.load(SeqCst) {
                    break;
                }
                let answer = writes.write(&upsert(1_000 + n, 1, &[(n as u32, 1)])).await;
                if answer.is_ok() {
                    answered.fetch_add(1, SeqCst);
                }
                seen.push(answer);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            seen
        }
    });
    eventually("a write to be answered before the leader stops", || {
        (answered.load(SeqCst) > 0).then_some(())
    })
    .await;
    h.stop(leader).await;

    // A client that tries again gets through once another node leads.
    let started = std::time::Instant::now();
    let mut refusals = 0;
    let done = loop {
        match h.running[&survivors[1]]
            .writes
            .write(&upsert(2, 1, &[(2, 2)]))
            .await
        {
            Ok(done) => break done,
            Err(
                Refusal::NoLeader
                | Refusal::Unreachable(_)
                | Refusal::NotLeader(_)
                | Refusal::Discarded(_),
            ) => refusals += 1,
            Err(other) => panic!("a refusal that is not one to try again: {other:?}"),
        }
        assert!(
            started.elapsed() < cluster::patience(Duration::from_secs(20)),
            "no leader in 20 s"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(done[0].applied, Applied::Added);
    let new_leader = agree_on_the_leader(&h).await;
    assert_ne!(new_leader, leader);
    eprintln!("{refusals} refusals over {:?}", started.elapsed());

    // What the first follower sent while it happened: every write either has
    // its answer or was refused for the client to send again; sent again, each
    // lands (ignored when it had).
    over.store(true, SeqCst);
    let seen = pending.await.expect("the writer ends");
    assert!(seen.iter().any(Result::is_ok), "some were written before");
    for (n, answer) in seen.iter().enumerate() {
        match answer {
            Ok(_)
            | Err(
                Refusal::NoLeader
                | Refusal::Unreachable(_)
                | Refusal::NotLeader(_)
                | Refusal::Discarded(_),
            ) => {}
            Err(other) => panic!("write {n}: {other:?}"),
        }
        let again = h.running[&survivors[0]]
            .writes
            .write(&upsert(1_000 + n as u64, 1, &[(n as u32, 1)]))
            .await;
        let again = made(again);
        assert!(matches!(
            again[0].applied,
            Applied::Added | Applied::Ignored
        ));
        if answer.is_ok() {
            assert_eq!(again[0].applied, Applied::Ignored, "write {n} had landed");
        }
    }
    h.stop_all().await;
}

// Membership.

/// Wait until `condition` gives something, for up to 30 s.
async fn eventually<T>(what: &str, mut condition: impl FnMut() -> Option<T>) -> T {
    let started = std::time::Instant::now();
    while started.elapsed() < cluster::patience(Duration::from_secs(30)) {
        if let Some(found) = condition() {
            return found;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("gave up waiting for {what}");
}

/// The leader the running nodes `ids` agree on.
async fn leader_of(h: &Harness, ids: &[u64]) -> u64 {
    eventually("the nodes to agree on a leader", || {
        let seen: Vec<Option<u64>> = ids.iter().map(|id| h.running[id].writes.leader()).collect();
        let leader = seen.first().copied().flatten()?;
        (seen.iter().all(|&s| s == Some(leader))
            && h.running
                .get(&leader)
                .is_some_and(|r| r.node.raft.is_leader()))
        .then_some(leader)
    })
    .await
}

fn addr(h: &Harness, id: u64) -> String {
    h.dial[&id].to_string()
}

/// A TCP proxy that counts what connects to it.
fn counted(proxy: &Proxy) -> u64 {
    proxy.accepted.load(SeqCst)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_dials_a_leader_that_the_membership_moves_and_lets_go_of_the_old_address() {
    let mut h = Harness::new(
        "moved",
        &[1, 2, 3],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let leader = agree_on_the_leader(&h).await;
    let follower = [1, 2, 3]
        .into_iter()
        .find(|&id| id != leader)
        .expect("a follower");
    warmed_up(&h, leader, &[follower]).await;
    let writes = h.running[&follower].writes.clone();
    let dialed = |h: &Harness| counter(&h.stats(follower).dialed);

    // The leader is at a proxy, as far as the membership says. The follower
    // holds a connection to the address it had; the write that comes next
    // goes to the new one, though the leader is the same node.
    let proxy = Proxy::start(h.listen[&leader]).await;
    let admin = h.running[&leader].admin.clone();
    assert!(
        admin
            .put(leader, &proxy.addr.to_string())
            .await
            .expect("a change")
    );
    eventually("the follower to learn of the move", || {
        writes.is_at(leader, &proxy.addr.to_string()).then_some(())
    })
    .await;
    assert_eq!(counted(&proxy), 0);
    made(writes.write(&upsert(1, 1, &[(1, 1)])).await);
    assert_eq!(counted(&proxy), 1, "the write went through the new address");

    // And back. The task that looks every half second is what lets go of
    // the connection to the proxy, before any write needs another.
    assert!(
        admin
            .put(leader, &addr(&h, leader))
            .await
            .expect("a change")
    );
    eventually("the follower to learn of the move back", || {
        writes.is_at(leader, &addr(&h, leader)).then_some(())
    })
    .await;
    writes.follow();
    let before = dialed(&h);
    made(writes.write(&upsert(2, 1, &[(2, 2)])).await);
    assert_eq!(
        dialed(&h),
        before + 1,
        "a connection to the old address was dialed"
    );
    assert_eq!(counted(&proxy), 1, "and the proxy was not used again");
    // The same address held is not dialed again.
    made(writes.write(&upsert(3, 1, &[(3, 3)])).await);
    assert_eq!(dialed(&h), before + 1);
    h.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(
    clippy::too_many_lines,
    reason = "one group walked through every change a member goes through"
)]
async fn a_node_is_added_as_a_learner_promoted_and_removed_one_change_at_a_time() {
    let mut rng = Rng(seed());
    let mut h = Harness::with_spares(
        "members",
        &[1, 2, 3],
        &[4],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    for id in [1, 2, 3] {
        h.start(id).await;
    }
    h.initialize().await;
    let leader = leader_of(&h, &[1, 2, 3]).await;
    let follower = [1, 2, 3]
        .into_iter()
        .find(|&id| id != leader)
        .expect("a follower");
    let mut versions = HashMap::new();
    let (ops, mut rows) = random_ops(&mut rng, 60, 20, &mut versions);
    let answers = write_all(&Arc::new(h.members_running()), ops, 3).await;
    applied_everywhere(
        &h.members_running(),
        *answers.keys().max().expect("answers"),
    )
    .await;

    // Only the leader changes the membership, and says who does.
    let admin = h.running[&leader].admin.clone();
    assert!(matches!(
        h.running[&follower].admin.put(4, &addr(&h, 4)).await,
        Err(Refused::NotLeader(Some(l))) if l == leader
    ));
    let view = admin.members();
    assert!(view.settled);
    assert_eq!(view.members.len(), 3);
    assert!(view.members.iter().all(|m| m.role == "voter"));
    assert_eq!(
        view.members
            .iter()
            .find(|m| m.id == leader)
            .expect("the leader")
            .lag,
        Some(0)
    );
    assert!(
        h.running[&follower]
            .admin
            .members()
            .members
            .iter()
            .all(|m| m.lag.is_none())
    );

    // A node that is not in the group is added as a learner, and asked again it
    // is added already.
    h.start(4).await;
    assert!(admin.put(4, &addr(&h, 4)).await.expect("added"));
    assert!(!admin.put(4, &addr(&h, 4)).await.expect("added already"));
    let learner = |h: &Harness| {
        let view = h.running[&leader].admin.members();
        view.members.into_iter().find(|m| m.id == 4)
    };
    assert_eq!(learner(&h).expect("a member").role, "learner");
    // It takes up from the start of the log: nothing was purged, nothing sent
    // as a checkpoint.
    let caught_up = eventually("the learner to catch up", || {
        learner(&h).filter(|m| m.lag == Some(0) && m.matched.is_some())
    })
    .await;
    assert!(caught_up.matched >= answers.keys().max().copied());
    assert_eq!(counter(&h.stats(leader).snapshots_sent), 0);
    let status = h.running[&leader]
        .node
        .raft
        .metrics()
        .borrow_watched()
        .clone();
    let replicas = crate::raft::admin::replicas(&status).expect("the leader reports");
    assert!(
        replicas
            .iter()
            .any(|r| r.node == 4 && r.role == "learner" && r.lag == 0)
    );

    // An address is one member's.
    assert!(matches!(
        admin.put(5, &addr(&h, 4)).await,
        Err(Refused::AddressTaken(4))
    ));
    assert!(matches!(
        admin.put(4, &addr(&h, 1)).await,
        Err(Refused::AddressTaken(1))
    ));

    // Promotion needs a member that is caught up; a voter is one already.
    assert!(matches!(
        admin.promote(9, 1_000).await,
        Err(Refused::NotAMember)
    ));
    assert!(matches!(
        admin.promote(9, 1_000).await,
        Err(Refused::NotAMember)
    ));
    assert!(!admin.promote(leader, 0).await.expect("a voter already"));
    assert!(
        admin
            .put(5, "127.0.0.1:1")
            .await
            .expect("a learner that is not there")
    );
    assert!(matches!(
        admin.promote(5, 1_000).await,
        Err(Refused::NotCaughtUp {
            lag: None,
            max_lag: 1_000
        })
    ));
    assert!(admin.remove(5).await.expect("removed"));
    assert!(!admin.remove(5).await.expect("removed already"));
    // Those changes were committed without waiting for the learner.
    eventually("the learner to catch up again", || {
        learner(&h).filter(|m| m.lag == Some(0))
    })
    .await;
    assert!(admin.promote(4, 0).await.expect("promoted"));
    assert!(!admin.promote(4, 0).await.expect("promoted already"));
    let view = admin.members();
    assert!(view.settled);
    assert_eq!(
        view.members
            .iter()
            .filter(|m| m.role == "voter")
            .map(|m| m.id)
            .collect::<Vec<_>>(),
        [1, 2, 3, 4]
    );
    assert_eq!(
        counter(&h.stats(leader).snapshots_sent),
        0,
        "no checkpoint was sent to anyone"
    );

    // A voter leaves: the group of the others goes on and takes writes.
    let gone = [1, 2, 3]
        .into_iter()
        .find(|&id| id != leader && id != follower)
        .unwrap_or(follower);
    assert!(admin.remove(gone).await.expect("removed"));
    assert!(!admin.remove(gone).await.expect("removed already"));
    h.stop(gone).await;
    let others: Vec<u64> = [1, 2, 3, 4].into_iter().filter(|&id| id != gone).collect();
    let (ops, more) = random_ops(&mut rng, 20, 20, &mut versions);
    rows.extend(more);
    let mut last = 0;
    for op in &ops {
        let key_done = made_eventually(
            &h.running[&leader].writes,
            &Batch::parse(Bytes::from(op_body(op)), MAX_ROWS).expect("a batch"),
        )
        .await;
        last = last.max(key_done[0].lsn);
    }
    let nodes: Vec<Node> = others.iter().map(|id| h.running[id].node.clone()).collect();
    applied_everywhere(&nodes, last).await;
    let queries = clips(&mut rng, &rows);
    assert_equal(&Arc::new(nodes), &queries).await;

    // The leader itself leaves: it hands leadership to a voter that stays, and
    // the removal is made by that one, as it is sent again.
    let handed = admin.remove(leader).await;
    let Err(Refused::HandedOff(next)) = handed else {
        panic!("the leader is handed off first: {handed:?}");
    };
    assert_ne!(next, leader);
    assert!(
        h.running[&next]
            .admin
            .remove(leader)
            .await
            .expect("the new leader removes it")
    );
    h.stop(leader).await;
    let rest: Vec<u64> = others.iter().copied().filter(|&id| id != leader).collect();
    let next = leader_of(&h, &rest).await;
    assert_ne!(next, leader);
    let view = eventually("the new leader to be settled", || {
        let view = h.running[&next].admin.members();
        view.settled.then_some(view)
    })
    .await;
    assert_eq!(view.members.len(), rest.len());
    assert!(
        view.members
            .iter()
            .all(|m| m.role == "voter" && m.id != leader && m.id != gone)
    );
    made_eventually(&h.running[&next].writes, &upsert(777, 1, &[(7, 7)])).await;
    h.stop_all().await;
}

/// The body of the batch an operation is, as a client sends it.
fn op_body(op: &Operation) -> Vec<u8> {
    let mut body = vec![op.tag()];
    body.extend_from_slice(op.payload());
    body
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_change_is_refused_while_one_is_in_progress_and_a_change_that_cannot_commit_is_timed_out()
 {
    let mut h = Harness::with_spares(
        "one-at-a-time",
        &[1, 2, 3],
        &[],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let leader = agree_on_the_leader(&h).await;
    made_eventually(&h.running[&leader].writes, &upsert(1, 1, &[(1, 1)])).await;
    let admin = h.running[&leader].admin.clone();

    // Two at once: the first is made, the second is not queued behind it.
    let (first, second) = tokio::join!(admin.put(10, "127.0.0.1:1"), admin.put(11, "127.0.0.1:2"));
    assert!(matches!(first, Ok(true)), "{first:?}");
    assert!(matches!(second, Err(Refused::InProgress)), "{second:?}");
    // Asked again once the first is committed, the second is made.
    assert!(admin.put(11, "127.0.0.1:2").await.expect("made"));

    // A quorum that does not answer: the change is in the log and is not
    // committed, and the request is told so when its wait is up. Until it is
    // committed no other is made, whichever way it goes through.
    let followers: Vec<u64> = [1, 2, 3].into_iter().filter(|&id| id != leader).collect();
    let impatient = Admin::waiting(
        leader,
        &h.running[&leader].node.raft,
        Log::off(),
        Duration::from_millis(400),
    );
    for &id in &followers {
        h.stop(id).await;
    }
    assert!(matches!(
        impatient.put(12, "127.0.0.1:3").await,
        Err(Refused::Timeout)
    ));
    assert!(!impatient.members().settled);
    assert!(matches!(
        impatient.put(13, "127.0.0.1:4").await,
        Err(Refused::InProgress)
    ));
    assert!(matches!(
        impatient.remove(10).await,
        Err(Refused::InProgress)
    ));
    assert!(matches!(
        impatient.promote(11, 10).await,
        Err(Refused::InProgress)
    ));
    // Not even the one in the log: it is not known to have landed.
    assert!(matches!(
        impatient.put(12, "127.0.0.1:3").await,
        Err(Refused::InProgress)
    ));
    for &id in &followers {
        h.start(id).await;
    }
    eventually("the change to commit once a quorum is back", || {
        let leader = h.running.values().find(|r| r.node.raft.is_leader())?;
        let view = leader.admin.members();
        view.settled.then_some(view)
    })
    .await;
    let leader = h.leader().node.id;
    let admin = h.running[&leader].admin.clone();
    // The one that timed out is there, and asking for it again says so.
    let view = admin.members();
    assert!(
        view.members.iter().any(|m| m.id == 12),
        "it landed: {view:?}"
    );
    assert!(!admin.put(12, "127.0.0.1:3").await.expect("there already"));
    h.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_last_voter_stays_and_a_membership_that_is_joint_is_not_added_to() {
    let mut h = Harness::new(
        "last-voter",
        &[1],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let leader = leader_of(&h, &[1]).await;
    let admin = h.running[&leader].admin.clone();
    // A leader that was elected a moment ago has committed nothing of its own
    // yet: the membership it has is not settled.
    eventually("the leader to settle", || {
        admin.members().settled.then_some(())
    })
    .await;
    let removed = admin.remove(1).await;
    assert!(matches!(removed, Err(Refused::LastVoter)), "{removed:?}");
    assert!(admin.put(2, "127.0.0.1:1").await.expect("made"));
    assert!(admin.put(3, "127.0.0.1:2").await.expect("made"));
    assert!(matches!(admin.remove(1).await, Err(Refused::LastVoter)));

    // A membership that is joint (which only a tool that writes it by hand
    // makes: a voter changes one at a time here) is reported, and nothing is
    // added to it.
    let raft = h.running[&leader].node.raft.clone();
    let observed = raft.metrics().borrow_watched().membership_config.clone();
    let nodes: BTreeMap<u64, BasicNode> = observed
        .membership()
        .nodes()
        .map(|(&id, node)| (id, node.clone()))
        .collect();
    // The voters are the same in both, so that the one voter there is commits it.
    let joint = Membership::new(vec![[1].into(), [1].into()], nodes).expect("a membership");
    raft.append_membership(
        joint,
        EntryPayload::Blank,
        std::iter::empty::<openraft::Precondition<crate::raft::TypeConfig>>(),
    )
    .await
    .expect("a joint membership is written");
    // Until it is committed a change is refused as in progress; once it is, as
    // joint.
    eventually("the joint membership to commit", || {
        let metrics = raft.metrics().borrow_watched().clone();
        let stored = &metrics.membership_config;
        (stored.log_id().map(|id| id.index) > observed.log_id().map(|id| id.index)
            && metrics.committed_membership_config.log_id() == stored.log_id())
        .then_some(())
    })
    .await;
    assert!(matches!(
        admin.put(4, "127.0.0.1:3").await,
        Err(Refused::Joint)
    ));
    assert!(matches!(admin.remove(3).await, Err(Refused::Joint)));
    assert!(matches!(admin.promote(3, 1).await, Err(Refused::Joint)));
    let status = raft.metrics().borrow_watched().clone();
    assert!(crate::raft::admin::changing(&status));
    h.stop_all().await;
}

/// What a write through a follower pays for noticing that the leader's address
/// moved: one look at the membership openraft publishes. A measurement:
/// `cargo test --release --lib -- --ignored --nocapture what_the_address_check`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement"]
async fn what_the_address_check_costs_a_write_through_a_follower() {
    const CALLS: u32 = 20_000_000;
    let mut h = Harness::new(
        "address-check",
        &[1, 2, 3],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let leader = agree_on_the_leader(&h).await;
    let follower = [1, 2, 3]
        .into_iter()
        .find(|&id| id != leader)
        .expect("a follower");
    let writes = h.running[&follower].writes.clone();
    let at = addr(&h, leader);
    let mut found = 0_u32;
    let mut rounds = Vec::new();
    for _ in 0..7 {
        let started = std::time::Instant::now();
        for _ in 0..CALLS {
            found +=
                u32::from(std::hint::black_box(&writes).is_at(leader, std::hint::black_box(&at)));
        }
        let checked = started.elapsed();
        let started = std::time::Instant::now();
        for _ in 0..CALLS {
            found += u32::from(std::hint::black_box(&writes).leader().is_some());
        }
        let routed = started.elapsed();
        rounds.push((
            checked.as_secs_f64() * 1e9 / f64::from(CALLS),
            routed.as_secs_f64() * 1e9 / f64::from(CALLS),
        ));
    }
    assert_eq!(found, 14 * CALLS);
    for (checked, routed) in &rounds {
        eprintln!(
            "is_at {checked:.1} ns a call; the leader's id (a read of the same watch) {routed:.1} ns"
        );
    }
    h.stop_all().await;
}

/// What a write through a follower pays for being let go when the leader it was
/// sent to is not the leader any more (`Writes::forward_while_leading`): a clone
/// of the watch that carries the node's state, a future that waits on it, and a
/// `select` of that and the forward. Measured around a forward that is ready at
/// once (so the whole of the forward's own cost is left out), against the same
/// forward awaited alone; the forwarded hop it is added to takes 30 to 70 us. A
/// measurement: `cargo test --release --lib -- --ignored --nocapture
/// what_letting_a_forwarded_write_go_costs`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a measurement"]
async fn what_letting_a_forwarded_write_go_costs() {
    use std::hint::black_box;
    const CALLS: u32 = 5_000_000;
    fn forward(n: u32) -> std::future::Ready<u32> {
        std::future::ready(black_box(n))
    }
    let (_sender, status) = tokio::sync::watch::channel(1_u64);
    let mut rounds = Vec::new();
    for _ in 0..7 {
        let started = std::time::Instant::now();
        let mut sum = 0_u64;
        for n in 0..CALLS {
            sum += u64::from(forward(black_box(n)).await);
        }
        let alone = started.elapsed();
        let started = std::time::Instant::now();
        for n in 0..CALLS {
            let mut watched = black_box(&status).clone();
            let moved = async {
                while watched.changed().await.is_ok() {
                    if *watched.borrow() != 1 {
                        return;
                    }
                }
                std::future::pending::<()>().await;
            };
            let answer = tokio::select! {
                answer = forward(black_box(n)) => Some(answer),
                () = moved => None,
            };
            sum += u64::from(answer.unwrap_or(0));
        }
        let released = started.elapsed();
        black_box(sum);
        rounds.push((
            alone.as_secs_f64() * 1e9 / f64::from(CALLS),
            released.as_secs_f64() * 1e9 / f64::from(CALLS),
        ));
    }
    for (alone, released) in &rounds {
        eprintln!(
            "forward alone {alone:.1} ns; with the watch and the select {released:.1} ns; added {:.1} ns",
            released - alone
        );
    }
}

#[test]
fn the_timers_of_the_tests_keep_their_proportions_as_the_machine_slows() {
    let config = cluster::raft_config(10, 5);
    // Measured when the config was made: 1 at rest, up to 8 on a machine that
    // is oversubscribed, and only ever more later.
    assert!((1..=8).contains(&cluster::slowness()));
    assert_eq!(config.heartbeat_interval % 40, 0);
    assert_eq!(config.election_timeout_min, config.heartbeat_interval * 5);
    assert_eq!(config.election_timeout_max, config.election_timeout_min * 2);
    assert_eq!(
        cluster::patience(Duration::from_secs(2)),
        Duration::from_secs(2) * cluster::slowness()
    );
}

// Leadership, failure and the disk.

impl Harness {
    /// The node `id`'s log fails every sync from now on.
    fn fail_sync(&self, id: u64) {
        self.failing[&id].store(true, SeqCst);
    }

    /// The disk of node `id` is `percent` full.
    fn fill(&self, id: u64, percent: u64) {
        self.running[&id].room.disk.observe(
            0,
            Usage {
                total: 1_000,
                used: percent * 10,
                avail: 1_000 - percent * 10,
            },
        );
    }

    /// Let go of a node that failed, which cannot be stopped as one that
    /// runs: its raft has stopped already.
    async fn abandon(&mut self, id: u64) {
        let running = self.running.remove(&id).expect("a running node");
        running.server.stop().await;
        let _ = running.node.raft.shutdown().await;
        let machine = running.node.machine.clone();
        tokio::task::spawn_blocking(move || machine.stop())
            .await
            .expect("the state machine stops");
    }
}

/// The voters other than `id`, in order.
fn others(id: u64) -> Vec<u64> {
    [1, 2, 3].into_iter().filter(|&n| n != id).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transfer_hands_leadership_to_the_voter_asked_for_and_asked_again_changes_nothing() {
    let mut h = Harness::with_spares(
        "handoff",
        &[1, 2, 3],
        &[4],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    for id in [1, 2, 3] {
        h.start(id).await;
    }
    h.initialize().await;
    let first = leader_of(&h, &[1, 2, 3]).await;
    let (to, other) = (others(first)[0], others(first)[1]);
    made_eventually(&h.running[&first].writes, &upsert(1, 1, &[(1, 1), (2, 2)])).await;

    // A node that does not lead names the leader that does.
    let refused = h.running[&other].admin.transfer(Some(to)).await;
    assert!(
        matches!(refused, Err(Refused::NotLeader(Some(l))) if l == first),
        "{refused:?}"
    );
    // Not a member, and not a voter.
    let refused = h.running[&first].admin.transfer(Some(9)).await;
    assert!(matches!(refused, Err(Refused::NotAMember)), "{refused:?}");
    h.start(4).await;
    assert!(
        h.running[&first]
            .admin
            .put(4, &addr(&h, 4))
            .await
            .expect("added")
    );
    let refused = h.running[&first].admin.transfer(Some(4)).await;
    assert!(matches!(refused, Err(Refused::NotAVoter)), "{refused:?}");
    // While another change is being served, the one at a time rule holds.
    {
        let _held = h.running[&first].admin.hold();
        let refused = h.running[&first].admin.transfer(Some(to)).await;
        assert!(matches!(refused, Err(Refused::InProgress)), "{refused:?}");
    }

    let done = h.running[&first]
        .admin
        .transfer(Some(to))
        .await
        .expect("handed over");
    assert_eq!(done, Handoff { to, moved: true });
    assert!(h.running[&to].node.raft.is_leader());
    assert!(!h.running[&first].node.raft.is_leader());
    // Asked again, of the old leader and of the new one, it is an answer: of a
    // node once it knows who leads (a follower hears of the new leader with its
    // first heartbeat, which a busy machine may be late with).
    assert_eq!(leader_of(&h, &[first, to, other]).await, to);
    for node in [first, to, other] {
        let again = h.running[&node].admin.transfer(Some(to)).await;
        assert_eq!(again.expect("an answer"), Handoff { to, moved: false });
    }
    // Another voter asked of the old leader: it names the one that leads.
    let refused = h.running[&first].admin.transfer(Some(other)).await;
    assert!(
        matches!(refused, Err(Refused::NotLeader(Some(l))) if l == to),
        "{refused:?}"
    );
    assert_eq!(h.running[&first].admin.transfers(), 1);
    assert_eq!(h.running[&to].admin.transfers(), 0);
    // The group takes writes under the new leader, through any node.
    for node in [first, to, other] {
        made_eventually(&h.running[&node].writes, &upsert(10 + node, 1, &[(3, 3)])).await;
    }
    h.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transfer_without_a_name_picks_a_voter_that_answers_and_one_that_is_down_is_not_asked() {
    let mut h = Harness::new(
        "successor",
        &[1, 2, 3],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let first = leader_of(&h, &[1, 2, 3]).await;
    let (down, up) = (others(first)[0], others(first)[1]);
    made_eventually(&h.running[&first].writes, &upsert(1, 1, &[(1, 1), (2, 2)])).await;
    h.stop(down).await;
    // The leader has not heard from it for longer than a node is taken to be
    // reachable: it is not asked to lead, named or not.
    let admin = h.running[&first].admin.clone();
    eventually("the leader to find the node silent", || {
        matches!(
            h.running[&first].node.raft.metrics().borrow_watched().heartbeat.as_ref().and_then(|b| b.get(&down).copied().flatten()),
            Some(at) if at.elapsed() > Duration::from_millis(h.config.election_timeout_min * 2)
        )
        .then_some(())
    })
    .await;
    let refused = admin.transfer(Some(down)).await;
    assert!(
        matches!(refused, Err(Refused::Silent { silent: Some(_) })),
        "{refused:?}"
    );
    let done = admin.transfer(None).await.expect("handed over");
    assert_eq!(
        done,
        Handoff {
            to: up,
            moved: true
        }
    );
    assert!(h.running[&up].node.raft.is_leader());
    // With the other voter down and no one left to take over, nothing moves.
    h.stop(first).await;
    let alone = h.running[&up].admin.clone();
    eventually("the leader to find the node silent", || {
        matches!(
            h.running[&up].node.raft.metrics().borrow_watched().heartbeat.as_ref().and_then(|b| b.get(&first).copied().flatten()),
            Some(at) if at.elapsed() > Duration::from_millis(h.config.election_timeout_min * 2)
        )
        .then_some(())
    })
    .await;
    let refused = alone.transfer(None).await;
    assert!(matches!(refused, Err(Refused::NoSuccessor)), "{refused:?}");
    h.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_steps_down_to_a_voter_that_can_lead_and_does_not_wait_long_for_one() {
    let mut h = Harness::new(
        "step-down",
        &[1, 2, 3],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let first = leader_of(&h, &[1, 2, 3]).await;
    made_eventually(&h.running[&first].writes, &upsert(1, 1, &[(1, 1), (2, 2)])).await;
    // A node that does not lead has nothing to hand over.
    let follower = others(first)[0];
    h.running[&follower].admin.step_down().await;
    assert!(h.running[&first].node.raft.is_leader());

    // A change that is under way is let finish.
    let admin = h.running[&first].admin.clone();
    let held = admin.hold();
    let stepping = tokio::spawn({
        let admin = admin.clone();
        async move { admin.step_down().await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!stepping.is_finished(), "a change is under way");
    drop(held);
    stepping.await.expect("it steps down");
    assert_eq!(admin.transfers(), 1);
    let next = leader_of(&h, &[1, 2, 3]).await;
    assert_ne!(next, first);

    // The last to stop has no one to hand to, and goes on with its stop.
    for id in others(next) {
        h.stop(id).await;
    }
    let last = h.running[&next].admin.clone();
    tokio::time::timeout(cluster::patience(Duration::from_secs(10)), last.step_down())
        .await
        .expect("it gives up");
    assert_eq!(last.transfers(), 0);
    h.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transfer_under_write_load_loses_no_acknowledged_write_and_the_writes_wait_a_moment() {
    let mut rng = Rng(seed());
    let mut h = Harness::new(
        "handoff-load",
        &[1, 2, 3],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let nodes = Arc::new(h.nodes());
    let first = leader_of(&h, &[1, 2, 3]).await;
    made_eventually(&h.running[&first].writes, &upsert(1, 1, &[(1, 1), (2, 2)])).await;

    // Four clients write for as long as the hand-offs take, each through its
    // own node's writes, as clients do, sending a refused write again.
    let stop = Arc::new(AtomicBool::new(false));
    let mut clients = Vec::new();
    for client in 0..4u64 {
        let (writes, stop) = (h.running[&(client % 3 + 1)].writes.clone(), stop.clone());
        clients.push(tokio::spawn(async move {
            let mut done: Vec<(std::time::Instant, u64)> = Vec::new();
            let mut n = 0u64;
            while !stop.load(SeqCst) {
                n += 1;
                let rows: Vec<(u32, u32)> = (0..20)
                    .map(|i| (client as u32 * 1000 + i, n as u32))
                    .collect();
                let batch = upsert(1_000 + client * 100_000 + n, 1, &rows);
                let answered = made_eventually(&writes, &batch).await;
                done.push((std::time::Instant::now(), answered[0].lsn));
            }
            done
        }));
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    // Three hand-offs, to a voter each time that the leader is not.
    let began = std::time::Instant::now();
    for _ in 0..3 {
        let leader = leader_of(&h, &[1, 2, 3]).await;
        h.running[&leader]
            .admin
            .transfer(None)
            .await
            .expect("handed over");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    stop.store(true, SeqCst);
    let mut all = Vec::new();
    for client in clients {
        all.extend(client.await.expect("a client"));
    }
    all.sort_by_key(|&(at, _)| at);
    // The longest the writes went unanswered, all clients together, within the
    // hand-offs.
    let gap = all
        .windows(2)
        .filter(|w| w[0].0 >= began)
        .map(|w| w[1].0.duration_since(w[0].0))
        .max()
        .expect("writes");
    eprintln!(
        "{} writes, the longest quiet through 3 hand-offs: {gap:?}",
        all.len()
    );
    assert!(
        gap < cluster::patience(Duration::from_secs(2)),
        "writes were held {gap:?}"
    );
    // Every acknowledged write is on every node, and the nodes end equal.
    let last = all.iter().map(|&(_, lsn)| lsn).max().expect("writes");
    applied_everywhere(&nodes, last).await;
    let rows: Vec<Vec<(u32, u32)>> = (0..30)
        .map(|n| (0..20).map(|i| (n * 31 + i, n)).collect())
        .collect();
    for (n, rows) in rows.iter().enumerate() {
        made_eventually(
            &h.running[&first].writes,
            &upsert(900_000 + n as u64, 1, rows),
        )
        .await;
    }
    applied_everywhere(&nodes, last + 30).await;
    let queries = clips(&mut rng, &rows);
    assert_equal(&nodes, &queries).await;
    let handoffs: u64 = h.running.values().map(|r| r.admin.transfers()).sum();
    assert_eq!(handoffs, 3);
    h.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_the_leader_hands_leadership_off_first_and_the_new_leader_removes_it() {
    let mut h = Harness::new(
        "remove-leader",
        &[1, 2, 3],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let first = leader_of(&h, &[1, 2, 3]).await;
    made_eventually(&h.running[&first].writes, &upsert(1, 1, &[(1, 1), (2, 2)])).await;
    eventually("the leader to settle", || {
        h.running[&first].admin.members().settled.then_some(())
    })
    .await;

    let handed = h.running[&first].admin.remove(first).await;
    let Err(Refused::HandedOff(to)) = handed else {
        panic!("{handed:?}");
    };
    assert_ne!(to, first);
    assert!(h.running[&to].node.raft.is_leader());
    assert_eq!(h.running[&first].admin.transfers(), 1);
    // Nothing was removed yet: the old leader is a member, and a follower.
    assert_eq!(h.running[&to].admin.members().members.len(), 3);
    // The same request sent to the old leader names the one that leads now.
    let again = h.running[&first].admin.remove(first).await;
    assert!(
        matches!(again, Err(Refused::NotLeader(Some(l))) if l == to),
        "{again:?}"
    );
    // The new leader removes it, once; asked again, it is gone already.
    eventually("the new leader to settle", || {
        h.running[&to].admin.members().settled.then_some(())
    })
    .await;
    assert!(h.running[&to].admin.remove(first).await.expect("removed"));
    assert!(
        !h.running[&to]
            .admin
            .remove(first)
            .await
            .expect("removed already")
    );
    let view = h.running[&to].admin.members();
    assert_eq!(view.members.len(), 2);
    assert!(view.members.iter().all(|m| m.id != first));
    h.stop(first).await;
    let rest = others(first);
    let leader = leader_of(&h, &rest).await;
    made_eventually(&h.running[&leader].writes, &upsert(2, 1, &[(5, 5)])).await;
    h.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voter_is_not_removed_while_the_voters_that_would_remain_do_not_answer_by_a_majority() {
    let mut h = Harness::new(
        "quorum",
        &[1, 2, 3],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let leader = leader_of(&h, &[1, 2, 3]).await;
    let (down, up) = (others(leader)[0], others(leader)[1]);
    made_eventually(&h.running[&leader].writes, &upsert(1, 1, &[(1, 1), (2, 2)])).await;
    eventually("the leader to settle", || {
        h.running[&leader].admin.members().settled.then_some(())
    })
    .await;
    // All three answer: one may go.
    h.stop(down).await;
    eventually("the leader to find the node silent", || {
        matches!(
            h.running[&leader].node.raft.metrics().borrow_watched().heartbeat.as_ref().and_then(|b| b.get(&down).copied().flatten()),
            Some(at) if at.elapsed() > Duration::from_millis(h.config.election_timeout_min * 2)
        )
        .then_some(())
    })
    .await;
    // With one of three down, taking out the other follower would leave the
    // leader and the one that is down: one of two answers, and two are needed.
    let refused = h.running[&leader].admin.remove(up).await;
    assert!(
        matches!(
            refused,
            Err(Refused::QuorumUnreachable {
                reachable: 1,
                needed: 2
            })
        ),
        "{refused:?}"
    );
    // Taking out the one that is down leaves two that answer.
    assert!(
        h.running[&leader]
            .admin
            .remove(down)
            .await
            .expect("removed")
    );
    // And the leader cannot leave to a group of one that answers and none to
    // take over besides: it leaves as the last voter but one, to the one that
    // answers.
    let view = h.running[&leader].admin.members();
    assert_eq!(view.members.len(), 2);
    h.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_whose_sync_fails_is_never_acknowledged_stops_taking_anything_and_the_others_elect()
 {
    let mut h = Harness::new(
        "sync-failure",
        &[1, 2, 3],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let leader = leader_of(&h, &[1, 2, 3]).await;
    let survivors = others(leader);
    let ready = Arc::new(AtomicBool::new(true));
    super::super::failure::watch(&h.running[&leader].node.raft, ready.clone(), Log::off());
    // What is acknowledged before the failure.
    let mut last = 0;
    for n in 0..20u64 {
        let done = made_eventually(
            &h.running[&leader].writes,
            &upsert(n, 1, &[(n as u32, 1), (2, 2)]),
        )
        .await;
        last = last.max(done[0].lsn);
    }
    applied_everywhere(&h.nodes(), last).await;
    assert!(ready.load(SeqCst));
    assert!(
        super::super::failure::cause(&h.running[&leader].node.raft.metrics().borrow_watched())
            .is_none()
    );

    // The disk goes away. The write that finds it is not acknowledged.
    h.fail_sync(leader);
    let refused = h.running[&leader]
        .node
        .raft
        .client_write(cluster::operation(
            &cluster::key_of(500),
            1,
            Some(&[(9, 9)]),
        ))
        .await;
    assert!(
        refused.is_err(),
        "a write whose sync failed was acknowledged"
    );
    let why = eventually("the node to say why it stopped", || {
        super::super::failure::cause(&h.running[&leader].node.raft.metrics().borrow_watched())
    })
    .await;
    assert!(why.contains("the disk went away"), "{why}");
    assert_eq!(
        h.running[&leader]
            .node
            .raft
            .metrics()
            .borrow_watched()
            .state,
        openraft::ServerState::Shutdown
    );
    eventually("the node to report itself not ready", || {
        (!ready.load(SeqCst)).then_some(())
    })
    .await;
    // What goes to it is refused, not lost.
    let refused = h.running[&leader]
        .writes
        .write(&upsert(501, 1, &[(1, 1)]))
        .await;
    assert!(matches!(refused, Err(Refusal::NoLeader)), "{refused:?}");
    // The others elect, take writes, and have everything that was acknowledged.
    let next = leader_of(&h, &survivors).await;
    assert!(survivors.contains(&next));
    for n in 100..110u64 {
        let done = made_eventually(
            &h.running[&next].writes,
            &upsert(n, 1, &[(n as u32, 1), (2, 2)]),
        )
        .await;
        last = last.max(done[0].lsn);
    }
    let alive: Vec<Node> = survivors
        .iter()
        .map(|id| h.running[id].node.clone())
        .collect();
    applied_everywhere(&alive, last).await;
    let mut rng = Rng(seed());
    let rows: Vec<Vec<(u32, u32)>> = (0..20u32)
        .map(|n| (0..20).map(|i| (n * 31 + i, n)).collect())
        .collect();
    assert_equal(&alive, &clips(&mut rng, &rows)).await;
    h.abandon(leader).await;
    h.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_whose_disk_is_at_the_line_refuses_writes_its_own_and_its_followers() {
    let mut h = Harness::new(
        "disk-line",
        &[1, 2, 3],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let leader = leader_of(&h, &[1, 2, 3]).await;
    let follower = others(leader)[0];
    // Through both: a follower knows its leader a moment before it knows the
    // members, and refuses to forward to one that is not among them.
    for through in [leader, follower] {
        let batch = upsert(1, 1, &[(1, 1), (2, 2)]);
        made_eventually(&h.running[&through].writes, &batch).await;
    }

    h.fill(leader, 97);
    for through in [leader, follower] {
        let refused = h.running[&through]
            .writes
            .write(&upsert(2, 1, &[(3, 3)]))
            .await;
        assert!(
            matches!(&refused, Err(Refusal::NoRoom(why)) if why.contains("97 percent")),
            "through node {through}: {refused:?}"
        );
    }
    assert_eq!(
        h.running[&leader].room.disk.refused(),
        2,
        "both counted where the leader refused"
    );
    // The line is the leader's: a follower over it takes what it is sent.
    h.fill(leader, 50);
    h.fill(follower, 99);
    for through in [leader, follower] {
        made_eventually(&h.running[&through].writes, &upsert(3, 1, &[(4, 4)])).await;
    }
    assert!(h.running[&follower].room.disk.refusing());
    assert_eq!(h.running[&follower].room.disk.refused(), 0);
    // Leadership that moves to a node at the line brings the refusal with it.
    h.running[&leader]
        .admin
        .transfer(Some(follower))
        .await
        .expect("handed over");
    let refused = h.running[&leader]
        .writes
        .write(&upsert(4, 1, &[(3, 3)]))
        .await;
    assert!(matches!(refused, Err(Refusal::NoRoom(_))), "{refused:?}");
    h.fill(follower, 80);
    made_eventually(&h.running[&leader].writes, &upsert(4, 1, &[(3, 3)])).await;
    h.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_that_runs_out_of_ids_refuses_writes_and_goes_on() {
    let mut h = Harness::new(
        "ids-line",
        &[1, 2, 3],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let leader = leader_of(&h, &[1, 2, 3]).await;
    let follower = others(leader)[0];
    let mut last = 0;
    for through in [leader, follower] {
        let done = made_eventually(
            &h.running[&through].writes,
            &upsert(1, 1, &[(1, 1), (2, 2)]),
        )
        .await;
        last = last.max(done[0].lsn);
    }
    applied_everywhere(&h.nodes(), last).await;

    // One id is given: the leader has two more to give, and a write that is
    // ignored gives none but may have, until it is applied.
    let running = &h.running[&leader];
    running.room.ids.watch(
        running.node.machine.current().clone(),
        running.node.reader.wal().extent(),
        3,
        Log::off(),
    );
    for n in 2..=3 {
        let batch = upsert(n, 1, &[(3, 3)]);
        made_eventually(&h.running[&follower].writes, &batch).await;
    }
    for through in [leader, follower] {
        for batch in [upsert(4, 1, &[(3, 3)]), Batch::removal(&[7; 16], 1)] {
            let refused = h.running[&through].writes.write(&batch).await;
            assert!(
                matches!(&refused, Err(Refusal::NoRoom(why)) if why.contains("given 3 reference ids")),
                "through node {through}: {refused:?}"
            );
        }
    }
    assert_eq!(
        h.running[&leader].room.ids.refused(),
        4,
        "all counted where the leader refused"
    );
    // Nothing refused is in the log, and nothing has stopped: the group writes
    // on through a leader that has ids to give.
    h.running[&leader]
        .admin
        .transfer(Some(follower))
        .await
        .expect("handed over");
    let done = made_eventually(&h.running[&leader].writes, &upsert(4, 1, &[(3, 3)])).await;
    assert_eq!(done[0].applied, Applied::Added, "the first to be logged");
    applied_everywhere(&h.nodes(), done[0].lsn).await;
    h.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_checkpoint_asked_for_is_made_once_and_asked_again_changes_nothing() {
    let mut h = Harness::new(
        "checkpoint-now",
        &[1, 2, 3],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let leader = leader_of(&h, &[1, 2, 3]).await;
    let mut last = 0;
    for n in 0..30u64 {
        let done = made_eventually(
            &h.running[&leader].writes,
            &upsert(n, 1, &[(n as u32, 1), (2, 2)]),
        )
        .await;
        last = last.max(done[0].lsn);
    }
    applied_everywhere(&h.nodes(), last).await;
    // On a follower, as on the leader: the node's own.
    for id in [others(leader)[0], leader] {
        let admin = &h.running[&id].admin;
        let made = admin
            .checkpoint(Duration::from_secs(30))
            .await
            .expect("a checkpoint");
        assert!(made.changed && made.node == id, "{made:?}");
        assert!(made.snapshot >= made.applied, "{made:?}");
        let again = admin
            .checkpoint(Duration::from_secs(30))
            .await
            .expect("a checkpoint");
        assert!(!again.changed, "{again:?}");
        assert_eq!(again.snapshot, made.snapshot);
    }
    // More is applied: it makes another.
    let done = made_eventually(&h.running[&leader].writes, &upsert(99, 1, &[(1, 1)])).await;
    applied_everywhere(&h.nodes(), done[0].lsn).await;
    let made = h.running[&leader]
        .admin
        .checkpoint(Duration::from_secs(30))
        .await
        .expect("a checkpoint");
    assert!(
        made.changed && made.snapshot >= Some(done[0].lsn),
        "{made:?}"
    );
    h.stop_all().await;
}

#[tokio::test]
async fn a_refusal_for_a_full_disk_is_the_same_after_the_wire() {
    use super::wire::{decode_forward_reply, encode_forward_reply};
    let frame = through(encode_forward_reply(
        8,
        &Err(Refusal::NoRoom("the disk is 97 percent full".into())),
    ))
    .await;
    let (id, answer) = decode_forward_reply(frame.body).expect("an answer");
    assert_eq!(id, 8);
    assert!(matches!(answer, Err(Refusal::NoRoom(text)) if text == "the disk is 97 percent full"));
}

// Votes, and the connections they are asked for on.

/// A request for a vote in `term` by node 1.
fn vote_request(term: u64) -> VoteRequest<TypeConfig> {
    VoteRequest {
        vote: vote(term, 1, false),
        last_log_id: None,
        leadership_transfer_from: None,
    }
}

/// A peer that grants every vote asked for on a connection, but on the first
/// `mute` of them says nothing after the hello; and how many it has taken.
async fn hard_of_hearing(net: Arc<Net>, mute: u64) -> (SocketAddr, Arc<AtomicU64>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
    let addr = listener.local_addr().expect("an address");
    let taken = Arc::new(AtomicU64::new(0));
    let count = taken.clone();
    let task = tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let nth = count.fetch_add(1, SeqCst);
            let net = net.clone();
            tokio::spawn(async move {
                let tls = net.tls.acceptor.accept(tcp).await.expect("a handshake");
                let (mut reader, mut writer) = tokio::io::split(tls);
                let hello = read_frame(&mut reader).await.expect("read");
                let (_, _, role) =
                    wire::decode_hello(hello.expect("a hello").body).expect("a hello");
                let mut answer = wire::encode_hello_reply_as(net.versions.release, net.node, role);
                loop {
                    answer.write(&mut writer).await.expect("written");
                    writer.flush().await.expect("flushed");
                    let asked = loop {
                        match read_frame(&mut reader).await {
                            Ok(Some(_)) if nth < mute => {}
                            Ok(Some(frame)) => break frame,
                            _ => return,
                        }
                    };
                    let request: VoteRequest<TypeConfig> =
                        serde_json::from_slice(&asked.body).expect("a request");
                    let granted = VoteResponse::<TypeConfig>::new(request.vote, None, true);
                    answer = Out::json(asked.kind | kind::REPLY, &granted).expect("an answer");
                }
            });
        }
    });
    (addr, taken, task)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vote_that_is_not_answered_is_asked_for_again_on_another_connection() {
    let mut h = Harness::new(
        "ask-again",
        &[1, 2],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    let (net, peer) = (h.net(1), h.net(2));
    let option = || RPCOption::new(Duration::from_millis(750));

    // The first connection takes the question and says nothing.
    let (addr, taken, task) = hard_of_hearing(peer.clone(), 1).await;
    let mut factory = Factory::new(net.clone());
    let node = BasicNode::new(addr.to_string());
    for (nth, connections) in [(1, 2), (2, 2)] {
        let started = std::time::Instant::now();
        let answer = factory
            .new_client(2, &node)
            .await
            .pre_vote(vote_request(nth), option())
            .await
            .expect("an answer");
        assert!(answer.vote_granted);
        assert_eq!(answer.vote, vote(nth, 1, false));
        assert_eq!(taken.load(SeqCst), connections, "vote {nth}");
        // The second vote goes to the connection that has answered.
        assert_eq!(
            started.elapsed() >= Duration::from_millis(250),
            nth == 1,
            "vote {nth} took {:?}",
            started.elapsed()
        );
    }
    assert_eq!(factory.peers().idle(2), 1, "the one that answered");
    task.abort();

    // A peer that never answers is asked three times, and then given up on.
    let (addr, taken, task) = hard_of_hearing(peer, u64::MAX).await;
    let refused = factory
        .new_client(3, &BasicNode::new(addr.to_string()))
        .await
        .vote(vote_request(1), option())
        .await;
    assert!(refused.is_err(), "{refused:?}");
    assert_eq!(taken.load(SeqCst), 3);
    task.abort();

    // One that refuses the connection is not waited for.
    let started = std::time::Instant::now();
    let refused = factory
        .new_client(4, &BasicNode::new("127.0.0.1:1"))
        .await
        .vote(vote_request(1), option())
        .await;
    assert!(refused.is_err(), "{refused:?}");
    assert!(started.elapsed() < cluster::patience(Duration::from_millis(250)));
    assert_eq!(counter(&net.stats.dial_failures), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn voters_keep_connections_ready_to_one_another_and_a_vote_dials_nothing() {
    let mut h = Harness::with_spares(
        "ready",
        &[1, 2, 3],
        &[4],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let mut tasks: BTreeMap<u64, JoinHandle<()>> = h
        .running
        .iter()
        .map(|(&id, r)| {
            let peers = r.factory.peers();
            (id, super::ready::keep(&r.node.raft, r.net.clone(), peers))
        })
        .collect();
    let idle = |h: &Harness, from: u64, to: u64| h.running[&from].factory.peers().idle(to);
    let all_ready =
        |h: &Harness| (1..=3).all(|from| others(from).into_iter().all(|to| idle(h, from, to) >= 2));
    eventually("every voter to have connections to every other", || {
        all_ready(&h).then_some(())
    })
    .await;
    for id in 1..=3 {
        assert_eq!((idle(&h, id, 4), idle(&h, 4, id)), (0, 0), "4 is no voter");
    }

    // A vote goes over what is there, and gives it back.
    let leader = leader_of(&h, &[1, 2, 3]).await;
    let [asks, asked] = others(leader)[..] else {
        unreachable!("two others");
    };
    let node = BasicNode::new(addr(&h, asked));
    let dialed = counter(&h.stats(asks).dialed);
    let mut factory = h.running[&asks].factory.clone();
    for _ in 0..5 {
        let answer = factory
            .new_client(asked, &node)
            .await
            .pre_vote(vote_request(0), RPCOption::new(Duration::from_secs(30)))
            .await
            .expect("an answer");
        assert!(!answer.vote_granted, "a leader is heard from");
    }
    assert_eq!(counter(&h.stats(asks).dialed), dialed);
    assert!(idle(&h, asks, asked) >= 2);

    // Connections that were quiet are tried and kept.
    let (net, peer) = (
        h.running[&asks].net.clone(),
        factory.peers().at(asked, &node.addr),
    );
    peer.keep_ready(&net, 2, Duration::ZERO)
        .await
        .expect("connections");
    assert_eq!(counter(&net.stats.dialed), dialed, "they were good");

    // Those to a node that starts again are dead: they are found out and
    // replaced, by the task as well.
    h.stop(asked).await;
    let task = tasks.remove(&asked).expect("its task");
    task.await.expect("the task ends with its node");
    assert!(peer.keep_ready(&net, 2, Duration::ZERO).await.is_err());
    assert_eq!(idle(&h, asks, asked), 0);
    h.start(asked).await;
    eventually("the connections to be made again", || {
        (idle(&h, asks, asked) >= 2).then_some(())
    })
    .await;
    h.stop_all().await;
    for task in tasks.into_values() {
        task.await.expect("the task ends with its node");
    }
}

// Upgrades: releases beside each other, and finalize (see `crate::release`).

/// The format number of the segment files in `dir`, by first index.
fn segment_formats(dir: &std::path::Path) -> Vec<(u64, u16)> {
    let mut found: Vec<(u64, u16)> = std::fs::read_dir(dir)
        .expect("the log directory")
        .filter_map(|entry| {
            let name = entry.ok()?.file_name().into_string().ok()?;
            let first: u64 = name.strip_suffix(".wal")?.parse().ok()?;
            let bytes = std::fs::read(dir.join(&name)).ok()?;
            Some((first, u16::from_le_bytes([*bytes.get(4)?, *bytes.get(5)?])))
        })
        .collect();
    found.sort_unstable();
    found
}

/// The format of the metadata of the checkpoint a node holds as its snapshot,
/// and the level it records.
fn newest_checkpoint(h: &Harness, id: u64) -> (u16, u16) {
    let (_, pinned) = h.running[&id]
        .node
        .machine
        .newest_pin()
        .expect("the node has a checkpoint");
    let manifest = hashtally::Manifest::read(pinned.path()).expect("a manifest");
    let metadata = manifest.metadata();
    let recorded = crate::checkpoint::read(metadata)
        .expect("readable")
        .expect("a checkpoint's");
    (
        u16::from_le_bytes([metadata[4], metadata[5]]),
        recorded.level,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(
    clippy::too_many_lines,
    reason = "one group walked through a finalize, start to end"
)]
async fn a_group_is_finalized_when_every_member_runs_the_release_and_then_writes_the_new_formats() {
    let mut h = Harness::new(
        "finalize",
        &[1, 2, 3],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    // Node 3 is of the release before: a rolling upgrade that is not done.
    h.run_as_release(3, release::OLDEST);
    h.start_all().await;
    h.initialize().await;
    let mut leader = leader_of(&h, &[1, 2, 3]).await;
    if leader == 3 {
        h.running[&3]
            .admin
            .transfer(Some(1))
            .await
            .expect("handed over");
        leader = leader_of(&h, &[1, 2, 3]).await;
    }
    let mut last = 0;
    for n in 0..20u64 {
        let done = made_eventually(
            &h.running[&leader].writes,
            &upsert(n, 1, &[(n as u32, 1), (2, 2)]),
        )
        .await;
        last = last.max(done[0].lsn);
    }
    applied_everywhere(&h.nodes(), last).await;

    // Not the leader: it names the one that is.
    let follower = others(leader)
        .into_iter()
        .find(|&n| n != 3)
        .expect("a follower");
    let refused = h.running[&follower].admin.finalize().await;
    assert!(
        matches!(refused, Err(Refused::NotLeader(Some(l))) if l == leader),
        "{refused:?}"
    );
    // The leader asks the members now, and names the one that says release 1.
    let refused = h.running[&leader].admin.finalize().await;
    assert!(
        matches!(&refused, Err(Refused::Releases(behind))
            if *behind == [Behind { node: 3, release: Some(release::OLDEST) }]),
        "{refused:?}"
    );
    // What the leader saw is in its status.
    let peers = h.running[&leader].net.versions.peers();
    assert!(
        peers
            .iter()
            .any(|p| p.node == 3 && p.release == release::OLDEST),
        "{peers:?}"
    );
    // Nothing was written in the new formats: every node is at the level before.
    for id in [1, 2, 3] {
        assert_eq!(h.running[&id].net.versions.level.get(), release::OLDEST);
    }
    // A member that does not answer is named too, with no release.
    h.stop(3).await;
    let refused = h.running[&leader].admin.finalize().await;
    assert!(
        matches!(&refused, Err(Refused::Releases(behind))
            if *behind == [Behind { node: 3, release: None }]),
        "{refused:?}"
    );

    // Node 3 is upgraded: it runs this release, and catches up.
    h.run_as_release(3, release::RELEASE);
    h.start(3).await;
    let finalized = {
        let started = std::time::Instant::now();
        loop {
            match h.running[&leader].admin.finalize().await {
                Ok(done) => break done,
                Err(refused) if started.elapsed() < cluster::patience(Duration::from_secs(30)) => {
                    let _ = refused;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(refused) => panic!("the group was not finalized: {refused:?}"),
            }
        }
    };
    assert!(finalized.changed, "{finalized:?}");
    assert_eq!(finalized.release, release::RELEASE);
    assert_eq!(finalized.node, leader);
    let at = finalized.index.expect("the entry's position");
    // The leader applied it before it answered; the others do as they catch up.
    for id in [1, 2, 3] {
        let level = h.running[&id].net.versions.level.clone();
        eventually("the node to apply the finalize entry", || {
            (level.get() == release::RELEASE).then_some(())
        })
        .await;
    }
    // Asked again, at any node that leads, it is an answer and changes nothing.
    let again = h.running[&leader]
        .admin
        .finalize()
        .await
        .expect("an answer");
    assert_eq!(
        again,
        Finalized {
            changed: false,
            release: release::RELEASE,
            index: None,
            node: leader
        }
    );

    // From the entry on, every node writes this release's formats: its
    // checkpoints record the level, and the segments the log makes are in the
    // format of the level, while the ones it has stay as they were.
    let before: BTreeMap<u64, Vec<(u64, u16)>> = [1, 2, 3]
        .into_iter()
        .map(|id| {
            (
                id,
                segment_formats(&h.dir.path().join(format!("node{id}/log"))),
            )
        })
        .collect();
    for n in 100..500u64 {
        let done = made_eventually(
            &h.running[&leader].writes,
            &upsert(n, 1, &[(n as u32, 1), (2, 2)]),
        )
        .await;
        last = last.max(done[0].lsn);
    }
    assert!(last > at);
    applied_everywhere(&h.nodes(), last).await;
    let wrote = release::formats_at(release::RELEASE);
    for id in [1, 2, 3] {
        h.running[&id]
            .admin
            .checkpoint(Duration::from_secs(30))
            .await
            .expect("a checkpoint");
        assert_eq!(
            newest_checkpoint(&h, id),
            (wrote.checkpoint, release::RELEASE),
            "node {id}'s checkpoint"
        );
        // (The log is purged as it goes: the old segments may be gone.)
        let after = segment_formats(&h.dir.path().join(format!("node{id}/log")));
        let mut made_since = 0;
        for (first, format) in &after {
            let was = before[&id].iter().find(|(f, _)| f == first);
            if let Some((_, old)) = was {
                assert_eq!(format, old, "node {id}: segment {first} is as it was");
            } else {
                made_since += 1;
                assert_eq!(*format, wrote.wal_segment, "node {id}: segment {first}");
            }
        }
        assert!(made_since > 0, "node {id} made a segment since: {after:?}");
    }

    // A node that starts again takes its level from what it holds, and a node
    // is not left behind by the log it has purged: both are in the checkpoint.
    h.stop(2).await;
    h.start(2).await;
    assert_eq!(
        h.running[&2].net.versions.level.get(),
        release::RELEASE,
        "a restart reads the level from the checkpoint and the log"
    );
    let done = made_eventually(&h.running[&leader].writes, &upsert(999, 1, &[(1, 1)])).await;
    applied_everywhere(&h.nodes(), done[0].lsn).await;
    h.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_of_the_release_before_is_refused_once_the_group_is_finalized_and_not_before() {
    let (mut h, addr) = lone_port().await;
    let net = h.net(9);
    let hello = |protocol: u16| {
        let mut out = Out::new(kind::HELLO, 11);
        out.put_slice(&protocol.to_le_bytes());
        out.put_u64(9);
        out.put_u8(Role::Replication as u8);
        out
    };
    let before = release::OLDEST;
    // The group is not finalized: a node of the release before is a peer.
    let mut stream = raw(&net, addr).await.expect("a TLS connection");
    hello(before).write(&mut stream).await.expect("written");
    let frame = answer(&mut stream).await.expect("a hello back");
    assert_eq!(frame.kind, kind::HELLO | kind::REPLY);
    assert_eq!(
        wire::decode_hello(frame.body).expect("a hello").0,
        PROTOCOL,
        "the reply says this node's release"
    );
    // The node applies a finalize entry.
    h.running[&1].net.versions.level.raise(release::RELEASE);
    let mut stream = raw(&net, addr).await.expect("a TLS connection");
    hello(before).write(&mut stream).await.expect("written");
    let frame = answer(&mut stream).await.expect("a refusal");
    assert_eq!(frame.kind, kind::ERROR);
    let said = String::from_utf8_lossy(&frame.body).into_owned();
    assert!(
        said.contains("finalized at release") && said.contains("restore from the archive"),
        "{said}"
    );
    // Its own release, and the one after, are still taken; a gap is not.
    for protocol in [release::RELEASE, release::RELEASE + 1] {
        let mut stream = raw(&net, addr).await.expect("a TLS connection");
        hello(protocol).write(&mut stream).await.expect("written");
        let frame = answer(&mut stream).await.expect("a hello back");
        assert_eq!(frame.kind, kind::HELLO | kind::REPLY, "release {protocol}");
    }
    let mut stream = raw(&net, addr).await.expect("a TLS connection");
    hello(release::RELEASE + 2)
        .write(&mut stream)
        .await
        .expect("written");
    let frame = answer(&mut stream).await.expect("a refusal");
    assert_eq!(frame.kind, kind::ERROR);
    assert!(String::from_utf8_lossy(&frame.body).contains("more than one"));
    // Counted, and seen: the peer's release is in the status.
    let mut text = String::new();
    h.running[&1].net.versions.render(&mut text);
    assert!(
        text.contains("hashtally_peer_hellos_refused_total{reason=\"below_level\"} 1")
            && text.contains("hashtally_peer_hellos_refused_total{reason=\"gap\"} 1")
            && text.contains("hashtally_peer_release{node=\"9\"}"),
        "{text}"
    );
    h.stop_all().await;
}

#[tokio::test]
async fn a_finalize_entry_is_the_same_after_the_wire_and_in_the_log() {
    let entry = |payload: Vec<u8>| {
        Entry::new(
            at(3, 9),
            openraft::impls::EntryPayload::Normal(Operation::new(crate::raft::FINALIZE, payload)),
        )
    };
    let request = |entries| AppendEntriesRequest {
        vote: Vote {
            leader_id: LeaderId {
                term: 3,
                node_id: 1,
            },
            committed: true,
        },
        prev_log_id: Some(at(3, 8)),
        entries,
        leader_commit: Some(at(3, 8)),
    };
    let sent = request(vec![Entry::new(
        at(3, 9),
        openraft::impls::EntryPayload::Normal(Operation::finalize(7)),
    )]);
    let frame = through(wire::encode_append(&sent).expect("encoded")).await;
    let got = wire::decode_append(frame.body).expect("decoded");
    assert_eq!(got.entries.len(), 1);
    let openraft::impls::EntryPayload::Normal(op) = &got.entries[0].payload else {
        panic!("a normal entry");
    };
    assert_eq!(
        (op.tag(), crate::raft::finalize_level(op.payload())),
        (crate::raft::FINALIZE, Ok(7))
    );
    // A payload that is not a release is refused on the wire, not applied.
    for bad in [vec![], vec![1], vec![1, 0, 0]] {
        let frame =
            through(wire::encode_append(&request(vec![entry(bad)])).expect("encoded")).await;
        assert!(wire::decode_append(frame.body).is_err());
    }
}

/// The position of the finalize entry in the log of node `id`, if it holds one.
async fn finalize_in_log(h: &Harness, id: u64) -> Option<u64> {
    use openraft::storage::RaftLogReader as _;
    let node = &h.running[&id].node;
    let last = node
        .raft
        .metrics()
        .borrow_watched()
        .last_log_index
        .unwrap_or(0);
    let entries = node
        .reader
        .clone()
        .try_get_log_entries(0..=last)
        .await
        .expect("the entries of the log");
    entries
        .iter()
        .find(|e| matches!(&e.payload, openraft::impls::EntryPayload::Normal(op) if op.tag() == crate::raft::FINALIZE))
        .map(|e| e.log_id.index)
}

/// Write `n` upserts through the leader, and wait until every node applied them.
async fn written(h: &Harness, leader: u64, from: u64, n: u64) -> u64 {
    let mut last = 0;
    for k in from..from + n {
        let done = made_eventually(
            &h.running[&leader].writes,
            &upsert(k, 1, &[(k as u32, 1), (2, 2)]),
        )
        .await;
        last = last.max(done[0].lsn);
    }
    applied_everywhere(&h.nodes(), last).await;
    last
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_crashes_after_the_finalize_reads_the_level_back_from_its_log() {
    let mut h = Harness::new(
        "finalize-crash",
        &[1, 2, 3],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let mut leader = leader_of(&h, &[1, 2, 3]).await;
    let mut last = written(&h, leader, 0, 20).await;
    // Every node has a checkpoint of the group as it is not yet finalized.
    for id in [1, 2, 3] {
        h.running[&id]
            .admin
            .checkpoint(Duration::from_secs(30))
            .await
            .expect("a checkpoint");
        assert_eq!(newest_checkpoint(&h, id), (2, release::OLDEST), "node {id}");
    }
    let finalized = h.running[&leader]
        .admin
        .finalize()
        .await
        .expect("finalized");
    assert!(finalized.changed);
    for id in [1, 2, 3] {
        let level = h.running[&id].net.versions.level.clone();
        eventually("the node to apply the finalize entry", || {
            (level.get() == release::RELEASE).then_some(())
        })
        .await;
        // The checkpoint each holds is still the one before: the finalize is
        // in the log and nowhere else on disk.
        assert_eq!(newest_checkpoint(&h, id), (2, release::OLDEST), "node {id}");
    }

    // A follower crashes, with nothing but the log to say that the group is
    // finalized, and comes back at the level of the group.
    let follower = others(leader).into_iter().next().expect("a follower");
    h.crash(follower).await;
    last = written(&h, leader, 100, 10).await.max(last);
    h.start(follower).await;
    let level = h.running[&follower].net.versions.level.clone();
    eventually("the node to read the level back from its log", || {
        (level.get() == release::RELEASE).then_some(())
    })
    .await;
    assert_eq!(finalize_in_log(&h, follower).await, finalized.index);

    // So does the leader, and another is elected meanwhile.
    h.crash(leader).await;
    let rest: Vec<u64> = [1, 2, 3].into_iter().filter(|&n| n != leader).collect();
    let taken = leader_of(&h, &rest).await;
    last = written_by(&h, taken, 200, 10).await.max(last);
    h.start(leader).await;
    let level = h.running[&leader].net.versions.level.clone();
    eventually("the old leader to read the level back from its log", || {
        (level.get() == release::RELEASE).then_some(())
    })
    .await;
    leader = taken;
    let done = made_eventually(&h.running[&leader].writes, &upsert(999, 1, &[(1, 1)])).await;
    applied_everywhere(&h.nodes(), done[0].lsn.max(last)).await;
    for id in [1, 2, 3] {
        assert_eq!(h.running[&id].net.versions.level.get(), release::RELEASE);
        assert_eq!(finalize_in_log(&h, id).await, finalized.index, "node {id}");
    }
    h.stop_all().await;
}

/// Write through `leader`, which is among some of the nodes only, and wait for
/// those to apply it.
async fn written_by(h: &Harness, leader: u64, from: u64, n: u64) -> u64 {
    let mut last = 0;
    for k in from..from + n {
        let done = made_eventually(
            &h.running[&leader].writes,
            &upsert(k, 1, &[(k as u32, 1), (2, 2)]),
        )
        .await;
        last = last.max(done[0].lsn);
    }
    applied_everywhere(&h.nodes(), last).await;
    last
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_finalize_entry_raises_no_level_until_it_is_committed_and_the_group_agrees_after_a_crash()
{
    let mut h = Harness::new(
        "finalize-uncommitted",
        &[1, 2, 3],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    h.start_all().await;
    h.initialize().await;
    let leader = leader_of(&h, &[1, 2, 3]).await;
    written(&h, leader, 0, 10).await;
    // The leader alone: its followers are gone, so nothing it appends is
    // committed. The finalize entry (which the route would not have written
    // while a member did not answer) is appended to its log all the same.
    let followers = others(leader);
    for id in &followers {
        h.stop(*id).await;
    }
    let asked = tokio::time::timeout(
        Duration::from_millis(600),
        h.running[&leader]
            .node
            .raft
            .client_write(Operation::finalize(release::RELEASE)),
    )
    .await;
    assert!(asked.is_err(), "no quorum, so no answer: {asked:?}");
    assert!(
        finalize_in_log(&h, leader).await.is_some(),
        "it is in the log"
    );
    assert_eq!(
        h.running[&leader].net.versions.level.get(),
        release::OLDEST,
        "an entry that is appended and not committed is not applied: the level stays"
    );
    // The leader crashes with it in its log, and starts again by itself: the
    // entry is there, and nothing has committed it.
    h.crash(leader).await;
    h.start(leader).await;
    tokio::time::sleep(cluster::patience(Duration::from_millis(1_500))).await;
    assert!(finalize_in_log(&h, leader).await.is_some());
    assert_eq!(
        h.running[&leader].net.versions.level.get(),
        release::OLDEST,
        "a node that holds the entry and cannot commit it is not finalized"
    );
    // The others come back and elect a leader. If it is the one with the entry
    // it commits it, and if it is another the entry is cut from the log: either
    // way the nodes agree, and are at the level the log says.
    for id in &followers {
        h.start(*id).await;
    }
    let taken = leader_of(&h, &[1, 2, 3]).await;
    let done = made_eventually(&h.running[&taken].writes, &upsert(500, 1, &[(1, 1)])).await;
    applied_everywhere(&h.nodes(), done[0].lsn).await;
    let finalized = finalize_in_log(&h, taken).await;
    for id in [1, 2, 3] {
        assert_eq!(finalize_in_log(&h, id).await, finalized, "node {id}'s log");
        let level = h.running[&id].net.versions.level.clone();
        let want = if finalized.is_some() {
            release::RELEASE
        } else {
            release::OLDEST
        };
        eventually("the level to be the log's", || {
            (level.get() == want).then_some(())
        })
        .await;
    }
    h.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(
    clippy::too_many_lines,
    reason = "one group walked through an upgrade with learners seeded on the way"
)]
async fn a_learner_seeded_in_the_middle_of_an_upgrade_or_after_the_finalize_has_the_level_of_its_checkpoint()
 {
    let mut h = Harness::with_spares(
        "finalize-seeded",
        &[1, 2, 3],
        &[4, 5, 6],
        cluster::raft_config(1_000, 100),
        Options::default(),
    )
    .await;
    // Node 3 is of the release before: the upgrade is half done.
    h.run_as_release(3, release::OLDEST);
    for id in [1, 2, 3] {
        h.start(id).await;
    }
    h.initialize().await;
    let mut leader = leader_of(&h, &[1, 2, 3]).await;
    if leader == 3 {
        h.running[&3]
            .admin
            .transfer(Some(1))
            .await
            .expect("handed over");
        leader = leader_of(&h, &[1, 2, 3]).await;
    }
    written(&h, leader, 0, 30).await;
    let seed_from = |h: &Harness, donor: u64, node: u64| {
        let (_, pinned) = h.running[&donor]
            .node
            .machine
            .newest_pin()
            .expect("the donor has a checkpoint");
        crate::raft::seed::run(&crate::raft::seed::Config {
            checkpoint: pinned.path().to_owned(),
            store: h.dir.path().join(format!("node{node}/store")),
            wal: h.dir.path().join(format!("node{node}/log")),
            node_id: node,
            vote_term: None,
        })
        .expect("the node is seeded");
    };

    // Mid-upgrade: a checkpoint of the release before's format, and a learner of
    // this release seeded from it. It writes what the release before reads, and
    // the finalize names the node that is still on the release before, and not it.
    let donor = 1;
    h.running[&donor]
        .admin
        .checkpoint(Duration::from_secs(30))
        .await
        .expect("a checkpoint");
    assert_eq!(newest_checkpoint(&h, donor), (2, release::OLDEST));
    seed_from(&h, donor, 4);
    h.start(4).await;
    assert_eq!(h.running[&4].net.versions.level.get(), release::OLDEST);
    let admin = h.running[&leader].admin.clone();
    assert!(admin.put(4, &addr(&h, 4)).await.expect("added"));
    written(&h, leader, 100, 10).await;
    let refused = admin.finalize().await;
    assert!(
        matches!(&refused, Err(Refused::Releases(behind))
            if *behind == [Behind { node: 3, release: Some(release::OLDEST) }]),
        "{refused:?}"
    );

    // Node 3 is upgraded, and the group, learner included, is finalized.
    h.stop(3).await;
    h.run_as_release(3, release::RELEASE);
    h.start(3).await;
    let finalized = loop {
        match admin.finalize().await {
            Ok(done) => break done,
            Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    };
    assert!(finalized.changed);
    for id in [1, 2, 3, 4] {
        let level = h.running[&id].net.versions.level.clone();
        eventually("every member, the learner too, to be finalized", || {
            (level.get() == release::RELEASE).then_some(())
        })
        .await;
    }

    // After the finalize: a checkpoint that records the level, and a learner
    // seeded from it is at that level before it has heard from anyone.
    written(&h, leader, 200, 10).await;
    h.running[&donor]
        .admin
        .checkpoint(Duration::from_secs(30))
        .await
        .expect("a checkpoint");
    assert_eq!(newest_checkpoint(&h, donor), (3, release::RELEASE));
    seed_from(&h, donor, 5);
    h.start(5).await;
    assert_eq!(
        h.running[&5].net.versions.level.get(),
        release::RELEASE,
        "a node seeded from a finalized group's checkpoint writes at its level from the start"
    );
    assert!(admin.put(5, &addr(&h, 5)).await.expect("added"));
    written(&h, leader, 300, 10).await;

    // A learner of the release before, added now, is never taken: the leader
    // says so in its counters, and it never catches up.
    h.run_as_release(6, release::OLDEST);
    h.start(6).await;
    assert!(admin.put(6, &addr(&h, 6)).await.expect("added"));
    let net = h.running[&leader].net.clone();
    eventually(
        "the leader to refuse the learner of the release before",
        || {
            let mut text = String::new();
            net.versions.render(&mut text);
            text.lines()
                .find_map(|line| {
                    line.strip_prefix(
                        "hashtally_peer_hellos_refused_total{reason=\"below_level\"} ",
                    )
                })
                .and_then(|count| count.parse::<u64>().ok())
                .filter(|&count| count > 0)
        },
    )
    .await;
    let view = h.running[&leader].admin.members();
    let sixth = view.members.iter().find(|m| m.id == 6).expect("a member");
    assert!(sixth.matched.is_none(), "it took nothing: {sixth:?}");
    h.stop_all().await;
}
