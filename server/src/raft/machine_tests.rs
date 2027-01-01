//! Tests of the state machine, alone and in groups: see [`cluster`].

use std::collections::HashMap;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Duration;

use hashtally::{MappedDir, replica, verify};
use openraft::StorageError;
use openraft::entry::RaftEntry;
use openraft::impls::EntryPayload;
use openraft::impls::leader_id_adv::LeaderId;
use openraft::storage::{RaftLogReader, RaftSnapshotBuilder, RaftStateMachine};
use openraft::testing::log::{StoreBuilder, Suite};
use openraft::type_config::TypeConfigExt;
use openraft::type_config::async_runtime::WatchReceiver as _;

use super::cluster::*;
use super::log::to_wal;
use super::*;
use crate::apply::Applier;
use crate::config::Config;
use crate::recover;
use crate::test_dir::TempDir;
use crate::wal;

/// A seed from the clock, printed so that a failure can be run again with
/// `HASHTALLY_SEED`.
pub(super) fn seed() -> u64 {
    let seed = std::env::var("HASHTALLY_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(1, |d| d.as_nanos() as u64)
                | 1
        });
    eprintln!("HASHTALLY_SEED={seed}");
    seed
}

/// Write `op` through whichever node leads, trying again while there is none.
/// The operations are idempotent by version, so a write that is tried twice
/// does no harm; what the answer says is that of the try that was answered.
pub(super) async fn write(nodes: &[Node], op: &Operation) -> (u64, Applied) {
    for _ in 0..2000 {
        for node in nodes {
            if let Ok(response) = node.raft.client_write(op.clone()).await {
                return (response.log_id.index, response.data);
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("no node took the write");
}

/// Write the operations through `clients` tasks at once, in the order they
/// come; the answers, by log position.
pub(super) async fn write_all(
    nodes: &Arc<Vec<Node>>,
    ops: Vec<Operation>,
    clients: usize,
) -> HashMap<u64, Applied> {
    let mut work: Vec<Vec<Operation>> = vec![Vec::new(); clients];
    for (i, op) in ops.into_iter().enumerate() {
        work[i % clients].push(op);
    }
    let tasks: Vec<_> = work
        .into_iter()
        .map(|ops| {
            let nodes = nodes.clone();
            tokio::spawn(async move {
                let mut answers = Vec::new();
                for op in &ops {
                    answers.push(write(&nodes, op).await);
                }
                answers
            })
        })
        .collect();
    let mut answers = HashMap::new();
    for task in tasks {
        for (lsn, applied) in task.await.expect("a client") {
            assert!(
                answers.insert(lsn, applied).is_none(),
                "{lsn} was answered twice"
            );
        }
    }
    answers
}

/// Wait for a directory to be removed: the checkpoint thread removes the store
/// a snapshot replaced, in its own time.
pub(super) async fn gone(dir: &Path) {
    for _ in 0..500 {
        if !dir.exists() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{} is still there", dir.display());
}

/// Wait until every node has applied `lsn`.
pub(super) async fn applied_everywhere(nodes: &[Node], lsn: u64) {
    for node in nodes {
        node.raft
            .wait(Some(super::cluster::patience(Duration::from_secs(60))))
            .applied_index_at_least(Some(lsn), format!("node {} applies {lsn}", node.id))
            .await
            .expect("the node applies it");
    }
}

/// Clips to search with: the rows of some of the writes, a little before
/// where they were, with noise.
pub(super) fn clips(rng: &mut Rng, rows: &[Vec<(u32, u32)>]) -> Vec<Vec<(u32, u32)>> {
    let written: Vec<_> = rows.iter().filter(|r| r.len() > 8).collect();
    (0..24)
        .map(|_| {
            let rows = written[rng.below(written.len() as u64) as usize];
            let mut clip: Vec<(u32, u32)> = rows
                .iter()
                .map(|&(h, t)| (h, t.saturating_sub(30)))
                .collect();
            clip.extend((0..10).map(|i| (1000 + i, i)));
            clip
        })
        .collect()
}

/// The entries of a log, in order.
async fn committed(node: &Node) -> Vec<Entry> {
    node.reader
        .clone()
        .try_get_log_entries(..)
        .await
        .expect("the log reads")
}

/// What a node that leads its own log would have answered for each position:
/// the entries of the log applied, in order, to a store of their own by the
/// apply path of a single node, and what it holds then.
fn replay(dir: &std::path::Path, entries: &[Entry]) -> (HashMap<u64, Applied>, Applier) {
    let config = server_config(&dir.join("store"), &dir.join("log"));
    let (store, _) = recover::open_store(&dir.join("store"), false).expect("a store");
    let store = recover::prepare(&config, store).expect("a store to write");
    let (mut applier, _) = recover::take_over(store, None);
    applier.set_first_position(0);
    let mut answers = HashMap::new();
    for entry in entries {
        let id = to_wal(entry.log_id);
        let answer = if let EntryPayload::Normal(op) = &entry.payload {
            let status = applier
                .apply(id, op.tag(), op.payload())
                .expect("the entry applies");
            Applied::of(status)
        } else {
            applier.advance(id).expect("the entry passes");
            Applied::NoOperation
        };
        answers.insert(id.index, answer);
    }
    applier.publish();
    (answers, applier)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_nodes_fed_random_operations_end_equal() {
    let mut rng = Rng(seed());
    let dir = TempDir::absent("three-nodes");
    // A snapshot every 60 entries, and no purge: the whole log is there to
    // replay at the end.
    let (net, nodes) = group(dir.path(), &[1, 2, 3], &raft_config(60, u64::MAX / 2)).await;
    let nodes = Arc::new(nodes);

    let mut versions = HashMap::new();
    let (ops, rows): (Vec<_>, Vec<_>) = (0..600)
        .map(|_| random_operation(&mut rng, 40, &mut versions))
        .unzip();
    let answers = write_all(&nodes, ops, 4).await;
    let last = *answers.keys().max().expect("answers");
    applied_everywhere(&nodes, last).await;

    // Every node holds the same.
    let queries = clips(&mut rng, &rows);
    let mut held_by_node = Vec::new();
    for node in nodes.iter() {
        held_by_node.push((node.id, held(&node.copy().await, &queries)));
    }
    let (first, rest) = held_by_node.split_first().expect("nodes");
    assert!(
        first.1.digests.len() > 10 && first.1.searches.iter().any(|s| !s.is_empty()),
        "the run wrote references and searches find them"
    );
    for (id, held) in rest {
        assert_eq!(*held, first.1, "node {id} holds what node {} does", first.0);
    }

    // What readers see is the same: each node published what it applied.
    for node in nodes.iter() {
        let loaded = node.machine.current().load_full();
        assert_eq!(
            loaded.lsn,
            Some(last),
            "node {} published its last entry",
            node.id
        );
        read_side(&loaded, &first.1, &queries);
    }

    // And it is what one node applying the log by itself holds, and what the
    // writes were answered: the answer is the apply's.
    let leader = nodes.iter().find(|n| n.raft.is_leader()).expect("a leader");
    let entries = committed(leader).await;
    assert_eq!(entries.last().map(|e| e.log_id.index), Some(last));
    let (model_answers, model) = replay(&dir.path().join("model"), &entries);
    for (lsn, applied) in &answers {
        assert_eq!(model_answers[lsn], *applied, "the answer at {lsn}");
    }
    assert_eq!(
        held(&model.snapshot(), &queries),
        first.1,
        "the model's state"
    );
    let kinds: std::collections::BTreeSet<_> = answers.values().map(|a| a.word()).collect();
    assert_eq!(kinds.len(), 4, "every answer came up: {kinds:?}");
    eprintln!(
        "{} entries, {} live references, {} searches with candidates",
        entries.len(),
        first.1.digests.len(),
        first.1.searches.iter().filter(|s| !s.is_empty()).count()
    );

    // Each node checkpointed on the way, merged off the apply thread, and its
    // snapshot is a whole catalog.
    for node in nodes.iter() {
        assert!(
            node.machine.merges() > 0,
            "node {} ran merges on its merge thread",
            node.id
        );
        let mut machine = node.machine.clone();
        let snapshot = machine
            .get_current_snapshot()
            .await
            .expect("asked")
            .expect("a snapshot was built");
        assert!(snapshot.meta.last_log_id.is_some_and(|id| id.index >= 60));
        let report = verify::dir(snapshot.snapshot.path());
        assert!(report.is_clean(), "{:?}", report.faults);
    }
    drop(net);
    for node in Arc::into_inner(nodes).expect("no client is left") {
        let net = Net::default();
        node.stop(&net).await;
    }
}

// The state machine alone: entries handed to it as openraft hands them.

/// The log id of the entry at `index`, written by the leader of term 1.
fn at(index: u64) -> LogId {
    LogId::new(
        LeaderId {
            term: 1,
            node_id: 1,
        },
        index,
    )
}

fn membership_entry(index: u64, nodes: &[u64]) -> Entry {
    Entry::new(
        at(index),
        EntryPayload::Membership(Membership::from(members(nodes))),
    )
}

fn entry(index: u64, op: Operation) -> Entry {
    Entry::new(at(index), EntryPayload::Normal(op))
}

async fn apply(machine: &mut StateMachine, entries: Vec<Entry>) -> io::Result<()> {
    machine
        .apply(futures_util::stream::iter(
            entries.into_iter().map(|entry| Ok((entry, None))),
        ))
        .await
}

/// `n` random operations at positions from `first`, over `keys` keys.
fn random_entries(
    rng: &mut Rng,
    first: u64,
    n: u64,
    keys: u64,
    versions: &mut HashMap<u64, u64>,
) -> Vec<Entry> {
    (first..first + n)
        .map(|index| entry(index, random_operation(rng, keys, versions).0))
        .collect()
}

/// A state machine in `dir`, with the node's flag and what it reports to.
fn open(dir: &Path) -> (StateMachine, Arc<AtomicBool>) {
    open_with(&server_config(&dir.join("store"), &dir.join("log")), dir)
}

fn open_with(config: &Config, dir: &Path) -> (StateMachine, Arc<AtomicBool>) {
    let ready = Arc::new(AtomicBool::new(true));
    let machine = StateMachine::open_with(
        config,
        dir.join("store"),
        ready.clone(),
        Arc::new(crate::metrics::Metrics::default()),
    )
    .expect("the state machine opens");
    (machine, ready)
}

async fn held_by(machine: &StateMachine) -> Held {
    held(
        &machine
            .inspect(Applier::snapshot)
            .await
            .expect("the state machine runs"),
        &[],
    )
}

/// What a pinned checkpoint holds, read from its files.
fn held_in(dir: &Path) -> Held {
    let mapped = MappedDir::map(dir).expect("a catalog directory");
    held(&(mapped.catalog.clone(), mapped.keys.clone()), &[])
}

async fn snapshot_of(machine: &mut StateMachine) -> Snapshot {
    machine
        .try_create_snapshot_builder(true)
        .await
        .expect("a builder")
        .build_snapshot()
        .await
        .expect("a snapshot")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn entries_are_applied_in_order_and_the_position_and_membership_follow() {
    let dir = TempDir::absent("apply");
    let (mut machine, _) = open(dir.path());
    assert_eq!(
        machine.applied_state().await.unwrap(),
        (None, StoredMembership::default())
    );
    assert!(machine.get_current_snapshot().await.unwrap().is_none());

    let (a, b) = (key_of(1), key_of(2));
    apply(
        &mut machine,
        vec![
            membership_entry(0, &[1, 2, 3]),
            Entry::new(at(1), EntryPayload::Blank),
            entry(2, operation(&a, 5, Some(&[(1, 1), (2, 2), (2, 2)]))),
            entry(3, operation(&b, 5, Some(&[(7, 7)]))),
            entry(4, operation(&a, 9, Some(&[(3, 3), (4, 4), (5, 5)]))),
            entry(5, operation(&b, 4, Some(&[(9, 9)]))),
            entry(6, operation(&b, 6, None)),
        ],
    )
    .await
    .unwrap();
    let (applied, membership) = machine.applied_state().await.unwrap();
    assert_eq!(applied, Some(at(6)));
    assert_eq!(membership.log_id(), &Some(at(0)));
    assert_eq!(membership.membership().voter_ids().count(), 3);

    let state = held_by(&machine).await;
    // a: replaced at version 9, three rows; b: added, ignored at 4, removed at 6.
    assert_eq!(state.digests.len(), 1);
    assert_eq!(
        (
            state.digests[0].key,
            state.digests[0].version,
            state.digests[0].rows
        ),
        (a, 9, 3)
    );
    let versions: Vec<_> = state
        .references
        .iter()
        .map(|(key, version, live)| (*key, *version, *live))
        .collect();
    assert_eq!(
        versions,
        vec![
            (Some(a), Some(5), false),
            (Some(b), Some(5), false),
            (Some(a), Some(9), true),
            (Some(b), Some(6), false),
        ],
        "a replaced reference and a removal leave records"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_entry_that_cannot_be_applied_stops_the_state_machine_for_good() {
    for (name, entries) in [
        (
            "out of order",
            vec![
                membership_entry(0, &[1]),
                entry(2, operation(&key_of(1), 1, Some(&[(1, 1)]))),
            ],
        ),
        (
            "not an operation",
            vec![
                membership_entry(0, &[1]),
                entry(1, Operation::new(crate::ops::UPSERT, vec![1, 2, 3])),
            ],
        ),
    ] {
        let dir = TempDir::absent("stops");
        let (mut machine, ready) = open(dir.path());
        let error = apply(&mut machine, entries).await.unwrap_err();
        eprintln!("{name}: {error}");
        assert!(!ready.load(Relaxed), "{name}: the node is not ready");
        assert!(
            apply(&mut machine, vec![membership_entry(9, &[1])])
                .await
                .is_err(),
            "{name}: nothing is applied after"
        );
        assert!(
            machine
                .try_create_snapshot_builder(true)
                .await
                .unwrap()
                .build_snapshot()
                .await
                .is_err(),
            "{name}: and no snapshot is made"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_snapshot_is_a_pinned_checkpoint_that_stays_as_it_was() {
    let mut rng = Rng(seed());
    let dir = TempDir::absent("pin");
    let (mut machine, _) = open(dir.path());
    let mut versions = HashMap::new();
    let mut first = vec![membership_entry(0, &[1, 2, 3])];
    first.extend(random_entries(&mut rng, 1, 60, 30, &mut versions));
    apply(&mut machine, first).await.unwrap();
    let before = held_by(&machine).await;

    let one = snapshot_of(&mut machine).await;
    assert_eq!(one.meta.last_log_id, Some(at(60)));
    assert_eq!(one.meta.last_membership.log_id(), &Some(at(0)));
    let pin = one.snapshot.path().to_path_buf();
    assert!(verify::dir(&pin).is_clean());
    assert_eq!(held_in(&pin), before, "the pin holds what the store held");
    assert_eq!(
        machine.get_current_snapshot().await.unwrap().unwrap().meta,
        one.meta
    );
    let again = snapshot_of(&mut machine).await;
    assert_eq!(
        again.snapshot.path(),
        pin,
        "nothing was applied since: the same checkpoint is the snapshot"
    );
    drop(again);

    // The store goes on: more writes, merges, a newer checkpoint that replaces
    // the files of the old one in the store's directory.
    apply(
        &mut machine,
        random_entries(&mut rng, 61, 80, 30, &mut versions),
    )
    .await
    .unwrap();
    let after = held_by(&machine).await;
    assert_ne!(after, before);
    let two = snapshot_of(&mut machine).await;
    assert_eq!(two.meta.last_log_id, Some(at(140)));
    assert_ne!(two.snapshot.path(), pin);
    assert_eq!(held_in(two.snapshot.path()), after);

    // The old pin is as it was while a handle holds it, and goes with the
    // last.
    assert!(verify::dir(&pin).is_clean());
    assert_eq!(held_in(&pin), before);
    drop(one);
    assert!(
        !pin.exists(),
        "a pin that nothing holds and is not current goes"
    );
    assert!(two.snapshot.path().exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_checkpoint_is_copied_out_of_band_and_installed_and_the_node_goes_on_from_there() {
    let mut rng = Rng(seed());
    let (dir_a, dir_b) = (TempDir::absent("install-a"), TempDir::absent("install-b"));
    let (mut a, _) = open(dir_a.path());
    let (mut b, _) = open(dir_b.path());
    let mut versions = HashMap::new();
    let mut first = vec![membership_entry(0, &[1, 2, 3])];
    first.extend(random_entries(&mut rng, 1, 120, 40, &mut versions));
    apply(&mut a, first).await.unwrap();
    let snapshot = snapshot_of(&mut a).await;

    // Out of band: file by file into a directory of the receiver's.
    let received = b.receive_dir();
    let synced = replica::sync(snapshot.snapshot.path(), &received).unwrap();
    assert!(synced.files_copied > 0);
    b.install_snapshot(&snapshot.meta, Pinned::received(&received))
        .await
        .unwrap();
    assert_eq!(
        b.applied_state().await.unwrap(),
        (
            snapshot.meta.last_log_id,
            snapshot.meta.last_membership.clone()
        )
    );
    assert_eq!(held_by(&b).await, held_by(&a).await);
    assert_eq!(
        b.get_current_snapshot().await.unwrap().unwrap().meta,
        snapshot.meta,
        "the snapshot installed is the node's own"
    );
    let store = dir_b.path().join("store");
    assert_eq!(std::fs::read_to_string(store.join("LIVE")).unwrap(), "2");
    assert_eq!(b.generation(), 2);
    gone(&store.join("live-1")).await;

    // Both go on from the same position.
    let next = random_entries(&mut rng, 121, 60, 40, &mut versions);
    apply(&mut a, next.clone()).await.unwrap();
    apply(&mut b, next).await.unwrap();
    assert_eq!(held_by(&b).await, held_by(&a).await);

    // And the install is what a restart finds.
    let want = held_by(&b).await;
    b.stop();
    drop(b);
    let (mut b, _) = open(dir_b.path());
    assert_eq!(held_by(&b).await.digests, want.digests);
    assert_eq!(b.applied_state().await.unwrap().0.unwrap().index, 180);
    let _ = (a.stop(), b.stop());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_snapshot_that_is_not_what_it_says_or_is_damaged_is_refused() {
    let mut rng = Rng(seed());
    let (dir_a, dir_b) = (TempDir::absent("refuse-a"), TempDir::absent("refuse-b"));
    let (mut a, _) = open(dir_a.path());
    let (mut b, _) = open(dir_b.path());
    let mut versions = HashMap::new();
    let mut first = vec![membership_entry(0, &[1, 2, 3])];
    first.extend(random_entries(&mut rng, 1, 50, 20, &mut versions));
    apply(&mut a, first).await.unwrap();
    let snapshot = snapshot_of(&mut a).await;
    let copy = |to: &StateMachine| {
        let dir = to.receive_dir();
        replica::sync(snapshot.snapshot.path(), &dir).unwrap();
        dir
    };

    // It says it covers a later entry than its manifest does.
    let dir = copy(&b);
    let mut meta = snapshot.meta.clone();
    meta.last_log_id = Some(at(51));
    let error = b
        .install_snapshot(&meta, Pinned::received(&dir))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("manifest"), "{error}");
    assert!(!dir.exists(), "a copy that was refused is removed");

    // A byte of a file is wrong.
    let dir = copy(&b);
    let segment = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|e| e == "afs"))
        .expect("a segment file");
    let mut bytes = std::fs::read(&segment).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0x40;
    // The copy's files are the checkpoint's own where they were linked: write
    // a file of its own.
    std::fs::remove_file(&segment).unwrap();
    std::fs::write(&segment, bytes).unwrap();
    let error = b
        .install_snapshot(&snapshot.meta, Pinned::received(&dir))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("damaged"), "{error}");

    // Nothing was disturbed: the node is as it was, and takes the good one.
    assert_eq!(b.applied_state().await.unwrap().0, None);
    let dir = copy(&b);
    b.install_snapshot(&snapshot.meta, Pinned::received(&dir))
        .await
        .unwrap();
    assert_eq!(held_by(&b).await, held_by(&a).await);
    let _ = (a.stop(), b.stop());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_starts_from_a_seeded_checkpoint() {
    let mut rng = Rng(seed());
    let (dir_a, dir_b) = (TempDir::absent("seed-a"), TempDir::absent("seed-b"));
    let (mut a, _) = open(dir_a.path());
    let mut versions = HashMap::new();
    let mut first = vec![membership_entry(0, &[1, 2, 3])];
    first.extend(random_entries(&mut rng, 1, 70, 20, &mut versions));
    apply(&mut a, first).await.unwrap();
    let snapshot = snapshot_of(&mut a).await;

    let staging = dir_b.path().join("staging");
    replica::sync(snapshot.snapshot.path(), &staging).unwrap();
    let seeded = StateMachine::seed(dir_b.path().join("store"), &staging).unwrap();
    assert_eq!(seeded.position, snapshot.meta.last_log_id);
    assert_eq!(seeded.membership, snapshot.meta.last_membership);
    let error = StateMachine::seed(dir_b.path().join("store"), &staging).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);

    let (mut b, _) = open(dir_b.path());
    assert_eq!(
        b.applied_state().await.unwrap(),
        (
            snapshot.meta.last_log_id,
            snapshot.meta.last_membership.clone()
        )
    );
    assert_eq!(held_by(&b).await, held_by(&a).await);
    let next = random_entries(&mut rng, 71, 30, 20, &mut versions);
    apply(&mut a, next.clone()).await.unwrap();
    apply(&mut b, next).await.unwrap();
    assert_eq!(held_by(&b).await, held_by(&a).await);

    // A checkpoint a node of its own log wrote is no group's.
    let plain = dir_b.path().join("plain");
    let mut store = hashtally::CatalogStore::create(&plain).unwrap();
    store.save().unwrap();
    drop(store);
    let error = StateMachine::seed(dir_b.path().join("other"), &plain).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{error}");
    let _ = (a.stop(), b.stop());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_leaves_a_last_checkpoint_and_a_crash_does_not() {
    let mut rng = Rng(seed());
    let dir = TempDir::absent("restart");
    let mut versions = HashMap::new();
    let (mut machine, _) = open(dir.path());
    let mut first = vec![membership_entry(0, &[1])];
    first.extend(random_entries(&mut rng, 1, 40, 20, &mut versions));
    apply(&mut machine, first).await.unwrap();
    let held_40 = held_by(&machine).await;
    machine.stop();
    drop(machine);

    let (mut machine, _) = open(dir.path());
    let (applied, _) = machine.applied_state().await.unwrap();
    assert_eq!(applied, Some(at(40)), "a stop checkpoints what was applied");
    assert_eq!(held_by(&machine).await, held_40);
    assert_eq!(
        machine
            .get_current_snapshot()
            .await
            .unwrap()
            .unwrap()
            .meta
            .last_log_id,
        Some(at(40)),
        "and pins it"
    );

    apply(
        &mut machine,
        random_entries(&mut rng, 41, 25, 20, &mut versions),
    )
    .await
    .unwrap();
    assert_ne!(held_by(&machine).await, held_40);
    machine.crash();
    drop(machine);

    let (mut machine, _) = open(dir.path());
    let (applied, membership) = machine.applied_state().await.unwrap();
    assert_eq!(
        applied,
        Some(at(40)),
        "a crash leaves the checkpoint before it"
    );
    assert_eq!(membership.log_id(), &Some(at(0)));
    assert_eq!(held_by(&machine).await, held_40);
    machine.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merges_run_off_the_apply_thread_and_leave_what_one_node_applying_the_log_holds() {
    let mut rng = Rng(seed());
    let dir = TempDir::absent("merges");
    let (mut machine, _) = open(dir.path());
    let mut versions = HashMap::new();
    let mut entries = vec![membership_entry(0, &[1])];
    entries.extend(random_entries(&mut rng, 1, 400, 60, &mut versions));
    // In calls of different sizes, as openraft makes them.
    let mut rest = entries.clone();
    for size in [1, 7, 64, 100, 3].iter().cycle() {
        if rest.is_empty() {
            break;
        }
        let call: Vec<_> = rest.drain(..(*size).min(rest.len())).collect();
        apply(&mut machine, call).await.unwrap();
    }
    let (_, model) = replay(&dir.path().join("model"), &entries);
    assert_eq!(held_by(&machine).await, held(&model.snapshot(), &[]));
    assert!(machine.merges() > 0, "merges ran on the merge thread");
    machine.stop();
}

/// A checkpoint openraft asks for begins at the flush of a full write buffer
/// though the reference that filled it is too large for a cheap flush, with no
/// pause between the entries.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_checkpoint_asked_for_begins_between_large_references_that_never_pause() {
    let dir = TempDir::absent("large-references");
    let mut config = server_config(&dir.path().join("store"), &dir.path().join("log"));
    config.buffer_postings = 30_000;
    let (mut machine, _) = open_with(&config, dir.path());
    apply(&mut machine, vec![membership_entry(0, &[1])])
        .await
        .unwrap();
    let large = |index: u64| {
        let rows: Vec<(u32, u32)> = (0..8_000).map(|i| (index as u32 * 97 + i, i)).collect();
        entry(index, operation(&key_of(index), 1, Some(&rows)))
    };
    let mut index = 1;
    apply(&mut machine, vec![large(index)]).await.unwrap();
    let mut builder = machine
        .try_create_snapshot_builder(false)
        .await
        .expect("a builder");
    let asked = tokio::spawn(async move { builder.build_snapshot().await });
    let since = std::time::Instant::now();
    while !asked.is_finished() {
        index += 1;
        // Well before it would begin whatever the buffer holds.
        assert!(
            since.elapsed() < crate::checkpoint::OVERDUE / 2,
            "no checkpoint after {index} entries"
        );
        apply(&mut machine, vec![large(index)]).await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let snapshot = asked.await.expect("a task").expect("a snapshot");
    assert!(snapshot.meta.last_log_id.is_some_and(|id| id.index >= 1));
    machine.stop();
}

// Groups with faults.

/// `n` random operations over `keys` keys, and their rows.
pub(super) fn random_ops(
    rng: &mut Rng,
    n: usize,
    keys: u64,
    versions: &mut HashMap<u64, u64>,
) -> (Vec<Operation>, Vec<Vec<(u32, u32)>>) {
    (0..n)
        .map(|_| random_operation(rng, keys, versions))
        .unzip()
}

/// Every node of `nodes` holds what the first does, searched with `clips`.
pub(super) async fn assert_equal(nodes: &[Node], clips: &[Vec<(u32, u32)>]) -> Held {
    let mut all = Vec::new();
    for node in nodes {
        all.push((node.id, held(&node.copy().await, clips)));
    }
    let (first, rest) = all.split_first().expect("a node");
    for (id, held) in rest {
        assert_eq!(*held, first.1, "node {id} holds what node {} does", first.0);
    }
    all.into_iter().next().expect("a node").1
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_fell_behind_is_sent_a_checkpoint_and_installs_it() {
    let mut rng = Rng(seed());
    let dir = TempDir::absent("behind");
    // A snapshot every 25 entries, the log kept 5 entries behind it.
    let (net, nodes) = group(dir.path(), &[1, 2, 3], &raft_config(25, 5)).await;
    let nodes = Arc::new(nodes);
    let mut versions = HashMap::new();
    let mut rows = Vec::new();

    let (ops, r) = random_ops(&mut rng, 60, 40, &mut versions);
    rows.extend(r);
    let answers = write_all(&nodes, ops, 2).await;
    applied_everywhere(&nodes, *answers.keys().max().unwrap()).await;

    // One follower is cut off while the leader and the other write far past
    // what the leader keeps of its log.
    let leader = nodes.iter().find(|n| n.raft.is_leader()).expect("a leader");
    let victim = nodes
        .iter()
        .find(|n| n.id != leader.id)
        .expect("a follower");
    let behind = *answers.keys().max().expect("answers");
    net.cut(victim.id);
    let (ops, r) = random_ops(&mut rng, 200, 40, &mut versions);
    rows.extend(r);
    let mut last = 0;
    for op in &ops {
        let response = leader
            .raft
            .client_write(op.clone())
            .await
            .expect("a write with a quorum");
        last = response.log_id.index;
    }
    leader
        .raft
        .wait(Some(super::cluster::patience(Duration::from_secs(60))))
        .metrics(
            |m| m.purged.is_some_and(|purged| purged.index > behind),
            "the leader purges the log the cut off node needs",
        )
        .await
        .expect("the log is purged");

    // It comes back, and is sent what it needs.
    net.heal(victim.id);
    victim
        .raft
        .wait(Some(super::cluster::patience(Duration::from_secs(60))))
        .applied_index_at_least(Some(last), "the node catches up")
        .await
        .expect("it catches up");
    let sent = net.sent.lock().unwrap().clone();
    assert!(
        sent.iter()
            .any(|&(_, to, files, bytes)| to == victim.id && files > 0 && bytes > 0),
        "a checkpoint was copied to it: {sent:?}"
    );
    assert_eq!(victim.machine.generation(), 2, "and installed");
    let store = dir.path().join(format!("node{}", victim.id)).join("store");
    assert_eq!(std::fs::read_to_string(store.join("LIVE")).unwrap(), "2");
    gone(&store.join("live-1")).await;

    // Writes go on, to everyone.
    let (ops, r) = random_ops(&mut rng, 40, 40, &mut versions);
    rows.extend(r);
    let answers = write_all(&nodes, ops, 2).await;
    applied_everywhere(&nodes, *answers.keys().max().unwrap()).await;
    let queries = clips(&mut rng, &rows);
    assert_equal(&nodes, &queries).await;
    for node in Arc::into_inner(nodes).expect("no client is left") {
        node.stop(&net).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_node_takes_up_from_its_last_checkpoint_and_the_log() {
    let mut rng = Rng(seed());
    let dir = TempDir::absent("restart-group");
    let config = raft_config(40, u64::MAX / 2);
    let (net, nodes) = group(dir.path(), &[1, 2, 3], &config).await;
    let mut nodes = nodes;
    let mut versions = HashMap::new();
    let mut rows = Vec::new();

    let write_some = |nodes: Arc<Vec<Node>>, ops: Vec<Operation>| write_all_ids(nodes, ops);
    let (ops, r) = random_ops(&mut rng, 100, 40, &mut versions);
    rows.extend(r);
    let shared = Arc::new(nodes);
    let answers = write_some(shared.clone(), ops).await;
    applied_everywhere(&shared, *answers.keys().max().unwrap()).await;
    nodes = Arc::into_inner(shared).expect("no client is left");

    // A follower is stopped; the others go on; it is started again and takes
    // up from its checkpoint, then the log.
    let at = nodes
        .iter()
        .position(|n| !n.raft.is_leader())
        .expect("a follower");
    let stopped = nodes.remove(at);
    let id = stopped.id;
    stopped.stop(&net).await;
    let (ops, r) = random_ops(&mut rng, 60, 40, &mut versions);
    rows.extend(r);
    let shared = Arc::new(nodes);
    let answers = write_some(shared.clone(), ops).await;
    let last = *answers.keys().max().unwrap();
    nodes = Arc::into_inner(shared).expect("no client is left");
    nodes.push(start(id, dir.path(), &net, &config).await);
    applied_everywhere(&nodes, last).await;
    let queries = clips(&mut rng, &rows);
    assert_equal(&nodes, &queries).await;

    // Another is stopped as a crash stops it, with entries applied since its
    // last checkpoint only in its log.
    let (ops, r) = random_ops(&mut rng, 30, 40, &mut versions);
    rows.extend(r);
    let shared = Arc::new(nodes);
    let answers = write_some(shared.clone(), ops).await;
    let last = *answers.keys().max().unwrap();
    applied_everywhere(&shared, last).await;
    nodes = Arc::into_inner(shared).expect("no client is left");
    let at = nodes
        .iter()
        .position(|n| !n.raft.is_leader())
        .expect("a follower");
    let crashed = nodes.remove(at);
    let id = crashed.id;
    crashed.crash(&net).await;
    nodes.push(start(id, dir.path(), &net, &config).await);
    applied_everywhere(&nodes, last).await;
    let queries = clips(&mut rng, &rows);
    assert_equal(&nodes, &queries).await;

    // The leader is stopped: another is elected, and the group goes on.
    let at = nodes
        .iter()
        .position(|n| n.raft.is_leader())
        .expect("a leader");
    let old = nodes.remove(at);
    let id = old.id;
    old.stop(&net).await;
    let (ops, r) = random_ops(&mut rng, 30, 40, &mut versions);
    rows.extend(r);
    let shared = Arc::new(nodes);
    let answers = write_some(shared.clone(), ops).await;
    let last = *answers.keys().max().unwrap();
    nodes = Arc::into_inner(shared).expect("no client is left");
    nodes.push(start(id, dir.path(), &net, &config).await);
    applied_everywhere(&nodes, last).await;
    let queries = clips(&mut rng, &rows);
    assert_equal(&nodes, &queries).await;
    for node in nodes {
        node.stop(&net).await;
    }
}

async fn write_all_ids(nodes: Arc<Vec<Node>>, ops: Vec<Operation>) -> HashMap<u64, Applied> {
    write_all(&nodes, ops, 3).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_learner_seeded_from_a_checkpoint_joins_with_no_snapshot_sent() {
    let mut rng = Rng(seed());
    let dir = TempDir::absent("learner");
    // The leader keeps its log, so that the seeded node can take up from the
    // checkpoint.
    let (net, nodes) = group(dir.path(), &[1, 2, 3], &raft_config(40, u64::MAX / 2)).await;
    let nodes = Arc::new(nodes);
    let mut versions = HashMap::new();
    let (ops, mut rows) = random_ops(&mut rng, 150, 40, &mut versions);
    let answers = write_all(&nodes, ops, 3).await;
    applied_everywhere(&nodes, *answers.keys().max().unwrap()).await;

    // The checkpoint of a node, copied out of band to where the new node is.
    let leader = nodes.iter().find(|n| n.raft.is_leader()).expect("a leader");
    let applied = *answers.keys().max().unwrap();
    // Asked for until it is there: openraft drops the request while it still makes
    // the snapshot before.
    let started = std::time::Instant::now();
    while leader
        .raft
        .metrics()
        .borrow_watched()
        .snapshot
        .is_none_or(|s| s.index < applied)
    {
        assert!(
            started.elapsed() < super::cluster::patience(Duration::from_secs(60)),
            "the leader snapshots what it applied"
        );
        leader.raft.trigger().snapshot().await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let snapshot = leader
        .raft
        .get_snapshot()
        .await
        .unwrap()
        .expect("a snapshot");
    let position = snapshot.meta.last_log_id.expect("a position");
    assert!(position.index >= 40);
    let staging = dir.path().join("staging");
    replica::sync(snapshot.snapshot.path(), &staging).unwrap();
    let new = dir.path().join("node4");
    let seeded = StateMachine::seed(new.join("store"), &staging).unwrap();
    std::fs::remove_dir_all(&staging).unwrap();
    assert_eq!(seeded.position, Some(position));
    LogStore::seed(new.join("log"), position, None).unwrap();

    // It starts with no group of its own, and the leader adds it as a learner.
    let config = raft_config(40, u64::MAX / 2);
    let joiner = start(4, dir.path(), &net, &config).await;
    assert_eq!(
        joiner.machine.clone().applied_state().await.unwrap().0,
        Some(position),
        "it starts where the checkpoint was"
    );
    leader
        .raft
        .add_learner(4, openraft::impls::BasicNode::new("joiner"), true)
        .await
        .expect("the learner is added");
    let (ops, r) = random_ops(&mut rng, 40, 40, &mut versions);
    rows.extend(r);
    let answers = write_all(&nodes, ops, 2).await;
    let last = *answers.keys().max().unwrap();
    joiner
        .raft
        .wait(Some(super::cluster::patience(Duration::from_secs(60))))
        .applied_index_at_least(Some(last), "the learner catches up")
        .await
        .expect("it catches up");
    assert!(
        net.sent.lock().unwrap().iter().all(|&(_, to, ..)| to != 4),
        "no snapshot was sent to it: openraft took it from the log after the checkpoint"
    );
    assert_eq!(joiner.machine.generation(), 1, "it never installed one");

    let mut all: Vec<Node> = Arc::into_inner(nodes).expect("no client is left");
    all.push(joiner);
    let queries = clips(&mut rng, &rows);
    assert_equal(&all, &queries).await;
    for node in all {
        node.stop(&net).await;
    }
}

// openraft's conformance suite for log storage and state machines, run
// against the log store over the WAL and the state machine over the catalog
// store.
//
// The suite applies entries from log index 0 or from wherever it likes,
// skipping positions, which no group does, so the state machine it is given
// lets entries skip positions (see `Applier::allow_gaps`); everything else is
// as it runs. It builds snapshots (of nothing, of blank entries, of
// memberships) and installs one built by a state machine into another, from
// its pin in one directory into the other's. The entries it applies are blank
// ones and memberships: what operations do is checked by the tests above.

/// The cases in openraft's suite (`=0.10.2`). Each is given a store built for
/// it, and one of them builds a leader's and a follower's besides.
const CASES: usize = 46;
const EXTRA_STORES: usize = 2;

struct Builder {
    options: wal::Options,
    built: Arc<std::sync::atomic::AtomicUsize>,
}

fn storage<E: std::error::Error + 'static>(e: E) -> StorageError<TypeConfig> {
    StorageError::write(TypeConfig::err_from_error(&e))
}

#[allow(clippy::unused_async_trait_impl)]
impl StoreBuilder<TypeConfig, LogStore, StateMachine, TempDir> for Builder {
    async fn build(&self) -> Result<(TempDir, LogStore, StateMachine), StorageError<TypeConfig>> {
        self.built.fetch_add(1, Relaxed);
        let dir = TempDir::absent("suite");
        let logs = LogStore::open(dir.path().join("log"), self.options.clone()).map_err(storage)?;
        let (machine, _) = open(dir.path());
        machine.allow_gaps().await;
        Ok((dir, logs, machine))
    }
}

fn run_suite(options: wal::Options) {
    let built = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    TypeConfig::run({
        let built = built.clone();
        async move {
            Suite::test_all(Builder { options, built })
                .await
                .expect("the suite passes");
        }
    });
    assert_eq!(
        built.load(Relaxed),
        CASES + EXTRA_STORES,
        "the suite ran every case"
    );
}

#[test]
fn the_suite_passes_with_the_wals_own_settings() {
    run_suite(wal::Options::default());
}

#[test]
fn the_suite_passes_with_segments_and_batches_of_a_few_records() {
    // A record of a blank entry is 33 bytes: five to a segment, two to a batch.
    run_suite(wal::Options {
        segment_bytes: 200,
        max_batch_bytes: 80,
        ..wal::Options::default()
    });
}

#[test]
fn the_suite_passes_with_a_segment_that_holds_one_record() {
    run_suite(wal::Options {
        segment_bytes: 53,
        max_batch_bytes: 1,
        ..wal::Options::default()
    });
}

// What the group's apply costs over the apply of a node that leads its own log,
// and what a snapshot costs. Not run with the tests:
//
//   cargo test --release --lib raft::machine_tests::costs -- --ignored --nocapture
//
// Taking turns round by round, on tmpfs unless `HASHTALLY_BENCH_DIR` names a
// directory; the median of the rounds.

fn dir_bytes(dir: &Path) -> u64 {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().metadata().unwrap().len())
        .sum()
}

fn median(mut xs: Vec<Duration>) -> Duration {
    xs.sort();
    xs[xs.len() / 2]
}

fn bench_entries(rng: &mut Rng, n: u64, rows: u64, keys: u64) -> Vec<Entry> {
    let mut versions = HashMap::new();
    std::iter::once(membership_entry(0, &[1]))
        .chain((1..=n).map(|index| {
            let key = rng.below(keys);
            let version = versions.entry(key).or_insert(0);
            *version += 1;
            let mut r: Vec<(u32, u32)> = (0..rows)
                .map(|_| (rng.below(1 << 20) as u32, rng.below(1 << 20) as u32))
                .collect();
            r.sort_unstable();
            let payload = crate::ops::upsert_payload(&key_of(key), *version, &r);
            entry(index, Operation::new(crate::ops::UPSERT, payload))
        }))
        .collect()
}

/// The configuration a node has by default, or the tiny one of the tests.
fn bench_config(dir: &Path, tiny: bool) -> Config {
    if tiny {
        return server_config(&dir.join("store"), &dir.join("log"));
    }
    let mut config = Config::new(crate::config::Source::Store {
        path: dir.join("store"),
        wal: dir.join("log"),
    });
    config.log = crate::log::Log::off();
    config
}

#[ignore = "a measurement"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn costs() {
    let base =
        std::env::var("HASHTALLY_BENCH_DIR").map_or_else(|_| std::env::temp_dir(), Into::into);
    let rounds: usize = std::env::var("HASHTALLY_BENCH_ROUNDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(7);
    let mut rng = Rng(seed());
    apply_costs(&base, rounds, &mut rng).await;
    snapshot_costs(&base, rounds, &mut rng).await;
}

async fn apply_costs(base: &Path, rounds: usize, rng: &mut Rng) {
    for (tiny, entries, rows, keys) in [
        (false, 20_000, 40, 5_000),
        (true, 20_000, 40, 5_000),
        (false, 600, 4_150, 300),
    ] {
        let ops = bench_entries(rng, entries, rows, keys);
        let (mut applier_times, mut one, mut chunks) = (Vec::new(), Vec::new(), Vec::new());
        for round in 0..rounds {
            // The apply path of a node that leads its own log, as it runs a
            // batch: apply each, publish once in 64.
            let dir = base.join(format!(
                "hashtally-costs-{}-applier-{round}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let config = bench_config(&dir, tiny);
            let (store, _) = recover::open_store(&dir.join("store"), false).unwrap();
            let store = recover::prepare(&config, store).unwrap();
            let (mut applier, _) = recover::take_over(store, None);
            applier.set_first_position(0);
            applier.set_merge_limit((config.merge_limit > 0).then_some(config.merge_limit));
            applier.set_max_segments(config.max_segments);
            let started = std::time::Instant::now();
            for (i, entry) in ops.iter().enumerate() {
                let id = to_wal(entry.log_id);
                if let EntryPayload::Normal(op) = &entry.payload {
                    applier.apply(id, op.tag(), op.payload()).unwrap();
                } else {
                    applier.advance(id).unwrap();
                }
                if i % 64 == 63 {
                    applier.publish();
                }
                if let Some(merge) = applier.take_merge() {
                    let merged = merge.run();
                    applier.install_merge(merged).ok();
                }
            }
            applier.publish();
            applier_times.push(started.elapsed());
            drop(applier);
            let _ = std::fs::remove_dir_all(&dir);

            for (size, times) in [(1usize, &mut one), (64, &mut chunks)] {
                let dir = base.join(format!(
                    "hashtally-costs-{}-machine-{round}",
                    std::process::id()
                ));
                let _ = std::fs::remove_dir_all(&dir);
                let (mut machine, _) = open_with(&bench_config(&dir, tiny), &dir);
                let mut rest = ops.clone();
                let started = std::time::Instant::now();
                while !rest.is_empty() {
                    let call: Vec<_> = rest.drain(..size.min(rest.len())).collect();
                    apply(&mut machine, call).await.unwrap();
                }
                times.push(started.elapsed());
                machine.stop();
                drop(machine);
                let _ = std::fs::remove_dir_all(&dir);
            }
        }
        let (a, o, c) = (median(applier_times), median(one), median(chunks));
        eprintln!(
            "{entries} entries of {rows} rows, {} buffers: applier {:.1} us/entry, machine one entry a call {:.1} us ({:+.1}%), 64 a call {:.1} us ({:+.1}%)",
            if tiny { "tiny" } else { "default" },
            a.as_secs_f64() * 1e6 / entries as f64,
            o.as_secs_f64() * 1e6 / entries as f64,
            (o.as_secs_f64() / a.as_secs_f64() - 1.0) * 100.0,
            c.as_secs_f64() * 1e6 / entries as f64,
            (c.as_secs_f64() / a.as_secs_f64() - 1.0) * 100.0,
        );
    }
}

/// A snapshot: the store of 2,000 references of 4,150 rows, built, copied out
/// of band and installed.
async fn snapshot_costs(base: &Path, rounds: usize, rng: &mut Rng) {
    let ops = bench_entries(rng, 2_000, 4_150, 2_000);
    let dir = base.join(format!("hashtally-costs-{}-snapshot", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let (mut a, _) = open(&dir.join("a"));
    let (mut b, _) = open(&dir.join("b"));
    apply(&mut a, ops).await.unwrap();
    let (mut build, mut copy, mut install) = (Vec::new(), Vec::new(), Vec::new());
    let mut mib = 0.0;
    for _ in 0..rounds {
        let started = std::time::Instant::now();
        let snapshot = snapshot_of(&mut a).await;
        build.push(started.elapsed());
        mib = dir_bytes(snapshot.snapshot.path()) as f64 / f64::from(1 << 20);
        let received = b.receive_dir();
        let started = std::time::Instant::now();
        replica::sync(snapshot.snapshot.path(), &received).unwrap();
        copy.push(started.elapsed());
        let started = std::time::Instant::now();
        b.install_snapshot(&snapshot.meta, Pinned::received(&received))
            .await
            .unwrap();
        install.push(started.elapsed());
        // A new checkpoint is only made after something was applied.
        let next = entry(
            snapshot.meta.last_log_id.unwrap().index + 1,
            operation(&key_of(1), u64::MAX / 2, Some(&[(1, 1)])),
        );
        apply(&mut a, vec![next]).await.unwrap();
    }
    eprintln!(
        "snapshot of 2,000 references of 4,150 rows ({mib:.0} MiB): the first build and pin {:.1} ms, \
         then after one more entry {:.1} ms, copy {:.1} ms, install {:.1} ms",
        build[0].as_secs_f64() * 1e3,
        median(build[1..].to_vec()).as_secs_f64() * 1e3,
        median(copy).as_secs_f64() * 1e3,
        median(install).as_secs_f64() * 1e3,
    );
    a.stop();
    b.stop();
    let _ = std::fs::remove_dir_all(&dir);
}
