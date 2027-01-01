//! The log archiver over groups of nodes in one process: leaders that change,
//! and nodes that are cut off from the group but not from the archive, while the
//! log is shipped. What must hold: every position of the committed log is in the
//! archive, the archive reads back as the log every node has, each position once,
//! however the chunks overlap.

#![allow(clippy::float_cmp, reason = "gauges that hold whole numbers")]

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, Instant};

use openraft::ServerState;
use openraft::type_config::async_runtime::WatchReceiver;

use super::cluster::*;
use super::machine_tests::{applied_everywhere, random_ops, seed, write};
use crate::archive::DirArchive;
use crate::archive::log::{self, Chunk};
use crate::archiver::tests::{Flaky, settings};
use crate::archiver::{self, Archived, Parts};
use crate::log::Log;
use crate::test_dir::TempDir;
use crate::wal;

/// At most one of these groups runs at a time: three nodes of a group in
/// one process, several groups beside the other tests of the crate, are slower
/// to elect than the harness waits on a machine that is busy.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Timers that a stall of a second does not upset, for a machine that is busy
/// (the harness's, 200 to 400 ms, are for tests that want elections fast), and
/// no snapshot: the whole log stays, as the archive is to say.
fn calm_config() -> Arc<openraft::Config> {
    Arc::new(
        openraft::Config {
            heartbeat_interval: 100,
            election_timeout_min: 1000,
            election_timeout_max: 2000,
            snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(1_000_000),
            max_in_snapshot_log_to_keep: 1000,
            purge_batch_size: 8,
            ..openraft::Config::default()
        }
        .validate()
        .expect("a valid configuration"),
    )
}

/// The archiver's log lines, with the node's id, for a test that fails.
struct Prefixed(u64);

impl std::io::Write for Prefixed {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        eprint!("node {}: {}", self.0, String::from_utf8_lossy(bytes));
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// One node's archiver, over the archive all the nodes share.
struct Shipper {
    /// Whether the archiver may ship when its node leads: a test holds it back.
    allow: Arc<AtomicBool>,
    state: Arc<Archived>,
    handle: archiver::Handle,
    archive: Flaky,
    stage: PathBuf,
    node: Node,
}

/// Start the archiver of `node`, which ships when the node leads.
fn ship(node: &Node, root: &Path, every: Duration, bytes: u64) -> Shipper {
    let archive = Flaky {
        inner: DirArchive::open(root.join("archive")).expect("the archive"),
        script: Arc::default(),
    };
    let metrics = node.raft.metrics();
    let allow = Arc::new(AtomicBool::new(true));
    let lead = allow.clone();
    let state = Arc::new(Archived::new());
    let staging = root.join(format!("node{}", node.id)).join("stage");
    let handle = archiver::start(Parts {
        archive: archive.clone(),
        wal: node.reader.wal().clone(),
        applied: {
            let metrics = node.raft.metrics();
            Arc::new(move || {
                metrics
                    .borrow_watched()
                    .last_applied
                    .map_or(0, |id| id.index)
            })
        },
        lead: Arc::new(move || {
            lead.load(Relaxed) && metrics.borrow_watched().state == ServerState::Leader
        }),
        state: state.clone(),
        settings: settings(every, bytes),
        stage: staging.clone(),
        // Set HASHTALLY_ARCHIVE_TEST_LOG to see what each archiver says.
        log: if std::env::var_os("HASHTALLY_ARCHIVE_TEST_LOG").is_some() {
            Log::to(Prefixed(node.id))
        } else {
            Log::off()
        },
        advanced: None,
    })
    .expect("the archiver starts");
    Shipper {
        allow,
        state,
        handle,
        archive,
        stage: staging,
        node: node.clone(),
    }
}

fn metric(state: &Archived, name: &str) -> f64 {
    let mut text = String::new();
    state.render(&mut text);
    text.lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or_else(|| panic!("no metric {name}"))
}

async fn chunks(root: &Path) -> Vec<Chunk> {
    let archive = DirArchive::open(root.join("archive")).expect("the archive");
    log::list(&archive, None).await.expect("a listing")
}

/// Wait until the archive reaches `upto`.
async fn archived_to(root: &Path, upto: u64) -> Vec<Chunk> {
    let started = Instant::now();
    loop {
        let chunks = chunks(root).await;
        if log::end(&chunks).is_some_and(|c| c.last >= upto) {
            return chunks;
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "the archive did not reach {upto}: {chunks:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The archive, read from position 0 to `upto`, is the log of every node of
/// the group, each position once, in order.
async fn assert_archive_is_the_log(root: &Path, nodes: &[Node], upto: u64) -> Vec<Chunk> {
    let chunks = chunks(root).await;
    let wanted = log::cover(&chunks, 0, upto).expect("the archive has no gap");
    let archive = DirArchive::open(root.join("archive")).expect("the archive");
    let scratch = root.join("restore");
    std::fs::create_dir_all(&scratch).unwrap();
    let mut reader = log::Reader::new(&archive, wanted, 0, upto, &scratch);
    let mut read: Vec<wal::Entry> = Vec::new();
    while let Some(entries) = reader.next_batch().await.expect("the archive reads") {
        read.extend(entries);
    }
    assert_eq!(read.len() as u64, upto + 1, "every position once");
    for (at, entry) in read.iter().enumerate() {
        assert_eq!(entry.id.index, at as u64, "in order");
    }
    for node in nodes {
        let held = node
            .reader
            .wal()
            .read(0..upto + 1, usize::MAX)
            .expect("the log");
        assert_eq!(held, read, "the archive is what node {} holds", node.id);
    }
    chunks
}

/// How many chunks begin before the one before them ends.
fn overlaps(chunks: &[Chunk]) -> usize {
    let mut sorted = chunks.to_vec();
    sorted.sort_by_key(|c| (c.last, c.first));
    sorted
        .windows(2)
        .filter(|w| w[1].first <= w[0].last)
        .count()
}

fn leader<'a>(nodes: &'a [Node], not: &[u64]) -> &'a Node {
    nodes
        .iter()
        .find(|n| !not.contains(&n.id) && n.raft.is_leader())
        .expect("a leader")
}

async fn new_leader<'a>(nodes: &'a [Node], not: &[u64]) -> &'a Node {
    let started = Instant::now();
    loop {
        if let Some(node) = nodes
            .iter()
            .find(|n| !not.contains(&n.id) && n.raft.is_leader())
        {
            return node;
        }
        assert!(started.elapsed() < Duration::from_secs(30), "no new leader");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The log position the node has applied, by the raft metrics.
fn applied_of(node: &Node) -> u64 {
    node.raft
        .metrics()
        .borrow_watched()
        .last_applied
        .map_or(0, |id| id.index)
}

/// The position every node has applied, once they are quiet.
async fn settled(nodes: &[Node]) -> u64 {
    let top = nodes.iter().map(applied_of).max().expect("a node");
    applied_everywhere(nodes, top).await;
    top
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_changes_and_partitions_while_the_log_is_archived_leave_no_gap_and_no_overlap_a_restore_cannot_read()
 {
    let _alone = ONE_AT_A_TIME.lock().await;
    let mut rng = Rng(seed());
    let dir = TempDir::absent("archive-changes");
    // No snapshots: the log is all there, as the archive must say.
    let (net, nodes) = group(dir.path(), &[1, 2, 3], &calm_config()).await;
    // Chunks of about 3 KB, and a clock that ships what is left in 60 ms.
    let shippers: Vec<Shipper> = nodes
        .iter()
        .map(|n| ship(n, dir.path(), Duration::from_millis(60), 3000))
        .collect();
    let mut versions = HashMap::new();
    let mut leaders = std::collections::BTreeSet::new();
    for round in 0..8 {
        let (ops, _) = random_ops(&mut rng, 20, 40, &mut versions);
        for op in &ops {
            write(&nodes, op).await;
        }
        // Cut off the leader in the even rounds, a follower in the odd: from
        // the group, not from the archive.
        let now = leader(&nodes, &[]).id;
        leaders.insert(now);
        let victim = if round % 2 == 0 {
            now
        } else {
            nodes.iter().find(|n| n.id != now).expect("a follower").id
        };
        net.cut(victim);
        let rest: Vec<Node> = nodes.iter().filter(|n| n.id != victim).cloned().collect();
        let (ops, _) = random_ops(&mut rng, 15, 40, &mut versions);
        for op in &ops {
            write(&rest, op).await;
        }
        leaders.insert(new_leader(&rest, &[]).await.id);
        net.heal(victim);
        settled(&nodes).await;
    }
    let top = settled(&nodes).await;
    assert!(leaders.len() >= 2, "the leadership moved: {leaders:?}");

    archived_to(dir.path(), top).await;
    let chunks = assert_archive_is_the_log(dir.path(), &nodes, top).await;
    let shipped: Vec<f64> = shippers
        .iter()
        .map(|s| metric(&s.state, "hashtally_archive_log_uploads_total"))
        .collect();
    eprintln!(
        "{} chunks, {} overlapping; uploads by node: {shipped:?}; leaders {leaders:?}",
        chunks.len(),
        overlaps(&chunks)
    );
    assert!(
        shipped.iter().filter(|&&n| n > 0.0).count() >= 2,
        "more than one node shipped: {shipped:?}"
    );
    for s in &shippers {
        assert_eq!(metric(&s.state, "hashtally_archive_log_blocked"), 0.0);
        assert_eq!(metric(&s.state, "hashtally_archive_log_errors_total"), 0.0);
    }
    // Only the leader ships, and the followers know where the archive ends.
    let now = leader(&nodes, &[]).id;
    for s in &shippers {
        let active = metric(&s.state, "hashtally_archive_log_active");
        assert_eq!(active == 1.0, s.node.id == now, "node {}", s.node.id);
    }
    for s in &shippers {
        let state = s.state.clone();
        let started = Instant::now();
        // At least: a late election adds a blank entry, which is archived too.
        while state.last().is_none_or(|last| last < top) {
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "node {} has not seen the archive's end ({:?}, want {top})",
                s.node.id,
                state.last()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    for s in shippers {
        s.handle.stop().await;
    }
    for node in nodes {
        node.stop(&net).await;
    }
}

/// The leader's upload hangs while committed positions are staged for it, it is
/// cut off and deposed, and the group goes on; then its upload goes through, late.
/// With `hold_successors`, the other nodes ship only once the group has
/// committed more than the old leader had applied, so that the late chunk is a
/// different one from theirs and overlaps it; without, the new leader ships what
/// it has at once, which is the very run the old leader staged.
#[allow(clippy::too_many_lines, reason = "one scenario, told in order")]
async fn deposed_leader(name: &str, hold_successors: bool) {
    let _alone = ONE_AT_A_TIME.lock().await;
    let mut rng = Rng(seed());
    let dir = TempDir::absent(name);
    let (net, nodes) = group(dir.path(), &[1, 2, 3], &calm_config()).await;
    let shippers: Vec<Shipper> = nodes
        .iter()
        .map(|n| ship(n, dir.path(), Duration::from_millis(60), 1 << 20))
        .collect();
    let mut versions = HashMap::new();
    let (ops, _) = random_ops(&mut rng, 30, 40, &mut versions);
    for op in &ops {
        write(&nodes, op).await;
    }
    let top = settled(&nodes).await;
    archived_to(dir.path(), top).await;

    // The leader's upload hangs, as a request to a backend that has stopped
    // answering does, with some committed positions staged for it.
    let old = leader(&nodes, &[]).id;
    let old_shipper = shippers.iter().find(|s| s.node.id == old).unwrap();
    // It has put all it was to and knows it, and stays so for a while: nothing is
    // on its way.
    let started = Instant::now();
    let mut quiet_since = None;
    loop {
        let level = old_shipper.state.last() == Some(applied_of(&old_shipper.node));
        quiet_since = if level {
            quiet_since.or(Some(Instant::now()))
        } else {
            None
        };
        if quiet_since.is_some_and(|since| since.elapsed() >= Duration::from_millis(300)) {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the old leader ships"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    old_shipper.archive.script().hold_puts = true;
    let at_hold = log::end(&chunks(dir.path()).await).unwrap().last;
    let stored_before = old_shipper.archive.script().stored.len();
    let (ops, _) = random_ops(&mut rng, 10, 40, &mut versions);
    for op in &ops {
        write(&nodes, op).await;
    }
    let started = Instant::now();
    while std::fs::read_dir(&old_shipper.stage).map_or(0, Iterator::count) == 0 {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the upload did not start"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let before = chunks(dir.path()).await;
    assert_eq!(
        log::end(&before).unwrap().last,
        at_hold,
        "the held chunk is not in the archive"
    );
    if hold_successors {
        for s in shippers.iter().filter(|s| s.node.id != old) {
            s.allow.store(false, Relaxed);
        }
    }

    // The leader is cut off and deposed; the group goes on without it.
    net.cut(old);
    let rest: Vec<Node> = nodes.iter().filter(|n| n.id != old).cloned().collect();
    let (ops, _) = random_ops(&mut rng, 10, 40, &mut versions);
    for op in &ops {
        write(&rest, op).await;
    }
    new_leader(&rest, &[old]).await;
    let top_rest = settled(&rest).await;
    assert!(
        top_rest > old_shipper.state.last().unwrap(),
        "the group committed more"
    );
    // The new leader continues the archive from where it ends, which does not
    // yet hold what the old leader's upload brings.
    for s in &shippers {
        s.allow.store(true, Relaxed);
    }
    let during = archived_to(dir.path(), top_rest).await;
    assert_eq!(
        overlaps(&during),
        0,
        "the new leader's chunks follow the archive's end: {during:?}"
    );

    // The old leader's upload goes through, late, with the positions it was told
    // were committed; then it hears of the new term.
    old_shipper.archive.script().hold_puts = false;
    let started = Instant::now();
    while old_shipper.archive.script().stored.len() == stored_before {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the late upload did not land"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    net.heal(old);
    let top = settled(&nodes).await;
    archived_to(dir.path(), top).await;
    let after = assert_archive_is_the_log(dir.path(), &nodes, top).await;

    // What the old leader stored, late: the chunk it had staged, and perhaps what
    // it applied before it knew it was deposed. All of it is committed.
    let late: Vec<Chunk> = old_shipper.archive.script().stored[stored_before..]
        .iter()
        .map(|key| Chunk::parse(key).unwrap())
        .collect();
    assert!(
        late[0].last <= top_rest,
        "{late:?} holds committed positions only"
    );
    let theirs = |c: &Chunk| {
        after
            .iter()
            .any(|o| !late.contains(o) && o.first <= c.first && o.last >= c.last)
    };
    if hold_successors {
        // The new leader's chunk takes in the staged one, and more: two chunks
        // that overlap, the archive reading as the log all the same.
        assert!(
            theirs(&late[0]),
            "a chunk of the new leader's covers the late one: {after:?} / {late:?}"
        );
        assert!(overlaps(&after) >= 1, "the chunks overlap: {after:?}");
        assert!(
            after.contains(&late[0]),
            "the late chunk is in the archive: {after:?}"
        );
    } else {
        // The new leader usually staged the very run the old leader had: one
        // chunk, put twice, stored once. If it staged a longer one, they overlap.
        assert!(after.contains(&late[0]), "{after:?}");
        assert_eq!(after.iter().filter(|c| **c == late[0]).count(), 1);
    }
    // The group goes on, and so does the archive.
    let (ops, _) = random_ops(&mut rng, 10, 40, &mut versions);
    for op in &ops {
        write(&nodes, op).await;
    }
    let top = settled(&nodes).await;
    archived_to(dir.path(), top).await;
    assert_archive_is_the_log(dir.path(), &nodes, top).await;
    for s in shippers {
        s.handle.stop().await;
    }
    for node in nodes {
        node.stop(&net).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deposed_leaders_late_upload_overlaps_the_new_leaders_and_the_archive_reads_as_the_log() {
    deposed_leader("archive-deposed-overlap", true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deposed_leaders_late_upload_leaves_the_archive_whole_whether_it_is_the_new_leaders_chunk_or_a_shorter_one()
 {
    deposed_leader("archive-deposed-same", false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_blank_entry_of_an_election_is_archived_though_no_write_follows_it() {
    let _alone = ONE_AT_A_TIME.lock().await;
    let mut rng = Rng(seed());
    let dir = TempDir::absent("archive-blank");
    let (net, nodes) = group(dir.path(), &[1, 2, 3], &calm_config()).await;
    let shippers: Vec<Shipper> = nodes
        .iter()
        .map(|n| ship(n, dir.path(), Duration::from_millis(60), 1 << 20))
        .collect();
    let mut versions = HashMap::new();
    let (ops, _) = random_ops(&mut rng, 10, 40, &mut versions);
    for op in &ops {
        write(&nodes, op).await;
    }
    let before = settled(&nodes).await;
    archived_to(dir.path(), before).await;

    // The leader is cut off, the others elect, and the new leader's first entry,
    // a blank one that changes nothing the catalog holds, is committed and
    // applied. No write comes after it.
    let old = leader(&nodes, &[]).id;
    net.cut(old);
    let rest: Vec<Node> = nodes.iter().filter(|n| n.id != old).cloned().collect();
    new_leader(&rest, &[old]).await;
    let started = Instant::now();
    while rest.iter().all(|n| applied_of(n) <= before) {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the election left no entry after {before}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let top = settled(&rest).await;
    archived_to(dir.path(), top).await;

    net.heal(old);
    let top = settled(&nodes).await;
    archived_to(dir.path(), top).await;
    assert_archive_is_the_log(dir.path(), &nodes, top).await;
    for s in shippers {
        s.handle.stop().await;
    }
    for node in nodes {
        node.stop(&net).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_of_one_archives_its_log_from_the_first_entry() {
    let _alone = ONE_AT_A_TIME.lock().await;
    let mut rng = Rng(seed());
    let dir = TempDir::absent("archive-one");
    let (net, nodes) = group(dir.path(), &[1], &calm_config()).await;
    let shipper = ship(&nodes[0], dir.path(), Duration::from_millis(60), 4000);
    let mut versions = HashMap::new();
    let (ops, _) = random_ops(&mut rng, 40, 40, &mut versions);
    for op in &ops {
        write(&nodes, op).await;
    }
    let top = settled(&nodes).await;
    archived_to(dir.path(), top).await;
    let chunks = assert_archive_is_the_log(dir.path(), &nodes, top).await;
    assert_eq!(
        chunks[0]
            .first
            .min(chunks.iter().map(|c| c.first).min().unwrap()),
        0
    );
    assert!(chunks.len() >= 2, "{chunks:?}");
    assert_eq!(overlaps(&chunks), 0);
    shipper.handle.stop().await;
    for node in nodes {
        node.stop(&net).await;
    }
}
