use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use openraft::entry::RaftEntry;
use openraft::impls::BasicNode;
use openraft::impls::EntryPayload;
use openraft::impls::leader_id_adv::LeaderId;
use openraft::storage::{IOFlushed, RaftLogReader, RaftLogStorage};
use openraft::type_config::TypeConfigExt;
use tokio::time::timeout;

use super::*;
use crate::wal::{self, Options, SyncReport};

#[track_caller]
fn assert_empty<T: std::fmt::Debug>(items: impl AsRef<[T]>) {
    let items = items.as_ref();
    assert!(items.is_empty(), "{items:?}");
}

/// A directory removed at the end of the test.
pub(super) struct TempDir(PathBuf);

impl TempDir {
    pub(super) fn new(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "hashtally-server-raft-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, SeqCst)
        ));
        let _ = fs::remove_dir_all(&dir);
        Self(dir)
    }

    pub(super) fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn id(term: u64, index: u64) -> LogId {
    LogId::new(LeaderId { term, node_id: 7 }, index)
}

fn blank(index: u64) -> Entry {
    Entry::new(id(1, index), EntryPayload::Blank)
}

fn operation(index: u64, tag: u8, len: usize) -> Entry {
    let payload: Vec<u8> = (0..len)
        .map(|j| (index as u8).wrapping_add(j as u8) | 1)
        .collect();
    Entry::new(
        id(1, index),
        EntryPayload::Normal(Operation::new(tag, payload)),
    )
}

fn membership(index: u64) -> Entry {
    let nodes: BTreeMap<u64, BasicNode> = (1..=3)
        .map(|n| (n, BasicNode::new(format!("10.0.0.{n}:7000"))))
        .collect();
    Entry::new(
        id(1, index),
        EntryPayload::Membership(Membership::from(nodes)),
    )
}

type Flushed = tokio::sync::oneshot::Receiver<io::Result<()>>;

/// An append, and the receiver of its callback.
async fn append(store: &mut LogStore, entries: Vec<Entry>) -> io::Result<Flushed> {
    let (tx, rx) = TypeConfig::oneshot();
    store.append(entries, IOFlushed::signal(tx)).await?;
    Ok(rx)
}

/// An append, awaited until it is durable.
async fn append_durable(store: &mut LogStore, entries: Vec<Entry>) {
    let rx = append(store, entries).await.unwrap();
    timeout(Duration::from_secs(10), rx)
        .await
        .expect("durable in time")
        .expect("called")
        .expect("durable");
}

async fn read_all(store: &mut LogStore) -> Vec<Entry> {
    store
        .get_log_reader()
        .await
        .try_get_log_entries(..)
        .await
        .unwrap()
}

fn options_with_gate(gate: &Arc<Gate>, reports: &Arc<Mutex<Vec<SyncReport>>>) -> Options {
    let gate = gate.clone();
    let reports = reports.clone();
    Options {
        sync_hook: Some(Arc::new(move |handle| {
            // Only the sync thread's syncs wait: a truncation or a roll syncs
            // on its own thread, and must not be held by what holds an append.
            if std::thread::current().name() == Some("wal-flusher") {
                gate.syncs.fetch_add(1, SeqCst);
                let mut open = gate.open.lock().unwrap();
                while !*open {
                    open = gate.changed.wait(open).unwrap();
                }
            }
            handle.file.sync_data()
        })),
        observer: Some(Arc::new(move |report| {
            reports.lock().unwrap().push(*report);
        })),
        ..Options::default()
    }
}

/// A sync hook's gate: the sync thread's syncs wait at it while it is shut.
struct Gate {
    open: Mutex<bool>,
    changed: std::sync::Condvar,
    syncs: AtomicUsize,
}

impl Gate {
    fn new(open: bool) -> Arc<Self> {
        Arc::new(Self {
            open: Mutex::new(open),
            changed: std::sync::Condvar::new(),
            syncs: AtomicUsize::new(0),
        })
    }

    fn release(&self) {
        *self.open.lock().unwrap() = true;
        self.changed.notify_all();
    }
}

/// Opens the gate when dropped, so that a failing test fails rather than
/// waits for a sync thread that waits for the gate. Declare it after the
/// store, which is dropped (and its sync thread joined) after it.
struct Release(Arc<Gate>);

impl Drop for Release {
    fn drop(&mut self) {
        self.0.release();
    }
}

async fn settle(what: &str, mut ready: impl FnMut() -> bool) {
    for _ in 0..2_000 {
        if ready() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("timed out waiting for {what}");
}

// ------------------------------------------------------------ entries

#[tokio::test]
async fn blank_operation_and_membership_entries_are_read_back_as_written() {
    let dir = TempDir::new("kinds");
    let mut store = LogStore::open(dir.path(), Options::default()).unwrap();
    let finalize = Entry::new(
        id(1, 7),
        EntryPayload::Normal(Operation::finalize(crate::release::RELEASE)),
    );
    let entries = vec![
        blank(1),
        operation(2, 1, 4_150 * 8 + 28),
        operation(3, 2, 28),
        operation(4, 16, 0),
        membership(5),
        blank(6),
        finalize,
    ];
    append_durable(&mut store, entries.clone()).await;
    assert_eq!(read_all(&mut store).await, entries);

    // What a record holds: an operation's tag is its kind and its payload is
    // the payload as it came, so the apply path reads either the same way.
    let records = store.wal().read(1..8, usize::MAX).unwrap();
    let kinds: Vec<u8> = records.iter().map(|r| r.kind).collect();
    assert_eq!(kinds, [BLANK, 1, 2, 16, MEMBERSHIP, BLANK, FINALIZE]);
    // A finalize entry's payload is the release, two bytes.
    assert_eq!(
        records[6].payload,
        crate::release::RELEASE.to_le_bytes().as_slice()
    );
    assert_eq!(records[1].payload.len(), 4_150 * 8 + 28);
    assert!(records[0].payload.is_empty());
    assert!(
        std::str::from_utf8(&records[4].payload)
            .unwrap()
            .contains("10.0.0.2:7000"),
        "a membership is JSON"
    );
    // The term and node of the log id are the record's.
    assert_eq!(
        (records[0].id.term, records[0].id.node, records[0].id.index),
        (1, 7, 1)
    );

    // And again after a restart.
    drop(store);
    let mut store = LogStore::open(dir.path(), Options::default()).unwrap();
    assert_eq!(read_all(&mut store).await, entries);
    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_log_id, Some(id(1, 7)));
    assert_eq!(state.last_purged_log_id, None);
}

#[tokio::test]
async fn the_operations_of_a_read_are_slices_of_its_buffer() {
    let dir = TempDir::new("zero-copy");
    let mut store = LogStore::open(dir.path(), Options::default()).unwrap();
    append_durable(
        &mut store,
        vec![operation(1, 1, 1_000), operation(2, 2, 1_000)],
    )
    .await;
    let entries = read_all(&mut store).await;
    let payload = |e: &Entry| match &e.payload {
        EntryPayload::Normal(op) => op.payload().as_ptr(),
        other => panic!("{other:?}"),
    };
    // Two records of one read sit one head and one payload apart in one buffer.
    let (a, b) = (payload(&entries[0]) as usize, payload(&entries[1]) as usize);
    assert_eq!(b - a, 1_000 + 33);
}

#[tokio::test]
async fn an_entry_that_is_no_operation_is_refused_before_anything_is_written() {
    let dir = TempDir::new("tags");
    let mut store = LogStore::open(dir.path(), Options::default()).unwrap();
    for tag in [0, BLANK, MEMBERSHIP, 6, 15] {
        let refused = append(&mut store, vec![blank(1), operation(2, tag, 10)])
            .await
            .map(drop)
            .unwrap_err();
        assert_eq!(refused.kind(), io::ErrorKind::InvalidInput, "tag {tag}");
    }
    assert!(
        store.wal().last_id().is_none(),
        "the blank entry before it was not written either"
    );
    assert_empty(read_all(&mut store).await);
    // A finalize entry is no operation, and is written when its payload is a
    // release, and only then.
    for payload in [vec![], vec![2], vec![2, 0, 0]] {
        let bad = Entry::new(
            id(1, 2),
            EntryPayload::Normal(Operation::new(FINALIZE, payload)),
        );
        let refused = append(&mut store, vec![blank(1), bad])
            .await
            .map(drop)
            .unwrap_err();
        assert_eq!(refused.kind(), io::ErrorKind::InvalidInput);
    }
    assert!(store.wal().last_id().is_none());
    for tag in [1, 2, 16, 255] {
        assert!(is_operation_tag(tag));
    }
    for tag in [0, 3, 4, 5, 15] {
        assert!(!is_operation_tag(tag));
    }
    assert!(is_normal_tag(FINALIZE) && !is_normal_tag(6));
}

#[tokio::test]
async fn entries_that_are_not_consecutive_are_refused() {
    let dir = TempDir::new("consecutive");
    let mut store = LogStore::open(dir.path(), Options::default()).unwrap();
    let refused = append(&mut store, vec![blank(1), blank(3)])
        .await
        .map(drop)
        .unwrap_err();
    assert_eq!(refused.kind(), io::ErrorKind::InvalidInput);
    assert!(store.wal().last_id().is_none());
    // And after the last one only: a hole, or an overlap.
    append_durable(&mut store, vec![blank(1), blank(2)]).await;
    assert!(append(&mut store, vec![blank(4)]).await.is_err());
    assert!(append(&mut store, vec![blank(2)]).await.is_err());
    append_durable(&mut store, vec![blank(3)]).await;
    assert_eq!(read_all(&mut store).await.len(), 3);
}

#[tokio::test]
async fn a_record_that_is_no_entry_is_an_error_when_read_not_something_to_skip() {
    let dir = TempDir::new("odd-records");
    let store = LogStore::open(dir.path(), Options::default()).unwrap();
    let wal = store.wal().clone();
    let record = |kind, payload: &'static [u8]| wal::Record {
        term: 1,
        node: 7,
        kind,
        payload,
    };
    // A zero kind, a kind the replication layer has not given a meaning to, a
    // blank entry with a payload, a membership that is not JSON, a finalize
    // entry that does not name a release.
    wal.append(&[
        record(0, b""),
        record(9, b""),
        record(BLANK, b"x"),
        record(MEMBERSHIP, b"{"),
        record(FINALIZE, b"x"),
    ])
    .unwrap()
    .await
    .unwrap();
    let mut reader = {
        let mut store = store;
        store.get_log_reader().await
    };
    for index in 1..=5u64 {
        let e = reader.try_get_log_entries(index..=index).await.unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::InvalidData, "index {index}: {e}");
    }
}

// ------------------------------------------------------------ the vote

#[tokio::test]
async fn a_vote_is_replaced_atomically_and_survives_a_restart() {
    let dir = TempDir::new("vote");
    let mut store = LogStore::open(dir.path(), Options::default()).unwrap();
    assert_eq!(
        store.get_log_reader().await.read_vote().await.unwrap(),
        None
    );
    let vote = |term, node, committed| Vote {
        leader_id: LeaderId {
            term,
            node_id: node,
        },
        committed,
    };
    for v in [vote(1, 2, false), vote(3, 1, true), vote(3, 2, false)] {
        store.save_vote(&v).await.unwrap();
        assert_eq!(
            store.get_log_reader().await.read_vote().await.unwrap(),
            Some(v)
        );
        // No temporary file is left behind.
        assert!(!dir.path().join("vote.tmp").exists());
    }
    assert_eq!(fs::metadata(dir.path().join("vote")).unwrap().len(), 21);
    drop(store);
    let mut store = LogStore::open(dir.path(), Options::default()).unwrap();
    assert_eq!(
        store.get_log_reader().await.read_vote().await.unwrap(),
        Some(vote(3, 2, false))
    );
}

#[tokio::test]
async fn a_leftover_temporary_vote_is_removed_and_never_read() {
    let dir = TempDir::new("vote-temp");
    let mut store = LogStore::open(dir.path(), Options::default()).unwrap();
    let vote = Vote {
        leader_id: LeaderId {
            term: 4,
            node_id: 1,
        },
        committed: true,
    };
    store.save_vote(&vote).await.unwrap();
    drop(store);
    // A save that crashed before its rename.
    fs::write(dir.path().join("vote.tmp"), b"half a vote").unwrap();
    let mut store = LogStore::open(dir.path(), Options::default()).unwrap();
    assert!(!dir.path().join("vote.tmp").exists());
    assert_eq!(
        store.get_log_reader().await.read_vote().await.unwrap(),
        Some(vote)
    );
}

#[test]
fn a_damaged_vote_stops_the_node() {
    let dir = TempDir::new("vote-damage");
    {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut store = LogStore::open(dir.path(), Options::default()).unwrap();
            let vote = Vote {
                leader_id: LeaderId {
                    term: 4,
                    node_id: 1,
                },
                committed: true,
            };
            store.save_vote(&vote).await.unwrap();
        });
    }
    let path = dir.path().join("vote");
    let good = fs::read(&path).unwrap();
    let opens_as_corrupt = |bytes: &[u8]| {
        fs::write(&path, bytes).unwrap();
        matches!(
            LogStore::open(dir.path(), Options::default()),
            Err(crate::wal::Error::Corrupt { .. })
        )
    };
    // Every byte flipped, every cut, an unknown flag with a matching checksum
    // is also not a vote.
    for at in 0..good.len() {
        let mut damaged = good.clone();
        damaged[at] ^= 1;
        assert!(opens_as_corrupt(&damaged), "byte {at} flipped");
    }
    for cut in 0..good.len() {
        assert!(opens_as_corrupt(&good[..cut]), "cut at {cut}");
    }
    let mut longer = good.clone();
    longer.push(0);
    assert!(opens_as_corrupt(&longer));
    let mut flag = good.clone();
    flag[16] = 2;
    let crc = crc32c::crc32c(&flag[..17]);
    flag[17..].copy_from_slice(&crc.to_le_bytes());
    assert!(opens_as_corrupt(&flag));
    // The undamaged file still opens.
    fs::write(&path, &good).unwrap();
    assert!(LogStore::open(dir.path(), Options::default()).is_ok());
}

// ------------------------------------------------------------ committed

#[tokio::test]
async fn the_committed_position_is_kept_in_memory_and_never_written() {
    let dir = TempDir::new("committed");
    let mut store = LogStore::open(dir.path(), Options::default()).unwrap();
    assert_eq!(store.read_committed().await.unwrap(), None);
    append_durable(&mut store, vec![blank(1), blank(2)]).await;
    let before = names(dir.path());
    store.save_committed(Some(id(1, 2))).await.unwrap();
    assert_eq!(store.read_committed().await.unwrap(), Some(id(1, 2)));
    store.save_committed(None).await.unwrap();
    assert_eq!(store.read_committed().await.unwrap(), None);
    store.save_committed(Some(id(1, 1))).await.unwrap();
    assert_eq!(names(dir.path()), before, "nothing reached the directory");
    drop(store);
    // After a restart it is unknown, and the state machine catches up as the
    // group says what is committed.
    let mut store = LogStore::open(dir.path(), Options::default()).unwrap();
    assert_eq!(store.read_committed().await.unwrap(), None);
}

fn names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

// ------------------------------------------------------------ purge and seed

#[tokio::test]
async fn a_purge_clips_reads_and_a_purge_past_the_end_moves_the_end_of_the_log() {
    let dir = TempDir::new("purge");
    let options = Options {
        segment_bytes: 200,
        ..Options::default()
    };
    let mut store = LogStore::open(dir.path(), options.clone()).unwrap();
    append_durable(&mut store, (1..=10).map(blank).collect()).await;
    store.purge(id(1, 4)).await.unwrap();
    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(id(1, 4)));
    assert_eq!(state.last_log_id, Some(id(1, 10)));
    let indexes = |entries: Vec<Entry>| entries.iter().map(|e| e.log_id.index).collect::<Vec<_>>();
    assert_eq!(
        indexes(read_all(&mut store).await),
        (5..=10).collect::<Vec<_>>()
    );
    let mut reader = store.get_log_reader().await;
    assert_eq!(
        indexes(reader.try_get_log_entries(2..8).await.unwrap()),
        (5..8).collect::<Vec<_>>()
    );
    assert_empty(reader.try_get_log_entries(1..5).await.unwrap());

    // An installed checkpoint ahead of the log: purged up to a log id the log
    // never reached. The log is empty after it, at that id.
    let ahead = id(3, 25);
    store.purge(ahead).await.unwrap();
    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(ahead));
    assert_eq!(state.last_log_id, Some(ahead));
    assert_empty(read_all(&mut store).await);
    assert!(append(&mut store, vec![blank(11)]).await.is_err());
    append_durable(&mut store, vec![blank(26), blank(27)]).await;
    assert_eq!(indexes(read_all(&mut store).await), [26, 27]);

    drop(store);
    let mut store = LogStore::open(dir.path(), options).unwrap();
    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(ahead));
    assert_eq!(state.last_log_id, Some(id(1, 27)));
}

#[tokio::test]
async fn a_seeded_directory_starts_after_the_checkpoint_with_the_vote_it_was_given() {
    let dir = TempDir::new("seed");
    let path = dir.path().join("log");
    let vote = Vote {
        leader_id: LeaderId {
            term: 9,
            node_id: 2,
        },
        committed: false,
    };
    LogStore::seed(&path, id(3, 100), Some(vote)).unwrap();
    // Not onto a log that exists.
    assert!(matches!(
        LogStore::seed(&path, id(3, 100), None),
        Err(crate::wal::Error::Invalid(_))
    ));
    let mut store = LogStore::open(&path, Options::default()).unwrap();
    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(id(3, 100)));
    assert_eq!(state.last_log_id, Some(id(3, 100)));
    assert_eq!(
        store.get_log_reader().await.read_vote().await.unwrap(),
        Some(vote)
    );
    assert!(append(&mut store, vec![blank(5)]).await.is_err());
    append_durable(&mut store, vec![blank(101)]).await;
    drop(store);
    let mut store = LogStore::open(&path, Options::default()).unwrap();
    assert_eq!(
        store
            .get_log_state()
            .await
            .unwrap()
            .last_log_id
            .unwrap()
            .index,
        101
    );

    // Without a vote there is none.
    let other = dir.path().join("novote");
    LogStore::seed(&other, id(1, 5), None).unwrap();
    let mut store = LogStore::open(&other, Options::default()).unwrap();
    assert_eq!(
        store.get_log_reader().await.read_vote().await.unwrap(),
        None
    );
}

// ------------------------------------------------------------ byte caps

#[tokio::test]
async fn a_read_for_replication_stops_at_the_byte_cap_and_a_big_entry_goes_alone() {
    let dir = TempDir::new("read-cap");
    let mut store = LogStore::open(dir.path(), Options::default()).unwrap();
    // 300 KiB entries: three fit under 1 MiB, four do not.
    let mut entries: Vec<Entry> = (1..=8).map(|i| operation(i, 1, 300 << 10)).collect();
    // And one over the cap by itself, then small ones.
    entries.push(operation(9, 2, 3 << 20));
    entries.extend((10..=12).map(|i| operation(i, 1, 100)));
    append_durable(&mut store, entries.clone()).await;
    let mut reader = store.get_log_reader().await;

    let got = reader.limited_get_log_entries(1, 13).await.unwrap();
    assert_eq!(got.len(), 3);
    assert_eq!(got, entries[..3]);
    let got = reader.limited_get_log_entries(7, 13).await.unwrap();
    assert_eq!(got.len(), 2, "two of 300 KiB, and the next is 3 MiB");
    let got = reader.limited_get_log_entries(9, 13).await.unwrap();
    assert_eq!(got.len(), 1, "an entry over the cap is sent alone");
    assert_eq!(got[0], entries[8]);
    let got = reader.limited_get_log_entries(10, 13).await.unwrap();
    assert_eq!(got.len(), 3);
    // The end of the range bounds it too, and a range past the log is empty.
    assert_eq!(reader.limited_get_log_entries(1, 3).await.unwrap().len(), 2);
    assert_empty(reader.limited_get_log_entries(13, 20).await.unwrap());
    // A read that is not for replication returns the whole range, however big.
    assert_eq!(reader.try_get_log_entries(1..13).await.unwrap(), entries);
}

#[tokio::test]
async fn an_append_is_written_in_batches_of_at_most_a_mebibyte_and_synced_as_it_goes() {
    let dir = TempDir::new("append-cap");
    let reports = Arc::new(Mutex::new(Vec::new()));
    let options = Options {
        observer: Some({
            let reports = reports.clone();
            Arc::new(move |r: &SyncReport| reports.lock().unwrap().push(*r))
        }),
        ..Options::default()
    };
    let mut store = LogStore::open(dir.path(), options).unwrap();
    // Twelve entries of 400 KiB: two to a batch under the cap, six batches.
    let entries: Vec<Entry> = (1..=12).map(|i| operation(i, 1, 400 << 10)).collect();
    append_durable(&mut store, entries.clone()).await;
    assert_eq!(
        reports
            .lock()
            .unwrap()
            .iter()
            .map(|r| r.batches)
            .sum::<usize>(),
        6
    );
    assert_eq!(
        reports.lock().unwrap().iter().map(|r| r.bytes).sum::<u64>(),
        12 * ((400 << 10) + 33)
    );
    assert_eq!(read_all(&mut store).await, entries);
}

// ------------------------------------------------------------ durability and order

#[tokio::test]
async fn the_callback_comes_only_after_the_sync_and_a_reader_sees_the_entries_before_it() {
    let dir = TempDir::new("callback");
    let gate = Gate::new(false);
    let reports = Arc::new(Mutex::new(Vec::new()));
    let mut store = LogStore::open(dir.path(), options_with_gate(&gate, &reports)).unwrap();
    let _open_on_drop = Release(gate.clone());
    let mut rx = append(&mut store, vec![blank(1), operation(2, 1, 500)])
        .await
        .unwrap();
    settle("the sync to start", || gate.syncs.load(SeqCst) == 1).await;
    // Written, so a read sees them; not durable, so no callback.
    assert_eq!(read_all(&mut store).await.len(), 2);
    assert_eq!(
        store.get_log_state().await.unwrap().last_log_id,
        Some(id(1, 2))
    );
    assert!(
        timeout(Duration::from_millis(150), &mut rx).await.is_err(),
        "called before its sync"
    );
    gate.release();
    timeout(Duration::from_secs(10), rx)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn appends_that_arrive_during_a_sync_share_the_next_one() {
    let dir = TempDir::new("share");
    let gate = Gate::new(false);
    let reports = Arc::new(Mutex::new(Vec::new()));
    let mut store = LogStore::open(dir.path(), options_with_gate(&gate, &reports)).unwrap();
    let _open_on_drop = Release(gate.clone());
    let first = append(&mut store, vec![blank(1)]).await.unwrap();
    settle("the first sync to start", || gate.syncs.load(SeqCst) == 1).await;
    let mut rest = Vec::new();
    for i in 2..=6 {
        rest.push(append(&mut store, vec![blank(i)]).await.unwrap());
    }
    gate.release();
    timeout(Duration::from_secs(10), first)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    for rx in rest {
        timeout(Duration::from_secs(10), rx)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    assert_eq!(gate.syncs.load(SeqCst), 2);
    assert_eq!(
        reports
            .lock()
            .unwrap()
            .iter()
            .map(|r| r.batches)
            .collect::<Vec<_>>(),
        [1, 5]
    );
}

#[tokio::test]
async fn a_truncation_waits_for_the_appends_still_waiting_for_their_sync() {
    let dir = TempDir::new("truncate-waits");
    let gate = Gate::new(true);
    let reports = Arc::new(Mutex::new(Vec::new()));
    let mut store = LogStore::open(dir.path(), options_with_gate(&gate, &reports)).unwrap();
    append_durable(&mut store, vec![blank(1), blank(2)]).await;
    // Hold the next sync.
    *gate.open.lock().unwrap() = false;
    let _open_on_drop = Release(gate.clone());
    let mut rx = append(&mut store, vec![blank(3), blank(4)]).await.unwrap();
    settle("the sync to start", || gate.syncs.load(SeqCst) == 2).await;
    let truncation = tokio::spawn(async move {
        store.truncate_after(Some(id(1, 2))).await.unwrap();
        store
    });
    // The store is the task's now, and dropped with its handle: the gate must
    // be open by then, even if an assertion below fails.
    let _open_before_the_store_is_dropped = Release(gate.clone());
    // Not while the append the cut would cover is waiting.
    assert!(timeout(Duration::from_millis(200), &mut rx).await.is_err());
    assert!(
        !truncation.is_finished(),
        "cut entries whose sync was awaited"
    );
    gate.release();
    timeout(Duration::from_secs(10), rx)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let mut store = timeout(Duration::from_secs(10), truncation)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        store.get_log_state().await.unwrap().last_log_id,
        Some(id(1, 2))
    );
    assert_eq!(read_all(&mut store).await.len(), 2);
    // The log goes on from the cut, and the cut is what a restart finds.
    append_durable(&mut store, vec![operation(3, 2, 10)]).await;
    drop(store);
    let mut store = LogStore::open(dir.path(), Options::default()).unwrap();
    assert_eq!(read_all(&mut store).await.len(), 3);
}

#[tokio::test]
async fn a_truncation_to_nothing_empties_the_log_and_one_past_the_end_does_nothing() {
    let dir = TempDir::new("truncate");
    let mut store = LogStore::open(dir.path(), Options::default()).unwrap();
    append_durable(&mut store, (1..=5).map(blank).collect()).await;
    store.truncate_after(Some(id(1, 5))).await.unwrap();
    assert_eq!(read_all(&mut store).await.len(), 5);
    store.truncate_after(Some(id(1, 3))).await.unwrap();
    assert_eq!(read_all(&mut store).await.len(), 3);
    store.truncate_after(None).await.unwrap();
    let state = store.get_log_state().await.unwrap();
    assert_eq!((state.last_log_id, state.last_purged_log_id), (None, None));
    append_durable(&mut store, vec![blank(1)]).await;
}

#[tokio::test]
async fn a_failed_sync_reaches_openraft_as_an_error_and_stops_the_log() {
    let dir = TempDir::new("failed");
    let calls = Arc::new(AtomicUsize::new(0));
    let options = {
        let calls = calls.clone();
        Options {
            sync_hook: Some(Arc::new(move |handle| {
                if calls.fetch_add(1, SeqCst) == 1 {
                    return Err(io::Error::other("the disk went away"));
                }
                handle.file.sync_data()
            })),
            ..Options::default()
        }
    };
    let mut store = LogStore::open(dir.path(), options).unwrap();
    append_durable(&mut store, vec![blank(1)]).await;
    let rx = append(&mut store, vec![blank(2)]).await.unwrap();
    let told = timeout(Duration::from_secs(10), rx).await.unwrap().unwrap();
    let error = told.unwrap_err();
    assert!(error.to_string().contains("the disk went away"), "{error}");
    // Every write now fails, and reads still work.
    assert!(append(&mut store, vec![blank(3)]).await.is_err());
    assert!(store.purge(id(1, 1)).await.is_err());
    assert!(store.truncate_after(Some(id(1, 1))).await.is_err());
    assert_eq!(read_all(&mut store).await.len(), 2);
}

#[tokio::test]
async fn a_record_damaged_on_disk_is_an_error_on_read() {
    let dir = TempDir::new("damaged");
    let mut store = LogStore::open(dir.path(), Options::default()).unwrap();
    append_durable(&mut store, vec![operation(1, 1, 100), operation(2, 1, 100)]).await;
    let segment = fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|e| e == "wal"))
        .unwrap();
    let mut bytes = fs::read(&segment).unwrap();
    let at = bytes.len() - 50;
    bytes[at] ^= 1;
    fs::write(&segment, bytes).unwrap();
    let error = store
        .get_log_reader()
        .await
        .try_get_log_entries(1..3)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{error}");
}

#[tokio::test]
async fn readers_clone_and_see_what_the_store_appends() {
    let dir = TempDir::new("readers");
    let mut store = LogStore::open(dir.path(), Options::default()).unwrap();
    let mut a = store.get_log_reader().await;
    let mut b = a.clone();
    append_durable(&mut store, vec![blank(1)]).await;
    assert_eq!(a.try_get_log_entries(1..2).await.unwrap().len(), 1);
    store
        .save_vote(&Vote {
            leader_id: LeaderId {
                term: 2,
                node_id: 1,
            },
            committed: false,
        })
        .await
        .unwrap();
    assert_eq!(b.read_vote().await.unwrap().unwrap().leader_id.term, 2);
}

/// Many appends in flight at once, their callbacks made on the sync thread
/// while the runtime's threads run: none is lost or reordered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_appends_in_flight_complete_in_log_order() {
    let dir = TempDir::new("flood");
    let mut store = LogStore::open(dir.path(), Options::default()).unwrap();
    let mut done = Vec::new();
    for i in 1..=300u64 {
        done.push(
            append(&mut store, vec![operation(i, 1, 2_000)])
                .await
                .unwrap(),
        );
    }
    for rx in done {
        timeout(Duration::from_secs(30), rx)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    let entries = read_all(&mut store).await;
    assert_eq!(entries.len(), 300);
    assert!(entries.iter().zip(1..).all(|(e, i)| e.log_id.index == i));
}
