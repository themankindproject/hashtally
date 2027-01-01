use std::io::Write;
use std::ops::Range;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;

use hashtally::CatalogStore;

use super::*;
use crate::archive::mem::MemArchive;
use crate::archive::{DirArchive, Error as ArchiveError, ObjectInfo, Stored};
use crate::test_dir::TempDir;
use crate::wal::LogId;

const EVERY: Duration = Duration::from_millis(400);

/// A checkpoint directory at log position \`index\`, of the references \`refs\`.
fn checkpoint_at(dir: &TempDir, name: &str, refs: Range<u32>, index: u64) -> PathBuf {
    let path = dir.sub(name);
    let mut store = CatalogStore::create(&path).expect("a store");
    store.set_spill_postings(0);
    for n in refs {
        let mut key = [3; 16];
        key[12..].copy_from_slice(&n.to_be_bytes());
        let rows: Vec<(u32, u32)> = (0..40).map(|i| (n * 13 + i * 7 % 997, i)).collect();
        store.upsert(key, 1, rows).expect("an upsert");
    }
    store.set_metadata(checkpoint::encode(LogId {
        term: 1,
        node: 1,
        index,
    }));
    store.save().expect("a save");
    path
}

/// What a test changes in an archive that works: S3's clock refusal, a
/// stopped upload, a failed listing.
#[derive(Clone)]
struct Flaky {
    inner: MemArchive,
    skew: Arc<AtomicBool>,
    hang: Arc<AtomicBool>,
    puts: Arc<AtomicUsize>,
}

impl Flaky {
    fn new() -> Self {
        Self {
            inner: MemArchive::default(),
            skew: Arc::new(AtomicBool::new(false)),
            hang: Arc::new(AtomicBool::new(false)),
            puts: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn refuse(&self) -> Result<(), ArchiveError> {
        if self.skew.load(Relaxed) {
            return Err(ArchiveError::Remote {
                op: "list",
                status: Some(403),
                code: "RequestTimeTooSkewed".into(),
                message:
                    "The difference between the request time and the current time is too large."
                        .into(),
            });
        }
        Ok(())
    }
}

impl Archive for Flaky {
    async fn put(&self, key: &str, path: &Path) -> Result<(), ArchiveError> {
        self.inner.put(key, path).await
    }

    async fn put_if_absent(&self, key: &str, path: &Path) -> Result<Stored, ArchiveError> {
        self.refuse()?;
        self.puts.fetch_add(1, Relaxed);
        if self.hang.load(Relaxed) {
            std::future::pending::<()>().await;
        }
        self.inner.put_if_absent(key, path).await
    }

    async fn get(&self, key: &str, path: &Path) -> Result<u64, ArchiveError> {
        self.inner.get(key, path).await
    }

    async fn head(&self, key: &str) -> Result<Option<ObjectInfo>, ArchiveError> {
        self.refuse()?;
        self.inner.head(key).await
    }

    async fn list(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ObjectInfo>, ArchiveError> {
        self.refuse()?;
        self.inner.list(prefix, start_after).await
    }

    async fn delete(&self, key: &str) -> Result<(), ArchiveError> {
        self.inner.delete(key).await
    }
}

/// A node whose role and newest checkpoint a test sets.
struct FakeHost {
    node: Option<u64>,
    role: Arc<Mutex<Role>>,
    newest: Arc<Mutex<Option<(u64, PathBuf)>>>,
    scratch: PathBuf,
}

impl FakeHost {
    fn new(dir: &TempDir, node: u64, role: Role) -> Self {
        Self {
            node: Some(node),
            role: Arc::new(Mutex::new(role)),
            newest: Arc::new(Mutex::new(None)),
            scratch: dir.sub(&format!("scratch{node}")),
        }
    }

    fn set_newest(&self, index: u64, dir: &Path) {
        *self.newest.lock().unwrap() = Some((index, dir.to_owned()));
    }
}

impl Host for FakeHost {
    fn node(&self) -> Option<u64> {
        self.node
    }

    fn role(&self) -> Role {
        *self.role.lock().unwrap()
    }

    fn scratch(&self) -> &Path {
        &self.scratch
    }

    fn newest_index(&self) -> impl Future<Output = Result<Option<u64>, String>> + Send {
        std::future::ready(Ok(self
            .newest
            .lock()
            .unwrap()
            .as_ref()
            .map(|(index, _)| *index)))
    }

    fn newest(
        &self,
        newer_than: Option<u64>,
    ) -> impl Future<Output = Result<Option<Held>, String>> + Send {
        std::future::ready(Ok(match &*self.newest.lock().unwrap() {
            Some((index, dir)) if newer_than.is_none_or(|n| *index > n) => {
                Some(Held::new(dir.clone(), None, ()))
            }
            _ => None,
        }))
    }
}

/// A log sink a test can read.
#[derive(Clone, Default)]
struct Lines(Arc<Mutex<Vec<u8>>>);

impl Write for Lines {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Lines {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

async fn points(archive: &MemArchive) -> Vec<checkpoints::Point> {
    checkpoints::list(archive, None).await.expect("a listing")
}

async fn until(what: &str, mut ready: impl FnMut() -> bool) {
    let began = Instant::now();
    while !ready() {
        assert!(
            began.elapsed() < Duration::from_secs(90),
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn rendered(metrics: &Metrics) -> String {
    let mut out = String::new();
    metrics.checkpoint_archive.render(&mut out);
    out
}

/// The value of the sample `name` in rendered metrics: the comment lines
/// are no sample, whatever they say.
fn sample_in(text: &str, name: &str) -> u64 {
    text.lines()
        .filter(|line| !line.starts_with('#'))
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or_else(|| panic!("no sample {name} in {text}"))
}

fn sample(metrics: &Metrics, name: &str) -> u64 {
    sample_in(&rendered(metrics), name)
}

#[test]
fn who_is_due_and_when() {
    let every = Duration::from_mins(15);
    let min = Duration::from_mins;
    let secs = Duration::from_secs;
    // An archive with a checkpoint written `age` ago, and a node that has
    // had a newer checkpoint of its own for long.
    let stagger = every / 10;
    let due_at = |role, age| due(role, every, stagger, Some(age), Duration::ZERO, min(600));
    assert!(!due_at(Role::Alone, min(14)));
    assert!(due_at(Role::Alone, min(15)));
    assert!(!due_at(Role::Follower { rank: 0 }, min(14)));
    assert!(due_at(Role::Follower { rank: 0 }, min(15)));
    // A tenth of 15 minutes (90 s) later for each rank.
    assert!(!due_at(Role::Follower { rank: 1 }, min(15)));
    assert!(due_at(Role::Follower { rank: 1 }, min(15) + secs(90)));
    assert!(!due_at(Role::Follower { rank: 2 }, min(15) + secs(179)));
    assert!(due_at(Role::Follower { rank: 2 }, min(15) + secs(180)));
    // The leader after another half.
    assert!(!due_at(Role::Leader, min(22)));
    assert!(due_at(Role::Leader, min(22) + secs(30)));
    // An election, never.
    assert!(!due_at(Role::Idle, min(60 * 24)));

    // The waits count from when the node first had a newer checkpoint too:
    // an archive that has been due for hours does not send every node at
    // the moment each has something.
    let old = min(600);
    let pending = |role, waited| due(role, every, stagger, Some(old), Duration::ZERO, waited);
    assert!(pending(Role::Alone, Duration::ZERO));
    assert!(pending(Role::Follower { rank: 0 }, Duration::ZERO));
    assert!(!pending(Role::Follower { rank: 1 }, secs(89)));
    assert!(pending(Role::Follower { rank: 1 }, secs(90)));
    assert!(!pending(Role::Leader, min(7)));
    assert!(pending(Role::Leader, min(7) + secs(30)));

    // No checkpoint in the archive at all: counted from the node's start.
    let first = |role, uptime, waited| due(role, every, stagger, None, uptime, waited);
    assert!(first(Role::Alone, Duration::ZERO, Duration::ZERO));
    assert!(first(
        Role::Follower { rank: 0 },
        Duration::ZERO,
        Duration::ZERO
    ));
    assert!(!first(Role::Follower { rank: 1 }, secs(89), min(10)));
    assert!(first(Role::Follower { rank: 1 }, secs(90), secs(90)));
    assert!(!first(Role::Follower { rank: 1 }, min(10), secs(10)));
    assert!(!first(Role::Leader, min(7), min(7)));
    assert!(first(Role::Leader, min(8), min(8)));
    assert!(!first(Role::Idle, min(600), min(600)));
    // A huge rank does not overflow.
    assert!(!due(
        Role::Follower { rank: usize::MAX },
        every,
        stagger,
        Some(min(15)),
        min(15),
        min(15)
    ));
    // The stagger is its own: ranks and the leader go by it, whatever the
    // interval.
    let slow = Duration::from_secs(1);
    let by = |role, age| {
        due(
            role,
            every,
            slow,
            Some(every + age),
            Duration::ZERO,
            min(60),
        )
    };
    assert!(!by(Role::Follower { rank: 2 }, secs(1)));
    assert!(by(Role::Follower { rank: 2 }, secs(2)));
    assert!(!by(Role::Leader, secs(4)));
    assert!(by(Role::Leader, secs(5)));
}

#[tokio::test]
async fn a_node_alone_uploads_a_newer_checkpoint_once_the_interval_has_passed() {
    let dir = TempDir::new("alone");
    let archive = Flaky::new();
    let host = FakeHost::new(&dir, 0, Role::Alone);
    let first = checkpoint_at(&dir, "c10", 0..20, 10);
    host.set_newest(10, &first);
    let newest = host.newest.clone();
    let metrics = Arc::new(Metrics::default());
    let lines = Lines::default();
    let archiver = start(
        archive.clone(),
        host,
        EVERY,
        &[],
        Log::to(lines.clone()),
        metrics.clone(),
    )
    .expect("it starts");

    // The first goes at once: the archive has none.
    until("the first checkpoint", || {
        sample(&metrics, "hashtally_archive_checkpoints_total") == 1
    })
    .await;
    let written = points(&archive.inner).await[0].modified;
    // A newer one waits for the interval, counted from when the archive
    // was written (the machine's load moves what a test does in between,
    // not that).
    let second = checkpoint_at(&dir, "c20", 0..30, 20);
    *newest.lock().unwrap() = Some((20, second));
    tokio::time::sleep(EVERY / 4).await;
    let found = points(&archive.inner).await.len();
    let waited = written.elapsed().unwrap();
    if waited < EVERY {
        assert_eq!(found, 1, "{waited:?} of {EVERY:?} is not enough");
    }
    until("the second checkpoint", || {
        sample(&metrics, "hashtally_archive_checkpoints_total") == 2
    })
    .await;
    let second = points(&archive.inner).await[1].modified;
    let gap = second.duration_since(written).unwrap();
    assert!(gap >= EVERY, "the second came {gap:?} after the first");
    // With nothing newer, nothing goes however long it waits.
    tokio::time::sleep(EVERY * 2).await;
    assert_eq!(points(&archive.inner).await.len(), 2);
    let text = rendered(&metrics);
    assert_eq!(
        sample_in(&text, "hashtally_archive_checkpoint_newest_lsn"),
        20,
        "{text}"
    );
    assert_eq!(
        sample_in(&text, "hashtally_archive_checkpoint_last_lsn"),
        20,
        "{text}"
    );
    assert!(
        lines.text().contains("\"event\":\"checkpoint_archived\""),
        "{}",
        lines.text()
    );
    tokio::task::spawn_blocking(move || archiver.stop())
        .await
        .unwrap();
}

#[tokio::test]
async fn followers_take_turns_by_rank_and_a_follower_that_lags_uploads_nothing() {
    // A rank waits 600 ms: longer than an upload of a few small files and
    // than the ticks the nodes look at the archive by (300 ms). On a machine
    // so busy that an upload takes longer than that, two nodes upload at
    // once, which is harmless and which this test would call a failure.
    let every = Duration::from_millis(1500);
    let stagger = Duration::from_millis(600);
    let dir = TempDir::new("ranks");
    let archive = Flaky::new();
    let c10 = checkpoint_at(&dir, "c10", 0..10, 10);
    let c20 = checkpoint_at(&dir, "c20", 0..20, 20);
    let c30 = checkpoint_at(&dir, "c30", 0..30, 30);
    let (h0, h1) = (
        FakeHost::new(&dir, 2, Role::Follower { rank: 0 }),
        FakeHost::new(&dir, 3, Role::Follower { rank: 1 }),
    );
    h0.set_newest(20, &c20);
    h1.set_newest(10, &c10);
    let (n0, n1) = (h0.newest.clone(), h1.newest.clone());
    let (m0, m1) = (Arc::new(Metrics::default()), Arc::new(Metrics::default()));
    let a0 = start_staggered(
        archive.clone(),
        h0,
        every,
        stagger,
        &[],
        Log::off(),
        m0.clone(),
    )
    .unwrap();

    // Rank 0 uploads at once, the archive having nothing. Rank 1 starts
    // after it, with a checkpoint that is not newer than what is archived
    // (it lags): however long it waits, it uploads nothing.
    until("rank 0's checkpoint", || {
        sample(&m0, "hashtally_archive_checkpoints_total") == 1
    })
    .await;
    let a1 = start_staggered(
        archive.clone(),
        h1,
        every,
        stagger,
        &[],
        Log::off(),
        m1.clone(),
    )
    .unwrap();
    tokio::time::sleep(every + every / 2).await;
    let found = points(&archive.inner).await;
    assert_eq!(
        found.iter().map(|p| p.index).collect::<Vec<_>>(),
        [20],
        "{found:?}"
    );
    assert_eq!(sample(&m1, "hashtally_archive_checkpoints_total"), 0);
    assert_eq!(
        sample(&m1, "hashtally_archive_checkpoint_newest_lsn"),
        20,
        "rank 1 sees rank 0's checkpoint"
    );

    // Both have a newer checkpoint: still only rank 0 uploads it.
    *n0.lock().unwrap() = Some((30, c30.clone()));
    *n1.lock().unwrap() = Some((30, c30));
    until("the next checkpoint", || {
        sample(&m0, "hashtally_archive_checkpoints_total") == 2
    })
    .await;
    tokio::time::sleep(stagger / 2).await;
    assert_eq!(sample(&m1, "hashtally_archive_checkpoints_total"), 0);

    // Rank 0 goes away; rank 1 takes over when its own wait is over.
    tokio::task::spawn_blocking(move || a0.stop())
        .await
        .unwrap();
    *n1.lock().unwrap() = Some((40, checkpoint_at(&dir, "c40", 0..40, 40)));
    until("rank 1's checkpoint", || {
        sample(&m1, "hashtally_archive_checkpoints_total") == 1
    })
    .await;
    let archived = points(&archive.inner).await;
    let d = checkpoints::describe(&archive, &archived[2].key, &dir.sub("s"))
        .await
        .unwrap();
    assert_eq!((d.position.index, d.node), (40, Some(3)));
    let gap = archived[2]
        .modified
        .duration_since(archived[1].modified)
        .unwrap();
    assert!(
        gap >= every + stagger,
        "rank 1 went {gap:?} after the last, not an interval and its rank's wait"
    );
    tokio::task::spawn_blocking(move || a1.stop())
        .await
        .unwrap();
}

#[tokio::test]
async fn a_leader_uploads_when_no_follower_did_and_a_role_change_moves_the_upload() {
    let dir = TempDir::new("leader");
    let archive = Flaky::new();
    let c10 = checkpoint_at(&dir, "c10", 0..10, 10);
    let host = FakeHost::new(&dir, 1, Role::Leader);
    host.set_newest(10, &c10);
    let (role, newest) = (host.role.clone(), host.newest.clone());
    let metrics = Arc::new(Metrics::default());
    let begun = Instant::now();
    let archiver = start(
        archive.clone(),
        host,
        EVERY,
        &[],
        Log::off(),
        metrics.clone(),
    )
    .unwrap();
    // The leader waits half the interval for a follower to go first (what
    // the machine's load lets a test see: nothing is archived while the
    // time since the start is short of that).
    tokio::time::sleep(EVERY / 4).await;
    let found = points(&archive.inner).await.len();
    let waited = begun.elapsed();
    if waited < EVERY / 2 {
        assert_eq!(found, 0, "{waited:?} is not enough");
    }
    until("the leader's checkpoint", || {
        sample(&metrics, "hashtally_archive_checkpoints_total") == 1
    })
    .await;
    assert!(begun.elapsed() >= EVERY / 2, "{:?}", begun.elapsed());
    let written = points(&archive.inner).await[0].modified;

    // It becomes a follower of rank 0: from then on it goes at the
    // interval, which is less than the leader's.
    *role.lock().unwrap() = Role::Follower { rank: 0 };
    *newest.lock().unwrap() = Some((20, checkpoint_at(&dir, "c20", 0..15, 20)));
    until("the follower's checkpoint", || {
        sample(&metrics, "hashtally_archive_checkpoints_total") == 2
    })
    .await;
    let second = points(&archive.inner).await[1].modified;
    assert!(second.duration_since(written).unwrap() >= EVERY);

    // An election: it archives nothing.
    *role.lock().unwrap() = Role::Idle;
    *newest.lock().unwrap() = Some((30, checkpoint_at(&dir, "c30", 0..16, 30)));
    tokio::time::sleep(EVERY * 3).await;
    assert_eq!(points(&archive.inner).await.len(), 2);
    tokio::task::spawn_blocking(move || archiver.stop())
        .await
        .unwrap();
}

#[tokio::test]
async fn a_clock_the_archive_refuses_is_said_so_and_clears_when_it_is_set_right() {
    let dir = TempDir::new("skew");
    let archive = Flaky::new();
    archive.skew.store(true, Relaxed);
    let host = FakeHost::new(&dir, 1, Role::Alone);
    host.set_newest(10, &checkpoint_at(&dir, "c10", 0..10, 10));
    let metrics = Arc::new(Metrics::default());
    let lines = Lines::default();
    let archiver = start(
        archive.clone(),
        host,
        EVERY,
        &[],
        Log::to(lines.clone()),
        metrics.clone(),
    )
    .unwrap();
    until("the refusal is counted", || {
        sample(&metrics, "hashtally_archive_clock_skewed") == 1
    })
    .await;
    let text = rendered(&metrics);
    assert_eq!(
        sample_in(&text, "hashtally_archive_clock_skew_errors_total"),
        1,
        "{text}"
    );
    assert_eq!(
        sample_in(&text, "hashtally_archive_checkpoint_errors_total"),
        1,
        "{text}"
    );
    let log = lines.text();
    let line = log
        .lines()
        .find(|l| l.contains("checkpoint_archive_failed"))
        .expect("a line for it");
    assert!(line.contains("\"level\":\"error\""), "{line}");
    assert!(line.contains("\"cause\":\"clock_skew\""), "{line}");
    assert!(line.contains("RequestTimeTooSkewed"), "{line}");
    assert!(line.contains("time synchronization"), "{line}");
    assert_eq!(archive.puts.load(Relaxed), 0, "nothing was sent");

    // The clock is set right: the next try goes through, and the gauge clears.
    archive.skew.store(false, Relaxed);
    until("an upload", || {
        sample(&metrics, "hashtally_archive_checkpoints_total") == 1
    })
    .await;
    assert_eq!(sample(&metrics, "hashtally_archive_clock_skewed"), 0);
    tokio::task::spawn_blocking(move || archiver.stop())
        .await
        .unwrap();
}

#[tokio::test]
async fn a_failed_upload_is_counted_logged_and_tried_again() {
    let dir = TempDir::new("failures");
    let archive = Flaky::new();
    let host = FakeHost::new(&dir, 1, Role::Alone);
    // A directory that is no checkpoint: the pin is there, the upload fails.
    let bad = dir.sub("bad");
    host.set_newest(10, &bad);
    let metrics = Arc::new(Metrics::default());
    let lines = Lines::default();
    let newest = host.newest.clone();
    let archiver = start(
        archive.clone(),
        host,
        EVERY,
        &[],
        Log::to(lines.clone()),
        metrics.clone(),
    )
    .unwrap();
    until("a failure", || {
        sample(&metrics, "hashtally_archive_checkpoint_errors_total") == 1
    })
    .await;
    assert!(
        lines.text().contains("uploading the checkpoint"),
        "{}",
        lines.text()
    );
    assert_eq!(
        sample(&metrics, "hashtally_archive_clock_skewed"),
        0,
        "an ordinary failure is not the clock"
    );
    // Mended, it goes through on the next try.
    *newest.lock().unwrap() = Some((10, checkpoint_at(&dir, "good", 0..10, 10)));
    until("the retry", || {
        sample(&metrics, "hashtally_archive_checkpoints_total") == 1
    })
    .await;
    tokio::task::spawn_blocking(move || archiver.stop())
        .await
        .unwrap();
}

#[tokio::test]
async fn stopping_drops_an_upload_in_flight() {
    let dir = TempDir::new("stop");
    let archive = Flaky::new();
    archive.hang.store(true, Relaxed);
    let host = FakeHost::new(&dir, 1, Role::Alone);
    host.set_newest(10, &checkpoint_at(&dir, "c10", 0..10, 10));
    let metrics = Arc::new(Metrics::default());
    let archiver = start(
        archive.clone(),
        host,
        EVERY,
        &[],
        Log::off(),
        metrics.clone(),
    )
    .unwrap();
    until("the upload to begin", || archive.puts.load(Relaxed) > 0).await;
    assert_eq!(
        sample(&metrics, "hashtally_archive_checkpoint_uploading"),
        1
    );
    let began = Instant::now();
    tokio::task::spawn_blocking(move || archiver.stop())
        .await
        .unwrap();
    assert!(
        began.elapsed() < Duration::from_secs(30),
        "{:?}",
        began.elapsed()
    );
}

#[tokio::test]
async fn a_store_with_no_group_is_pinned_while_it_is_uploaded_and_the_pin_goes_after() {
    let dir = TempDir::new("store-host");
    let path = checkpoint_at(&dir, "store", 0..25, 40);
    let host = StoreHost::new(&path).expect("a host");
    assert_eq!(host.role(), Role::Alone);
    assert_eq!(host.node(), None);
    // Nothing newer than what the store holds.
    assert!(host.newest(Some(40)).await.unwrap().is_none());
    let held = host
        .newest(Some(39))
        .await
        .unwrap()
        .expect("a newer checkpoint");
    assert!(held.dir.starts_with(path.join(WORK)));
    assert!(held.taken.is_some());
    // The pin is a directory of its own: removing the store's files does
    // not touch it (the files are links).
    let uploader = Uploader::new(
        DirArchive::open(dir.sub("archive")).unwrap(),
        None,
        host.scratch(),
    );
    let outcome = uploader
        .archive_dir(&held.dir, held.taken)
        .await
        .expect("an upload");
    assert!(outcome.committed);
    let pin = held.dir.clone();
    assert!(pin.exists());
    drop(held);
    assert!(!pin.exists(), "the pin goes with the upload");
    // A leftover of a crash is swept when the host is made again.
    fs::create_dir_all(path.join(WORK).join("pin-99")).unwrap();
    let host = StoreHost::new(&path).unwrap();
    assert_eq!(fs::read_dir(host.scratch()).unwrap().count(), 0);
    // A store no checkpoint wrote has nothing to archive.
    let plain = dir.sub("plain");
    CatalogStore::create(&plain).unwrap().save().unwrap();
    let host = StoreHost::new(&plain).unwrap();
    assert!(host.newest(None).await.unwrap().is_none());
}

/// A node that was just made has a store with no manifest: nothing is saved
/// yet. It has nothing to archive, which is no failure, and its first
/// checkpoint is archived as any other.
#[tokio::test]
async fn a_store_with_no_checkpoint_yet_is_no_failure_and_its_first_is_archived() {
    let dir = TempDir::new("no-checkpoint-yet");
    let path = dir.sub("store");
    let archive = MemArchive::default();
    let metrics = Arc::new(Metrics::default());
    let lines = Lines::default();
    let archiver = start(
        archive.clone(),
        StoreHost::new(&path).expect("a host"),
        EVERY,
        &[],
        Log::to(lines.clone()),
        metrics.clone(),
    )
    .unwrap();
    tokio::time::sleep(EVERY).await;
    assert_eq!(
        sample(&metrics, "hashtally_archive_checkpoint_errors_total"),
        0,
        "{}",
        lines.text()
    );
    assert!(!lines.text().contains("error"), "{}", lines.text());

    checkpoint_at(&dir, "store", 0..5, 7);
    until("the first checkpoint is archived", || {
        sample(&metrics, "hashtally_archive_checkpoints_total") == 1
    })
    .await;
    assert_eq!(points(&archive).await.last().map(|p| p.index), Some(7));
    tokio::task::spawn_blocking(move || archiver.stop())
        .await
        .unwrap();
}

/// Only a manifest that is not there yet is no checkpoint: one that cannot
/// be read, and a store that is gone (a disk that was unmounted), are failures.
#[tokio::test]
async fn a_store_that_is_gone_or_damaged_is_a_failure() {
    let dir = TempDir::new("gone");
    let path = checkpoint_at(&dir, "store", 0..5, 7);
    let host = StoreHost::new(&path).expect("a host");
    assert_eq!(host.newest_index().await, Ok(Some(7)));
    fs::write(path.join(Manifest::FILE_NAME), b"not a manifest").unwrap();
    assert!(host.newest_index().await.is_err());
    fs::remove_dir_all(&path).unwrap();
    assert!(host.newest_index().await.is_err());
}
