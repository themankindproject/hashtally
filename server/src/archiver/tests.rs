use std::path::Path;

use super::*;
use crate::archive::{DirArchive, Error as ArchiveError, ObjectInfo, Stored};
use crate::test_dir::TempDir;
use crate::wal::{LogId, Options, Record};

/// What a backend that misbehaves is told to do.
#[derive(Debug, Default)]
pub(crate) struct Script {
    /// Puts that fail before they store anything.
    pub(crate) fail_puts: u32,
    /// Puts that store the chunk and then fail, as a connection that drops
    /// after S3 has the object does.
    pub(crate) fail_after: u32,
    /// Listings that fail.
    pub(crate) fail_lists: u32,
    /// Puts wait, as against a backend that has stopped answering.
    pub(crate) hold_puts: bool,
    /// The error a failure is.
    pub(crate) skew: bool,
    /// The chunks stored, in order.
    pub(crate) stored: Vec<String>,
}

/// A directory archive that fails as the script says.
#[derive(Clone, Debug)]
pub(crate) struct Flaky {
    pub(crate) inner: DirArchive,
    pub(crate) script: Arc<Mutex<Script>>,
}

impl Flaky {
    pub(crate) fn script(&self) -> std::sync::MutexGuard<'_, Script> {
        self.script.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn error(&self, op: &'static str) -> ArchiveError {
        if self.script().skew {
            ArchiveError::remote(
                op,
                Some(403),
                "RequestTimeTooSkewed",
                "The difference between the request time and the current time is too large.",
            )
        } else {
            ArchiveError::remote(
                op,
                Some(503),
                "SlowDown",
                "Please reduce your request rate.",
            )
        }
    }
}

impl Archive for Flaky {
    async fn put(&self, key: &str, path: &Path) -> Result<(), ArchiveError> {
        self.inner.put(key, path).await
    }

    async fn put_if_absent(&self, key: &str, path: &Path) -> Result<Stored, ArchiveError> {
        while self.script().hold_puts {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let (before, after) = {
            let mut script = self.script();
            let before = script.fail_puts > 0;
            script.fail_puts = script.fail_puts.saturating_sub(1);
            let after = !before && script.fail_after > 0;
            script.fail_after = script.fail_after.saturating_sub(u32::from(after));
            (before, after)
        };
        if before {
            return Err(self.error("put"));
        }
        let stored = self.inner.put_if_absent(key, path).await?;
        self.script().stored.push(key.to_owned());
        if after {
            return Err(self.error("put"));
        }
        Ok(stored)
    }

    async fn get(&self, key: &str, path: &Path) -> Result<u64, ArchiveError> {
        self.inner.get(key, path).await
    }

    async fn head(&self, key: &str) -> Result<Option<ObjectInfo>, ArchiveError> {
        self.inner.head(key).await
    }

    async fn list(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ObjectInfo>, ArchiveError> {
        let fail = {
            let mut script = self.script();
            let fail = script.fail_lists > 0;
            script.fail_lists = script.fail_lists.saturating_sub(1);
            fail
        };
        if fail {
            return Err(self.error("list"));
        }
        self.inner.list(prefix, start_after).await
    }

    async fn delete(&self, key: &str) -> Result<(), ArchiveError> {
        self.inner.delete(key).await
    }
}

/// A log sink the test can read.
#[derive(Clone, Default)]
pub(crate) struct Lines(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Lines {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Lines {
    pub(crate) fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

macro_rules! until {
    ($what:expr, $cond:expr) => {{
        let started = Instant::now();
        loop {
            if $cond {
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(20),
                "timed out waiting for {}",
                $what
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }};
}

/// The payload of the record at position `i`.
fn payload(i: u64) -> Vec<u8> {
    vec![(i % 251) as u8 | 1; 20 + (i % 5) as usize * 10]
}

pub(crate) fn settings(every: Duration, bytes: u64) -> Settings {
    Settings {
        every,
        bytes,
        tick: Duration::from_millis(10),
        backoff: Duration::from_millis(10),
        flush: Duration::from_secs(5),
        retry_blocked: Duration::from_millis(100),
    }
}

/// A node's log and archive, and an archiver to start over them.
struct Rig {
    dir: TempDir,
    wal: Wal,
    applied: watch::Sender<u64>,
    lead: Arc<std::sync::atomic::AtomicBool>,
    archive: Flaky,
    state: Arc<Archived>,
    lines: Lines,
    handle: Option<Handle>,
}

impl Rig {
    fn new(name: &str) -> Self {
        Self::with_options(name, Options::default())
    }

    fn with_options(name: &str, options: Options) -> Self {
        let dir = TempDir::new(name);
        let wal = Wal::open(dir.join("wal"), options).expect("a log");
        let archive = Flaky {
            inner: DirArchive::open(dir.join("archive")).expect("an archive"),
            script: Arc::default(),
        };
        Self {
            dir,
            wal,
            applied: watch::channel(0).0,
            lead: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            archive,
            state: Arc::new(Archived::new()),
            lines: Lines::default(),
            handle: None,
        }
    }

    /// Start an archiver (another one, after a stop or a crash, when one ran).
    fn start(&mut self, settings: Settings) {
        self.start_with(settings, None);
    }

    fn start_with(&mut self, settings: Settings, advanced: Option<Arc<dyn Fn() + Send + Sync>>) {
        let lead = self.lead.clone();
        self.handle = Some(
            start(Parts {
                archive: self.archive.clone(),
                wal: self.wal.clone(),
                applied: {
                    let applied = self.applied.subscribe();
                    Arc::new(move || *applied.borrow())
                },
                lead: Arc::new(move || lead.load(Relaxed)),
                state: self.state.clone(),
                settings,
                stage: self.dir.join("stage"),
                log: Log::to(self.lines.clone()),
                advanced,
            })
            .expect("the archiver starts"),
        );
    }

    /// Append `n` records and apply them: the last position.
    async fn append(&self, n: u64) -> u64 {
        let last = self.append_unapplied(n).await;
        self.applied.send_replace(last);
        last
    }

    async fn append_unapplied(&self, n: u64) -> u64 {
        let first = self.wal.next_index();
        let payloads: Vec<Vec<u8>> = (first..first + n).map(payload).collect();
        let records: Vec<Record<'_>> = payloads
            .iter()
            .map(|p| Record {
                term: 1,
                node: 1,
                kind: 1,
                payload: p,
            })
            .collect();
        self.wal
            .append(&records)
            .expect("an append")
            .await
            .expect("durable")
            .end
            - 1
    }

    async fn chunks(&self) -> Vec<Chunk> {
        log::list(&self.archive.inner, None)
            .await
            .expect("a listing")
    }

    /// Put the records `from..to` of the log in the archive, as a node that
    /// shipped them would have.
    async fn ship_by_hand(&self, from: u64, to: u64) -> Chunk {
        let span = self.wal.span(from..to, u64::MAX).expect("a span");
        let file = self.dir.join("by-hand");
        let staged = log::stage(&self.wal, span, &file).expect("a chunk");
        self.archive
            .inner
            .put_if_absent(&staged.chunk.key(), &file)
            .await
            .expect("a put");
        staged.chunk
    }

    fn metric(&self, name: &str) -> f64 {
        let mut text = String::new();
        self.state.render(&mut text);
        text.lines()
            .find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
            .unwrap_or_else(|| panic!("no metric {name} in {text}"))
    }

    async fn stop(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.stop().await;
        }
    }
}

/// The chunks cover `first..=last` once each, in order.
#[track_caller]
fn assert_exactly(chunks: &[Chunk], first: u64, last: u64) {
    let mut sorted = chunks.to_vec();
    sorted.sort_by_key(|c| (c.last, c.first));
    let mut next = first;
    for c in &sorted {
        assert_eq!(c.first, next, "a gap or an overlap in {sorted:?}");
        next = c.last + 1;
    }
    assert_eq!(next, last + 1, "the archive ends early: {sorted:?}");
}

fn files_in(dir: &Path) -> usize {
    std::fs::read_dir(dir).map_or(0, Iterator::count)
}

#[tokio::test]
async fn it_ships_what_is_applied_on_the_clock_and_nothing_while_nothing_is_new() {
    let mut rig = Rig::new("clock");
    rig.start(settings(Duration::from_millis(400), 1 << 20));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(rig.chunks().await.is_empty(), "nothing to ship");
    assert_eq!(rig.metric("hashtally_archive_log_uploads_total"), 0.0);
    assert_eq!(rig.metric("hashtally_archive_log_active"), 1.0);

    rig.append(5).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(rig.chunks().await.is_empty(), "not before the clock says");
    assert_eq!(rig.metric("hashtally_archive_log_lag_entries"), 5.0);
    until!("the first chunk", rig.chunks().await.len() == 1);
    assert_exactly(&rig.chunks().await, 1, 5);
    until!("the metric", rig.metric("hashtally_archive_log_lsn") == 5.0);
    assert_eq!(rig.metric("hashtally_archive_log_lag_entries"), 0.0);
    until!(
        "nothing waits",
        rig.metric("hashtally_archive_log_lag_seconds") == 0.0
    );

    rig.append(3).await;
    until!("the second chunk", rig.chunks().await.len() == 2);
    assert_exactly(&rig.chunks().await, 1, 8);
    until!(
        "it is counted",
        rig.metric("hashtally_archive_log_uploads_total") == 2.0
    );
    assert!(rig.metric("hashtally_archive_log_uploaded_bytes_total") > 0.0);
    until!(
        "the staged chunk is removed",
        files_in(&rig.dir.join("stage")) == 0
    );
    // A record that is appended and not applied is not committed, and not shipped.
    rig.append_unapplied(4).await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_exactly(&rig.chunks().await, 1, 8);
    rig.stop().await;
    assert_eq!(rig.metric("hashtally_archive_log_active"), 0.0);
}

#[tokio::test]
async fn it_ships_at_once_when_enough_bytes_wait_in_chunks_of_that_size() {
    let mut rig = Rig::new("bytes");
    // Records are 53 to 93 bytes with their heads.
    rig.start(settings(Duration::from_hours(1), 1000));
    rig.append(3).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        rig.chunks().await.is_empty(),
        "a few bytes wait for the clock"
    );
    rig.append(40).await;
    // The backlog is shipped as fast as the archive takes it, in chunks of at most the cap.
    until!("the backlog", {
        let end = rig.chunks().await.last().map_or(0, |c| c.last);
        end >= 30 && rig.metric("hashtally_archive_log_lag_entries") == (43 - end) as f64
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let chunks = rig.chunks().await;
    for c in &chunks {
        let span = rig.wal.span(c.first..c.last + 1, u64::MAX).unwrap();
        assert!(span.bytes <= 1000, "{c:?} holds {} bytes", span.bytes);
    }
    let end = chunks.last().unwrap().last;
    assert_exactly(&chunks, 1, end);
    // What is left is under the cap, and waits.
    let waiting = 43 - end;
    assert!(waiting > 0, "{end}");
    assert_eq!(
        rig.metric("hashtally_archive_log_lag_entries"),
        waiting as f64
    );
    // A stop ships it.
    rig.stop().await;
    assert_exactly(&rig.chunks().await, 1, 43);
}

#[tokio::test]
async fn a_node_that_starts_again_continues_from_the_archives_end() {
    let mut rig = Rig::new("restart");
    rig.start(settings(Duration::from_millis(100), 1 << 20));
    rig.append(10).await;
    until!(
        "the first chunks",
        rig.chunks().await.last().is_some_and(|c| c.last == 10)
    );
    // The stop ships what is applied and was not due.
    rig.append(2).await;
    rig.stop().await;
    assert_exactly(&rig.chunks().await, 1, 12);

    // Another archiver, as after a restart: nothing is known but the archive's.
    rig.state = Arc::new(Archived::new());
    rig.start(settings(Duration::from_millis(100), 1 << 20));
    until!("the end is read", rig.state.last() == Some(12));
    assert_eq!(rig.chunks().await.len(), 2, "nothing is shipped again");
    rig.append(7).await;
    until!(
        "the chunk after it",
        rig.chunks().await.last().is_some_and(|c| c.last == 19)
    );
    assert_exactly(&rig.chunks().await, 1, 19);
    rig.stop().await;
}

#[tokio::test]
async fn a_node_that_does_not_lead_watches_the_archive_and_ships_from_its_end_when_it_does() {
    let mut rig = Rig::new("follow");
    rig.lead.store(false, Relaxed);
    rig.append(8).await;
    // What the leader shipped: a chunk of the log, as another node's.
    let chunk = rig.ship_by_hand(1, 6).await;
    rig.start(settings(Duration::from_millis(100), 1 << 20));
    until!("the end is seen", rig.state.last() == Some(5));
    assert_eq!(rig.metric("hashtally_archive_log_active"), 0.0);
    until!(
        "three wait",
        rig.metric("hashtally_archive_log_lag_entries") == 3.0
    );
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(rig.chunks().await, [chunk], "a follower ships nothing");
    // The leader ships more, and the follower sees it.
    rig.ship_by_hand(6, 7).await;
    until!("the new end is seen", rig.state.last() == Some(6));
    // It becomes the leader.
    rig.lead.store(true, Relaxed);
    until!(
        "it ships",
        rig.chunks().await.last().is_some_and(|c| c.last == 8)
    );
    assert_exactly(&rig.chunks().await, 1, 8);
    assert_eq!(rig.metric("hashtally_archive_log_active"), 1.0);
    rig.stop().await;
}

#[tokio::test]
async fn an_empty_archive_begins_at_the_first_record_the_log_holds() {
    let mut rig = Rig::new("empty");
    rig.append(20).await;
    let cut = rig.wal.read(10..11, usize::MAX).unwrap()[0].id;
    rig.wal.purge(cut).unwrap();
    rig.start(settings(Duration::from_millis(100), 1 << 20));
    until!("the chunk", !rig.chunks().await.is_empty());
    assert_exactly(&rig.chunks().await, 11, 20);
    rig.stop().await;
}

#[tokio::test]
async fn it_will_not_leave_a_gap_and_goes_on_when_the_archive_catches_up() {
    let mut rig = Rig::new("gap");
    rig.append(20).await;
    // The archive holds 1..=3; the node's log was purged to 10 (a node
    // seeded from a checkpoint past the archive's end, say).
    rig.ship_by_hand(1, 4).await;
    let missing = {
        let span = rig.wal.span(4..11, u64::MAX).unwrap();
        let file = rig.dir.join("missing");
        let staged = log::stage(&rig.wal, span, &file).unwrap();
        (staged.chunk, file)
    };
    let cut = rig.wal.read(10..11, usize::MAX).unwrap()[0].id;
    rig.wal.purge(cut).unwrap();
    rig.start(settings(Duration::from_millis(100), 1 << 20));
    until!(
        "it is blocked",
        rig.metric("hashtally_archive_log_blocked") == 1.0
    );
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_exactly(&rig.chunks().await, 1, 3);
    assert!(
        rig.lines.text().contains("archive_log_blocked"),
        "{}",
        rig.lines.text()
    );
    assert!(rig.lines.text().contains("leave a gap"));
    // Another node ships what lies between: the archive reaches the log.
    rig.archive
        .inner
        .put_if_absent(&missing.0.key(), &missing.1)
        .await
        .unwrap();
    until!(
        "it goes on",
        rig.chunks().await.last().is_some_and(|c| c.last == 20)
    );
    assert_exactly(&rig.chunks().await, 1, 20);
    assert_eq!(rig.metric("hashtally_archive_log_blocked"), 0.0);
    assert!(rig.lines.text().contains("archive_log_unblocked"));
    rig.stop().await;
}

#[tokio::test]
async fn it_will_not_continue_an_archive_of_another_history_or_one_ahead_of_its_log() {
    // The archive of a log whose records are the same positions with other bytes.
    let theirs = Rig::new("history-theirs");
    let payloads: Vec<Vec<u8>> = (1..=10u64).map(|i| payload(i + 1000)).collect();
    let records: Vec<Record<'_>> = payloads
        .iter()
        .map(|p| Record {
            term: 1,
            node: 1,
            kind: 1,
            payload: p,
        })
        .collect();
    theirs.wal.append(&records).unwrap().await.unwrap();
    let archived = theirs.ship_by_hand(1, 11).await;

    let mut ours = Rig::new("history-ours");
    ours.archive = Flaky {
        inner: theirs.archive.inner.clone(),
        script: Arc::default(),
    };
    ours.append(10).await;
    ours.start(settings(Duration::from_millis(100), 1 << 20));
    until!(
        "it is blocked",
        ours.metric("hashtally_archive_log_blocked") == 1.0
    );
    ours.append(5).await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        ours.chunks().await,
        [archived],
        "nothing is shipped over it"
    );
    assert!(
        ours.lines.text().contains("another history"),
        "{}",
        ours.lines.text()
    );
    ours.stop().await;

    // An archive that ends past the log's end.
    let mut short = Rig::new("history-short");
    short.archive = Flaky {
        inner: theirs.archive.inner.clone(),
        script: Arc::default(),
    };
    short.append(6).await;
    short.start(settings(Duration::from_millis(100), 1 << 20));
    until!(
        "it is blocked",
        short.metric("hashtally_archive_log_blocked") == 1.0
    );
    assert!(
        short.lines.text().contains("past the end"),
        "{}",
        short.lines.text()
    );
    short.stop().await;
}

#[tokio::test]
async fn a_backend_that_fails_is_tried_again_and_the_archive_ends_whole() {
    let mut rig = Rig::new("retry");
    rig.archive.script().fail_puts = 3;
    rig.start(settings(Duration::from_millis(50), 1 << 20));
    rig.append(5).await;
    until!("the chunk", !rig.chunks().await.is_empty());
    assert_exactly(&rig.chunks().await, 1, 5);
    until!(
        "it is counted",
        rig.metric("hashtally_archive_log_uploads_total") == 1.0
    );
    assert_eq!(rig.metric("hashtally_archive_log_errors_total"), 3.0);
    until!(
        "it recovers",
        rig.lines.text().contains("archive_log_recovered")
    );
    let text = rig.lines.text();
    assert!(
        text.contains("archive_log_failed") && text.contains("SlowDown"),
        "{text}"
    );
    assert!(text.contains("archive_log_recovered"), "{text}");
    assert!(text.contains(r#""cause":"archive""#), "{text}");

    // A listing that fails, then the archive answers: nothing is lost.
    rig.archive.script().fail_lists = 2;
    rig.append(4).await;
    until!(
        "the chunk",
        rig.chunks().await.last().is_some_and(|c| c.last == 9)
    );
    assert_exactly(&rig.chunks().await, 1, 9);
    rig.stop().await;
}

#[tokio::test]
async fn a_put_that_landed_and_was_answered_with_an_error_is_not_shipped_twice() {
    let mut rig = Rig::new("landed");
    rig.archive.script().fail_after = 1;
    rig.start(settings(Duration::from_millis(50), 1 << 20));
    rig.append(5).await;
    until!(
        "the error",
        rig.metric("hashtally_archive_log_errors_total") == 1.0
    );
    rig.append(5).await;
    until!(
        "the end",
        rig.chunks().await.last().is_some_and(|c| c.last == 10)
    );
    // The chunk that landed is the archive's: the next goes after it.
    assert_exactly(&rig.chunks().await, 1, 10);
    until!("both are stored", rig.archive.script().stored.len() == 2);
    rig.stop().await;
}

#[tokio::test]
async fn a_crash_in_the_middle_of_an_upload_leaves_the_archive_whole_and_the_next_start_goes_on() {
    let mut rig = Rig::new("crash");
    rig.archive.script().hold_puts = true;
    rig.start(settings(Duration::from_millis(50), 1 << 20));
    rig.append(5).await;
    // The chunk is staged and the put is under way.
    until!("the chunk is staged", files_in(&rig.dir.join("stage")) == 1);
    rig.handle.as_ref().unwrap().crash();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        rig.chunks().await.is_empty(),
        "no half a chunk is in the archive"
    );
    // What the directory backend leaves of a put that was cut off.
    std::fs::write(rig.dir.join("archive/.tmp/cut-off"), b"half a chunk").unwrap();
    assert_eq!(rig.chunks().await, []);

    // The node starts again, over the same archive and staging directory.
    rig.archive.script().hold_puts = false;
    rig.archive = Flaky {
        inner: DirArchive::open(rig.dir.join("archive")).unwrap(),
        script: Arc::default(),
    };
    rig.state = Arc::new(Archived::new());
    rig.start(settings(Duration::from_millis(50), 1 << 20));
    until!("the chunk", !rig.chunks().await.is_empty());
    assert_exactly(&rig.chunks().await, 1, 5);
    until!(
        "the staged chunk of the crash is gone",
        files_in(&rig.dir.join("stage")) == 0
    );
    rig.stop().await;
}

#[tokio::test]
async fn the_lag_is_how_long_the_oldest_unarchived_position_has_waited() {
    let mut rig = Rig::new("lag");
    rig.archive.script().hold_puts = true;
    rig.start(settings(Duration::from_millis(50), 1 << 20));
    assert_eq!(rig.metric("hashtally_archive_log_lag_seconds"), 0.0);
    rig.append(5).await;
    until!(
        "the lag grows",
        rig.metric("hashtally_archive_log_lag_seconds") >= 0.3
    );
    assert_eq!(rig.metric("hashtally_archive_log_lag_entries"), 5.0);
    // More is applied: the oldest still waits, the count grows.
    let before = rig.metric("hashtally_archive_log_lag_seconds");
    rig.append(2).await;
    until!(
        "seven wait",
        rig.metric("hashtally_archive_log_lag_entries") == 7.0
    );
    assert!(rig.metric("hashtally_archive_log_lag_seconds") >= before);
    // The archive answers.
    rig.archive.script().hold_puts = false;
    until!(
        "it is shipped",
        rig.chunks().await.last().is_some_and(|c| c.last == 7)
    );
    until!(
        "no lag",
        rig.metric("hashtally_archive_log_lag_seconds") == 0.0
    );
    assert_eq!(rig.metric("hashtally_archive_log_lag_entries"), 0.0);
    assert_eq!(rig.metric("hashtally_archive_log_lsn"), 7.0);
    rig.stop().await;
}

#[tokio::test]
async fn the_lag_counts_while_the_archiver_is_blocked() {
    // The archive of another history: the archiver will not continue it.
    let theirs = Rig::new("lag-blocked-theirs");
    let payloads: Vec<Vec<u8>> = (1..=10u64).map(|i| payload(i + 1000)).collect();
    let records: Vec<Record<'_>> = payloads
        .iter()
        .map(|p| Record {
            term: 1,
            node: 1,
            kind: 1,
            payload: p,
        })
        .collect();
    theirs.wal.append(&records).unwrap().await.unwrap();
    theirs.ship_by_hand(1, 11).await;

    let mut ours = Rig::new("lag-blocked-ours");
    ours.archive = Flaky {
        inner: theirs.archive.inner.clone(),
        script: Arc::default(),
    };
    ours.append(10).await;
    ours.start(settings(Duration::from_millis(100), 1 << 20));
    until!(
        "it is blocked",
        ours.metric("hashtally_archive_log_blocked") == 1.0
    );
    // Nothing waits: the log ends where the archive does. (What was
    // counted while the archive had not yet been read is over.)
    until!(
        "no lag",
        ours.metric("hashtally_archive_log_lag_seconds") == 0.0
    );
    ours.append(5).await;
    until!(
        "the lag grows",
        ours.metric("hashtally_archive_log_lag_seconds") >= 0.3
    );
    assert_eq!(ours.metric("hashtally_archive_log_lag_entries"), 5.0);
    assert_eq!(ours.metric("hashtally_archive_log_blocked"), 1.0);
    ours.stop().await;
}

/// The same where the first look at the archive fails: it is not known
/// that anything is there, and what the log holds waits.
#[tokio::test]
async fn the_lag_counts_while_the_first_read_of_the_archive_fails() {
    let mut rig = Rig::new("lag-first-read");
    rig.archive.script().fail_lists = u32::MAX;
    rig.append(3).await;
    rig.start(settings(Duration::from_millis(50), 1 << 20));
    until!(
        "the lag grows",
        rig.metric("hashtally_archive_log_lag_seconds") >= 0.3
    );
    assert_eq!(rig.metric("hashtally_archive_log_lag_entries"), 3.0);
    assert_eq!(rig.chunks().await, []);
    // The archive answers: what waits is shipped and the lag is over.
    rig.archive.script().fail_lists = 0;
    until!(
        "it is shipped",
        rig.chunks().await.last().is_some_and(|c| c.last == 3)
    );
    until!(
        "no lag",
        rig.metric("hashtally_archive_log_lag_seconds") == 0.0
    );
    assert_eq!(rig.metric("hashtally_archive_log_lag_entries"), 0.0);
    rig.stop().await;
}

#[tokio::test]
async fn a_node_that_leads_after_watching_keeps_the_time_it_had_waited() {
    let mut rig = Rig::new("lag-elected");
    rig.lead.store(false, Relaxed);
    rig.archive.script().hold_puts = true;
    rig.append(4).await;
    rig.start(settings(Duration::from_millis(50), 1 << 20));
    until!(
        "it counts as a follower",
        rig.metric("hashtally_archive_log_lag_seconds") >= 0.3
    );
    let before = rig.metric("hashtally_archive_log_lag_seconds");
    rig.lead.store(true, Relaxed);
    until!(
        "it leads",
        rig.metric("hashtally_archive_log_active") == 1.0
    );
    assert!(
        rig.metric("hashtally_archive_log_lag_seconds") >= before,
        "the time already waited is not lost on being elected"
    );
    rig.archive.script().hold_puts = false;
    until!(
        "it is shipped",
        rig.chunks().await.last().is_some_and(|c| c.last == 4)
    );
    until!(
        "no lag",
        rig.metric("hashtally_archive_log_lag_seconds") == 0.0
    );
    rig.stop().await;
}

#[tokio::test]
async fn a_clock_that_is_too_far_from_the_archives_is_named_in_the_log_and_a_gauge() {
    let mut rig = Rig::new("skew");
    {
        let mut script = rig.archive.script();
        script.fail_puts = u32::MAX;
        script.skew = true;
    }
    rig.start(settings(Duration::from_millis(50), 1 << 20));
    rig.append(3).await;
    until!(
        "the gauge",
        rig.metric("hashtally_archive_log_clock_skewed") == 1.0
    );
    let text = rig.lines.text();
    assert!(text.contains(r#""cause":"clock_skew""#), "{text}");
    assert!(text.contains("RequestTimeTooSkewed"), "{text}");
    assert!(text.contains("time synchronization"), "{text}");
    // It is not a silent loop: the archive is not reached, and the lag says so.
    assert_eq!(rig.chunks().await, []);
    until!(
        "the lag",
        rig.metric("hashtally_archive_log_lag_seconds") > 0.1
    );
    // The clock is set right.
    {
        let mut script = rig.archive.script();
        script.fail_puts = 0;
        script.skew = false;
    }
    until!("it ships", !rig.chunks().await.is_empty());
    until!(
        "the gauge clears",
        rig.metric("hashtally_archive_log_clock_skewed") == 0.0
    );
    rig.stop().await;
}

fn id_at(wal: &Wal, index: u64) -> LogId {
    wal.read(index..index + 1, usize::MAX).unwrap()[0].id
}

#[tokio::test]
async fn the_log_is_purged_up_to_the_checkpoint_and_the_archive_whichever_is_lower() {
    let rig = Rig::with_options(
        "purge",
        Options {
            segment_bytes: 400,
            ..Options::default()
        },
    );
    rig.append(60).await;
    let archived = Archived::new();
    // A checkpoint covers 30, and the archive has not been read: nothing goes.
    archived.cover(30);
    archived.purge_covered(&rig.wal).unwrap();
    assert_eq!(rig.wal.purged(), None);
    // The archive holds up to 20: the purge goes to 19, one short of it.
    archived.set_last(Some(20));
    archived.purge_covered(&rig.wal).unwrap();
    assert_eq!(rig.wal.purged().map(|p| p.index), Some(19));
    // An older checkpoint does not move what is covered back.
    archived.cover(10);
    archived.set_last(Some(50));
    archived.purge_covered(&rig.wal).unwrap();
    assert_eq!(rig.wal.purged().map(|p| p.index), Some(30));
    assert_eq!(rig.wal.purged(), Some(id_at(&rig.wal, 31).into_purged(30)));
    // No checkpoint, no purge: whatever the archive holds.
    let uncovered = Archived::new();
    uncovered.set_last(Some(55));
    uncovered.purge_covered(&rig.wal).unwrap();
    assert_eq!(rig.wal.purged().map(|p| p.index), Some(30));
    // The archive ahead of a later checkpoint: the checkpoint decides.
    archived.cover(45);
    archived.purge_covered(&rig.wal).unwrap();
    assert_eq!(rig.wal.purged().map(|p| p.index), Some(45));
}

trait IntoPurged {
    fn into_purged(self, index: u64) -> LogId;
}

impl IntoPurged for LogId {
    fn into_purged(self, index: u64) -> LogId {
        LogId { index, ..self }
    }
}

#[tokio::test]
async fn a_node_that_leads_its_own_log_purges_as_the_archive_advances() {
    let mut rig = Rig::with_options(
        "purge-follows",
        Options {
            segment_bytes: 400,
            ..Options::default()
        },
    );
    rig.state.cover(15);
    let (state, wal) = (rig.state.clone(), rig.wal.clone());
    let purge: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        state.purge_covered(&wal).unwrap();
    });
    // The archive is out of reach: the checkpoint's log is kept.
    rig.archive.script().fail_puts = u32::MAX;
    rig.start_with(settings(Duration::from_millis(50), 1 << 20), Some(purge));
    rig.append(30).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(rig.wal.purged(), None, "the log waits for the archive");
    assert!(rig.metric("hashtally_archive_log_lag_seconds") > 0.2);
    // It answers: the archive reaches 30, the checkpoint covers 15.
    rig.archive.script().fail_puts = 0;
    until!("the log is purged", rig.wal.purged().is_some());
    assert_eq!(rig.wal.purged().map(|p| p.index), Some(15));
    rig.stop().await;
}
