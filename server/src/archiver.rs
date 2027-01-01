//! The log archiver: ships the committed log to the archive, and holds the
//! log on the node until it is shipped.
//!
//! # What it does
//!
//! Every node runs one. On the **leader** (a node that leads its own log, or
//! the leader of a group) it ships the log that has been applied (so
//! committed) in **chunks**, one object each, whenever [`Settings::every`] (10 s) has
//! passed since a record that was not archived was committed, or
//! [`Settings::bytes`] (16 MiB) of them are waiting, whichever comes first. A chunk
//! goes to the archive under the key [`archive::log`] names, `log/<last>-<first>-<tail>`.
//! A node that has nothing new ships nothing, and asks the archive for nothing.
//!
//! On every **other node** it only watches: it asks the archive, every
//! [`Settings::every`], where the log ends (one listing that returns the chunks
//! after the last one it knows), so that the node knows how much of its own log
//! is safe.
//!
//! # A new leader continues where the archive ends
//!
//! The archive, not the node, says where the log was last shipped. A node that
//! becomes the leader (or starts, on a single node) lists the archive from just
//! before its own first record, takes the end of the log it finds, and ships from
//! the position after it. Two checks come first, because shipping from the wrong
//! place would make the archive wrong for good, and the archiver **blocks**
//! (reports it, ships nothing, looks again every 30 s) instead:
//!
//! - **no gap**: the node's log must reach back to the position after the
//!   archive's end. It does, as long as every node kept its log until it was
//!   archived (below); it does not for a node that was seeded from a checkpoint
//!   past the archive's end, or whose archive lost chunks;
//! - **the same history**: the node's own record at the archive's last position
//!   must be the archive's (its checksum is in the key, and covers the record's
//!   term, node, position and payload). A node whose log is that of another
//!   group (a restored one that continues the archive of the one it was restored
//!   from) differs there, and so does one whose log ends before the archive's.
//!
//! An archive that has no chunk yet is begun at the first record the node's
//! log holds.
//!
//! Chunks may overlap and are never rewritten (see [`archive::log`]): two leaders
//! that did not know of each other (a partition) may each ship the records after
//! the archive's end, and a new leader that found the end a moment before the
//! old one shipped more ships some of it again. Every record in the archive was
//! committed, so the copies agree, and the restore takes each position once. The
//! archiver never ships a record that is not applied.
//!
//! # The log waits for the archive
//!
//! A node keeps its log until it is archived, because any node may be the next
//! leader and a new leader continues from the archive's end. The archived
//! position is one more bound on what the node purges ([`Archived::purgeable`]),
//! beside the checkpoint that covers it: a single node purges up to the
//! checkpoint and the archive, whichever is lower (the archiver purges as the
//! archive advances, the checkpoint thread as a checkpoint finishes); a node of a
//! group purges, by the clock, up to the checkpoint that is an hour old and the
//! archive (see `raft::upkeep`). The last record archived is kept too, for the
//! check above. Until a node has read where the archive ends, and while the archive
//! is empty, it purges nothing. A node whose archive is unreachable keeps its log
//! for as long as that lasts: the disk alert is the limit, and the lag below says
//! why.
//!
//! # What goes wrong, and what the node does
//!
//! A failed request to the archive (after the S3 backend's own retries) is logged
//! as `archive_log_failed`, counted, and tried again after 1 s, 2 s, 4 s and so on,
//! to 30 s, beginning by looking where the archive ends (the failed chunk may
//! have been stored). A chunk is put in the archive whole or not at all, so a
//! crash at any point of an upload leaves the archive holding a chunk or none,
//! and the next start finds out which. Nothing the archiver does can stop the
//! write path: it reads the log, which a write does not wait for.
//!
//! # Metrics
//!
//! `hashtally_archive_log_lag_seconds` (README, "Log archive") is how long the
//! oldest record that is committed and not archived has been waiting, counted
//! from the first look at it, also while the archiver cannot read the archive
//! or will not continue it. See [`Archived::render`] for the rest.

use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::archive::Archive;
use crate::archive::log::{self, Chunk, StageError};
use crate::log::{Log, chain};
use crate::metrics::Histogram;
use crate::wal::{self, Wal};

/// How the archiver ships the log.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Settings {
    /// A record that was committed and is not archived waits this long, at
    /// most, before the archiver ships it.
    pub(crate) every: Duration,
    /// A chunk is shipped as soon as this many bytes of records wait, and
    /// holds at most this many (one record at least).
    pub(crate) bytes: u64,
    /// How often the archiver looks at the log.
    pub(crate) tick: Duration,
    /// The first wait after a failure; each is twice the last, to [`MAX_BACKOFF`].
    pub(crate) backoff: Duration,
    /// How long a node that is stopping may spend shipping what is left.
    pub(crate) flush: Duration,
    /// How long an archiver that cannot continue the archive waits before it
    /// looks at the archive again.
    pub(crate) retry_blocked: Duration,
}

impl Settings {
    /// The settings for shipping every `every` or `bytes` bytes.
    pub(crate) fn new(every: Duration, bytes: u64) -> Self {
        Self {
            every,
            bytes,
            tick: (every / 10).clamp(Duration::from_millis(10), Duration::from_secs(1)),
            backoff: Duration::from_secs(1),
            flush: Duration::from_secs(10),
            retry_blocked: Duration::from_secs(30),
        }
    }
}

/// The longest wait between two tries after failures.
const MAX_BACKOFF: Duration = Duration::from_secs(30);
/// How often a failure that goes on is logged again.
const REPEAT_LOG: Duration = Duration::from_mins(1);

/// Whether this node is to ship: the node that leads its own log, or the
/// leader of the group.
pub(crate) type Lead = Arc<dyn Fn() -> bool + Send + Sync>;

/// The log position the node has applied (a group's: the raft log's, which
/// passes the blank entries of an election and the membership changes the
/// catalog's does not; 0 before any).
pub(crate) type Applied = Arc<dyn Fn() -> u64 + Send + Sync>;

/// What the archiver tells the rest of the node, and what the rest tells it:
/// the position the archive has reached, which holds the log back, and the
/// counts of what the archiver did.
pub(crate) struct Archived {
    started: Instant,
    /// One past the last position the archive holds: 0 until the archive has
    /// been read and found to hold some.
    through: AtomicU64,
    /// A single node: one past the last position a checkpoint covers; 0 for
    /// none (and for a node of a group, whose clock purges the log).
    covered: AtomicU64,
    /// Whether this node ships the log now.
    active: AtomicBool,
    /// Whether the archiver cannot continue the archive (see the module).
    blocked: AtomicBool,
    /// Whether the last request to the archive was refused because this node's
    /// clock and the archive's are too far apart (S3 signs requests with the
    /// time, and refuses one more than 15 minutes off).
    skewed: AtomicBool,
    /// When the oldest position that is applied and not archived was first
    /// seen, in milliseconds after `started`, plus one; 0 when none waits.
    waiting_since: AtomicU64,
    /// The position the next chunk begins at, plus one; 0 before the archiver
    /// has looked. What is waiting is what is applied from there on, which a
    /// scrape reads against the live position: an archiver stuck in a request
    /// that does not return still reports a lag that grows.
    next: AtomicU64,
    uploads: AtomicU64,
    uploaded_bytes: AtomicU64,
    errors: AtomicU64,
    upload: Histogram,
    /// The position the node has applied, read when a scrape asks: set when the
    /// archiver starts.
    applied: OnceLock<Applied>,
}

impl std::fmt::Debug for Archived {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Archived")
            .field("last", &self.last())
            .finish_non_exhaustive()
    }
}

impl Archived {
    pub(crate) fn new() -> Self {
        Self {
            started: Instant::now(),
            through: AtomicU64::new(0),
            covered: AtomicU64::new(0),
            active: AtomicBool::new(false),
            blocked: AtomicBool::new(false),
            skewed: AtomicBool::new(false),
            waiting_since: AtomicU64::new(0),
            next: AtomicU64::new(0),
            uploads: AtomicU64::new(0),
            uploaded_bytes: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            upload: Histogram::default(),
            applied: OnceLock::new(),
        }
    }

    /// The last position the archive holds, as far as this node has seen;
    /// `None` before it has, and for an archive with no chunk.
    pub(crate) fn last(&self) -> Option<u64> {
        self.through.load(Relaxed).checked_sub(1)
    }

    pub(crate) fn set_last(&self, last: Option<u64>) {
        self.through.store(last.map_or(0, |n| n + 1), Relaxed);
    }

    /// The position up to which the log may be purged as far as the archive
    /// is concerned: the one before the last position the archive holds, so
    /// that the last one stays for the check that a new leader makes. `None`
    /// when nothing may be.
    pub(crate) fn purgeable(&self) -> Option<u64> {
        self.through.load(Relaxed).checked_sub(2)
    }

    /// A single node: a checkpoint covers the log up to `index`.
    pub(crate) fn cover(&self, index: u64) {
        self.covered.fetch_max(index + 1, Relaxed);
    }

    /// A single node: purge the log up to what a checkpoint covers and the
    /// archive holds, the lower of the two. Nothing before a checkpoint has
    /// covered a position or before the archive has been read. Called by the
    /// checkpoint thread when a checkpoint finishes and by the archiver when the
    /// archive advances: a purge to a position below the purge point does
    /// nothing, so either may call it at any time.
    ///
    /// # Errors
    ///
    /// The log's, which has stopped it.
    pub(crate) fn purge_covered(&self, wal: &Wal) -> Result<(), wal::Error> {
        let Some(covered) = self.covered.load(Relaxed).checked_sub(1) else {
            return Ok(());
        };
        let Some(archived) = self.purgeable() else {
            return Ok(());
        };
        let upto = covered.min(archived);
        if wal.purged().is_some_and(|p| p.index >= upto) {
            return Ok(());
        }
        // The purge keeps the log id of the last record it drops, which only
        // the record has.
        if let Some(entry) = wal.read(upto..upto + 1, usize::MAX)?.first() {
            wal.purge(entry.id)?;
        }
        Ok(())
    }

    /// Note where the next chunk begins, and since when positions have been
    /// waiting, if any are.
    fn wait(&self, next: u64, since: Option<Instant>) {
        self.next.store(next + 1, Relaxed);
        let at = since.map_or(0, |s| {
            u64::try_from(s.saturating_duration_since(self.started).as_millis()).unwrap_or(0) + 1
        });
        self.waiting_since.store(at, Relaxed);
    }

    /// The archiver's lines of `/metrics`.
    pub(crate) fn render(&self, out: &mut String) {
        let applied = self.applied.get().map_or(0, |applied| applied());
        let waiting = self
            .next
            .load(Relaxed)
            .checked_sub(1)
            .filter(|&next| applied >= next && applied > 0)
            .map_or(0, |next| applied - next + 1);
        let since = self.waiting_since.load(Relaxed);
        let lag = if since == 0 || waiting == 0 {
            0.0
        } else {
            let now = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
            now.saturating_sub(since - 1) as f64 / 1000.0
        };
        for (name, help, kind, value) in [
            (
                "hashtally_archive_log_lag_seconds",
                "How long the oldest position that is committed and not archived has waited; 0 when none does.",
                "gauge",
                lag,
            ),
            (
                "hashtally_archive_log_lag_entries",
                "Positions that are applied and not archived.",
                "gauge",
                waiting as f64,
            ),
            (
                "hashtally_archive_log_lsn",
                "The last log position the archive holds, as this node has seen; 0 for none.",
                "gauge",
                self.last().unwrap_or(0) as f64,
            ),
            (
                "hashtally_archive_log_active",
                "1 while this node ships the log: it leads.",
                "gauge",
                f64::from(u8::from(self.active.load(Relaxed))),
            ),
            (
                "hashtally_archive_log_blocked",
                "1 while the archiver cannot continue the archive: this node's log does not reach back to its end, or is another's.",
                "gauge",
                f64::from(u8::from(self.blocked.load(Relaxed))),
            ),
            (
                "hashtally_archive_log_clock_skewed",
                "1 while the archive refuses this node's requests because its clock is too far from the archive's (S3: more than 15 minutes).",
                "gauge",
                f64::from(u8::from(self.skewed.load(Relaxed))),
            ),
            (
                "hashtally_archive_log_uploads_total",
                "Chunks of the log put in the archive.",
                "counter",
                self.uploads.load(Relaxed) as f64,
            ),
            (
                "hashtally_archive_log_uploaded_bytes_total",
                "Bytes of chunks put in the archive.",
                "counter",
                self.uploaded_bytes.load(Relaxed) as f64,
            ),
            (
                "hashtally_archive_log_errors_total",
                "Requests to the archive, and chunks staged, that failed.",
                "counter",
                self.errors.load(Relaxed) as f64,
            ),
        ] {
            let _ = writeln!(
                out,
                "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}"
            );
        }
        self.upload.render(
            out,
            "hashtally_archive_log_upload_seconds",
            "Staging a chunk and putting it in the archive.",
        );
    }
}

/// Why the archiver cannot continue the archive.
#[derive(Debug, PartialEq, Eq)]
enum Block {
    /// The log does not reach back to the position after the archive's end.
    Gap { archive: u64, log_from: u64 },
    /// The log ends before the archive does.
    Ahead { archive: u64, log_last: u64 },
    /// The log's record at the archive's last position is not the archive's.
    Diverged { at: u64 },
}

impl std::fmt::Display for Block {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Gap { archive, log_from } => write!(
                f,
                "the archive ends at {archive} and this node's log begins at {log_from}: shipping would leave a gap"
            ),
            Self::Ahead { archive, log_last } => write!(
                f,
                "the archive ends at {archive}, past the end of this node's log, {log_last}: it holds another history"
            ),
            Self::Diverged { at } => write!(
                f,
                "this node's record at position {at} is not the archive's: it holds another history"
            ),
        }
    }
}

/// What can fail in a round, for the log line and the counter.
#[derive(Debug)]
enum Failure {
    Archive(log::Error),
    Stage(StageError),
    Task(String),
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Archive(e) => write!(f, "{}", chain(e)),
            Self::Stage(e) => write!(f, "staging a chunk: {e}"),
            Self::Task(e) => write!(f, "{e}"),
        }
    }
}

impl Failure {
    /// A word for what went wrong, for the log line and an alert: the clock
    /// (S3 answers a request signed more than 15 minutes from its own time with
    /// `RequestTimeTooSkewed`), the credentials, the node's own log, or the
    /// archive.
    fn cause(&self) -> &'static str {
        use crate::archive::Error as E;
        match self {
            Self::Archive(log::Error::Archive(E::Remote { code, .. }))
                if code == "RequestTimeTooSkewed" =>
            {
                "clock_skew"
            }
            Self::Archive(log::Error::Archive(E::Credentials(_))) => "credentials",
            Self::Stage(_) => "log",
            _ => "archive",
        }
    }
}

impl From<log::Error> for Failure {
    fn from(e: log::Error) -> Self {
        Self::Archive(e)
    }
}

impl From<crate::archive::Error> for Failure {
    fn from(e: crate::archive::Error) -> Self {
        Self::Archive(e.into())
    }
}

/// Where a round ended.
enum Round {
    /// Nothing more to ship for now.
    Idle,
    /// The archive could not be continued: look again later.
    Blocked,
    /// A request failed: try again after a pause.
    Failed,
}

/// The archiver of one node: see the [module](self).
struct Task<A> {
    archive: A,
    wal: Wal,
    applied: Applied,
    lead: Lead,
    state: Arc<Archived>,
    settings: Settings,
    stage: PathBuf,
    log: Log,
    /// The end of the archive as last read (and extended by what this node shipped).
    end: Option<Chunk>,
    /// Whether `end` is known: read since this node last began to ship or failed.
    read: bool,
    was_leading: bool,
    /// When the oldest position waiting was first seen.
    since: Option<Instant>,
    /// When the archive was last read by a node that watches.
    watched: Option<Instant>,
    /// Consecutive failures, and when the next try may be.
    failures: u32,
    retry_at: Option<Instant>,
    /// When a failure that goes on was last logged.
    logged: Option<Instant>,
    blocked: Option<Instant>,
    /// Called after the archive advanced, off the runtime (a single node
    /// purges its log there).
    advanced: Option<Arc<dyn Fn() + Send + Sync>>,
}

/// A running archiver.
#[derive(Debug)]
pub(crate) struct Handle {
    stop: watch::Sender<bool>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl Handle {
    /// Tests: stop the task where it is, as a crash would: nothing is shipped.
    #[cfg(test)]
    pub(crate) fn crash(&self) {
        if let Some(task) = self
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            task.abort();
        }
    }

    /// Ship what is left, if this node leads, within the flush time, and stop.
    pub(crate) async fn stop(&self) {
        let _ = self.stop.send(true);
        let task = self
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(task) = task {
            let _ = task.await;
        }
    }
}

/// Everything the archiver needs from the node.
pub(crate) struct Parts<A> {
    /// The archive.
    pub(crate) archive: A,
    /// The log to ship.
    pub(crate) wal: Wal,
    /// The position the node has applied.
    pub(crate) applied: Applied,
    /// Whether this node ships.
    pub(crate) lead: Lead,
    /// What the rest of the node shares with it.
    pub(crate) state: Arc<Archived>,
    pub(crate) settings: Settings,
    /// A directory of the archiver's own, for the chunk being put.
    pub(crate) stage: PathBuf,
    pub(crate) log: Log,
    /// Called when the archive has advanced, on a thread that may block.
    pub(crate) advanced: Option<Arc<dyn Fn() + Send + Sync>>,
}

/// Start the archiver. Sweeps what a crash left in its staging directory.
///
/// # Errors
///
/// The staging directory cannot be made.
pub(crate) fn start<A: Archive + 'static>(parts: Parts<A>) -> std::io::Result<Handle> {
    let Parts {
        archive,
        wal,
        applied,
        lead,
        state,
        settings,
        stage,
        log,
        advanced,
    } = parts;
    std::fs::create_dir_all(&stage)?;
    for entry in std::fs::read_dir(&stage)? {
        let _ = std::fs::remove_file(entry?.path());
    }
    let _ = state.applied.set(applied.clone());
    let task = Task {
        archive,
        wal,
        applied,
        lead,
        state,
        settings,
        stage,
        log,
        end: None,
        read: false,
        was_leading: false,
        since: None,
        watched: None,
        failures: 0,
        retry_at: None,
        logged: None,
        blocked: None,
        advanced,
    };
    let (stop, stopped) = watch::channel(false);
    let task = tokio::spawn(task.run(stopped));
    Ok(Handle {
        stop,
        task: Mutex::new(Some(task)),
    })
}

impl<A: Archive + 'static> Task<A> {
    async fn run(mut self, mut stopped: watch::Receiver<bool>) {
        let mut ticker = tokio::time::interval(self.settings.tick);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = ticker.tick() => {}
                _ = stopped.changed() => break,
            }
            self.step().await;
        }
        self.state.active.store(false, Relaxed);
        if (self.lead)() {
            let flush = self.settings.flush;
            let _ = tokio::time::timeout(flush, self.flush()).await;
        }
    }

    /// One look at the log and the archive.
    async fn step(&mut self) {
        let leading = (self.lead)();
        self.state.active.store(leading, Relaxed);
        if leading != self.was_leading {
            self.was_leading = leading;
            // Whatever was known of the archive was known by a node that did
            // not ship, or that shipped under another leadership: read it
            // again.
            self.read = false;
            self.retry_at = None;
            self.blocked = None;
            self.state.blocked.store(false, Relaxed);
        }
        // What waits is counted from the first look at it, whatever the round
        // below comes to: a node that cannot read the archive, or will not
        // continue it, is not 0 s behind, and a retry that is not yet due is no
        // reason to stop counting.
        self.note_waiting();
        let now = Instant::now();
        if self.retry_at.is_some_and(|at| now < at) {
            return;
        }
        self.retry_at = None;
        if !leading {
            self.watch(now).await;
            return;
        }
        match self.round(false).await {
            Round::Idle => {}
            Round::Blocked => {
                self.retry_at = Some(Instant::now() + self.settings.retry_blocked);
            }
            Round::Failed => {
                let wait = self
                    .settings
                    .backoff
                    .saturating_mul(1 << self.failures.saturating_sub(1).min(10))
                    .min(MAX_BACKOFF);
                self.retry_at = Some(Instant::now() + wait);
            }
        }
    }

    /// At a stop: ship everything applied, in as many chunks as it takes.
    async fn flush(&mut self) {
        // A failure is not retried: the next leader ships it.
        let _ = self.round(true).await;
    }

    /// A node that does not ship: read where the archive ends now and then.
    async fn watch(&mut self, now: Instant) {
        if self
            .watched
            .is_none_or(|at| now.duration_since(at) >= self.settings.every)
        {
            self.watched = Some(now);
            match self.read_end().await {
                Ok(()) => self.succeeded(),
                Err(e) => self.failed("watch", &e),
            }
        }
        self.note_waiting();
    }

    /// Ship what is due, chunk after chunk while a full chunk waits. With
    /// `all`, everything applied, due or not.
    async fn round(&mut self, all: bool) -> Round {
        if !self.read {
            match self.read_end().await {
                Ok(()) => {}
                Err(e) => {
                    self.failed("read", &e);
                    return Round::Failed;
                }
            }
            if let Err(why) = self.check() {
                self.block(&why);
                return Round::Blocked;
            }
            self.unblock();
            self.read = true;
        }
        loop {
            let Some(span) = self.next_span() else {
                self.note_waiting();
                self.succeeded();
                return Round::Idle;
            };
            self.note_waiting();
            // A chunk's worth waits when the next record does not fit in the
            // span: the bytes waiting pass the cap.
            let full = span.bytes >= self.settings.bytes || span.end <= (self.applied)();
            let due = all
                || full
                || self
                    .since
                    .is_some_and(|s| s.elapsed() >= self.settings.every);
            if !due {
                self.succeeded();
                return Round::Idle;
            }
            let began = Instant::now();
            match self.ship(span).await {
                Ok(chunk) => {
                    self.succeeded();
                    self.log.info(
                        "archive_log_shipped",
                        &[
                            ("first", chunk.first.into()),
                            ("last", chunk.last.into()),
                            (
                                "took_ms",
                                u64::try_from(began.elapsed().as_millis())
                                    .unwrap_or(u64::MAX)
                                    .into(),
                            ),
                        ],
                    );
                    // What was applied after the chunk was cut has waited since
                    // before it was read.
                    self.since = Some(began);
                }
                Err(e) => {
                    self.failed("ship", &e);
                    // The chunk may have been stored whatever the answer was.
                    self.read = false;
                    return Round::Failed;
                }
            }
        }
    }

    /// The next run to ship: from the position after the archive's end to what
    /// is applied, at most a chunk. `None` when nothing is waiting.
    fn next_span(&self) -> Option<wal::Span> {
        let applied = (self.applied)();
        let from = self
            .end
            .map_or_else(|| self.wal.first_index().unwrap_or(0), |e| e.last + 1);
        if applied < from || applied == 0 {
            return None;
        }
        self.wal.span(from..applied + 1, self.settings.bytes)
    }

    /// Update what is waiting and since when, for the lag.
    fn note_waiting(&mut self) {
        let applied = (self.applied)();
        let from = self.end.map_or_else(
            || self.wal.first_index().unwrap_or(applied + 1),
            |e| e.last + 1,
        );
        let waiting = applied >= from && applied > 0;
        if !waiting {
            self.since = None;
        } else if self.since.is_none() {
            self.since = Some(Instant::now());
        }
        self.state.wait(from, self.since);
    }

    /// Read where the archive ends: the chunks from just before this node's
    /// log. An archive with none there is listed whole, to tell an empty one
    /// from one that ends before the log begins.
    async fn read_end(&mut self) -> Result<(), Failure> {
        let after = if let Some(end) = self.end {
            Some(end.last)
        } else {
            // The chunks that could be continued from: those that reach
            // the position before the log's first.
            let from = self
                .wal
                .first_index()
                .or_else(|| self.wal.purged().map(|p| p.index + 1));
            from.and_then(|f| f.checked_sub(2))
        };
        let mut found = log::list(&self.archive, after).await?;
        if found.is_empty() && self.end.is_none() && after.is_some() {
            found = log::list(&self.archive, None).await?;
        }
        if let Some(end) = log::end(&found).filter(|e| self.end.is_none_or(|old| e.last > old.last))
        {
            self.end = Some(end);
        }
        self.state.set_last(self.end.map(|e| e.last));
        Ok(())
    }

    fn check(&self) -> Result<(), Block> {
        let Some(end) = self.end else {
            return Ok(());
        };
        let first = self.wal.first_index();
        let purged = self.wal.purged().map(|p| p.index);
        let log_from = first.or_else(|| purged.map(|p| p + 1));
        let log_last = self.wal.last_index().or(purged);
        if let Some(log_from) = log_from
            && end.last + 1 < log_from
        {
            return Err(Block::Gap {
                archive: end.last,
                log_from,
            });
        }
        let Some(log_last) = log_last else {
            return Err(Block::Ahead {
                archive: end.last,
                log_last: 0,
            });
        };
        if end.last > log_last {
            return Err(Block::Ahead {
                archive: end.last,
                log_last,
            });
        }
        // Where the log still has the record, it must be the archive's.
        // A record that cannot be read is no proof of another history: the
        // shipping of what follows fails the same way.
        if first.is_some_and(|f| end.last >= f)
            && let Ok(entries) = self.wal.read(end.last..end.last + 1, usize::MAX)
            && let Some(entry) = entries.first()
        {
            let head = wal::encode_head(
                entry.id.index,
                &wal::Record {
                    term: entry.id.term,
                    node: entry.id.node,
                    kind: entry.kind,
                    payload: &entry.payload,
                },
            );
            let tail = u32::from_le_bytes([head[0], head[1], head[2], head[3]]);
            if tail != end.tail {
                return Err(Block::Diverged { at: end.last });
            }
        }
        Ok(())
    }

    /// Stage the records of `span` as a chunk, put it in the archive and take
    /// it as the archive's end.
    async fn ship(&mut self, span: wal::Span) -> Result<Chunk, Failure> {
        let began = Instant::now();
        let path = self.stage.join("chunk");
        let wal = self.wal.clone();
        let staged = {
            let path = path.clone();
            tokio::task::spawn_blocking(move || log::stage(&wal, span, &path))
                .await
                .map_err(|e| Failure::Task(e.to_string()))?
        };
        let staged = match staged {
            Ok(staged) => staged,
            Err(e) => {
                let _ = std::fs::remove_file(&path);
                return Err(Failure::Stage(e));
            }
        };
        let put = self.archive.put_if_absent(&staged.chunk.key(), &path).await;
        let _ = std::fs::remove_file(&path);
        // Stored::Existing is the same chunk, from a node that shipped the
        // same records: as good as one this node put.
        put?;
        self.state.upload.observe(began.elapsed());
        self.state.uploads.fetch_add(1, Relaxed);
        self.state.uploaded_bytes.fetch_add(staged.bytes, Relaxed);
        self.end = Some(staged.chunk);
        self.state.set_last(Some(staged.chunk.last));
        self.advance().await;
        Ok(staged.chunk)
    }

    /// The archive moved: let the node purge what it holds back.
    async fn advance(&self) {
        if let Some(advanced) = self.advanced.clone() {
            let _ = tokio::task::spawn_blocking(move || advanced()).await;
        }
    }

    fn succeeded(&mut self) {
        self.state.skewed.store(false, Relaxed);
        if self.failures > 0 {
            self.log.info(
                "archive_log_recovered",
                &[("failures", u64::from(self.failures).into())],
            );
            self.failures = 0;
            self.logged = None;
        }
    }

    fn failed(&mut self, op: &'static str, error: &Failure) {
        self.state.errors.fetch_add(1, Relaxed);
        self.failures = self.failures.saturating_add(1);
        let cause = error.cause();
        self.state.skewed.store(cause == "clock_skew", Relaxed);
        if self.logged.is_none_or(|at| at.elapsed() >= REPEAT_LOG) {
            self.logged = Some(Instant::now());
            // A clock too far from the archive's is retried for ever and mended
            // by no retry: the line says so.
            let hint = if cause == "clock_skew" {
                "this node's clock is more than 15 minutes from the archive's: check its time synchronization"
            } else {
                ""
            };
            self.log.error(
                "archive_log_failed",
                &[
                    ("op", op.into()),
                    ("cause", cause.into()),
                    ("error", error.to_string().as_str().into()),
                    ("hint", hint.into()),
                    ("failures", u64::from(self.failures).into()),
                ],
            );
        }
    }

    fn block(&mut self, why: &Block) {
        self.state.blocked.store(true, Relaxed);
        if self.blocked.is_none_or(|at| at.elapsed() >= REPEAT_LOG) {
            self.blocked = Some(Instant::now());
            self.log.error(
                "archive_log_blocked",
                &[("reason", why.to_string().as_str().into())],
            );
        }
    }

    fn unblock(&mut self) {
        if self.blocked.take().is_some() {
            self.log.info("archive_log_unblocked", &[]);
        }
        self.state.blocked.store(false, Relaxed);
    }
}

#[cfg(test)]
#[allow(clippy::float_cmp, reason = "gauges that hold whole numbers")]
pub(crate) mod tests;
