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
//! committed, so the copies agree, and the restore takes each position once. What
//! the archiver never does is ship a record that is not applied, which is not
//! committed unless it is applied.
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
//! `hashtally_archive_log_lag_seconds` is how long the oldest record that is
//! committed and not archived has been waiting (0 when there is none), counted
//! from the first look at it, also while the archiver cannot read the archive
//! or will not continue it; it is the age of what a loss of the node's disk would
//! lose; the spec's alert is on
//! more than 60 s, on the node that has `hashtally_archive_log_active`. See
//! [`Archived::render`] for the rest.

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

    /// Whether this node may continue the archive from its end.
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
pub(crate) mod tests {
    use std::path::Path;
    use std::sync::atomic::AtomicUsize;

    use super::*;
    use crate::archive::{DirArchive, Error as ArchiveError, ObjectInfo, Stored};
    use crate::wal::{LogId, Options, Record};

    /// A directory removed at the end of the test.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let dir = std::env::temp_dir().join(format!(
                "hashtally-server-archiver-{name}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Relaxed)
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).expect("a directory");
            Self(dir)
        }

        fn path(&self, name: &str) -> PathBuf {
            self.0.join(name)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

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
            let wal = Wal::open(dir.path("wal"), options).expect("a log");
            let archive = Flaky {
                inner: DirArchive::open(dir.path("archive")).expect("an archive"),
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

        fn start_with(
            &mut self,
            settings: Settings,
            advanced: Option<Arc<dyn Fn() + Send + Sync>>,
        ) {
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
                    stage: self.dir.path("stage"),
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
            let file = self.dir.path("by-hand");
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
            files_in(&rig.dir.path("stage")) == 0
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
            let file = rig.dir.path("missing");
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
    async fn a_crash_in_the_middle_of_an_upload_leaves_the_archive_whole_and_the_next_start_goes_on()
     {
        let mut rig = Rig::new("crash");
        rig.archive.script().hold_puts = true;
        rig.start(settings(Duration::from_millis(50), 1 << 20));
        rig.append(5).await;
        // The chunk is staged and the put is under way.
        until!("the chunk is staged", files_in(&rig.dir.path("stage")) == 1);
        rig.handle.as_ref().unwrap().crash();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            rig.chunks().await.is_empty(),
            "no half a chunk is in the archive"
        );
        // What the directory backend leaves of a put that was cut off.
        std::fs::write(rig.dir.path("archive/.tmp/cut-off"), b"half a chunk").unwrap();
        assert_eq!(rig.chunks().await, []);

        // The node starts again, over the same archive and staging directory.
        rig.archive.script().hold_puts = false;
        rig.archive = Flaky {
            inner: DirArchive::open(rig.dir.path("archive")).unwrap(),
            script: Arc::default(),
        };
        rig.state = Arc::new(Archived::new());
        rig.start(settings(Duration::from_millis(50), 1 << 20));
        until!("the chunk", !rig.chunks().await.is_empty());
        assert_exactly(&rig.chunks().await, 1, 5);
        until!(
            "the staged chunk of the crash is gone",
            files_in(&rig.dir.path("stage")) == 0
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

    /// A node whose archiver cannot go on has records that wait, and says how
    /// long: not 0 for as long as it cannot go on.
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

    /// A node that was watching and is elected goes on counting from when it
    /// first saw what waits.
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
}
