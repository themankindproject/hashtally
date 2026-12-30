//! Archived checkpoints on a clock: which node uploads, when, and from what.
//!
//! Every node checkpoints on its own clock (see [`checkpoint`](crate::checkpoint)
//! and the group's snapshots) and keeps its newest checkpoint where it can be
//! read while the node goes on: a group's pin, a hard-linked copy that merges
//! and later checkpoints leave alone, and for a node with no group a pin made
//! when one is wanted ([`replica::link`](hashtally::replica::link) on the
//! store, which is safe beside a writer). This module decides which node
//! uploads that checkpoint to the archive, and when. The upload itself, and the
//! layout it makes, are [`archive::checkpoints`](crate::archive::checkpoints).
//!
//! # Who uploads
//!
//! No node asks another, none is elected and nothing is locked: each decides
//! alone, from what it sees of the group and of the archive. For a while after
//! a leader change or a membership change two nodes may each think they are the
//! one; that costs bytes and nothing else, because uploads are made harmless
//! to repeat and to overlap (see the layout in
//! [`archive::checkpoints`](crate::archive::checkpoints)).
//!
//! - **The clock is the archive's.** A node uploads once [`every`] (15 minutes)
//!   has passed since the newest checkpoint in the archive was written, by any
//!   node, and only a checkpoint newer than that one. So a group archives one
//!   checkpoint every 15 minutes however many nodes try, a node that lags (its
//!   newest checkpoint is not newer than the archive's) has nothing to upload,
//!   and a restarted node does not upload what is there.
//! - **A follower, by rank.** The nodes that do not lead are ranked by id.
//!   Rank 0 goes when the 15 minutes are up, rank *r* *r* staggers later (a
//!   stagger is a tenth of [`every`]: 90 seconds), which it does only if no
//!   checkpoint has been written meanwhile: the lowest id that is alive and has a newer checkpoint
//!   uploads, and the rest see its checkpoint arrive and wait again. Learners
//!   count as followers.
//! - **The leader is the last to go**, five staggers (half of [`every`]) later, because it
//!   serves the writes and a follower does not. It uploads when no follower
//!   did: when every follower is down or behind, so that a group that has lost
//!   both followers or whose followers lag does not leave the archive without
//!   a checkpoint for long.
//! - **A node with no group, or a group of one**, has no follower: it uploads
//!   its own checkpoint every 15 minutes.
//! - **An election** (a candidate, a node shutting down) uploads nothing.
//!
//! The waits for rank and leader count from the later of two moments: when the
//! archive is due another checkpoint (the 15 minutes), and when the node first
//! saw a checkpoint of its own that is newer than the archive's. A system that
//! takes few writes is idle for hours, and then every node's checkpoint
//! appears within the same minutes: counting from the archive's clock alone
//! would have every node past its wait the moment it had something to send.
//!
//! Where nothing has ever been archived the 15 minutes are counted from the
//! node's start.
//!
//! What a change of node costs: the files of the nodes differ (see the layout),
//! so the first upload of a node that takes over sends the files the archive
//! lacks from its own catalog, which for a node that never uploaded is its
//! whole catalog, less what it has in common with the others. Taking over is
//! rare (a leader change moves the rank of the nodes, and every rank is the
//! same in between), and the upload is paced.
//!
//! # What an upload costs the node
//!
//! - It runs on a thread of its own, with a runtime of its own, at the lowest
//!   priority and on the CPUs of the other background work (`--write-cpus`), so
//!   that no search thread and no request waits for it.
//! - The files are read in chunks, each when its turn at
//!   `--archive-checkpoint-rate` (64 MiB a second) comes: the node's disk and
//!   network card are not taken away from its searches. Hashing is not done
//!   (the objects are named by the files' last 32 bytes).
//! - Nothing is locked: it reads a pin.
//!
//! # Failures
//!
//! A failed upload, or a look at the archive that failed, is logged
//! (`checkpoint_archive_failed`) and counted, and tried again after a pause that
//! doubles to 5 minutes. What an upload had finished is not sent again. S3
//! refuses to be talked to by a machine whose clock is more than 15 minutes
//! from its own (`RequestTimeTooSkewed`, a 403, which is not retried within the
//! request): that is said in so many words, as `cause: clock_skew` in the log
//! line and as `hashtally_archive_clock_skewed` and
//! `hashtally_archive_clock_skew_errors_total` in the metrics, rather than left
//! as one more failed upload.

use std::any::Any;
use std::fs;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use hashtally::{Manifest, StorageError, replica};
use tokio::sync::watch;

use crate::archive::checkpoints::{self, Outcome, Uploader};
use crate::archive::{AnyArchive, Archive};
use crate::checkpoint;
use crate::config::Config;
use crate::log::{Log, chain};
use crate::metrics::Metrics;
use crate::raft::Group;

/// The directory, in the store's, where a node keeps what archiving needs: the
/// pins of a node with no group and the description it uploads.
pub(crate) const WORK: &str = "archive-work";

/// The longest pause after a failed upload or listing.
const MAX_PAUSE: Duration = Duration::from_mins(5);

/// What a node is to the group, as far as archiving is concerned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Role {
    /// No one else archives: a node with no group, or a group of one.
    Alone,
    /// The leader of a group that has other members.
    Leader,
    /// A member that does not lead; `rank` counts the other members, not the
    /// leader, with lower ids.
    Follower { rank: usize },
    /// Not a time to archive: an election, a node that is stopping.
    Idle,
}

/// How long after `every` a node of `role` waits before it uploads, or `None`
/// for a node that does not: a follower a `stagger` for each rank, the leader
/// five staggers (half of `every`, by default, which is ten).
fn extra(role: Role, stagger: Duration) -> Option<Duration> {
    match role {
        Role::Alone => Some(Duration::ZERO),
        Role::Follower { rank } => {
            Some(stagger.saturating_mul(u32::try_from(rank).unwrap_or(u32::MAX)))
        }
        Role::Leader => Some(stagger.saturating_mul(LEADER_STAGGERS)),
        Role::Idle => None,
    }
}

/// How many staggers the leader waits more than the first follower.
const LEADER_STAGGERS: u32 = 5;

/// Whether a node of `role` uploads now: the newest checkpoint in the archive
/// was written `newest_age` ago (`None` for an archive with none), the node has
/// run for `uptime`, and it has had a checkpoint newer than the archive's for
/// `pending`.
pub(crate) fn due(
    role: Role,
    every: Duration,
    stagger: Duration,
    newest_age: Option<Duration>,
    uptime: Duration,
    pending: Duration,
) -> bool {
    let Some(extra) = extra(role, stagger) else {
        return false;
    };
    let archive_wants = match newest_age {
        Some(age) => age >= every + extra,
        None => uptime >= extra,
    };
    archive_wants && pending >= extra
}

/// A checkpoint of the node, in a directory that stays as it is while this is
/// held.
pub(crate) struct Held {
    /// The directory: a catalog directory.
    pub(crate) dir: PathBuf,
    /// When the checkpoint was finished, as far as the node can tell.
    pub(crate) taken: Option<SystemTime>,
    /// What keeps the directory: a handle on a pin, or a guard that removes it.
    _keep: Box<dyn Any + Send>,
}

impl Held {
    pub(crate) fn new(dir: PathBuf, taken: Option<SystemTime>, keep: impl Any + Send) -> Self {
        Self {
            dir,
            taken,
            _keep: Box::new(keep),
        }
    }
}

/// What archiving asks of the node it runs in.
pub(crate) trait Host: Send + Sync + 'static {
    /// The node's id in its group; none for a node with no group.
    fn node(&self) -> Option<u64>;

    /// What the node is to the group right now.
    fn role(&self) -> Role;

    /// A directory that exists, for what an upload writes.
    fn scratch(&self) -> &Path;

    /// The log position of the node's newest checkpoint, without taking it:
    /// `None` when it has none. Asked every tick, so it must be cheap.
    fn newest_index(&self) -> impl Future<Output = Result<Option<u64>, String>> + Send;

    /// The node's newest checkpoint, held, if it is newer than the log
    /// position `newer_than` (any, for `None`); `None` when it has none, or
    /// that is not newer.
    fn newest(
        &self,
        newer_than: Option<u64>,
    ) -> impl Future<Output = Result<Option<Held>, String>> + Send;
}

/// Make the directory a node archives with: empty, whatever a crash left in
/// it.
pub(crate) fn work_dir(dir: &Path) -> io::Result<PathBuf> {
    let work = dir.join(WORK);
    match fs::remove_dir_all(&work) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    fs::create_dir_all(&work)?;
    Ok(work)
}

/// A node with no group: its checkpoint is the one its store's directory holds.
#[derive(Debug)]
pub(crate) struct StoreHost {
    store: PathBuf,
    work: PathBuf,
    next: AtomicU64,
}

impl StoreHost {
    /// The host of the store in `store`.
    pub(crate) fn new(store: &Path) -> io::Result<Self> {
        Ok(Self {
            store: store.to_owned(),
            work: work_dir(store)?,
            next: AtomicU64::new(0),
        })
    }
}

/// Removes a pin when the upload that held it is over.
struct Unpin(PathBuf);

impl Drop for Unpin {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

impl Host for StoreHost {
    fn node(&self) -> Option<u64> {
        None
    }

    fn role(&self) -> Role {
        Role::Alone
    }

    fn scratch(&self) -> &Path {
        &self.work
    }

    async fn newest_index(&self) -> Result<Option<u64>, String> {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || recorded_index(&store))
            .await
            .map_err(|e| e.to_string())?
    }

    async fn newest(&self, newer_than: Option<u64>) -> Result<Option<Held>, String> {
        let pin = self
            .work
            .join(format!("pin-{}", self.next.fetch_add(1, Relaxed)));
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || pin_store(&store, &pin, newer_than))
            .await
            .map_err(|e| e.to_string())?
    }
}

/// The log position the manifest of `store` records: `None` for a store no
/// checkpoint wrote (an empty one, which has no manifest, or the import's), which
/// has nothing to archive yet: the first write to it will be checkpointed. A
/// store whose directory is gone is a failure.
fn recorded_index(store: &Path) -> Result<Option<u64>, String> {
    let manifest_path = store.join(Manifest::FILE_NAME);
    let manifest = match Manifest::read(store) {
        Ok(manifest) => manifest,
        Err(StorageError::Io(e)) if e.kind() == io::ErrorKind::NotFound && store.is_dir() => {
            return Ok(None);
        }
        Err(e) => return Err(format!("{}: {e}", manifest_path.display())),
    };
    Ok(checkpoint::read(manifest.metadata())?.map(|recorded| recorded.position.index))
}

/// Pin the checkpoint the manifest of `store` names, in `pin`, if it holds one
/// newer than `newer_than`. The store goes on beside it: a link of a directory
/// that is being saved to starts over from the newer manifest when a file it
/// named is gone.
fn pin_store(store: &Path, pin: &Path, newer_than: Option<u64>) -> Result<Option<Held>, String> {
    let Some(index) = recorded_index(store)? else {
        return Ok(None);
    };
    if newer_than.is_some_and(|newer| index <= newer) {
        return Ok(None);
    }
    let taken = fs::metadata(store.join(Manifest::FILE_NAME))
        .and_then(|meta| meta.modified())
        .ok();
    let guard = Unpin(pin.to_owned());
    replica::link(store, pin).map_err(|e| format!("pinning {}: {e}", store.display()))?;
    Ok(Some(Held::new(pin.to_owned(), taken, guard)))
}

/// What the newest checkpoint in the archive is, as the node last saw it.
#[derive(Clone, Debug)]
struct Newest {
    key: String,
    index: u64,
    modified: SystemTime,
}

/// What archiving counts, for `/metrics`.
#[derive(Debug, Default)]
pub(crate) struct Stats {
    /// Whether this node archives: nothing is rendered when it does not.
    enabled: AtomicBool,
    /// Whether an upload is running.
    uploading: AtomicBool,
    /// Whether the last request to the archive was refused for the clock.
    clock_skewed: AtomicBool,
    archived: AtomicU64,
    errors: AtomicU64,
    clock_skew_errors: AtomicU64,
    uploaded_bytes: AtomicU64,
    kept_bytes: AtomicU64,
    /// Unix seconds; 0 for never.
    last_success: AtomicU64,
    last_millis: AtomicU64,
    last_lsn: AtomicU64,
    newest_time: AtomicU64,
    newest_lsn: AtomicU64,
}

impl Stats {
    fn newest(&self, newest: &Newest) {
        self.newest_time.store(
            newest
                .modified
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
            Relaxed,
        );
        self.newest_lsn.store(newest.index, Relaxed);
    }

    /// The text of the metrics, if the node archives.
    pub(crate) fn render(&self, out: &mut String) {
        use std::fmt::Write as _;
        if !self.enabled.load(Relaxed) {
            return;
        }
        for (name, kind, help, value) in [
            (
                "hashtally_archive_checkpoints_total",
                "counter",
                "Checkpoints this node archived.",
                self.archived.load(Relaxed),
            ),
            (
                "hashtally_archive_checkpoint_errors_total",
                "counter",
                "Uploads of a checkpoint, and looks at the archive, that failed.",
                self.errors.load(Relaxed),
            ),
            (
                "hashtally_archive_clock_skew_errors_total",
                "counter",
                "Requests to the archive that S3 refused because this node's clock is more than 15 minutes from its own.",
                self.clock_skew_errors.load(Relaxed),
            ),
            (
                "hashtally_archive_clock_skewed",
                "gauge",
                "1 when the last request to the archive was refused for the clock: nothing is archived until it is set right.",
                u64::from(self.clock_skewed.load(Relaxed)),
            ),
            (
                "hashtally_archive_checkpoint_uploaded_bytes_total",
                "counter",
                "Bytes of archived checkpoints this node sent: the files the archive lacked, manifests and descriptions.",
                self.uploaded_bytes.load(Relaxed),
            ),
            (
                "hashtally_archive_checkpoint_kept_bytes_total",
                "counter",
                "Bytes of the files of archived checkpoints that the archive had already.",
                self.kept_bytes.load(Relaxed),
            ),
            (
                "hashtally_archive_checkpoint_uploading",
                "gauge",
                "1 while this node uploads a checkpoint.",
                u64::from(self.uploading.load(Relaxed)),
            ),
            (
                "hashtally_archive_checkpoint_last_success_timestamp_seconds",
                "gauge",
                "When this node last archived a checkpoint; 0 for never.",
                self.last_success.load(Relaxed),
            ),
            (
                "hashtally_archive_checkpoint_last_upload_milliseconds",
                "gauge",
                "How long this node's last upload of a checkpoint took.",
                self.last_millis.load(Relaxed),
            ),
            (
                "hashtally_archive_checkpoint_last_lsn",
                "gauge",
                "The log position of the last checkpoint this node archived; 0 for none.",
                self.last_lsn.load(Relaxed),
            ),
            (
                "hashtally_archive_checkpoint_newest_timestamp_seconds",
                "gauge",
                "When the newest checkpoint in the archive was written, by any node, as this node last saw it; 0 for none.",
                self.newest_time.load(Relaxed),
            ),
            (
                "hashtally_archive_checkpoint_newest_lsn",
                "gauge",
                "The log position of the newest checkpoint in the archive, as this node last saw it; 0 for none.",
                self.newest_lsn.load(Relaxed),
            ),
        ] {
            let _ = writeln!(
                out,
                "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}"
            );
        }
    }
}

/// What the loop keeps.
struct Run<A, H> {
    uploader: Uploader<A>,
    host: H,
    every: Duration,
    /// What a rank of follower waits more than the one before (see [`extra`]).
    stagger: Duration,
    log: Log,
    metrics: Arc<Metrics>,
    newest: Option<Newest>,
    started: Instant,
    /// Since when the node has had a checkpoint newer than the archive's.
    pending: Option<Instant>,
    failures: u32,
    retry_at: Option<Instant>,
}

impl<A: Archive, H: Host> Run<A, H> {
    fn stats(&self) -> &Stats {
        &self.metrics.checkpoint_archive
    }

    /// How often to look at the archive: often enough that a checkpoint is
    /// uploaded soon after it is due, and not so often that the archive is
    /// asked for much.
    fn tick(&self) -> Duration {
        (self.stagger / 2).clamp(Duration::from_millis(10), Duration::from_secs(30))
    }

    /// One look: bring what is known of the archive up to date, and upload if
    /// it is this node's turn.
    async fn step(&mut self) {
        if self.retry_at.is_some_and(|at| Instant::now() < at) {
            return;
        }
        if let Err(e) = self.refresh().await {
            self.failed("looking at the archive", &e);
            return;
        }
        // A listing is signed as an upload is: one that was answered says the
        // clock is as S3 wants it.
        self.stats().clock_skewed.store(false, Relaxed);
        let newer_than = self.newest.as_ref().map(|n| n.index);
        match self.host.newest_index().await {
            Ok(have) if have.is_some_and(|have| newer_than.is_none_or(|n| have > n)) => {
                self.pending.get_or_insert_with(Instant::now);
            }
            Ok(_) => self.pending = None,
            Err(e) => {
                self.failed_with("looking at the checkpoint", &e, false);
                return;
            }
        }
        let Some(pending) = self.pending.map(|since| since.elapsed()) else {
            return;
        };
        let role = self.host.role();
        let age = self.newest.as_ref().map(|n| {
            SystemTime::now()
                .duration_since(n.modified)
                .unwrap_or(Duration::ZERO)
        });
        if !due(
            role,
            self.every,
            self.stagger,
            age,
            self.started.elapsed(),
            pending,
        ) {
            return;
        }
        match self.host.newest(newer_than).await {
            Ok(Some(held)) => self.upload(role, held).await,
            Ok(None) => self.pending = None,
            Err(e) => self.failed_with("pinning the checkpoint", &e, false),
        }
    }

    /// Read the descriptions that were written since the last look.
    async fn refresh(&mut self) -> Result<(), checkpoints::Error> {
        let after = self.newest.as_ref().map(|n| n.key.clone());
        let points = checkpoints::list(self.uploader.archive(), after.as_deref()).await?;
        if let Some(last) = points.last() {
            let newest = Newest {
                key: last.key.clone(),
                index: last.index,
                modified: last.modified,
            };
            self.stats().newest(&newest);
            self.newest = Some(newest);
        }
        Ok(())
    }

    async fn upload(&mut self, role: Role, held: Held) {
        let began = Instant::now();
        self.stats().uploading.store(true, Relaxed);
        let done = self.uploader.archive_dir(&held.dir, held.taken).await;
        self.stats().uploading.store(false, Relaxed);
        drop(held);
        let took = began.elapsed();
        match done {
            Ok(outcome) => self.uploaded(role, &outcome, took),
            Err(e) => self.failed("uploading the checkpoint", &e),
        }
    }

    fn uploaded(&mut self, role: Role, outcome: &Outcome, took: Duration) {
        self.failures = 0;
        self.retry_at = None;
        self.pending = None;
        let millis = u64::try_from(took.as_millis()).unwrap_or(u64::MAX);
        let stats = self.stats();
        if outcome.committed {
            stats.archived.fetch_add(1, Relaxed);
            stats.last_success.store(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |d| d.as_secs()),
                Relaxed,
            );
            stats.last_lsn.store(outcome.position.index, Relaxed);
            stats.last_millis.store(millis, Relaxed);
        }
        stats
            .uploaded_bytes
            .fetch_add(outcome.uploaded_bytes, Relaxed);
        stats.kept_bytes.fetch_add(outcome.kept_bytes, Relaxed);
        if outcome.committed {
            let newest = Newest {
                key: outcome.key.clone(),
                index: outcome.position.index,
                modified: SystemTime::now(),
            };
            self.stats().newest(&newest);
            self.newest = Some(newest);
        }
        self.log.info(
            "checkpoint_archived",
            &[
                ("lsn", outcome.position.index.into()),
                ("committed", outcome.committed.into()),
                ("role", role_name(role).into()),
                ("files", (outcome.files as u64).into()),
                ("uploaded_files", (outcome.uploaded_files as u64).into()),
                ("uploaded_bytes", outcome.uploaded_bytes.into()),
                ("kept_files", (outcome.kept_files as u64).into()),
                ("kept_bytes", outcome.kept_bytes.into()),
                ("ms", millis.into()),
            ],
        );
    }

    fn failed(&mut self, what: &str, error: &checkpoints::Error) {
        self.failed_with(what, &chain(error), error.is_clock_skew());
    }

    fn failed_with(&mut self, what: &str, error: &str, clock_skew: bool) {
        let stats = self.stats();
        stats.errors.fetch_add(1, Relaxed);
        stats.clock_skewed.store(clock_skew, Relaxed);
        if clock_skew {
            stats.clock_skew_errors.fetch_add(1, Relaxed);
        }
        self.failures = self.failures.saturating_add(1);
        let pause = (self.tick() * 2u32.saturating_pow(self.failures.min(10))).min(MAX_PAUSE);
        self.retry_at = Some(Instant::now() + pause);
        let retry_ms = u64::try_from(pause.as_millis()).unwrap_or(u64::MAX);
        if clock_skew {
            self.log.error(
                "checkpoint_archive_failed",
                &[
                    ("while", what.into()),
                    ("cause", "clock_skew".into()),
                    (
                        "hint",
                        "S3 refused the request: this node's clock is more than 15 minutes from \
                         S3's; fix the node's time synchronization, nothing is archived until then"
                            .into(),
                    ),
                    ("error", error.into()),
                    ("retry_ms", retry_ms.into()),
                ],
            );
        } else {
            self.log.error(
                "checkpoint_archive_failed",
                &[
                    ("while", what.into()),
                    ("error", error.into()),
                    ("retry_ms", retry_ms.into()),
                ],
            );
        }
    }
}

fn role_name(role: Role) -> &'static str {
    match role {
        Role::Alone => "alone",
        Role::Leader => "leader",
        Role::Follower { .. } => "follower",
        Role::Idle => "idle",
    }
}

async fn run<A: Archive, H: Host>(mut run: Run<A, H>, mut stopped: watch::Receiver<bool>) {
    let tick = run.tick();
    loop {
        tokio::select! {
            () = run.step() => {}
            _ = stopped.changed() => return,
        }
        tokio::select! {
            () = tokio::time::sleep(tick) => {}
            _ = stopped.changed() => return,
        }
    }
}

/// The thread that archives the node's checkpoints. Stop it with
/// [`Archiver::stop`].
#[derive(Debug)]
pub(crate) struct Archiver {
    stop: watch::Sender<bool>,
    thread: Option<JoinHandle<()>>,
}

impl Archiver {
    /// Signal the thread and wait for it: an upload in flight is dropped (its
    /// objects are whole or absent, and the next upload sends the rest). Blocks.
    pub(crate) fn stop(mut self) {
        let _ = self.stop.send(true);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for Archiver {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
    }
}

/// Start archiving the checkpoints of `host` into `archive`, once `every`
/// has passed since the newest in it, on a thread of its own at the
/// priority of the other background work, kept to `cpus`.
pub(crate) fn start<A: Archive + 'static, H: Host>(
    archive: A,
    host: H,
    every: Duration,
    cpus: &[usize],
    log: Log,
    metrics: Arc<Metrics>,
) -> io::Result<Archiver> {
    start_staggered(archive, host, every, every / 10, cpus, log, metrics)
}

/// [`start`], with the wait of each rank of follower given: a tenth of
/// `every` for a node that is run, any for a test, whose intervals are
/// fractions of a second and want ranks further apart than the machine's load
/// moves them.
pub(crate) fn start_staggered<A: Archive + 'static, H: Host>(
    archive: A,
    host: H,
    every: Duration,
    stagger: Duration,
    cpus: &[usize],
    log: Log,
    metrics: Arc<Metrics>,
) -> io::Result<Archiver> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let (stop, stopped) = watch::channel(false);
    metrics.checkpoint_archive.enabled.store(true, Relaxed);
    let state = Run {
        uploader: Uploader::new(archive, host.node(), host.scratch()),
        host,
        every,
        stagger,
        log,
        metrics,
        newest: None,
        started: Instant::now(),
        pending: None,
        failures: 0,
        retry_at: None,
    };
    let cpus = cpus.to_vec();
    let thread = thread::Builder::new()
        .name("checkpoint-archive".into())
        .spawn(move || {
            // Not in this crate's own tests: what they check is timing (a rank's
            // wait is a fraction of a second there), and at the lowest priority
            // it would be the load of the machine's.
            #[cfg(not(test))]
            crate::priority::enter(crate::priority::MERGE, &cpus);
            #[cfg(test)]
            drop(cpus);
            runtime.block_on(run(state, stopped));
        })?;
    Ok(Archiver {
        stop,
        thread: Some(thread),
    })
}

/// Start archiving for the node `config` describes, if it is told to: the
/// archive is opened and the thread started. `None` when the configuration
/// names no archive, or its interval is zero.
///
/// # Errors
///
/// An archive that cannot be opened, or a thread that cannot start.
pub(crate) fn start_for<H: Host>(
    config: &Config,
    host: H,
    metrics: &Arc<Metrics>,
) -> Result<Option<Archiver>, String> {
    let Some(archive) = &config.archive else {
        return Ok(None);
    };
    if archive.checkpoint_every.is_zero() {
        return Ok(None);
    }
    let opened: AnyArchive = archive.backend.open(archive.checkpoint_rate)?;
    start(
        opened,
        host,
        archive.checkpoint_every,
        &config.write_cpus,
        config.log.clone(),
        metrics.clone(),
    )
    .map(Some)
    .map_err(|e| format!("starting the thread that archives checkpoints: {e}"))
}

/// [`start_for`] a node that writes its `store` and has no group: nothing is
/// made, not even its work directory, when it has no archive.
///
/// # Errors
///
/// As [`start_for`], and a work directory that cannot be made.
pub(crate) fn start_for_store(
    config: &Config,
    store: &Path,
    metrics: &Arc<Metrics>,
) -> Result<Option<Archiver>, String> {
    if config.archive.is_none() {
        return Ok(None);
    }
    let host = StoreHost::new(store).map_err(|e| format!("the archive's work directory: {e}"))?;
    start_for(config, host, metrics)
}

/// [`start_for`] a node of a group.
///
/// # Errors
///
/// As [`start_for_store`].
pub(crate) fn start_for_group(
    config: &Config,
    group: &Group,
    metrics: &Arc<Metrics>,
) -> Result<Option<Archiver>, String> {
    if config.archive.is_none() {
        return Ok(None);
    }
    let host = group
        .archive_host()
        .map_err(|e| format!("the archive's work directory: {e}"))?;
    start_for(config, host, metrics)
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::ops::Range;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicUsize;

    use hashtally::CatalogStore;

    use super::*;
    use crate::archive::mem::MemArchive;
    use crate::archive::{DirArchive, Error as ArchiveError, ObjectInfo, Stored};
    use crate::wal::LogId;

    const EVERY: Duration = Duration::from_millis(400);

    /// A directory removed at the end of the test.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let base = std::env::var_os("HASHTALLY_TEST_DIR")
                .map_or_else(std::env::temp_dir, PathBuf::from);
            let dir = base.join(format!(
                "hashtally-archiver-{name}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Relaxed)
            ));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).expect("a directory");
            Self(dir)
        }

        fn sub(&self, name: &str) -> PathBuf {
            let path = self.0.join(name);
            fs::create_dir_all(&path).expect("a directory");
            path
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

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
}
