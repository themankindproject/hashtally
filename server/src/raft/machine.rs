//! The state machine of a group: committed entries applied to the catalog,
//! and the checkpoints that are its snapshots.
//!
//! [`StateMachine`] implements openraft's `RaftStateMachine` over the same
//! apply path a node that leads its own log runs ([`Applier`]): the entries
//! openraft commits are applied in log order to a
//! [`CatalogStore`](hashtally::CatalogStore), the catalog is published to
//! searches, and the request that wrote an entry is answered from the apply.
//! Nothing of the single-node write path changes: this is the other mode.
//!
//! # Applying
//!
//! openraft hands `apply` the entries of one or more commits, already read from
//! the log. They go over a channel to the **apply thread**, which owns the
//! [`Applier`] as the single-node apply thread does, and `apply` returns when
//! every one has been applied. The thread applies them in groups of at most 64:
//!
//! 1. each entry is applied. An operation ([`Operation`](super::Operation)) is
//!    decoded by [`ops::Operation::decode`](crate::ops::Operation::decode) and
//!    applied by the [`Applier`] (an upsert or a removal, decided by version,
//!    exactly as on a node that leads its own log); a blank entry and a
//!    membership change change nothing in the catalog and only move the
//!    position on, and a membership change is remembered as the membership
//!    the group has as of that position;
//! 2. the catalog is published, once for the group;
//! 3. then each entry's responder is sent its [`Applied`]: what the operation
//!    did. The request that wrote the entry (openraft's `client_write`)
//!    receives it with the entry's log id, so it knows `{status, lsn}`; a
//!    search that starts after it sees the write. An entry no request waits
//!    for (every entry on a follower) has no responder, and costs nothing.
//!
//! A merge too large to run inline runs on the **merge thread**, as it does on
//! a single node, and the apply thread holds the entries back, as it does
//! there, when the catalog has too many segments and a merge that will join
//! some is under way. An entry that cannot be applied (a record that is not an
//! operation, a store error) stops the state machine for good: `apply` and
//! everything after it return the error, which stops openraft, and the node
//! reports itself not ready. A node that skipped an entry would differ from the
//! others.
//!
//! The state machine is **transient**, in openraft's terms: what has been
//! applied since the last checkpoint is in memory, and the log, which holds
//! it, is replayed after a restart. [`applied_state`] reports the position of
//! the store's last checkpoint, and openraft applies the log from there as the
//! group tells the node what is committed (the committed position is not kept
//! on disk: see [`LogStore`](super::LogStore)).
//!
//! [`applied_state`]: RaftStateMachine::applied_state
//!
//! # Checkpoints are snapshots
//!
//! openraft builds a snapshot when its policy says (`SnapshotPolicy`: so many
//! entries since the last), when the node asks (`Raft::trigger().snapshot()`,
//! for the time trigger), and when a peer needs one. [`SnapshotBuilder`] makes
//! the snapshot a checkpoint of the store, in the three steps of the library:
//!
//! 1. **Freeze**, on the apply thread, between two entries: the catalog and the
//!    keys as of the last entry applied, with that log id and the group's
//!    membership as of it in the manifest's metadata (see
//!    [`checkpoint`](crate::checkpoint)). It begins as a checkpoint of a single
//!    node does, where the flush of the write buffer holds up no write: the
//!    buffer is small, or no write has come for a second, or a peer is waiting
//!    for the snapshot.
//! 2. **Write**, on the **checkpoint thread**, while entries go on being
//!    applied: every segment and key file, and the manifest.
//! 3. **Finish**, on the apply thread: the manifest is renamed into place.
//!
//! Then the checkpoint thread **pins** it: it hard-links the store's files into
//! a directory of their own ([`Pins`](super::pins)), the manifest last, and
//! removes the files the new checkpoint made unneeded from the store's
//! directory. The pin is the snapshot's data (`Arc<Pinned>`): a handle on a
//! directory that stays as it is whatever the store merges and saves next, for
//! as long as a handle does. The newest pin is what `get_current_snapshot`
//! returns; an older one goes when its last handle does. One checkpoint is in
//! flight at a time: a request that comes while one is joins it and gets its
//! pin. The write path never waits for more than the freeze and the finish.
//!
//! The log up to a snapshot can then go: openraft purges it after the snapshot
//! is built (`max_in_snapshot_log_to_keep`, `purge_batch_size`). When the node,
//! not openraft, decides how long the log is kept (the archive, the hour the
//! specification keeps it past a checkpoint), the node sets the policy so that
//! openraft purges nothing and purges itself.
//!
//! ## Out of band, and a small install
//!
//! The pin is what a peer that needs the checkpoint copies, file by file and
//! verified ([`replica::sync`](hashtally::replica::sync) from the pin's
//! directory into `receive_dir` does it, and is resumable: what it finished
//! stays), while the sender goes on writing. openraft is then given the copy
//! ([`Pinned::received`](super::Pinned::received)) to install, which is small:
//!
//! 1. the manifest says what openraft says (the log id and the membership), and
//!    [`verify::dir`](hashtally::verify::dir) finds the directory clean;
//! 2. its files are hard-linked into a new generation of the store directory
//!    (`live-<n>`), which is opened and its rows counted;
//! 3. the node's `LIVE` file is replaced to name it (a crash before leaves the
//!    old store, a crash after the new one), and the apply thread swaps it in,
//!    publishes it and removes the old directory.
//!
//! Searches go on on the old catalog until the swap and finish on it after.
//! The install waits for a checkpoint in flight to finish first.
//!
//! A node can also start from a checkpoint without any of it:
//! [`StateMachine::seed`] makes the directory of a node from a copied
//! checkpoint, and [`LogStore::seed`](super::LogStore::seed) the log that goes
//! with it.
//!
//! # Where things are
//!
//! ```text
//! <dir>/LIVE             the number n of the store directory in use: replaced atomically
//! <dir>/live-<n>/        the store: a catalog directory, the one the apply thread writes
//! <dir>/pins/<i>-<m>/    pinned checkpoints, copies received before they are installed
//! ```
//!
//! `pins` must be on the file system of the store, for hard links: a link the
//! file system refuses is an error, and nothing is copied instead. At a start the
//! newest whole pin is kept and the others go, with any other `live-*` directory.
//!
//! Unix only, like the log.

use std::fmt;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{
    AtomicBool, AtomicU64, Ordering::Acquire, Ordering::Relaxed, Ordering::Release,
};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, TryRecvError};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use futures_core::Stream;
use hashtally::{
    CatalogStore, Checkpoint, Leftovers, StorageError, StoreMerge, StoreMerged, Written, replica,
    verify,
};
use openraft::OptionalSend;
use openraft::impls::EntryPayload;
use openraft::storage::{ApplyResponder, EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use openraft::type_config::alias::SnapshotOf;
use tokio::sync::{oneshot, watch};

use super::log::{from_wal, to_wal};
use super::pins::{self, Pins, SnapshotMeta, StoredMembership, storage_error};
use super::types::{Applied, Entry, FINALIZE, LogId, TypeConfig, finalize_level};
use crate::abort;
use crate::apply::{Applier, ApplyError, Status};
use crate::checkpoint::{self, Lull, Queue};
use crate::config::Config;
use crate::metrics::Metrics;
use crate::priority;
use crate::recover;
use crate::release::{self, Level};
use crate::source::Loaded;
use crate::wal;

pub use super::pins::Pinned;

/// A snapshot: the log id and membership it is as of, and the pin that holds
/// its files.
pub type Snapshot = SnapshotOf<TypeConfig, Arc<Pinned>>;

/// The most entries applied before the catalog is published and their
/// responders answered: a request waits for at most this many of the entries
/// of a backlog, and a backlog costs one publish in 64 entries (a publish is
/// microseconds, an upsert 1 ms).
const CHUNK: usize = 64;

/// The file that names the store directory in use.
const LIVE: &str = "LIVE";

/// The log id and membership of the last entry applied, as openraft asks for
/// them.
#[derive(Debug)]
struct AppliedState {
    position: Option<wal::LogId>,
    membership: StoredMembership,
}

/// What the threads and the handles share.
#[derive(Debug)]
struct Inner {
    config: Config,
    dir: PathBuf,
    pins: Pins,
    applied: Mutex<AppliedState>,
    /// The number of the store directory in use.
    generation: AtomicU64,
    metrics: Arc<Metrics>,
    /// The node's, which a failure clears.
    ready: Arc<AtomicBool>,
}

/// What a handle on the state machine shares with its clones and with
/// openraft's builder.
struct Shared {
    inner: Arc<Inner>,
    /// The catalog searches read, which the apply thread replaces.
    current: Arc<ArcSwap<Loaded>>,
    /// The position of that catalog, for searches that wait for one.
    progress: watch::Receiver<u64>,
    /// The apply thread's queue; `None` once it was told to stop.
    steps: Mutex<Option<Sender<Step>>>,
    threads: Mutex<Vec<JoinHandle<()>>>,
}

impl fmt::Debug for Shared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shared")
            .field("dir", &self.inner.dir)
            .finish_non_exhaustive()
    }
}

impl Shared {
    fn send(&self, step: Step) -> io::Result<()> {
        self.steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .ok_or_else(stopped)?
            .send(step)
            .map_err(|_| stopped())
    }

    /// Make a checkpoint, or take the one in flight or the one of the last
    /// entry applied, and pin it.
    async fn checkpoint(&self, force: bool) -> io::Result<Snapshot> {
        let (reply, answer) = oneshot::channel();
        self.send(Step::Checkpoint(Request {
            force,
            since: Instant::now(),
            reply,
        }))?;
        answer.await.map_err(|_| stopped())?
    }
}

impl Drop for Shared {
    fn drop(&mut self) {
        // The merge and checkpoint threads hold senders of the steps too:
        // the apply thread is told, not left to see the channel close.
        if let Some(steps) = self
            .steps
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            let _ = steps.send(Step::Close { checkpoint: false });
        }
    }
}

fn stopped() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "the state machine has stopped")
}

/// The state machine of a group over a catalog store: see the module
/// documentation of `raft`. Cheap to clone: clones are handles on one store, so a node
/// can give openraft one and keep one to read the catalog and to stop it.
#[derive(Clone, Debug)]
pub struct StateMachine {
    shared: Arc<Shared>,
}

/// What a node that starts from a checkpoint (see [`StateMachine::seed`])
/// needs to make its log: the log id the checkpoint is as of is the log's
/// purged one, and the membership is what the group had.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Seeded {
    /// The log id of the last entry the checkpoint covers; `None` for a
    /// checkpoint of an empty catalog.
    pub position: Option<LogId>,
    /// The membership as of it.
    pub membership: StoredMembership,
}

impl StateMachine {
    /// Open the state machine in `dir`, making it with an empty store if it
    /// holds none, and start its threads: the apply thread, which owns the
    /// store, a merge thread and a checkpoint thread.
    ///
    /// Reads and checks the store, and counts the rows of its references once
    /// (about 5 ns a posting): minutes for a store of the design size.
    ///
    /// # Errors
    ///
    /// A directory or a store that cannot be read, a `LIVE` file that names a
    /// store that is not there, a store whose checkpoint was not written by a
    /// node of a group, or one that another process holds.
    pub fn open(config: &Config, dir: impl Into<PathBuf>) -> Result<Self, String> {
        Self::open_with(
            config,
            dir,
            Arc::new(AtomicBool::new(true)),
            Arc::new(Metrics::default()),
        )
    }

    /// [`StateMachine::open`] for a node that has the flag and the metrics
    /// the state machine reports to: the apply path counts what it does in
    /// `metrics`, and a failure clears `ready`.
    pub(crate) fn open_with(
        config: &Config,
        dir: impl Into<PathBuf>,
        ready: Arc<AtomicBool>,
        metrics: Arc<Metrics>,
    ) -> Result<Self, String> {
        let dir = dir.into();
        let fail = |what: &str, e: &dyn fmt::Display| format!("{}: {what}: {e}", dir.display());
        fs::create_dir_all(&dir).map_err(|e| fail("making the directory", &e))?;
        let (store, generation) = open_live(config, &dir)?;
        let store = recover::prepare(config, store)?;
        let meta = pins::meta_of(store.metadata()).map_err(|e| fail("the checkpoint", &e))?;
        // The level the group had written at when the checkpoint was made: a node
        // whose store was finalized at a release this build does not read does not
        // start, and one that reads it writes at that level from the first entry.
        if let Some(stored) =
            pins::level_of(store.metadata()).map_err(|e| fail("the checkpoint", &e))?
        {
            config.level.raise(stored);
        }
        let position = meta.last_log_id.map(to_wal);
        let (mut applier, counting) = recover::take_over(store, position);
        // openraft's first entry is at position 0.
        applier.set_first_position(0);
        applier.set_merge_limit((config.merge_limit > 0).then_some(config.merge_limit));
        applier.set_max_segments(config.max_segments);
        sweep(&dir, generation);
        let pins = Pins::open(dir.join("pins")).map_err(|e| fail("the pins", &e))?;
        config.log.info(
            "state_machine_opened",
            &[
                ("lsn", applier.applied().into()),
                ("generation", generation.into()),
                (
                    "count_ms",
                    u64::try_from(counting.as_millis())
                        .unwrap_or(u64::MAX)
                        .into(),
                ),
            ],
        );
        let inner = Arc::new(Inner {
            config: config.clone(),
            dir: dir.clone(),
            pins,
            applied: Mutex::new(AppliedState {
                position,
                membership: meta.last_membership.clone(),
            }),
            generation: AtomicU64::new(generation),
            metrics,
            ready,
        });
        let current = applier.current().clone();
        let progress = applier.progress();
        let (steps, receiver) = mpsc::channel();
        let threads = start(
            &inner,
            applier,
            meta.last_membership,
            generation,
            &steps,
            receiver,
        )
        .map_err(|e| fail("starting the threads", &e))?;
        Ok(Self {
            shared: Arc::new(Shared {
                inner,
                current,
                progress,
                steps: Mutex::new(Some(steps)),
                threads: Mutex::new(threads),
            }),
        })
    }

    /// Make the directory `dir` of a node that starts from the checkpoint in
    /// `checkpoint` (the directory of a pin, copied out of band): the
    /// checkpoint's files are hard-linked into it as its store, so the two
    /// must be on one file system, and the checkpoint is left as it is. Make
    /// the node's log from what this returns:
    /// [`LogStore::seed`](super::LogStore::seed) with the position as the
    /// purged log id.
    ///
    /// The checkpoint is verified ([`verify::dir`]) and must have been written
    /// by a node of a group, which records the membership.
    ///
    /// # Errors
    ///
    /// `AlreadyExists` if `dir` holds a state machine, `InvalidData` for a
    /// checkpoint that is damaged or is not a group's, and the errors of
    /// reading and linking its files. If it fails part-way, remove `dir` and
    /// start again.
    pub fn seed(dir: impl AsRef<Path>, checkpoint: impl AsRef<Path>) -> io::Result<Seeded> {
        let checkpoint = checkpoint.as_ref();
        let seeded = Self::seeded_by(checkpoint)?;
        let report = verify::dir(checkpoint);
        if let Some(fault) = report.faults.first() {
            return Err(invalid(format!("the checkpoint is damaged: {fault:?}")));
        }
        Self::seed_verified(dir, checkpoint, seeded)
    }

    /// [`StateMachine::seed`] for a checkpoint that was verified just now by
    /// whoever calls (a restore verifies the one it saves, and reading every
    /// byte of a design-size catalog again is the time it takes to read it):
    /// `seeded` is what [`StateMachine::seeded_by`] said of it.
    ///
    /// # Errors
    ///
    /// As [`StateMachine::seed`], except a damaged checkpoint, which is not
    /// looked for.
    pub fn seed_verified(
        dir: impl AsRef<Path>,
        checkpoint: impl AsRef<Path>,
        seeded: Seeded,
    ) -> io::Result<Seeded> {
        let (dir, checkpoint) = (dir.as_ref(), checkpoint.as_ref());
        fs::create_dir_all(dir)?;
        if dir.join(LIVE).try_exists()? {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "the directory holds a state machine already",
            ));
        }
        let store = live_dir(dir, 1);
        let _ = fs::remove_dir_all(&store);
        replica::link(checkpoint, &store).map_err(storage_error)?;
        write_live(dir, 1)?;
        Ok(seeded)
    }

    /// What seeding a node from `checkpoint` would start it at: the log id it
    /// is as of and the membership it records, read from the manifest alone
    /// (nothing is verified or linked: see [`StateMachine::seed`]).
    ///
    /// # Errors
    ///
    /// `InvalidData` for a checkpoint that is not a group's, and the errors of
    /// reading its manifest.
    pub fn seeded_by(checkpoint: impl AsRef<Path>) -> io::Result<Seeded> {
        let manifest = hashtally::Manifest::read(checkpoint.as_ref()).map_err(storage_error)?;
        let recorded = checkpoint::read(manifest.metadata()).map_err(invalid)?;
        if recorded.is_none_or(|r| r.membership.is_none()) {
            return Err(invalid(
                "the checkpoint was not written by a node of a group: it records no membership",
            ));
        }
        pins::level_of(manifest.metadata())?;
        let meta = pins::meta_of(manifest.metadata())?;
        Ok(Seeded {
            position: meta.last_log_id,
            membership: meta.last_membership,
        })
    }

    /// A path in the pins' directory for a peer's checkpoint to be copied
    /// into, on the file system of the store: copy into it, then give openraft
    /// [`Pinned::received`] of it to install.
    #[must_use]
    pub fn receive_dir(&self) -> PathBuf {
        self.shared.inner.pins.fresh(0)
    }

    /// The path for the copy of the checkpoint that `key` names, which is
    /// the same whenever it is asked for, so that a copy that was cut short
    /// is found again and finished: the directory is a pin as soon as it
    /// holds a manifest, and a start keeps the newest copy that does not.
    #[must_use]
    pub fn resume_dir(&self, key: &str) -> PathBuf {
        self.shared
            .inner
            .pins
            .dir()
            .join(format!("{}{key}", pins::RECEIVING))
    }

    /// The directory of the pins, which holds the copies being received.
    #[must_use]
    pub fn pins_dir(&self) -> &Path {
        self.shared.inner.pins.dir()
    }

    /// The newest pin, the snapshot of the node, and what it is as of: the
    /// archive of checkpoints uploads from it and holds the handle until it
    /// is done, so that it stays however many checkpoints the node makes
    /// meanwhile.
    pub(crate) fn newest_pin(&self) -> Option<(SnapshotMeta, Arc<Pinned>)> {
        self.shared.inner.pins.current()
    }

    /// The catalog searches read: replaced, never changed, as entries are
    /// applied. The node that runs a group serves its searches from it.
    pub(crate) fn current(&self) -> &Arc<ArcSwap<Loaded>> {
        &self.shared.current
    }

    /// The position of the catalog searches read, told as it moves: what a
    /// search that carries `x-min-lsn` waits on.
    pub(crate) fn progress(&self) -> watch::Receiver<u64> {
        self.shared.progress.clone()
    }

    /// How long ago the snapshot the node holds was made, by the time of its
    /// directory: `None` when it holds none or its clock went back.
    pub(crate) fn snapshot_age(&self) -> Option<Duration> {
        let (_, pinned) = self.shared.inner.pins.current()?;
        let modified = fs::metadata(pinned.path()).ok()?.modified().ok()?;
        std::time::SystemTime::now().duration_since(modified).ok()
    }

    /// Run `read` on the apply path between two entries, and give what it
    /// returns; `None` once the state machine has stopped. It holds up the
    /// entries behind it, so it must not be slow: copy what is needed out (as
    /// [`Applier::snapshot`] does) and work on the copy.
    pub(crate) async fn inspect<T: Send + 'static>(
        &self,
        read: impl FnOnce(&Applier) -> T + Send + 'static,
    ) -> Option<T> {
        let (reply, answer) = oneshot::channel();
        let read: Box<dyn FnOnce(&Applier) + Send> = Box::new(move |applier| {
            let _ = reply.send(read(applier));
        });
        self.shared.send(Step::Inspect(read)).ok()?;
        answer.await.ok()
    }

    /// Stop the threads and wait for them. After the last entry applied is
    /// in a checkpoint (a pinned one), so that the next start has nothing to
    /// apply from the log, unless the state machine has failed. Blocks: call it
    /// where blocking is allowed, after openraft has shut down.
    pub fn stop(&self) {
        self.stop_with(true);
    }

    /// Let entries skip positions: for openraft's conformance suite.
    #[cfg(test)]
    pub(crate) async fn allow_gaps(&self) {
        self.inspect(Applier::allow_gaps).await;
    }

    /// How many merges ran on the merge thread.
    #[cfg(test)]
    pub(crate) fn merges(&self) -> u64 {
        self.shared.inner.metrics.writes.merges.load(Relaxed)
    }

    /// The number of the store directory in use.
    #[cfg(test)]
    pub(crate) fn generation(&self) -> u64 {
        self.shared.inner.generation.load(Acquire)
    }

    /// Stop as a crash would, with the last entries only in the log: no last
    /// checkpoint.
    #[cfg(test)]
    pub(crate) fn crash(&self) {
        self.stop_with(false);
    }

    fn stop_with(&self, checkpoint: bool) {
        let steps = self
            .shared
            .steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(steps) = steps {
            let _ = steps.send(Step::Close { checkpoint });
        }
        let threads = std::mem::take(
            &mut *self
                .shared
                .threads
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        for thread in threads {
            let _ = thread.join();
        }
    }
}

/// A request for a snapshot: made by openraft's builder.
struct Request {
    /// Whether it must be taken now, not when the flush of the write buffer
    /// holds up no write.
    force: bool,
    /// When it was made: the checkpoint is due since then.
    since: Instant,
    reply: Reply,
}

type Reply = oneshot::Sender<io::Result<Snapshot>>;

/// A call of openraft's `apply`: the entries, and where to say they are
/// applied.
struct Job {
    entries: std::vec::IntoIter<(Entry, Option<ApplyResponder<TypeConfig>>)>,
    done: oneshot::Sender<io::Result<()>>,
}

/// A store prepared to take the place of the one applied to: see the
/// [module](self).
struct Replacement {
    store: CatalogStore,
    refs: crate::refs::Refs,
    position: Option<wal::LogId>,
    snapshot: (SnapshotMeta, Arc<Pinned>),
    generation: u64,
    store_dir: PathBuf,
    reply: oneshot::Sender<io::Result<()>>,
}

/// What the apply thread is handed.
enum Step {
    /// The entries of a call of `apply`.
    Apply(Job),
    /// A request for a checkpoint.
    Checkpoint(Request),
    /// A store to apply to from now on.
    Replace(Box<Replacement>),
    /// A read of the apply path, for a caller that is not a thread of it.
    Inspect(Box<dyn FnOnce(&Applier) + Send>),
    /// A merge that ran on the merge thread, for the store of that epoch.
    Merged(u64, StoreMerged),
    /// A checkpoint the checkpoint thread wrote, or failed to, and how long
    /// that took.
    Written(Result<Written, StorageError>, Duration),
    /// The checkpoint thread has pinned a checkpoint, or failed to.
    Pinned,
    /// Stop, with a last checkpoint of what was applied since or without.
    Close { checkpoint: bool },
}

/// What the checkpoint thread is given.
enum CheckpointJob {
    /// Write a frozen checkpoint and hand the result to the apply thread.
    Write(Box<Checkpoint>),
    /// Pin the store's directory, which holds the checkpoint of `position`,
    /// clear what that checkpoint left, and answer the requests waiting for it.
    Pin(PinJob),
    /// Remove a directory: the store that was replaced.
    Remove(PathBuf),
}

/// A pin to make; see [`CheckpointJob::Pin`].
struct PinJob {
    store_dir: PathBuf,
    leftovers: Option<Leftovers>,
    position: Option<wal::LogId>,
    membership: StoredMembership,
    waiters: Vec<Reply>,
}

/// A checkpoint that has been frozen and not yet finished.
struct Flight {
    position: wal::LogId,
    membership: StoredMembership,
    /// How long its freeze held the apply thread.
    freeze: Duration,
    waiters: Vec<Reply>,
}

/// What the apply thread owns: the store and everything it keeps about it,
/// and the queues of the work that is waiting.
struct Machine {
    applier: Applier,
    /// The group's membership as of the last entry applied.
    membership: StoredMembership,
    /// Whether the membership changed since it was last given to
    /// `Inner::applied`.
    membership_changed: bool,
    store_dir: PathBuf,
    generation: u64,
    /// The position of the store on disk: where its manifest says, `None` for
    /// the empty store of a node that has applied nothing.
    on_disk: Option<u64>,
    /// Counts the stores applied to, so that a merge made for one is not
    /// installed in another.
    epoch: u64,
    flight: Option<Flight>,
    /// Requests for a checkpoint that have not begun one.
    waiting: Vec<Request>,
    /// Pin jobs the checkpoint thread has not reported done.
    pinning: usize,
    jobs: std::collections::VecDeque<Job>,
    answers: Vec<(ApplyResponder<TypeConfig>, Applied)>,
    checkpoints: Sender<CheckpointJob>,
    merges: Sender<(u64, StoreMerge)>,
    /// Tells when a freeze holds up no write.
    lull: Lull,
    failed: Option<String>,
    closing: Option<bool>,
    inner: Arc<Inner>,
}

/// Start the apply, merge and checkpoint threads. The apply thread and the
/// checkpoint thread are returned to be joined, in that order: the checkpoint
/// thread ends when the apply thread drops its queue.
fn start(
    inner: &Arc<Inner>,
    applier: Applier,
    membership: StoredMembership,
    generation: u64,
    steps: &Sender<Step>,
    receiver: Receiver<Step>,
) -> io::Result<Vec<JoinHandle<()>>> {
    let cpus: Arc<[usize]> = inner.config.write_cpus.clone().into();
    let (merges, merging) = mpsc::channel();
    let (checkpoints, checkpointing) = mpsc::channel();
    {
        // Not joined at a stop: a merge can take minutes, and its result is of
        // no use to a node that stops. It gives up what it wrote when no one
        // takes it.
        let (results, inner, cpus) = (steps.clone(), inner.clone(), cpus.clone());
        thread::Builder::new()
            .name("raft-merge".into())
            .spawn(move || {
                let _abort = abort::OnPanic::new(inner.config.log.clone(), "raft-merge");
                priority::enter(priority::MERGE, &cpus);
                merge_all(&merging, &results, &inner);
            })?;
    }
    let checkpoint_thread = {
        let (results, inner, cpus) = (steps.clone(), inner.clone(), cpus.clone());
        thread::Builder::new()
            .name("raft-checkpoint".into())
            .spawn(move || {
                let _abort = abort::OnPanic::new(inner.config.log.clone(), "raft-checkpoint");
                priority::enter(priority::MERGE, &cpus);
                checkpoint_all(&checkpointing, &results, &inner);
            })?
    };
    let on_disk = applier.position().map(|p| p.index);
    let machine = Machine {
        applier,
        membership,
        membership_changed: false,
        store_dir: live_dir(&inner.dir, generation),
        generation,
        on_disk,
        epoch: 0,
        flight: None,
        waiting: Vec::new(),
        pinning: 0,
        jobs: std::collections::VecDeque::new(),
        answers: Vec::new(),
        checkpoints,
        merges,
        lull: Lull::new(Instant::now()),
        failed: None,
        closing: None,
        inner: inner.clone(),
    };
    let apply_thread = thread::Builder::new()
        .name("raft-apply".into())
        .spawn(move || {
            let _abort = abort::OnPanic::new(machine.inner.config.log.clone(), "raft-apply");
            priority::enter(priority::WRITE, &cpus);
            machine.run(&receiver);
        })?;
    Ok(vec![apply_thread, checkpoint_thread])
}

impl Machine {
    /// The apply thread: apply what is handed over in groups, publish and
    /// answer after each; put in place what the merge thread hands back;
    /// freeze a checkpoint when one is wanted and finish it when the
    /// checkpoint thread has written it; swap in a store that was installed.
    fn run(mut self, steps: &Receiver<Step>) {
        loop {
            let step = if self.can_apply() {
                // Entries wait: look at the queue, do not wait on it.
                match steps.try_recv() {
                    Ok(step) => Some(step),
                    Err(TryRecvError::Empty) => None,
                    Err(TryRecvError::Disconnected) => break,
                }
            } else if let Some(at) = self.deadline() {
                match steps.recv_timeout(at.saturating_duration_since(Instant::now())) {
                    Ok(step) => Some(step),
                    Err(RecvTimeoutError::Timeout) => None,
                    Err(RecvTimeoutError::Disconnected) => break,
                }
            } else {
                match steps.recv() {
                    Ok(step) => Some(step),
                    Err(_) => break,
                }
            };
            if let Some(step) = step {
                self.handle(step, steps);
            }
            if let Some(checkpoint) = self.closing.take() {
                self.close(steps, checkpoint);
                break;
            }
            if self.can_apply() {
                self.apply_chunk();
            }
            self.maybe_begin();
        }
        self.abort("the state machine has stopped");
    }

    fn handle(&mut self, step: Step, steps: &Receiver<Step>) {
        match step {
            Step::Apply(job) => match &self.failed {
                Some(failure) => {
                    let _ = job.done.send(Err(io::Error::other(failure.clone())));
                }
                None => self.jobs.push_back(job),
            },
            Step::Checkpoint(request) => match (&self.failed, &mut self.flight) {
                (Some(failure), _) => {
                    let _ = request.reply.send(Err(io::Error::other(failure.clone())));
                }
                // The checkpoint in flight is as good as one begun now: the
                // log it leaves is all openraft needs.
                (None, Some(flight)) if self.pinning == 0 => flight.waiters.push(request.reply),
                (None, _) => self.waiting.push(request),
            },
            Step::Replace(replacement) => self.replace(*replacement, steps),
            Step::Inspect(read) => read(&self.applier),
            Step::Merged(epoch, merged) => self.merged(epoch, merged),
            Step::Written(written, took) => self.written(written, took),
            Step::Pinned => self.pinning = self.pinning.saturating_sub(1),
            Step::Close { checkpoint } => self.closing = Some(checkpoint),
        }
    }

    /// Whether entries are waiting and may be applied: they wait for a merge
    /// when the catalog has more segments than the node allows while one is
    /// under way, as on a node that leads its own log.
    fn can_apply(&self) -> bool {
        !self.jobs.is_empty() && (self.failed.is_some() || !self.applier.must_wait())
    }

    /// When the thread, with no other work, must wake to begin a checkpoint
    /// that was asked for: now if it is forced, or else when its flush holds up
    /// no write (see [`Lull::begins_at`]). `None` while none is asked for, or
    /// one is under way.
    fn deadline(&self) -> Option<Instant> {
        if self.flight.is_some() || self.pinning > 0 || self.failed.is_some() {
            return None;
        }
        let since = self.waiting.iter().map(|r| r.since).min()?;
        if self.waiting.iter().any(|r| r.force) {
            return Some(since);
        }
        // Entries that wait here wait for a merge, not for this thread: a
        // freeze holds none of them up.
        Some(
            self.lull
                .begins_at(since, self.applier.buffered(), Queue::Empty),
        )
    }

    /// Apply up to [CHUNK] entries of the call in front, publish, and answer.
    fn apply_chunk(&mut self) {
        let started = Instant::now();
        let (mut taken, mut operations) = (0, 0);
        let mut failure = None;
        let level_before = self.inner.config.level.get();
        self.answers.clear();
        let Some(job) = self.jobs.front_mut() else {
            return;
        };
        while taken < CHUNK {
            let Some((entry, responder)) = job.entries.next() else {
                break;
            };
            taken += 1;
            match apply_entry(
                &mut self.applier,
                &mut self.membership,
                &mut self.membership_changed,
                &self.inner.config.level,
                entry,
            ) {
                Ok(applied) => {
                    if let Some(at) = match applied {
                        Applied::NoOperation => None,
                        Applied::Added => Some(0),
                        Applied::Replaced => Some(1),
                        Applied::Removed => Some(2),
                        Applied::Ignored => Some(3),
                    } {
                        self.inner.metrics.writes.operations[at].fetch_add(1, Relaxed);
                        operations += 1;
                    }
                    if let Some(responder) = responder {
                        self.answers.push((responder, applied));
                    }
                }
                Err(e) => {
                    failure = Some(e.to_string());
                    break;
                }
            }
        }
        let exhausted = job.entries.len() == 0;
        let level = self.inner.config.level.get();
        if level > level_before {
            self.inner.config.log.info(
                "finalized",
                &[
                    ("release", level.into()),
                    ("lsn", self.applier.applied().into()),
                ],
            );
        }
        // What was applied is published before it is answered: a request that
        // is told its write is applied finds it in a search that follows.
        if operations > 0 {
            self.applier.publish();
        }
        for (responder, applied) in self.answers.drain(..) {
            responder.send(applied);
        }
        self.sync_state();
        if taken > 0 {
            self.lull.applied(self.applier.buffered(), Instant::now());
            self.inner.metrics.writes.apply.observe(started.elapsed());
        }
        self.hand_over();
        if let Some(failure) = failure {
            self.fail("apply", &failure);
        } else if exhausted && let Some(job) = self.jobs.pop_front() {
            let _ = job.done.send(Ok(()));
        }
    }

    /// Tell openraft, which asks for them, the position and membership
    /// reached.
    fn sync_state(&mut self) {
        let mut state = self
            .inner
            .applied
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.position = self.applier.position();
        if std::mem::take(&mut self.membership_changed) {
            state.membership.clone_from(&self.membership);
        }
    }

    /// Give the merge the last entries left pending, if any, to the merge
    /// thread.
    fn hand_over(&mut self) {
        if let Some(merge) = self.applier.take_merge() {
            // The merge thread goes only with the node.
            let _ = self.merges.send((self.epoch, merge));
        }
    }

    /// Put a merge's result in place. A merge that failed leaves the segments
    /// as they were: the catalog is whole, only less merged. A result for a
    /// store that was replaced is given up.
    fn merged(&mut self, epoch: u64, merged: StoreMerged) {
        if epoch != self.epoch || self.failed.is_some() {
            merged.abandon();
            return;
        }
        let started = Instant::now();
        let installed = self.applier.install_merge(merged);
        let metrics = &self.inner.metrics.writes;
        metrics.install.observe(started.elapsed());
        if let Err(e) = installed {
            metrics.merge_errors.fetch_add(1, Relaxed);
            self.inner
                .config
                .log
                .error("merge_failed", &[("error", e.to_string().as_str().into())]);
        }
        self.hand_over();
    }

    /// Begin a checkpoint for the requests waiting, if one is wanted and none
    /// is under way.
    fn maybe_begin(&mut self) {
        let Some(begins_at) = self.deadline() else {
            return;
        };
        let applied = self.applier.position().map(|p| p.index);
        if applied == self.on_disk {
            // The store on disk is the checkpoint of what is applied: the pin
            // of it is the snapshot, made now if none is.
            let waiters: Vec<Reply> = self.waiting.drain(..).map(|r| r.reply).collect();
            let membership = self.membership.clone();
            match self.inner.pins.current() {
                Some((meta, pinned)) if meta.last_log_id.map(|id| id.index) == applied => {
                    for reply in waiters {
                        let _ = reply.send(Ok(Snapshot {
                            meta: meta.clone(),
                            snapshot: pinned.clone(),
                        }));
                    }
                }
                _ => self.pin(PinJob {
                    store_dir: self.store_dir.clone(),
                    leftovers: None,
                    position: self.applier.position(),
                    membership,
                    waiters,
                }),
            }
            return;
        }
        if Instant::now() < begins_at {
            return;
        }
        let waiters = self.waiting.drain(..).map(|r| r.reply).collect();
        if let Some(checkpoint) = self.freeze(waiters) {
            // The checkpoint thread goes only with the node.
            let _ = self
                .checkpoints
                .send(CheckpointJob::Write(Box::new(checkpoint)));
        }
        // The flush of the write buffer may have left a merge.
        self.hand_over();
    }

    /// Freeze the store for a checkpoint of what is applied, for `waiters` to
    /// have the pin of. `None` when the freeze failed, which is counted and
    /// logged and answered.
    fn freeze(&mut self, waiters: Vec<Reply>) -> Option<Checkpoint> {
        let membership = match serde_json::to_vec(&self.membership) {
            Ok(json) => json,
            Err(e) => {
                answer_error(waiters, &io::Error::other(e));
                return None;
            }
        };
        let started = Instant::now();
        let level = self.inner.config.level.get();
        let frozen = self
            .applier
            .checkpoint_with(|position| checkpoint::encode_group(position, &membership, level));
        let freeze = started.elapsed();
        self.inner.metrics.writes.checkpoint_freeze.observe(freeze);
        match frozen {
            Ok(Some((checkpoint, position))) => {
                self.flight = Some(Flight {
                    position,
                    membership: self.membership.clone(),
                    freeze,
                    waiters,
                });
                Some(checkpoint)
            }
            Ok(None) => {
                answer_error(
                    waiters,
                    &io::Error::other("nothing was applied: there is nothing to freeze"),
                );
                None
            }
            Err(e) => {
                self.checkpoint_failed(waiters, &e);
                None
            }
        }
    }

    /// The checkpoint in flight was written, or failed to be: finish it and
    /// hand it to the checkpoint thread to pin.
    fn written(&mut self, written: Result<Written, StorageError>, took: Duration) {
        let Some(Flight {
            position,
            membership,
            freeze,
            waiters,
        }) = self.flight.take()
        else {
            return;
        };
        let metrics = &self.inner.metrics.writes;
        let mut finish = Duration::ZERO;
        let finished = written.and_then(|written| {
            let started = Instant::now();
            let finished = self.applier.finish(written);
            finish = started.elapsed();
            metrics.checkpoint_finish.observe(finish);
            finished
        });
        let micros = |d: Duration| u64::try_from(d.as_micros()).unwrap_or(u64::MAX);
        match finished {
            Ok((saved, leftovers)) => {
                self.on_disk = Some(position.index);
                metrics.checkpoints.fetch_add(1, Relaxed);
                metrics.checkpoint_lsn.store(position.index, Relaxed);
                self.inner.config.log.info(
                    "checkpoint",
                    &[
                        ("lsn", position.index.into()),
                        ("generation", saved.generation.into()),
                        ("files_written", saved.files_written.into()),
                        ("bytes_written", saved.bytes_written.into()),
                        ("freeze_us", micros(freeze).into()),
                        ("write_ms", (micros(took) / 1000).into()),
                        ("finish_us", micros(finish).into()),
                    ],
                );
                self.pin(PinJob {
                    store_dir: self.store_dir.clone(),
                    leftovers: Some(leftovers),
                    position: Some(position),
                    membership,
                    waiters,
                });
            }
            Err(e) => self.checkpoint_failed(waiters, &e),
        }
    }

    /// Hand a pin to the checkpoint thread.
    fn pin(&mut self, job: PinJob) {
        self.pinning += 1;
        if let Err(mpsc::SendError(CheckpointJob::Pin(job))) =
            self.checkpoints.send(CheckpointJob::Pin(job))
        {
            self.pinning -= 1;
            answer_error(job.waiters, &stopped());
        }
    }

    /// A checkpoint failed: the store on disk is as it was. A failed sync
    /// leaves a disk whose contents are unknown, and a conflict means another
    /// writer has the directory: the node stops. Other failures (a full disk)
    /// are answered to the requests that waited, and openraft, which asked for
    /// a snapshot it did not get, stops too.
    fn checkpoint_failed(&mut self, waiters: Vec<Reply>, e: &StorageError) {
        self.inner
            .metrics
            .writes
            .checkpoint_errors
            .fetch_add(1, Relaxed);
        let position = self.applier.applied();
        self.inner.config.log.error(
            "checkpoint_failed",
            &[
                ("lsn", position.into()),
                ("error", e.to_string().as_str().into()),
            ],
        );
        answer_error(waiters, &io::Error::other(e.to_string()));
        if matches!(e, StorageError::SyncFailed(_) | StorageError::Conflict) {
            self.fail("checkpoint", &e.to_string());
        }
    }

    /// Stop the state machine for good: every call that waits, and every one
    /// after, gets the error, and the node reports itself not ready.
    fn fail(&mut self, stage: &'static str, error: &str) {
        if self.failed.is_none() {
            self.failed = Some(format!("{stage}: {error}"));
            self.inner.ready.store(false, Relaxed);
            self.inner.config.log.error(
                "write_failed",
                &[("stage", stage.into()), ("error", error.into())],
            );
        }
        let failure = self.failed.clone().unwrap_or_default();
        self.abort(&failure);
    }

    /// Answer what waits with an error.
    fn abort(&mut self, why: &str) {
        for job in self.jobs.drain(..) {
            let _ = job.done.send(Err(io::Error::other(why.to_string())));
        }
        for request in self.waiting.drain(..) {
            let _ = request.reply.send(Err(io::Error::other(why.to_string())));
        }
        if let Some(flight) = self.flight.as_mut() {
            answer_error(
                std::mem::take(&mut flight.waiters),
                &io::Error::other(why.to_string()),
            );
        }
    }

    /// Wait for the checkpoint in flight to be written, finished and pinned,
    /// handling what else arrives.
    fn drain(&mut self, steps: &Receiver<Step>) {
        while self.flight.is_some() || self.pinning > 0 {
            match steps.recv() {
                Ok(Step::Replace(replacement)) => {
                    // openraft installs one snapshot at a time.
                    let _ = replacement
                        .reply
                        .send(Err(io::Error::other("another snapshot is being installed")));
                }
                Ok(step) => self.handle(step, steps),
                Err(_) => return,
            }
        }
    }

    /// Swap in a store prepared from a snapshot that was received.
    fn replace(&mut self, replacement: Replacement, steps: &Receiver<Step>) {
        let Replacement {
            store,
            refs,
            position,
            snapshot,
            generation,
            store_dir,
            reply,
        } = replacement;
        self.drain(steps);
        if let Some(failure) = &self.failed {
            let _ = reply.send(Err(io::Error::other(failure.clone())));
            return;
        }
        let started = Instant::now();
        self.applier.replace(store, refs, position);
        self.membership.clone_from(&snapshot.0.last_membership);
        self.membership_changed = true;
        self.sync_state();
        let old = std::mem::replace(&mut self.store_dir, store_dir);
        self.generation = generation;
        self.inner.generation.store(generation, Release);
        self.on_disk = position.map(|p| p.index);
        self.epoch += 1;
        self.inner.pins.publish(&snapshot.0, &snapshot.1);
        // The checkpoint thread removes the old store's directory after the
        // pins it was asked to make from it.
        let _ = self.checkpoints.send(CheckpointJob::Remove(old));
        self.lull = Lull::new(Instant::now());
        self.inner.config.log.info(
            "snapshot_swapped",
            &[
                ("lsn", self.applier.applied().into()),
                ("generation", generation.into()),
                (
                    "swap_us",
                    u64::try_from(started.elapsed().as_micros())
                        .unwrap_or(u64::MAX)
                        .into(),
                ),
            ],
        );
        let _ = reply.send(Ok(()));
    }

    /// At a stop: finish the checkpoint in flight, then, if asked, make one
    /// of what was applied since, on this thread, so that the next start has
    /// nothing to apply from the log.
    fn close(&mut self, steps: &Receiver<Step>, checkpoint: bool) {
        self.drain(steps);
        self.abort("the state machine is stopping");
        if !checkpoint
            || self.failed.is_some()
            || self.applier.position().map(|p| p.index) == self.on_disk
        {
            return;
        }
        let Some(frozen) = self.freeze(Vec::new()) else {
            return;
        };
        let started = Instant::now();
        let written = frozen.write();
        let took = started.elapsed();
        self.inner.metrics.writes.checkpoint_write.observe(took);
        self.written(written, took);
    }
}

/// Apply one entry to `applier`: an operation as the apply path does on a node
/// that leads its own log, anything else by moving the position on.
fn apply_entry(
    applier: &mut Applier,
    membership: &mut StoredMembership,
    membership_changed: &mut bool,
    level: &Level,
    entry: Entry,
) -> Result<Applied, ApplyError> {
    let log_id = entry.log_id;
    let id = to_wal(log_id);
    match entry.payload {
        EntryPayload::Blank => {
            applier.advance(id)?;
            Ok(Applied::NoOperation)
        }
        EntryPayload::Membership(members) => {
            applier.advance(id)?;
            *membership = StoredMembership::new(Some(log_id), members);
            *membership_changed = true;
            Ok(Applied::NoOperation)
        }
        // The group is finalized: nothing changes in the catalog, and from here on
        // this node writes the formats of the release (see `crate::release`).
        EntryPayload::Normal(operation) if operation.tag() == FINALIZE => {
            let finalized = finalize_level(operation.payload()).map_err(ApplyError::Release)?;
            release::check(finalized).map_err(ApplyError::Release)?;
            applier.advance(id)?;
            level.raise(finalized);
            Ok(Applied::NoOperation)
        }
        EntryPayload::Normal(operation) => {
            let status: Status = applier.apply(id, operation.tag(), operation.payload())?;
            Ok(Applied::of(status))
        }
    }
}

/// A merge that takes this long or longer is logged.
const SLOW_MERGE: Duration = Duration::from_secs(1);

/// The merge thread: run each merge the apply thread hands over and hand the
/// result back, or give it up when the apply thread is gone.
fn merge_all(merges: &Receiver<(u64, StoreMerge)>, results: &Sender<Step>, inner: &Inner) {
    let (log, metrics) = (&inner.config.log, &inner.metrics.writes);
    for (epoch, job) in merges {
        let (postings, segments) = (job.postings(), job.segments());
        let started = Instant::now();
        let result = job.run();
        let took = started.elapsed();
        metrics.merge.observe(took);
        metrics.merges.fetch_add(1, Relaxed);
        if took >= SLOW_MERGE {
            log.info(
                "merge",
                &[
                    ("postings", postings.into()),
                    ("segments", segments.into()),
                    (
                        "ms",
                        u64::try_from(took.as_millis()).unwrap_or(u64::MAX).into(),
                    ),
                ],
            );
        }
        if let Err(mpsc::SendError(Step::Merged(_, result))) =
            results.send(Step::Merged(epoch, result))
        {
            result.abandon();
        }
    }
}

/// The checkpoint thread: write each checkpoint the apply thread froze and
/// hand it back; pin each one finished and clear what it left; remove the
/// store that was replaced.
fn checkpoint_all(jobs: &Receiver<CheckpointJob>, results: &Sender<Step>, inner: &Inner) {
    for job in jobs {
        match job {
            CheckpointJob::Write(checkpoint) => {
                let started = Instant::now();
                let written = checkpoint.write();
                let took = started.elapsed();
                inner.metrics.writes.checkpoint_write.observe(took);
                // Not finished when the apply thread is gone: the files it
                // wrote are removed by the next save.
                let _ = results.send(Step::Written(written, took));
            }
            CheckpointJob::Pin(job) => {
                pin(inner, job);
                let _ = results.send(Step::Pinned);
            }
            CheckpointJob::Remove(dir) => {
                let _ = fs::remove_dir_all(dir);
            }
        }
    }
}

/// Make a pin of the checkpoint the store's directory holds, make it the
/// node's snapshot, and answer the requests that wait for it.
fn pin(inner: &Inner, job: PinJob) {
    let PinJob {
        store_dir,
        leftovers,
        position,
        membership,
        waiters,
    } = job;
    let started = Instant::now();
    let pinned = inner.pins.make(&store_dir, position);
    let took = started.elapsed();
    // What the new checkpoint made unneeded goes after the pin: the pin holds
    // the files of the checkpoint, and none of those.
    if let Some(leftovers) = leftovers {
        let started = Instant::now();
        let _ = leftovers.clear();
        inner.metrics.writes.purge.observe(started.elapsed());
    }
    match pinned {
        Ok(pinned) => {
            let meta = SnapshotMeta {
                last_log_id: position.map(from_wal),
                last_membership: membership,
            };
            inner.pins.publish(&meta, &pinned);
            inner.config.log.info(
                "pinned",
                &[
                    ("lsn", position.map_or(0, |p| p.index).into()),
                    (
                        "pin_us",
                        u64::try_from(took.as_micros()).unwrap_or(u64::MAX).into(),
                    ),
                ],
            );
            for reply in waiters {
                let _ = reply.send(Ok(Snapshot {
                    meta: meta.clone(),
                    snapshot: pinned.clone(),
                }));
            }
        }
        Err(e) => {
            inner
                .config
                .log
                .error("pin_failed", &[("error", e.to_string().as_str().into())]);
            answer_error(waiters, &storage_error(e));
        }
    }
}

/// Answer each of `waiters` with a copy of `error`.
fn answer_error(waiters: Vec<Reply>, error: &io::Error) {
    for reply in waiters {
        let _ = reply.send(Err(io::Error::new(error.kind(), error.to_string())));
    }
}

/// The builder of a snapshot: openraft's `RaftSnapshotBuilder`. It asks the
/// apply thread for a checkpoint and waits for its pin: see the module
/// documentation of `raft`.
#[derive(Debug)]
pub struct SnapshotBuilder {
    shared: Arc<Shared>,
    /// Whether a peer or the start of the node needs the snapshot now.
    force: bool,
}

#[allow(clippy::unused_async_trait_impl)]
impl RaftSnapshotBuilder<TypeConfig> for SnapshotBuilder {
    type SnapshotData = Arc<Pinned>;

    async fn build_snapshot(&mut self) -> io::Result<Snapshot> {
        self.shared.checkpoint(self.force).await
    }
}

#[allow(clippy::unused_async_trait_impl)]
impl RaftStateMachine<TypeConfig> for StateMachine {
    type SnapshotData = Arc<Pinned>;
    type SnapshotBuilder = SnapshotBuilder;

    async fn applied_state(&mut self) -> io::Result<(Option<LogId>, StoredMembership)> {
        let state = self
            .shared
            .inner
            .applied
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        Ok((state.position.map(from_wal), state.membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> io::Result<()>
    where
        Strm: Stream<Item = io::Result<EntryResponder<TypeConfig>>> + Unpin + OptionalSend,
    {
        // openraft has read the entries already: the stream is ready, and this
        // takes them out of it to hand over as one call.
        let mut batch = Vec::new();
        while let Some(item) = std::future::poll_fn(|cx| Pin::new(&mut entries).poll_next(cx)).await
        {
            batch.push(item?);
        }
        if batch.is_empty() {
            return Ok(());
        }
        let (done, finished) = oneshot::channel();
        self.shared.send(Step::Apply(Job {
            entries: batch.into_iter(),
            done,
        }))?;
        finished.await.map_err(|_| stopped())?
    }

    async fn try_create_snapshot_builder(&mut self, force: bool) -> Option<SnapshotBuilder> {
        Some(SnapshotBuilder {
            shared: self.shared.clone(),
            force,
        })
    }

    async fn get_snapshot_builder(&mut self) -> SnapshotBuilder {
        SnapshotBuilder {
            shared: self.shared.clone(),
            force: true,
        }
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        snapshot: Arc<Pinned>,
    ) -> io::Result<()> {
        let (inner, meta) = (self.shared.inner.clone(), meta.clone());
        let (reply, answer) = oneshot::channel();
        let prepared = tokio::task::spawn_blocking(move || prepare(&inner, &meta, snapshot, reply))
            .await
            .map_err(io::Error::other)??;
        self.shared.send(Step::Replace(Box::new(prepared)))?;
        answer.await.map_err(|_| stopped())?
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<Snapshot>> {
        Ok(self
            .shared
            .inner
            .pins
            .current()
            .map(|(meta, pinned)| Snapshot {
                meta,
                snapshot: pinned,
            }))
    }
}

/// Everything about installing a snapshot that does not need the apply thread,
/// which is most of it: verify the checkpoint, link it into a new store
/// directory, open that, count its rows, and make it the node's store on
/// disk. The apply thread swaps it in.
fn prepare(
    inner: &Inner,
    meta: &SnapshotMeta,
    data: Arc<Pinned>,
    reply: oneshot::Sender<io::Result<()>>,
) -> io::Result<Replacement> {
    let started = Instant::now();
    let held = pins::read_meta(data.path())?;
    if held != *meta {
        return Err(invalid(format!(
            "the snapshot says it is as of {meta}, and its manifest says {held}"
        )));
    }
    let report = verify::dir(data.path());
    if let Some(fault) = report.faults.first() {
        return Err(invalid(format!("the checkpoint is damaged: {fault:?}")));
    }
    let verified = started.elapsed();
    // A checkpoint of a group that is finalized says so: this node writes at its
    // level from here on, and one that cannot read its release refuses it.
    if let Some(stored) = pins::read_level(data.path())? {
        inner.config.level.raise(stored);
    }
    let position = meta.last_log_id.map(to_wal);
    // A directory that is not among the pins is pinned: the snapshot the node
    // keeps must be in the pins' directory, on the file system of the store.
    let pinned = if data.path().parent() == Some(inner.pins.dir()) {
        data
    } else {
        inner
            .pins
            .make(data.path(), position)
            .map_err(storage_error)?
    };
    let generation = inner.generation.load(Acquire) + 1;
    let store_dir = live_dir(&inner.dir, generation);
    let _ = fs::remove_dir_all(&store_dir);
    replica::link(pinned.path(), &store_dir).map_err(storage_error)?;
    let linked = started.elapsed();
    let (store, _) =
        recover::open_store(&store_dir, inner.config.verify).map_err(io::Error::other)?;
    let mut store = recover::prepare(&inner.config, store).map_err(io::Error::other)?;
    store.set_merge_limit((inner.config.merge_limit > 0).then_some(inner.config.merge_limit));
    let (refs, counting) = recover::tabulate(&store);
    // From here a crash starts the node on the new store.
    write_live(&inner.dir, generation)?;
    let millis = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
    inner.config.log.info(
        "snapshot_installed",
        &[
            ("lsn", position.map_or(0, |p| p.index).into()),
            ("generation", generation.into()),
            ("verify_ms", millis(verified).into()),
            ("link_ms", millis(linked.saturating_sub(verified)).into()),
            ("count_ms", millis(counting).into()),
            ("total_ms", millis(started.elapsed()).into()),
        ],
    );
    Ok(Replacement {
        store,
        refs,
        position,
        snapshot: (meta.clone(), pinned),
        generation,
        store_dir,
        reply,
    })
}

/// The directory of the store of generation `n`.
fn live_dir(dir: &Path, n: u64) -> PathBuf {
    dir.join(format!("live-{n}"))
}

/// Open the store `LIVE` names, or, in a directory that has none, make one
/// that is empty and saved, so that there is a checkpoint to pin from the
/// start.
fn open_live(config: &Config, dir: &Path) -> Result<(CatalogStore, u64), String> {
    let fail = |e: &dyn fmt::Display| format!("{}: {e}", dir.display());
    let live = match fs::read_to_string(dir.join(LIVE)) {
        Ok(text) => Some(
            text.trim()
                .parse::<u64>()
                .map_err(|_| fail(&format!("{LIVE} does not hold a number: {text:?}")))?,
        ),
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => return Err(fail(&e)),
    };
    if let Some(generation) = live {
        let path = live_dir(dir, generation);
        if !path
            .join(hashtally::Manifest::FILE_NAME)
            .try_exists()
            .map_err(|e| fail(&e))?
        {
            return Err(fail(&format!(
                "{LIVE} names the store {}, which holds no catalog",
                path.display()
            )));
        }
        let (store, _) = recover::open_store(&path, config.verify)?;
        return Ok((store, generation));
    }
    let path = live_dir(dir, 1);
    let _ = fs::remove_dir_all(&path);
    let mut store = CatalogStore::create(&path).map_err(|e| fail(&e))?;
    store.save().map_err(|e| fail(&e))?;
    write_live(dir, 1).map_err(|e| fail(&e))?;
    Ok((store, 1))
}

/// Name `generation` as the store directory in use, durably: the old name or
/// the new one after a crash, and never neither.
fn write_live(dir: &Path, generation: u64) -> io::Result<()> {
    let temp = dir.join("LIVE.tmp");
    let mut file = File::create(&temp)?;
    file.write_all(generation.to_string().as_bytes())?;
    file.sync_all()?;
    fs::rename(&temp, dir.join(LIVE))?;
    File::open(dir)?.sync_all()
}

/// Remove what a crash may have left beside the store in use: other store
/// directories (an install that did not get as far as naming its own, or one
/// whose old store was not removed yet) and the temporary file of `LIVE`.
fn sweep(dir: &Path, generation: u64) {
    let keep = format!("live-{generation}");
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name == "LIVE.tmp" {
            let _ = fs::remove_file(entry.path());
        } else if name.starts_with("live-") && name != keep {
            let _ = fs::remove_dir_all(entry.path());
        }
    }
}

fn invalid(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}
