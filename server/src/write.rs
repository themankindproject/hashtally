//! Writes on a node that is its own leader: the log, the apply path and the
//! answers.
//!
//! A write is a validated [`Batch`] of operations. It goes through two
//! threads, which are the two halves of the write path of the specification:
//!
//! 1. The **log thread** appends the batch's operations to the write-ahead
//!    log, one record each, on its own thread (a write of 33 KiB takes 0.08
//!    ms and one of 8 MB several milliseconds, so it is not done on an async
//!    one), and hands the batch on at once, in the order it appended: the
//!    log's own syncs, grouped for every batch written while one runs, are
//!    what make the batch durable.
//! 2. The **apply thread** waits for the batch to be durable, applies its
//!    operations one by one to the store ([`Applier`](crate::apply::Applier)), publishes the
//!    catalog, and answers the request with each operation's status and log
//!    position.
//!
//! Two more threads serve the apply thread. The **merge thread** runs the
//! merges an operation leaves that are too large to run inline, and hands
//! the result back to be put in place. The **checkpoint thread** writes the
//! checkpoints the apply thread freezes (see [`checkpoint`](crate::checkpoint))
//! and hands them back to be finished, then clears what a finished one left
//! and drops the log it covers. Both run at the lowest priority, and the
//! apply thread only freezes and finishes: what a write waits for a
//! checkpoint is a freeze, when nothing is in the write buffer or no write
//! waits, and a rename with a directory sync.
//!
//! Appending the next batch while the last is being synced and applied keeps
//! both busy, and since one thread appends and one applies, a batch is
//! applied in the order it was appended without anything to reorder. When
//! openraft replaces the log (phase 2), the first step becomes "replicate and
//! commit" and the second does not change: it applies what it is given in
//! log order.
//!
//! No batch is lost to a client that goes away: the threads own it from the
//! moment it is queued, and the request only waits for the answer.
//!
//! A write that fails to reach the disk, or to apply, stops the path for
//! good: the node reports itself not ready and answers every write that
//! follows with 503. A log that has failed a sync cannot say what is on its
//! disk, and an operation that was logged and not applied would make the node
//! differ from what its log says.

use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::Instant;

use tokio::sync::oneshot;

use crate::apply::Status;
use crate::ops::Batch;

/// The term of every record: a node that leads its own log has one term.
/// The replication layer gives it a meaning.
pub(crate) const TERM: u64 = 1;

/// The id of the node that leads: the only one.
pub(crate) const NODE: u64 = 1;

/// What one operation of a batch did, and the log position it took.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Outcome {
    pub(crate) status: Status,
    /// The position of its record in the log.
    pub(crate) lsn: u64,
}

/// Why a batch has no answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Failure {
    /// The deadline passed before the batch was logged: none of it will be
    /// applied.
    Expired,
    /// The log could not write or sync the batch.
    Log(String),
    /// The batch is in the log but an operation of it could not be applied.
    Apply(String),
    /// An earlier failure stopped the write path.
    Stopped,
}

/// Why a batch was not queued.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// The batches queued hold as many bytes as the queue may.
    Full,
    /// The node is stopping.
    Stopped,
}

/// The answer to a batch.
pub(crate) type Answer = Result<Vec<Outcome>, Failure>;

/// Bytes of batches that are queued or in the path, bounded: a request is
/// refused rather than queued past it.
#[derive(Debug)]
pub(crate) struct Budget {
    used: AtomicUsize,
    limit: usize,
}

impl Budget {
    /// A budget of `limit` bytes.
    pub(crate) fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            used: AtomicUsize::new(0),
            limit,
        })
    }

    /// Whether no batch is queued or in the path.
    fn is_idle(&self) -> bool {
        self.used.load(Relaxed) == 0
    }

    /// Take `bytes`, if the queue has room; the first batch is always taken,
    /// so that a batch larger than the budget is not refused for ever.
    pub(crate) fn take(self: &Arc<Self>, bytes: usize) -> Option<Admission> {
        let mut used = self.used.load(Relaxed);
        loop {
            if used != 0 && used.saturating_add(bytes) > self.limit {
                return None;
            }
            match self
                .used
                .compare_exchange_weak(used, used + bytes, Relaxed, Relaxed)
            {
                Ok(_) => break,
                Err(now) => used = now,
            }
        }
        Some(Admission {
            budget: self.clone(),
            bytes,
        })
    }
}

/// Bytes taken from the budget, given back when the batch is answered or
/// dropped.
#[derive(Debug)]
pub(crate) struct Admission {
    budget: Arc<Budget>,
    bytes: usize,
}

impl Drop for Admission {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Relaxed);
    }
}

/// A batch on its way to the log.
struct Job {
    batch: Batch,
    /// When it was queued.
    queued: Instant,
    deadline: Instant,
    reply: oneshot::Sender<Answer>,
    admission: Admission,
}

/// The catalog and keys of the store, as they stood between two batches.
pub(crate) type Snapshot = (hashtally::Catalog, hashtally::Keys);

/// What the apply thread is handed: a batch in the order it was logged, a
/// request for the store as it stands, a merge that ran on the merge
/// thread, a checkpoint the checkpoint thread wrote, or the end of the log
/// thread.
enum Step {
    Batch(pipeline::Appended),
    Snapshot(oneshot::Sender<Snapshot>),
    Merged(hashtally::StoreMerged),
    /// A checkpoint the checkpoint thread wrote, or failed to, and how
    /// long that took.
    Written(
        Result<hashtally::Written, hashtally::StorageError>,
        std::time::Duration,
    ),
    Closed,
}

/// How the write path runs, besides its log and its store.
#[derive(Debug)]
pub(crate) struct Settings {
    /// Bytes of batches that may wait in the path at once.
    pub(crate) queue: usize,
    /// When the store is checkpointed.
    pub(crate) schedule: crate::checkpoint::Schedule,
    /// The CPUs the threads of the path keep to; none for every CPU.
    pub(crate) cpus: Vec<usize>,
    /// With an archive: the log is purged up to what a checkpoint covers and
    /// the archive holds, not to the checkpoint alone.
    pub(crate) archived: Option<Arc<crate::archiver::Archived>>,
}

/// The front of the write path: where a request queues its batch.
#[derive(Debug)]
pub(crate) struct Writes {
    front: Mutex<Option<Sender<Job>>>,
    /// The apply thread's queue, for requests that are not batches.
    control: Mutex<Option<Sender<Step>>>,
    budget: Arc<Budget>,
    threads: Mutex<Vec<JoinHandle<()>>>,
    /// Where the log stands, for the gauges: it reads without the log's lock
    /// and outlives the log.
    extent: Arc<crate::wal::Extent>,
}

impl Writes {
    /// Where the log stands, without waiting for the threads that write it.
    pub(crate) fn extent(&self) -> &crate::wal::Extent {
        &self.extent
    }

    /// Queue `batch`; the receiver gets the answer. A batch that is queued
    /// is logged and applied whether or not anyone waits for the answer; one
    /// whose `deadline` has passed by the time the log thread reaches it is
    /// dropped with [`Failure::Expired`].
    pub(crate) fn submit(
        &self,
        batch: Batch,
        deadline: Instant,
    ) -> Result<oneshot::Receiver<Answer>, Refused> {
        let front = self.front.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(front) = front.as_ref() else {
            return Err(Refused::Stopped);
        };
        let admission = self
            .budget
            .take(batch.as_bytes().len())
            .ok_or(Refused::Full)?;
        let (reply, answer) = oneshot::channel();
        front
            .send(Job {
                batch,
                queued: Instant::now(),
                deadline,
                reply,
                admission,
            })
            .map_err(|_| Refused::Stopped)?;
        Ok(answer)
    }

    /// The store's catalog and keys as they stand between two batches,
    /// which belong together: what a pass over the references (the digests)
    /// reads without holding up the writes. Costs the apply thread a copy of
    /// the keys (about 110 bytes a key) between two batches. `None` once the
    /// path has stopped.
    pub(crate) async fn snapshot(&self) -> Option<Snapshot> {
        let (reply, answer) = oneshot::channel();
        self.control
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()?
            .send(Step::Snapshot(reply))
            .ok()?;
        answer.await.ok()
    }

    /// Stop taking batches, finish those queued, and wait for the threads.
    pub(crate) fn stop(&self) {
        drop(
            self.front
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take(),
        );
        drop(
            self.control
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take(),
        );
        let threads =
            std::mem::take(&mut *self.threads.lock().unwrap_or_else(PoisonError::into_inner));
        for thread in threads {
            let _ = thread.join();
        }
    }
}

/// The two threads, which need the log: Unix only.
#[cfg(unix)]
mod pipeline {
    use std::collections::VecDeque;
    use std::io;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};
    use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::{Duration, Instant};

    use tokio::sync::oneshot;

    use hashtally::{Checkpoint, Leftovers, StorageError, StoreMerge, StoreMerged, Written};

    use super::{
        Admission, Answer, Budget, Failure, Job, NODE, Outcome, Settings, Step, TERM, Writes,
    };
    use crate::abort;
    use crate::apply::{Applier, Status};
    use crate::archiver::Archived;
    use crate::checkpoint::{Lull, Queue, Schedule};
    use crate::log::{Log, chain};
    use crate::metrics::Metrics;
    use crate::ops::Batch;
    use crate::priority;
    use crate::wal::{LogId, Pending, Record, Wal};

    /// A batch whose records are in the log and whose sync is awaited.
    pub(super) struct Appended {
        batch: Batch,
        pending: Pending,
        reply: oneshot::Sender<Answer>,
        admission: Admission,
    }

    /// Whether the write path has failed, shared by its threads.
    #[derive(Debug)]
    struct Fatal {
        failed: AtomicBool,
        ready: Arc<AtomicBool>,
        log: Log,
        /// Where the threads count what they do.
        metrics: Arc<Metrics>,
    }

    impl Fatal {
        fn is_set(&self) -> bool {
            self.failed.load(Acquire)
        }

        /// Stop the path: the first failure is logged, and the node reports
        /// itself not ready.
        fn set(&self, stage: &'static str, error: &str) {
            if !self.failed.swap(true, Release) {
                self.ready.store(false, Relaxed);
                self.log.error(
                    "write_failed",
                    &[("stage", stage.into()), ("error", error.into())],
                );
            }
        }
    }

    impl Writes {
        /// Start the threads over `wal` and `applier`, as `settings` say.
        /// `ready` is the node's, which a failure clears.
        pub(crate) fn start(
            wal: Wal,
            applier: Applier,
            settings: Settings,
            ready: Arc<AtomicBool>,
            log: Log,
            metrics: Arc<Metrics>,
        ) -> io::Result<Self> {
            let Settings {
                queue,
                schedule,
                cpus,
                archived,
            } = settings;
            let extent = wal.extent();
            let wal = Arc::new(wal);
            let budget = Budget::new(queue);
            let cpus: Arc<[usize]> = cpus.into();
            let fatal = Arc::new(Fatal {
                failed: AtomicBool::new(false),
                ready,
                log,
                metrics,
            });
            let (front, jobs) = mpsc::channel();
            let (appended, applying) = mpsc::channel();
            let control = appended.clone();
            let (merges, merging) = mpsc::channel();
            {
                // Not joined at a stop: a merge can take minutes, and its
                // result is of no use to a node that stops. It gives up
                // what it wrote when no one takes it.
                let results = appended.clone();
                let fatal = fatal.clone();
                let cpus = cpus.clone();
                thread::Builder::new().name("merge".into()).spawn(move || {
                    let _abort = abort::OnPanic::new(fatal.log.clone(), "merge");
                    priority::enter(priority::MERGE, &cpus);
                    merge_all(&merging, &results, &fatal);
                })?;
            }
            let (to_checkpoint, checkpointing) = mpsc::channel();
            let checkpoint_thread = {
                // Joined after the apply thread, which hands it the last
                // log to drop when the node stops.
                let results = appended.clone();
                let (fatal, cpus, wal) = (fatal.clone(), cpus.clone(), wal.clone());
                thread::Builder::new()
                    .name("checkpoint".into())
                    .spawn(move || {
                        let _abort = abort::OnPanic::new(fatal.log.clone(), "checkpoint");
                        priority::enter(priority::MERGE, &cpus);
                        checkpoint_all(&checkpointing, &results, &wal, &fatal, archived.as_deref());
                    })?
            };
            let log_thread = {
                let fatal = fatal.clone();
                let cpus = cpus.clone();
                thread::Builder::new().name("log".into()).spawn(move || {
                    let _abort = abort::OnPanic::new(fatal.log.clone(), "log");
                    priority::enter(priority::WRITE, &cpus);
                    append_all(&jobs, &wal, &appended, &fatal);
                })?
            };
            let apply_thread = {
                let budget = budget.clone();
                let checkpoints = Checkpoints {
                    schedule,
                    jobs: to_checkpoint,
                    flight: None,
                    lull: Lull::new(Instant::now()),
                };
                thread::Builder::new().name("apply".into()).spawn(move || {
                    let _abort = abort::OnPanic::new(fatal.log.clone(), "apply");
                    priority::enter(priority::WRITE, &cpus);
                    apply_all(&applying, applier, &merges, checkpoints, &budget, &fatal);
                })?
            };
            Ok(Self {
                front: Mutex::new(Some(front)),
                control: Mutex::new(Some(control)),
                budget,
                threads: Mutex::new(vec![log_thread, apply_thread, checkpoint_thread]),
                extent,
            })
        }
    }

    /// The log thread: append each batch's operations as records and pass the
    /// batch on, in order.
    fn append_all(jobs: &Receiver<Job>, wal: &Wal, appended: &Sender<Step>, fatal: &Fatal) {
        for Job {
            batch,
            queued,
            deadline,
            reply,
            admission,
        } in jobs
        {
            fatal.metrics.writes.queue.observe(queued.elapsed());
            if fatal.is_set() {
                let _ = reply.send(Err(Failure::Stopped));
                continue;
            }
            if Instant::now() >= deadline {
                let _ = reply.send(Err(Failure::Expired));
                continue;
            }
            let written = {
                let records: Vec<Record<'_>> = batch
                    .iter()
                    .map(|(kind, payload)| Record {
                        term: TERM,
                        node: NODE,
                        kind,
                        payload,
                    })
                    .collect();
                wal.append(&records)
            };
            match written {
                Ok(pending) => {
                    let metrics = &fatal.metrics.writes;
                    metrics.batch_operations.observe(batch.len() as u64);
                    metrics.batch_bytes.observe(batch.as_bytes().len() as u64);
                    // The apply thread is gone only when the node is stopping.
                    let _ = appended.send(Step::Batch(Appended {
                        batch,
                        pending,
                        reply,
                        admission,
                    }));
                }
                Err(e) => {
                    let error = chain(&e);
                    fatal.set("append", &error);
                    let _ = reply.send(Err(Failure::Log(error)));
                }
            }
        }
        // The merge thread holds a sender too: the apply thread is told.
        let _ = appended.send(Step::Closed);
    }

    /// A merge that takes this long or longer is logged.
    const SLOW_MERGE: std::time::Duration = std::time::Duration::from_secs(1);

    /// The merge thread: run each merge the apply thread hands over and hand
    /// the result back, or give it up when the apply thread is gone.
    fn merge_all(merges: &Receiver<StoreMerge>, results: &Sender<Step>, fatal: &Fatal) {
        let (log, metrics) = (&fatal.log, &fatal.metrics.writes);
        for job in merges {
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
            if let Err(mpsc::SendError(Step::Merged(result))) = results.send(Step::Merged(result)) {
                result.abandon();
            }
        }
    }

    /// The apply thread: for each batch in the order it was appended, wait
    /// for its sync, apply its operations, publish, and answer; and put in
    /// place what the merge and checkpoint threads hand back, and begin a
    /// checkpoint when one is due.
    ///
    /// A batch waits first while [`Applier::must_wait`]: too many segments
    /// and a merge under way that will join some. It waits here, in order,
    /// and keeps its place in the write queue, which then fills and turns
    /// writes away with 503, so that the writes wait for the merges rather
    /// than the searches reading every segment the merges have not joined.
    fn apply_all(
        steps: &Receiver<Step>,
        mut applier: Applier,
        merges: &Sender<StoreMerge>,
        mut checkpoints: Checkpoints,
        budget: &Budget,
        fatal: &Fatal,
    ) {
        // Whether an operation failed to apply, after which none is applied:
        // the batches that follow are in the log, and a node that skipped one
        // would differ from its log. A failed sync is not that: it fails the
        // batch it covers, and the log refuses the batches after it.
        let mut stopped = false;
        // The batches waiting for a merge, with when each came and whether
        // it was counted as held.
        let mut held: VecDeque<(Appended, Instant, bool)> = VecDeque::new();
        loop {
            // Without work, the thread wakes when a checkpoint falls due.
            let step = match checkpoints.deadline(&applier, budget) {
                Some(at) => {
                    match steps.recv_timeout(at.saturating_duration_since(Instant::now())) {
                        Ok(step) => Some(step),
                        Err(RecvTimeoutError::Timeout) => None,
                        Err(RecvTimeoutError::Disconnected) => break,
                    }
                }
                None => match steps.recv() {
                    Ok(step) => Some(step),
                    Err(_) => break,
                },
            };
            match step {
                None => {}
                Some(Step::Batch(appended)) => held.push_back((appended, Instant::now(), false)),
                Some(Step::Snapshot(reply)) => {
                    let _ = reply.send(applier.snapshot());
                }
                Some(Step::Merged(result)) => {
                    if !stopped {
                        install(&mut applier, result, fatal);
                        hand_over(&mut applier, merges);
                    }
                }
                Some(Step::Written(written, took)) => {
                    checkpoints.written(&mut applier, written, took, fatal);
                }
                Some(Step::Closed) => {
                    // What waits was logged before the close: apply it as a
                    // node that never held it back would have.
                    for (appended, came, _) in held.drain(..) {
                        fatal.metrics.writes.hold.observe(came.elapsed());
                        stopped = answer(&mut applier, appended, stopped, merges, fatal);
                    }
                    checkpoints.close(&mut applier, steps, fatal);
                    break;
                }
            }
            while !held.is_empty() && (stopped || !applier.must_wait()) {
                let (appended, came, _) = held.pop_front().expect("a batch waits");
                fatal.metrics.writes.hold.observe(came.elapsed());
                stopped = answer(&mut applier, appended, stopped, merges, fatal);
                checkpoints.applied(&applier);
            }
            // The batch that came last, if it waits, was not counted yet.
            if let Some((_, _, counted)) = held.back_mut()
                && !*counted
            {
                *counted = true;
                fatal.metrics.writes.held.fetch_add(1, Relaxed);
            }
            if !fatal.is_set() {
                checkpoints.maybe_begin(&mut applier, budget, merges, fatal);
            }
        }
    }

    /// Put a merge's result in place. A merge that failed leaves the
    /// segments as they were: the catalog is whole, only less merged.
    fn install(applier: &mut Applier, result: StoreMerged, fatal: &Fatal) {
        let started = Instant::now();
        let installed = applier.install_merge(result);
        fatal.metrics.writes.install.observe(started.elapsed());
        if let Err(e) = installed {
            fatal.metrics.writes.merge_errors.fetch_add(1, Relaxed);
            fatal
                .log
                .error("merge_failed", &[("error", chain(&e).as_str().into())]);
        }
    }

    /// What the checkpoint thread is given.
    enum CheckpointJob {
        /// Write a frozen checkpoint and hand the result to the apply thread.
        Write(Box<Checkpoint>),
        /// Clear what a finished checkpoint left, then drop the log it
        /// covers, `through` its position.
        Clear {
            leftovers: Leftovers,
            through: LogId,
        },
    }

    /// The checkpoints, as the apply thread keeps them.
    struct Checkpoints {
        schedule: Schedule,
        /// The checkpoint thread's queue.
        jobs: Sender<CheckpointJob>,
        /// The checkpoint being written, if one is.
        flight: Option<Flight>,
        /// Tells when a freeze holds up no write.
        lull: Lull,
    }

    /// A checkpoint being written.
    struct Flight {
        position: LogId,
        /// The position the store on disk stands at until it is finished.
        before: u64,
        /// How long its freeze held the apply thread.
        freeze: Duration,
    }

    impl Checkpoints {
        /// When the apply thread, with no other work, must wake to begin a
        /// checkpoint: when one is due and its flush holds up no write (see
        /// [`Lull::begins_at`]). `None` while none is, or one is written.
        fn deadline(&self, applier: &Applier, budget: &Budget) -> Option<Instant> {
            if self.flight.is_some() {
                return None;
            }
            let due = self.schedule.due_at(applier.applied())?;
            let queue = if budget.is_idle() {
                Queue::Empty
            } else {
                Queue::Waiting
            };
            Some(self.lull.begins_at(due, applier.buffered(), queue))
        }

        /// A batch was applied.
        fn applied(&mut self, applier: &Applier) {
            let now = Instant::now();
            self.schedule.applied(applier.applied(), now);
            self.lull.applied(applier.buffered(), now);
        }

        /// Begin a checkpoint, if its time has come (see
        /// [`Checkpoints::deadline`]).
        fn maybe_begin(
            &mut self,
            applier: &mut Applier,
            budget: &Budget,
            merges: &Sender<StoreMerge>,
            fatal: &Fatal,
        ) {
            if self
                .deadline(applier, budget)
                .is_none_or(|at| Instant::now() < at)
            {
                return;
            }
            if let Some(checkpoint) = self.freeze(applier, fatal) {
                // The checkpoint thread goes only with the node.
                let _ = self.jobs.send(CheckpointJob::Write(Box::new(checkpoint)));
            }
            // The flush of the write buffer may have left a merge.
            hand_over(applier, merges);
        }

        /// Freeze the store for a checkpoint of what is applied; `None` when
        /// nothing is, or when the freeze failed, which is counted and
        /// logged.
        fn freeze(&mut self, applier: &mut Applier, fatal: &Fatal) -> Option<Checkpoint> {
            let started = Instant::now();
            let frozen = applier.checkpoint();
            let freeze = started.elapsed();
            fatal.metrics.writes.checkpoint_freeze.observe(freeze);
            let before = self.schedule.begin(applier.applied(), started);
            match frozen {
                Ok(Some((checkpoint, position))) => {
                    self.flight = Some(Flight {
                        position,
                        before,
                        freeze,
                    });
                    Some(checkpoint)
                }
                Ok(None) => None,
                Err(e) => {
                    self.failed(before, applier.applied(), &e, fatal);
                    None
                }
            }
        }

        /// The checkpoint in flight was written, or failed to be: finish it,
        /// and pass what it left to the checkpoint thread.
        fn written(
            &mut self,
            applier: &mut Applier,
            written: Result<Written, StorageError>,
            took: Duration,
            fatal: &Fatal,
        ) {
            let Some(Flight {
                position,
                before,
                freeze,
            }) = self.flight.take()
            else {
                return;
            };
            let metrics = &fatal.metrics.writes;
            let mut finish = Duration::ZERO;
            let finished = written.and_then(|written| {
                let started = Instant::now();
                let finished = applier.finish(written);
                finish = started.elapsed();
                metrics.checkpoint_finish.observe(finish);
                finished
            });
            let micros = |d: Duration| u64::try_from(d.as_micros()).unwrap_or(u64::MAX);
            match finished {
                Ok((saved, leftovers)) => {
                    metrics.checkpoints.fetch_add(1, Relaxed);
                    metrics.checkpoint_lsn.store(position.index, Relaxed);
                    fatal.log.info(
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
                    let _ = self.jobs.send(CheckpointJob::Clear {
                        leftovers,
                        through: position,
                    });
                }
                Err(e) => self.failed(before, position.index, &e, fatal),
            }
        }

        /// A checkpoint at `lsn` failed; the store on disk stays at
        /// `before`. A failed sync leaves a disk whose contents are unknown,
        /// and a conflict means another writer has the directory: the store
        /// then saves nothing more, and the log would only grow, so the
        /// write path stops. Other failures (a full disk) are tried again
        /// later.
        fn failed(&mut self, before: u64, lsn: u64, e: &StorageError, fatal: &Fatal) {
            self.schedule.failed(before, Instant::now());
            fatal.metrics.writes.checkpoint_errors.fetch_add(1, Relaxed);
            if matches!(e, StorageError::SyncFailed(_) | StorageError::Conflict) {
                fatal.set("checkpoint", &chain(e));
            } else {
                fatal.log.error(
                    "checkpoint_failed",
                    &[("lsn", lsn.into()), ("error", chain(e).as_str().into())],
                );
            }
        }

        /// At a stop: finish the checkpoint in flight, then write one of
        /// what was applied since, on this thread, so that the next start
        /// replays nothing.
        fn close(&mut self, applier: &mut Applier, steps: &Receiver<Step>, fatal: &Fatal) {
            while self.flight.is_some() {
                match steps.recv() {
                    Ok(Step::Written(written, took)) => {
                        self.written(applier, written, took, fatal);
                    }
                    Ok(Step::Merged(result)) => install(applier, result, fatal),
                    Ok(Step::Snapshot(reply)) => {
                        let _ = reply.send(applier.snapshot());
                    }
                    Ok(Step::Batch(_) | Step::Closed) => {}
                    Err(_) => return,
                }
            }
            if fatal.is_set() || !self.schedule.behind(applier.applied()) {
                return;
            }
            let Some(checkpoint) = self.freeze(applier, fatal) else {
                return;
            };
            let started = Instant::now();
            let written = checkpoint.write();
            let took = started.elapsed();
            fatal.metrics.writes.checkpoint_write.observe(took);
            self.written(applier, written, took, fatal);
        }
    }

    /// The checkpoint thread: write each checkpoint the apply thread froze
    /// and hand it back; clear what each finished one left, and drop the log
    /// it covers.
    fn checkpoint_all(
        jobs: &Receiver<CheckpointJob>,
        results: &Sender<Step>,
        wal: &Wal,
        fatal: &Fatal,
        archived: Option<&Archived>,
    ) {
        let metrics = &fatal.metrics.writes;
        for job in jobs {
            match job {
                CheckpointJob::Write(checkpoint) => {
                    let started = Instant::now();
                    let written = checkpoint.write();
                    let took = started.elapsed();
                    metrics.checkpoint_write.observe(took);
                    // Not finished when the apply thread is gone: the files
                    // it wrote are removed by the next save.
                    let _ = results.send(Step::Written(written, took));
                }
                CheckpointJob::Clear { leftovers, through } => {
                    let started = Instant::now();
                    let _ = leftovers.clear();
                    // A purge that fails has stopped the log.
                    let purged = match archived {
                        None => wal.purge(through),
                        // The log waits for the archive too.
                        Some(archived) => {
                            archived.cover(through.index);
                            archived.purge_covered(wal)
                        }
                    };
                    if let Err(e) = purged {
                        fatal.set("purge", &chain(&e));
                    }
                    metrics.purge.observe(started.elapsed());
                }
            }
        }
    }

    /// Apply `appended` unless the apply path has `stopped`, answer it, and
    /// hand over the merge it left; whether the apply path has stopped now.
    fn answer(
        applier: &mut Applier,
        appended: Appended,
        stopped: bool,
        merges: &Sender<StoreMerge>,
        fatal: &Fatal,
    ) -> bool {
        let Appended {
            batch,
            pending,
            reply,
            admission,
        } = appended;
        let (answer, stopped) = if stopped {
            (Err(Failure::Stopped), true)
        } else {
            let answer = apply_batch(applier, &batch, pending, fatal);
            let failed = matches!(answer, Err(Failure::Apply(_)));
            (answer, failed)
        };
        drop(admission);
        // The request may have given up waiting; the batch is applied.
        let _ = reply.send(answer);
        if !stopped {
            hand_over(applier, merges);
        }
        stopped
    }

    /// Give the merge the last operations left pending, if any, to the
    /// merge thread.
    fn hand_over(applier: &mut Applier, merges: &Sender<StoreMerge>) {
        if let Some(merge) = applier.take_merge() {
            // The merge thread goes only with the node.
            let _ = merges.send(merge);
        }
    }

    fn apply_batch(
        applier: &mut Applier,
        batch: &Batch,
        pending: Pending,
        fatal: &Fatal,
    ) -> Answer {
        let waited = Instant::now();
        let indexes = pending.wait().map_err(|e| {
            let error = chain(&e);
            fatal.set("sync", &error);
            Failure::Log(error)
        })?;
        let metrics = &fatal.metrics.writes;
        let applying = Instant::now();
        metrics.sync.observe(applying - waited);
        let mut outcomes = Vec::with_capacity(batch.len());
        let mut failed = None;
        for ((tag, payload), lsn) in batch.iter().zip(indexes) {
            let id = LogId {
                term: TERM,
                node: NODE,
                index: lsn,
            };
            match applier.apply(id, tag, payload) {
                Ok(status) => {
                    let at = match status {
                        Status::Added => 0,
                        Status::Replaced => 1,
                        Status::Removed => 2,
                        Status::Ignored => 3,
                    };
                    metrics.operations[at].fetch_add(1, Relaxed);
                    outcomes.push(Outcome { status, lsn });
                }
                Err(e) => {
                    let error = chain(&e);
                    fatal.set("apply", &error);
                    failed = Some(Failure::Apply(error));
                    break;
                }
            }
        }
        if !outcomes.is_empty() {
            applier.publish();
        }
        metrics.apply.observe(applying.elapsed());
        failed.map_or(Ok(outcomes), Err)
    }
}
