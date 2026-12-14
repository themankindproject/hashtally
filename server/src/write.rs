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
//!    operations one by one to the store ([`Applier`]), publishes the
//!    catalog, and answers the request with each operation's status and log
//!    position.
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
struct Budget {
    used: AtomicUsize,
    limit: usize,
}

impl Budget {
    /// Take `bytes`, if the queue has room; the first batch is always taken,
    /// so that a batch larger than the budget is not refused for ever.
    fn take(self: &Arc<Self>, bytes: usize) -> Option<Admission> {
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
struct Admission {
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
/// thread, or the end of the log thread.
enum Step {
    Batch(pipeline::Appended),
    Snapshot(oneshot::Sender<Snapshot>),
    Merged(hashtally::StoreMerged),
    Closed,
}

/// The front of the write path: where a request queues its batch.
#[derive(Debug)]
pub(crate) struct Writes {
    front: Mutex<Option<Sender<Job>>>,
    /// The apply thread's queue, for requests that are not batches.
    control: Mutex<Option<Sender<Step>>>,
    budget: Arc<Budget>,
    threads: Mutex<Vec<JoinHandle<()>>>,
}

impl Writes {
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
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};
    use std::sync::mpsc::{self, Receiver, Sender};
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::Instant;

    use tokio::sync::oneshot;

    use hashtally::StoreMerge;

    use super::{Admission, Answer, Budget, Failure, Job, NODE, Outcome, Step, TERM, Writes};
    use crate::apply::{Applier, Status};
    use crate::log::Log;
    use crate::metrics::Metrics;
    use crate::ops::Batch;
    use crate::priority;
    use crate::wal::{Pending, Record, Wal};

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
        /// Start the two threads over `wal` and `applier`. At most `queue`
        /// bytes of batches wait in the path at once. `ready` is the node's,
        /// which a failure clears.
        pub(crate) fn start(
            wal: Wal,
            applier: Applier,
            queue: usize,
            ready: Arc<AtomicBool>,
            log: Log,
            metrics: Arc<Metrics>,
            cpus: Vec<usize>,
        ) -> io::Result<Self> {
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
                    priority::enter(priority::MERGE, &cpus);
                    merge_all(&merging, &results, &fatal);
                })?;
            }
            let log_thread = {
                let fatal = fatal.clone();
                let cpus = cpus.clone();
                thread::Builder::new().name("log".into()).spawn(move || {
                    priority::enter(priority::WRITE, &cpus);
                    append_all(&jobs, &wal, &appended, &fatal);
                })?
            };
            let apply_thread = thread::Builder::new().name("apply".into()).spawn(move || {
                priority::enter(priority::WRITE, &cpus);
                apply_all(&applying, applier, &merges, &fatal);
            })?;
            Ok(Self {
                front: Mutex::new(Some(front)),
                control: Mutex::new(Some(control)),
                budget: Arc::new(Budget {
                    used: AtomicUsize::new(0),
                    limit: queue,
                }),
                threads: Mutex::new(vec![log_thread, apply_thread]),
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
                    // The apply thread is gone only when the node is stopping.
                    let _ = appended.send(Step::Batch(Appended {
                        batch,
                        pending,
                        reply,
                        admission,
                    }));
                }
                Err(e) => {
                    fatal.set("append", &e.to_string());
                    let _ = reply.send(Err(Failure::Log(e.to_string())));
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
    /// for its sync, apply its operations, publish, and answer.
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
        for step in steps {
            match step {
                Step::Batch(appended) => held.push_back((appended, Instant::now(), false)),
                Step::Snapshot(reply) => {
                    let _ = reply.send(applier.snapshot());
                }
                Step::Merged(result) => {
                    if !stopped {
                        // A merge that failed leaves the segments as they
                        // were: the catalog is whole, only less merged.
                        let started = Instant::now();
                        let installed = applier.install_merge(result);
                        fatal.metrics.writes.install.observe(started.elapsed());
                        if let Err(e) = installed {
                            fatal.metrics.writes.merge_errors.fetch_add(1, Relaxed);
                            fatal
                                .log
                                .error("merge_failed", &[("error", e.to_string().as_str().into())]);
                        }
                        hand_over(&mut applier, merges);
                    }
                }
                Step::Closed => {
                    // What waits was logged before the close: apply it as a
                    // node that never held it back would have.
                    for (appended, came, _) in held.drain(..) {
                        fatal.metrics.writes.hold.observe(came.elapsed());
                        stopped = answer(&mut applier, appended, stopped, merges, fatal);
                    }
                    break;
                }
            }
            while !held.is_empty() && (stopped || !applier.must_wait()) {
                let (appended, came, _) = held.pop_front().expect("a batch waits");
                fatal.metrics.writes.hold.observe(came.elapsed());
                stopped = answer(&mut applier, appended, stopped, merges, fatal);
            }
            // The batch that came last, if it waits, was not counted yet.
            if let Some((_, _, counted)) = held.back_mut()
                && !*counted
            {
                *counted = true;
                fatal.metrics.writes.held.fetch_add(1, Relaxed);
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
            fatal.set("sync", &e.to_string());
            Failure::Log(e.to_string())
        })?;
        let metrics = &fatal.metrics.writes;
        let applying = Instant::now();
        metrics.sync.observe(applying - waited);
        let mut outcomes = Vec::with_capacity(batch.len());
        let mut failed = None;
        for ((tag, payload), lsn) in batch.iter().zip(indexes) {
            match applier.apply(lsn, tag, payload) {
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
                    fatal.set("apply", &e.to_string());
                    failed = Some(Failure::Apply(e.to_string()));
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
