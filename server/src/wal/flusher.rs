//! The sync thread: every batch written since its last sync is made durable
//! by one `fdatasync`, and only then are the callers told.

use std::fmt;
use std::fs::File;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering::Acquire, Ordering::Relaxed, Ordering::Release};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use tokio::sync::oneshot;

use super::error::Failure;
use super::segment::Handle;
use super::{Error, Extent, Options};
use crate::abort;
use crate::log::Log;

/// What one sync of the log's flusher covered.
#[derive(Clone, Copy, Debug)]
pub struct SyncReport {
    /// How long the syncs of the files and the directory took.
    pub took: Duration,
    /// Bytes of records the sync made durable.
    pub bytes: u64,
    /// Batches the sync covered: one for a caller that wrote alone, more when
    /// callers arrived while the last sync ran.
    pub batches: usize,
}

/// What a caller is told when its records are durable, or cannot be.
pub(crate) enum Done {
    /// A [`Pending`](super::Pending) that is waiting.
    Channel(oneshot::Sender<Result<(), Error>>),
    /// A call made on the sync thread.
    Call(Callback),
}

/// A call to make once a sync has covered the records, or failed to.
pub(crate) type Callback = Box<dyn FnOnce(Result<(), Error>) + Send>;

impl Done {
    fn complete(self, result: Result<(), Error>) {
        match self {
            // A caller that stopped waiting is no reason to stop.
            Self::Channel(done) => {
                let _ = done.send(result);
            }
            Self::Call(call) => call(result),
        }
    }
}

impl fmt::Debug for Done {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Channel(_) => "Done::Channel",
            Self::Call(_) => "Done::Call",
        })
    }
}

/// A batch written and waiting for its sync.
#[derive(Debug)]
pub(crate) struct Request {
    pub(crate) handle: Arc<Handle>,
    pub(crate) bytes: u64,
    /// The index of the batch's last record, which the sync makes durable.
    pub(crate) last: u64,
    /// The batch is the first in a new segment file, whose directory entry the
    /// sync must also make durable.
    pub(crate) new_file: bool,
    /// Told when the batch is durable, or when it cannot be. Only the last
    /// batch of an append carries one.
    pub(crate) done: Option<Done>,
}

#[derive(Debug, Default)]
struct Pending {
    requests: Vec<Request>,
    closed: bool,
}

/// The requests the writers have queued, and the first failure of a write or
/// a sync, which stops the log.
#[derive(Debug, Default)]
pub(crate) struct Queue {
    pending: Mutex<Pending>,
    ready: Condvar,
    failure: OnceLock<Failure>,
    /// Set with the failure, so that a write can look without a lock.
    failed: AtomicBool,
}

impl Queue {
    /// Hand a written batch to the flusher.
    pub(crate) fn submit(&self, request: Request) {
        self.pending
            .lock()
            .expect("lock poisoned")
            .requests
            .push(request);
        self.ready.notify_one();
    }

    /// Record the first failure. Later ones are not kept: the first is the
    /// cause.
    pub(crate) fn fail(&self, failure: Failure) {
        let _ = self.failure.set(failure);
        self.failed.store(true, Release);
    }

    pub(crate) fn failure(&self) -> Option<&Failure> {
        if self.failed.load(Acquire) {
            self.failure.get()
        } else {
            None
        }
    }

    fn close(&self) {
        self.pending.lock().expect("lock poisoned").closed = true;
        self.ready.notify_one();
    }
}

/// The sync thread and its queue.
#[derive(Debug)]
pub(crate) struct Flusher {
    queue: Arc<Queue>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl Flusher {
    pub(crate) fn start(options: Arc<Options>, dir: File, extent: Arc<Extent>) -> io::Result<Self> {
        let queue = Arc::new(Queue::default());
        let thread = {
            let queue = queue.clone();
            thread::Builder::new()
                .name("wal-flusher".into())
                .spawn(move || {
                    let _abort = abort::OnPanic::new(Log::stdout(), "wal-flusher");
                    run(&queue, &options, &dir, &extent);
                })?
        };
        Ok(Self {
            queue,
            thread: Mutex::new(Some(thread)),
        })
    }

    pub(crate) fn queue(&self) -> &Queue {
        &self.queue
    }

    /// Sync what is queued, then stop the thread.
    pub(crate) fn stop(&self) {
        self.queue.close();
        let thread = self.thread.lock().expect("lock poisoned").take();
        if let Some(thread) = thread {
            let _ = thread.join();
        }
    }
}

/// Sync the requests queued since the last round, together, then tell their
/// callers. Requests arriving while the sync runs wait for the next round.
fn run(queue: &Queue, options: &Options, dir: &File, extent: &Extent) {
    // Swapped with the queue's vector each round, so neither is allocated
    // again once it has grown to the most requests a round has held.
    let mut group: Vec<Request> = Vec::new();
    loop {
        {
            let mut pending = queue.pending.lock().expect("lock poisoned");
            while pending.requests.is_empty() && !pending.closed {
                pending = queue.ready.wait(pending).expect("lock poisoned");
            }
            if pending.requests.is_empty() {
                return;
            }
            std::mem::swap(&mut pending.requests, &mut group);
        }
        let result = match queue.failure.get() {
            Some(failure) => Err(failure.clone()),
            None => sync_group(&group, options, dir, extent),
        };
        if let Err(failure) = &result {
            queue.fail(failure.clone());
        }
        for request in group.drain(..) {
            if let Some(done) = request.done {
                done.complete(result.clone().map_err(Error::from));
            }
        }
    }
}

fn sync_group(
    group: &[Request],
    options: &Options,
    dir: &File,
    extent: &Extent,
) -> Result<(), Failure> {
    let started = Instant::now();
    let mut bytes = 0;
    let mut new_file = false;
    let mut previous: Option<&Arc<Handle>> = None;
    for request in group {
        bytes += request.bytes;
        new_file |= request.new_file;
        // A file is synced once however many batches wrote to it.
        if previous.is_none_or(|p| !Arc::ptr_eq(p, &request.handle)) {
            sync_file(options, &request.handle).map_err(|e| Failure::from(&e))?;
        }
        previous = Some(&request.handle);
    }
    if new_file {
        dir.sync_all().map_err(|e| Failure::from(&e))?;
    }
    // Requests are queued in the order their records were written, under the
    // log's lock: the last one holds the highest index. Published before the
    // callers are told, so that none sees a position behind its own.
    if let Some(last) = group.last() {
        extent.durable.0.store(last.last, Relaxed);
    }
    if let Some(observe) = &options.observer {
        observe(&SyncReport {
            took: started.elapsed(),
            bytes,
            batches: group.len(),
        });
    }
    Ok(())
}

/// Make everything written to `handle` so far durable.
pub(crate) fn sync_file(options: &Options, handle: &Handle) -> io::Result<()> {
    #[cfg(test)]
    if let Some(hook) = &options.sync_hook {
        return hook(handle);
    }
    let _ = options;
    handle.file.sync_data()
}
