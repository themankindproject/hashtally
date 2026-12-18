//! The threads that run searches, each with a scratch of its own, fed by a
//! bounded queue: a full queue refuses a search at once instead of letting
//! the wait grow.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, TrySendError, sync_channel};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use axum::body::Bytes;
use hashtally::{Candidate, Query, Scratch, SearchError, SearchOptions};
use tokio::sync::oneshot;

use crate::metrics::Metrics;
use crate::source::Loaded;

/// How often an idle thread looks whether the pool is stopping.
const IDLE: Duration = Duration::from_millis(100);

/// One search: the body as it arrived, parsed on the search thread.
pub(crate) struct Job {
    /// `(hash, time)` pairs, little-endian `u32`s.
    pub(crate) body: Bytes,
    pub(crate) max_times: Option<usize>,
    pub(crate) options: SearchOptions,
    pub(crate) deadline: Instant,
    pub(crate) reply: oneshot::Sender<Reply>,
}

/// A search thread's answer and how long the search took on it.
#[derive(Debug)]
pub(crate) struct Reply {
    pub(crate) answer: Answer,
    /// The search alone, without the wait in the queue; zero for a search
    /// that never started.
    pub(crate) took: Duration,
}

/// What a search thread answers.
#[derive(Debug)]
pub(crate) enum Answer {
    Done {
        candidates: Vec<Candidate>,
        /// The catalog that was searched, for the keys of the candidates.
        loaded: Arc<Loaded>,
    },
    Failed(SearchError),
    /// The deadline passed before a thread took the search.
    Expired,
    Panicked,
}

/// The queue's sending end and the threads behind it.
#[derive(Debug)]
pub(crate) struct Pool {
    queue: SyncSender<Job>,
    stopping: Arc<AtomicBool>,
    threads: Mutex<Vec<JoinHandle<()>>>,
    metrics: Arc<Metrics>,
}

impl Pool {
    pub(crate) fn start(
        threads: usize,
        queue: usize,
        scratch_limit: usize,
        current: &Arc<ArcSwap<Loaded>>,
        metrics: &Arc<Metrics>,
    ) -> std::io::Result<Self> {
        let (tx, rx) = sync_channel(queue);
        let rx = Arc::new(Mutex::new(rx));
        let stopping = Arc::new(AtomicBool::new(false));
        let mut handles = Vec::with_capacity(threads);
        for i in 0..threads {
            let worker = Worker {
                rx: rx.clone(),
                stopping: stopping.clone(),
                current: current.clone(),
                metrics: metrics.clone(),
                scratch_limit,
            };
            handles.push(
                std::thread::Builder::new()
                    .name(format!("search-{i}"))
                    .spawn(move || worker.run())?,
            );
        }
        Ok(Self {
            queue: tx,
            stopping,
            threads: Mutex::new(handles),
            metrics: metrics.clone(),
        })
    }

    /// Queue `job`; `false` when the queue is full or the pool stopped.
    pub(crate) fn submit(&self, job: Job) -> bool {
        self.metrics.queued.fetch_add(1, Relaxed);
        match self.queue.try_send(job) {
            Ok(()) => true,
            Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => {
                self.metrics.queued.fetch_sub(1, Relaxed);
                false
            }
        }
    }

    /// Stop the threads once the searches queued are done, and wait.
    pub(crate) fn stop(&self) {
        self.stopping.store(true, Relaxed);
        let handles =
            std::mem::take(&mut *self.threads.lock().unwrap_or_else(PoisonError::into_inner));
        for handle in handles {
            let _ = handle.join();
        }
    }
}

/// Search `catalog` for the rows of `body`: `(hash, time)` pairs, each two
/// little-endian `u32`s (the handler has let only whole pairs through; a
/// trailing part of one is ignored).
pub(crate) fn run_query(
    catalog: &hashtally::Catalog,
    body: &[u8],
    max_times: Option<usize>,
    options: &SearchOptions,
    scratch: &mut Scratch,
) -> Result<Vec<Candidate>, SearchError> {
    let (pairs, _) = body.as_chunks::<8>();
    let pairs = pairs.iter().map(|&[a, b, c, d, e, f, g, h]| {
        (
            u32::from_le_bytes([a, b, c, d]),
            u32::from_le_bytes([e, f, g, h]),
        )
    });
    let query = Query::from_pairs(pairs, max_times);
    catalog.search(&query, options, scratch)
}

struct Worker {
    rx: Arc<Mutex<Receiver<Job>>>,
    stopping: Arc<AtomicBool>,
    current: Arc<ArcSwap<Loaded>>,
    metrics: Arc<Metrics>,
    scratch_limit: usize,
}

impl Worker {
    fn run(self) {
        let mut scratch = Scratch::new();
        loop {
            let next = self
                .rx
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .recv_timeout(IDLE);
            let job = match next {
                Ok(job) => job,
                Err(RecvTimeoutError::Timeout) if !self.stopping.load(Relaxed) => continue,
                Err(_) => return,
            };
            self.metrics.queued.fetch_sub(1, Relaxed);
            let reply = self.search(
                &job.body,
                job.max_times,
                &job.options,
                job.deadline,
                &mut scratch,
            );
            // The request may have given up waiting; nothing to tell it then.
            let _ = job.reply.send(reply);
        }
    }

    fn search(
        &self,
        body: &Bytes,
        max_times: Option<usize>,
        options: &SearchOptions,
        deadline: Instant,
        scratch: &mut Scratch,
    ) -> Reply {
        if Instant::now() >= deadline {
            return Reply {
                answer: Answer::Expired,
                took: Duration::ZERO,
            };
        }
        // A strong handle: a reload waits for it before pruning the files.
        let loaded = self.current.load_full();
        let started = Instant::now();
        let searched = catch_unwind(AssertUnwindSafe(|| {
            run_query(&loaded.catalog, body, max_times, options, scratch)
        }));
        let took = started.elapsed();
        self.metrics.search.observe(took);
        let answer = match searched {
            Ok(Ok(candidates)) => Answer::Done {
                candidates,
                loaded: loaded.clone(),
            },
            Ok(Err(e)) => Answer::Failed(e),
            Err(_) => {
                *scratch = Scratch::new();
                Answer::Panicked
            }
        };
        // The counters are sized to the catalog and kept; anything past them
        // beyond the limit was grown by one large search and is given back.
        let counters = loaded.catalog.reference_count().saturating_mul(8);
        if scratch.heap_bytes() > counters.saturating_add(self.scratch_limit) {
            scratch.shrink_to_fit();
        }
        Reply { answer, took }
    }
}
