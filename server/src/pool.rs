//! The threads that run searches, each with a scratch of its own, fed by a
//! bounded queue: a full queue refuses a search at once instead of letting
//! the wait grow.
//!
//! What a search holds follows from its survivors, which nobody knows before
//! its postings are counted: next to nothing for a clip at a usual floor, and
//! gigabytes for a large body at a low one. The threads therefore share one
//! [`Budget`], and a search asks it before its buffers grow
//! (`Catalog::search_within`): a node full of large searches refuses the next
//! one instead of being killed for its memory.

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
    /// The preset it runs with, by its place among the configuration's, for
    /// the metrics.
    pub(crate) preset: usize,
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
    /// The deadline passed, or the caller went, before the search was done.
    Expired,
    /// The searches under way hold the memory this one asked for.
    Busy,
    /// The search asked for more memory than one search may have.
    TooLarge {
        bytes: usize,
        most: usize,
    },
    Panicked,
}

/// The memory the searches of a node may hold together, and what they hold,
/// which is the gauge `Metrics::search_memory`.
#[derive(Debug)]
struct Budget {
    total: usize,
    /// What a thread keeps between searches, at most. The threads together
    /// keep half of the budget at most, so an idle node has room for a search.
    keep: usize,
    /// The most one search may have, whatever is free: what is left when
    /// every other thread keeps all it may. So a search over it is refused
    /// every time, and one within it only for what searches under way hold.
    most: usize,
    metrics: Arc<Metrics>,
}

impl Budget {
    fn new(total: usize, threads: usize, scratch_limit: usize, metrics: Arc<Metrics>) -> Self {
        let threads = threads.max(1);
        let keep = scratch_limit.min(total / 2 / threads);
        Self {
            total,
            keep,
            most: total - keep * (threads - 1),
            metrics,
        }
    }
}

/// What one search thread holds of the budget, given back when it ends.
struct Share {
    budget: Arc<Budget>,
    held: usize,
}

impl Share {
    /// Hold `bytes` in all, if one search may and the budget has what that is
    /// more than now.
    fn grow_to(&mut self, bytes: usize) -> bool {
        let budget = &*self.budget;
        if bytes > budget.most {
            return false;
        }
        let Some(more) = bytes.checked_sub(self.held) else {
            return true;
        };
        let memory = &budget.metrics.search_memory;
        let mut used = memory.load(Relaxed);
        loop {
            let Some(next) = used.checked_add(more).filter(|&n| n <= budget.total) else {
                return false;
            };
            match memory.compare_exchange_weak(used, next, Relaxed, Relaxed) {
                Ok(_) => break,
                Err(now) => used = now,
            }
        }
        self.held = bytes;
        true
    }

    /// Hold what the scratch is found to hold after a search: less than the
    /// search was let have, or a little that it did not ask for.
    fn settle(&mut self, bytes: usize) {
        let used = &self.budget.metrics.search_memory;
        if bytes > self.held {
            used.fetch_add(bytes - self.held, Relaxed);
        } else {
            used.fetch_sub(self.held - bytes, Relaxed);
        }
        self.held = bytes;
    }
}

impl Drop for Share {
    fn drop(&mut self) {
        self.settle(0);
    }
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
        search_memory: usize,
        scratch_limit: usize,
        current: &Arc<ArcSwap<Loaded>>,
        metrics: &Arc<Metrics>,
    ) -> std::io::Result<Self> {
        let (tx, rx) = sync_channel(queue);
        let rx = Arc::new(Mutex::new(rx));
        let stopping = Arc::new(AtomicBool::new(false));
        let budget = Arc::new(Budget::new(
            search_memory,
            threads,
            scratch_limit,
            metrics.clone(),
        ));
        let mut handles = Vec::with_capacity(threads);
        for i in 0..threads {
            let worker = Worker {
                rx: rx.clone(),
                stopping: stopping.clone(),
                current: current.clone(),
                metrics: metrics.clone(),
                share: Share {
                    budget: budget.clone(),
                    held: 0,
                },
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
/// trailing part of one is ignored). `allow` is asked before the buffers of
/// `scratch` grow, as `Catalog::search_within` says.
pub(crate) fn run_query(
    catalog: &hashtally::Catalog,
    body: &[u8],
    max_times: Option<usize>,
    options: &SearchOptions,
    scratch: &mut Scratch,
    allow: impl FnMut(usize) -> bool,
) -> Result<Vec<Candidate>, SearchError> {
    let (pairs, _) = body.as_chunks::<8>();
    let pairs = pairs.iter().map(|&[a, b, c, d, e, f, g, h]| {
        (
            u32::from_le_bytes([a, b, c, d]),
            u32::from_le_bytes([e, f, g, h]),
        )
    });
    let query = Query::from_pairs(pairs, max_times);
    catalog.search_within(&query, options, scratch, allow)
}

struct Worker {
    rx: Arc<Mutex<Receiver<Job>>>,
    stopping: Arc<AtomicBool>,
    current: Arc<ArcSwap<Loaded>>,
    metrics: Arc<Metrics>,
    share: Share,
}

impl Worker {
    fn run(mut self) {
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
            let reply = self.search(&job, &mut scratch);
            if matches!(reply.answer, Answer::Expired) {
                self.metrics.abandoned.fetch_add(1, Relaxed);
            }
            // The request may have given up waiting; nothing to tell it then.
            let _ = job.reply.send(reply);
        }
    }

    fn search(&mut self, job: &Job, scratch: &mut Scratch) -> Reply {
        // A caller that waits no longer has dropped its end: at its deadline,
        // or as its connection closed.
        let given_up = || job.reply.is_closed() || Instant::now() >= job.deadline;
        if given_up() {
            return Reply {
                answer: Answer::Expired,
                took: Duration::ZERO,
            };
        }
        // A strong handle: a reload waits for it before pruning the files.
        let loaded = self.current.load_full();
        let started = Instant::now();
        let share = &mut self.share;
        let mut late = false;
        // The most the search asked to hold for its votes.
        let mut asked = 0;
        let searched = catch_unwind(AssertUnwindSafe(|| {
            run_query(
                &loaded.catalog,
                &job.body,
                job.max_times,
                &job.options,
                scratch,
                |bytes| {
                    late = given_up();
                    asked = asked.max(bytes);
                    !late && share.grow_to(bytes)
                },
            )
        }));
        let took = started.elapsed();
        self.metrics.preset(job.preset).searched(
            took,
            job.body.len() / 8,
            asked,
            match &searched {
                Ok(Ok(candidates)) => Some(candidates.len()),
                _ => None,
            },
        );
        let answer = match searched {
            Ok(Ok(candidates)) => Answer::Done {
                candidates,
                loaded: loaded.clone(),
            },
            Ok(Err(SearchError::Refused { .. })) if late => Answer::Expired,
            Ok(Err(SearchError::Refused { bytes })) => {
                self.metrics.memory_refusals.fetch_add(1, Relaxed);
                let most = self.share.budget.most;
                if bytes > most {
                    Answer::TooLarge { bytes, most }
                } else {
                    Answer::Busy
                }
            }
            Ok(Err(e)) => Answer::Failed(e),
            Err(_) => {
                *scratch = Scratch::new();
                Answer::Panicked
            }
        };
        // The counters are sized to the catalog and kept; anything past them
        // beyond the limit was grown by one large search and is given back.
        let counters = loaded.catalog.reference_count().saturating_mul(8);
        let mut grown = scratch.heap_bytes().saturating_sub(counters);
        if grown > self.share.budget.keep {
            scratch.shrink_to_fit();
            grown = scratch.heap_bytes().saturating_sub(counters);
        }
        self.share.settle(grown);
        Reply { answer, took }
    }
}

#[cfg(test)]
mod tests {
    use hashtally::{Catalog, Posting, Segment};

    use super::*;
    use crate::refs::Refs;

    /// References that all hold the same few hashes, so that a query of those
    /// has every one of them as a survivor.
    const REFS: u32 = 3_000;
    const HASHES: u32 = 40;

    fn pool(threads: usize, search_memory: usize) -> (Pool, Arc<Metrics>) {
        let rows = (0..REFS).flat_map(|r| (0..HASHES).map(move |h| Posting::new(h, r, h + r % 7)));
        let catalog = Catalog::from_segment(Segment::from_postings(rows.collect()));
        let loaded = Loaded::published(catalog, Arc::new(Refs::new()), None, 1, 1);
        let current = Arc::new(ArcSwap::from_pointee(loaded));
        let metrics = Arc::new(Metrics::default());
        let pool =
            Pool::start(threads, 64, search_memory, 256 << 20, &current, &metrics).expect("a pool");
        (pool, metrics)
    }

    /// Queue a search that every reference survives.
    fn search(pool: &Pool) -> oneshot::Receiver<Reply> {
        let body: Vec<u8> = (0..HASHES)
            .flat_map(|h| [h.to_le_bytes(), h.to_le_bytes()].concat())
            .collect();
        let (reply, answer) = oneshot::channel();
        let mut options = SearchOptions::default();
        options.min_total_votes = 2;
        assert!(pool.submit(Job {
            body: body.into(),
            max_times: None,
            options,
            deadline: Instant::now() + Duration::from_secs(60),
            preset: 0,
            reply,
        }));
        answer
    }

    fn answer(pool: &Pool) -> Answer {
        search(pool).blocking_recv().expect("a reply").answer
    }

    /// The bytes a search of [`search`] asks for at the most.
    fn asked() -> usize {
        let (pool, _) = pool(1, 1);
        let Answer::TooLarge {
            bytes: mut asked, ..
        } = answer(&pool)
        else {
            panic!("a byte is not enough");
        };
        pool.stop();
        loop {
            let (pool, _) = self::pool(1, asked);
            let answer = answer(&pool);
            pool.stop();
            match answer {
                Answer::TooLarge { bytes, most } => {
                    assert!(bytes > most && most == asked, "{bytes} of {most}");
                    asked = bytes;
                }
                Answer::Done { candidates, .. } => {
                    assert_eq!(candidates.len(), REFS as usize);
                    return asked;
                }
                other => panic!("{other:?}"),
            }
        }
    }

    #[test]
    fn a_search_is_refused_for_the_memory_others_hold_and_only_while_they_do() {
        let asked = asked();
        assert!(asked > 1 << 20, "{asked} bytes are no large search");
        let total = 2 * asked;
        let (pool, metrics) = pool(1, total);
        // Another search holds all but a little less than this one needs.
        let others = total - asked + 1;
        metrics.search_memory.fetch_add(others, Relaxed);
        assert!(matches!(answer(&pool), Answer::Busy));
        assert_eq!(metrics.memory_refusals.load(Relaxed), 1);
        metrics.search_memory.fetch_sub(1, Relaxed);
        assert!(matches!(answer(&pool), Answer::Done { .. }));
        assert_eq!(metrics.memory_refusals.load(Relaxed), 1);
        metrics.search_memory.fetch_sub(others - 1, Relaxed);
        pool.stop();
        assert_eq!(metrics.search_memory.load(Relaxed), 0, "all is given back");
    }

    #[test]
    fn what_idle_threads_keep_leaves_room_for_a_search() {
        let threads = 4;
        // The least that lets one search through beside three idle threads.
        let total = 2 * asked();
        let (pool, metrics) = pool(threads, total);
        for round in 0..5 * threads {
            assert!(matches!(answer(&pool), Answer::Done { .. }), "{round}");
            let kept = metrics.search_memory.load(Relaxed);
            assert!(kept <= total / 2, "round {round}: {kept} of {total} kept");
        }
        // As many at once as there are threads: answered or refused, never
        // anything else, and the node has it all back.
        for _ in 0..20 {
            let all: Vec<_> = (0..threads).map(|_| search(&pool)).collect();
            for answer in all {
                let answer = answer.blocking_recv().expect("a reply").answer;
                assert!(
                    matches!(answer, Answer::Done { .. } | Answer::Busy),
                    "{answer:?}"
                );
            }
        }
        pool.stop();
        assert_eq!(metrics.search_memory.load(Relaxed), 0);
    }

    #[test]
    fn a_search_whose_caller_has_gone_is_not_run() {
        let (pool, metrics) = pool(1, 1 << 30);
        // One that keeps the thread as the next one is queued and dropped.
        let first = search(&pool);
        drop(search(&pool));
        assert!(matches!(
            first.blocking_recv().expect("a reply").answer,
            Answer::Done { .. }
        ));
        assert!(matches!(answer(&pool), Answer::Done { .. }));
        pool.stop();
        assert_eq!(metrics.abandoned.load(Relaxed), 1);
    }
}
