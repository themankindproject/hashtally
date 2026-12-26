//! Counters and latency histograms, rendered in the Prometheus text format.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

/// Upper bounds of the latency buckets, in seconds.
const BOUNDS: [f64; 14] = [
    0.000_25, 0.000_5, 0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
];

/// A latency histogram. Each starts on a cache line of its own: the threads
/// of the write path count into neighbours, and a line two of them write is
/// taken from one by the other at every count.
#[derive(Debug, Default)]
#[repr(align(64))]
pub(crate) struct Histogram {
    /// Observations per bucket, the last one past every bound.
    buckets: [AtomicU64; BOUNDS.len() + 1],
    sum_micros: AtomicU64,
}

impl Histogram {
    pub(crate) fn observe(&self, took: Duration) {
        let secs = took.as_secs_f64();
        let at = BOUNDS
            .iter()
            .position(|&b| secs <= b)
            .unwrap_or(BOUNDS.len());
        self.buckets[at].fetch_add(1, Relaxed);
        self.sum_micros
            .fetch_add(u64::try_from(took.as_micros()).unwrap_or(u64::MAX), Relaxed);
    }

    pub(crate) fn render(&self, out: &mut String, name: &str, help: &str) {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} histogram");
        let mut seen = 0;
        for (i, bound) in BOUNDS.iter().enumerate() {
            seen += self.buckets[i].load(Relaxed);
            let _ = writeln!(out, "{name}_bucket{{le=\"{bound}\"}} {seen}");
        }
        seen += self.buckets[BOUNDS.len()].load(Relaxed);
        let _ = writeln!(out, "{name}_bucket{{le=\"+Inf\"}} {seen}");
        let sum = self.sum_micros.load(Relaxed) as f64 / 1e6;
        let _ = writeln!(out, "{name}_sum {sum}\n{name}_count {seen}");
    }
}

/// How many size buckets a [`Sizes`] has before its last, which holds
/// whatever is past every bound.
const SIZE_BUCKETS: usize = 12;

/// A histogram of whole numbers, counts or bytes. The bounds start at
/// 2^FIRST and grow fourfold, so that a few buckets cover a count of
/// operations or a size in bytes, and a value's bucket takes no search to
/// find, only a `leading_zeros`. Aligned as [`Histogram`] is.
#[derive(Debug, Default)]
#[repr(align(64))]
pub(crate) struct Sizes<const FIRST: u32> {
    /// Observations per bucket, the last one past every bound.
    buckets: [AtomicU64; SIZE_BUCKETS + 1],
    sum: AtomicU64,
}

impl<const FIRST: u32> Sizes<FIRST> {
    pub(crate) fn observe(&self, value: u64) {
        const { assert!((FIRST as usize) + 2 * SIZE_BUCKETS < 64) };
        // `bits` is the exponent of the least power of two that holds `value`.
        // A bound's exponent is FIRST plus an even number, so the bucket is
        // the distance from FIRST, halved and rounded up.
        let bits = u64::BITS - value.saturating_sub(1).leading_zeros();
        let at = (bits.saturating_sub(FIRST) as usize)
            .div_ceil(2)
            .min(SIZE_BUCKETS);
        self.buckets[at].fetch_add(1, Relaxed);
        self.sum.fetch_add(value, Relaxed);
    }

    fn render(&self, out: &mut String, name: &str, help: &str) {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} histogram");
        let mut seen = 0;
        for (i, bucket) in self.buckets[..SIZE_BUCKETS].iter().enumerate() {
            seen += bucket.load(Relaxed);
            let bound = 1u64 << (FIRST + 2 * i as u32);
            let _ = writeln!(out, "{name}_bucket{{le=\"{bound}\"}} {seen}");
        }
        seen += self.buckets[SIZE_BUCKETS].load(Relaxed);
        let sum = self.sum.load(Relaxed);
        let _ = writeln!(
            out,
            "{name}_bucket{{le=\"+Inf\"}} {seen}\n{name}_sum {sum}\n{name}_count {seen}"
        );
    }
}

/// How a search request ended.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Outcome {
    /// Answered with candidates.
    Ok,
    /// Refused before it was queued: a body that is not pairs, or bad
    /// parameters.
    BadRequest,
    /// The search ran and returned an error (vote limits), or needed more
    /// memory than one search may have.
    Failed,
    /// The queue was full, the memory for searches was in use, or the node is
    /// not ready.
    Rejected,
    /// The deadline passed, in the queue or while waiting for the answer.
    Expired,
    /// The search panicked.
    Panicked,
}

const OUTCOMES: [(Outcome, &str); 6] = [
    (Outcome::Ok, "ok"),
    (Outcome::BadRequest, "bad_request"),
    (Outcome::Failed, "failed"),
    (Outcome::Rejected, "rejected"),
    (Outcome::Expired, "expired"),
    (Outcome::Panicked, "panicked"),
];

impl Outcome {
    /// The word for it in metrics and logs.
    pub(crate) fn label(self) -> &'static str {
        OUTCOMES[self as usize].1
    }
}

/// Everything the server counts.
#[derive(Debug, Default)]
pub(crate) struct Metrics {
    outcomes: [AtomicU64; OUTCOMES.len()],
    /// Arrival to answer, for every search request that was queued.
    pub(crate) request: Histogram,
    /// The search alone, on its thread.
    pub(crate) search: Histogram,
    /// Searches that carried `x-min-lsn` and found the node behind it, which
    /// waited for it.
    pub(crate) lsn_waits: AtomicU64,
    /// Of those, the ones whose deadline passed first.
    pub(crate) lsn_timeouts: AtomicU64,
    /// How long a search waited for the position it named, of the ones that
    /// had to (not of those that carried it and found it there).
    pub(crate) lsn_wait: Histogram,
    /// Searches queued and not yet taken by a thread.
    pub(crate) queued: AtomicUsize,
    /// Bytes the search threads hold of the memory for searches, beyond their
    /// counters (see `crate::pool`).
    pub(crate) search_memory: AtomicUsize,
    /// Searches refused for want of that memory: the node's, or what one
    /// search may have.
    pub(crate) memory_refusals: AtomicU64,
    /// Searches a thread did not run, or stopped, because their caller waited
    /// no longer.
    pub(crate) abandoned: AtomicU64,
    pub(crate) reloads: AtomicU64,
    pub(crate) reload_errors: AtomicU64,
    pub(crate) sync_errors: AtomicU64,
    /// Requests that were refused for want of room to read their bodies, before
    /// they were read (see `crate::serve`).
    pub(crate) busy: AtomicU64,
    /// What the write path does, on a node that writes.
    pub(crate) writes: WriteMetrics,
    /// What archiving the node's checkpoints does, on a node that has an archive.
    #[cfg(unix)]
    pub(crate) checkpoint_archive: crate::checkpoint_archive::Stats,
    /// What the collector of the archive does, on a node that has one.
    #[cfg(unix)]
    pub(crate) collector: crate::collector::Stats,
    /// How full the disks of a node that writes are, and whether it refuses
    /// writes for that.
    #[cfg(unix)]
    pub(crate) disk: std::sync::Arc<crate::disk::Disk>,
}

/// The write path's latencies and counts.
#[derive(Debug, Default)]
pub(crate) struct WriteMetrics {
    /// Write requests, by status code class: 2xx, 4xx, 5xx.
    pub(crate) answered: [AtomicU64; 3],
    /// Operations applied, by status: added, replaced, removed, ignored.
    pub(crate) operations: [AtomicU64; 4],
    /// Arrival to answer, for every write queued.
    pub(crate) request: Histogram,
    /// A batch queued, until the log thread takes it.
    pub(crate) queue: Histogram,
    /// A batch appended, until the log has it on disk, as the apply thread
    /// waits for it.
    pub(crate) sync: Histogram,
    /// One sync of the log (`fdatasync` of its files and, for a new segment,
    /// of its directory), on the sync thread.
    pub(crate) fdatasync: Histogram,
    /// Batches of the log that one sync covered: above one when writes
    /// arrived while the last sync ran.
    pub(crate) sync_batches: Sizes<0>,
    /// Bytes of records that one sync made durable.
    pub(crate) sync_bytes: Sizes<6>,
    /// Operations in each batch written, on the log thread.
    pub(crate) batch_operations: Sizes<0>,
    /// Bytes of each batch written, as the request sent them.
    pub(crate) batch_bytes: Sizes<6>,
    /// A batch on the apply thread, until it is applied: above zero when it
    /// was held back while a merge caught up with the segments.
    pub(crate) hold: Histogram,
    /// Applying a batch and publishing the catalog.
    pub(crate) apply: Histogram,
    /// Putting a merge's result in place, on the apply thread.
    pub(crate) install: Histogram,
    /// A merge on the merge thread.
    pub(crate) merge: Histogram,
    pub(crate) merges: AtomicU64,
    pub(crate) merge_errors: AtomicU64,
    /// Batches that waited for a merge to catch up with the segments.
    pub(crate) held: AtomicU64,
    /// Freezing the store for a checkpoint, on the apply thread: what a
    /// write waits for it.
    pub(crate) checkpoint_freeze: Histogram,
    /// Writing a checkpoint's files, on the checkpoint thread.
    pub(crate) checkpoint_write: Histogram,
    /// Finishing a checkpoint (the manifest's rename and a directory sync),
    /// on the apply thread: the other wait a write may have for it.
    pub(crate) checkpoint_finish: Histogram,
    /// Clearing what a checkpoint left and dropping the log it covers, on
    /// the checkpoint thread.
    pub(crate) purge: Histogram,
    pub(crate) checkpoints: AtomicU64,
    pub(crate) checkpoint_errors: AtomicU64,
    /// The log position of the last checkpoint finished; 0 for none.
    pub(crate) checkpoint_lsn: AtomicU64,
}

impl WriteMetrics {
    /// A sync of the log has returned: the log's observer, on the sync
    /// thread, which these few atomic adds do not hold up.
    #[cfg(unix)]
    fn synced(&self, report: &crate::wal::SyncReport) {
        self.fdatasync.observe(report.took);
        self.sync_batches.observe(report.batches as u64);
        self.sync_bytes.observe(report.bytes);
    }

    fn render(&self, out: &mut String) {
        out.push_str(
            "# HELP hashtally_writes_total Write requests by the class of their status.\n",
        );
        out.push_str("# TYPE hashtally_writes_total counter\n");
        for (class, n) in ["2xx", "4xx", "5xx"].iter().zip(&self.answered) {
            let n = n.load(Relaxed);
            let _ = writeln!(out, "hashtally_writes_total{{class=\"{class}\"}} {n}");
        }
        out.push_str("# HELP hashtally_operations_total Operations applied, by what they did.\n");
        out.push_str("# TYPE hashtally_operations_total counter\n");
        for (status, n) in ["added", "replaced", "removed", "ignored"]
            .iter()
            .zip(&self.operations)
        {
            let n = n.load(Relaxed);
            let _ = writeln!(out, "hashtally_operations_total{{status=\"{status}\"}} {n}");
        }
        let histograms = [
            (
                &self.request,
                "hashtally_write_seconds",
                "Write requests from arrival to answer.",
            ),
            (
                &self.queue,
                "hashtally_write_queue_seconds",
                "Batches waiting for the log thread.",
            ),
            (
                &self.sync,
                "hashtally_wal_sync_seconds",
                "Batches from their append to on disk.",
            ),
            (
                &self.hold,
                "hashtally_write_hold_seconds",
                "Batches held back while a merge catches up with the segments.",
            ),
            (
                &self.apply,
                "hashtally_apply_seconds",
                "Applying a batch and publishing the catalog.",
            ),
            (
                &self.install,
                "hashtally_merge_install_seconds",
                "Putting a merge's result in place.",
            ),
            (
                &self.merge,
                "hashtally_merge_seconds",
                "Merges on the merge thread.",
            ),
        ];
        for (histogram, name, help) in histograms {
            histogram.render(out, name, help);
        }
        for (name, help, value) in [
            (
                "hashtally_merges_total",
                "Merges run on the merge thread.",
                &self.merges,
            ),
            (
                "hashtally_merge_errors_total",
                "Merges that failed.",
                &self.merge_errors,
            ),
            (
                "hashtally_writes_held_total",
                "Write batches that waited for a merge to catch up with the segments.",
                &self.held,
            ),
        ] {
            let n = value.load(Relaxed);
            let _ = writeln!(
                out,
                "# HELP {name} {help}\n# TYPE {name} counter\n{name} {n}"
            );
        }
        self.render_log(out);
        self.render_checkpoints(out);
    }

    /// The log's and the batches' part of [`WriteMetrics::render`].
    fn render_log(&self, out: &mut String) {
        self.fdatasync.render(
            out,
            "hashtally_wal_fdatasync_seconds",
            "Syncs of the log, on the sync thread: the disk's part of a write.",
        );
        self.sync_batches.render(
            out,
            "hashtally_wal_sync_batches",
            "Batches of the log each sync covered.",
        );
        self.sync_bytes.render(
            out,
            "hashtally_wal_sync_bytes",
            "Bytes of records each sync made durable.",
        );
        self.batch_operations.render(
            out,
            "hashtally_write_batch_operations",
            "Operations in each batch written.",
        );
        self.batch_bytes.render(
            out,
            "hashtally_write_batch_bytes",
            "Bytes of each batch written, as sent.",
        );
    }

    /// The checkpoints' part of [`WriteMetrics::render`].
    fn render_checkpoints(&self, out: &mut String) {
        let histograms = [
            (
                &self.checkpoint_freeze,
                "hashtally_checkpoint_freeze_seconds",
                "Freezing the store for a checkpoint, on the apply thread.",
            ),
            (
                &self.checkpoint_write,
                "hashtally_checkpoint_write_seconds",
                "Writing a checkpoint's files, while writes go on.",
            ),
            (
                &self.checkpoint_finish,
                "hashtally_checkpoint_finish_seconds",
                "Finishing a checkpoint, on the apply thread.",
            ),
            (
                &self.purge,
                "hashtally_wal_purge_seconds",
                "Clearing what a checkpoint left and dropping the log it covers.",
            ),
        ];
        for (histogram, name, help) in histograms {
            histogram.render(out, name, help);
        }
        for (name, kind, help, value) in [
            (
                "hashtally_checkpoints_total",
                "counter",
                "Checkpoints of the store finished.",
                &self.checkpoints,
            ),
            (
                "hashtally_checkpoint_errors_total",
                "counter",
                "Checkpoints of the store that failed.",
                &self.checkpoint_errors,
            ),
            (
                "hashtally_checkpoint_lsn",
                "gauge",
                "The log position of the last checkpoint finished.",
                &self.checkpoint_lsn,
            ),
        ] {
            let n = value.load(Relaxed);
            let _ = writeln!(
                out,
                "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {n}"
            );
        }
    }
}

impl Metrics {
    /// What the log calls after each sync, for the sync thread to count it.
    #[cfg(unix)]
    pub(crate) fn sync_observer(self: &std::sync::Arc<Self>) -> crate::wal::SyncObserver {
        let metrics = self.clone();
        std::sync::Arc::new(move |report| metrics.writes.synced(report))
    }

    pub(crate) fn count(&self, outcome: Outcome) {
        self.outcomes[outcome as usize].fetch_add(1, Relaxed);
    }

    /// The text of `/metrics`, with the gauges of the catalog served.
    pub(crate) fn render(&self, gauges: &[(&str, &str, f64)]) -> String {
        let mut out = String::with_capacity(4096);
        out.push_str("# HELP hashtally_searches_total Search requests by how they ended.\n");
        out.push_str("# TYPE hashtally_searches_total counter\n");
        for (i, (_, label)) in OUTCOMES.iter().enumerate() {
            let n = self.outcomes[i].load(Relaxed);
            let _ = writeln!(out, "hashtally_searches_total{{outcome=\"{label}\"}} {n}");
        }
        self.request.render(
            &mut out,
            "hashtally_request_seconds",
            "Search requests from arrival to answer.",
        );
        self.search.render(
            &mut out,
            "hashtally_search_seconds",
            "Searches on their thread, without the wait in the queue.",
        );
        self.lsn_wait.render(
            &mut out,
            "hashtally_min_lsn_wait_seconds",
            "Searches with x-min-lsn that found the node behind it: how long they waited for it, or for their deadline.",
        );
        let counters = [
            (
                "hashtally_min_lsn_waits_total",
                "Searches with x-min-lsn that found the node behind it and waited.",
                &self.lsn_waits,
            ),
            (
                "hashtally_min_lsn_timeouts_total",
                "Of those, searches whose deadline passed before the node reached the position.",
                &self.lsn_timeouts,
            ),
            (
                "hashtally_requests_busy_total",
                "Requests with a body that were answered 503 at once, because the bodies being read held the room there is for them.",
                &self.busy,
            ),
            (
                "hashtally_search_memory_refusals_total",
                "Searches refused because the memory they needed was in use (503) or is more than one search may have (422).",
                &self.memory_refusals,
            ),
            (
                "hashtally_searches_abandoned_total",
                "Searches a thread did not run, or stopped, because their deadline had passed or their caller had gone.",
                &self.abandoned,
            ),
            (
                "hashtally_reloads_total",
                "Catalogs loaded and swapped in.",
                &self.reloads,
            ),
            (
                "hashtally_reload_errors_total",
                "Loads that failed; the catalog served stayed.",
                &self.reload_errors,
            ),
            (
                "hashtally_sync_errors_total",
                "Syncs from the source directory that failed.",
                &self.sync_errors,
            ),
        ];
        for (name, help, value) in counters {
            let n = value.load(Relaxed);
            let _ = writeln!(
                out,
                "# HELP {name} {help}\n# TYPE {name} counter\n{name} {n}"
            );
        }
        self.writes.render(&mut out);
        #[cfg(unix)]
        self.checkpoint_archive.render(&mut out);
        #[cfg(unix)]
        self.collector.render(&mut out);
        let queued = self.queued.load(Relaxed) as f64;
        let queue = (
            "hashtally_queued_searches",
            "Searches waiting for a thread.",
            queued,
        );
        let memory = (
            "hashtally_search_memory_bytes",
            "Bytes the search threads hold of the memory for searches.",
            self.search_memory.load(Relaxed) as f64,
        );
        for (name, help, value) in gauges.iter().copied().chain([queue, memory]) {
            let _ = writeln!(
                out,
                "# HELP {name} {help}\n# TYPE {name} gauge\n{name} {value}"
            );
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The `le` of the first bucket of `sizes`, as rendered, that holds an
    /// observation, and the sum and count lines.
    fn rendered<const FIRST: u32>(sizes: &Sizes<FIRST>) -> (String, String, String) {
        let mut out = String::new();
        sizes.render(&mut out, "x", "help");
        let first = out
            .lines()
            .find_map(|l| l.strip_prefix("x_bucket{le=\"")?.split_once("\"} 1"))
            .map(|(le, _)| le.to_owned())
            .expect("a bucket holds it");
        let line = |name: &str| {
            out.lines()
                .find_map(|l| l.strip_prefix(name))
                .expect("a line")
                .to_owned()
        };
        (first, line("x_sum "), line("x_count "))
    }

    /// The bound a value belongs under, by looking at every bound in turn.
    fn bound_of<const FIRST: u32>(value: u64) -> String {
        (0..SIZE_BUCKETS)
            .map(|i| 1u64 << (FIRST + 2 * i as u32))
            .find(|&bound| value <= bound)
            .map_or_else(|| "+Inf".to_owned(), |bound| bound.to_string())
    }

    #[test]
    fn a_size_lands_in_the_first_bucket_that_holds_it() {
        let mut values = vec![0, 1, 2, 3, 4, 5, 15, 16, 17, 63, 64, 65, 255, 256, 257];
        for shift in 0..40 {
            for delta in [-1i64, 0, 1] {
                values.push((1u64 << shift).saturating_add_signed(delta));
            }
        }
        values.extend([u64::MAX - 1, u64::MAX]);
        for value in values {
            let sizes = Sizes::<0>::default();
            sizes.observe(value);
            assert_eq!(rendered(&sizes).0, bound_of::<0>(value), "{value} from 1");
            let sizes = Sizes::<6>::default();
            sizes.observe(value);
            assert_eq!(rendered(&sizes).0, bound_of::<6>(value), "{value} from 64");
        }
    }

    #[test]
    fn sizes_render_cumulative_buckets_with_their_sum_and_count() {
        let sizes = Sizes::<0>::default();
        for value in [1, 3, 3, 40, 5_000_000] {
            sizes.observe(value);
        }
        let mut out = String::new();
        sizes.render(&mut out, "hashtally_x", "Things.");
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines[0], "# HELP hashtally_x Things.");
        assert_eq!(lines[1], "# TYPE hashtally_x histogram");
        assert_eq!(lines[2], "hashtally_x_bucket{le=\"1\"} 1");
        assert_eq!(lines[3], "hashtally_x_bucket{le=\"4\"} 3");
        assert_eq!(lines[4], "hashtally_x_bucket{le=\"16\"} 3");
        assert_eq!(lines[5], "hashtally_x_bucket{le=\"64\"} 4");
        assert_eq!(lines[13], "hashtally_x_bucket{le=\"4194304\"} 4");
        assert_eq!(lines[14], "hashtally_x_bucket{le=\"+Inf\"} 5");
        assert_eq!(lines[15], "hashtally_x_sum 5000047");
        assert_eq!(lines[16], "hashtally_x_count 5");
        assert_eq!(lines.len(), 17);
    }
}
