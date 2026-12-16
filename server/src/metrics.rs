//! Counters and latency histograms, rendered in the Prometheus text format.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

/// Upper bounds of the latency buckets, in seconds.
const BOUNDS: [f64; 14] = [
    0.000_25, 0.000_5, 0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
];

/// A latency histogram.
#[derive(Debug, Default)]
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

    fn render(&self, out: &mut String, name: &str, help: &str) {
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

/// How a search request ended.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Outcome {
    /// Answered with candidates.
    Ok,
    /// Refused before it was queued: a body that is not pairs, or bad
    /// parameters.
    BadRequest,
    /// The search ran and returned an error (vote limits).
    Failed,
    /// The queue was full, or the node is not ready.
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
    /// Searches queued and not yet taken by a thread.
    pub(crate) queued: AtomicUsize,
    pub(crate) reloads: AtomicU64,
    pub(crate) reload_errors: AtomicU64,
    pub(crate) sync_errors: AtomicU64,
    /// What the write path does, on a node that writes.
    pub(crate) writes: WriteMetrics,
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
        self.render_checkpoints(out);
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
        let counters = [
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
        let queued = self.queued.load(Relaxed) as f64;
        let queue = (
            "hashtally_queued_searches",
            "Searches waiting for a thread.",
            queued,
        );
        for (name, help, value) in gauges.iter().copied().chain([queue]) {
            let _ = writeln!(
                out,
                "# HELP {name} {help}\n# TYPE {name} gauge\n{name} {value}"
            );
        }
        out
    }
}
