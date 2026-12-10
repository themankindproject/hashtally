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
