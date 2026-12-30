//! Counters and latency histograms, rendered in the Prometheus text format.

use std::fmt::{Display, Write as _};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use crate::preset::Presets;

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
        family(out, name, help, "histogram");
        self.series(out, name, "");
    }

    /// The lines of one series of the family `name`: `labels` is what stands in
    /// the braces beside `le`, as `preset="strict"`, or nothing.
    fn series(&self, out: &mut String, name: &str, labels: &str) {
        let mut seen = 0;
        for (i, bound) in BOUNDS.iter().enumerate() {
            seen += self.buckets[i].load(Relaxed);
            bucket(out, name, labels, bound, seen);
        }
        seen += self.buckets[BOUNDS.len()].load(Relaxed);
        bucket(out, name, labels, "+Inf", seen);
        let sum = self.sum_micros.load(Relaxed) as f64 / 1e6;
        total(out, name, labels, sum, seen);
    }
}

/// The `# HELP` and `# TYPE` lines that begin a family of series.
fn family(out: &mut String, name: &str, help: &str, kind: &str) {
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
}

/// The line of a bucket: `labels` come before `le` in the braces.
fn bucket(out: &mut String, name: &str, labels: &str, le: impl Display, seen: u64) {
    if labels.is_empty() {
        let _ = writeln!(out, "{name}_bucket{{le=\"{le}\"}} {seen}");
    } else {
        let _ = writeln!(out, "{name}_bucket{{{labels},le=\"{le}\"}} {seen}");
    }
}

/// The lines of a histogram's sum and count.
fn total(out: &mut String, name: &str, labels: &str, sum: impl Display, count: u64) {
    if labels.is_empty() {
        let _ = writeln!(out, "{name}_sum {sum}\n{name}_count {count}");
    } else {
        let _ = writeln!(
            out,
            "{name}_sum{{{labels}}} {sum}\n{name}_count{{{labels}}} {count}"
        );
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
        family(out, name, help, "histogram");
        self.series(out, name, "");
    }

    /// The lines of one series of a family, as [`Histogram::series`].
    fn series(&self, out: &mut String, name: &str, labels: &str) {
        let mut seen = 0;
        for (i, count) in self.buckets[..SIZE_BUCKETS].iter().enumerate() {
            seen += count.load(Relaxed);
            let bound = 1u64 << (FIRST + 2 * i as u32);
            bucket(out, name, labels, bound, seen);
        }
        seen += self.buckets[SIZE_BUCKETS].load(Relaxed);
        bucket(out, name, labels, "+Inf", seen);
        total(out, name, labels, self.sum.load(Relaxed), seen);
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

/// What the searches that ran with one preset count.
#[derive(Debug)]
pub(crate) struct PresetMetrics {
    /// The label of its series: `preset="strict"`.
    labels: Box<str>,
    /// The preset's p99 target for a request, arrival to answer.
    target: Option<Duration>,
    /// Requests that took longer than the target: a p99 over the target is
    /// more than one in a hundred of these, which needs no interpolation
    /// between the buckets of the histogram to tell.
    over_target: AtomicU64,
    /// Arrival to answer, for every search request that was queued.
    request: Histogram,
    /// The search alone, on its thread.
    search: Histogram,
    /// Rows of the query, of every search that ran.
    rows: Sizes<4>,
    /// Candidates a search found, of every search that found some or none.
    candidates: Sizes<0>,
    /// The most bytes a search held for the votes of its survivors, which is
    /// what the work of its counting pass leaves to be done: 8 bytes a vote.
    vote_bytes: Sizes<10>,
}

impl PresetMetrics {
    fn new(name: &str, target: Option<Duration>) -> Self {
        Self {
            labels: format!("preset=\"{name}\"").into(),
            target,
            over_target: AtomicU64::new(0),
            request: Histogram::default(),
            search: Histogram::default(),
            rows: Sizes::default(),
            candidates: Sizes::default(),
            vote_bytes: Sizes::default(),
        }
    }

    /// A search request is answered, or given up: its time from arrival.
    pub(crate) fn answered(&self, took: Duration) {
        self.request.observe(took);
        if self.target.is_some_and(|target| took > target) {
            self.over_target.fetch_add(1, Relaxed);
        }
    }

    /// A search ran on its thread: how long it took, the rows of its query, the
    /// bytes it held for its votes at the most, and the candidates it found
    /// (none counted for one that failed).
    pub(crate) fn searched(
        &self,
        took: Duration,
        rows: usize,
        vote_bytes: usize,
        candidates: Option<usize>,
    ) {
        self.search.observe(took);
        self.rows.observe(rows as u64);
        self.vote_bytes.observe(vote_bytes as u64);
        if let Some(found) = candidates {
            self.candidates.observe(found as u64);
        }
    }
}

/// The presets' counts, in the order of the presets.
#[derive(Debug)]
pub(crate) struct PresetSet(Box<[PresetMetrics]>);

impl Default for PresetSet {
    /// One preset, the default one, with no target.
    fn default() -> Self {
        Self::new(&Presets::default())
    }
}

impl PresetSet {
    fn new(presets: &Presets) -> Self {
        Self(
            presets
                .iter()
                .map(|(name, preset)| PresetMetrics::new(name, preset.target))
                .collect(),
        )
    }

    /// The counts of the preset at `index` of the configuration's.
    pub(crate) fn get(&self, index: usize) -> &PresetMetrics {
        self.0.get(index).unwrap_or(&self.0[0])
    }

    /// One family of histograms, with a series for each preset.
    fn histograms(
        &self,
        out: &mut String,
        (name, help): (&str, &str),
        series: impl Fn(&PresetMetrics, &mut String, &str),
    ) {
        family(out, name, help, "histogram");
        for preset in &self.0 {
            series(preset, out, name);
        }
    }

    fn render(&self, out: &mut String) {
        self.histograms(
            out,
            (
                "hashtally_request_seconds",
                "Search requests from arrival to answer, by preset.",
            ),
            |p, out, name| p.request.series(out, name, &p.labels),
        );
        self.histograms(
            out,
            (
                "hashtally_search_seconds",
                "Searches on their thread, without the wait in the queue, by preset.",
            ),
            |p, out, name| p.search.series(out, name, &p.labels),
        );
        self.histograms(
            out,
            (
                "hashtally_search_query_rows",
                "Rows of the query of each search that ran, by preset.",
            ),
            |p, out, name| p.rows.series(out, name, &p.labels),
        );
        self.histograms(
            out,
            (
                "hashtally_search_candidates",
                "Candidates found by each search that ran to its end, by preset.",
            ),
            |p, out, name| p.candidates.series(out, name, &p.labels),
        );
        self.histograms(
            out,
            (
                "hashtally_search_vote_bytes",
                "The most bytes each search held for the votes of its survivors, by preset: 8 a vote, so the work of the counting pass that is left to do.",
            ),
            |p, out, name| p.vote_bytes.series(out, name, &p.labels),
        );
        let targeted = || self.0.iter().filter_map(|p| Some((p, p.target?)));
        if targeted().next().is_none() {
            return;
        }
        family(
            out,
            "hashtally_search_target_seconds",
            "The p99 a preset's searches are to have, arrival to answer, as the configuration says.",
            "gauge",
        );
        for (preset, target) in targeted() {
            let _ = writeln!(
                out,
                "hashtally_search_target_seconds{{{}}} {}",
                preset.labels,
                target.as_secs_f64()
            );
        }
        family(
            out,
            "hashtally_search_over_target_total",
            "Search requests that took longer than their preset's target: more than one in a hundred is a p99 over it.",
            "counter",
        );
        for (preset, _) in targeted() {
            let _ = writeln!(
                out,
                "hashtally_search_over_target_total{{{}}} {}",
                preset.labels,
                preset.over_target.load(Relaxed)
            );
        }
    }
}

/// Everything the server counts.
#[derive(Debug, Default)]
pub(crate) struct Metrics {
    outcomes: [AtomicU64; OUTCOMES.len()],
    /// What each preset's searches count.
    presets: PresetSet,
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
    /// When its certificates end.
    pub(crate) certificates: Certificates,
    /// The size of the text of the last scrape.
    rendered: AtomicUsize,
    /// What the write path does, on a node that writes.
    pub(crate) writes: WriteMetrics,
    /// What archiving the node's checkpoints does, on a node that has an archive.
    #[cfg(unix)]
    pub(crate) checkpoint_archive: crate::checkpoint_archive::Stats,
    /// What the archive says of the last restore drill, on a node that has one.
    #[cfg(unix)]
    pub(crate) drill: crate::drill::watch::Stats,
    /// What the collector of the archive does, on a node that has one.
    #[cfg(unix)]
    pub(crate) collector: crate::collector::Stats,
    /// What a node that writes has room on, and whether it refuses writes for
    /// want of it.
    #[cfg(unix)]
    pub(crate) room: crate::room::Room,
}

/// When the certificates the node uses end, in Unix seconds; 0 for one it does
/// not have.
#[derive(Debug, Default)]
pub(crate) struct Certificates {
    /// The client port's, the one callers are shown.
    pub(crate) client: AtomicU64,
    /// The peer port's, which the group's nodes are shown.
    pub(crate) peer: AtomicU64,
    /// The group's authority, which the node trusts: the first of its
    /// certificates to end, when the file holds several.
    pub(crate) peer_ca: AtomicU64,
}

impl Certificates {
    fn render(&self, out: &mut String) {
        let name = "hashtally_tls_certificate_not_after_timestamp_seconds";
        let ends = [
            ("client", &self.client),
            ("peer", &self.peer),
            ("peer_ca", &self.peer_ca),
        ]
        .map(|(which, at)| (which, at.load(Relaxed)));
        if ends.iter().all(|&(_, at)| at == 0) {
            return;
        }
        family(
            out,
            name,
            "When each certificate the node uses ends: the client port's, the peer port's and the group's authority's; the node reports no certificate it does not have.",
            "gauge",
        );
        for (which, at) in ends.into_iter().filter(|&(_, at)| at > 0) {
            let _ = writeln!(out, "{name}{{certificate=\"{which}\"}} {at}");
        }
    }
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
    /// The counts of a node whose searches run with `presets`.
    pub(crate) fn new(presets: &Presets) -> Self {
        Self {
            presets: PresetSet::new(presets),
            ..Self::default()
        }
    }

    /// What the searches of the preset at `index` of the configuration count.
    pub(crate) fn preset(&self, index: usize) -> &PresetMetrics {
        self.presets.get(index)
    }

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
        // The last scrape's size, and room for what grew since: one allocation in
        // the steady state, where doubling from 4 KiB took a few.
        let mut out = String::with_capacity(self.rendered.load(Relaxed).max(4096) + 512);
        out.push_str("# HELP hashtally_searches_total Search requests by how they ended.\n");
        out.push_str("# TYPE hashtally_searches_total counter\n");
        for (i, (_, label)) in OUTCOMES.iter().enumerate() {
            let n = self.outcomes[i].load(Relaxed);
            let _ = writeln!(out, "hashtally_searches_total{{outcome=\"{label}\"}} {n}");
        }
        self.presets.render(&mut out);
        self.certificates.render(&mut out);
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
        #[cfg(unix)]
        self.drill.render(&mut out);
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
        self.rendered.store(out.len(), Relaxed);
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

    fn presets(text: &str) -> Presets {
        Presets::from_settings(&toml::from_str(text).expect("settings")).expect("presets")
    }

    /// Searches are counted for the preset they ran with, each preset with its
    /// own series of every family, and a request over its preset's target is
    /// counted beside it: the target is what the alert compares with.
    #[test]
    fn searches_are_counted_by_preset_and_over_their_target() {
        let presets = presets("[strict]\ntarget_ms = 50\n[loose]\ntarget_ms = 250\n");
        let metrics = Metrics::new(&presets);
        let (strict, loose) = (
            presets.index_of("strict").unwrap(),
            presets.index_of("loose").unwrap(),
        );
        let ms = Duration::from_millis;
        for took in [20, 49, 51, 400] {
            metrics.preset(strict).answered(ms(took));
        }
        for took in [60, 249, 251] {
            metrics.preset(loose).answered(ms(took));
        }
        metrics
            .preset(strict)
            .searched(ms(3), 1_000, 4_096, Some(7));
        metrics.preset(strict).searched(ms(4), 20_000, 0, None);
        let text = metrics.render(&[]);
        let line = |want: &str| {
            assert!(
                text.lines().any(|l| l == want),
                "{want:?} is not in\n{text}"
            );
        };
        line("hashtally_search_target_seconds{preset=\"strict\"} 0.05");
        line("hashtally_search_target_seconds{preset=\"loose\"} 0.25");
        line("hashtally_search_over_target_total{preset=\"strict\"} 2");
        line("hashtally_search_over_target_total{preset=\"loose\"} 1");
        // The default preset has no target and so no such series.
        assert!(
            !text.contains("target_seconds{preset=\"default\"}"),
            "{text}"
        );
        line("hashtally_request_seconds_bucket{preset=\"strict\",le=\"0.05\"} 2");
        line("hashtally_request_seconds_bucket{preset=\"strict\",le=\"+Inf\"} 4");
        line("hashtally_request_seconds_count{preset=\"strict\"} 4");
        line("hashtally_request_seconds_bucket{preset=\"loose\",le=\"0.25\"} 2");
        line("hashtally_request_seconds_count{preset=\"default\"} 0");
        line("hashtally_search_seconds_count{preset=\"strict\"} 2");
        line("hashtally_search_query_rows_count{preset=\"strict\"} 2");
        line("hashtally_search_query_rows_sum{preset=\"strict\"} 21000");
        line("hashtally_search_candidates_count{preset=\"strict\"} 1");
        line("hashtally_search_candidates_sum{preset=\"strict\"} 7");
        line("hashtally_search_vote_bytes_count{preset=\"strict\"} 2");
        // One # TYPE for each family, not one for each preset.
        for family in ["hashtally_request_seconds", "hashtally_search_vote_bytes"] {
            let declared = format!("# TYPE {family} histogram");
            assert_eq!(text.matches(&declared).count(), 1, "{family}");
        }
    }

    /// A node with no preset that has a target says nothing of targets, and one
    /// that has no certificates says nothing of them.
    /// The text of a scrape is made in the room the last one took.
    #[test]
    fn a_scrape_is_made_in_the_room_the_last_one_took() {
        let metrics = Metrics::new(&presets("[strict]\ntarget_ms = 50\n[loose]\n"));
        let first = metrics.render(&[]);
        assert!(first.capacity() >= first.len());
        let second = metrics.render(&[]);
        assert_eq!(second.len(), first.len());
        assert!(
            second.capacity() <= first.len() + 512,
            "{} for {}",
            second.capacity(),
            first.len()
        );
    }

    /// What the counters of a search cost it, in nanoseconds: the two
    /// histograms the node counted with before, against all it counts now, on one
    /// thread and on eight that count into the same preset. A measurement, not a
    /// check:
    /// `cargo test --release --lib the_counters_of_a_search -- --ignored --nocapture`.
    #[test]
    #[ignore = "a measurement, not a check"]
    fn the_counters_of_a_search_cost() {
        use std::hint::black_box;
        use std::time::Instant;

        const ROUNDS: u64 = 2_000_000;
        let presets = presets("[strict]\ntarget_ms = 50\n");
        let metrics = Metrics::new(&presets);
        let strict = metrics.preset(presets.index_of("strict").unwrap());
        // What a search looks like to the counters: a time that moves over the
        // buckets, a query of some hundreds of rows, a few candidates.
        let search = |i: u64| {
            let micros = 300 + (i.wrapping_mul(2_654_435_761) % 40_000);
            (
                Duration::from_micros(micros),
                200 + (i % 900) as usize,
                ((i % 64) * 4096) as usize,
                (i % 50) as usize,
            )
        };
        let (request, ran) = (Histogram::default(), Histogram::default());
        let time = |threads: u64, work: &(dyn Fn(u64) + Sync)| -> f64 {
            (0..5)
                .map(|_| {
                    let started = Instant::now();
                    std::thread::scope(|scope| {
                        for _ in 0..threads {
                            scope.spawn(|| (0..ROUNDS).for_each(work));
                        }
                    });
                    started.elapsed().as_secs_f64() * 1e9 / ROUNDS as f64
                })
                .fold(f64::MAX, f64::min)
        };
        let nothing = |i: u64| {
            black_box(search(i));
        };
        let before = |i: u64| {
            let (took, ..) = search(i);
            request.observe(took);
            ran.observe(took);
        };
        let now = |i: u64| {
            let (took, rows, vote_bytes, found) = search(i);
            strict.answered(took);
            strict.searched(took, rows, vote_bytes, Some(found));
        };
        for threads in [1, 8] {
            let floor = time(threads, &nothing);
            let (old, new) = (time(threads, &before) - floor, time(threads, &now) - floor);
            println!(
                "{threads} thread(s) counting into the same preset: {old:.1} ns a search before, {new:.1} ns now"
            );
        }
    }

    #[test]
    fn what_a_node_does_not_have_is_not_rendered() {
        let text = Metrics::default().render(&[]);
        assert!(!text.contains("search_target_seconds"), "{text}");
        assert!(!text.contains("search_over_target_total"), "{text}");
        assert!(!text.contains("certificate_not_after"), "{text}");
        assert!(text.contains("hashtally_request_seconds_count{preset=\"default\"} 0\n"));
        let metrics = Metrics::default();
        metrics.certificates.client.store(1_900_000_000, Relaxed);
        metrics.certificates.peer_ca.store(2_000_000_000, Relaxed);
        let text = metrics.render(&[]);
        assert!(
            text.contains("hashtally_tls_certificate_not_after_timestamp_seconds{certificate=\"client\"} 1900000000\n"),
            "{text}"
        );
        assert!(
            text.contains("{certificate=\"peer_ca\"} 2000000000\n"),
            "{text}"
        );
        assert!(!text.contains("certificate=\"peer\""), "{text}");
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
