//! The collector in the node: which node collects, when, and what it counts.
//!
//! What a pass deletes, and why it is safe, is
//! [`archive::collect`](crate::archive::collect); what is kept is
//! [`archive::retention`](crate::archive::retention). This module decides who runs
//! a pass and how often.
//!
//! # Who collects
//!
//! **The leader**: a node that leads its own log (a node with no group, or a
//! group of one) or the leader of a group, the node that also ships the log (see
//! [`archiver`](crate::archiver)). Nothing is elected for it and nothing is
//! written: the group's own election says who leads, and each node asks itself.
//! A group with no leader collects nothing, which costs bytes until it has one.
//!
//! The leader and not a follower, though the follower archives the checkpoints,
//! because nothing else is needed to say *which*: a follower would be chosen by
//! rank and by the archive's clock as the uploader is, and the leader has the
//! one thing the others lack, that there is exactly one of it in steady state.
//! What the collector asks of the node is little: a thread at the lowest priority
//! (as the checkpoint uploader's), a listing of the archive an hour, and requests
//! of its own that are not paced.
//!
//! For a while after a leader change two nodes may both think they lead, the old
//! leader until it hears of the new term, and each collects. That is allowed to
//! happen: see [`archive::collect`](crate::archive::collect). A node checks that
//! it still leads between batches of deletions, and stops when it does not.
//!
//! Every node of a group needs the same retention options: the leader of the
//! day's decide.
//!
//! # When
//!
//! Once an hour (`--archive-collect-ms`), the first a tenth of that after the node
//! came to lead (6 minutes), so that a node that is only passing through
//! leadership does not collect. A failed pass is tried again after 30 s, 60 s and
//! so on, at most one interval. A pass that stops because the node stopped
//! leading is not tried again.
//!
//! # What it needs of the archive
//!
//! Besides what the log archiver and the checkpoint uploader do, the collector
//! deletes (`s3:DeleteObject` on `checkpoints/` and `log/` and `collector/`) and
//! writes `collector/clock`.

use std::fs;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::watch;

use crate::archive::checkpoints;
use crate::archive::collect::{Collector, Report, Skipped};
use crate::archive::retention::Policy;
use crate::archive::{AnyArchive, Archive};
use crate::archiver::Lead;
use crate::config::{Config, Source};
use crate::log::{Log, chain};
use crate::metrics::Metrics;

/// The directory, in the store's, where the collector keeps what it downloads.
pub(crate) const WORK: &str = "archive-collect";

/// The first wait after a failed pass; each is twice the last, to the interval.
const BACKOFF: Duration = Duration::from_secs(30);

/// How the collector runs.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Settings {
    /// What is kept.
    pub(crate) policy: Policy,
    /// The time between passes.
    pub(crate) every: Duration,
}

impl Settings {
    /// How long after a node came to lead its first pass is.
    fn first(&self) -> Duration {
        (self.every / 10).max(Duration::from_millis(10))
    }

    /// How often the node asks whether it is the one to collect.
    fn tick(&self) -> Duration {
        (self.every / 10).clamp(Duration::from_millis(10), Duration::from_secs(5))
    }
}

/// What the collector counts, for `/metrics`.
#[derive(Debug, Default)]
pub(crate) struct Stats {
    /// Whether the node has a collector: nothing is rendered when it has not.
    enabled: AtomicBool,
    /// Whether this node collects now: it leads.
    active: AtomicBool,
    passes: AtomicU64,
    errors: AtomicU64,
    skipped: AtomicU64,
    deleted_checkpoints: AtomicU64,
    deleted_objects: AtomicU64,
    deleted_chunks: AtomicU64,
    deleted_bytes: AtomicU64,
    /// Unix seconds; 0 for never.
    last_success: AtomicU64,
    last_millis: AtomicU64,
    kept_checkpoints: AtomicU64,
    log_floor: AtomicU64,
    waiting: AtomicU64,
    dangling: AtomicU64,
}

impl Stats {
    fn passed(&self, report: &Report, millis: u64) {
        self.passes.fetch_add(1, Relaxed);
        if report.skipped.is_some_and(|s| s != Skipped::NoCheckpoints) {
            self.skipped.fetch_add(1, Relaxed);
        }
        self.deleted_checkpoints
            .fetch_add(report.checkpoints_deleted as u64, Relaxed);
        self.deleted_objects
            .fetch_add(report.objects_deleted as u64, Relaxed);
        self.deleted_chunks
            .fetch_add(report.chunks_deleted as u64, Relaxed);
        self.deleted_bytes.fetch_add(report.bytes_deleted, Relaxed);
        self.kept_checkpoints
            .store(report.checkpoints_kept as u64, Relaxed);
        self.log_floor.store(report.log_floor.unwrap_or(0), Relaxed);
        self.waiting.store(report.waiting as u64, Relaxed);
        self.dangling.store(report.dangling_total as u64, Relaxed);
        self.last_millis.store(millis, Relaxed);
        if !report.interrupted {
            self.last_success.store(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |d| d.as_secs()),
                Relaxed,
            );
        }
    }

    /// The text of the metrics, if the node has a collector.
    pub(crate) fn render(&self, out: &mut String) {
        use std::fmt::Write as _;
        if !self.enabled.load(Relaxed) {
            return;
        }
        for (name, kind, help, value) in [
            (
                "hashtally_archive_collector_active",
                "gauge",
                "1 while this node collects the archive: it leads.",
                u64::from(self.active.load(Relaxed)),
            ),
            (
                "hashtally_archive_collector_passes_total",
                "counter",
                "Collection passes this node finished.",
                self.passes.load(Relaxed),
            ),
            (
                "hashtally_archive_collector_errors_total",
                "counter",
                "Collection passes that failed.",
                self.errors.load(Relaxed),
            ),
            (
                "hashtally_archive_collector_skipped_total",
                "counter",
                "Passes that did not delete every object they could, because a description was not one this build reads.",
                self.skipped.load(Relaxed),
            ),
            (
                "hashtally_archive_collector_deleted_checkpoints_total",
                "counter",
                "Descriptions of expired checkpoints deleted.",
                self.deleted_checkpoints.load(Relaxed),
            ),
            (
                "hashtally_archive_collector_deleted_objects_total",
                "counter",
                "Segment files, key files and manifests deleted.",
                self.deleted_objects.load(Relaxed),
            ),
            (
                "hashtally_archive_collector_deleted_chunks_total",
                "counter",
                "Chunks of the archived log deleted.",
                self.deleted_chunks.load(Relaxed),
            ),
            (
                "hashtally_archive_collector_deleted_bytes_total",
                "counter",
                "Bytes of objects and chunks deleted.",
                self.deleted_bytes.load(Relaxed),
            ),
            (
                "hashtally_archive_collector_last_success_timestamp_seconds",
                "gauge",
                "When this node last finished a pass; 0 for never.",
                self.last_success.load(Relaxed),
            ),
            (
                "hashtally_archive_collector_last_pass_milliseconds",
                "gauge",
                "How long this node's last pass took.",
                self.last_millis.load(Relaxed),
            ),
            (
                "hashtally_archive_collector_kept_checkpoints",
                "gauge",
                "Checkpoints the retention policy kept at this node's last pass.",
                self.kept_checkpoints.load(Relaxed),
            ),
            (
                "hashtally_archive_collector_log_floor_lsn",
                "gauge",
                "The log position below which no log is kept, at the last pass; 0 when the whole log is kept.",
                self.log_floor.load(Relaxed),
            ),
            (
                "hashtally_archive_collector_waiting_objects",
                "gauge",
                "Objects that no checkpoint names, that the last pass left because they are younger than the grace.",
                self.waiting.load(Relaxed),
            ),
            (
                "hashtally_archive_collector_dangling_checkpoints",
                "gauge",
                "Kept checkpoints, at the last pass, that name an object the archive does not have: a restore cannot use them.",
                self.dangling.load(Relaxed),
            ),
        ] {
            let _ = writeln!(
                out,
                "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}"
            );
        }
    }
}

/// What the loop keeps.
struct Task<A> {
    collector: Collector<A>,
    lead: Lead,
    settings: Settings,
    log: Log,
    metrics: Arc<Metrics>,
    /// When the next pass is, while this node leads.
    due: Option<Instant>,
    failures: u32,
}

impl<A: Archive> Task<A> {
    fn stats(&self) -> &Stats {
        &self.metrics.collector
    }

    /// One look: whether this node is to collect, and if it is due, a pass.
    async fn step(&mut self) {
        let leading = (self.lead)();
        self.stats().active.store(leading, Relaxed);
        if !leading {
            self.due = None;
            self.failures = 0;
            return;
        }
        let first = self.settings.first();
        let due = *self.due.get_or_insert_with(|| Instant::now() + first);
        if Instant::now() >= due {
            self.pass().await;
        }
    }

    async fn pass(&mut self) {
        let began = Instant::now();
        let lead = self.lead.clone();
        let more = move || lead();
        let done = self.collector.pass(&more).await;
        let millis = u64::try_from(began.elapsed().as_millis()).unwrap_or(u64::MAX);
        match done {
            Ok(report) => {
                self.failures = 0;
                self.due = Some(Instant::now() + self.settings.every);
                self.stats().passed(&report, millis);
                self.report(&report, millis);
            }
            Err(e) => self.failed(&e),
        }
    }

    fn report(&self, report: &Report, millis: u64) {
        self.log.info(
            "archive_collected",
            &[
                ("kept_checkpoints", report.checkpoints_kept.into()),
                ("log_floor", report.log_floor.into()),
                ("deleted_checkpoints", report.checkpoints_deleted.into()),
                ("deleted_objects", report.objects_deleted.into()),
                ("deleted_chunks", report.chunks_deleted.into()),
                ("deleted_bytes", report.bytes_deleted.into()),
                ("waiting_objects", report.waiting.into()),
                ("interrupted", report.interrupted.into()),
                ("ms", millis.into()),
            ],
        );
        match report.skipped {
            Some(Skipped::UnreadableDescription) => self.log.warn(
                "archive_collect_skipped",
                &[(
                    "why",
                    "a description is not one this build reads: no object was deleted".into(),
                )],
            ),
            Some(Skipped::NoCheckpoints) | None => {}
        }
        if report.dangling_total > 0 {
            let keys = report.dangling.join(" ");
            self.log.error(
                "archive_collect_dangling",
                &[
                    ("checkpoints", report.dangling_total.into()),
                    ("keys", keys.as_str().into()),
                    (
                        "hint",
                        "a kept checkpoint names an object the archive does not have: a restore \
                         cannot use it, and the window starts from the checkpoint before"
                            .into(),
                    ),
                ],
            );
        }
    }

    fn failed(&mut self, error: &checkpoints::Error) {
        self.stats().errors.fetch_add(1, Relaxed);
        self.failures = self.failures.saturating_add(1);
        let every = self.settings.every;
        let pause =
            (BACKOFF.min(every) * 2u32.saturating_pow(self.failures.min(16) - 1)).min(every);
        self.due = Some(Instant::now() + pause);
        let retry_ms = u64::try_from(pause.as_millis()).unwrap_or(u64::MAX);
        let text = chain(error);
        if error.is_clock_skew() {
            self.log.error(
                "archive_collect_failed",
                &[
                    ("cause", "clock_skew".into()),
                    (
                        "hint",
                        "S3 refused the request: this node's clock is more than 15 minutes from \
                         S3's; fix the node's time synchronization, nothing is collected until then"
                            .into(),
                    ),
                    ("error", text.as_str().into()),
                    ("retry_ms", retry_ms.into()),
                ],
            );
        } else {
            self.log.error(
                "archive_collect_failed",
                &[
                    ("error", text.as_str().into()),
                    ("retry_ms", retry_ms.into()),
                ],
            );
        }
    }
}

async fn run<A: Archive>(mut task: Task<A>, mut stopped: watch::Receiver<bool>) {
    let tick = task.settings.tick();
    loop {
        tokio::select! {
            () = task.step() => {}
            _ = stopped.changed() => break,
        }
        tokio::select! {
            () = tokio::time::sleep(tick) => {}
            _ = stopped.changed() => break,
        }
    }
    task.stats().active.store(false, Relaxed);
}

/// The thread that collects. Stop it with [`Handle::stop`].
#[derive(Debug)]
pub(crate) struct Handle {
    stop: watch::Sender<bool>,
    thread: Option<JoinHandle<()>>,
}

impl Handle {
    /// Signal the thread and wait for it: a pass in flight is dropped, which
    /// leaves what the next pass finishes. Blocks.
    pub(crate) fn stop(mut self) {
        let _ = self.stop.send(true);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
    }
}

/// Start collecting `archive` when `lead` says this node leads, on a thread of
/// its own at the priority of the other background work, kept to `cpus`. `scratch`
/// is a directory that exists.
pub(crate) fn start<A: Archive + 'static>(
    archive: A,
    lead: Lead,
    settings: Settings,
    scratch: PathBuf,
    cpus: &[usize],
    log: Log,
    metrics: Arc<Metrics>,
) -> io::Result<Handle> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let (stop, stopped) = watch::channel(false);
    metrics.collector.enabled.store(true, Relaxed);
    let task = Task {
        collector: Collector::new(archive, settings.policy, scratch),
        lead,
        settings,
        log,
        metrics,
        due: None,
        failures: 0,
    };
    let cpus = cpus.to_vec();
    let thread = thread::Builder::new()
        .name("archive-collect".into())
        .spawn(move || {
            // Not in this crate's own tests: what they check is timing.
            #[cfg(not(test))]
            crate::priority::enter(crate::priority::MERGE, &cpus);
            #[cfg(test)]
            drop(cpus);
            runtime.block_on(run(task, stopped));
        })?;
    Ok(Handle {
        stop,
        thread: Some(thread),
    })
}

/// Start collecting for the node `config` describes, if it is told to:
/// `None` when the configuration names no archive, no store, or an interval of
/// zero.
///
/// # Errors
///
/// An archive that cannot be opened, a work directory that cannot be made, or a
/// thread that cannot start.
pub(crate) fn start_for(
    config: &Config,
    lead: Lead,
    metrics: &Arc<Metrics>,
) -> Result<Option<Handle>, String> {
    let (Some(archive), Source::Store { path, .. }) = (&config.archive, &config.source) else {
        return Ok(None);
    };
    if archive.collect_every.is_zero() {
        return Ok(None);
    }
    let scratch = path.join(WORK);
    match fs::remove_dir_all(&scratch) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(format!("the collector's work directory: {e}")),
    }
    fs::create_dir_all(&scratch).map_err(|e| format!("the collector's work directory: {e}"))?;
    let opened: AnyArchive = archive
        .backend
        .open(0)
        .map_err(|e| format!("the archive: {e}"))?;
    start(
        opened,
        lead,
        Settings {
            policy: archive.retention,
            every: archive.collect_every,
        },
        scratch,
        &config.write_cpus,
        config.log.clone(),
        metrics.clone(),
    )
    .map(Some)
    .map_err(|e| format!("starting the thread that collects the archive: {e}"))
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicUsize;

    use super::*;
    use crate::archive::collect::tests::{small, state, ten_days};
    use crate::archive::mem::MemArchive;
    use crate::archive::{Error as ArchiveError, ObjectInfo, Stored};

    /// A sink for the log that the test can read.
    #[derive(Clone)]
    struct Capture(Arc<Mutex<Vec<u8>>>);

    impl Write for Capture {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn rendered(metrics: &Metrics) -> String {
        let mut out = String::new();
        metrics.collector.render(&mut out);
        out
    }

    fn sample(text: &str, name: &str) -> u64 {
        text.lines()
            .filter(|l| !l.starts_with('#'))
            .find_map(|line| line.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
            .unwrap_or_else(|| panic!("no metric {name} in {text}"))
    }

    /// Wait for `condition` on the metrics, for ten seconds at most.
    fn until(metrics: &Metrics, what: &str, condition: impl Fn(&str) -> bool) -> String {
        let started = Instant::now();
        loop {
            let text = rendered(metrics);
            if condition(&text) {
                return text;
            }
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "{what}: {text}"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn scratch(name: &str) -> PathBuf {
        let base =
            std::env::var_os("HASHTALLY_TEST_DIR").map_or_else(std::env::temp_dir, PathBuf::from);
        let dir = base.join(format!("hashtally-collector-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("a directory");
        dir
    }

    fn settings() -> Settings {
        Settings {
            policy: small(),
            every: Duration::from_millis(60),
        }
    }

    #[test]
    fn only_the_leader_collects_and_it_stops_when_it_does_not_lead() {
        let (sim, _) = ten_days(&small());
        let dir = scratch("leader");
        let leading = Arc::new(AtomicBool::new(false));
        let lead: Lead = {
            let leading = leading.clone();
            Arc::new(move || leading.load(Relaxed))
        };
        let metrics = Arc::new(Metrics::default());
        let handle = start(
            sim.archive.clone(),
            lead,
            settings(),
            dir.clone(),
            &[],
            Log::off(),
            metrics.clone(),
        )
        .expect("a collector");

        // A follower: nothing is listed, nothing is deleted.
        thread::sleep(Duration::from_millis(400));
        let text = rendered(&metrics);
        assert_eq!(sample(&text, "hashtally_archive_collector_active"), 0);
        assert_eq!(sample(&text, "hashtally_archive_collector_passes_total"), 0);
        let before = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime")
            .block_on(state(&sim.archive));
        assert!(
            !before.iter().any(|(k, _)| k == "collector/clock"),
            "no pass wrote the clock"
        );

        // The leader: passes, and what they delete.
        leading.store(true, Relaxed);
        let text = until(&metrics, "two passes", |t| {
            sample(t, "hashtally_archive_collector_passes_total") >= 2
        });
        assert_eq!(sample(&text, "hashtally_archive_collector_active"), 1);
        assert!(
            sample(
                &text,
                "hashtally_archive_collector_deleted_checkpoints_total"
            ) > 0
        );
        assert!(sample(&text, "hashtally_archive_collector_deleted_objects_total") > 0);
        assert!(sample(&text, "hashtally_archive_collector_deleted_chunks_total") > 0);
        assert!(sample(&text, "hashtally_archive_collector_deleted_bytes_total") > 0);
        assert!(sample(&text, "hashtally_archive_collector_kept_checkpoints") >= 12);
        assert!(sample(&text, "hashtally_archive_collector_log_floor_lsn") > 0);
        assert!(
            sample(
                &text,
                "hashtally_archive_collector_last_success_timestamp_seconds"
            ) > 0
        );
        assert_eq!(sample(&text, "hashtally_archive_collector_errors_total"), 0);
        assert_eq!(
            sample(&text, "hashtally_archive_collector_dangling_checkpoints"),
            0
        );
        assert_eq!(
            sample(&text, "hashtally_archive_collector_waiting_objects"),
            2
        );

        // Deposed: it stops, and the gauge says so.
        leading.store(false, Relaxed);
        until(&metrics, "the gauge to fall", |t| {
            sample(t, "hashtally_archive_collector_active") == 0
        });
        let passes = sample(
            &rendered(&metrics),
            "hashtally_archive_collector_passes_total",
        );
        thread::sleep(Duration::from_millis(300));
        assert_eq!(
            sample(
                &rendered(&metrics),
                "hashtally_archive_collector_passes_total"
            ),
            passes
        );
        handle.stop();
        let _ = fs::remove_dir_all(dir);
    }

    /// An archive that refuses to list for as long as it is told to.
    #[derive(Clone)]
    struct Down {
        inner: MemArchive,
        refusing: Arc<AtomicBool>,
        refused: Arc<AtomicUsize>,
    }

    impl Archive for Down {
        async fn put(&self, key: &str, path: &std::path::Path) -> Result<(), ArchiveError> {
            self.inner.put(key, path).await
        }

        async fn put_if_absent(
            &self,
            key: &str,
            path: &std::path::Path,
        ) -> Result<Stored, ArchiveError> {
            self.inner.put_if_absent(key, path).await
        }

        async fn get(&self, key: &str, path: &std::path::Path) -> Result<u64, ArchiveError> {
            self.inner.get(key, path).await
        }

        async fn head(&self, key: &str) -> Result<Option<ObjectInfo>, ArchiveError> {
            self.inner.head(key).await
        }

        async fn list(
            &self,
            prefix: &str,
            start_after: Option<&str>,
        ) -> Result<Vec<ObjectInfo>, ArchiveError> {
            if self.refusing.load(Relaxed) {
                self.refused.fetch_add(1, Relaxed);
                return Err(ArchiveError::Remote {
                    op: "list",
                    status: Some(403),
                    code: "RequestTimeTooSkewed".to_owned(),
                    message: "the clocks differ".to_owned(),
                });
            }
            self.inner.list(prefix, start_after).await
        }

        async fn delete(&self, key: &str) -> Result<(), ArchiveError> {
            self.inner.delete(key).await
        }
    }

    #[test]
    fn a_failed_pass_is_counted_and_tried_again_and_a_pass_after_it_succeeds() {
        let (sim, _) = ten_days(&small());
        let dir = scratch("failing");
        let down = Down {
            inner: sim.archive.clone(),
            refusing: Arc::new(AtomicBool::new(true)),
            refused: Arc::new(AtomicUsize::new(0)),
        };
        let metrics = Arc::new(Metrics::default());
        let captured = Capture(Arc::default());
        let log = Log::to(captured.clone());
        let handle = start(
            down.clone(),
            Arc::new(|| true),
            settings(),
            dir.clone(),
            &[],
            log,
            metrics.clone(),
        )
        .expect("a collector");
        until(&metrics, "two failures", |t| {
            sample(t, "hashtally_archive_collector_errors_total") >= 2
        });
        assert_eq!(
            sample(
                &rendered(&metrics),
                "hashtally_archive_collector_passes_total"
            ),
            0
        );
        down.refusing.store(false, Relaxed);
        until(&metrics, "a pass", |t| {
            sample(t, "hashtally_archive_collector_passes_total") >= 1
        });
        handle.stop();
        let text = String::from_utf8(
            captured
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone(),
        )
        .expect("UTF-8");
        let lines: Vec<&str> = text.lines().collect();
        assert!(
            lines
                .iter()
                .any(|l| l.contains("archive_collect_failed") && l.contains("clock_skew")),
            "{lines:?}"
        );
        assert!(
            lines.iter().any(|l| l.contains("archive_collected")),
            "{lines:?}"
        );
        let _ = fs::remove_dir_all(dir);
    }
}
