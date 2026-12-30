//! A node's report of the last drill: it reads the record in the archive (see
//! [`record`](super::record)) every few minutes and says what it holds in
//! `/metrics` and, once for each drill, in the log.
//!
//! Every node that has an archive does it, so that any one of them tells the
//! alert, and a node that is replaced says the same as the rest at once. A
//! drill that failed is an `error` event, and so goes to Sentry too.

use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::task::JoinHandle;

use super::record::{self, Record};
use crate::archive::AnyArchive;
use crate::config::{Config, Source};
use crate::log::Log;
use crate::metrics::Metrics;

/// What a node knows of the last drill, for `/metrics`.
#[derive(Debug, Default)]
pub(crate) struct Stats {
    /// Whether the node has an archive to read it from: nothing is rendered when
    /// it has not.
    enabled: AtomicBool,
    /// When the record was last read (Unix seconds), found or not; 0 for never.
    checked: AtomicU64,
    /// When the last drill began; 0 for none.
    run: AtomicU64,
    /// When the last drill that passed began; 0 for none.
    success: AtomicU64,
    /// Whether the last drill failed.
    failed: AtomicBool,
    /// Reads that failed.
    errors: AtomicU64,
}

impl Stats {
    fn saw(&self, record: Option<&Record>) {
        self.run.store(record.map_or(0, |r| r.at), Relaxed);
        self.success
            .store(record.and_then(|r| r.last_success).unwrap_or(0), Relaxed);
        self.failed.store(record.is_some_and(|r| !r.pass), Relaxed);
        self.checked.store(unix_now(), Relaxed);
    }

    /// The text of the metrics, if the node has an archive.
    pub(crate) fn render(&self, out: &mut String) {
        if !self.enabled.load(Relaxed) {
            return;
        }
        for (name, kind, help, value) in [
            (
                "hashtally_drill_last_run_timestamp_seconds",
                "gauge",
                "When the last restore drill began, pass or fail; 0 for none (the archive holds no record of one).",
                self.run.load(Relaxed),
            ),
            (
                "hashtally_drill_last_success_timestamp_seconds",
                "gauge",
                "When the last restore drill that passed began; 0 for none.",
                self.success.load(Relaxed),
            ),
            (
                "hashtally_drill_last_failed",
                "gauge",
                "1 when the last restore drill failed, 0 when it passed or none was run.",
                u64::from(self.failed.load(Relaxed)),
            ),
            (
                "hashtally_drill_record_checked_timestamp_seconds",
                "gauge",
                "When this node last read the drill record in the archive; 0 for never.",
                self.checked.load(Relaxed),
            ),
            (
                "hashtally_drill_record_errors_total",
                "counter",
                "Reads of the drill record that failed.",
                self.errors.load(Relaxed),
            ),
        ] {
            let _ = writeln!(
                out,
                "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}"
            );
        }
    }
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Start reading the record, if the node has an archive. The task ends when the
/// handle is aborted.
///
/// # Errors
///
/// The archive cannot be opened, or the directory the record is read through
/// cannot be made.
pub(crate) fn start_for(
    config: &Config,
    metrics: &Arc<Metrics>,
) -> Result<Option<JoinHandle<()>>, String> {
    let (Some(archive), Source::Store { wal, .. }) = (&config.archive, &config.source) else {
        return Ok(None);
    };
    let opened = archive
        .backend
        .open(0)
        .map_err(|e| format!("the archive: {e}"))?;
    let stage = wal.join("archive-stage");
    std::fs::create_dir_all(&stage).map_err(|e| format!("{}: {e}", stage.display()))?;
    metrics.drill.enabled.store(true, Relaxed);
    Ok(Some(tokio::spawn(watch(
        opened,
        stage.join("drill-record.json"),
        config.log.clone(),
        metrics.clone(),
        archive.drill_every,
    ))))
}

async fn watch(
    archive: AnyArchive,
    scratch: PathBuf,
    log: Log,
    metrics: Arc<Metrics>,
    every: Duration,
) {
    let stats = &metrics.drill;
    // The record last reported, and the last way a read failed, so that each is
    // said once.
    let mut told: Option<u64> = None;
    let mut failing: Option<String> = None;
    loop {
        match record::read(&archive, &scratch).await {
            Ok(found) => {
                failing = None;
                stats.saw(found.as_ref());
                if let Some(record) = found.filter(|r| told != Some(r.at)) {
                    told = Some(record.at);
                    report(&log, &record);
                }
            }
            Err(why) => {
                stats.errors.fetch_add(1, Relaxed);
                if failing.as_deref() != Some(why.as_str()) {
                    log.warn("drill_record_unreadable", &[("error", why.as_str().into())]);
                    failing = Some(why);
                }
            }
        }
        tokio::time::sleep(every).await;
    }
}

/// Say what a drill found, once: a drill that failed is an error.
fn report(log: &Log, record: &Record) {
    let fields = [
        ("at", record.at.into()),
        ("seed", record.seed.into()),
        ("total_ms", record.total_ms.into()),
        ("failures", record.failures.len().into()),
        (
            "first_failure",
            record.failures.first().map_or("", String::as_str).into(),
        ),
    ];
    if record.pass {
        log.info("drill_passed", &fields);
    } else {
        log.error("drill_failed", &fields);
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::Mutex;

    use super::*;
    use crate::archive::DirArchive;

    /// A sink for the log that the test can read.
    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Capture {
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
        metrics.drill.render(&mut out);
        out
    }

    /// A node reports no drill until the archive holds one, the last one when it
    /// does, and the time of the last that passed after one that failed; it
    /// logs each drill once, and a failed one as an error.
    #[tokio::test]
    async fn a_node_reports_the_drill_the_archive_records() {
        let dir = std::env::temp_dir().join(format!("hashtally-watch-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("a directory");
        let archive = DirArchive::open(dir.join("archive")).expect("an archive");
        let writer = DirArchive::open(dir.join("archive")).expect("an archive");
        let sink = Capture::default();
        let log = Log::to(sink.clone());
        let metrics = Arc::new(Metrics::default());
        metrics.drill.enabled.store(true, Relaxed);
        let task = tokio::spawn(watch(
            archive.into(),
            dir.join("read.json"),
            log,
            metrics.clone(),
            Duration::from_millis(20),
        ));
        let until = |metrics: &Arc<Metrics>, want: &str| {
            let metrics = metrics.clone();
            let want = want.to_owned();
            async move {
                for _ in 0..500 {
                    if rendered(&metrics).contains(&want) {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                panic!("{want:?} not in {}", rendered(&metrics));
            }
        };
        // The archive holds no record: the node has looked, and says there is none.
        for _ in 0..500 {
            if !rendered(&metrics).contains("record_checked_timestamp_seconds 0\n") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let text = rendered(&metrics);
        assert!(
            !text.contains("record_checked_timestamp_seconds 0\n"),
            "{text}"
        );
        assert!(
            text.contains("hashtally_drill_last_run_timestamp_seconds 0\n"),
            "{text}"
        );
        assert!(
            text.contains("hashtally_drill_record_errors_total 0\n"),
            "{text}"
        );

        let scratch = dir.join("write.json");
        let passed = Record {
            format: 1,
            at: 1_700_000_000,
            started: "2023-11-14T22:13:20Z".into(),
            pass: true,
            seed: 1,
            total_ms: 900,
            failures: Vec::new(),
            last_success: Some(1_700_000_000),
        };
        record::write(&writer, &scratch, &passed)
            .await
            .expect("put");
        until(
            &metrics,
            "hashtally_drill_last_success_timestamp_seconds 1700000000\n",
        )
        .await;
        assert!(rendered(&metrics).contains("hashtally_drill_last_failed 0\n"));

        let failed = Record {
            at: 1_700_600_000,
            pass: false,
            failures: vec!["latest.digests: keys differ".into()],
            ..passed.clone()
        };
        record::write(&writer, &scratch, &failed)
            .await
            .expect("put");
        until(&metrics, "hashtally_drill_last_failed 1\n").await;
        let text = rendered(&metrics);
        assert!(
            text.contains("hashtally_drill_last_run_timestamp_seconds 1700600000\n"),
            "{text}"
        );
        assert!(
            text.contains("hashtally_drill_last_success_timestamp_seconds 1700000000\n"),
            "{text}"
        );
        task.abort();

        let lines = String::from_utf8(sink.0.lock().unwrap().clone()).unwrap();
        let events: Vec<&str> = lines.lines().filter(|l| l.contains("\"drill_")).collect();
        assert_eq!(events.len(), 2, "each drill once: {lines}");
        assert!(events[0].contains("\"level\":\"info\"") && events[0].contains("drill_passed"));
        assert!(events[1].contains("\"level\":\"error\"") && events[1].contains("drill_failed"));
        assert!(events[1].contains("latest.digests: keys differ"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_node_with_no_archive_renders_nothing() {
        assert_eq!(rendered(&Metrics::default()), "");
    }
}
