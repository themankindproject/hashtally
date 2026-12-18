//! The disks a node writes to: how full they are, and the line past which the
//! node refuses writes.
//!
//! A node of a group or of none that writes keeps two directories: the store's
//! (the catalog and its checkpoints) and the log's. Once a second the node asks
//! each directory's filesystem how full it is, as `df` counts it (what is used
//! over what is used and what is available to a user), and publishes it
//! (`hashtally_disk_*` in `/metrics`; the alert at 80 % reads them).
//!
//! **The line** (`--disk-full-pct`, 95 by default; 0 for none). While any of the
//! node's disks is at it, a write that this node would make as the leader of its
//! group, or as the node of no group, is refused with a 503 and a
//! `Retry-After`, and is taken again once every disk is two points under (so
//! that a disk that hovers at the line does not flap). What goes on: searches,
//! replication to and from the node, and the node's own checkpoints and purges,
//! which are what free space. What the line is for is the disk that fills to the
//! last block: a log whose sync fails with no space left fails for good (a failed
//! sync leaves a log whose contents are unknown, and the node stops, see
//! [`raft::failure`](crate::raft)), and a checkpoint, a purge and a compaction
//! need room to work in. Refusing at 95 % leaves them that room, and the
//! operator, who was alerted at 80 %, a few hours.
//!
//! It is the **leader's** disk the line protects: a follower's writes are the
//! leader's, replicated, and a follower cannot refuse them. A follower over the
//! line says so (`hashtally_disk_full`), keeps replicating, and fails its log if
//! the disk fills; the group goes on with the other two.

use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};
use std::time::Duration;

use tokio::task::JoinHandle;

use crate::log::Log;

/// How often the disks are looked at.
pub(crate) const EVERY: Duration = Duration::from_secs(1);

/// The points under the line a disk falls before writes are taken again.
const CLEAR_BELOW: u64 = 2;

/// The `Retry-After` of a refusal, in seconds: space is freed by a person or
/// by a purge, not within a second.
pub(crate) const RETRY_AFTER: &str = "30";

/// What one filesystem holds, in bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Usage {
    pub(crate) total: u64,
    pub(crate) used: u64,
    /// What a user may still write: not counting the blocks kept for root.
    pub(crate) avail: u64,
}

impl Usage {
    /// How full, in tenths of a percent, as `df` counts it: what is used over
    /// what is used and what is available.
    pub(crate) fn permille(self) -> u64 {
        let counted = u128::from(self.used) + u128::from(self.avail);
        if counted == 0 {
            return 0;
        }
        u64::try_from(u128::from(self.used) * 1000 / counted).unwrap_or(1000)
    }
}

/// The filesystem `path` is on.
#[cfg(target_os = "linux")]
fn probe(path: &std::path::Path) -> io::Result<Usage> {
    let stat = rustix::fs::statvfs(path)?;
    let block = stat.f_frsize;
    Ok(Usage {
        total: stat.f_blocks.saturating_mul(block),
        used: stat
            .f_blocks
            .saturating_sub(stat.f_bfree)
            .saturating_mul(block),
        avail: stat.f_bavail.saturating_mul(block),
    })
}

/// Where the filesystem cannot be asked: the node publishes no disk and
/// refuses nothing for one.
#[cfg(not(target_os = "linux"))]
fn probe(_: &std::path::Path) -> io::Result<Usage> {
    Err(io::Error::from(io::ErrorKind::Unsupported))
}

/// One directory watched.
#[derive(Debug)]
struct Mark {
    label: &'static str,
    path: PathBuf,
    total: AtomicU64,
    free: AtomicU64,
    /// Tenths of a percent; 0 until looked at.
    permille: AtomicU64,
    seen: AtomicBool,
}

/// What a node has been told to watch.
#[derive(Debug)]
struct Watched {
    /// The line, in tenths of a percent; 0 for none.
    line: u64,
    marks: Vec<Mark>,
    log: Log,
}

/// The state of a node's disks: see the [module](self).
#[derive(Debug, Default)]
pub(crate) struct Disk {
    watched: OnceLock<Watched>,
    /// Writes are refused: a disk is at the line.
    full: AtomicBool,
    /// Writes refused since the node started.
    refused: AtomicU64,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for Disk {
    fn drop(&mut self) {
        if let Some(task) = self
            .task
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            task.abort();
        }
    }
}

impl Disk {
    /// Watch `paths` (a label for each, for the metrics) with the line at
    /// `percent` (0 for none), looking at once and then every [`EVERY`], until
    /// the last `Arc` to the disk is dropped. Must run inside a Tokio runtime.
    /// Does nothing the second time it is called.
    pub(crate) fn watch(
        self: &Arc<Self>,
        percent: u8,
        paths: Vec<(&'static str, PathBuf)>,
        log: Log,
    ) {
        let marks = paths
            .into_iter()
            .map(|(label, path)| Mark {
                label,
                path,
                total: AtomicU64::new(0),
                free: AtomicU64::new(0),
                permille: AtomicU64::new(0),
                seen: AtomicBool::new(false),
            })
            .collect();
        let watched = Watched {
            line: u64::from(percent) * 10,
            marks,
            log,
        };
        if self.watched.set(watched).is_err() {
            return;
        }
        self.sample();
        let weak: Weak<Self> = Arc::downgrade(self);
        let task = tokio::spawn(async move {
            loop {
                tokio::time::sleep(EVERY).await;
                let Some(disk) = weak.upgrade() else {
                    return;
                };
                // A statvfs answers in microseconds, unless the disk is the
                // trouble: not on a thread of the runtime.
                let _ = tokio::task::spawn_blocking(move || disk.sample()).await;
            }
        });
        *self.task.lock().unwrap_or_else(PoisonError::into_inner) = Some(task);
    }

    /// Look at every disk once.
    fn sample(&self) {
        let Some(watched) = self.watched.get() else {
            return;
        };
        for (at, mark) in watched.marks.iter().enumerate() {
            match probe(&mark.path) {
                Ok(usage) => self.observe(at, usage),
                Err(e) if e.kind() == io::ErrorKind::Unsupported => {}
                Err(e) => watched.log.warn(
                    "disk_unreadable",
                    &[
                        ("path", mark.label.into()),
                        ("error", e.to_string().as_str().into()),
                    ],
                ),
            }
        }
    }

    /// Take what the disk `at` holds, and decide whether writes are refused:
    /// once a disk is at the line, until every disk is under it by
    /// [`CLEAR_BELOW`] points.
    pub(crate) fn observe(&self, at: usize, usage: Usage) {
        let Some(watched) = self.watched.get() else {
            return;
        };
        let Some(mark) = watched.marks.get(at) else {
            return;
        };
        let permille = usage.permille();
        mark.total.store(usage.total, Relaxed);
        mark.free.store(usage.avail, Relaxed);
        mark.permille.store(permille, Relaxed);
        mark.seen.store(true, Relaxed);
        if watched.line == 0 {
            return;
        }
        let was = self.full.load(Relaxed);
        let over = watched
            .marks
            .iter()
            .any(|m| m.seen.load(Relaxed) && m.permille.load(Relaxed) >= watched.line);
        let clear = watched.marks.iter().all(|m| {
            !m.seen.load(Relaxed) || m.permille.load(Relaxed) + CLEAR_BELOW * 10 < watched.line
        });
        let now = if over {
            true
        } else if clear {
            false
        } else {
            was
        };
        if now != was {
            self.full.store(now, Relaxed);
            let fields = [
                ("path", mark.label.into()),
                ("used_pct", (permille / 10).into()),
                ("line_pct", (watched.line / 10).into()),
            ];
            if now {
                watched.log.warn("disk_full", &fields);
            } else {
                watched.log.info("disk_free", &fields);
            }
        }
    }

    /// A disk that watches `labels` and is never sampled: the test says what
    /// they hold, with [`Disk::observe`].
    #[cfg(test)]
    pub(crate) fn fixed(line: u8, labels: &[&'static str]) -> Arc<Self> {
        let disk = Arc::new(Self::default());
        let marks = labels
            .iter()
            .map(|label| Mark {
                label,
                path: PathBuf::from("/"),
                total: AtomicU64::new(0),
                free: AtomicU64::new(0),
                permille: AtomicU64::new(0),
                seen: AtomicBool::new(false),
            })
            .collect();
        disk.watched
            .set(Watched {
                line: u64::from(line) * 10,
                marks,
                log: Log::off(),
            })
            .expect("not watched yet");
        disk
    }

    /// Whether writes are refused: a disk is at the line.
    pub(crate) fn refusing(&self) -> bool {
        self.full.load(Relaxed)
    }

    /// Count a write refused, and say why, for the answer to it.
    pub(crate) fn refuse(&self) -> String {
        self.refused.fetch_add(1, Relaxed);
        let (used, line) = self.watched.get().map_or((0, 0), |w| {
            (
                w.marks
                    .iter()
                    .map(|m| m.permille.load(Relaxed))
                    .max()
                    .unwrap_or(0)
                    / 10,
                w.line / 10,
            )
        });
        format!(
            "the disk is {used} percent full, at the line of {line} (--disk-full-pct): writes \
             are refused until space is freed"
        )
    }

    /// Writes refused since the node started.
    pub(crate) fn refused(&self) -> u64 {
        self.refused.load(Relaxed)
    }

    /// The gauges and the counter of `/metrics`.
    pub(crate) fn render(&self, out: &mut String) {
        use std::fmt::Write as _;
        let Some(watched) = self.watched.get() else {
            return;
        };
        let seen: Vec<&Mark> = watched
            .marks
            .iter()
            .filter(|m| m.seen.load(Relaxed))
            .collect();
        if seen.is_empty() {
            return;
        }
        for (name, help, value) in [
            (
                "hashtally_disk_total_bytes",
                "The size of the filesystem a directory of the node is on.",
                (|m: &Mark| m.total.load(Relaxed) as f64) as fn(&Mark) -> f64,
            ),
            (
                "hashtally_disk_free_bytes",
                "What a user may still write on the filesystem a directory of the node is on.",
                |m| m.free.load(Relaxed) as f64,
            ),
            (
                "hashtally_disk_used_ratio",
                "How full the filesystem is, as df counts it: used over used and available (0 to 1).",
                |m| m.permille.load(Relaxed) as f64 / 1000.0,
            ),
        ] {
            let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} gauge");
            for mark in &seen {
                let _ = writeln!(out, "{name}{{path=\"{}\"}} {}", mark.label, value(mark));
            }
        }
        let _ = writeln!(
            out,
            "# HELP hashtally_disk_full 1 while a disk of the node is at the line (--disk-full-pct) and writes are refused.\n# TYPE hashtally_disk_full gauge\nhashtally_disk_full {}",
            u8::from(self.refusing())
        );
        let _ = writeln!(
            out,
            "# HELP hashtally_disk_writes_refused_total Writes refused because a disk was at the line.\n# TYPE hashtally_disk_writes_refused_total counter\nhashtally_disk_writes_refused_total {}",
            self.refused()
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn usage(percent: u64) -> Usage {
        Usage {
            total: 1000,
            used: percent * 10,
            avail: 1000 - percent * 10,
        }
    }

    fn disk(line: u8, paths: &[&'static str]) -> Arc<Disk> {
        Disk::fixed(line, paths)
    }

    #[test]
    fn a_disk_is_as_full_as_df_says_which_leaves_out_the_blocks_kept_for_root() {
        // 100 blocks, 40 used, 10 free to a user and 50 free in all: df says
        // 80 %, not 40 %.
        let held = Usage {
            total: 100,
            used: 40,
            avail: 10,
        };
        assert_eq!(held.permille(), 800);
        assert_eq!(
            Usage {
                total: 0,
                used: 0,
                avail: 0
            }
            .permille(),
            0
        );
        assert_eq!(usage(100).permille(), 1000);
    }

    #[test]
    fn writes_are_refused_at_the_line_and_taken_again_two_points_under_it() {
        let disk = disk(95, &["store"]);
        assert!(!disk.refusing());
        disk.observe(0, usage(94));
        assert!(!disk.refusing(), "one point under the line");
        disk.observe(0, usage(95));
        assert!(disk.refusing(), "at the line");
        disk.observe(0, usage(94));
        assert!(
            disk.refusing(),
            "a disk that hovers at the line does not flap"
        );
        disk.observe(0, usage(93));
        assert!(disk.refusing(), "two points under is not yet under by two");
        disk.observe(0, usage(92));
        assert!(!disk.refusing(), "three points under: taken again");
        disk.observe(0, usage(100));
        assert!(disk.refusing());
    }

    #[test]
    fn either_disk_at_the_line_refuses_and_both_must_fall_for_writes_to_be_taken() {
        let disk = disk(90, &["store", "wal"]);
        disk.observe(0, usage(10));
        disk.observe(1, usage(91));
        assert!(disk.refusing(), "the log's disk is at the line");
        disk.observe(1, usage(50));
        assert!(!disk.refusing());
        disk.observe(0, usage(95));
        disk.observe(1, usage(50));
        assert!(disk.refusing(), "the store's disk is");
        disk.observe(0, usage(50));
        assert!(!disk.refusing());
    }

    #[test]
    fn a_line_of_zero_publishes_the_disks_and_refuses_nothing() {
        let disk = disk(0, &["store"]);
        disk.observe(0, usage(99));
        assert!(!disk.refusing());
        let mut text = String::new();
        disk.render(&mut text);
        assert!(
            text.contains("hashtally_disk_used_ratio{path=\"store\"} 0.99"),
            "{text}"
        );
    }

    #[test]
    fn a_refusal_is_counted_and_says_how_full_the_disk_is() {
        let disk = disk(95, &["store"]);
        disk.observe(0, usage(97));
        assert_eq!(disk.refused(), 0);
        let why = disk.refuse();
        assert!(why.contains("97 percent") && why.contains("95"), "{why}");
        assert_eq!(disk.refused(), 1);
        let mut text = String::new();
        disk.render(&mut text);
        for wanted in [
            "hashtally_disk_total_bytes{path=\"store\"} 1000",
            "hashtally_disk_free_bytes{path=\"store\"} 30",
            "hashtally_disk_used_ratio{path=\"store\"} 0.97",
            "hashtally_disk_full 1",
            "hashtally_disk_writes_refused_total 1",
        ] {
            assert!(text.contains(wanted), "{wanted} in {text}");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_real_probe_reads_a_filesystem() {
        let usage = probe(std::path::Path::new("/")).expect("the root filesystem");
        assert!(usage.total > 0 && usage.used <= usage.total);
        assert!(usage.permille() <= 1000);
        assert!(probe(std::path::Path::new("/no/such/place")).is_err());
    }

    #[tokio::test]
    async fn a_watched_disk_is_sampled_at_once_and_stops_with_its_last_owner() {
        let disk = Arc::new(Disk::default());
        disk.watch(95, vec![("store", PathBuf::from("/"))], Log::off());
        let mut text = String::new();
        disk.render(&mut text);
        if cfg!(target_os = "linux") {
            assert!(text.contains("hashtally_disk_total_bytes"), "{text}");
        }
        // Watching twice changes nothing.
        disk.watch(10, vec![("wal", PathBuf::from("/"))], Log::off());
        let mut again = String::new();
        disk.render(&mut again);
        assert!(!again.contains("wal"));
        drop(disk);
    }
}
