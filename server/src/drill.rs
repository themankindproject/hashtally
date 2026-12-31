//! The restore drill: the specification's weekly check that the archive restores.
//!
//! `hashtally-server drill` takes an archive and a live node of the group to
//! compare with, restores the **latest point** and **one random point** of the
//! archive's window, holds each restore to the five conditions of the
//! specification, and prints **one line of JSON**, the verdict, with the
//! timings. It exits 0 when every condition held, 1 when one did not (the
//! verdict names it), 2 for a command line it cannot read. An operator runs it
//! by hand, and a scheduled job runs it unchanged (`.github/workflows/
//! restore-drill.yml` runs it on a group of three processes; a job on staging
//! runs it against the real archive and a follower).
//!
//! # The five conditions
//!
//! Each restore is made by the restore command's own code ([`crate::restore`]),
//! into a directory of the drill's own, and then:
//!
//! 1. **The verifier is clean.** The drill runs `hashtally::verify::dir` on the
//!    directory itself (the restore has verified it twice already).
//! 2. **The position equals the target**: the log position the restore ended at
//!    is the position asked for, or the end of the archive for the latest point.
//! 3. **The reference digests equal the follower's.** The restored catalog is
//!    served by a node of this process, read only, and both it and the live
//!    node stream `/v1/admin/digests`; the two are merged by key and every line
//!    is compared. This is exact only when the live node holds the restored
//!    position, so the drill waits (`--patience-seconds`) for the node to reach
//!    it, and the comparison is made only while it is there: a node that has
//!    gone beyond it takes writes, the restore is made again (`--attempts`) and
//!    in the end the condition fails by saying so. Writers must be quiet for the
//!    few minutes of the comparison; see "A node that takes writes" below.
//! 4. **Fifty fixed searches give the same answers.** The searches are cut from
//!    the restored catalog's own references (four in five) and from noise (one
//!    in five), by a pass over its postings that the seed fixes, and sent to
//!    both sides with the live node's presets (`--config`, `--preset`). The
//!    answers are compared by candidate: key, votes, best bin, noise statistics.
//! 5. **The restore takes under 30 minutes** (`--max-restore-seconds`): the
//!    restore command's own time, its plan to its last verification. The time
//!    for a node to start serving the result is reported beside it.
//!
//! # The random point
//!
//! A live node can be held to the latest point only: it does not hold the
//! state of last Tuesday. So the random point is held to **itself, restored
//! twice**: from the newest checkpoint at or before it, and from the one before
//! that (`--from-checkpoint`), which replays a longer log through a different
//! checkpoint. The two catalogs must have the same digests and answer the same
//! searches, which they do only if the checkpoints, the log and the apply path
//! are all of one history. The point is a log position drawn uniformly from the
//! window the archive promises, from the second checkpoint of the window (so
//! that an older one exists) to the end; `--seed` reproduces the draw against
//! the same archive and `--position` names it.
//!
//! `--edges` adds what the collector must keep: the oldest position of the window,
//! and the newest checkpoint that only the daily rule keeps and the newest that
//! only the monthly rule keeps (outside the window, and not the anchor its log
//! starts from). Each is restored and held to the verifier, the position and the
//! time; there is nothing to compare it with, but its digests' SHA-256 is in the
//! verdict for a caller that has a model.
//!
//! # A node that takes writes
//!
//! The comparison needs the live node to be still: at the restored position, and
//! at it for the whole digest pass and the fifty searches (about a minute at
//! the design size). A search answers with the position its node had applied,
//! and the drill counts an answer of any other position as moved, never as equal
//! or different. On a staging group whose writers are paused or rare this
//! passes at the first attempt; on one under load it would not, and the verdict
//! says `moved`. Digests that carry the position they are of (and so could be
//! compared at the node's own) are deferred.
//!
//! # What it costs
//!
//! Disk: the restored catalog (8.65 GB at the design size), and a second one at
//! once for the random point; the drill removes what it made (`--keep` leaves
//! it). Memory: a restore's (about the memory of a node serving the catalog and
//! 1.3 GiB of heap more while it replays) and, beside it, a node's read-only
//! mappings and the digest sums (20 bytes a reference). One restored catalog
//! is served at a time: the first of the two random routes is recorded and
//! stopped before the second is made. Time: each restore's, three digest passes
//! and a pass over the postings for the searches, per catalog compared.

mod cli;
mod compare;
mod follower;
mod local;
mod queries;
pub mod record;
mod report;
pub(crate) mod watch;

use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use hashtally::verify;

use crate::ArchiveBackend;
use crate::archive::Archive;
use crate::archive::checkpoints;
use crate::archive::retention::{self, Kept, Policy};
use crate::log::Log;
use crate::restore::{self, NodeDirs, Target};

pub use cli::USAGE;
pub use compare::{DigestReport, SearchReport};
pub use follower::{FollowerConfig, Secret};
pub use report::{ArchiveFacts, Check, Checks, FollowerFacts, Phases, Restore, Status, Verdict};

use compare::Side;
use follower::Follower;
use local::Local;
use queries::Query;

/// What a drill is told.
#[derive(Clone, Debug)]
pub struct Config {
    /// Where the archive is.
    pub archive: ArchiveBackend,
    /// What the group that wrote it keeps (the node's defaults unless it was
    /// given others): the window the random point is drawn from.
    pub retention: Policy,
    /// The live node, and how to call it.
    pub follower: FollowerConfig,
    /// A directory with room for the restored catalog (two at once, for the
    /// random point). The drill makes a directory of its own inside and removes
    /// it.
    pub scratch: PathBuf,
    /// The seed of the random point and of the searches.
    pub seed: u64,
    /// The random point, when it is not to be drawn.
    pub position: Option<u64>,
    /// Also restore the oldest position of the window and the newest daily and
    /// monthly checkpoints.
    pub edges: bool,
    /// How many fixed searches to compare (50).
    pub searches: usize,
    /// What a restore may take (30 minutes).
    pub max_restore: Duration,
    /// How long to wait for the live node to reach the restored position (60 s).
    pub patience: Duration,
    /// How many times the latest point is restored again when the live node has
    /// gone beyond it (3).
    pub attempts: u32,
    /// The configuration file of the live node, for its presets and floors.
    pub node_config: Option<PathBuf>,
    /// The preset every search names, if not the node's default.
    pub preset: Option<String>,
    /// Threads of the digest passes and of the pass for the searches, and of the
    /// restored node's searches.
    pub threads: usize,
    /// Threads the live node's digest pass may take (1): it takes them from the
    /// node's searches, so a node that serves is not asked for more.
    pub follower_threads: usize,
    /// Leave the restored directories.
    pub keep: bool,
    /// Put the verdict in the archive, for the nodes to report (see
    /// [`record`]): the command does, a test that holds the archive as it is
    /// does not. [`publish`] does it.
    pub record: bool,
    /// Where progress is told, as lines of JSON.
    pub log: Log,
}

impl Config {
    /// A drill of `archive` against `follower`, restoring inside `scratch`, with
    /// the specification's numbers.
    #[must_use]
    pub fn new(archive: ArchiveBackend, follower: FollowerConfig, scratch: PathBuf) -> Self {
        Self {
            archive,
            retention: Policy::DEFAULT,
            follower,
            scratch,
            seed: clock_seed(),
            position: None,
            edges: false,
            searches: 50,
            max_restore: Duration::from_mins(30),
            patience: Duration::from_secs(60),
            attempts: 3,
            node_config: None,
            preset: None,
            threads: std::thread::available_parallelism().map_or(2, usize::from),
            follower_threads: 1,
            keep: false,
            record: true,
            log: Log::off(),
        }
    }
}

/// A seed from the clock and the process.
fn clock_seed() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(1, |d| d.as_nanos() as u64);
    nanos ^ (u64::from(std::process::id()) << 40)
}

/// A small generator (splitmix64) that the seed fixes.
pub(crate) struct Rng(u64);

impl Rng {
    pub(crate) fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub(crate) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// A directory the drill made, removed when it is dropped unless it is kept.
struct Dir {
    path: PathBuf,
    keep: bool,
}

impl Dir {
    fn new(path: PathBuf, keep: bool) -> Result<Self, String> {
        fs::create_dir_all(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        Ok(Self { path, keep })
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        if !self.keep {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

/// The file in a run's directory that `--keep` leaves for [`sweep`].
const KEPT: &str = "keep";

/// Hold `scratch` for a drill, having removed what killed drills left in it.
/// A drill holds it shared while it runs, so the sweep, which takes it alone,
/// does not run while there is another. The hold ends with the file returned,
/// or with the process.
fn claim(scratch: &Path, log: &Log) -> Result<fs::File, String> {
    let fail = |e: std::io::Error| format!("{}: {e}", scratch.display());
    fs::create_dir_all(scratch).map_err(fail)?;
    let held = fs::File::open(scratch).map_err(fail)?;
    if held.try_lock().is_ok() {
        sweep(scratch, log);
        held.unlock().map_err(fail)?;
    }
    held.lock_shared().map_err(fail)?;
    Ok(held)
}

/// Remove the run directories of `scratch` that were not asked to be kept. A
/// drill that was killed, or ran out of memory, never removed its own, and it
/// holds restored catalogs.
fn sweep(scratch: &Path, log: &Log) {
    let Ok(entries) = fs::read_dir(scratch) else {
        return;
    };
    let number = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    for entry in entries.flatten() {
        let name = entry.file_name();
        let run = name
            .to_str()
            .and_then(|name| name.strip_prefix("drill-")?.split_once('-'))
            .is_some_and(|(stamp, pid)| number(stamp) && number(pid));
        let path = entry.path();
        // `file_type` does not follow a link.
        if run && entry.file_type().is_ok_and(|t| t.is_dir()) && !path.join(KEPT).exists() {
            let shown = path.display().to_string();
            match fs::remove_dir_all(&path) {
                Ok(()) => log.info("drill_swept", &[("path", shown.as_str().into())]),
                Err(e) => log.error(
                    "drill_sweep_failed",
                    &[
                        ("path", shown.as_str().into()),
                        ("error", e.to_string().as_str().into()),
                    ],
                ),
            }
        }
    }
}

/// Reset the process's peak resident size, so that the next restore's is its
/// own. Best effort: only Linux has the file.
fn reset_peak() {
    let _ = fs::write("/proc/self/clear_refs", "5");
}

/// The most resident memory the process has held, in MiB.
fn peak_rss_mib() -> Option<u64> {
    let status = fs::read_to_string("/proc/self/status").ok()?;
    status
        .lines()
        .find_map(|l| {
            l.strip_prefix("VmHWM:")?
                .trim()
                .strip_suffix("kB")?
                .trim()
                .parse::<u64>()
                .ok()
        })
        .map(|kib| kib >> 10)
}

/// What one restore of a drill is to make.
struct Wanted {
    name: String,
    target: Target,
    base: Option<u64>,
}

/// A restore that was made: its directory (removed when this is dropped), and
/// what the restore said.
struct Made {
    summary: restore::Summary,
    catalog: PathBuf,
    _dir: Dir,
}

/// What the drill holds across its restores.
struct Drill<'a, A> {
    archive: &'a A,
    config: &'a Config,
    run: PathBuf,
    group: bool,
    /// The moment the archive's retention is read at: the start of the drill, so
    /// that a window that slides while the drill runs does not move its targets.
    at: SystemTime,
    follower: Follower,
    queries: Option<Vec<Query>>,
}

/// Restore, compare, and say whether it all held.
pub async fn run(config: &Config) -> Verdict {
    let started = Instant::now();
    let began = SystemTime::now();
    let mut verdict = Verdict {
        event: "drill",
        pass: false,
        started: restore::time::format(began),
        seed: config.seed,
        total_ms: 0,
        limit_seconds: config.max_restore.as_secs(),
        archive: None,
        follower: None,
        restores: Vec::new(),
        failures: Vec::new(),
    };
    config.log.info(
        "drill_started",
        &[
            ("seed", config.seed.into()),
            ("limit_seconds", config.max_restore.as_secs().into()),
            ("edges", config.edges.into()),
        ],
    );
    if let Err(why) = drill(config, began, &mut verdict).await {
        verdict.failures.push(why);
    }
    for restore in &verdict.restores {
        verdict.failures.extend(restore.failures());
    }
    let has = |name: &str| verdict.restores.iter().any(|r| r.name == name);
    verdict.pass = verdict.failures.is_empty() && has("latest") && has("random");
    verdict.total_ms = millis(started.elapsed());
    config.log.info(
        "drill_finished",
        &[
            ("pass", verdict.pass.into()),
            ("failures", verdict.failures.len().into()),
            ("total_ms", verdict.total_ms.into()),
        ],
    );
    verdict
}

/// Put the verdict of the drill that began at `at` (Unix seconds) in the archive,
/// in the record the nodes read (see [`record`]): after the record that was there,
/// whose time of the last drill that passed it keeps.
///
/// # Errors
///
/// The archive could not be opened or written: the message says which.
pub async fn publish(config: &Config, verdict: &Verdict, at: u64) -> Result<(), String> {
    let archive = config.archive.open(0)?;
    fs::create_dir_all(&config.scratch)
        .map_err(|e| format!("{}: {e}", config.scratch.display()))?;
    let scratch = config
        .scratch
        .join(format!("record-{at}-{}.json", std::process::id()));
    // A record that cannot be read is not a reason to leave no record: the
    // drill that was just made is the news.
    let before = record::read(&archive, &scratch)
        .await
        .unwrap_or_else(|why| {
            config
                .log
                .warn("drill_record_unreadable", &[("error", why.as_str().into())]);
            None
        });
    let record = record::Record::of(verdict, at, before.as_ref());
    record::write(&archive, &scratch, &record).await?;
    config.log.info(
        "drill_recorded",
        &[("at", at.into()), ("pass", record.pass.into())],
    );
    Ok(())
}

#[allow(clippy::too_many_lines, reason = "the drill's steps, in order")]
async fn drill(config: &Config, began: SystemTime, verdict: &mut Verdict) -> Result<(), String> {
    if config.searches == 0 {
        return Err("--searches must be at least 1".into());
    }
    let archive = config.archive.open(0)?;
    let follower = Follower::new(&config.follower)?;
    let stamp = began.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
    let _held = claim(&config.scratch, &config.log)?;
    let run = Dir::new(
        config
            .scratch
            .join(format!("drill-{stamp}-{}", std::process::id())),
        config.keep,
    )?;
    if config.keep {
        fs::write(run.path.join(KEPT), "").map_err(|e| e.to_string())?;
    }
    verdict.follower = Some(FollowerFacts {
        url: follower.url().to_owned(),
        state: None,
    });
    match follower.state().await {
        Ok(state) => {
            if let Some(facts) = &mut verdict.follower {
                facts.state = state;
            }
        }
        Err(e) => verdict
            .failures
            .push(format!("follower: cannot reach the live node: {e}")),
    }

    // The archive as it stands, read once: the moment retention is read at, the
    // checkpoints it keeps, and the end of it.
    let now = SystemTime::now();
    let points = checkpoints::list(&archive, None)
        .await
        .map_err(|e| format!("archive: listing the checkpoints: {e}"))?;
    if points.is_empty() {
        return Err("archive: it holds no archived checkpoint, so there is nothing to restore (is this the archive, bucket and prefix the group wrote to?)".into());
    }
    let newest = points.iter().map(|p| p.modified).max().unwrap_or(now);
    let at = now.max(newest);
    let kept = retention::plan(&points, at, &config.retention, |_| true);
    fs::create_dir_all(run.path.join("plan")).map_err(|e| e.to_string())?;
    let planned = restore::plan(
        &archive,
        Target::Latest,
        &run.path.join("plan"),
        &config.retention,
        at,
    )
    .await
    .map_err(|e| format!("archive: planning the latest point: {e}"))?;
    let _ = fs::remove_dir_all(run.path.join("plan"));
    verdict.archive = Some(ArchiveFacts {
        end: Some(planned.archive_end),
        checkpoints: kept.checkpoints().len(),
        oldest_checkpoint: kept.checkpoints().first().map(|k| k.index),
        newest_checkpoint: kept.checkpoints().last().map(|k| k.index),
        log_floor: kept.log_floor(),
        group: Some(planned.description.group),
    });

    let mut drill = Drill {
        archive: &archive,
        config,
        run: run.path.clone(),
        group: planned.description.group,
        at,
        follower,
        queries: None,
    };

    // 1. The latest point, against the live node.
    for attempt in 1..=config.attempts.max(1) {
        let (report, moved) = drill.latest(attempt).await;
        verdict.restores.push(report);
        if !moved {
            break;
        }
        // A restore that was beaten by a write is not a verdict of its own.
        if attempt < config.attempts.max(1)
            && let Some(last) = verdict.restores.pop()
        {
            config.log.info(
                "drill_latest_moved",
                &[
                    ("attempt", u64::from(attempt).into()),
                    ("detail", last.checks.digests.detail.as_str().into()),
                ],
            );
        }
    }

    // 2. A random point of the window, restored twice.
    match choose(&kept, planned.archive_end, config) {
        Ok((position, older)) => {
            let reports = drill.random(position, older).await;
            verdict.restores.extend(reports);
        }
        Err(why) => verdict.failures.push(format!("random: {why}")),
    }

    // 3. What the collector must keep.
    if config.edges {
        for (name, position) in edges(&kept) {
            let report = drill.edge(name, position).await;
            verdict.restores.push(report);
        }
    }
    drop(run);
    Ok(())
}

/// The random point and the checkpoint before the one it starts from, if the
/// window has one.
///
/// # Errors
///
/// The archive keeps no checkpoint the window could start from, or the position
/// asked for is not one it can restore.
fn choose(kept: &Kept, end: u64, config: &Config) -> Result<(u64, Option<u64>), String> {
    let floor = kept.log_floor();
    let usable: Vec<u64> = kept
        .checkpoints()
        .iter()
        .map(|k| k.index)
        .filter(|&index| floor.is_none_or(|f| index >= f))
        .collect();
    let Some(&first) = usable.first() else {
        return Err("the archive keeps no checkpoint that the window starts from".into());
    };
    // From the second checkpoint on, an older one is there to start from too.
    let low = usable.get(1).copied().unwrap_or(first);
    if end < low {
        return Err(format!(
            "the archive ends at position {end}, below the checkpoint at {low}"
        ));
    }
    let position = config.position.unwrap_or_else(|| {
        let mut rng = Rng::new(config.seed);
        low + rng.next() % (end - low + 1)
    });
    let Some(base) = kept.checkpoint_for(position).map(|k| k.index) else {
        return Err(format!(
            "position {position} is not one the archive keeps a checkpoint for"
        ));
    };
    let older = usable.iter().rev().copied().find(|&index| index < base);
    Ok((position, older))
}

/// The positions the collector must keep restorable: the oldest of the window
/// (the log floor, or the first checkpoint while the whole log is kept), and the
/// newest checkpoint that only the daily rule keeps and the newest that only the
/// monthly rule keeps: outside the window, and not the anchor that the window's
/// log starts from. A position is named once.
fn edges(kept: &Kept) -> Vec<(&'static str, u64)> {
    let mut found: Vec<(&'static str, u64)> = Vec::new();
    let oldest = kept
        .log_floor()
        .or_else(|| kept.checkpoints().first().map(|k| k.index));
    if let Some(position) = oldest {
        found.push(("oldest_of_window", position));
    }
    let newest_of = |pick: fn(&retention::Why) -> bool| {
        kept.checkpoints()
            .iter()
            .rev()
            .find(|k| pick(&k.why) && !k.why.window && !k.why.anchor)
            .map(|k| k.index)
    };
    if let Some(position) = newest_of(|why| why.daily) {
        found.push(("newest_daily", position));
    }
    if let Some(position) = newest_of(|why| why.monthly) {
        found.push(("newest_monthly", position));
    }
    let mut seen = Vec::new();
    found.retain(|&(_, position)| {
        let new = !seen.contains(&position);
        seen.push(position);
        new
    });
    found
}

/// The query string of a search: the preset, if one is named.
fn preset_query(config: &Config) -> String {
    config
        .preset
        .as_ref()
        .map_or_else(String::new, |name| format!("?preset={name}"))
}

impl<A: Archive> Drill<'_, A> {
    /// Make the restore `wanted`, and fill what it says into `report`: the
    /// restore itself, the position and the time.
    async fn make(&self, wanted: &Wanted, report: &mut Restore) -> Option<Made> {
        let dir = match Dir::new(self.run.join(&wanted.name), self.config.keep) {
            Ok(dir) => dir,
            Err(e) => {
                report.checks.restore = Check::fail(e);
                return None;
            }
        };
        let catalog = dir.path.join("catalog");
        let mut restoring = restore::Config::new(self.config.archive.clone(), wanted.target);
        restoring.retention = self.config.retention;
        restoring.from_checkpoint = wanted.base;
        restoring.now = Some(self.at);
        restoring.log = self.config.log.clone();
        restoring.scratch = Some(dir.path.join("chunks"));
        if self.group {
            restoring.checkpoint = Some(catalog.clone());
        } else {
            restoring.node = Some(NodeDirs {
                store: catalog.clone(),
                wal: dir.path.join("wal"),
                node_id: None,
                vote_term: None,
            });
        }
        self.config.log.info(
            "drill_restore_started",
            &[
                ("name", wanted.name.as_str().into()),
                ("target", report.target.as_str().into()),
            ],
        );
        reset_peak();
        let made = restore::restore(self.archive, &restoring).await;
        report.peak_rss_mib = peak_rss_mib();
        let summary = match made {
            Ok(summary) => summary,
            Err(e) => {
                report.checks.restore = Check::fail(e.to_string());
                return None;
            }
        };
        if !self.fill(wanted, &summary, report) {
            return None;
        }
        Some(Made {
            catalog,
            summary,
            _dir: dir,
        })
    }

    /// What a restore says of itself, in `report`, with the position and the
    /// time held to what was asked. False when the restore made nothing.
    fn fill(&self, wanted: &Wanted, summary: &restore::Summary, report: &mut Restore) -> bool {
        let Some(restored) = &summary.restored else {
            report.checks.restore = Check::fail("the restore made nothing");
            return false;
        };
        let timings = &summary.timings;
        report.checkpoint = Some(summary.plan.point.index);
        report.chunks = summary.plan.chunks.len();
        report.log_bytes = summary.plan.log_bytes;
        report.position = Some(restored.position.index);
        report.operations = Some(restored.operations);
        report.live_references = Some(restored.live_references);
        report.postings = Some(restored.postings);
        report.restore_ms = Some(millis(timings.total));
        report.phases = Some(Phases {
            plan: millis(timings.plan),
            download: millis(timings.download),
            verify: millis(timings.verify),
            open: millis(timings.open),
            replay: millis(timings.replay),
            save: millis(timings.checkpoint),
            verify_result: millis(timings.verify_result),
        });
        report.checks.restore = Check::pass(format!(
            "from the checkpoint at position {}, {} records of {} chunks",
            summary.plan.point.index,
            restored.entries,
            summary.plan.chunks.len()
        ));
        // The position the restore ended at is the one asked for: the position
        // itself, or the end of the archive for the latest point.
        let wanted_position = match wanted.target {
            Target::Position(n) => n,
            Target::Latest => summary.plan.archive_end,
            Target::Time(_) => summary.plan.position,
        };
        report.checks.position = Check::of(
            restored.position.index == wanted_position,
            format!(
                "the restore ended at position {}, the target is {}",
                restored.position.index, wanted_position
            ),
        );
        report.checks.time = Check::of(
            timings.total < self.config.max_restore,
            format!(
                "{:.1} s against {} s",
                timings.total.as_secs_f64(),
                self.config.max_restore.as_secs()
            ),
        );
        self.config.log.info(
            "drill_restore_finished",
            &[
                ("name", wanted.name.as_str().into()),
                ("position", restored.position.index.into()),
                ("ms", millis(timings.total).into()),
            ],
        );
        true
    }

    /// The verifier on what was made, and a node over it.
    async fn open(&self, made: &Made, name: &str, report: &mut Restore) -> Option<Local> {
        let catalog = made.catalog.clone();
        let verified = tokio::task::spawn_blocking(move || verify::dir(&catalog)).await;
        match verified {
            Ok(verified) if verified.is_clean() => {
                report.checks.verifier = Check::pass(format!(
                    "{} files, {} bytes, no fault",
                    verified.files_verified, verified.bytes_verified
                ));
            }
            Ok(verified) => {
                let first: Vec<String> = verified
                    .faults
                    .iter()
                    .take(3)
                    .map(ToString::to_string)
                    .collect();
                report.checks.verifier = Check::fail(format!(
                    "{} faults: {}",
                    verified.faults.len(),
                    first.join("; ")
                ));
                return None;
            }
            Err(e) => {
                report.checks.verifier = Check::fail(format!("the verifier failed: {e}"));
                return None;
            }
        }
        match Local::start(
            &made.catalog,
            name,
            self.config.node_config.as_deref(),
            self.config.threads.min(4),
        )
        .await
        {
            Ok(local) => {
                report.serve_ms = Some(millis(local.started_in));
                Some(local)
            }
            Err(e) => {
                report.checks.restore =
                    Check::fail(format!("the restored catalog cannot be served: {e}"));
                None
            }
        }
    }

    /// The fixed searches, cut from the catalog of `made` the first time.
    async fn queries(&mut self, made: &Made) -> Result<Vec<Query>, String> {
        if self.queries.is_none() {
            let (dir, count, seed, threads) = (
                made.catalog.clone(),
                self.config.searches,
                self.config.seed,
                self.config.threads,
            );
            let derived =
                tokio::task::spawn_blocking(move || queries::derive(&dir, count, seed, threads))
                    .await
                    .map_err(|e| format!("deriving the searches failed: {e}"))??;
            self.queries = Some(derived);
        }
        Ok(self.queries.clone().unwrap_or_default())
    }

    /// The latest point of the archive, against the live node. The second value
    /// says the live node had gone beyond the restored position, and the
    /// restore can be made again.
    async fn latest(&mut self, attempt: u32) -> (Restore, bool) {
        let wanted = Wanted {
            name: format!("latest-{attempt}"),
            target: Target::Latest,
            base: None,
        };
        let mut report = Restore::new("latest", Target::Latest.to_string());
        report.compared_with = Some("follower");
        let Some(made) = self.make(&wanted, &mut report).await else {
            return (report, false);
        };
        let Some(local) = self.open(&made, "restored", &mut report).await else {
            return (report, false);
        };
        let began = Instant::now();
        let moved = match self.queries(&made).await {
            Err(e) => {
                report.checks.searches = Check::fail(e);
                false
            }
            Ok(queries) => {
                let position = made.summary.plan.position;
                self.against_follower(&local, position, &queries, &mut report)
                    .await
            }
        };
        report.compare_ms = Some(millis(began.elapsed()));
        local.stop().await;
        (report, moved)
    }

    /// Hold `local` (the restored catalog, at `position`) to the live node.
    async fn against_follower(
        &self,
        local: &Local,
        position: u64,
        queries: &[Query],
        report: &mut Restore,
    ) -> bool {
        let query = preset_query(self.config);
        let threads = self.config.threads;
        let follower = &self.follower;
        let unreachable = |e: String, report: &mut Restore| {
            report.checks.digests = Check::fail(format!("the live node: {e}"));
            report.checks.searches = Check::fail(format!("the live node: {e}"));
        };
        // The live node must hold the restored position.
        let deadline = Instant::now() + self.config.patience;
        loop {
            match follower.position(&query).await {
                Ok(Some(there)) if there == position => break,
                Ok(Some(there)) if there > position => {
                    let why = format!(
                        "the live node is at position {there}, beyond the restored {position}: it takes writes"
                    );
                    report.checks.digests = Check::fail(why.clone());
                    report.checks.searches = Check::fail(why);
                    return true;
                }
                Ok(Some(there)) if Instant::now() >= deadline => {
                    let why = format!(
                        "the live node is at position {there}, behind the restored {position}, after {} s",
                        self.config.patience.as_secs()
                    );
                    report.checks.digests = Check::fail(why.clone());
                    report.checks.searches = Check::fail(why);
                    return false;
                }
                Ok(Some(_)) => tokio::time::sleep(Duration::from_millis(500)).await,
                Ok(None) => {
                    let why = "the live node reports no log position: it is not a node that applies a log";
                    report.checks.digests = Check::fail(why);
                    report.checks.searches = Check::fail(why);
                    return false;
                }
                Err(e) => {
                    unreachable(e, report);
                    return false;
                }
            }
        }
        let digests =
            compare::digests(local, follower, (threads, self.config.follower_threads)).await;
        let mut moved = false;
        match digests {
            Ok(digests) => {
                report.checks.digests = digests_check(&digests, position);
                report.digests = Some(digests);
            }
            Err(e) => {
                unreachable(e, report);
                return false;
            }
        }
        // Still there after the pass?
        match follower.position(&query).await {
            Ok(Some(there)) if there == position => {}
            Ok(there) => {
                let why = format!(
                    "the live node moved during the comparison: position {there:?}, restored {position}"
                );
                if report.checks.digests.status == Status::Pass {
                    report.checks.digests = Check::fail(why.clone());
                }
                report.checks.searches = Check::fail(why);
                return matches!(there, Some(there) if there > position);
            }
            Err(e) => {
                unreachable(e, report);
                return false;
            }
        }
        match compare::searches(local, follower, queries, &query, Some(position)).await {
            Ok(searches) => {
                moved = searches.moved > 0;
                report.checks.searches = searches_check(&searches);
                report.searches = Some(searches);
            }
            Err(e) => report.checks.searches = Check::fail(format!("the live node: {e}")),
        }
        moved
    }

    /// A random position, restored from the newest checkpoint at or before it
    /// and from the one before that, and the two held to each other.
    async fn random(&mut self, position: u64, older: Option<u64>) -> Vec<Restore> {
        let target = Target::Position(position);
        let mut first = Restore::new("random", target.to_string());
        let mut second = Restore::new("random_older_base", target.to_string());
        let mut reports = Vec::new();
        let made = self
            .make(
                &Wanted {
                    name: "random".into(),
                    target,
                    base: None,
                },
                &mut first,
            )
            .await;
        let Some(made_first) = made else {
            reports.push(first);
            return reports;
        };
        let local_first = self.open(&made_first, "restored", &mut first).await;
        let Some(base) = older else {
            let why = "the window has one checkpoint to start from, so there is no second route";
            first.checks.digests = Check::skipped(why);
            first.checks.searches = Check::skipped(why);
            if let Some(local) = local_first {
                self.fingerprint(&local, &mut first).await;
                local.stop().await;
            }
            reports.push(first);
            return reports;
        };
        second.checkpoint = Some(base);
        // What the first answers is taken now, and its node stopped: two
        // catalogs served at once, or one served while the other is replayed,
        // are twice the directories of one.
        let began = Instant::now();
        let query = preset_query(self.config);
        let recorded = match local_first {
            Some(local) => Some(self.record(local, &made_first, &query).await),
            None => None,
        };
        let recording = began.elapsed();
        let made = self
            .make(
                &Wanted {
                    name: "random-older".into(),
                    target,
                    base: Some(base),
                },
                &mut second,
            )
            .await;
        let local_second = match &made {
            Some(made) => self.open(made, "older_base", &mut second).await,
            None => None,
        };
        first.compared_with = Some("older_checkpoint");
        let why = "compared with the same position restored from the older checkpoint";
        second.checks.digests = Check::skipped(why);
        second.checks.searches = Check::skipped(why);
        let began = Instant::now();
        match (recorded, &local_second) {
            (Some(Ok((a, queries))), Some(b)) => {
                let threads = self.config.threads;
                match compare::digests(&a, b, (threads, threads)).await {
                    Ok(digests) => {
                        first.checks.digests = digests_check(&digests, position);
                        first.digests = Some(digests);
                    }
                    Err(e) => first.checks.digests = Check::fail(e),
                }
                match compare::searches(&a, b, &queries, &query, None).await {
                    Ok(searches) => {
                        first.checks.searches = searches_check(&searches);
                        first.searches = Some(searches);
                    }
                    Err(e) => first.checks.searches = Check::fail(e),
                }
            }
            (Some(Err(e)), _) => {
                first.checks.digests = Check::fail(e.clone());
                first.checks.searches = Check::fail(e);
            }
            _ => {
                let why = "the second route did not restore, so the two cannot be compared";
                first.checks.digests = Check::fail(why);
                first.checks.searches = Check::fail(why);
            }
        }
        first.compare_ms = Some(millis(recording + began.elapsed()));
        if let Some(local) = local_second {
            local.stop().await;
        }
        reports.push(first);
        reports.push(second);
        reports
    }

    /// All that the comparison asks of `local`, the node over `made`, which is
    /// stopped once it has answered; with the searches that were asked.
    async fn record(
        &mut self,
        local: Local,
        made: &Made,
        query: &str,
    ) -> Result<(compare::Recorded, Vec<Query>), String> {
        let recorded = match self.queries(made).await {
            Ok(queries) => compare::record(&local, self.config.threads, &queries, query)
                .await
                .map(|recorded| (recorded, queries)),
            Err(e) => Err(e),
        };
        local.stop().await;
        recorded
    }

    /// A position the collector must keep restorable: restored and held to the
    /// verifier, the position and the time.
    async fn edge(&mut self, name: &'static str, position: u64) -> Restore {
        let target = Target::Position(position);
        let mut report = Restore::new(name, target.to_string());
        let why =
            "nothing to compare a point this old with; its digests' SHA-256 is in the verdict";
        let made = self
            .make(
                &Wanted {
                    name: name.to_owned(),
                    target,
                    base: None,
                },
                &mut report,
            )
            .await;
        let Some(made) = made else {
            return report;
        };
        report.checks.digests = Check::skipped(why);
        report.checks.searches = Check::skipped(why);
        if let Some(local) = self.open(&made, "restored", &mut report).await {
            self.fingerprint(&local, &mut report).await;
            local.stop().await;
        }
        report
    }

    /// The digests of `local` hashed, for a report that has nothing to compare
    /// them with.
    async fn fingerprint(&self, local: &Local, report: &mut Restore) {
        let began = Instant::now();
        let hashed = compare::fingerprint(local, self.config.threads).await;
        report.compare_ms = Some(millis(began.elapsed()));
        match hashed {
            Ok(digests) => report.digests = Some(digests),
            Err(e) => {
                report.checks.restore = Check::fail(format!("the digests of the restore: {e}"));
            }
        }
    }
}

fn digests_check(digests: &DigestReport, position: u64) -> Check {
    Check::of(
        digests.equal(),
        if digests.equal() {
            format!(
                "{} lines equal, at position {position}, SHA-256 {}",
                digests.lines, digests.sha256
            )
        } else {
            format!(
                "{} keys differ, {} are only in the restore, {} only in the other ({} and {} lines); first: {}",
                digests.differing,
                digests.only_here,
                digests.only_there,
                digests.lines,
                digests.other_lines,
                digests.examples.first().map_or("-", String::as_str)
            )
        },
    )
}

fn searches_check(searches: &SearchReport) -> Check {
    Check::of(
        searches.equal_all(),
        if searches.equal_all() {
            format!(
                "{} of {} searches equal, {} with candidates, {} of {} clips found their reference",
                searches.equal,
                searches.run,
                searches.with_candidates,
                searches.found_source,
                searches.clips
            )
        } else if searches.moved > 0 {
            format!(
                "the live node moved: {} of {} answers were of another position",
                searches.moved, searches.run
            )
        } else {
            format!(
                "{} of {} searches differ; first: {}",
                searches.differing,
                searches.run,
                searches.examples.first().map_or("-", String::as_str)
            )
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_leftovers_of_runs_are_swept_and_only_when_no_drill_runs() {
        let scratch = std::env::temp_dir().join(format!("hashtally-sweep-{}", std::process::id()));
        let _ = fs::remove_dir_all(&scratch);
        let dir = |name: &str| scratch.join(name);
        for name in ["drill-1-1", "drill-2-7", "drill-record", "other"] {
            fs::create_dir_all(dir(name).join("latest")).expect("a directory");
        }
        fs::write(dir("drill-2-7").join(KEPT), "").expect("the marker");

        let running = claim(&scratch, &Log::off()).expect("the first drill");
        assert!(!dir("drill-1-1").exists());
        for kept in ["drill-2-7", "drill-record", "other"] {
            assert!(dir(kept).exists(), "{kept}");
        }

        // Beside a drill that runs, nothing goes: it may be that drill's.
        fs::create_dir_all(dir("drill-3-1")).expect("a directory");
        drop(claim(&scratch, &Log::off()).expect("a second drill"));
        assert!(dir("drill-3-1").exists());
        drop(running);
        drop(claim(&scratch, &Log::off()).expect("the next drill"));
        assert!(!dir("drill-3-1").exists());
        let _ = fs::remove_dir_all(&scratch);
    }
}
