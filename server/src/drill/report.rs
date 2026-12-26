//! The verdict of a drill: one JSON object that says whether it passed, and for
//! each restore the five conditions of the specification (the verifier, the
//! position, the digests, the searches, the time) with what each saw.

use serde::Serialize;

use super::compare::{DigestReport, SearchReport};

/// How one condition came out.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    /// Held.
    Pass,
    /// Did not hold.
    Fail,
    /// Not asked of this restore, or not reachable (the detail says which).
    Skipped,
}

/// A condition, its outcome and what it saw.
#[derive(Clone, Debug, Serialize)]
pub struct Check {
    /// Whether it held.
    pub status: Status,
    /// What it saw, in words.
    pub detail: String,
}

impl Check {
    pub(super) fn pass(detail: impl Into<String>) -> Self {
        Self {
            status: Status::Pass,
            detail: detail.into(),
        }
    }

    pub(super) fn fail(detail: impl Into<String>) -> Self {
        Self {
            status: Status::Fail,
            detail: detail.into(),
        }
    }

    pub(super) fn skipped(detail: impl Into<String>) -> Self {
        Self {
            status: Status::Skipped,
            detail: detail.into(),
        }
    }

    pub(super) fn of(held: bool, detail: impl Into<String>) -> Self {
        if held {
            Self::pass(detail)
        } else {
            Self::fail(detail)
        }
    }
}

/// The conditions of one restore.
#[derive(Clone, Debug, Serialize)]
pub struct Checks {
    /// The restore ran to its end: every file the checkpoint names, every chunk
    /// of the log it needs, in one history. A restore that is refused or fails
    /// is this and nothing else.
    pub restore: Check,
    /// The directory verifier, run by the drill on the directory it was given:
    /// every checksum and every structural check.
    pub verifier: Check,
    /// The position the restore ended at is the target.
    pub position: Check,
    /// The reference digests equal those of what the restore is compared with.
    pub digests: Check,
    /// The fixed searches give the same answers.
    pub searches: Check,
    /// The restore took less than the limit.
    pub time: Check,
}

impl Checks {
    pub(super) fn skipped(why: &str) -> Self {
        Self {
            restore: Check::skipped(why),
            verifier: Check::skipped(why),
            position: Check::skipped(why),
            digests: Check::skipped(why),
            searches: Check::skipped(why),
            time: Check::skipped(why),
        }
    }

    fn all(&self) -> [(&'static str, &Check); 6] {
        [
            ("restore", &self.restore),
            ("verifier", &self.verifier),
            ("position", &self.position),
            ("digests", &self.digests),
            ("searches", &self.searches),
            ("time", &self.time),
        ]
    }
}

/// Where a restore's time went, in milliseconds.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct Phases {
    /// Listing the archive and choosing.
    pub plan: u64,
    /// Downloading the checkpoint.
    pub download: u64,
    /// Verifying it as downloaded.
    pub verify: u64,
    /// Opening it.
    pub open: u64,
    /// Replaying the log (its download overlaps it).
    pub replay: u64,
    /// Saving the result.
    pub save: u64,
    /// Verifying the result.
    pub verify_result: u64,
}

/// One restore the drill made, and what was found.
#[derive(Clone, Debug, Serialize)]
pub struct Restore {
    /// What it is: `latest`, `random`, `random_older_base`, `oldest_of_window`,
    /// `newest_daily` or `newest_monthly`.
    pub name: String,
    /// What it was asked to restore to.
    pub target: String,
    /// What the digests and the searches were compared with: `follower`, or
    /// `older_checkpoint` (the same position restored from the checkpoint before
    /// the one the restore starts from); none where nothing could be.
    pub compared_with: Option<&'static str>,
    /// The log position it ended at.
    pub position: Option<u64>,
    /// The position of the checkpoint it started from.
    pub checkpoint: Option<u64>,
    /// Chunks of the log it read, and their bytes.
    pub chunks: usize,
    /// See `chunks`.
    pub log_bytes: u64,
    /// Records applied, and references and rows of the result.
    pub operations: Option<u64>,
    /// See `operations`.
    pub live_references: Option<u64>,
    /// See `operations`.
    pub postings: Option<u64>,
    /// How long the restore command's work took (the limit's measure), and the
    /// phases of it.
    pub restore_ms: Option<u64>,
    /// See `restore_ms`.
    pub phases: Option<Phases>,
    /// How long a node took to start serving the restored catalog, read only.
    pub serve_ms: Option<u64>,
    /// How long the comparison took: the digests, and for the latest point the
    /// searches' derivation and the searches. What the drill costs beyond the
    /// restore.
    pub compare_ms: Option<u64>,
    /// The most memory the process held while it restored (resident, MiB).
    pub peak_rss_mib: Option<u64>,
    /// The digests compared.
    pub digests: Option<DigestReport>,
    /// The searches compared.
    pub searches: Option<SearchReport>,
    /// The five conditions, and whether the restore ran at all.
    pub checks: Checks,
}

impl Restore {
    pub(super) fn new(name: &str, target: String) -> Self {
        Self {
            name: name.to_owned(),
            target,
            compared_with: None,
            position: None,
            checkpoint: None,
            chunks: 0,
            log_bytes: 0,
            operations: None,
            live_references: None,
            postings: None,
            restore_ms: None,
            phases: None,
            serve_ms: None,
            compare_ms: None,
            peak_rss_mib: None,
            digests: None,
            searches: None,
            checks: Checks::skipped("the restore was not made"),
        }
    }

    /// The conditions that failed, as `name.condition: detail`.
    #[must_use]
    pub fn failures(&self) -> Vec<String> {
        self.checks
            .all()
            .into_iter()
            .filter(|(_, check)| check.status == Status::Fail)
            .map(|(condition, check)| format!("{}.{condition}: {}", self.name, check.detail))
            .collect()
    }
}

/// What the archive held when the drill began.
#[derive(Clone, Debug, Serialize)]
pub struct ArchiveFacts {
    /// The newest log position it holds.
    pub end: Option<u64>,
    /// Checkpoints it keeps (by its retention), the oldest and the newest.
    pub checkpoints: usize,
    /// See `checkpoints`.
    pub oldest_checkpoint: Option<u64>,
    /// See `checkpoints`.
    pub newest_checkpoint: Option<u64>,
    /// The position below which no log is kept; none while the whole log is.
    pub log_floor: Option<u64>,
    /// Whether it is a group's archive (its checkpoints record a membership).
    pub group: Option<bool>,
}

/// The live node.
#[derive(Clone, Debug, Serialize)]
pub struct FollowerFacts {
    /// Its address.
    pub url: String,
    /// What it said of its role in the group (`follower`, `leader`, ...).
    pub state: Option<String>,
}

/// The drill's verdict: one JSON object on one line.
#[derive(Clone, Debug, Serialize)]
pub struct Verdict {
    /// Always `drill`.
    pub event: &'static str,
    /// Every condition of every restore held (a condition that was skipped
    /// counts for nothing), and the drill could do what it was asked.
    pub pass: bool,
    /// When it began (UTC, RFC 3339).
    pub started: String,
    /// The seed of its random point.
    pub seed: u64,
    /// How long the drill took, restores and comparisons included.
    pub total_ms: u64,
    /// What a restore may take, in seconds.
    pub limit_seconds: u64,
    /// The archive.
    pub archive: Option<ArchiveFacts>,
    /// The live node.
    pub follower: Option<FollowerFacts>,
    /// The restores, in the order they were made.
    pub restores: Vec<Restore>,
    /// Every condition that failed, and what stopped the drill, each as a
    /// sentence an alert can carry.
    pub failures: Vec<String>,
}
