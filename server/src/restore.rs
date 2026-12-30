//! Restore: a catalog and a log position from the archive, ready for a node or a
//! group to start from. `hashtally-server restore` is this module.
//!
//! A restore takes the newest archived checkpoint at or before its target, the
//! archived log from that checkpoint up to the target, and makes a checkpoint
//! of exactly the state the group (or the node) had at the target:
//!
//! 1. **Plan** ([`plan`]): list the archived checkpoints and the chunks of the
//!    log, resolve the target to a log position, choose the checkpoint and the
//!    chunks, or refuse (below). Nothing but listings and one description is
//!    read, so `--plan` costs a few requests.
//! 2. **Download** the checkpoint's files into an empty directory, in
//!    parallel, each checked against the length the description gives and the
//!    manifest against its SHA-256 and against the description
//!    ([`checkpoints::fetch`]).
//! 3. **Verify** the directory ([`hashtally::verify::dir`]: every checksum, every
//!    structural check). A restore never replays a log onto a catalog that is
//!    damaged: a damaged file that a merge read would be written again, with a
//!    valid checksum.
//! 4. **Replay** the log after the checkpoint, each record once and in order,
//!    through the apply path a node runs ([`Applier`]), so that the result is the
//!    catalog every node has at that position (the determinism the library
//!    promises). Downloading the chunks (one at a time, the next while the last is
//!    applied) overlaps the applying. The first record read is the
//!    checkpoint's own, when the archive holds it, and must be the one the
//!    checkpoint names: a log that disagrees is another history.
//! 5. **Checkpoint**: the catalog and the position are saved (the library's save,
//!    which writes only the segments that are new), with the group's membership
//!    as of the target in the manifest, as a node's checkpoint records it.
//! 6. **Verify** the result.
//! 7. **Seed** the node's directories, if asked: a single node's (its catalog
//!    is the restored directory, and a log that starts after the position), or a
//!    node of a group (`raft::seed`: its store linked from the checkpoint, its
//!    log empty and purged up to the position, a vote in a term above every
//!    term the log has had: without it openraft panics replicating).
//!
//! # Starting a group
//!
//! A restore of a group's archive makes **one checkpoint**, which every node of
//! the new group starts from, and prints the term of the vote to seed. Two ways:
//!
//! - restore once (`--checkpoint DIR`), copy the directory to each node's
//!   volume by any means, and run `hashtally-server seed --checkpoint DIR --store
//!   .. --wal .. --node-id N --vote-term T` on each (the existing command);
//! - or run `restore --store .. --wal .. --node-id N` on each node, which
//!   downloads from the archive itself and seeds in one step: three downloads
//!   in parallel on three hosts, no copy between them. Give each the same
//!   `--at-position` (found by `--plan`), so that every node is seeded at one
//!   position; the vote term is the same on all of them by construction (one
//!   above the highest term of the checkpoint and the log up to the position).
//!
//! The new nodes may have other addresses than the old ones: the membership a
//! checkpoint records holds each member's peer address, so `--member ID=ADDR`
//! (once for each node that moved) replaces the address of member ID in the
//! membership the restored node starts with. A node not named keeps its old
//! address. Then start each node with its usual options, no `--bootstrap` and
//! no `--peer`: the membership is the checkpoint's.
//!
//! **Give the restored group an archive of its own** (another bucket prefix or
//! directory). Its first leader would continue the old archive from its end,
//! and the archiver refuses (`archive_log_blocked`): a position restored earlier
//! than the end of the archive is behind it, and the history the group makes
//! next is not the one the archive holds.
//!
//! A single node's archive restores to a single node: `--store` and `--wal` (the
//! restored catalog is the store; the log starts after the position).
//!
//! # What a restore refuses
//!
//! Each has its own message, and none leaves anything behind:
//!
//! - **no archived checkpoint** (nothing to start from);
//! - **a target before the oldest checkpoint** the archive keeps: its window
//!   (14 days of PITR, with its dailies and monthlies before that) begins there;
//! - **a target outside what the archive keeps**: below the position its log is
//!   kept from, where only the kept checkpoints' own positions are promised
//!   (`archive::retention::plan`; `Kept::checkpoint_for` picks the checkpoint, so a
//!   restore never starts from one that retention dropped and the collector has not
//!   yet deleted), and a time before the window;
//! - **a target past the archive's end**: a position above both the end of the log
//!   and the newest checkpoint, or a time after the newest object the archive
//!   holds, which can say nothing of what came after (ask for `--latest`);
//! - **a gap in the log**: no chunk holds a position the restore needs; the
//!   message says how far the archive does reach from that checkpoint;
//! - **a diverged history**: two checkpoints at one position, two chunks that
//!   end at one position with different last records, or a log whose record at
//!   the checkpoint's position is not the one the checkpoint names;
//! - **a damaged object**: a chunk that is not what its key says, a checkpoint
//!   file of another length than its description, a catalog the verifier
//!   faults.
//!
//! # Times
//!
//! A restore to a time uses the archive's own clock; see [`plan`] for what that
//! gives (no write after the time, every write more than one shipping
//! interval before it) and why no node's clock takes part.
//!
//! # Cost
//!
//! Time: the checkpoint's bytes downloaded and then verified, the log's bytes
//! downloaded as fast as the apply path takes them (about 1.2 ms an upsert of
//! 4,150 rows), a save of the new segments, and a second verification. The
//! README's "Restore" section has the measured breakdown and the extrapolation
//! to the design size. Memory: the apply path's (the store is mapped, not read
//! into memory), one chunk or two (16 MiB each) and the table of the references
//! the log added; the references of the checkpoint are not counted, which a node
//! does when it starts.

mod cli;
mod plan;
pub mod time;

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

use hashtally::{CatalogStore, verify};
use openraft::impls::BasicNode;
use openraft::impls::leader_id_adv::LeaderId;
use tokio::sync::mpsc;

use crate::apply::Applier;
use crate::archive::checkpoints;
use crate::archive::retention::Policy;
use crate::archive::{self, Archive};
use crate::checkpoint;
use crate::log::{Field, Log, Value};
use crate::raft::seed;
use crate::raft::{
    self, BLANK, FINALIZE, MEMBERSHIP, Membership, StateMachine, StoredMembership, finalize_level,
    is_operation_tag,
};
use crate::refs::Refs;
use crate::release;
use crate::wal::{Entry, LogId, Wal};
use crate::{ArchiveBackend, archive::log};

pub use cli::USAGE;
pub use plan::{GRAIN, Plan, Target, plan, plan_from};

/// The most files of a checkpoint downloaded at once unless told otherwise.
pub const DEFAULT_PARALLEL: usize = 8;

/// Chunks that wait to be applied, at most: one being applied, one downloaded,
/// and this many between (16 MiB each).
const READ_AHEAD: usize = 1;

/// Why a restore did not happen.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The options cannot be used, together or with this archive.
    Usage(String),
    /// The archive holds no archived checkpoint: nothing to start from.
    NoCheckpoint,
    /// The target is before the oldest point the archive can restore to.
    BeforeOldest {
        /// What was asked for.
        target: Target,
        /// The position of the oldest archived checkpoint.
        oldest: u64,
        /// For a time: the earliest time the archive can say anything of.
        earliest: Option<SystemTime>,
    },
    /// The target is past what the archive holds.
    PastEnd {
        /// What was asked for.
        target: Target,
        /// The newest position the archive holds.
        end: u64,
        /// For a time: when the newest object of the archive was written.
        end_time: Option<SystemTime>,
    },
    /// The target is outside what the archive's retention keeps: below the
    /// position its log is kept from, where only the kept checkpoints' own
    /// positions can be restored, or a time before its window.
    Outside(String),
    /// No chunk holds a position the restore needs.
    Gap {
        /// The first position nothing holds.
        at: u64,
        /// The position of the checkpoint the restore starts from.
        checkpoint: u64,
        /// The position it was to reach.
        target: u64,
    },
    /// The archive, or the checkpoint and the log, are of more than one
    /// history.
    Diverged(String),
    /// The archive failed.
    Archive(archive::Error),
    /// An archived checkpoint cannot be read.
    Checkpoint(checkpoints::Error),
    /// The archived log cannot be read.
    Log(log::Error),
    /// A local file or directory failed.
    Io {
        /// What was being done.
        op: &'static str,
        /// The path it was done to.
        path: PathBuf,
        /// The system's error.
        source: io::Error,
    },
    /// The checkpoint that was downloaded does not verify.
    Damaged {
        /// The faults the verifier found, the first few of them.
        faults: Vec<String>,
        /// How many there are.
        total: usize,
    },
    /// The log or the checkpoint could not be applied.
    Replay(String),
    /// The node's directories could not be made from the restored checkpoint.
    Seed(String),
}

impl Error {
    fn io(op: &'static str, path: &Path, source: io::Error) -> Self {
        Self::Io {
            op,
            path: path.to_owned(),
            source,
        }
    }

    fn damaged(report: &verify::Report) -> Self {
        Self::Damaged {
            faults: report
                .faults
                .iter()
                .take(5)
                .map(ToString::to_string)
                .collect(),
            total: report.faults.len(),
        }
    }
}

impl fmt::Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Latest => f.write_str("the latest point"),
            Self::Position(n) => write!(f, "position {n}"),
            Self::Time(at) => write!(f, "time {}", time::format(*at)),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Usage(why) | Self::Replay(why) | Self::Outside(why) => f.write_str(why),
            Self::NoCheckpoint => f.write_str(
                "the archive holds no archived checkpoint, so there is nothing to start a restore \
                 from (is this the archive, bucket and prefix the group wrote to?)",
            ),
            Self::BeforeOldest {
                target,
                oldest,
                earliest,
            } => match earliest {
                None => write!(
                    f,
                    "{target} is before the oldest checkpoint the archive keeps, at position \
                     {oldest}: nothing older can be restored (ask for position {oldest} or later)"
                ),
                Some(earliest) => write!(
                    f,
                    "{target} is before the oldest point the archive can restore to: the oldest \
                     checkpoint it keeps is at position {oldest}, and the archive's clock says \
                     nothing of times before {} (ask for a later time)",
                    time::format(*earliest)
                ),
            },
            Self::PastEnd {
                target,
                end,
                end_time,
            } => match end_time {
                None => write!(
                    f,
                    "{target} is past the end of the archive, which holds positions up to {end} \
                     (the end of its log or of its newest checkpoint): ask for --latest, or for a \
                     position up to {end}"
                ),
                Some(end_time) => write!(
                    f,
                    "{target} is after the newest object in the archive, written at {} (position \
                     {end}): the archive says nothing of what came after; ask for --latest to \
                     restore what it holds",
                    time::format(*end_time)
                ),
            },
            Self::Gap {
                at,
                checkpoint,
                target,
            } => write!(
                f,
                "the archived log has a gap: no chunk holds position {at}, which the restore needs \
                 (it starts from the checkpoint at position {checkpoint} and is to reach position \
                 {target}). From that checkpoint the archive reaches position {}: ask for \
                 --at-position {} or for an earlier time",
                at - 1,
                at - 1
            ),
            Self::Diverged(why) => write!(f, "the archive is not of one history: {why}"),
            Self::Archive(e) => write!(f, "the archive: {e}"),
            Self::Checkpoint(e) => write!(f, "{e}"),
            Self::Log(e) => write!(f, "{e}"),
            Self::Io { op, path, source } => write!(f, "{op} {}: {source}", path.display()),
            Self::Damaged { faults, total } => {
                write!(
                    f,
                    "the checkpoint the archive gave does not verify ({total} faults): {}",
                    faults.join("; ")
                )?;
                if *total > faults.len() {
                    write!(f, "; and {} more", total - faults.len())?;
                }
                Ok(())
            }
            Self::Seed(why) => write!(f, "seeding the node from the restored checkpoint: {why}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Archive(e) => Some(e),
            Self::Checkpoint(e) => Some(e),
            Self::Log(e) => Some(e),
            Self::Io { source, .. } => Some(source),
            _ => None,
        }
    }
}

impl From<archive::Error> for Error {
    fn from(e: archive::Error) -> Self {
        Self::Archive(e)
    }
}

impl From<checkpoints::Error> for Error {
    fn from(e: checkpoints::Error) -> Self {
        Self::Checkpoint(e)
    }
}

impl From<log::Error> for Error {
    fn from(e: log::Error) -> Self {
        Self::Log(e)
    }
}

/// The directories of a node that is started from the archive.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeDirs {
    /// The node's `--store`. For a group: made as `seed` makes it. For a single
    /// node: the restored catalog itself.
    pub store: PathBuf,
    /// The node's `--wal`: made, with a log that starts after the position.
    pub wal: PathBuf,
    /// The id the node of a group runs as; none for a single node.
    pub node_id: Option<u64>,
    /// The term of the vote a node of a group starts with, which must be above
    /// every term of its log; none to use one above the highest the restore
    /// saw.
    pub vote_term: Option<u64>,
}

/// What a restore is told.
#[derive(Clone, Debug)]
pub struct Config {
    /// Where the archive is.
    pub archive: ArchiveBackend,
    /// What to restore to.
    pub target: Target,
    /// For a group: the directory the restored checkpoint is made in, to seed
    /// nodes from (`hashtally-server seed`). Not for a single node.
    pub checkpoint: Option<PathBuf>,
    /// A node to seed from the archive.
    pub node: Option<NodeDirs>,
    /// For a group: the peer address each member that moved has now.
    pub members: BTreeMap<u64, String>,
    /// Where chunks of the log are downloaded, one at a time. Default: beside the
    /// output.
    pub scratch: Option<PathBuf>,
    /// Files of the checkpoint downloaded at once.
    pub parallel: usize,
    /// Say what would be restored and stop: nothing is downloaded or made.
    pub plan_only: bool,
    /// Start from the kept checkpoint at this log position instead of the newest
    /// one at or before the target (the restore drill restores one position from
    /// two checkpoints and compares them). Refused when no kept checkpoint is at
    /// the position, it is after the target, or the log after it is not kept.
    pub from_checkpoint: Option<u64>,
    /// What the archive keeps, as the group that wrote it set its retention
    /// (`--archive-keep-log-days` and the other two): a restore starts only from
    /// a checkpoint that policy keeps, and refuses a target outside it. The
    /// defaults of a node.
    pub retention: Policy,
    /// The moment retention is read at; none for this host's clock now.
    pub now: Option<SystemTime>,
    /// Where progress is told, as lines of JSON.
    pub log: Log,
}

impl Config {
    /// A restore of `target` from `archive` that makes nothing yet: add an
    /// output (`checkpoint` or `node`), or set `plan_only`.
    #[must_use]
    pub fn new(archive: ArchiveBackend, target: Target) -> Self {
        Self {
            archive,
            target,
            checkpoint: None,
            node: None,
            members: BTreeMap::new(),
            scratch: None,
            parallel: DEFAULT_PARALLEL,
            plan_only: false,
            from_checkpoint: None,
            retention: Policy::DEFAULT,
            now: None,
            log: Log::off(),
        }
    }
}

/// Where the time went. The phases follow each other, but the log's download
/// overlaps its apply: `replay` is the whole of that stretch, and the two beside
/// it say what it was spent on (the one that is nearer to `replay` is the limit).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Timings {
    /// Listing the archive and choosing.
    pub plan: Duration,
    /// Downloading the checkpoint's files.
    pub download: Duration,
    /// Verifying the checkpoint as downloaded.
    pub verify: Duration,
    /// Opening the store (reading its manifest and keys).
    pub open: Duration,
    /// The replay from the first chunk asked for to the last record applied.
    pub replay: Duration,
    /// Within the replay: getting and checking chunks.
    pub log_download: Duration,
    /// Within the replay: applying records.
    pub apply: Duration,
    /// Saving the restored catalog.
    pub checkpoint: Duration,
    /// Verifying the restored catalog.
    pub verify_result: Duration,
    /// Seeding the node's directories.
    pub seed: Duration,
    /// All of it.
    pub total: Duration,
}

/// What a restore made.
#[derive(Clone, Debug)]
pub struct Restored {
    /// The log id the catalog is as of.
    pub position: LogId,
    /// The directory the restored catalog is in: the checkpoint's, or the
    /// single node's store.
    pub catalog: PathBuf,
    /// Whether the archive is a group's.
    pub group: bool,
    /// For a group: the membership the restored nodes start with, addresses
    /// replaced as asked.
    pub membership: Option<StoredMembership>,
    /// For a group: the term of the vote the nodes are seeded with: above every
    /// term of the checkpoint and the log up to the position.
    pub vote_term: Option<u64>,
    /// Records of the log that were read, the checkpoint's own not counted.
    pub entries: u64,
    /// Of those, the operations (the rest are blank entries and membership
    /// changes).
    pub operations: u64,
    /// Files of the checkpoint downloaded and their bytes, the manifest's
    /// included.
    pub files: usize,
    /// The bytes of those files.
    pub bytes: u64,
    /// Bytes of log chunks downloaded.
    pub log_bytes: u64,
    /// The catalog's reference ids, live references and postings.
    pub references: u64,
    /// See `references`.
    pub live_references: u64,
    /// See `references`.
    pub postings: u64,
    /// Bytes the verifier read of the restored catalog.
    pub verified_bytes: u64,
}

/// What a restore did, or with `plan_only` would do.
#[derive(Clone, Debug)]
pub struct Summary {
    /// What was chosen.
    pub plan: Plan,
    /// What was made; none for a plan.
    pub restored: Option<Restored>,
    /// Where the time went.
    pub timings: Timings,
}

/// Restore as `config` says, from the archive it names.
///
/// # Errors
///
/// What the archive cannot restore (see the [module](self)), and what fails
/// on the way.
pub async fn run(config: &Config) -> Result<Summary, Error> {
    let archive = config.archive.open(0).map_err(Error::Usage)?;
    restore(&archive, config).await
}

/// Restore as `config` says from `archive` (`config.archive` is not looked at).
///
/// # Errors
///
/// As [`run`].
#[allow(clippy::too_many_lines, reason = "the steps of a restore, in order")]
pub async fn restore<A: Archive>(archive: &A, config: &Config) -> Result<Summary, Error> {
    let started = Instant::now();
    let log = &config.log;
    let mut timings = Timings::default();
    check_options(config)?;

    let scratch = Made::new(&scratch_path(config))?;
    let planning = Instant::now();
    let now = config.now.unwrap_or_else(SystemTime::now);
    let plan = plan::plan_from(
        archive,
        config.target,
        config.from_checkpoint,
        scratch.path(),
        &config.retention,
        now,
    )
    .await?;
    timings.plan = planning.elapsed();
    log_plan(log, &plan, timings.plan);
    if config.plan_only {
        timings.total = started.elapsed();
        return Ok(Summary {
            plan,
            restored: None,
            timings,
        });
    }
    let group = plan.description.group;
    let outputs = outputs(config, group)?;

    // Everything made from here is removed if the restore does not finish.
    let catalog = Made::new(&outputs.catalog)?;
    let wal_dir = config
        .node
        .as_ref()
        .map(|node| Made::new(&node.wal))
        .transpose()?;
    let store_dir = match (&config.node, group) {
        (Some(node), true) => Some(Made::new(&node.store)?),
        _ => None,
    };

    let downloading = Instant::now();
    let fetched =
        checkpoints::fetch(archive, &plan.description, catalog.path(), config.parallel).await?;
    timings.download = downloading.elapsed();
    report(
        log,
        "restore_downloaded",
        &[
            ("files", fetched.files.into()),
            ("bytes", fetched.bytes.into()),
            ("ms", millis(timings.download).into()),
        ],
    );

    // What the checkpoint is as of, and for a group the membership it records.
    let checkpoint_position = LogId {
        term: plan.description.position.term,
        node: plan.description.position.node,
        index: plan.description.position.index,
    };
    let membership = if group {
        let seeded = StateMachine::seeded_by(catalog.path())
            .map_err(|e| Error::Replay(format!("{}: {e}", catalog.path().display())))?;
        Some(seeded.membership)
    } else {
        None
    };

    // A thread verifies the checkpoint, opens it and applies what it is handed,
    // while the chunks are downloaded here, the next as the last is applied.
    let (send, batches) = mpsc::channel::<Vec<Entry>>(READ_AHEAD);
    // The level the checkpoint records: a checkpoint of a group finalized at a
    // release this build does not read is refused, here as a node refuses it.
    let level = {
        let at = |e: &dyn fmt::Display| Error::Replay(format!("{}: {e}", catalog.path().display()));
        let manifest = hashtally::Manifest::read(catalog.path()).map_err(|e| at(&e))?;
        let recorded = checkpoint::read(manifest.metadata()).map_err(|e| at(&e))?;
        let level = recorded.map_or(1, |recorded| recorded.level);
        release::check(level).map_err(|e| at(&e))?;
        level
    };
    let job = Replay {
        dir: catalog.path().to_owned(),
        checkpoint: checkpoint_position,
        target: plan.position,
        group,
        membership,
        level,
        buffer_postings: crate::Config::new(crate::Source::Store {
            path: PathBuf::new(),
            wal: PathBuf::new(),
        })
        .buffer_postings,
    };
    let applying = tokio::task::spawn_blocking(move || job.run(batches));
    let reading = async {
        // Moved in, so that the replay sees the channel close when this ends,
        // however it ends.
        let send = send;
        let mut spent = Duration::ZERO;
        if plan.chunks.is_empty() {
            return Ok::<_, Error>(spent);
        }
        let mut reader = log::Reader::new(
            archive,
            plan.chunks.clone(),
            plan.from,
            plan.position,
            scratch.path(),
        );
        loop {
            let waiting = Instant::now();
            let batch = reader.next_batch().await;
            spent += waiting.elapsed();
            let Some(batch) = batch? else {
                return Ok(spent);
            };
            // The job stops reading when it fails: its error is what is reported.
            if send.send(batch).await.is_err() {
                return Ok(spent);
            }
        }
    };
    let (read, applied) = tokio::join!(reading, applying);
    let replayed = applied.map_err(|e| Error::Replay(format!("the replay thread failed: {e}")))?;
    // What the reader met comes first: a replay that ended short because of it
    // says nothing more.
    timings.log_download = read?;
    let replayed = replayed?;
    timings.verify = replayed.verify;
    timings.open = replayed.open;
    timings.replay = replayed.replay;
    timings.apply = replayed.apply;
    report(
        log,
        "restore_replayed",
        &[
            ("entries", replayed.entries.into()),
            ("operations", replayed.operations.into()),
            ("verify_ms", millis(timings.verify).into()),
            ("open_ms", millis(timings.open).into()),
            ("replay_ms", millis(timings.replay).into()),
            ("log_download_ms", millis(timings.log_download).into()),
            ("apply_ms", millis(timings.apply).into()),
        ],
    );

    // The membership the nodes start with, and the vote term above every term
    // of the log: both known now that the log has been read.
    let final_membership = match (&replayed.membership, group) {
        (Some(membership), true) => Some(remap(membership, &config.members)?),
        _ => None,
    };
    let vote_term = if group {
        Some(vote_term(config, replayed.max_term)?)
    } else {
        None
    };
    let position = replayed.position;
    let (entries, operations) = (replayed.entries, replayed.operations);

    let dir = catalog.path().to_owned();
    let membership_saved = final_membership.clone();
    let counts =
        tokio::task::spawn_blocking(move || save(replayed, membership_saved.as_ref(), &dir))
            .await
            .map_err(|e| Error::Replay(format!("the save failed: {e}")))??;
    timings.checkpoint = counts.saved;
    timings.verify_result = counts.verified;
    report(
        log,
        "restore_saved",
        &[
            ("files_written", counts.files_written.into()),
            ("bytes_written", counts.bytes_written.into()),
            ("save_ms", millis(timings.checkpoint).into()),
            ("verify_ms", millis(timings.verify_result).into()),
            ("verified_bytes", counts.verified_bytes.into()),
        ],
    );

    // A checkpoint asked for is an output in itself: a seed that fails, after
    // all of that, leaves it.
    if group && !outputs.staging {
        catalog.keep();
    }
    let seeding = Instant::now();
    if let Some(node) = &config.node {
        let seeds = Seeds {
            node,
            group,
            checkpoint: catalog.path(),
            position,
            vote_term,
        };
        seeds.make()?;
        log.info(
            "restore_seeded",
            &[
                ("node", node.node_id.into()),
                ("vote_term", vote_term.into()),
                ("ms", millis(seeding.elapsed()).into()),
            ],
        );
    }
    timings.seed = seeding.elapsed();

    // The restore holds: keep what it made. A staging catalog and the scratch
    // are dropped (removed) with their guards.
    if !outputs.staging {
        catalog.keep();
    }
    for made in [store_dir, wal_dir].into_iter().flatten() {
        made.keep();
    }
    timings.total = started.elapsed();
    let restored = Restored {
        position,
        catalog: outputs.catalog.clone(),
        group,
        membership: final_membership,
        vote_term,
        entries,
        operations,
        files: fetched.files + 1,
        bytes: fetched.bytes,
        log_bytes: plan.log_bytes,
        references: counts.references,
        live_references: counts.live_references,
        postings: counts.postings,
        verified_bytes: counts.verified_bytes,
    };
    report(
        log,
        "restored",
        &[
            ("term", position.term.into()),
            ("node", position.node.into()),
            ("index", position.index.into()),
            ("group", group.into()),
            ("vote_term", vote_term.into()),
            ("entries", entries.into()),
            ("operations", operations.into()),
            ("references", counts.references.into()),
            ("live_references", counts.live_references.into()),
            ("postings", counts.postings.into()),
            ("total_ms", millis(timings.total).into()),
        ],
    );
    Ok(Summary {
        plan,
        restored: Some(restored),
        timings,
    })
}

/// A line of the restore's log, with what the process holds appended: `rss_mib` is
/// its resident memory, `anon_mib` the part of that it has allocated (the rest is
/// mapped files, which the kernel can drop), `peak_rss_mib` the most it has held.
/// They are absent where `/proc` does not say.
fn report(log: &Log, event: &'static str, fields: &[Field<'_>]) {
    let held = held();
    let mut all = Vec::with_capacity(fields.len() + held.len());
    all.extend_from_slice(fields);
    all.extend(held);
    log.info(event, &all);
}

fn held() -> [Field<'static>; 3] {
    let status = fs::read_to_string("/proc/self/status").unwrap_or_default();
    let mib = |name: &str| -> Value<'static> {
        status
            .lines()
            .find_map(|l| l.strip_prefix(name)?.strip_prefix(':'))
            .and_then(|l| l.trim().strip_suffix("kB")?.trim().parse::<u64>().ok())
            .map(|kib| kib >> 10)
            .into()
    };
    [
        ("rss_mib", mib("VmRSS")),
        ("anon_mib", mib("RssAnon")),
        ("peak_rss_mib", mib("VmHWM")),
    ]
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// A line that says what was chosen.
fn log_plan(log: &Log, plan: &Plan, took: Duration) {
    let target = plan.target.to_string();
    let held = plan.held_at.map(time::format);
    let description = &plan.description;
    log.info(
        "restore_planned",
        &[
            ("target", target.as_str().into()),
            ("position", plan.position.into()),
            (
                "held_at",
                held.as_deref()
                    .map_or(crate::log::Value::Null, crate::log::Value::from),
            ),
            ("archive_end", plan.archive_end.into()),
            ("checkpoint", plan.point.index.into()),
            ("checkpoint_term", plan.point.term.into()),
            ("group", description.group.into()),
            ("checkpoint_bytes", description.total_bytes().into()),
            ("checkpoint_files", description.files.len().into()),
            ("chunks", plan.chunks.len().into()),
            ("log_bytes", plan.log_bytes.into()),
            ("ms", millis(took).into()),
        ],
    );
}

/// The checks of the options that need nothing of the archive.
fn check_options(config: &Config) -> Result<(), Error> {
    let usage = |why: &str| Err(Error::Usage(why.to_owned()));
    if config.parallel == 0 {
        return usage("--parallel must be at least 1");
    }
    if !config.plan_only && config.checkpoint.is_none() && config.node.is_none() {
        return usage(
            "nothing to make: give --checkpoint DIR, or --store DIR and --wal DIR for a node \
             (or --plan to see what would be restored)",
        );
    }
    if let Some(node) = &config.node
        && node.store == node.wal
    {
        return usage("--store and --wal are one directory");
    }
    Ok(())
}

/// Where the restored catalog is made, and whether it is only a way to the
/// node's directories.
struct Outputs {
    catalog: PathBuf,
    staging: bool,
}

/// What the restore makes, given that the archive is a group's or not; refuses
/// options that do not go with it.
fn outputs(config: &Config, group: bool) -> Result<Outputs, Error> {
    let usage = |why: &str| Err(Error::Usage(why.to_owned()));
    if group {
        return match (&config.checkpoint, &config.node) {
            (_, Some(node)) if node.node_id.is_none() => usage(
                "the archive is a group's: give --node-id N, the id this node runs as (a member \
                 of the membership the checkpoint records)",
            ),
            (Some(dir), _) => Ok(Outputs {
                catalog: dir.clone(),
                staging: false,
            }),
            (None, Some(node)) => Ok(Outputs {
                catalog: sibling(&node.store, ".restore"),
                staging: true,
            }),
            (None, None) => usage("nothing to make"),
        };
    }
    if !config.members.is_empty() {
        return usage(
            "--member: the archive is a single node's, which has no members to give addresses to",
        );
    }
    if config.checkpoint.is_some() {
        return usage(
            "the archive is a single node's: it restores into --store and --wal, not into a \
             --checkpoint directory (a single node's checkpoint is its store)",
        );
    }
    match &config.node {
        Some(node) if node.node_id.is_some() || node.vote_term.is_some() => usage(
            "--node-id and --vote-term are for a group's archive; this one is a single node's",
        ),
        Some(node) => Ok(Outputs {
            catalog: node.store.clone(),
            staging: false,
        }),
        None => usage("the archive is a single node's: restore it into --store DIR --wal DIR"),
    }
}

fn scratch_path(config: &Config) -> PathBuf {
    if let Some(scratch) = &config.scratch {
        scratch.clone()
    } else if let Some(node) = &config.node {
        sibling(&node.store, ".restore-scratch")
    } else if let Some(checkpoint) = &config.checkpoint {
        sibling(checkpoint, ".scratch")
    } else {
        std::env::temp_dir().join(format!("hashtally-restore-{}", std::process::id()))
    }
}

/// `path` with `suffix` added to its name: a directory beside it, on its file
/// system.
fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let mut name = OsString::from(path);
    name.push(suffix);
    PathBuf::from(name)
}

/// A directory the restore makes, empty: removed again unless it is kept, so
/// that a restore that fails leaves nothing behind. One that was there already
/// (an empty directory, perhaps a mount point) stays, and only what was put in
/// it goes.
struct Made {
    path: PathBuf,
    created: bool,
    kept: Cell<bool>,
}

impl Made {
    fn new(path: &Path) -> Result<Self, Error> {
        let created = !path.exists();
        if !created {
            let mut entries = fs::read_dir(path).map_err(|e| Error::io("read", path, e))?;
            if entries.next().is_some() {
                return Err(Error::Usage(format!(
                    "{} is not empty: a restore makes its directories new",
                    path.display()
                )));
            }
        }
        fs::create_dir_all(path).map_err(|e| Error::io("create", path, e))?;
        Ok(Self {
            path: path.to_owned(),
            created,
            kept: Cell::new(false),
        })
    }

    fn path(&self) -> &Path {
        &self.path
    }

    /// What is in the directory stays.
    fn keep(&self) {
        self.kept.set(true);
    }
}

impl Drop for Made {
    fn drop(&mut self) {
        if self.kept.get() {
            return;
        }
        if self.created {
            let _ = fs::remove_dir_all(&self.path);
        } else if let Ok(entries) = fs::read_dir(&self.path) {
            for entry in entries.flatten() {
                let path = entry.path();
                let _ = if path.is_dir() {
                    fs::remove_dir_all(&path)
                } else {
                    fs::remove_file(&path)
                };
            }
        }
    }
}

/// A log id of the archive's records as openraft has it.
fn to_raft(id: LogId) -> raft::LogId {
    raft::LogId::new(
        LeaderId {
            term: id.term,
            node_id: id.node,
        },
        id.index,
    )
}

/// `membership` with the address of each member `members` names replaced.
fn remap(
    membership: &StoredMembership,
    members: &BTreeMap<u64, String>,
) -> Result<StoredMembership, Error> {
    let known: BTreeSet<u64> = membership.nodes().map(|(&id, _)| id).collect();
    if let Some(id) = members.keys().find(|id| !known.contains(id)) {
        return Err(Error::Usage(format!(
            "--member {id}=..: node {id} is not a member of the group at the restored position \
             (its members are {})",
            known
                .iter()
                .map(u64::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }
    let nodes: BTreeMap<u64, BasicNode> = membership
        .nodes()
        .map(|(&id, node)| {
            let node = members
                .get(&id)
                .map_or_else(|| node.clone(), |addr| BasicNode::new(addr.clone()));
            (id, node)
        })
        .collect();
    let remapped = Membership::new(membership.get_joint_config().clone(), nodes)
        .map_err(|e| Error::Replay(format!("the membership: {e}")))?;
    Ok(StoredMembership::new(*membership.log_id(), remapped))
}

/// The term of the vote every node of a restored group starts with: `asked`,
/// which must be above every term the checkpoint and the log have, or one
/// above the highest.
fn vote_term(config: &Config, highest: u64) -> Result<u64, Error> {
    match config.node.as_ref().and_then(|node| node.vote_term) {
        Some(term) if term <= highest => Err(Error::Usage(format!(
            "--vote-term {term} is not above term {highest}, the highest of the checkpoint and \
             the log up to the position: the group would elect a leader whose term is below that \
             of the entries behind it (use {} or more)",
            highest + 1
        ))),
        Some(term) => Ok(term),
        None => Ok(highest + 1),
    }
}

/// Verifies the checkpoint, opens it, and applies the records it is handed.
struct Replay {
    dir: PathBuf,
    /// The log id the checkpoint is as of.
    checkpoint: LogId,
    /// The position the replay ends at.
    target: u64,
    group: bool,
    /// For a group: the membership the checkpoint records.
    membership: Option<StoredMembership>,
    /// The level the checkpoint records (see [`crate::release`]).
    level: u16,
    buffer_postings: usize,
}

/// A store brought to the target position.
struct Replayed {
    applier: Applier,
    /// The membership as of the position.
    membership: Option<StoredMembership>,
    /// The level the group had written at by the position: the checkpoint's,
    /// or a finalize entry's since.
    level: u16,
    position: LogId,
    /// The highest term of the checkpoint and the records read.
    max_term: u64,
    entries: u64,
    operations: u64,
    verify: Duration,
    open: Duration,
    replay: Duration,
    apply: Duration,
}

/// What applying the records keeps track of.
struct Taking {
    checkpoint: LogId,
    group: bool,
    membership: Option<StoredMembership>,
    level: u16,
    max_term: u64,
    entries: u64,
    operations: u64,
    /// A record after the checkpoint's has been seen.
    started: bool,
}

impl Replay {
    fn run(self, mut batches: mpsc::Receiver<Vec<Entry>>) -> Result<Replayed, Error> {
        let verifying = Instant::now();
        let report = verify::dir(&self.dir);
        if !report.is_clean() {
            return Err(Error::damaged(&report));
        }
        let verify = verifying.elapsed();

        let opening = Instant::now();
        let fail = |what: &str, e: &dyn fmt::Display| {
            Error::Replay(format!("{}: {what}: {e}", self.dir.display()))
        };
        let mut store = CatalogStore::open_trusted(&self.dir)
            .map_err(|e| fail("opening the checkpoint", &e))?;
        store
            .set_buffer_limit((self.buffer_postings > 0).then_some(self.buffer_postings))
            .map_err(|e| fail("setting the write buffer", &e))?;
        // The table readers look keys up in is not needed, and counting the rows
        // of every reference of the checkpoint for it is a pass over every
        // posting: a node does it when it starts.
        let mut applier = Applier::new(store, Refs::new(), Some(self.checkpoint));
        let open = opening.elapsed();

        let mut taking = Taking {
            checkpoint: self.checkpoint,
            group: self.group,
            membership: self.membership,
            level: self.level,
            max_term: self.checkpoint.term,
            entries: 0,
            operations: 0,
            started: false,
        };
        let replaying = Instant::now();
        let mut apply = Duration::ZERO;
        while let Some(batch) = batches.blocking_recv() {
            let applying = Instant::now();
            for entry in &batch {
                taking.take(&mut applier, entry)?;
            }
            apply += applying.elapsed();
        }
        let replay = replaying.elapsed();
        if applier.applied() != self.target {
            return Err(Error::Replay(format!(
                "the archived log ended at position {}, short of the target {}",
                applier.applied(),
                self.target
            )));
        }
        let position = applier.position().unwrap_or(self.checkpoint);
        Ok(Replayed {
            applier,
            membership: taking.membership,
            level: taking.level,
            position,
            max_term: taking.max_term,
            entries: taking.entries,
            operations: taking.operations,
            verify,
            open,
            replay,
            apply,
        })
    }
}

impl Taking {
    /// Apply one record.
    fn take(&mut self, applier: &mut Applier, entry: &Entry) -> Result<(), Error> {
        let id = entry.id;
        if id.index == self.checkpoint.index {
            // The checkpoint's own record, which the archive holds: the two must
            // be of one history.
            return if id == self.checkpoint {
                Ok(())
            } else {
                Err(Error::Diverged(format!(
                    "the checkpoint is as of term {} (node {}) at position {}, and the archived \
                     log's record at that position is of term {} (node {}): the log and the \
                     checkpoint are of different histories",
                    self.checkpoint.term, self.checkpoint.node, id.index, id.term, id.node
                )))
            };
        }
        if !self.started {
            self.started = true;
            if id.term < self.checkpoint.term {
                return Err(Error::Diverged(format!(
                    "the first record after the checkpoint, at position {}, is of term {}, and \
                     the checkpoint is as of term {}: terms do not go back",
                    id.index, id.term, self.checkpoint.term
                )));
            }
        }
        self.max_term = self.max_term.max(id.term);
        self.entries += 1;
        let at = |e: &dyn fmt::Display| {
            Error::Replay(format!(
                "applying the archived log at position {}: {e}",
                id.index
            ))
        };
        match entry.kind {
            BLANK | MEMBERSHIP | FINALIZE if !self.group => {
                return Err(Error::Replay(format!(
                    "the archive is a single node's, and its record at position {} is an entry of \
                     a group",
                    id.index
                )));
            }
            BLANK => applier.advance(id).map_err(|e| at(&e))?,
            MEMBERSHIP => {
                applier.advance(id).map_err(|e| at(&e))?;
                let members: Membership =
                    serde_json::from_slice(&entry.payload).map_err(|e| at(&e))?;
                self.membership = Some(StoredMembership::new(Some(to_raft(id)), members));
            }
            FINALIZE => {
                let finalized = finalize_level(&entry.payload).map_err(|e| at(&e))?;
                release::check(finalized).map_err(|e| at(&e))?;
                applier.advance(id).map_err(|e| at(&e))?;
                self.level = self.level.max(finalized);
            }
            kind if is_operation_tag(kind) => {
                applier
                    .apply(id, kind, &entry.payload)
                    .map_err(|e| at(&e))?;
                self.operations += 1;
            }
            kind => {
                return Err(Error::Replay(format!(
                    "the record at position {} is of kind {kind}, which this build does not know",
                    id.index
                )));
            }
        }
        Ok(())
    }
}

/// What saving and verifying the restored catalog found.
struct Counts {
    saved: Duration,
    verified: Duration,
    files_written: usize,
    bytes_written: u64,
    references: u64,
    live_references: u64,
    postings: u64,
    verified_bytes: u64,
}

/// Save the catalog with the position (and the membership of a group) in its
/// manifest, as a node's checkpoint records them, and verify the directory.
fn save(
    mut replayed: Replayed,
    membership: Option<&StoredMembership>,
    dir: &Path,
) -> Result<Counts, Error> {
    let level = replayed.level;
    let fail =
        |what: &str, e: &dyn fmt::Display| Error::Replay(format!("{}: {what}: {e}", dir.display()));
    let position = replayed.position;
    let metadata = match membership {
        Some(membership) => {
            let json = serde_json::to_vec(membership).map_err(|e| fail("the membership", &e))?;
            checkpoint::encode_group(position, &json, level)
        }
        None => checkpoint::encode(position),
    };
    let saving = Instant::now();
    let (frozen, _) = replayed
        .applier
        .checkpoint_with(|_| metadata)
        .map_err(|e| fail("freezing the catalog", &e))?
        .ok_or_else(|| fail("freezing the catalog", &"no position"))?;
    let written = frozen
        .write()
        .map_err(|e| fail("writing the checkpoint", &e))?;
    let (saved, leftovers) = replayed
        .applier
        .finish(written)
        .map_err(|e| fail("finishing the checkpoint", &e))?;
    let _ = leftovers.clear();
    let (catalog, _) = replayed.applier.snapshot();
    let (references, live_references, postings) = (
        catalog.reference_count() as u64,
        catalog.live_count() as u64,
        catalog.posting_count() as u64,
    );
    // Nothing of the store is needed after the save: its directory is released.
    drop(catalog);
    drop(replayed);
    let saved_in = saving.elapsed();

    let verifying = Instant::now();
    let report = verify::dir(dir);
    if !report.is_clean() {
        return Err(Error::damaged(&report));
    }
    Ok(Counts {
        saved: saved_in,
        verified: verifying.elapsed(),
        files_written: saved.files_written,
        bytes_written: saved.bytes_written,
        references,
        live_references,
        postings,
        verified_bytes: report.bytes_verified,
    })
}

/// What starts a node from the restored checkpoint.
struct Seeds<'a> {
    node: &'a NodeDirs,
    group: bool,
    /// The directory of the restored checkpoint.
    checkpoint: &'a Path,
    position: LogId,
    vote_term: Option<u64>,
}

impl Seeds<'_> {
    fn make(&self) -> Result<(), Error> {
        if !self.group {
            // The restored catalog is the node's store; its log starts after the
            // position.
            return Wal::seed(&self.node.wal, self.position)
                .map_err(|e| Error::Seed(format!("{}: {e}", self.node.wal.display())));
        }
        let config = seed::Config {
            checkpoint: self.checkpoint.to_owned(),
            store: self.node.store.clone(),
            wal: self.node.wal.clone(),
            node_id: self.node.node_id.unwrap_or_default(),
            vote_term: self.vote_term,
        };
        // The checkpoint was verified when it was saved.
        seed::run_verified(&config).map(drop).map_err(Error::Seed)
    }
}
