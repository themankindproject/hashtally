//! The collector: one pass that deletes from the archive what retention no
//! longer names, while other nodes write to it.
//!
//! What is kept is [`retention::plan`](super::retention::plan); this is the
//! code that makes the archive that. A [`Collector`] holds an archive and a
//! [`Policy`]; [`Collector::pass`] reads the archive's clock and runs one pass,
//! [`Collector::collect_at`] runs one at a moment it is given (a test's).
//!
//! # A pass, in order
//!
//! 1. **The moment.** The archive's clock: an object is written and its modified
//!    time read back ([`clock`]), so that ages are the archive's on both sides.
//! 2. **The checkpoints.** The descriptions under `checkpoints/points/` are
//!    listed, and the kept set is planned twice: for now, and for a grace ago
//!    ([`Policy::grace`], hours). A description in neither is *expired*.
//! 3. **What they name.** The descriptions of both sets are read, and
//!    [`Description::keys`](super::checkpoints::Description::keys) of each
//!    gives the objects it names. A description never changes, so what was read
//!    is remembered (by its key and modified time) and a pass reads only the new
//!    ones: an hourly pass reads about four.
//! 4. **Expired descriptions are deleted.** A description outlives its place in
//!    the kept set by the grace: an upload that began before it expired may be
//!    about to name its objects again, and while the description is there they are
//!    named.
//! 5. **Unnamed objects are deleted.** An object under `files/` or `manifests/`
//!    that no remaining description names, and that is itself older than the
//!    grace: the objects of expired checkpoints (their descriptions went at
//!    least a grace after they expired), and the leftovers of an upload that did
//!    not finish or lost the race for its description. Its own age is not what
//!    says that it has been unnamed for hours: an old object a checkpoint named
//!    yesterday is not safe to delete because it is old. What says it is that the
//!    description that named it was kept a grace after it expired, and that the
//!    object is not named by one that is there now.
//! 6. **Log chunks below the floor are deleted.** A chunk that ends at or below
//!    the position of the anchor (the newest checkpoint older than the window)
//!    is not needed by any restore the window promises, which starts from the
//!    anchor or a later checkpoint. The chunk that reaches furthest is never
//!    deleted: it is where a new leader finds the end of the archive.
//!
//! The order is the safety of it: descriptions go before the objects they name,
//! so that no description names an object that is gone; an interruption
//! anywhere leaves a state the next pass finishes.
//!
//! # Two collectors
//!
//! No lock keeps two nodes from collecting at once (a leader change, a
//! partition: the server's collector says who collects), and none is needed.
//! Both compute the kept set from the archive and the archive's clock, so they
//! agree on what to delete up to the second; deleting what is gone succeeds; and
//! each deletes only what no description names: a description that one deleted
//! is not one the other needs. A collector that is stopped in the middle (a
//! crash, a node that is shut down) has deleted descriptions and some of their
//! objects, never an object that a description it left names: the next pass
//! finds the rest.
//!
//! What no ordering can close is an upload that is *about to* name an object
//! that is unnamed and old: it found the object, and the collector deletes it
//! before the description is written. The upload makes it unlikely twice (it
//! asks again for the files it kept when it took long: see
//! [`checkpoints`](super::checkpoints)) and the collector makes it unlikely a
//! third time: before every batch of deletions it lists the descriptions again,
//! and an object a new description names is left. What is left is the length of
//! one batch (a second), and then only an object that has been unnamed for the
//! grace, which an upload would have to be adopting at that very moment. The next
//! upload of the same file puts it back, and the pass reports a kept
//! checkpoint with a missing object as *dangling* (a metric and a log line) and
//! does not take it for an anchor: the window's first moments restore from the
//! checkpoint before it, whose log is kept.
//!
//! # What a pass refuses to do
//!
//! - With no description in the archive it deletes nothing: everything under
//!   `files/` would be unnamed, and an archive being written for the first time
//!   looks like that.
//! - A description it cannot read (a format this build does not know) may name
//!   anything: no object is deleted in that pass. Expired descriptions and log
//!   chunks do not depend on it and still go.
//! - It stops between batches when [`more`](More) says so (a node that stopped
//!   leading).

use std::collections::{HashMap, HashSet};
use std::fs;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use futures_util::StreamExt;

use super::checkpoints::{self, Error, FILES, MANIFESTS, Point};
use super::files::{TempFile, unique_name};
use super::log::{self, Chunk};
use super::retention::{Kept, Policy, plan};
use super::{Archive, ObjectInfo};

/// The object a pass writes to read the archive's clock.
pub const CLOCK: &str = "collector/clock";

/// Requests in flight at once: reads of descriptions and deletions.
const PARALLEL: usize = 8;

/// Objects deleted between two looks at the descriptions.
const BATCH: usize = 64;

/// The dangling checkpoints a report names.
const NAMED_DANGLING: usize = 20;

/// Whether a pass is to go on: asked between batches.
pub type More = dyn Fn() -> bool + Send + Sync;

/// Why a pass did less than it could.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Skipped {
    /// There is no description in the archive.
    NoCheckpoints,
    /// A description is not one this build reads: no object was deleted.
    UnreadableDescription,
}

/// What a pass did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Report {
    /// The moment it ran at, by the archive's clock.
    pub now: SystemTime,
    /// Checkpoints the policy keeps.
    pub checkpoints_kept: usize,
    /// The log position below which no log is kept (see
    /// [`Kept::log_floor`](super::retention::Kept::log_floor)).
    pub log_floor: Option<u64>,
    /// Descriptions deleted.
    pub checkpoints_deleted: usize,
    /// Objects of checkpoints deleted: segment and key files, and manifests.
    pub objects_deleted: usize,
    /// Log chunks deleted.
    pub chunks_deleted: usize,
    /// Bytes of objects and chunks deleted.
    pub bytes_deleted: u64,
    /// Objects that no description names and that are younger than the grace:
    /// an upload in flight, or leftovers that have not waited long enough.
    pub waiting: usize,
    /// Kept checkpoints that name an object the archive does not have (at most
    /// 20 keys).
    pub dangling: Vec<String>,
    /// The count of them.
    pub dangling_total: usize,
    /// Why part of the pass was left out.
    pub skipped: Option<Skipped>,
    /// Whether the pass stopped because it was told to.
    pub interrupted: bool,
}

impl Report {
    fn new(now: SystemTime) -> Self {
        Self {
            now,
            checkpoints_kept: 0,
            log_floor: None,
            checkpoints_deleted: 0,
            objects_deleted: 0,
            chunks_deleted: 0,
            bytes_deleted: 0,
            waiting: 0,
            dangling: Vec::new(),
            dangling_total: 0,
            skipped: None,
            interrupted: false,
        }
    }
}

/// What a description names: the hashes of its keys. A hash that collides makes
/// an object look named, which keeps it: never the other way.
#[derive(Debug)]
struct Named {
    modified: SystemTime,
    hashes: Box<[u64]>,
}

fn name_hash(key: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    hasher.finish()
}

/// Write the clock object and read its modified time: the archive's clock.
///
/// # Errors
///
/// The archive's, and a file of `scratch` (a directory that exists) that cannot
/// be written.
pub async fn clock<A: Archive>(archive: &A, scratch: &Path) -> Result<SystemTime, Error> {
    let path = scratch.join(format!(".clock-{}", unique_name()));
    fs::write(&path, b"clock\n").map_err(|source| Error::Io {
        op: "write",
        path: path.clone(),
        source,
    })?;
    let source = TempFile::new(path);
    archive.put(CLOCK, source.path()).await?;
    drop(source);
    match archive.head(CLOCK).await? {
        Some(info) => Ok(info.modified),
        None => Err(Error::Corrupt {
            key: CLOCK.to_owned(),
            why: "is not there after it was written".to_owned(),
        }),
    }
}

/// A collector of one archive, under one policy.
#[derive(Debug)]
pub struct Collector<A> {
    archive: A,
    policy: Policy,
    scratch: PathBuf,
    /// What the descriptions read so far name, by key.
    cache: HashMap<String, Named>,
}

impl<A: Archive> Collector<A> {
    /// A collector of `archive`. `scratch` is a directory that exists, for the
    /// descriptions it downloads and the object it writes for the clock.
    pub fn new(archive: A, policy: Policy, scratch: impl Into<PathBuf>) -> Self {
        Self {
            archive,
            policy,
            scratch: scratch.into(),
            cache: HashMap::new(),
        }
    }

    /// The archive collected.
    pub fn archive(&self) -> &A {
        &self.archive
    }

    /// One pass at the archive's clock.
    ///
    /// # Errors
    ///
    /// The archive's, or a file's. A description that is listed and gone when it
    /// is read (another collector was quicker) is skipped, not an error. A pass
    /// that fails has deleted only what it finished (see the module docs), and
    /// is run again.
    pub async fn pass(&mut self, more: &More) -> Result<Report, Error> {
        let now = clock(&self.archive, &self.scratch).await?;
        self.collect_at(now, more).await
    }

    /// One pass at the moment `now`, which is the archive's if the objects'
    /// modified times are (a test's clock, or [`clock`]).
    ///
    /// # Errors
    ///
    /// As [`pass`](Self::pass).
    pub async fn collect_at(&mut self, now: SystemTime, more: &More) -> Result<Report, Error> {
        let mut run = Run {
            archive: &self.archive,
            policy: self.policy,
            scratch: &self.scratch,
            cache: &mut self.cache,
            now,
            more,
            report: Report::new(now),
        };
        run.go().await?;
        Ok(run.report)
    }
}

/// A pass.
struct Run<'a, A> {
    archive: &'a A,
    policy: Policy,
    scratch: &'a Path,
    cache: &'a mut HashMap<String, Named>,
    now: SystemTime,
    more: &'a More,
    report: Report,
}

impl<A: Archive> Run<'_, A> {
    async fn go(&mut self) -> Result<(), Error> {
        let points = checkpoints::list(self.archive, None).await?;
        // A description is read once: what is remembered of one that is gone, or
        // that was written again, is not.
        self.cache.retain(|key, named| {
            points
                .binary_search_by(|p| p.key.as_str().cmp(key))
                .is_ok_and(|i| points[i].modified == named.modified)
        });
        if points.is_empty() {
            self.report.skipped = Some(Skipped::NoCheckpoints);
            return Ok(());
        }
        let files = self.archive.list(FILES, None).await?;
        let manifests = self.archive.list(MANIFESTS, None).await?;
        let (kept, then, named, readable) = self.keep(&points, &files, &manifests).await?;
        self.report.checkpoints_kept = kept.checkpoints().len();
        self.report.log_floor = kept.log_floor();

        let expired: Vec<&str> = points
            .iter()
            .filter(|p| !kept.keeps(&p.key) && !then.keeps(&p.key))
            .map(|p| p.key.as_str())
            .collect();
        for batch in expired.chunks(BATCH) {
            if !(self.more)() {
                self.report.interrupted = true;
                return Ok(());
            }
            let keys: Vec<(&str, u64)> = batch.iter().map(|&k| (k, 0)).collect();
            self.report.bytes_deleted += delete_all(self.archive, &keys).await?;
            self.report.checkpoints_deleted += batch.len();
        }

        if readable {
            let unnamed: Vec<&ObjectInfo> = files
                .iter()
                .chain(&manifests)
                .filter(|o| !named.contains(&name_hash(&o.key)))
                .collect();
            let known = points.iter().map(|p| (p.key.clone(), p.modified)).collect();
            if !self.sweep(&unnamed, known, named).await? {
                return Ok(());
            }
        } else {
            self.report.skipped = Some(Skipped::UnreadableDescription);
        }
        if let Some(floor) = kept.log_floor() {
            self.trim_log(floor).await?;
        }
        Ok(())
    }

    /// Plan what is kept now and what was kept a grace ago, read what those
    /// descriptions name, and find the kept checkpoints with objects missing.
    /// The union of what they name, and whether every description of them could
    /// be read.
    async fn keep(
        &mut self,
        points: &[Point],
        files: &[ObjectInfo],
        manifests: &[ObjectInfo],
    ) -> Result<(Kept, Kept, HashSet<u64>, bool), Error> {
        let present: HashSet<u64> = files
            .iter()
            .chain(manifests)
            .map(|o| name_hash(&o.key))
            .collect();
        let then_time = self
            .now
            .checked_sub(self.policy.grace)
            .unwrap_or(UNIX_EPOCH);
        let mut broken: HashSet<String> = HashSet::new();
        let mut unreadable: HashSet<String> = HashSet::new();
        loop {
            let kept = plan(points, self.now, &self.policy, |p| !broken.contains(&p.key));
            let then = plan(
                points.iter().filter(|p| p.modified <= then_time),
                then_time,
                &self.policy,
                |p| !broken.contains(&p.key),
            );
            let mut wanted: Vec<&Point> = Vec::new();
            let mut seen: HashSet<&str> = HashSet::new();
            for keep in kept.checkpoints().iter().chain(then.checkpoints()) {
                if seen.insert(&keep.key)
                    && let Ok(i) = points.binary_search_by(|p| p.key.as_str().cmp(&keep.key))
                {
                    wanted.push(&points[i]);
                }
            }
            read_names(
                self.archive,
                self.scratch,
                self.cache,
                &wanted,
                &mut unreadable,
            )
            .await?;
            // A kept checkpoint that names what is not there cannot be restored from.
            let mut worse = false;
            for keep in kept.checkpoints() {
                if self
                    .cache
                    .get(&keep.key)
                    .is_some_and(|n| n.hashes.iter().any(|h| !present.contains(h)))
                    && broken.insert(keep.key.clone())
                {
                    worse = true;
                }
            }
            if worse {
                continue;
            }
            let mut named = HashSet::new();
            for keep in kept.checkpoints().iter().chain(then.checkpoints()) {
                if let Some(n) = self.cache.get(&keep.key) {
                    named.extend(n.hashes.iter().copied());
                }
            }
            let mut dangling: Vec<String> = broken.into_iter().collect();
            dangling.sort_unstable();
            self.report.dangling_total = dangling.len();
            dangling.truncate(NAMED_DANGLING);
            self.report.dangling = dangling;
            return Ok((kept, then, named, unreadable.is_empty()));
        }
    }

    /// Delete the unnamed objects that are older than the grace, in batches,
    /// looking at the descriptions again before each. False when the pass is to
    /// stop.
    async fn sweep(
        &mut self,
        unnamed: &[&ObjectInfo],
        mut known: HashMap<String, SystemTime>,
        mut named: HashSet<u64>,
    ) -> Result<bool, Error> {
        let (ripe, young): (Vec<&ObjectInfo>, Vec<&ObjectInfo>) =
            unnamed.iter().copied().partition(|o| {
                self.now
                    .duration_since(o.modified)
                    .is_ok_and(|age| age >= self.policy.grace)
            });
        self.report.waiting = young.len();
        for batch in ripe.chunks(BATCH) {
            if !(self.more)() {
                self.report.interrupted = true;
                return Ok(false);
            }
            if !refresh(self.archive, self.scratch, &mut known, &mut named).await? {
                self.report.skipped = Some(Skipped::UnreadableDescription);
                return Ok(true);
            }
            let keys: Vec<(&str, u64)> = batch
                .iter()
                .filter(|o| !named.contains(&name_hash(&o.key)))
                .map(|o| (o.key.as_str(), o.size))
                .collect();
            self.report.bytes_deleted += delete_all(self.archive, &keys).await?;
            self.report.objects_deleted += keys.len();
        }
        Ok(true)
    }

    /// Delete the chunks of the log that end at or below `floor`, except the
    /// one that reaches furthest.
    async fn trim_log(&mut self, floor: u64) -> Result<(), Error> {
        let objects = self.archive.list(log::PREFIX, None).await?;
        let end = objects
            .iter()
            .filter_map(|o| Chunk::parse(&o.key))
            .max_by_key(|c| (c.last, c.first));
        let doomed: Vec<(&str, u64)> = objects
            .iter()
            .filter_map(|o| {
                let chunk = Chunk::parse(&o.key)?;
                (chunk.last <= floor && Some(chunk) != end).then_some((o.key.as_str(), o.size))
            })
            .collect();
        for batch in doomed.chunks(BATCH) {
            if !(self.more)() {
                self.report.interrupted = true;
                return Ok(());
            }
            self.report.bytes_deleted += delete_all(self.archive, batch).await?;
            self.report.chunks_deleted += batch.len();
        }
        Ok(())
    }
}

/// Delete the objects under `keys` (with the bytes each is, for the count),
/// some at a time. The first failure ends it, and what was in flight is dropped:
/// a deletion that was not finished is one that the next pass does again.
async fn delete_all<A: Archive>(archive: &A, keys: &[(&str, u64)]) -> Result<u64, Error> {
    let mut deleting = futures_util::stream::iter(keys.iter().copied())
        .map(|(key, size)| delete_one(archive, key, size))
        .buffer_unordered(PARALLEL);
    let mut bytes = 0;
    while let Some(done) = deleting.next().await {
        bytes += done?;
    }
    Ok(bytes)
}

async fn delete_one<A: Archive>(archive: &A, key: &str, size: u64) -> Result<u64, Error> {
    archive.delete(key).await?;
    Ok(size)
}

/// Read what the descriptions in `wanted` name into `cache`, those that are not
/// there already, some at a time. A description that is gone is skipped (another
/// collector deleted it); one that does not read goes into `unreadable`.
async fn read_names<A: Archive>(
    archive: &A,
    scratch: &Path,
    cache: &mut HashMap<String, Named>,
    wanted: &[&Point],
    unreadable: &mut HashSet<String>,
) -> Result<(), Error> {
    let missing: Vec<&Point> = wanted
        .iter()
        .copied()
        .filter(|p| !cache.contains_key(&p.key))
        .collect();
    let read: Vec<Read<'_>> = futures_util::stream::iter(missing)
        .map(|p| read_one(archive, scratch, p))
        .buffer_unordered(PARALLEL)
        .collect()
        .await;
    for (point, result) in read {
        match result {
            Ok(hashes) => {
                unreadable.remove(&point.key);
                cache.insert(
                    point.key.clone(),
                    Named {
                        modified: point.modified,
                        hashes,
                    },
                );
            }
            Err(e) if e.is_not_found() => {}
            Err(Error::Corrupt { .. }) => {
                unreadable.insert(point.key.clone());
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// A description, and what it names or why that could not be read.
type Read<'p> = (&'p Point, Result<Box<[u64]>, Error>);

/// What the description of `point` names.
async fn read_one<'p, A: Archive>(archive: &A, scratch: &Path, point: &'p Point) -> Read<'p> {
    let names = checkpoints::describe(archive, &point.key, scratch)
        .await
        .map(|d| d.keys().map(name_hash).collect());
    (point, names)
}

/// List the descriptions again and add what the new ones name to `named`. False
/// when one cannot be read.
async fn refresh<A: Archive>(
    archive: &A,
    scratch: &Path,
    known: &mut HashMap<String, SystemTime>,
    named: &mut HashSet<u64>,
) -> Result<bool, Error> {
    let now = checkpoints::list(archive, None).await?;
    let fresh: Vec<&Point> = now
        .iter()
        .filter(|p| known.get(&p.key) != Some(&p.modified))
        .collect();
    if fresh.is_empty() {
        return Ok(true);
    }
    let mut read = HashMap::new();
    let mut unreadable = HashSet::new();
    read_names(archive, scratch, &mut read, &fresh, &mut unreadable).await?;
    for p in &fresh {
        known.insert(p.key.clone(), p.modified);
    }
    for names in read.values() {
        named.extend(names.hashes.iter().copied());
    }
    Ok(unreadable.is_empty())
}

#[cfg(test)]
pub(crate) mod tests;
