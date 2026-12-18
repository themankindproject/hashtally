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
pub(crate) mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::time::Duration;

    use super::*;
    use crate::archive::checkpoints::{
        Description, FileRef, ManifestRef, POINTS, Position, point_key,
    };
    use crate::archive::mem::{MemArchive, SimClock};
    use crate::archive::retention::Kept;
    use crate::archive::{Error as ArchiveError, Stored};

    const START: u64 = 1_798_761_600; // 2027-01-01T00:00:00Z
    const SLOT: u64 = 900; // a checkpoint every 15 minutes
    const HOUR: u64 = 3_600;
    const DAY: u64 = 86_400;

    fn at(secs: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(secs)
    }

    fn secs(t: SystemTime) -> u64 {
        t.duration_since(UNIX_EPOCH)
            .expect("after the epoch")
            .as_secs()
    }

    /// A directory for the files a collector writes, removed at the end.
    struct Scratch(PathBuf);

    impl Scratch {
        fn new(name: &str) -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let base = std::env::var_os("HASHTALLY_TEST_DIR")
                .map_or_else(std::env::temp_dir, PathBuf::from);
            let dir = base.join(format!(
                "hashtally-collect-{name}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, SeqCst)
            ));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).expect("a directory");
            Self(dir)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn file_key(id: u32) -> String {
        format!("{FILES}seg-{id:08x}.afs.{}.{id:064x}", 100 + id % 7)
    }

    fn manifest_key(n: u64) -> String {
        format!("{MANIFESTS}{n:064x}")
    }

    fn chunk_key(first: u64, last: u64) -> String {
        Chunk {
            first,
            last,
            tail: 0xabcd,
        }
        .key()
    }

    /// An archive on a clock of its own, with what a simulation puts in it, and a
    /// record of what was put.
    pub(crate) struct Sim {
        pub(crate) clock: SimClock,
        pub(crate) archive: MemArchive,
        /// Every description ever written, as a listing would give it.
        pub(crate) points: Vec<Point>,
    }

    impl Sim {
        pub(crate) fn new(start: u64) -> Self {
            let clock = SimClock::new(at(start));
            Self {
                archive: MemArchive::with_clock(&clock),
                clock,
                points: Vec::new(),
            }
        }

        pub(crate) fn now(&self) -> SystemTime {
            self.clock.now()
        }

        fn advance(&self, secs: u64) {
            self.clock.advance(Duration::from_secs(secs));
        }

        fn file(&self, id: u32) {
            self.archive
                .insert(&file_key(id), vec![0; (100 + id % 7) as usize]);
        }

        fn manifest(&self, n: u64) -> String {
            let key = manifest_key(n);
            self.archive.insert(&key, vec![1; 10]);
            key
        }

        fn chunk(&self, first: u64, last: u64) {
            self.archive.insert(&chunk_key(first, last), vec![2; 64]);
        }

        /// The description of the checkpoint at `index`, naming `files` and the
        /// manifest `manifest`; it exists from now.
        fn describe(&mut self, index: u64, files: &[u32], manifest: &str) -> Point {
            let position = Position {
                term: 1,
                node: 1,
                index,
            };
            let description = Description {
                format: 1,
                position,
                group: false,
                membership: None,
                taken_ms: 0,
                archived_ms: 0,
                node: None,
                store_id: None,
                generation: 1,
                references: 0,
                live_references: 0,
                segments: files.len() as u64,
                postings: 0,
                manifest: ManifestRef {
                    key: manifest.to_owned(),
                    bytes: 10,
                    sha256: manifest.rsplit('/').next().expect("a name").to_owned(),
                },
                files: files
                    .iter()
                    .map(|&id| FileRef {
                        name: format!("seg-{id:08x}.afs"),
                        key: file_key(id),
                        bytes: u64::from(100 + id % 7),
                    })
                    .collect(),
            };
            let key = point_key(position);
            self.archive
                .insert(&key, serde_json::to_vec(&description).expect("json"));
            let point = Point {
                key,
                index,
                term: 1,
                modified: self.now(),
            };
            self.points.push(point.clone());
            point
        }

        pub(crate) async fn keys(&self, prefix: &str) -> BTreeSet<String> {
            self.archive
                .list(prefix, None)
                .await
                .expect("a listing")
                .into_iter()
                .map(|o| o.key)
                .collect()
        }
    }

    fn collector(sim: &Sim, policy: Policy, scratch: &Scratch) -> Collector<MemArchive> {
        Collector::new(sim.archive.clone(), policy, &scratch.0)
    }

    const ALWAYS: &More = &|| true;

    // ---------------------------------------------------------------- a year

    /// What a year of an archive does: a checkpoint every 15 minutes and a chunk
    /// of the log every 5, a file of a day, a file of an hour, one that never
    /// changes, a manifest of each, and now and then the leftovers of an upload
    /// that lost.
    struct Year {
        sim: Sim,
        /// The chunks written: (first, last).
        chunks: Vec<(u64, u64)>,
        /// Objects that no description names, and when they were written.
        orphans: Vec<(String, u64)>,
        slots: u64,
    }

    impl Year {
        fn new() -> Self {
            let sim = Sim::new(START);
            sim.file(0);
            Self {
                sim,
                chunks: Vec::new(),
                orphans: Vec::new(),
                slots: 0,
            }
        }

        /// The next 15 minutes: three chunks, then the checkpoint.
        fn slot(&mut self) {
            let k = self.slots;
            self.slots += 1;
            for m in 0..3 {
                self.sim.advance(SLOT / 3);
                let (first, last) = (300 * k + 100 * m + 1, 300 * k + 100 * m + 100);
                self.sim.chunk(first, last);
                self.chunks.push((first, last));
            }
            let now = secs(self.sim.now());
            let (day, hour) = ((now - START) / DAY, (now - START) / HOUR);
            let files = [0, 1_000 + day as u32, 10_000 + hour as u32];
            for id in &files[1..] {
                self.sim.file(*id);
            }
            if k % 1_000 == 999 {
                // An uploader that lost: its files, which no description names.
                let id = 500_000 + (k / 1_000) as u32;
                self.sim.file(id);
                let manifest = self.sim.manifest(1_000_000 + k);
                self.orphans.push((file_key(id), now));
                self.orphans.push((manifest, now));
            }
            let manifest = self.sim.manifest(k);
            self.sim.describe(300 * (k + 1) - 17, &files, &manifest);
        }

        /// What the archive must hold at `now` after a pass: the checkpoints of
        /// the kept set now and of a grace ago, what they name, the orphans too
        /// young to go, and the log above the floor and the chunk at its end.
        fn expected(
            &self,
            policy: &Policy,
        ) -> (BTreeSet<String>, BTreeSet<String>, BTreeSet<String>) {
            let now = self.sim.now();
            let then = now - policy.grace;
            let kept = plan(&self.sim.points, now, policy, |_| true);
            let ghosts = plan(
                self.sim.points.iter().filter(|p| p.modified <= then),
                then,
                policy,
                |_| true,
            );
            let mut points = BTreeSet::new();
            let mut objects = BTreeSet::new();
            for keep in kept.checkpoints().iter().chain(ghosts.checkpoints()) {
                points.insert(keep.key.clone());
                let (_, files, manifest) = Self::names(keep.index);
                objects.extend(files.iter().map(|&id| file_key(id)));
                objects.insert(manifest_key(manifest));
            }
            for (key, written) in &self.orphans {
                if secs(now) - written < policy.grace.as_secs() {
                    objects.insert(key.clone());
                }
            }
            let floor = kept.log_floor();
            let end = self.chunks.last().copied();
            let chunks = self
                .chunks
                .iter()
                .filter(|&&(_, last)| {
                    floor.is_none_or(|f| last > f) || Some(last) == end.map(|e| e.1)
                })
                .map(|&(first, last)| chunk_key(first, last))
                .collect();
            (points, objects, chunks)
        }

        /// The files and manifest of the checkpoint at `index`, which was written
        /// in slot (index + 17) / 300 - 1.
        fn names(index: u64) -> (u64, Vec<u32>, u64) {
            let k = (index + 17) / 300 - 1;
            let at = START + SLOT * (k + 1);
            let (day, hour) = ((at - START) / DAY, (at - START) / HOUR);
            (k, vec![0, 1_000 + day as u32, 10_000 + hour as u32], k)
        }
    }

    #[test]
    fn a_simulated_year_keeps_exactly_what_retention_names() {
        let scratch = Scratch::new("year");
        let policy = Policy::default();
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime");
        let mut year = Year::new();
        let mut collector = collector(&year.sim, policy, &scratch);
        let mut deleted = Report::new(at(0));
        let mut passes = 0;
        for slot in 0..365 * 96 {
            year.slot();
            // A pass every twelve hours; what is kept is checked at the start of each
            // week and when the year ends.
            if (slot + 1) % 48 != 0 {
                continue;
            }
            let report = rt.block_on(collector.pass(ALWAYS)).expect("a pass");
            passes += 1;
            assert_eq!(report.skipped, None);
            assert_eq!(report.dangling, Vec::<String>::new());
            deleted.checkpoints_deleted += report.checkpoints_deleted;
            deleted.objects_deleted += report.objects_deleted;
            deleted.chunks_deleted += report.chunks_deleted;
            if (slot + 1) % (7 * 96) != 0 && slot + 1 != 365 * 96 {
                continue;
            }
            let (points, objects, chunks) = year.expected(&policy);
            let sim = &year.sim;
            assert_eq!(
                rt.block_on(sim.keys(POINTS)),
                points,
                "checkpoints at slot {slot}"
            );
            assert_eq!(
                rt.block_on(sim.keys(FILES))
                    .union(&rt.block_on(sim.keys(MANIFESTS)))
                    .cloned()
                    .collect::<BTreeSet<_>>(),
                objects,
                "objects at slot {slot}"
            );
            assert_eq!(
                rt.block_on(sim.keys(log::PREFIX)),
                chunks,
                "log at slot {slot}"
            );
        }
        assert_eq!(passes, 365 * 2);
        // What a year makes and what is left of it.
        let kept = plan(&year.sim.points, year.sim.now(), &policy, |_| true);
        assert_eq!(year.sim.points.len(), 365 * 96);
        assert!(
            (1_340..1_420).contains(&kept.checkpoints().len()),
            "{}",
            kept.checkpoints().len()
        );
        assert_eq!(
            deleted.checkpoints_deleted,
            365 * 96 - rt.block_on(year.sim.keys(POINTS)).len()
        );
        assert!(
            deleted.chunks_deleted > 100_000,
            "{}",
            deleted.chunks_deleted
        );
        // The promise: every position of the window restores, and so does each
        // kept checkpoint outside it.
        rt.block_on(restores(&year.sim, &kept, 200));
    }

    /// Restore to `samples` positions of the window and to each kept checkpoint,
    /// as a restore would: the checkpoint the kept set names, its objects, the log
    /// after it to the target.
    async fn restores(sim: &Sim, kept: &Kept, samples: u64) {
        let scratch = Scratch::new("restores");
        let chunks = log::list(&sim.archive, None).await.expect("the log lists");
        let end = log::end(&chunks).expect("a log").last;
        let floor = kept.log_floor().expect("a floor in a year");
        let mut targets: Vec<u64> = kept.checkpoints().iter().map(|k| k.index).collect();
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        for _ in 0..samples {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            targets.push(floor + (seed >> 33) % (end - floor + 1));
        }
        for target in targets {
            let keep = kept
                .checkpoint_for(target)
                .unwrap_or_else(|| panic!("nothing restores position {target}"));
            let description = checkpoints::describe(&sim.archive, &keep.key, &scratch.0)
                .await
                .expect("the checkpoint reads");
            for key in description.keys() {
                let info = sim.archive.head(key).await.expect("a head");
                assert!(info.is_some(), "{key} of {} is gone", keep.key);
            }
            if target > keep.index {
                log::cover(&chunks, keep.index + 1, target)
                    .unwrap_or_else(|e| panic!("position {target} from {}: {e}", keep.index));
            }
        }
    }

    // ------------------------------------------------------------ small worlds

    /// Ten days of an archive: a checkpoint every six hours (in the policy's
    /// two-day window, five-day dailies) and a chunk every three.
    pub(crate) fn ten_days(policy: &Policy) -> (Sim, Vec<(u64, u64)>) {
        let _ = policy;
        let mut sim = Sim::new(START);
        let mut chunks = Vec::new();
        sim.file(0);
        for k in 0..40u64 {
            for m in 0..2 {
                sim.advance(3 * HOUR);
                let (first, last) = (200 * k + 100 * m + 1, 200 * k + 100 * m + 100);
                sim.chunk(first, last);
                chunks.push((first, last));
            }
            sim.file(10 + k as u32);
            let manifest = sim.manifest(k);
            sim.describe(200 * (k + 1) - 5, &[0, 10 + k as u32], &manifest);
        }
        // Leftovers of an upload that lost, long ago, and one that is under way.
        sim.file(900);
        sim.manifest(899);
        sim.advance(2 * HOUR);
        sim.file(901);
        sim.manifest(900);
        (sim, chunks)
    }

    pub(crate) fn small() -> Policy {
        Policy {
            window: Duration::from_secs(2 * DAY),
            daily: Duration::from_secs(5 * DAY),
            monthly: 0,
            grace: Duration::from_secs(HOUR),
            margin: Duration::from_secs(HOUR),
        }
    }

    /// Everything the archive holds, by key and size.
    pub(crate) async fn state(archive: &MemArchive) -> Vec<(String, u64)> {
        archive
            .list("", None)
            .await
            .expect("a listing")
            .into_iter()
            .map(|o| (o.key, o.size))
            .collect()
    }

    /// No description names an object that is not there, and what a restore
    /// from each kept checkpoint needs is.
    async fn whole(sim: &Sim, kept: &Kept) {
        let scratch = Scratch::new("whole");
        for point in &sim.archive.list(POINTS, None).await.expect("a listing") {
            let description = checkpoints::describe(&sim.archive, &point.key, &scratch.0)
                .await
                .expect("it reads");
            for key in description.keys() {
                assert!(
                    sim.archive.head(key).await.expect("a head").is_some(),
                    "{key} of {} is gone",
                    point.key
                );
            }
        }
        let chunks = log::list(&sim.archive, None).await.expect("the log lists");
        if let (Some(floor), Some(end)) = (kept.log_floor(), log::end(&chunks)) {
            log::cover(&chunks, floor + 1, end.last).expect("the log above the floor has no gap");
        }
    }

    #[tokio::test]
    async fn a_pass_keeps_the_window_the_days_and_the_anchor_and_deletes_the_rest() {
        let scratch = Scratch::new("small");
        let policy = small();
        let (sim, chunks) = ten_days(&policy);
        let mut collector = collector(&sim, policy, &scratch);
        let report = collector.pass(ALWAYS).await.expect("a pass");
        let kept = plan(&sim.points, sim.now(), &policy, |_| true);
        // The window (2 days and an hour: 9 checkpoints), the anchor, the daily
        // checkpoints of the three days before it, and the newest is in the window.
        assert_eq!(report.checkpoints_kept, kept.checkpoints().len());
        assert!(
            (12..=15).contains(&kept.checkpoints().len()),
            "{:?}",
            kept.checkpoints().len()
        );
        let floor = kept.log_floor().expect("a floor");
        let left = sim.keys(POINTS).await;
        assert!(left.len() >= kept.checkpoints().len());
        for keep in kept.checkpoints() {
            assert!(left.contains(&keep.key));
        }
        assert_eq!(report.log_floor, Some(floor));
        // The log below the floor is gone, except the end, and the rest is whole.
        let remaining = log::list(&sim.archive, None).await.expect("a log");
        assert!(remaining.iter().all(|c| c.last > floor));
        assert_eq!(
            remaining.len(),
            chunks.iter().filter(|c| c.1 > floor).count()
        );
        whole(&sim, &kept).await;
        // Orphans: the one that waited out the grace went, the young one did not.
        let files = sim.keys(FILES).await;
        assert!(!files.contains(&file_key(900)));
        assert!(files.contains(&file_key(901)));
        assert!(!sim.keys(MANIFESTS).await.contains(&manifest_key(899)));
        assert!(sim.keys(MANIFESTS).await.contains(&manifest_key(900)));
        assert_eq!(report.waiting, 2);
        assert!(report.bytes_deleted > 0);
        // And again, with nothing to do.
        let before = state(&sim.archive).await;
        let again = collector.pass(ALWAYS).await.expect("a pass");
        assert_eq!(
            (
                again.checkpoints_deleted,
                again.objects_deleted,
                again.chunks_deleted
            ),
            (0, 0, 0)
        );
        assert_eq!(
            before
                .iter()
                .filter(|(k, _)| k.as_str() != CLOCK)
                .collect::<Vec<_>>(),
            state(&sim.archive)
                .await
                .iter()
                .filter(|(k, _)| k.as_str() != CLOCK)
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn the_newest_checkpoint_and_the_chunk_at_the_end_of_the_log_survive_any_age() {
        let scratch = Scratch::new("idle");
        let policy = small();
        let (sim, _) = ten_days(&policy);
        sim.advance(200 * DAY);
        let mut collector = collector(&sim, policy, &scratch);
        collector.pass(ALWAYS).await.expect("a pass");
        let points = sim.keys(POINTS).await;
        let newest = sim.points.last().expect("a checkpoint");
        // Nothing was written for 200 days: the newest is the anchor and the
        // window is empty. A second pass a grace later removes the ghosts.
        sim.advance(2 * HOUR);
        collector.pass(ALWAYS).await.expect("a pass");
        let after = sim.keys(POINTS).await;
        assert!(after.contains(&newest.key), "{after:?}");
        assert!(points.len() >= after.len());
        assert_eq!(
            after.len(),
            1,
            "only the newest, no daily is 200 days young: {after:?}"
        );
        // Its objects are whole.
        let kept = plan(&sim.points, sim.now(), &policy, |_| true);
        whole(&sim, &kept).await;
        // The last chunk, which ends at 8,000 - 5 + a few positions, is what a new
        // leader finds; the floor is the checkpoint's, which is below the end.
        let chunks = log::list(&sim.archive, None).await.expect("a log");
        assert_eq!(chunks.len(), 1, "{chunks:?}");
        assert_eq!(chunks[0].last, 8_000);
    }

    #[tokio::test]
    async fn the_chunk_that_reaches_furthest_is_never_deleted_even_below_the_floor() {
        let scratch = Scratch::new("end");
        let policy = small();
        let mut sim = Sim::new(START);
        sim.file(0);
        // Checkpoints 100 days ago and none since: the log ends at the checkpoint.
        for k in 0..3u64 {
            sim.advance(HOUR);
            sim.chunk(100 * k + 1, 100 * k + 100);
        }
        let manifest = sim.manifest(1);
        sim.describe(300, &[0], &manifest);
        sim.advance(100 * DAY);
        let mut collector = collector(&sim, policy, &scratch);
        collector.pass(ALWAYS).await.expect("a pass");
        let chunks = log::list(&sim.archive, None).await.expect("a log");
        assert_eq!(
            chunks.iter().map(|c| (c.first, c.last)).collect::<Vec<_>>(),
            [(201, 300)],
            "the end of the log is kept: it ends at the checkpoint, below the floor"
        );
    }

    #[tokio::test]
    async fn an_archive_with_no_description_loses_nothing() {
        let scratch = Scratch::new("nothing");
        let policy = small();
        let sim = Sim::new(START);
        sim.file(1);
        sim.manifest(1);
        sim.chunk(1, 100);
        sim.advance(30 * DAY);
        let before = state(&sim.archive).await;
        let report = collector(&sim, policy, &scratch)
            .pass(ALWAYS)
            .await
            .expect("a pass");
        assert_eq!(report.skipped, Some(Skipped::NoCheckpoints));
        let after: Vec<_> = state(&sim.archive)
            .await
            .into_iter()
            .filter(|(k, _)| k != CLOCK)
            .collect();
        assert_eq!(before, after);
    }

    #[tokio::test]
    async fn a_description_that_does_not_read_stops_the_deleting_of_objects_only() {
        let scratch = Scratch::new("unreadable");
        let policy = small();
        let (sim, _) = ten_days(&policy);
        // A description of a format this build does not know, in the window.
        let position = Position {
            term: 1,
            node: 1,
            index: 9_000,
        };
        sim.archive
            .insert(&point_key(position), br#"{"format": 99}"#.to_vec());
        let objects: Vec<_> = state(&sim.archive)
            .await
            .into_iter()
            .filter(|(k, _)| k.starts_with(FILES) || k.starts_with(MANIFESTS))
            .collect();
        let report = collector(&sim, policy, &scratch)
            .pass(ALWAYS)
            .await
            .expect("a pass");
        assert_eq!(report.skipped, Some(Skipped::UnreadableDescription));
        assert_eq!(report.objects_deleted, 0);
        assert!(
            report.checkpoints_deleted > 0,
            "expired descriptions still go"
        );
        assert!(report.chunks_deleted > 0, "so does the log below the floor");
        let after: Vec<_> = state(&sim.archive)
            .await
            .into_iter()
            .filter(|(k, _)| k.starts_with(FILES) || k.starts_with(MANIFESTS))
            .collect();
        assert_eq!(
            objects, after,
            "no object is deleted while a description may name it"
        );
    }

    #[tokio::test]
    async fn a_kept_checkpoint_that_names_a_missing_object_is_reported_and_is_not_the_anchor() {
        let scratch = Scratch::new("dangling");
        let policy = small();
        let (sim, _) = ten_days(&policy);
        let kept = plan(&sim.points, sim.now(), &policy, |_| true);
        let anchor = kept
            .checkpoints()
            .iter()
            .find(|k| k.why.anchor)
            .expect("an anchor")
            .clone();
        // Someone deleted a file of the anchor, a file of no other checkpoint.
        let (_, files, _) = (0, vec![0u32, 10 + ((anchor.index + 5) / 200 - 1) as u32], 0);
        sim.archive
            .delete(&file_key(files[1]))
            .await
            .expect("a delete");
        let mut collector = collector(&sim, policy, &scratch);
        let report = collector.pass(ALWAYS).await.expect("a pass");
        assert_eq!(report.dangling, std::slice::from_ref(&anchor.key));
        assert_eq!(report.dangling_total, 1);
        // The broken checkpoint stays, with the one before it, and the log from that.
        let left = sim.keys(POINTS).await;
        assert!(left.contains(&anchor.key));
        let before = sim
            .points
            .iter()
            .rev()
            .find(|p| p.index < anchor.index)
            .expect("an older checkpoint");
        assert!(
            left.contains(&before.key),
            "the checkpoint before the anchor is kept"
        );
        assert_eq!(report.log_floor, Some(before.index));
        let chunks = log::list(&sim.archive, None).await.expect("a log");
        log::cover(&chunks, before.index + 1, log::end(&chunks).unwrap().last).expect("whole");
    }

    // ---------------------------------------------------- interruptions, races

    /// An archive that fails after a number of deletions, as a collector that is
    /// killed there would: nothing it does afterwards, and counts what it did.
    #[derive(Clone)]
    struct Probe {
        inner: MemArchive,
        die_after: Arc<AtomicUsize>,
        deletes: Arc<AtomicUsize>,
        gets: Arc<AtomicUsize>,
        gate: Option<Arc<Gate>>,
        /// Yields before each request: how many, by a rule of the seed. A pair of
        /// collectors joined on one thread then take turns in an order the seed
        /// chooses.
        seed: Arc<AtomicUsize>,
    }

    /// Holds the `at`th listing of the descriptions until it is released.
    struct Gate {
        at: usize,
        lists: AtomicUsize,
        reached: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    impl Probe {
        fn new(inner: &MemArchive) -> Self {
            Self {
                inner: inner.clone(),
                die_after: Arc::new(AtomicUsize::new(usize::MAX)),
                deletes: Arc::new(AtomicUsize::new(0)),
                gets: Arc::new(AtomicUsize::new(0)),
                gate: None,
                seed: Arc::new(AtomicUsize::new(0)),
            }
        }

        /// This probe, taking turns by the rule of `seed` (0 for never).
        fn turns(mut self, seed: usize) -> Self {
            self.seed = Arc::new(AtomicUsize::new(seed));
            self
        }

        async fn turn(&self) {
            let seed = self.seed.load(SeqCst);
            if seed != 0 {
                let n = self
                    .seed
                    .fetch_add(seed.wrapping_mul(2_654_435_761) | 1, SeqCst);
                for _ in 0..(n >> 7) % 3 {
                    tokio::task::yield_now().await;
                }
            }
        }
    }

    impl Archive for Probe {
        async fn put(&self, key: &str, path: &Path) -> Result<(), ArchiveError> {
            self.inner.put(key, path).await
        }

        async fn put_if_absent(&self, key: &str, path: &Path) -> Result<Stored, ArchiveError> {
            self.inner.put_if_absent(key, path).await
        }

        async fn get(&self, key: &str, path: &Path) -> Result<u64, ArchiveError> {
            self.turn().await;
            self.gets.fetch_add(1, SeqCst);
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
            self.turn().await;
            if let Some(gate) = &self.gate
                && prefix == POINTS
                && gate.lists.fetch_add(1, SeqCst) == gate.at
            {
                gate.reached.notify_one();
                gate.release.notified().await;
            }
            self.inner.list(prefix, start_after).await
        }

        async fn delete(&self, key: &str) -> Result<(), ArchiveError> {
            self.turn().await;
            let done = self.deletes.fetch_add(1, SeqCst);
            if done >= self.die_after.load(SeqCst) {
                return Err(ArchiveError::Remote {
                    op: "delete",
                    status: None,
                    code: "Killed".to_owned(),
                    message: "the collector was killed here".to_owned(),
                });
            }
            self.inner.delete(key).await
        }
    }

    #[tokio::test]
    async fn a_collector_killed_at_each_deletion_leaves_a_whole_archive_and_the_next_pass_finishes()
    {
        let policy = small();
        // What a pass that is not interrupted leaves, and how many deletions it takes.
        let scratch = Scratch::new("kill-clean");
        let (clean, _) = ten_days(&policy);
        let probe = Probe::new(&clean.archive);
        let mut done = Collector::new(probe.clone(), policy, &scratch.0);
        done.collect_at(clean.now(), ALWAYS).await.expect("a pass");
        let total = probe.deletes.load(SeqCst);
        assert!(total > 40, "{total} deletions: a pass with something to do");
        let expected = state(&clean.archive).await;

        for k in 0..=total {
            let scratch = Scratch::new("kill");
            let (sim, _) = ten_days(&policy);
            let probe = Probe::new(&sim.archive);
            probe.die_after.store(k, SeqCst);
            let mut killed = Collector::new(probe.clone(), policy, &scratch.0);
            let result = killed.collect_at(sim.now(), ALWAYS).await;
            assert_eq!(result.is_err(), k < total, "killed after {k} of {total}");
            // Whatever was done, every description there has all its objects, and
            // what the policy keeps restores.
            let kept = plan(&sim.points, sim.now(), &policy, |_| true);
            whole(&sim, &kept).await;
            // Another collector, or this one again, finishes.
            let mut next = collector(&sim, policy, &scratch);
            next.collect_at(sim.now(), ALWAYS).await.expect("a pass");
            assert_eq!(
                state(&sim.archive).await,
                expected,
                "after a kill at deletion {k}"
            );
        }
    }

    #[tokio::test]
    async fn two_collectors_at_once_leave_what_one_leaves() {
        let policy = small();
        let scratch = Scratch::new("two-clean");
        let (clean, _) = ten_days(&policy);
        collector(&clean, policy, &scratch)
            .collect_at(clean.now(), ALWAYS)
            .await
            .expect("a pass");
        let expected = state(&clean.archive).await;

        // Two passes that take turns at every request, in a different order each
        // round, and a look at what is there between their turns.
        for round in 1..=40 {
            let scratch = Scratch::new("two");
            let (sim, _) = ten_days(&policy);
            let now = sim.now();
            let kept = plan(&sim.points, now, &policy, |_| true);
            let mut a = Collector::new(Probe::new(&sim.archive).turns(round), policy, &scratch.0);
            let mut b = Collector::new(
                Probe::new(&sim.archive).turns(round * 7 + 3),
                policy,
                &scratch.0,
            );
            let (first, second) =
                tokio::join!(a.collect_at(now, ALWAYS), b.collect_at(now, ALWAYS));
            first.expect("the first");
            second.expect("the second");
            whole(&sim, &kept).await;
            assert_eq!(state(&sim.archive).await, expected, "round {round}");
        }
    }

    #[tokio::test]
    async fn an_object_that_a_new_description_names_while_a_pass_runs_is_not_deleted() {
        let policy = small();
        let scratch = Scratch::new("adopt");
        let (mut sim, _) = ten_days(&policy);
        // File 900 is old and unnamed: this pass would delete it. An upload finds
        // it there and names it in a checkpoint it writes while the pass is about
        // to delete: after the pass listed the descriptions the first time.
        let mut probe = Probe::new(&sim.archive);
        probe.gate = Some(Arc::new(Gate {
            at: 1,
            lists: AtomicUsize::new(0),
            reached: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        }));
        let gate = probe.gate.clone().expect("a gate");
        let mut collector = Collector::new(probe, policy, &scratch.0);
        let now = sim.now();
        let manifest = manifest_key(777);
        let (report, ()) = tokio::join!(
            async { collector.collect_at(now, ALWAYS).await.expect("a pass") },
            async {
                // The pass is at its second look at the descriptions.
                gate.reached.notified().await;
                sim.archive.insert(&manifest, vec![1; 10]);
                sim.describe(9_000, &[0, 900], &manifest);
                gate.release.notify_one();
            }
        );
        assert!(
            sim.keys(FILES).await.contains(&file_key(900)),
            "the adopted file is kept"
        );
        assert!(sim.keys(MANIFESTS).await.contains(&manifest));
        assert!(
            report.objects_deleted > 0,
            "the rest of what was unnamed went"
        );
        assert!(!sim.keys(FILES).await.contains(&file_key(10)));
    }

    #[tokio::test]
    async fn a_pass_reads_each_description_once_and_none_that_is_deleted() {
        let policy = small();
        let scratch = Scratch::new("cache");
        let (mut sim, _) = ten_days(&policy);
        let probe = Probe::new(&sim.archive);
        let mut collector = Collector::new(probe.clone(), policy, &scratch.0);
        collector
            .collect_at(sim.now(), ALWAYS)
            .await
            .expect("a pass");
        let first = probe.gets.load(SeqCst);
        let kept = plan(&sim.points, sim.now(), &policy, |_| true)
            .checkpoints()
            .len();
        assert!(first >= kept, "{first} reads for {kept} kept");
        assert!(
            first <= sim.points.len(),
            "{first}: the expired are not read"
        );
        // A quarter of a day later: one more checkpoint, and the clock moved.
        sim.advance(6 * HOUR);
        let manifest = sim.manifest(500);
        sim.describe(9_000, &[0, 10], &manifest);
        collector
            .collect_at(sim.now(), ALWAYS)
            .await
            .expect("a pass");
        let second = probe.gets.load(SeqCst) - first;
        assert!(
            second <= 2,
            "{second} reads: the new description, and one that became a ghost's neighbour"
        );
    }

    #[tokio::test]
    async fn the_clock_is_the_archives() {
        let scratch = Scratch::new("clock");
        let sim = Sim::new(START + 1234);
        assert_eq!(
            clock(&sim.archive, &scratch.0).await.expect("a clock"),
            at(START + 1234)
        );
        sim.advance(500);
        assert_eq!(
            clock(&sim.archive, &scratch.0).await.expect("a clock"),
            at(START + 1734)
        );
        assert!(sim.archive.head(CLOCK).await.expect("a head").is_some());
        // Nothing is left behind in the scratch directory.
        assert_eq!(fs::read_dir(&scratch.0).expect("a directory").count(), 0);
    }

    #[tokio::test]
    async fn a_pass_stops_between_batches_when_told_to() {
        let policy = small();
        let scratch = Scratch::new("stop");
        let (sim, _) = ten_days(&policy);
        let never: &More = &|| false;
        let report = collector(&sim, policy, &scratch)
            .collect_at(sim.now(), never)
            .await
            .expect("a pass");
        assert!(report.interrupted);
        assert_eq!(
            (
                report.checkpoints_deleted,
                report.objects_deleted,
                report.chunks_deleted
            ),
            (0, 0, 0)
        );
    }

    /// Not a check: how long a pass takes over an archive of design size, in this
    /// build (a debug build, on a machine that is doing other things), and what
    /// it remembers. 16 days of a group at 100 writes a second: a chunk of the log
    /// every 10 s, a checkpoint every 15 minutes naming 140 files (130 that never
    /// change and 10 of the hour), at the default policy.
    #[test]
    #[ignore = "a measurement: prints what a pass costs at design size"]
    fn a_pass_over_a_design_size_archive_costs() {
        let scratch = Scratch::new("design");
        let policy = Policy::DEFAULT;
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime");
        let mut sim = Sim::new(START);
        let stable: Vec<u32> = (0..130).collect();
        for id in &stable {
            sim.file(*id);
        }
        let days = 16;
        let chunks = days * DAY / 10;
        let built = std::time::Instant::now();
        for j in 0..chunks {
            sim.advance(10);
            sim.chunk(100 * j + 1, 100 * j + 100);
            if j % 90 == 89 {
                let hour = (j * 10 / HOUR) as u32;
                let mut files = stable.clone();
                for i in 0..10 {
                    files.push(100_000 + 10 * hour + i);
                    sim.file(100_000 + 10 * hour + i);
                }
                let manifest = sim.manifest(j);
                sim.describe(100 * (j + 1) - 3, &files, &manifest);
            }
        }
        eprintln!(
            "built {} chunks, {} checkpoints, {} objects in {:?}",
            chunks,
            sim.points.len(),
            rt.block_on(state(&sim.archive)).len(),
            built.elapsed()
        );
        let mut collector = collector(&sim, policy, &scratch);
        for pass in ["cold", "warm", "warm"] {
            let began = std::time::Instant::now();
            let report = rt.block_on(collector.pass(ALWAYS)).expect("a pass");
            eprintln!(
                "{pass} pass {:?}: kept {}, deleted {} checkpoints {} objects {} chunks, waiting {}",
                began.elapsed(),
                report.checkpoints_kept,
                report.checkpoints_deleted,
                report.objects_deleted,
                report.chunks_deleted,
                report.waiting
            );
            sim.advance(HOUR);
        }
        let names: usize = collector.cache.values().map(|n| n.hashes.len()).sum();
        eprintln!(
            "remembers {} descriptions, {} names: {} KiB of hashes",
            collector.cache.len(),
            names,
            names * 8 / 1024
        );
    }
}
