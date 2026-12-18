//! Choosing what a restore does: from a target, the position it ends at, the
//! archived checkpoint it starts from and the chunks of the log it reads, or
//! the reason it cannot.
//!
//! Nothing is downloaded but the listings and the one description of the
//! checkpoint chosen, so a plan is cheap enough to make before every restore.
//!
//! # The time-to-position map
//!
//! Neither a chunk nor a log record carries a time, and the clocks of the
//! nodes differ, so a time cannot be read from the log. The map is the
//! **archive's own clock**: every object has a last-modified time that the
//! archive gave it when it was put (S3's, to the second; a directory's), and
//! that is one clock for the whole archive, whichever node led or uploaded.
//!
//! An archived object says: *every position up to V had been committed before
//! this object was written*. For a chunk V is its last position (a chunk
//! holds only records that were applied, so committed, before it was staged),
//! and for a checkpoint's description V is the position it is as of. So the
//! position at time T is the largest V among the objects written at least
//! [`GRAIN`] before T:
//!
//! - **no write committed after T is in it**: every record in an object
//!   written before T was committed before T, and the grain covers the
//!   rounding of S3 (a stored time is the true time rounded down to the second);
//! - **every write committed more than a shipping interval before T is**
//!   (the log is shipped when its oldest record has waited `--archive-log-ms`,
//!   10 s, or at once when 16 MiB wait), plus the upload and the grain: a
//!   restore to a time is as fine as the archive was fresh, a dozen seconds
//!   with the defaults. While the archive could not be reached it is as
//!   stale as it was, which is what it would have restored then.
//!
//! The times are monotonic across leader changes because they never come from
//! a node: positions grow with time by construction (a chunk shipped later
//! holds, or overlaps, later positions), and an object put late by a deposed
//! leader can only make the map say more, never less, than a position the
//! archive had at that time (the running maximum is taken). No node clock,
//! lock or coordination takes part, so nothing can disagree.
//!
//! What it costs: a restore to a time lists every chunk after the oldest
//! checkpoint (a thousand keys a request; 120,000 for 14 days at one chunk
//! every 10 s), where a restore to a position or the latest point lists only
//! the chunks after one checkpoint. An archive copied to another place without
//! its modified times (a plain `cp`, a bucket restored from a backup) cannot
//! be restored to a time, and says nothing is wrong: restore it by position.
//!
//! No format changes. A later release that stamps its log or its chunks
//! would write those stamps only after the upgrade's `finalize`, and a restore
//! would read both (see the upgrade rules of the specification).

use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, SystemTime};

use super::Error;
use crate::archive::Archive;
use crate::archive::checkpoints::{self, Description, Point};
use crate::archive::log::{self, Chunk};

/// The coarsest a time the archive gives an object can be: S3 states a time
/// to the second, rounded down. An object counts as written before T only if
/// it was written this long before.
pub const GRAIN: Duration = Duration::from_secs(1);

/// What the restore ends at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    /// The newest point the archive holds: the end of the archived log, or
    /// the newest checkpoint if that is newer.
    Latest,
    /// A log position, the last operation applied: the restored catalog holds
    /// every operation up to it and none after.
    Position(u64),
    /// A time, on the archive's clock (see the [module](self)).
    Time(SystemTime),
}

/// What a restore will do.
#[derive(Clone, Debug)]
pub struct Plan {
    /// What was asked for.
    pub target: Target,
    /// The log position the restore ends at.
    pub position: u64,
    /// For a time: when the archive first held that position (the time of the
    /// object that gave it).
    pub held_at: Option<SystemTime>,
    /// The newest position the archive holds.
    pub archive_end: u64,
    /// The archived checkpoint it starts from.
    pub point: Point,
    /// What the archive says of that checkpoint.
    pub description: Description,
    /// The chunks of the log to read, in order; none when the checkpoint is the
    /// target.
    pub chunks: Vec<Chunk>,
    /// The bytes of those chunks.
    pub log_bytes: u64,
    /// The first position the reader hands out: the checkpoint's own, when a
    /// chunk holds it (the record is checked against the checkpoint, which
    /// must be of one history with the log), else the one after it.
    pub from: u64,
}

/// A chunk as the archive lists it.
#[derive(Clone, Copy, Debug)]
struct Listed {
    chunk: Chunk,
    size: u64,
    modified: SystemTime,
}

/// The chunks that end at or after position `from`, with their sizes and times.
async fn list_chunks<A: Archive>(archive: &A, from: u64) -> Result<Vec<Listed>, Error> {
    // A key with last position n sorts before `log/<n>.` (see `log::list`).
    let start = from
        .checked_sub(1)
        .map(|n| format!("{}{n:020}.", log::PREFIX));
    let objects = archive.list(log::PREFIX, start.as_deref()).await?;
    Ok(objects
        .into_iter()
        .filter_map(|o| {
            Some(Listed {
                chunk: Chunk::parse(&o.key)?,
                size: o.size,
                modified: o.modified,
            })
        })
        .collect())
}

/// The newest checkpoint at or before `position` (not before the first).
fn base(points: &[Point], position: u64) -> &Point {
    let at = points.partition_point(|p| p.index <= position);
    &points[at.saturating_sub(1)]
}

/// Plan a restore to `target` from `archive`. `scratch` is a directory that
/// exists, for the description of the checkpoint chosen.
///
/// # Errors
///
/// What the archive refuses to restore: no checkpoint at all, a target before
/// the oldest checkpoint or past the end of the archive, a gap in the log, a
/// history that differs; and the archive's own failures.
pub async fn plan<A: Archive>(archive: &A, target: Target, scratch: &Path) -> Result<Plan, Error> {
    let points = checkpoints::list(archive, None).await?;
    let (Some(oldest), Some(newest)) = (points.first(), points.last()) else {
        return Err(Error::NoCheckpoint);
    };
    if let Target::Position(n) = target
        && n < oldest.index
    {
        return Err(Error::BeforeOldest {
            target,
            oldest: oldest.index,
            earliest: None,
        });
    }
    // What of the log is needed to tell: after the oldest checkpoint for a
    // time, which any position may answer to; after the one the target
    // starts from otherwise.
    let listing_from = match target {
        Target::Latest => newest.index,
        Target::Position(n) => base(&points, n).index,
        Target::Time(_) => oldest.index,
    };
    let listed = list_chunks(archive, listing_from).await?;
    let log_end = listed.iter().map(|l| l.chunk.last).max();
    let archive_end = log_end.map_or(newest.index, |end| end.max(newest.index));

    let (position, held_at) = match target {
        Target::Latest => (archive_end, None),
        Target::Position(n) if n > archive_end => {
            return Err(Error::PastEnd {
                target,
                end: archive_end,
                end_time: None,
            });
        }
        Target::Position(n) => (n, None),
        Target::Time(at) => {
            let (position, held_at) = at_time(at, &points, &listed)?;
            (position, Some(held_at))
        }
    };

    let point = base(&points, position).clone();
    // Two checkpoints at one position are of two histories: one of them is not
    // this group's.
    let terms: Vec<u64> = points
        .iter()
        .filter(|p| p.index == point.index)
        .map(|p| p.term)
        .collect();
    if terms.len() > 1 {
        return Err(Error::Diverged(format!(
            "the archive holds checkpoints at position {} from different histories (terms {}): \
             it was written by two groups, and nothing says which this restore is of",
            point.index,
            terms
                .iter()
                .map(u64::to_string)
                .collect::<Vec<_>>()
                .join(" and ")
        )));
    }

    let (chunks, from, log_bytes) = if position == point.index {
        (Vec::new(), position, 0)
    } else {
        choose(&listed, point.index, position)?
    };
    let description = checkpoints::describe(archive, &point.key, scratch).await?;
    Ok(Plan {
        target,
        position,
        held_at,
        archive_end,
        point,
        description,
        chunks,
        log_bytes,
        from,
    })
}

/// The position the archive held at `at` and the time it first did, from the
/// objects it lists: chunks (their last position) and checkpoints (theirs).
fn at_time(
    at: SystemTime,
    points: &[Point],
    listed: &[Listed],
) -> Result<(u64, SystemTime), Error> {
    let entries = || {
        listed
            .iter()
            .map(|l| (l.modified, l.chunk.last))
            .chain(points.iter().map(|p| (p.modified, p.index)))
    };
    let oldest = points.first().map_or(0, |p| p.index);
    let newest_time = entries().map(|(modified, _)| modified).max();
    if let Some(newest) = newest_time
        && at > newest + GRAIN
    {
        let end = entries().map(|(_, position)| position).max().unwrap_or(0);
        return Err(Error::PastEnd {
            target: Target::Time(at),
            end,
            end_time: Some(newest),
        });
    }
    let held = at.checked_sub(GRAIN).and_then(|cutoff| {
        entries()
            .filter(|&(modified, _)| modified <= cutoff)
            .max_by_key(|&(_, position)| position)
    });
    held.map(|(modified, position)| (position, modified))
        .ok_or_else(|| Error::BeforeOldest {
            target: Target::Time(at),
            oldest,
            earliest: entries().map(|(modified, _)| modified + GRAIN).min(),
        })
}

/// The fewest chunks that give every position after the checkpoint at
/// `checkpoint` up to `position`, the first position to read and the bytes of
/// the chunks. Looks for chunks that disagree about a position.
fn choose(
    listed: &[Listed],
    checkpoint: u64,
    position: u64,
) -> Result<(Vec<Chunk>, u64, u64), Error> {
    let within: Vec<&Listed> = listed
        .iter()
        .filter(|l| l.chunk.last >= checkpoint && l.chunk.first <= position)
        .collect();
    // Two chunks that end at one position with different last records hold two
    // histories: a restored group that went on writing into this archive, or a
    // node that was not of the group.
    let mut ends: BTreeMap<u64, u32> = BTreeMap::new();
    for l in within.iter().filter(|l| l.chunk.last <= position) {
        if let Some(&tail) = ends.get(&l.chunk.last)
            && tail != l.chunk.tail
        {
            return Err(Error::Diverged(format!(
                "the archived log holds two chunks that end at position {} with different last \
                 records (checksums {tail:08x} and {:08x}): two histories were written into it",
                l.chunk.last, l.chunk.tail
            )));
        }
        ends.insert(l.chunk.last, l.chunk.tail);
    }
    let all: Vec<Chunk> = within.iter().map(|l| l.chunk).collect();
    let gap = |at| Error::Gap {
        at,
        checkpoint,
        target: position,
    };
    let (wanted, from) = match log::cover(&all, checkpoint, position) {
        Ok(wanted) => (wanted, checkpoint),
        // No chunk holds the checkpoint's own record, which would be checked
        // against the checkpoint: the log may begin right after it.
        Err(log::Error::Gap { at }) if at == checkpoint => {
            match log::cover(&all, checkpoint + 1, position) {
                Ok(wanted) => (wanted, checkpoint + 1),
                Err(log::Error::Gap { at }) => return Err(gap(at)),
                Err(e) => return Err(Error::Log(e)),
            }
        }
        Err(log::Error::Gap { at }) => return Err(gap(at)),
        Err(e) => return Err(Error::Log(e)),
    };
    let bytes = wanted
        .iter()
        .map(|c| within.iter().find(|l| l.chunk == *c).map_or(0, |l| l.size))
        .sum();
    Ok((wanted, from, bytes))
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    use std::sync::{Arc, Mutex, PoisonError};
    use std::time::UNIX_EPOCH;

    use super::*;
    use crate::archive::{Archive, Error as ArchiveError, ObjectInfo, Stored};

    /// An archive in memory with the time of each object chosen by the test:
    /// the archive's clock is what the plan reads.
    #[derive(Clone, Default)]
    struct Timed {
        objects: Arc<Mutex<BTreeMap<String, (Vec<u8>, SystemTime)>>>,
    }

    impl Timed {
        fn put_at(&self, key: &str, bytes: &[u8], secs: u64) {
            self.objects
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(key.to_owned(), (bytes.to_vec(), at(secs)));
        }
    }

    impl Archive for Timed {
        async fn put(&self, key: &str, path: &Path) -> Result<(), ArchiveError> {
            self.put_at(key, &fs::read(path).unwrap(), 0);
            Ok(())
        }

        async fn put_if_absent(&self, key: &str, path: &Path) -> Result<Stored, ArchiveError> {
            self.put(key, path).await.map(|()| Stored::New)
        }

        async fn get(&self, key: &str, path: &Path) -> Result<u64, ArchiveError> {
            let objects = self.objects.lock().unwrap_or_else(PoisonError::into_inner);
            let (bytes, _) = objects.get(key).ok_or_else(|| ArchiveError::NotFound {
                key: key.to_owned(),
            })?;
            fs::write(path, bytes).unwrap();
            Ok(bytes.len() as u64)
        }

        async fn head(&self, key: &str) -> Result<Option<ObjectInfo>, ArchiveError> {
            let objects = self.objects.lock().unwrap_or_else(PoisonError::into_inner);
            Ok(objects.get(key).map(|(bytes, modified)| ObjectInfo {
                key: key.to_owned(),
                size: bytes.len() as u64,
                modified: *modified,
            }))
        }

        async fn list(
            &self,
            prefix: &str,
            start_after: Option<&str>,
        ) -> Result<Vec<ObjectInfo>, ArchiveError> {
            let objects = self.objects.lock().unwrap_or_else(PoisonError::into_inner);
            Ok(objects
                .iter()
                .filter(|(key, _)| {
                    key.starts_with(prefix) && start_after.is_none_or(|after| key.as_str() > after)
                })
                .map(|(key, (bytes, modified))| ObjectInfo {
                    key: key.clone(),
                    size: bytes.len() as u64,
                    modified: *modified,
                })
                .collect())
        }

        async fn delete(&self, key: &str) -> Result<(), ArchiveError> {
            self.objects
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(key);
            Ok(())
        }
    }

    fn at(secs: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(1_000_000 + secs)
    }

    /// A scratch directory.
    struct Dir(PathBuf);

    impl Dir {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let dir = std::env::temp_dir().join(format!(
                "hashtally-restore-plan-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Relaxed)
            ));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    /// A description of a checkpoint at `index` that the plan can read.
    fn description(index: u64, term: u64) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "format": 1,
            "position": {"term": term, "node": 1, "index": index},
            "group": false,
            "taken_ms": 0,
            "archived_ms": 0,
            "generation": 1,
            "references": 0,
            "live_references": 0,
            "segments": 0,
            "postings": 0,
            "manifest": {"key": "checkpoints/manifests/x", "bytes": 0, "sha256": "x"},
            "files": [],
        }))
        .unwrap()
    }

    fn checkpoint(archive: &Timed, index: u64, secs: u64) {
        let key = checkpoints::point_key(checkpoints::Position {
            term: 1,
            node: 1,
            index,
        });
        archive.put_at(&key, &description(index, 1), secs);
    }

    fn chunk(archive: &Timed, first: u64, last: u64, tail: u32, secs: u64) {
        archive.put_at(&Chunk { first, last, tail }.key(), &[0; 100], secs);
    }

    /// Checkpoints at 100 (t=10), 200 (t=100) and 300 (t=190), and a log in
    /// chunks of 50 from 51, one every 25 s from t=10.
    fn window() -> Timed {
        let archive = Timed::default();
        for (index, secs) in [(100, 10), (200, 100), (300, 190)] {
            checkpoint(&archive, index, secs);
        }
        for n in 0..=6u64 {
            let (first, last) = (51 + n * 50, 100 + n * 50);
            chunk(&archive, first, last, last as u32, 10 + n * 30);
        }
        archive
    }

    async fn planned(archive: &Timed, target: Target) -> Result<Plan, Error> {
        let dir = Dir::new();
        plan(archive, target, &dir.0).await
    }

    fn wanted(plan: &Plan) -> Vec<(u64, u64)> {
        plan.chunks.iter().map(|c| (c.first, c.last)).collect()
    }

    #[tokio::test]
    async fn the_latest_point_is_the_end_of_the_log_read_from_the_newest_checkpoint() {
        let archive = window();
        let plan = planned(&archive, Target::Latest).await.unwrap();
        assert_eq!((plan.position, plan.point.index), (400, 300));
        assert_eq!(plan.archive_end, 400);
        assert_eq!(wanted(&plan), [(251, 300), (301, 350), (351, 400)]);
        // The chunk that ends at the checkpoint holds its record, to check it by.
        assert_eq!(plan.from, 300);
        assert_eq!(plan.log_bytes, 300);
    }

    #[tokio::test]
    async fn the_newest_checkpoint_is_the_latest_point_when_the_log_stopped_before_it() {
        let archive = Timed::default();
        checkpoint(&archive, 100, 10);
        checkpoint(&archive, 500, 20);
        chunk(&archive, 1, 300, 7, 15);
        let plan = planned(&archive, Target::Latest).await.unwrap();
        assert_eq!((plan.position, plan.point.index), (500, 500));
        assert!(plan.chunks.is_empty(), "nothing to replay");
    }

    #[tokio::test]
    async fn a_position_starts_from_the_newest_checkpoint_at_or_before_it() {
        let archive = window();
        for (target, base, from, chunks) in [
            (100, 100, 100, vec![]),
            (101, 100, 100, vec![(51, 100), (101, 150)]),
            (199, 100, 100, vec![(51, 100), (101, 150), (151, 200)]),
            (200, 200, 200, vec![]),
            (233, 200, 200, vec![(151, 200), (201, 250)]),
            (400, 300, 300, vec![(251, 300), (301, 350), (351, 400)]),
        ] {
            let plan = planned(&archive, Target::Position(target)).await.unwrap();
            assert_eq!(plan.position, target);
            assert_eq!((plan.point.index, plan.from), (base, from), "{target}");
            assert_eq!(wanted(&plan), chunks, "{target}");
        }
    }

    #[tokio::test]
    async fn a_position_before_the_oldest_checkpoint_or_past_the_end_is_refused_by_name() {
        let archive = window();
        let e = planned(&archive, Target::Position(99)).await.unwrap_err();
        assert!(matches!(e, Error::BeforeOldest { .. }), "{e}");
        let text = e.to_string();
        assert!(
            text.contains("position 99") && text.contains("position 100"),
            "{text}"
        );
        let e = planned(&archive, Target::Position(401)).await.unwrap_err();
        assert!(matches!(e, Error::PastEnd { .. }), "{e}");
        let text = e.to_string();
        assert!(
            text.contains("position 401") && text.contains("400") && text.contains("--latest"),
            "{text}"
        );
        let e = planned(&Timed::default(), Target::Latest)
            .await
            .unwrap_err();
        assert!(matches!(e, Error::NoCheckpoint), "{e}");
    }

    #[tokio::test]
    async fn a_time_is_the_furthest_position_the_archive_held_at_least_a_grain_before_it() {
        let archive = window();
        // Chunk n (positions to 100 + 50n) was written at t = 10 + 30n, and the
        // checkpoints at 100 (t=10), 200 (t=100) and 300 (t=190).
        let cases: [(u64, u64); 9] = [
            // An object counts from a grain after it was written.
            (11, 100),
            (39, 100),
            (41, 150),
            (100, 200),
            (101, 250),
            (160, 300),
            (161, 350),
            (191, 400),
            (191, 400),
        ];
        for (secs, position) in cases {
            let plan = planned(&archive, Target::Time(at(secs))).await.unwrap();
            assert_eq!(plan.position, position, "t={secs}");
            assert!(plan.held_at.is_some_and(|held| held + GRAIN <= at(secs)));
        }
        // Before the first object a grain old.
        for secs in [0, 10] {
            let e = planned(&archive, Target::Time(at(secs))).await.unwrap_err();
            assert!(matches!(e, Error::BeforeOldest { .. }), "t={secs}: {e}");
        }
        // After the last, past what the archive can say.
        let last = 10 + 6 * 30;
        planned(&archive, Target::Time(at(last + 1))).await.unwrap();
        let e = planned(&archive, Target::Time(at(last + 2)))
            .await
            .unwrap_err();
        assert!(matches!(e, Error::PastEnd { .. }), "{e}");
        assert!(e.to_string().contains("--latest"), "{e}");
    }

    #[tokio::test]
    async fn a_late_upload_of_old_positions_cannot_move_the_map_back() {
        // A deposed leader's chunk, written at t=300, ends below what the new
        // leader had shipped by t=200.
        let archive = window();
        chunk(&archive, 101, 250, 250, 300);
        let plan = planned(&archive, Target::Time(at(301))).await.unwrap();
        assert_eq!(plan.position, 400);
        // And between, the running maximum is what it was.
        let plan = planned(&archive, Target::Time(at(250))).await.unwrap();
        assert_eq!(plan.position, 400);
    }

    #[tokio::test]
    async fn a_hole_in_the_log_is_a_gap_that_says_how_far_the_archive_reaches() {
        let archive = window();
        archive.objects.lock().unwrap().remove(
            &Chunk {
                first: 301,
                last: 350,
                tail: 350,
            }
            .key(),
        );
        let e = planned(&archive, Target::Latest).await.unwrap_err();
        let Error::Gap {
            at,
            checkpoint,
            target,
        } = e
        else {
            panic!("{e}");
        };
        assert_eq!((at, checkpoint, target), (301, 300, 400));
        let text = Error::Gap {
            at,
            checkpoint,
            target,
        }
        .to_string();
        assert!(
            text.contains("position 301") && text.contains("--at-position 300"),
            "{text}"
        );
        // A restore that stays before the hole is fine.
        planned(&archive, Target::Position(300)).await.unwrap();
        planned(&archive, Target::Position(299)).await.unwrap();
        let e = planned(&archive, Target::Position(350)).await.unwrap_err();
        assert!(matches!(e, Error::Gap { at: 301, .. }), "{e}");
    }

    #[tokio::test]
    async fn a_log_that_begins_after_the_checkpoint_is_a_gap_and_one_that_begins_at_it_is_not() {
        let archive = Timed::default();
        checkpoint(&archive, 100, 10);
        chunk(&archive, 101, 150, 1, 20);
        // The chunk holds nothing of position 100: it starts right after it.
        let plan = planned(&archive, Target::Latest).await.unwrap();
        assert_eq!((plan.from, plan.position), (101, 150));
        let archive = Timed::default();
        checkpoint(&archive, 100, 10);
        chunk(&archive, 103, 150, 1, 20);
        let e = planned(&archive, Target::Latest).await.unwrap_err();
        assert!(matches!(e, Error::Gap { at: 101, .. }), "{e}");
    }

    #[tokio::test]
    async fn two_histories_in_one_archive_are_diverged() {
        let archive = window();
        chunk(&archive, 301, 350, 0xbeef, 200);
        let e = planned(&archive, Target::Latest).await.unwrap_err();
        assert!(matches!(e, Error::Diverged(_)), "{e}");
        assert!(e.to_string().contains("position 350"), "{e}");
        // A restore that does not touch them is not refused.
        planned(&archive, Target::Position(300)).await.unwrap();

        let archive = window();
        archive.put_at(
            &checkpoints::point_key(checkpoints::Position {
                term: 2,
                node: 1,
                index: 200,
            }),
            &description(200, 2),
            120,
        );
        let e = planned(&archive, Target::Position(250)).await.unwrap_err();
        assert!(matches!(e, Error::Diverged(_)), "{e}");
        assert!(e.to_string().contains("terms 1 and 2"), "{e}");
        planned(&archive, Target::Position(150)).await.unwrap();
    }
}
