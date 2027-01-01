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
//! # What it may target
//!
//! The archive's retention (see [`retention`]) decides which checkpoints a
//! restore starts from and how far back it may go: `Kept::checkpoint_for` names
//! the checkpoint for a position (none below the log floor but at a kept
//! checkpoint's own position), and a time before the window is refused, since
//! the log that would say what the archive held then is gone. Retention is read
//! at this host's clock (`now`), put no earlier than the newest checkpoint.
//!
//! No format changes. A later release that stamps its log or its chunks
//! would write those stamps only after the upgrade's `finalize`, and a restore
//! would read both (see the upgrade rules of the specification).

use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, SystemTime};

use super::{Error, time};
use crate::archive::Archive;
use crate::archive::checkpoints::{self, Description, Point};
use crate::archive::log::{self, Chunk};
use crate::archive::retention::{self, Keep, Kept, Policy};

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

/// How the archive's retention (see [`retention`]) reads for a restore:
/// the checkpoints it keeps, from which a restore starts, and the moment it
/// is read at.
fn kept_by(points: &[Point], policy: &Policy, now: SystemTime) -> Kept {
    // The clock is this host's, which S3 holds to a quarter of an hour of its
    // own (it refuses a request from further off), and the margin the archive
    // keeps beyond its window is an hour. A host that is behind the archive's
    // newest checkpoint is put at it.
    let newest = points.iter().map(|p| p.modified).max().unwrap_or(now);
    retention::plan(points, now.max(newest), policy, |_| true)
}

/// Plan a restore to `target` from `archive`, as the archive's retention
/// `policy` stands at `now`. `scratch` is a directory that exists, for the
/// description of the checkpoint chosen.
///
/// # Errors
///
/// What the archive refuses to restore: no checkpoint at all, a target before
/// the oldest checkpoint, outside what retention keeps, or past the end of the
/// archive, a gap in the log, a history that differs; and the archive's own
/// failures.
pub async fn plan<A: Archive>(
    archive: &A,
    target: Target,
    scratch: &Path,
    policy: &Policy,
    now: SystemTime,
) -> Result<Plan, Error> {
    plan_from(archive, target, None, scratch, policy, now).await
}

/// Plan a restore as [`plan`] does, starting from the kept checkpoint at log
/// position `base` instead of the newest one at or before the target. Two
/// restores of one position from two checkpoints must give the same catalog, and
/// the restore drill holds them to it (see [`crate::drill`]).
///
/// # Errors
///
/// As [`plan`], and a `base` that no kept checkpoint is at, that is after the
/// position, or that is below the log floor (the log from it is gone) while the
/// position is not its own.
pub async fn plan_from<A: Archive>(
    archive: &A,
    target: Target,
    base: Option<u64>,
    scratch: &Path,
    policy: &Policy,
    now: SystemTime,
) -> Result<Plan, Error> {
    let points = checkpoints::list(archive, None).await?;
    if points.is_empty() {
        return Err(Error::NoCheckpoint);
    }
    // A restore starts from a checkpoint the archive keeps: one that retention
    // dropped may be listed for another grace yet, and the log after it is gone.
    let kept = kept_by(&points, policy, now);
    let (Some(oldest), Some(newest)) = (kept.checkpoints().first(), kept.checkpoints().last())
    else {
        return Err(Error::NoCheckpoint);
    };
    let (oldest_index, newest_index) = (oldest.index, newest.index);
    if let Target::Position(n) = target
        && n < oldest_index
    {
        return Err(Error::BeforeOldest {
            target,
            oldest: oldest_index,
            earliest: None,
        });
    }
    if let Target::Time(at) = target
        && kept.log_floor().is_some()
        && at < kept.window_start()
    {
        return Err(Error::Outside(format!(
            "{}: the archive's window opens at {} (it keeps {} days of the log), and before that \
             only the positions of the checkpoints it keeps can be restored, which a time cannot \
             name: ask for --at-position (the kept checkpoints are at {})",
            time::format(at),
            time::format(kept.window_start()),
            policy.window.as_secs() / 86_400,
            kept_list(&kept),
        )));
    }
    // What of the log is needed to tell: after the oldest checkpoint for a
    // time, which any position may answer to; after the one the target
    // starts from otherwise.
    let based = base_of(&kept, base)?;
    let listing_from = match (target, based) {
        (Target::Time(_), _) => oldest_index,
        (_, Some(based)) => based.index,
        (Target::Latest, None) => newest_index,
        (Target::Position(n), None) => {
            kept.checkpoint_for(n)
                .ok_or_else(|| outside(&kept, n, policy))?
                .index
        }
    };
    let listed = list_chunks(archive, listing_from).await?;
    let log_end = listed.iter().map(|l| l.chunk.last).max();
    let archive_end = log_end.map_or(newest_index, |end| end.max(newest_index));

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
            let kept_points: Vec<Point> = points
                .iter()
                .filter(|p| kept.keeps(&p.key))
                .cloned()
                .collect();
            let (position, held_at) = at_time(at, &kept_points, &listed)?;
            (position, Some(held_at))
        }
    };

    let keep = start_of(&kept, based, position, policy)?;
    let point = points
        .iter()
        .find(|p| p.key == keep.key)
        .cloned()
        .ok_or(Error::NoCheckpoint)?;
    one_history(&points, &point)?;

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

fn base_of(kept: &Kept, base: Option<u64>) -> Result<Option<&Keep>, Error> {
    base.map(|n| {
        kept.checkpoints()
            .iter()
            .find(|k| k.index == n)
            .ok_or_else(|| {
                Error::Usage(format!(
                    "--from-checkpoint {n}: the archive keeps no checkpoint at that position (it \
                     keeps {})",
                    kept_list(kept)
                ))
            })
    })
    .transpose()
}

/// The checkpoint a restore to `position` starts from: the one it was told to,
/// if that can be, else the newest kept at or before the position.
fn start_of<'k>(
    kept: &'k Kept,
    based: Option<&'k Keep>,
    position: u64,
    policy: &Policy,
) -> Result<&'k Keep, Error> {
    let Some(based) = based else {
        return kept
            .checkpoint_for(position)
            .ok_or_else(|| outside(kept, position, policy));
    };
    if based.index > position {
        return Err(Error::Usage(format!(
            "--from-checkpoint {}: the checkpoint is after the target, position {position}",
            based.index
        )));
    }
    if let Some(floor) = kept.log_floor()
        && based.index < floor
        && position != based.index
    {
        return Err(Error::Usage(format!(
            "--from-checkpoint {}: the log after a checkpoint below position {floor} is not kept, \
             so only a restore of that checkpoint's own position can start from it",
            based.index
        )));
    }
    Ok(based)
}

/// Two checkpoints at one position are of two histories: one of them is not
/// this group's.
fn one_history(points: &[Point], point: &Point) -> Result<(), Error> {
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
    Ok(())
}

fn kept_list(kept: &Kept) -> String {
    let mut list: Vec<String> = kept
        .checkpoints()
        .iter()
        .take(8)
        .map(|k| k.index.to_string())
        .collect();
    if kept.checkpoints().len() > list.len() {
        list.push("...".into());
    }
    list.join(", ")
}

/// Why `position` is outside what the archive keeps: below the position the log
/// is kept from, where only the kept checkpoints' own positions can be restored.
fn outside(kept: &Kept, position: u64, policy: &Policy) -> Error {
    let below = kept
        .checkpoints()
        .iter()
        .rev()
        .find(|k| k.index < position)
        .map(|k| k.index);
    let above = kept
        .checkpoints()
        .iter()
        .find(|k| k.index > position)
        .map(|k| k.index);
    let near: Vec<String> = [below, above]
        .into_iter()
        .flatten()
        .map(|n| n.to_string())
        .collect();
    Error::Outside(format!(
        "position {position} is outside what the archive keeps: its log is kept from position {} \
         (the {} days of the window and what precedes the checkpoint it starts from), and below \
         that only the positions of the checkpoints it keeps can be restored (the nearest are {}): \
         ask for one of those, or for a position from {} on",
        kept.log_floor().unwrap_or(0),
        policy.window.as_secs() / 86_400,
        near.join(" and "),
        kept.log_floor().unwrap_or(0),
    ))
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
mod tests;
