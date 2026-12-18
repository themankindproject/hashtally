//! Checkpoints of a store that takes writes: the log position each records,
//! and when the next is due.
//!
//! A checkpoint is the library's save in three steps
//! ([`hashtally::CatalogStore::checkpoint`], [`hashtally::Checkpoint::write`],
//! [`hashtally::CatalogStore::finish_deferred`]) with the log id of the last
//! operation applied in the manifest's metadata, which the library writes in
//! the same atomic step as the catalog. A restart opens the store at that
//! position and replays only the log after it ([`recover`](crate::recover)),
//! and the log up to it can go.
//!
//! The apply thread freezes the store and finishes the checkpoint, the two
//! short steps; a thread of its own writes the files between them while
//! writes go on, then clears what the finished checkpoint left and drops the
//! log it covers (see [`write`](crate::write)).
//!
//! # When
//!
//! Once [`Config::checkpoint_every`](crate::Config::checkpoint_every) has
//! passed since the last checkpoint began, or
//! [`Config::checkpoint_entries`](crate::Config::checkpoint_entries)
//! operations were applied since, whichever comes first, and no checkpoint is
//! in flight. A freeze first moves the write buffer into a segment, which
//! costs about 100 to 200 ns a buffered posting (100 to 200 ms for a buffer
//! of a million), while the freeze itself is a tenth of a millisecond. So a
//! checkpoint that is due begins only where the flush holds up no write: when
//! the buffer holds at most [`CHEAP_FLUSH`] postings, which it does right
//! after a write's own flush (the buffer then holds only the reference that
//! filled it), or once no write has come for [`QUIET`]. Under a steady stream of writes the buffer fills and empties
//! every few hundred upserts of 4,150 rows; when writes stop, the quiet
//! comes.

use std::time::{Duration, Instant};

use crate::wal::LogId;

/// The start of a checkpoint's metadata.
const MAGIC: [u8; 4] = *b"HTCP";

/// The format of the metadata that follows the magic, for a node that leads
/// its own log: the position and nothing else.
const FORMAT: u16 = 1;

/// The format of a replicated node's: the position, then the group's
/// membership as of it (see [`encode_group`]).
const GROUP_FORMAT: u16 = 2;

/// The length of a position: magic, format, two bytes of zeros, and the term,
/// node and index of the log id.
const LEN: usize = 4 + 2 + 2 + 3 * 8;

/// How long a checkpoint that failed holds off the next.
const RETRY: Duration = Duration::from_secs(30);

/// The most postings in the write buffer for which a freeze begins whenever
/// a checkpoint is due: a freeze, flush included, of under a millisecond.
/// After a flush the buffer holds the reference that filled it, and the
/// freeze of a buffer of one reference of 4,150 rows took 0.15 to 0.56 ms
/// on the laptop, about 135 ns a posting.
pub(crate) const CHEAP_FLUSH: usize = 6144;

/// How long without a write after which a checkpoint that is due begins
/// whatever the write buffer holds.
pub(crate) const QUIET: Duration = Duration::from_secs(1);

/// The metadata of a checkpoint at `position`, the log id of the last
/// operation applied to the store it saves. Little-endian.
pub(crate) fn encode(position: LogId) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(LEN);
    bytes.extend_from_slice(&MAGIC);
    bytes.extend_from_slice(&FORMAT.to_le_bytes());
    bytes.extend_from_slice(&[0, 0]);
    for word in [position.term, position.node, position.index] {
        bytes.extend_from_slice(&word.to_le_bytes());
    }
    bytes
}

/// The metadata of a checkpoint of a replicated node at `position`: the
/// position as [`encode`] writes it, in format 2, then `membership`, the
/// group's membership as of the position (the JSON of openraft's stored
/// membership: rare, and a text format keeps a checkpoint written by one
/// release readable by the next, as for the membership entries of the log).
/// The group needs it to start from the checkpoint: the log it keeps may not
/// hold the membership entry any more.
pub(crate) fn encode_group(position: LogId, membership: &[u8]) -> Vec<u8> {
    let mut bytes = encode(position);
    bytes[4..6].copy_from_slice(&GROUP_FORMAT.to_le_bytes());
    bytes.extend_from_slice(membership);
    bytes
}

/// What a checkpoint's metadata holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Recorded<'a> {
    /// The log id of the last operation applied to the store.
    pub(crate) position: LogId,
    /// The group's membership as of the position, as [`encode_group`] took
    /// it: `None` for a node that leads its own log.
    pub(crate) membership: Option<&'a [u8]>,
}

/// What `metadata` records, of either format, or `None` for a store no
/// checkpoint wrote (an empty directory, or one the import made), which
/// stands at the start of the log.
pub(crate) fn read(metadata: &[u8]) -> Result<Option<Recorded<'_>>, String> {
    if metadata.is_empty() {
        return Ok(None);
    }
    let Some((bytes, rest)) = metadata.split_first_chunk::<LEN>() else {
        return Err(format!(
            "the store's metadata is {} bytes, shorter than the {LEN} of a checkpoint's position",
            metadata.len()
        ));
    };
    let (head, words) = bytes.split_at(8);
    if head[..4] != MAGIC {
        return Err("the store's metadata is not a checkpoint's position".into());
    }
    let format = u16::from_le_bytes([head[4], head[5]]);
    let membership = match format {
        FORMAT if rest.is_empty() => None,
        FORMAT => {
            return Err(format!(
                "the store's metadata is {} bytes, not the {LEN} of a checkpoint's position",
                metadata.len()
            ));
        }
        GROUP_FORMAT => Some(rest),
        _ => {
            return Err(format!(
                "the store's checkpoint position is of format {format}, which this build does not read"
            ));
        }
    };
    let word =
        |at: usize| u64::from_le_bytes(words[at * 8..at * 8 + 8].try_into().expect("eight bytes"));
    Ok(Some(Recorded {
        position: LogId {
            term: word(0),
            node: word(1),
            index: word(2),
        },
        membership,
    }))
}

/// The position a node that leads its own log recorded, or `None` for a
/// store no checkpoint wrote. A store a replicated node wrote is refused:
/// its log is a group's, and the node would apply it as its own.
pub(crate) fn decode(metadata: &[u8]) -> Result<Option<LogId>, String> {
    match read(metadata)? {
        None => Ok(None),
        Some(Recorded {
            position,
            membership: None,
        }) => Ok(Some(position)),
        Some(_) => Err("the store's checkpoint was written by a node of a group".into()),
    }
}

/// When the next checkpoint is due: the triggers, and where the last one
/// began.
#[derive(Debug)]
pub(crate) struct Schedule {
    /// The time trigger, if any.
    every: Option<Duration>,
    /// The operations trigger, if any.
    entries: Option<u64>,
    /// The log position the last checkpoint began at: the store's on disk,
    /// or the one being written.
    from: u64,
    /// When it began, or when the node started.
    began: Instant,
    /// After a checkpoint failed: none begins before this.
    not_before: Option<Instant>,
}

impl Schedule {
    /// A schedule for a store whose last checkpoint is at `from`; zero
    /// turns a trigger off.
    pub(crate) fn new(every: Duration, entries: u64, from: u64) -> Self {
        Self {
            every: (!every.is_zero()).then_some(every),
            entries: (entries > 0).then_some(entries),
            from,
            began: Instant::now(),
            not_before: None,
        }
    }

    /// Whether operations up to `applied` hold any the last checkpoint does
    /// not.
    pub(crate) fn behind(&self, applied: u64) -> bool {
        applied > self.from
    }

    /// When a checkpoint is due for a store that has applied the log up to
    /// `applied`, if no more is applied: `None` while none would be.
    pub(crate) fn due_at(&self, applied: u64) -> Option<Instant> {
        if !self.behind(applied) {
            return None;
        }
        let at = if self.entries.is_some_and(|n| applied - self.from >= n) {
            self.began
        } else {
            self.began + self.every?
        };
        Some(self.not_before.map_or(at, |not_before| at.max(not_before)))
    }

    /// Whether a checkpoint is due at `now` for a store that has applied
    /// the log up to `applied`.
    pub(crate) fn due(&self, applied: u64, now: Instant) -> bool {
        self.due_at(applied).is_some_and(|at| now >= at)
    }

    /// A checkpoint began at `now` at log position `at`; the position the
    /// one before it began at, for [`Schedule::failed`].
    pub(crate) fn begin(&mut self, at: u64, now: Instant) -> u64 {
        self.began = now;
        self.not_before = None;
        std::mem::replace(&mut self.from, at)
    }

    /// The checkpoint that began last failed: the store on disk is still at
    /// `from`, and the next one waits a while.
    pub(crate) fn failed(&mut self, from: u64, now: Instant) {
        self.from = from;
        self.not_before = Some(now + RETRY);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_position_reads_back_as_written() {
        let position = LogId {
            term: 7,
            node: 3,
            index: u64::MAX - 1,
        };
        let bytes = encode(position);
        assert_eq!(bytes.len(), LEN);
        assert_eq!(decode(&bytes), Ok(Some(position)));
        assert_eq!(decode(&[]), Ok(None));
    }

    #[test]
    fn metadata_that_is_not_a_position_is_refused() {
        let good = encode(LogId {
            term: 1,
            node: 1,
            index: 9,
        });
        assert!(decode(&good[..LEN - 1]).is_err());
        let mut magic = good.clone();
        magic[0] ^= 1;
        assert!(decode(&magic).is_err());
        let mut format = good.clone();
        format[4] = 3;
        assert!(decode(&format).unwrap_err().contains("format 3"));
        let mut longer = good;
        longer.push(0);
        assert!(decode(&longer).is_err(), "a position has nothing after it");
    }

    #[test]
    fn a_groups_checkpoint_records_the_membership_beside_the_position() {
        let position = LogId {
            term: 4,
            node: 2,
            index: 1234,
        };
        let bytes = encode_group(position, br#"{"log_id":null}"#);
        assert_eq!(
            read(&bytes),
            Ok(Some(Recorded {
                position,
                membership: Some(br#"{"log_id":null}"#),
            }))
        );
        assert_eq!(
            read(&encode(position)),
            Ok(Some(Recorded {
                position,
                membership: None,
            })),
            "a node that leads its own log records none"
        );
        // Its store is a group's: a node of its own log does not take it up.
        assert!(decode(&bytes).unwrap_err().contains("group"));
        let empty = encode_group(position, b"");
        assert_eq!(read(&empty).unwrap().unwrap().membership, Some(&b""[..]));
    }

    #[test]
    fn a_checkpoint_is_due_by_entries_or_time_and_only_when_behind() {
        let mut schedule = Schedule::new(Duration::from_secs(60), 10, 5);
        let now = now_of(&schedule);
        assert!(!schedule.due(5, now), "nothing applied since");
        assert!(!schedule.due(14, now));
        assert!(schedule.due(15, now), "ten operations");
        let later = now + Duration::from_secs(61);
        assert!(schedule.due(6, later), "a minute and one operation");
        assert!(!schedule.due(5, later), "a minute and nothing new");
        assert_eq!(schedule.due_at(5), None);
        assert_eq!(
            schedule.due_at(6),
            Some(now_of(&schedule) + Duration::from_secs(60))
        );
        assert_eq!(schedule.due_at(15), Some(now_of(&schedule)));

        let before = schedule.begin(15, now);
        assert_eq!(before, 5);
        assert!(!schedule.due(16, now));
        schedule.failed(before, now);
        assert!(!schedule.due(30, now), "held off after a failure");
        assert!(schedule.due(30, now + RETRY));
        assert!(schedule.due_at(30).is_some_and(|at| at >= now + RETRY));
    }

    #[test]
    fn zero_turns_a_trigger_off() {
        let now = Instant::now();
        let schedule = Schedule::new(Duration::ZERO, 0, 0);
        assert!(!schedule.due(1_000_000, now + Duration::from_secs(1 << 20)));
        assert_eq!(schedule.due_at(1), None);
        assert!(schedule.behind(1));
    }

    /// When the schedule's clock started.
    fn now_of(schedule: &Schedule) -> Instant {
        schedule.began
    }
}
