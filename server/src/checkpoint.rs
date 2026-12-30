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
//! checkpoint that is due waits for a moment when the flush holds up no write
//! ([`Lull`]): right after a write's own flush (the buffer then holds only
//! what came with the reference that filled it, however large that is), while
//! the buffer holds at most [`CHEAP_FLUSH`] postings, or once no write has
//! come for [`QUIET`]. Under a steady stream of writes the buffer fills and
//! empties every few hundred upserts of 4,150 rows; when writes stop, the
//! quiet comes. Writes that are small and steady bring neither for hours, so
//! after [`OVERDUE`] the checkpoint begins anyway: a log that is never
//! dropped is worse than one flush.

use std::time::{Duration, Instant};

use crate::release;
use crate::wal::LogId;

/// The start of a checkpoint's metadata.
const MAGIC: [u8; 4] = *b"HTCP";

/// The format of the metadata that follows the magic, for a node that leads
/// its own log: the position and nothing else.
const FORMAT: u16 = 1;

/// The format of a replicated node's, release 1's: the position, then the
/// group's membership as of it (see [`encode_group`]).
const GROUP_FORMAT: u16 = 2;

/// The format of a replicated node's checkpoint once its group is finalized
/// (release 2's): the position, then the group's level, a `u16`, then the
/// membership. A node of release 1 refuses it by its number, which is the point:
/// a checkpoint of this format is the first thing a group writes that a release
/// before it cannot read (see [`crate::release`]).
const LEVELLED_FORMAT: u16 = 3;

/// The level of a checkpoint of format 1 or 2: release 1's formats, whatever
/// build wrote them.
const FIRST_LEVEL: u16 = 1;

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

/// How long a checkpoint that is due waits for a moment when its flush holds
/// up no write. It then begins whatever the buffer holds, and costs the writes
/// behind it at most the flush of a full buffer, which they pay once a fill
/// anyway. At 35,000 rows a second or more, a buffer of a million postings
/// fills within it, and the checkpoint begins at that flush.
pub(crate) const OVERDUE: Duration = Duration::from_secs(30);

/// Whether writes wait behind the apply thread as it looks for a moment to
/// begin a checkpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Queue {
    Empty,
    Waiting,
}

/// What the apply thread knows of the writes it applied, to tell when the
/// flush a freeze begins with holds up none.
#[derive(Debug)]
pub(crate) struct Lull {
    /// When the last batch was applied, or the thread started.
    last_batch: Instant,
    /// Postings the write buffer held after it.
    buffered: usize,
    /// Whether it left fewer than there were: the buffer was full and became a
    /// segment, and holds only what came after.
    flushed: bool,
}

impl Lull {
    /// For a thread that starts at `now` and has applied nothing.
    pub(crate) fn new(now: Instant) -> Self {
        Self {
            last_batch: now,
            buffered: 0,
            flushed: false,
        }
    }

    /// A batch was applied at `now` and left `buffered` postings in the write
    /// buffer.
    pub(crate) fn applied(&mut self, buffered: usize, now: Instant) {
        self.flushed = buffered < self.buffered;
        self.buffered = buffered;
        self.last_batch = now;
    }

    /// When a checkpoint due at `due` begins, if no batch is applied before,
    /// with `buffered` postings in the write buffer: at once where its flush
    /// is cheap, or else after the quiet, which a write that waits is not, and
    /// [`OVERDUE`] after it was due at the latest.
    pub(crate) fn begins_at(&self, due: Instant, buffered: usize, queue: Queue) -> Instant {
        if self.flushed || buffered <= CHEAP_FLUSH {
            return due;
        }
        let overdue = due + OVERDUE;
        match queue {
            Queue::Empty => due.max(self.last_batch + QUIET).min(overdue),
            Queue::Waiting => overdue,
        }
    }
}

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
/// position as [`encode`] writes it, in the format a node at `level` writes
/// (release 1's, 2, below the group's finalize, release 2's, 3, above it, which
/// adds the level), then `membership`, the group's membership as of the
/// position (the JSON of openraft's stored membership: rare, and a text format
/// keeps a checkpoint written by one release readable by the next, as for the
/// membership entries of the log). The group needs it to start from the
/// checkpoint: the log it keeps may not hold the membership entry any more.
pub(crate) fn encode_group(position: LogId, membership: &[u8], level: u16) -> Vec<u8> {
    let format = release::checkpoint_at(level);
    let mut bytes = encode(position);
    bytes[4..6].copy_from_slice(&format.to_le_bytes());
    if format >= LEVELLED_FORMAT {
        bytes.extend_from_slice(&level.to_le_bytes());
    }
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
    /// The level the group had written at when the checkpoint was made: the
    /// release whose formats it writes. A checkpoint of format 1 or 2 is of
    /// release 1's.
    pub(crate) level: u16,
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
    let (membership, level) = match format {
        FORMAT if rest.is_empty() => (None, FIRST_LEVEL),
        FORMAT => {
            return Err(format!(
                "the store's metadata is {} bytes, not the {LEN} of a checkpoint's position",
                metadata.len()
            ));
        }
        GROUP_FORMAT => (Some(rest), FIRST_LEVEL),
        LEVELLED_FORMAT if release::CHECKPOINT_READS.contains(&format) => {
            let Some((level, membership)) = rest.split_first_chunk::<2>() else {
                return Err(format!(
                    "the store's metadata is {} bytes, too short for the level of a checkpoint of format {format}",
                    metadata.len()
                ));
            };
            (Some(membership), u16::from_le_bytes(*level))
        }
        _ => {
            return Err(format!(
                "the store's checkpoint position is of format {format}, which this build does not read \
                 (it reads 1, and a group's 2 to {}): written by a release after this one",
                release::CHECKPOINT_READS.end()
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
        level,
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
            ..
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
    /// When the operations applied since were seen to reach `entries`.
    reached: Option<Instant>,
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
            reached: None,
            not_before: None,
        }
    }

    /// Whether operations up to `applied` hold any the last checkpoint does
    /// not.
    pub(crate) fn behind(&self, applied: u64) -> bool {
        applied > self.from
    }

    /// Whether the operations up to `applied` that the last checkpoint does
    /// not hold are as many as make one due.
    fn enough(&self, applied: u64) -> bool {
        self.entries
            .is_some_and(|n| applied.saturating_sub(self.from) >= n)
    }

    /// The log was applied up to `applied` at `now`.
    pub(crate) fn applied(&mut self, applied: u64, now: Instant) {
        if self.reached.is_none() && self.enough(applied) {
            self.reached = Some(now);
        }
    }

    /// When a checkpoint is due for a store that has applied the log up to
    /// `applied`, if no more is applied: `None` while none would be.
    pub(crate) fn due_at(&self, applied: u64) -> Option<Instant> {
        if !self.behind(applied) {
            return None;
        }
        let by_entries = self
            .enough(applied)
            .then(|| self.reached.unwrap_or(self.began));
        let by_time = self.every.map(|every| self.began + every);
        let at = by_entries.into_iter().chain(by_time).min()?;
        Some(self.not_before.map_or(at, |not_before| at.max(not_before)))
    }

    /// A checkpoint began at `now` at log position `at`; the position the
    /// one before it began at, for [`Schedule::failed`].
    pub(crate) fn begin(&mut self, at: u64, now: Instant) -> u64 {
        self.began = now;
        self.reached = None;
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
        format[4] = 9;
        assert!(decode(&format).unwrap_err().contains("format 9"));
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
        let bytes = encode_group(position, br#"{"log_id":null}"#, release::OLDEST);
        assert_eq!(
            read(&bytes),
            Ok(Some(Recorded {
                position,
                membership: Some(br#"{"log_id":null}"#),
                level: FIRST_LEVEL,
            }))
        );
        assert_eq!(
            read(&encode(position)),
            Ok(Some(Recorded {
                position,
                membership: None,
                level: FIRST_LEVEL,
            })),
            "a node that leads its own log records none"
        );
        // Its store is a group's: a node of its own log does not take it up.
        assert!(decode(&bytes).unwrap_err().contains("group"));
        let empty = encode_group(position, b"", release::OLDEST);
        assert_eq!(read(&empty).unwrap().unwrap().membership, Some(&b""[..]));
    }

    /// The bytes release 1 wrote for a group's checkpoint at term 4, node 2,
    /// index 1234 with the membership `{}`: magic, format 2, two zeros, the
    /// position, the membership.
    const RELEASE_1_BYTES: [u8; 34] = [
        b'H', b'T', b'C', b'P', 2, 0, 0, 0, // magic, format, zeros
        4, 0, 0, 0, 0, 0, 0, 0, // term
        2, 0, 0, 0, 0, 0, 0, 0, // node
        0xd2, 0x04, 0, 0, 0, 0, 0, 0, // index
        b'{', b'}', // membership
    ];

    #[test]
    fn a_checkpoint_of_the_release_before_is_read_and_one_not_yet_finalized_is_written_as_it_was() {
        let position = LogId {
            term: 4,
            node: 2,
            index: 1234,
        };
        let before = &RELEASE_1_BYTES[..];
        let recorded = read(before).unwrap().unwrap();
        assert_eq!(
            (recorded.position, recorded.membership, recorded.level),
            (position, Some(&b"{}"[..]), FIRST_LEVEL)
        );
        // A node of release 2 whose group is not finalized writes the same bytes.
        assert_eq!(encode_group(position, b"{}", release::OLDEST), before);
    }

    #[test]
    fn a_finalized_groups_checkpoint_records_its_level_in_a_format_the_release_before_refuses() {
        let position = LogId {
            term: 4,
            node: 2,
            index: 1234,
        };
        let finalized = encode_group(position, br#"{"a":1}"#, release::RELEASE);
        assert_eq!(finalized[4..6], LEVELLED_FORMAT.to_le_bytes());
        assert_eq!(
            read(&finalized),
            Ok(Some(Recorded {
                position,
                membership: Some(br#"{"a":1}"#),
                level: release::RELEASE,
            }))
        );
        // Release 1's reader took formats 1 and 2 only: it names the format it
        // does not read, and does not guess.
        let mut as_release_1 = finalized.clone();
        as_release_1[4] = 9;
        assert!(read(&as_release_1).unwrap_err().contains("does not read"));
        // Cut before the level ends, it is damaged, not another format.
        let short = &finalized[..=LEN];
        assert!(read(short).unwrap_err().contains("too short"));
        // A level is carried through an empty membership too.
        let bare = encode_group(position, b"", release::RELEASE);
        assert_eq!(read(&bare).unwrap().unwrap().level, release::RELEASE);
    }

    #[test]
    fn a_checkpoint_is_due_by_entries_or_time_and_only_when_behind() {
        let mut schedule = Schedule::new(Duration::from_secs(60), 10, 5);
        let now = now_of(&schedule);
        assert!(!due(&schedule, 5, now), "nothing applied since");
        assert!(!due(&schedule, 14, now));
        assert!(due(&schedule, 15, now), "ten operations");
        let later = now + Duration::from_secs(61);
        assert!(due(&schedule, 6, later), "a minute and one operation");
        assert!(!due(&schedule, 5, later), "a minute and nothing new");
        assert_eq!(schedule.due_at(5), None);
        assert_eq!(
            schedule.due_at(6),
            Some(now_of(&schedule) + Duration::from_secs(60))
        );
        assert_eq!(schedule.due_at(15), Some(now_of(&schedule)));

        let before = schedule.begin(15, now);
        assert_eq!(before, 5);
        assert!(!due(&schedule, 16, now));
        schedule.failed(before, now);
        assert!(!due(&schedule, 30, now), "held off after a failure");
        assert!(due(&schedule, 30, now + RETRY));
        assert!(schedule.due_at(30).is_some_and(|at| at >= now + RETRY));
    }

    #[test]
    fn zero_turns_a_trigger_off() {
        let now = Instant::now();
        let schedule = Schedule::new(Duration::ZERO, 0, 0);
        assert!(!due(
            &schedule,
            1_000_000,
            now + Duration::from_secs(1 << 20)
        ));
        assert_eq!(schedule.due_at(1), None);
        assert!(schedule.behind(1));
    }

    #[test]
    fn a_checkpoint_due_by_entries_is_due_since_they_were_reached() {
        let mut schedule = Schedule::new(Duration::from_secs(60), 10, 0);
        let began = now_of(&schedule);
        let at = |s: u64| began + Duration::from_secs(s);
        schedule.applied(9, at(20));
        assert_eq!(schedule.due_at(9), Some(at(60)), "by the clock");
        schedule.applied(10, at(25));
        schedule.applied(11, at(26));
        assert_eq!(schedule.due_at(11), Some(at(25)), "the first to reach ten");
        // The clock came first: more operations do not put it off.
        let mut schedule = Schedule::new(Duration::from_secs(60), 10, 0);
        let began = now_of(&schedule);
        schedule.applied(10, began + Duration::from_secs(70));
        assert_eq!(schedule.due_at(10), Some(began + Duration::from_secs(60)));
        // The next one counts anew.
        schedule.begin(10, began + Duration::from_secs(80));
        assert_eq!(schedule.due_at(11), Some(began + Duration::from_secs(140)));
    }

    #[test]
    fn a_checkpoint_begins_where_its_flush_holds_up_no_write() {
        let start = Instant::now();
        let at = |ms: u64| start + Duration::from_millis(ms);
        let mut lull = Lull::new(start);
        // References of 8,000 rows, two a second: the buffer never holds as
        // little as a cheap flush, and no quiet comes.
        let due = at(1_200);
        lull.applied(8_000, at(500));
        lull.applied(16_000, at(1_000));
        let begins = |lull: &Lull, buffered| lull.begins_at(due, buffered, Queue::Empty);
        assert_eq!(begins(&lull, 16_000), at(2_000), "the quiet, if it comes");
        assert_eq!(
            lull.begins_at(due, 16_000, Queue::Waiting),
            due + OVERDUE,
            "a write waits: it is not quiet"
        );
        // The reference that fills the buffer leaves only itself in it.
        lull.applied(8_000, at(1_500));
        assert_eq!(begins(&lull, 8_000), due);
        assert_eq!(lull.begins_at(due, 8_000, Queue::Waiting), due);
        lull.applied(16_000, at(2_000));
        assert_eq!(begins(&lull, 16_000), at(3_000), "and the next adds to it");
        // Little in the buffer is cheap whatever came before.
        assert_eq!(begins(&lull, CHEAP_FLUSH), due);
    }

    #[test]
    fn a_checkpoint_does_not_wait_for_ever() {
        let start = Instant::now();
        let mut lull = Lull::new(start);
        // Small writes, never a second apart, that do not fill the buffer.
        let mut now = start;
        let mut buffered = 100_000;
        let begun = loop {
            now += Duration::from_millis(900);
            buffered += 10;
            lull.applied(buffered, now);
            if now >= lull.begins_at(start, buffered, Queue::Empty) {
                break now;
            }
            assert!(now < start + OVERDUE * 2, "it never begins");
        };
        assert!(begun >= start + OVERDUE);
    }

    /// Whether a checkpoint is due at `now` for a store that has applied the
    /// log up to `applied`.
    fn due(schedule: &Schedule, applied: u64, now: Instant) -> bool {
        schedule.due_at(applied).is_some_and(|at| now >= at)
    }

    /// When the schedule's clock started.
    fn now_of(schedule: &Schedule) -> Instant {
        schedule.began
    }
}
