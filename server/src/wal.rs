//! The write-ahead log: every write is made durable here before the service
//! answers it, and the same log becomes openraft's log store.
//!
//! A log is a directory of **segment files**, named by the index of their
//! first record, and a **purge record**. A segment is closed and the next one
//! started once it would pass 64 MiB; nothing is preallocated (a first write
//! into a zero-filled file stalled 80 to 100 ms on the spike's disk).
//! Integers are little-endian.
//!
//! ```text
//! segment header  magic "HTWL" 4 | format u16 | zero 2 | first index u64 | crc32c u32       20 bytes
//! record          crc32c u32 | payload length u32 | term u64 | node u64 | index u64
//!                 | kind u8 | payload                                                       33 bytes + payload
//! purge record    term u64 | node u64 | index u64 | crc32c u32                               28 bytes
//! ```
//!
//! The record's checksum covers every byte after it, so a damaged length is
//! caught like a damaged payload, and a record of zeros (a file a crash
//! extended but never wrote) does not pass for an empty one. The term, the
//! leader's node id and the index are what openraft's log id holds; `kind` is
//! a tag the caller owns, and the payload is opaque. An index is the log
//! position the service answers as `lsn`.
//!
//! # Appending and syncing
//!
//! [`Wal::append`] writes the records on the calling thread, into the page
//! cache (about 20 µs for 33 KiB), so that they can be read at once, and a
//! sync thread makes them durable. Every batch written since the sync
//! thread's last sync is covered by its next one: callers that arrive while
//! an `fdatasync` runs are written meanwhile and share the next. The
//! returned [`Pending`] resolves, with the indexes the records got, only after
//! a sync that began after they were written has returned. A call's records
//! are cut into batches of at most 1 MiB, each written with one vectored
//! write, so that a long call is synced while it is still being written; a
//! record over the cap is a batch of its own.
//!
//! The caller's memory goes to the kernel as it is: nothing is copied or
//! allocated per record, and a call allocates once, for the channel the
//! sync thread answers on.
//!
//! A caller that only has to pass the news on (openraft's log store, which
//! hands it to a callback) uses [`Wal::append_at_then`]: the sync thread makes
//! the call itself, right after the `fdatasync`, and no task is spawned and no
//! thread woken to await a [`Pending`].
//!
//! A write or sync that fails stops the log ([`Error::Failed`]): after a
//! failed `fdatasync` the file's contents are unknown, and a retry could
//! report success for bytes that never reached the disk.
//!
//! # Reading
//!
//! [`Wal::read`] reads a range in one `pread` per segment and checks each
//! record's checksum. Payloads are slices of that one buffer.
//!
//! # Recovery
//!
//! [`Wal::open`] reads every record of every segment (see [`Recovery`]).
//! A torn tail is cut; a bad checksum anywhere else is an [`Error::Corrupt`]
//! and the node must stop.
//!
//! # The committed position
//!
//! [`Wal::set_committed`] keeps it in memory and nowhere else. A copy on disk
//! is safe only if it is written after the sync that covers the index it
//! names; a follower is told a position is committed before its own copy of
//! the entries is durable, so a copy written ahead of the sync pointed past the
//! end of the log after a power cut and openraft refused to start.
//!
//! # Where the log stands
//!
//! [`Wal::extent`] is a handle on the first and last index, the last index a
//! sync has made durable and the bytes of the segment files, read from
//! atomics: the log stores them under the lock it holds to change what it
//! has (three relaxed stores an append) and the sync thread stores the
//! durable one after each sync. A gauge reads them without waiting for an
//! append, a purge or a sync.
//!
//! Unix only: positional reads, directory syncs.

use std::fmt;
use std::fs::{self, File};
use std::future::Future;
use std::io;
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering::Acquire, Ordering::Relaxed, Ordering::Release};
use std::sync::{Arc, RwLock};
use std::task::{Context, Poll};

use bytes::Bytes;
use tokio::sync::oneshot;

use crate::release::Level;

mod error;
mod flusher;
mod purged;
mod record;
mod recover;
mod segment;
#[cfg(test)]
mod tests;

pub use error::Error;
pub use flusher::SyncReport;
pub use record::{Entry, LogId, MAX_PAYLOAD, Record};
pub use recover::Recovery;

use error::Failure;
use flusher::{Callback, Done, Flusher, Request, sync_file};
use record::parse_head;
use segment::{Handle, Segment, append_records, file_name, sync_dir};

// An object of the archived log is a run of records in the segment format
// (see `archive::log`), so the archive reads and writes them with these.
pub(crate) use record::{HEAD_LEN, encode_head};
pub(crate) use segment::{HEADER_LEN, decode_header, encode_header, verify};

/// The index the first record of a log gets when no one names one: index 0
/// is left free, so that a position of 0 can mean "nothing".
pub const FIRST_INDEX: u64 = 1;

/// Told after each sync, on the sync thread: keep it short and lock-free.
pub type SyncObserver = Arc<dyn Fn(&SyncReport) + Send + Sync>;

#[cfg(test)]
type SyncHook = Arc<dyn Fn(&Handle) -> io::Result<()> + Send + Sync>;

/// Where the log stands, readable without its lock: for gauges, which must
/// not wait for an append or a purge that holds it. [`Wal::extent`] hands out
/// the handle, which stays valid, frozen at the last change, after the log is
/// dropped.
///
/// The log publishes it with every change to what it holds, a few relaxed
/// stores under the lock it holds already, and the sync thread publishes
/// `durable` after each sync. The fields are written one after another, so a
/// read may see one of a change without another.
#[derive(Debug, Default)]
pub struct Extent {
    first: AtomicU64,
    last: AtomicU64,
    bytes: AtomicU64,
    durable: Alone,
}

/// A counter on a cache line of its own: the sync thread stores `durable` once
/// a sync, and every append stores the others, so on one line each would take
/// the line from the other.
#[derive(Debug, Default)]
#[repr(align(64))]
struct Alone(AtomicU64);

impl Extent {
    /// The lowest index a read returns, or the index the next append is given
    /// when the log holds no record.
    pub fn first(&self) -> u64 {
        self.first.load(Relaxed)
    }

    /// The index of the last record appended, or of the purge point when none
    /// remains; 0 for a log that never held one.
    pub fn last(&self) -> u64 {
        self.last.load(Relaxed)
    }

    /// The index of the last record a sync has made durable. A log that was
    /// opened counts the records it found as durable: it read them back from
    /// the disk.
    pub fn durable(&self) -> u64 {
        self.durable.0.load(Relaxed)
    }

    /// Bytes of the segment files, headers included.
    pub fn bytes(&self) -> u64 {
        self.bytes.load(Relaxed)
    }

    /// The extent of a log whose last record is `last`.
    #[cfg(test)]
    pub(crate) fn at(last: u64) -> Self {
        let extent = Self::default();
        extent.set_last(last);
        extent
    }

    /// Say that the last record is `last`.
    #[cfg(test)]
    pub(crate) fn set_last(&self, last: u64) {
        self.last.store(last, Relaxed);
    }

    /// Publish what `state` holds.
    fn publish(&self, state: &State) {
        let last = state.last.or(state.purged).map_or(0, |id| id.index);
        self.first
            .store(state.first_index().unwrap_or(last + 1), Relaxed);
        self.last.store(last, Relaxed);
        self.bytes.store(state.bytes, Relaxed);
    }
}

/// The log's settings.
#[derive(Clone)]
pub struct Options {
    /// A segment is closed once the next batch would pass this size. 64 MiB.
    /// At most 2 GiB; a segment may pass it by one record that is larger
    /// than the rest.
    pub segment_bytes: u64,
    /// The most bytes of records one batch holds, heads included. 1 MiB. A
    /// record larger than this is a batch of its own.
    pub max_batch_bytes: usize,
    /// Called after each sync with what it covered.
    pub observer: Option<SyncObserver>,
    /// The level the node writes its formats at (see [`crate::release`]): a
    /// segment is made in the format the level asks for when it is made, so a
    /// log holds segments of both formats from the moment its group is
    /// finalized, and a build reads both.
    pub level: Level,
    /// Replaces `fdatasync` in tests: to delay it, fail it, or see what is
    /// synced when the callers are answered.
    #[cfg(test)]
    pub(crate) sync_hook: Option<SyncHook>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            segment_bytes: 64 << 20,
            max_batch_bytes: 1 << 20,
            observer: None,
            level: Level::default(),
            #[cfg(test)]
            sync_hook: None,
        }
    }
}

impl fmt::Debug for Options {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Options")
            .field("segment_bytes", &self.segment_bytes)
            .field("max_batch_bytes", &self.max_batch_bytes)
            .field("observer", &self.observer.is_some())
            .finish_non_exhaustive()
    }
}

impl Options {
    fn validate(&self) -> Result<(), Error> {
        let smallest = segment::HEADER_LEN + HEAD_LEN as u64;
        if !(smallest..=1 << 31).contains(&self.segment_bytes) {
            return Err(Error::Invalid(format!(
                "segment_bytes {} is outside {smallest}..={}",
                self.segment_bytes,
                1u64 << 31
            )));
        }
        if self.max_batch_bytes == 0 {
            return Err(Error::Invalid("max_batch_bytes is zero".into()));
        }
        Ok(())
    }
}

/// The channel a sync thread answers an append on.
type Answer = oneshot::Receiver<Result<(), Error>>;

/// An append written and waiting for its sync. Resolves to the indexes the
/// records got once they are durable; `.await` it, or [`wait`](Self::wait)
/// for it on a thread.
///
/// Dropping it stops the waiting, not the append: the records are in the log
/// either way.
#[must_use = "the records are not durable until this resolves"]
#[derive(Debug)]
pub struct Pending {
    indexes: Range<u64>,
    done: Option<Answer>,
}

impl Pending {
    /// The indexes the records were given. Known at once; the records are
    /// durable only when this resolves.
    pub fn indexes(&self) -> Range<u64> {
        self.indexes.clone()
    }

    /// Block until the records are durable.
    ///
    /// # Panics
    ///
    /// When called from inside an async runtime's thread: `.await` there.
    pub fn wait(self) -> Result<Range<u64>, Error> {
        match self.done {
            None => Ok(self.indexes),
            Some(done) => done
                .blocking_recv()
                .map_err(|_| Error::Closed)?
                .map(|()| self.indexes),
        }
    }
}

impl Future for Pending {
    type Output = Result<Range<u64>, Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Some(done) = self.done.as_mut() else {
            return Poll::Ready(Ok(self.indexes.clone()));
        };
        let result = match Pin::new(done).poll(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(_)) => Err(Error::Closed),
            Poll::Ready(Ok(result)) => result,
        };
        self.done = None;
        Poll::Ready(result.map(|()| self.indexes.clone()))
    }
}

/// What the log knows about its records, under one lock.
#[derive(Debug, Default)]
struct State {
    segments: Vec<Segment>,
    /// The last record dropped by a purge.
    purged: Option<LogId>,
    /// The last record present.
    last: Option<LogId>,
    committed: Option<LogId>,
    /// The bytes of the segment files: kept as records are appended, so that
    /// publishing it costs nothing.
    bytes: u64,
}

impl State {
    /// Count the segments' bytes again, after a change that is not an append.
    fn recount(&mut self) {
        self.bytes = self.segments.iter().map(|s| s.end).sum();
    }

    /// No record has ever been written, or all were cut: the first one
    /// appended may take any index.
    fn is_fresh(&self) -> bool {
        self.last.is_none() && self.purged.is_none()
    }

    fn next_index(&self) -> u64 {
        match (self.last, self.purged) {
            (Some(last), _) => last.index + 1,
            (None, Some(purged)) => purged.index + 1,
            (None, None) => FIRST_INDEX,
        }
    }

    /// The lowest index a read returns: a segment is dropped only when all
    /// of it is purged, so the first one may still hold purged records.
    fn first_index(&self) -> Option<u64> {
        let first = self.segments.first()?.first;
        Some(self.purged.map_or(first, |p| first.max(p.index + 1)))
    }

    /// The segments' bytes that make up the records of `range`, at most
    /// `max_bytes` of them (one record at least).
    fn plan(&self, range: &Range<u64>, max_bytes: usize) -> Vec<Piece> {
        let mut pieces = Vec::new();
        let Some(low) = self.first_index() else {
            return pieces;
        };
        let end = range.end.min(self.next_index());
        let mut index = range.start.max(low);
        let mut taken = 0u64;
        let cap = max_bytes as u64;
        while index < end {
            let at = self.segments.partition_point(|s| s.first <= index) - 1;
            let segment = &self.segments[at];
            let from = (index - segment.first) as usize;
            let mut to = from;
            let mut full = false;
            while to < segment.offsets.len() && segment.first + (to as u64) < end {
                let (start, stop) = segment.span(to, to + 1);
                if taken > 0 && taken + (stop - start) > cap {
                    full = true;
                    break;
                }
                taken += stop - start;
                to += 1;
            }
            let (start, stop) = segment.span(from, to);
            pieces.push(Piece {
                segment: segment.first,
                first: index,
                count: to - from,
                start,
                end: stop,
                handle: segment.handle.clone(),
            });
            if full {
                break;
            }
            index = segment.first + to as u64;
        }
        pieces
    }
}

/// Where a read would stop, and what it would read: see [`Wal::span`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span {
    /// The index of the first record the read returns.
    pub first: u64,
    /// One past the last record it returns.
    pub end: u64,
    /// The bytes of those records, heads included.
    pub bytes: u64,
}

/// A run of records within one segment, to read in one call.
#[derive(Debug)]
struct Piece {
    /// The first index of the segment, which names its file.
    segment: u64,
    /// The index of the run's first record.
    first: u64,
    count: usize,
    /// The run's bytes, as offsets in the segment's file.
    start: u64,
    end: u64,
    /// The segment's open file, if it is the one being appended to.
    handle: Option<Arc<Handle>>,
}

#[derive(Debug)]
struct Inner {
    dir: PathBuf,
    options: Arc<Options>,
    state: RwLock<State>,
    /// Bumped, before the files change, by every truncation and purge: a read
    /// that planned its bytes under an older number starts over.
    generation: AtomicU64,
    flusher: Flusher,
    recovery: Recovery,
    extent: Arc<Extent>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.flusher.stop();
    }
}

/// A write-ahead log: cheap to clone, every clone is the same log.
#[derive(Clone)]
pub struct Wal {
    inner: Arc<Inner>,
}

impl fmt::Debug for Wal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Wal")
            .field("dir", &self.inner.dir)
            .finish_non_exhaustive()
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Wal>();
    assert_send_sync::<Pending>();
};

impl Wal {
    /// Open the log in `dir`, making it if there is none: read every record,
    /// cut a torn tail, start the sync thread.
    ///
    /// Takes time in proportion to the log: it reads and checks every byte
    /// (see [`Wal::recovery`] for what it found and how long it took).
    ///
    /// # Errors
    ///
    /// [`Error::Corrupt`] for damage a crash cannot explain (the node must
    /// stop), [`Error::Invalid`] for settings out of range,
    /// [`Error::Io`] when a file cannot be read or cut.
    pub fn open(dir: impl AsRef<Path>, options: Options) -> Result<Self, Error> {
        options.validate()?;
        let dir = dir.as_ref().to_path_buf();
        create_dir(&dir)?;
        let recover::Recovered {
            segments,
            purged,
            last,
            stats,
        } = recover::recover(&dir)?;
        let options = Arc::new(options);
        let mut state = State {
            segments,
            purged,
            last,
            committed: None,
            bytes: 0,
        };
        state.recount();
        let extent = Arc::new(Extent::default());
        extent.publish(&state);
        extent.durable.0.store(extent.last(), Relaxed);
        let flusher = Flusher::start(options.clone(), File::open(&dir)?, extent.clone())?;
        Ok(Self {
            inner: Arc::new(Inner {
                dir,
                options,
                state: RwLock::new(state),
                generation: AtomicU64::new(0),
                flusher,
                recovery: stats,
                extent,
            }),
        })
    }

    /// Make an empty log in `dir` that starts after `purged`: its first
    /// record is index `purged.index + 1`, and the records up to `purged`
    /// live in a checkpoint. For a node seeded from a peer's checkpoint, or a
    /// group restored from the archive.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] if `dir` already holds a log.
    pub fn seed(dir: impl AsRef<Path>, purged: LogId) -> Result<(), Error> {
        let dir = dir.as_ref();
        create_dir(dir)?;
        if purged::read(dir)?.is_some() || !recover::list(dir)?.is_empty() {
            return Err(Error::Invalid(format!(
                "{} already holds a log",
                dir.display()
            )));
        }
        purged::write(dir, purged)?;
        Ok(())
    }

    /// What opening this log found and cut.
    pub fn recovery(&self) -> Recovery {
        self.inner.recovery
    }

    /// The format of the segments this log makes now, which the level of its
    /// node says: the archive's chunks are written in it too.
    #[must_use]
    pub fn segment_format(&self) -> u16 {
        self.inner.options.level.formats().wal_segment
    }

    /// A handle on where the log stands, which reads without its lock: see
    /// [`Extent`].
    pub fn extent(&self) -> Arc<Extent> {
        self.inner.extent.clone()
    }

    /// Append `records` after the last one, giving them the next indexes.
    ///
    /// The records are written before this returns, so a read sees them; the
    /// [`Pending`] resolves when they are durable. Appends from many
    /// threads or tasks that arrive while a sync runs share the next one.
    ///
    /// # Errors
    ///
    /// [`Error::TooLarge`] for a payload over [`MAX_PAYLOAD`];
    /// [`Error::Failed`] once a write or sync has failed; [`Error::Io`]
    /// if a write fails, which also stops the log.
    pub fn append(&self, records: &[Record<'_>]) -> Result<Pending, Error> {
        let (indexes, done) = self.append_records(None, records, None)?;
        Ok(Pending { indexes, done })
    }

    /// Append `records` as the indexes from `first`, which must be the
    /// index after the last record (or after the purge point): a log with
    /// neither takes any first index. For openraft, which names the indexes.
    ///
    /// # Errors
    ///
    /// [`Error::Gap`] if `first` is not the next index; otherwise as
    /// [`Wal::append`].
    pub fn append_at(&self, first: u64, records: &[Record<'_>]) -> Result<Pending, Error> {
        let (indexes, done) = self.append_records(Some(first), records, None)?;
        Ok(Pending { indexes, done })
    }

    /// Append `records` as [`append_at`](Self::append_at) does, and instead of
    /// a [`Pending`] to wait on, call `then` once the records are durable (or
    /// the sync that would have made them so failed). Returns the indexes the
    /// records got.
    ///
    /// `then` runs on the sync thread, right after the `fdatasync` and before
    /// the sync thread starts the next one: keep it short and lock-free, and do
    /// not let it panic (it would stop the thread, and with it every write). It
    /// is called once, whenever this returns `Ok`; never when it returns an
    /// error. It saves a task and a thread wake-up a call over awaiting a
    /// [`Pending`], for a caller that only has to pass the news on.
    ///
    /// # Errors
    ///
    /// As [`Wal::append_at`].
    pub fn append_at_then(
        &self,
        first: u64,
        records: &[Record<'_>],
        then: impl FnOnce(Result<(), Error>) + Send + 'static,
    ) -> Result<Range<u64>, Error> {
        let then: Callback = Box::new(then);
        self.append_records(Some(first), records, Some(then))
            .map(|(indexes, _)| indexes)
    }

    /// Write `records` and queue them for their sync. Returns their indexes
    /// and, unless `then` was given to be called instead, the channel the
    /// sync thread answers on.
    fn append_records(
        &self,
        first: Option<u64>,
        records: &[Record<'_>],
        then: Option<Callback>,
    ) -> Result<(Range<u64>, Option<Answer>), Error> {
        self.check()?;
        if let Some(r) = records.iter().find(|r| r.payload.len() > MAX_PAYLOAD) {
            return Err(Error::TooLarge {
                len: r.payload.len(),
                max: MAX_PAYLOAD,
            });
        }
        let mut state = self.inner.state.write().expect("lock poisoned");
        let next = state.next_index();
        let first = match first {
            Some(first) if first != next && !state.is_fresh() => {
                return Err(Error::Gap {
                    expected: next,
                    got: first,
                });
            }
            Some(first) => first,
            None => next,
        };
        let end = first
            .checked_add(records.len() as u64)
            .ok_or_else(|| Error::Invalid("the indexes run past u64".into()))?;
        if records.is_empty() {
            drop(state);
            if let Some(then) = then {
                then(Ok(()));
            }
            return Ok((first..first, None));
        }
        let mut wait = None;
        let mut early = None;
        let mut done = match then {
            // The mutant of the crash loops: a log that answers before its sync.
            Some(then) if cfg!(feature = "mutant-ack-before-sync") => {
                early = Some(then);
                None
            }
            Some(then) => Some(Done::Call(then)),
            None => {
                let (done, receiver) = oneshot::channel();
                wait = Some(receiver);
                Some(Done::Channel(done))
            }
        };
        let mut from = 0;
        while from < records.len() {
            let to = from + batch_len(&records[from..], self.inner.options.max_batch_bytes);
            let done = if to == records.len() {
                done.take()
            } else {
                None
            };
            self.write_batch(&mut state, first + from as u64, &records[from..to], done)?;
            from = to;
        }
        drop(state);
        if let Some(then) = early {
            then(Ok(()));
        }
        // The mutant of the crash loops: a log that answers before its sync.
        let waiting = if cfg!(feature = "mutant-ack-before-sync") {
            None
        } else {
            wait
        };
        Ok((first..end, waiting))
    }

    /// Write one batch at the tail, rolling to a new segment if it does not
    /// fit, and queue it for its sync.
    fn write_batch(
        &self,
        state: &mut State,
        first: u64,
        records: &[Record<'_>],
        done: Option<Done>,
    ) -> Result<(), Error> {
        let inner = &*self.inner;
        let bytes: u64 = records
            .iter()
            .map(|r| (HEAD_LEN + r.payload.len()) as u64)
            .sum();
        let roll = state
            .segments
            .last()
            .is_none_or(|s| s.end + bytes > inner.options.segment_bytes);
        if roll {
            // The segment being left is made durable before the next one
            // exists: a crash then never leaves a torn record before a
            // segment that follows it, which recovery could not tell from
            // damage.
            if let Some(old) = state.segments.last_mut().and_then(|s| s.handle.take()) {
                sync_file(&inner.options, &old).map_err(|e| self.fail(e))?;
            }
            let segment =
                segment::create(&inner.dir, first, inner.options.level.formats().wal_segment)
                    .map_err(|e| self.fail(e))?;
            state.segments.push(segment);
        }
        let segment = state.segments.last_mut().expect("a segment to append to");
        let handle = segment.handle.clone().expect("the last segment is open");
        append_records(&handle.file, first, records).map_err(|e| self.fail(e))?;
        let last_index = first + records.len() as u64 - 1;
        let mut at = segment.end;
        for record in records {
            segment.offsets.push(at as u32);
            at += (HEAD_LEN + record.payload.len()) as u64;
        }
        segment.end = at;
        let tail = records.last().expect("a batch holds a record");
        state.last = Some(LogId {
            term: tail.term,
            node: tail.node,
            index: last_index,
        });
        state.bytes += bytes + if roll { segment::HEADER_LEN } else { 0 };
        inner.extent.publish(state);
        inner.flusher.queue().submit(Request {
            handle,
            bytes,
            last: last_index,
            new_file: roll,
            done,
        });
        Ok(())
    }

    /// Read the records of `range`, clipped to the indexes the log holds
    /// (nothing below the purge point), stopping once their bytes (heads
    /// included) pass `max_bytes`; at least one record is returned if any is
    /// in range. Every record's checksum is verified.
    ///
    /// Payloads are slices of one buffer per segment read: nothing is copied
    /// out of it.
    ///
    /// # Errors
    ///
    /// [`Error::Corrupt`] if a record fails its checksum (the node must
    /// stop), [`Error::Io`] if the file cannot be read.
    pub fn read(&self, range: Range<u64>, max_bytes: usize) -> Result<Vec<Entry>, Error> {
        loop {
            let (plan, generation) = {
                let state = self.inner.state.read().expect("lock poisoned");
                (
                    state.plan(&range, max_bytes),
                    self.inner.generation.load(Acquire),
                )
            };
            if let Some(entries) = self.fetch(&plan, generation)? {
                return Ok(entries);
            }
        }
    }

    /// Read the planned bytes. `None` if a truncation or purge has changed
    /// the log since the plan was made, and the plan must be made again.
    fn fetch(&self, plan: &[Piece], generation: u64) -> Result<Option<Vec<Entry>>, Error> {
        let stale = || self.inner.generation.load(Acquire) != generation;
        let mut entries = Vec::with_capacity(plan.iter().map(|p| p.count).sum());
        for piece in plan {
            let path = || {
                piece.handle.as_ref().map_or_else(
                    || self.inner.dir.join(file_name(piece.segment)),
                    |h| h.path.clone(),
                )
            };
            let mut buf = vec![0u8; (piece.end - piece.start) as usize];
            let read = match &piece.handle {
                Some(handle) => handle.file.read_exact_at(&mut buf, piece.start),
                None => File::open(path()).and_then(|f| f.read_exact_at(&mut buf, piece.start)),
            };
            match read {
                Ok(()) => {}
                Err(_) if stale() => return Ok(None),
                Err(e) => return Err(e.into()),
            }
            let bytes = Bytes::from(buf);
            let mut at = 0;
            for n in 0..piece.count {
                match verify(piece.first + n as u64, &bytes[at..]) {
                    Ok(head) => {
                        let payload = at + HEAD_LEN..at + HEAD_LEN + head.len;
                        entries.push(Entry {
                            id: head.id,
                            kind: head.kind,
                            payload: bytes.slice(payload),
                        });
                        at += HEAD_LEN + head.len;
                    }
                    Err(_) if stale() => return Ok(None),
                    Err(reason) => {
                        return Err(Error::Corrupt {
                            path: path(),
                            offset: piece.start + at as u64,
                            reason,
                        });
                    }
                }
            }
        }
        Ok(if stale() { None } else { Some(entries) })
    }

    /// Cut the records after `keep`, an uncommitted tail that a new leader's
    /// log replaces; `None` cuts them all. The cut is durable when this
    /// returns, so that a crash cannot bring the old tail back under records
    /// appended after it.
    ///
    /// Call it with no append of the cut records still being waited for;
    /// their callers are answered as if the records stayed.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] if `keep` is below the purge point;
    /// [`Error::Failed`] once a write or sync has failed; [`Error::Io`] if a
    /// file cannot be cut, which also stops the log.
    pub fn truncate_after(&self, keep: Option<u64>) -> Result<(), Error> {
        self.check()?;
        let inner = &*self.inner;
        let mut state = inner.state.write().expect("lock poisoned");
        let cut_from = match (keep, state.purged, state.segments.first()) {
            (Some(keep), Some(p), _) if keep < p.index => {
                return Err(Error::Invalid(format!(
                    "cannot keep through {keep}: {} is purged",
                    p.index
                )));
            }
            (None, Some(_), _) => {
                return Err(Error::Invalid("cannot cut below the purge point".into()));
            }
            (Some(keep), _, _) => keep.saturating_add(1),
            (None, None, Some(first)) => first.first,
            (None, None, None) => return Ok(()),
        };
        if cut_from >= state.next_index() {
            return Ok(());
        }
        inner.generation.fetch_add(1, Release);
        let cut = self.cut(&mut state, cut_from);
        state.recount();
        inner.extent.publish(&state);
        // What was durable above the cut is gone.
        inner
            .extent
            .durable
            .0
            .fetch_min(inner.extent.last(), Relaxed);
        cut.map_err(|e| self.fail(e))
    }

    fn cut(&self, state: &mut State, cut_from: u64) -> io::Result<()> {
        let inner = &*self.inner;
        // Cut down to the purge point, what remains is records the purge has
        // dropped, which no read returns: the log is empty.
        let remove_from = match state.purged {
            Some(purged) if cut_from == purged.index + 1 => 0,
            _ => cut_from,
        };
        // Back to front, so that a crash part-way leaves a shorter log, never
        // one with a hole.
        while state
            .segments
            .last()
            .is_some_and(|s| s.first >= remove_from)
        {
            let gone = state.segments.pop().expect("checked");
            fs::remove_file(inner.dir.join(file_name(gone.first)))?;
        }
        if let Some(tail) = state.segments.last_mut() {
            let handle = if let Some(handle) = tail.handle.clone() {
                handle
            } else {
                let path = inner.dir.join(file_name(tail.first));
                Arc::new(recover::open_append(path)?)
            };
            let keep = (cut_from - tail.first) as usize;
            if keep < tail.offsets.len() {
                let end = u64::from(tail.offsets[keep]);
                handle.file.set_len(end)?;
                sync_file(&inner.options, &handle)?;
                tail.offsets.truncate(keep);
                tail.end = end;
            }
            tail.handle = Some(handle);
        }
        sync_dir(&inner.dir)?;
        state.last = match state.segments.last() {
            None => None,
            Some(tail) => {
                let handle = tail.handle.as_ref().expect("the last segment is open");
                let at = u64::from(*tail.offsets.last().expect("a segment holds a record"));
                let mut head = [0u8; HEAD_LEN];
                handle.file.read_exact_at(&mut head, at)?;
                Some(parse_head(&head).id)
            }
        };
        Ok(())
    }

    /// Drop the records up to and including `id`, which a checkpoint covers.
    /// The id is kept: it is the log id at the purge point once the record
    /// that held it is gone. Segment files wholly at or below it are removed;
    /// the first one may still hold purged records, which reads do not return.
    ///
    /// A purge below the current purge point does nothing. After it, the
    /// log's first index is `id.index + 1`.
    ///
    /// A purge past the last record drops every record and moves the end of
    /// the log to `id`: the log is empty and takes `id.index + 1` next. That
    /// is what installing a checkpoint ahead of the log does: openraft purges
    /// up to the checkpoint's log id, which the log may not have reached.
    ///
    /// # Errors
    ///
    /// [`Error::Failed`] once a write or sync has failed; [`Error::Io`] if a
    /// file cannot be written or removed, which also stops the log.
    pub fn purge(&self, id: LogId) -> Result<(), Error> {
        self.check()?;
        let inner = &*self.inner;
        let mut state = inner.state.write().expect("lock poisoned");
        if state.purged.is_some_and(|p| id.index <= p.index) {
            return Ok(());
        }
        let past_the_end = state.last.is_none_or(|last| id.index > last.index);
        let dropped = self.drop_purged(&mut state, id);
        state.recount();
        inner.extent.publish(&state);
        if past_the_end {
            // The purge record is synced: the log's end is durable up to it.
            inner.extent.durable.0.fetch_max(id.index, Relaxed);
        }
        dropped.map_err(|e| self.fail(e))
    }

    fn drop_purged(&self, state: &mut State, id: LogId) -> io::Result<()> {
        let inner = &*self.inner;
        // The record first: a crash before the unlinks leaves files that
        // recovery removes, a crash after them would leave a hole.
        purged::write(&inner.dir, id)?;
        state.purged = Some(id);
        inner.generation.fetch_add(1, Release);
        let mut removed = false;
        while state
            .segments
            .first()
            .is_some_and(|s| s.next_index() <= id.index + 1)
        {
            let gone = state.segments.remove(0);
            fs::remove_file(inner.dir.join(file_name(gone.first)))?;
            removed = true;
        }
        if removed {
            sync_dir(&inner.dir)?;
        }
        if state.segments.is_empty() {
            state.last = None;
        }
        Ok(())
    }

    /// The lowest index a read returns: after a purge, the one past the purge
    /// point. `None` when the log holds no record.
    pub fn first_index(&self) -> Option<u64> {
        self.inner
            .state
            .read()
            .expect("lock poisoned")
            .first_index()
    }

    /// What a read of `range` would return before its bytes pass `max_bytes`
    /// (one record at least), without reading a byte: where it begins and ends
    /// and how large it is, from the index of the records in memory (four
    /// bytes a record). `None` when the range holds no record the log has.
    /// The log archiver sizes what it ships with it.
    pub fn span(&self, range: Range<u64>, max_bytes: u64) -> Option<Span> {
        let state = self.inner.state.read().expect("lock poisoned");
        let pieces = state.plan(&range, usize::try_from(max_bytes).unwrap_or(usize::MAX));
        let first = pieces.iter().find(|p| p.count > 0)?;
        let last = pieces.iter().rfind(|p| p.count > 0)?;
        Some(Span {
            first: first.first,
            end: last.first + last.count as u64,
            bytes: pieces.iter().map(|p| p.end - p.start).sum(),
        })
    }

    /// The index of the last record. `None` when the log holds no record
    /// (after a purge of all of them, see [`Wal::purged`]).
    pub fn last_index(&self) -> Option<u64> {
        self.last_id().map(|id| id.index)
    }

    /// The id of the last record.
    pub fn last_id(&self) -> Option<LogId> {
        self.inner.state.read().expect("lock poisoned").last
    }

    /// The id of the last record a purge dropped.
    pub fn purged(&self) -> Option<LogId> {
        self.inner.state.read().expect("lock poisoned").purged
    }

    /// The index the next [`append`](Self::append) is given.
    pub fn next_index(&self) -> u64 {
        self.inner.state.read().expect("lock poisoned").next_index()
    }

    /// Remember the committed position, in memory only. It is gone after a
    /// restart, and the state machine catches up from the next one the group
    /// tells this node. See the module's notes for why it is never written.
    pub fn set_committed(&self, committed: Option<LogId>) {
        self.inner.state.write().expect("lock poisoned").committed = committed;
    }

    /// The position last given to [`set_committed`](Self::set_committed).
    pub fn committed(&self) -> Option<LogId> {
        self.inner.state.read().expect("lock poisoned").committed
    }

    /// Whether a write or sync has failed, which stops the log: every write
    /// now returns [`Error::Failed`], and reads still work.
    pub fn is_failed(&self) -> bool {
        self.inner.flusher.queue().failure().is_some()
    }

    fn check(&self) -> Result<(), Error> {
        match self.inner.flusher.queue().failure() {
            Some(failure) => Err(failure.clone().into()),
            None => Ok(()),
        }
    }

    /// Stop the log after `error` and return it.
    fn fail(&self, error: io::Error) -> Error {
        self.inner.flusher.queue().fail(Failure::from(&error));
        Error::Io(error)
    }
}

/// How many of `records` (from the front) make up one batch: as many as fit
/// in `cap` bytes, one at least.
fn batch_len(records: &[Record<'_>], cap: usize) -> usize {
    let mut bytes = 0;
    for (n, record) in records.iter().enumerate() {
        bytes += HEAD_LEN + record.payload.len();
        if n > 0 && bytes > cap {
            return n;
        }
    }
    records.len()
}

fn create_dir(dir: &Path) -> io::Result<()> {
    if dir.is_dir() {
        return Ok(());
    }
    fs::create_dir_all(dir)?;
    // The new entry is durable once its parent is synced.
    match dir.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => sync_dir(parent),
        _ => Ok(()),
    }
}
