//! The log in the archive: the keys it is stored under, the objects, and how
//! they are read back.
//!
//! The log archiver ships the committed log in **chunks**: each is one object
//! holding a run of consecutive records. This is the layout, and what the
//! restore reads.
//!
//! # Keys
//!
//! ```text
//! log/<last>-<first>-<tail>
//! ```
//!
//! `last` and `first` are the log positions of the chunk's last and first
//! records in 20 digits (zero-padded, so that the keys sort as the numbers do:
//! S3 lists in the order of the keys), and `tail` is the CRC-32C of the last record
//! as the log stores it, in 8 lower-case hex digits. A record's checksum covers
//! its term, its leader's node id, its position, its kind and its payload, so
//! a node that has the same record at `last` has the same history up to
//! it, and one that does not is of another: that is how a node that is about to
//! continue the archive finds out that it must not.
//!
//! The chunks are keyed by their **last** position because that is what the two
//! readers ask for: the end of the archive is the last key in the listing,
//! and the chunk a restore starts from is the first one whose last position
//! is past a checkpoint's (a listing with `start_after`, see [`list`]).
//!
//! # Objects
//!
//! A chunk is a segment file of the write-ahead log in all but its name: the
//! 20-byte header (magic `HTWL`, the format, the position of the first
//! record, a checksum) and the records, each with its own checksum and the term
//! and node id of the leader that wrote it. A chunk holds every record from
//! `first` to `last`, blank entries and membership changes included, so
//! that the log a restore replays is the log the group had. At most 16 MiB of
//! records (a single larger record is a chunk of its own).
//!
//! # What the archive may hold
//!
//! - **No chunk is changed or removed** except by the collector, which
//!   removes the oldest.
//! - **Chunks may overlap.** Every record in the archive was committed, and a
//!   committed record is the same on every node, so two chunks that overlap
//!   agree on the records they share. They come from leaders that were not told
//!   of each other (a partition, a leader that lost leadership while it
//!   uploaded), or from a retry that found its chunk already stored under another
//!   name. A reader takes each position once, from the chunk that covers it
//!   (see [`cover`]).
//! - **There is no gap** where the archive is continued: a node ships only from
//!   the position after the archive's last, or not at all, and the log is kept
//!   on every node until it is archived (see the archiver). The archive may
//!   *begin* anywhere: where the first node that archived it began its log.
//!
//! # Reading
//!
//! ```ignore
//! let chunks = log::list(&archive, Some(checkpoint_position)).await?;
//! let wanted = log::cover(&chunks, checkpoint_position + 1, target)?;
//! let mut reader = log::Reader::new(&archive, wanted, checkpoint_position + 1, target, scratch_dir);
//! while let Some(entries) = reader.next_batch().await? {
//!     // every position from checkpoint_position + 1 to target, once, in order
//! }
//! ```
//!
//! The reader checks each chunk against its name (the header, every record's
//! checksum and position, the count, the tail checksum) and the terms of the
//! stream (they never go back), and fails with [`Error::Corrupt`] rather than
//! pass on a record it cannot vouch for.

use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;

use super::{Archive, Error as ArchiveError};
use crate::wal::{
    self, Entry, HEAD_LEN, HEADER_LEN, Record, Wal, decode_header, encode_head, encode_header,
    verify,
};

/// What every key of the archived log starts with.
pub const PREFIX: &str = "log/";

/// The most bytes of records one chunk holds, unless one record is larger: 16
/// MiB.
pub const CHUNK_BYTES: u64 = 16 << 20;

/// One chunk of the archived log, as its key names it: the run of positions
/// it holds, and the checksum of its last record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Chunk {
    /// The position of the first record.
    pub first: u64,
    /// The position of the last record.
    pub last: u64,
    /// The CRC-32C of the last record as the log stores it.
    pub tail: u32,
}

impl Chunk {
    /// The key the chunk is stored under.
    #[must_use]
    pub fn key(&self) -> String {
        format!(
            "{PREFIX}{:020}-{:020}-{:08x}",
            self.last, self.first, self.tail
        )
    }

    /// The chunk a key names; `None` for a key that is not one (the
    /// reader skips such objects), and for one that names a run that ends
    /// before it begins. Only the exact form [`key`] writes is accepted.
    #[must_use]
    pub fn parse(key: &str) -> Option<Self> {
        let rest = key.strip_prefix(PREFIX)?;
        let mut parts = rest.split('-');
        let (last, first, tail) = (parts.next()?, parts.next()?, parts.next()?);
        if parts.next().is_some() || last.len() != 20 || first.len() != 20 || tail.len() != 8 {
            return None;
        }
        let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
        let hex = |s: &str| {
            s.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        };
        if !digits(last) || !digits(first) || !hex(tail) {
            return None;
        }
        let chunk = Self {
            first: first.parse().ok()?,
            last: last.parse().ok()?,
            tail: u32::from_str_radix(tail, 16).ok()?,
        };
        (chunk.first <= chunk.last).then_some(chunk)
    }

    /// How many records the chunk holds.
    #[must_use]
    pub fn len(&self) -> u64 {
        self.last - self.first + 1
    }

    /// Never: a chunk holds a record at least.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        false
    }
}

/// A failure of the archived log's reader, or of the archiver's writer.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The archive failed: see [`ArchiveError`].
    Archive(ArchiveError),
    /// No chunk covers the position: the archive has a hole there (or ends before it).
    Gap {
        /// The first position nothing covers.
        at: u64,
    },
    /// A chunk is not what its key says, or fails a checksum.
    Corrupt {
        /// The chunk's key.
        key: String,
        /// What was wrong.
        reason: String,
    },
    /// A local file failed: the one a chunk was fetched to.
    Io(io::Error),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Archive(e) => write!(f, "{e}"),
            Self::Gap { at } => write!(f, "the archived log has nothing for position {at}"),
            Self::Corrupt { key, reason } => write!(f, "archived chunk {key}: {reason}"),
            Self::Io(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Archive(e) => Some(e),
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<ArchiveError> for Error {
    fn from(e: ArchiveError) -> Self {
        Self::Archive(e)
    }
}

/// The chunks whose last position is above `after` (all of them for `None`),
/// in key order: by their last position. Objects under the prefix that are not
/// chunks are left out.
///
/// `after` is how a reader resumes: with a checkpoint's position it skips the
/// whole listing before it, which is most of a 14-day archive.
///
/// # Errors
///
/// The archive's.
pub async fn list<A: Archive>(archive: &A, after: Option<u64>) -> Result<Vec<Chunk>, Error> {
    // A key with last position n sorts before "log/<n>." and a key with a
    // greater one after it: '.' follows '-' in byte order.
    let start = after.map(|n| format!("{PREFIX}{n:020}."));
    let objects = archive.list(PREFIX, start.as_deref()).await?;
    Ok(objects
        .iter()
        .filter_map(|o| Chunk::parse(&o.key))
        .collect())
}

/// The chunk that reaches furthest, from a listing: where the archive ends.
#[must_use]
pub fn end(chunks: &[Chunk]) -> Option<Chunk> {
    chunks.iter().copied().max_by_key(|c| (c.last, c.first))
}

/// Chunks that, read in order, give every position from `from` to `to`
/// (both included), each taken from the chunk that covers it and no chunk read
/// that is not needed: the fewest, when chunks overlap. Order of `chunks`
/// does not matter.
///
/// # Errors
///
/// [`Error::Gap`] with the first position no chunk covers.
pub fn cover(chunks: &[Chunk], from: u64, to: u64) -> Result<Vec<Chunk>, Error> {
    let mut by_first: Vec<Chunk> = chunks
        .iter()
        .copied()
        .filter(|c| c.last >= from && c.first <= to)
        .collect();
    by_first.sort_unstable_by_key(|c| (c.first, c.last));
    let mut wanted = Vec::new();
    let mut next = from;
    let mut at = 0;
    // The interval-cover sweep: of the chunks that begin at or before the next
    // position, the one that reaches furthest.
    while next <= to {
        let mut best: Option<Chunk> = None;
        while at < by_first.len() && by_first[at].first <= next {
            if best.is_none_or(|b| by_first[at].last > b.last) {
                best = Some(by_first[at]);
            }
            at += 1;
        }
        match best {
            Some(b) if b.last >= next => {
                wanted.push(b);
                next = match b.last.checked_add(1) {
                    Some(n) => n,
                    None => break,
                };
            }
            _ => return Err(Error::Gap { at: next }),
        }
    }
    Ok(wanted)
}

/// Reads the records of chosen chunks back, in order, once each.
///
/// Each chunk is fetched to a file in `scratch` (removed once it is read)
/// and held in memory while its records are handed out: at most a chunk, 16
/// MiB and one record.
#[derive(Debug)]
pub struct Reader<'a, A> {
    archive: &'a A,
    chunks: std::collections::VecDeque<Chunk>,
    next: u64,
    to: u64,
    scratch: PathBuf,
    term: u64,
}

impl<'a, A: Archive> Reader<'a, A> {
    /// A reader of positions `from` to `to`, from `chunks`, which
    /// [`cover`] chose for exactly that range.
    pub fn new(
        archive: &'a A,
        chunks: Vec<Chunk>,
        from: u64,
        to: u64,
        scratch: impl Into<PathBuf>,
    ) -> Self {
        Self {
            archive,
            chunks: chunks.into(),
            next: from,
            to,
            scratch: scratch.into(),
            term: 0,
        }
    }

    /// The records of the next chunk that this reader has not handed out, up to
    /// `to`; `None` once every position has been.
    ///
    /// # Errors
    ///
    /// [`Error::Archive`] when the chunk cannot be fetched, [`Error::Corrupt`]
    /// when it is not what its key says, [`Error::Gap`] when the chunks given do not
    /// reach `to`. After an error the reader is not to be used again.
    pub async fn next_batch(&mut self) -> Result<Option<Vec<Entry>>, Error> {
        if self.next > self.to {
            return Ok(None);
        }
        let Some(chunk) = self.chunks.pop_front() else {
            return Err(Error::Gap { at: self.next });
        };
        if chunk.first > self.next || chunk.last < self.next {
            return Err(Error::Gap { at: self.next });
        }
        let key = chunk.key();
        let path = self
            .scratch
            .join(format!("chunk-{:020}-{:020}", chunk.last, chunk.first));
        let fetched = self.archive.get(&key, &path).await;
        let read = fetched.map(|_| ()).map_err(Error::from).and_then(|()| {
            let bytes = std::fs::read(&path).map_err(Error::Io);
            let _ = std::fs::remove_file(&path);
            bytes
        });
        let bytes = Bytes::from(read?);
        let (next, to, term) = (self.next, self.to, self.term);
        let decoded = tokio::task::spawn_blocking(move || decode(&bytes, &chunk, next, to, term))
            .await
            .map_err(|e| Error::Io(io::Error::other(e)))?;
        let entries = decoded.map_err(|reason| Error::Corrupt { key, reason })?;
        if let Some(last) = entries.last() {
            self.next = last.id.index + 1;
            self.term = last.id.term;
        }
        Ok(Some(entries))
    }
}

/// The records of `bytes` (a chunk's object) from `from` to `to`, after a
/// check of the whole chunk against its name.
fn decode(
    bytes: &Bytes,
    chunk: &Chunk,
    from: u64,
    to: u64,
    mut term: u64,
) -> Result<Vec<Entry>, String> {
    let header: &[u8; HEADER_LEN as usize] = bytes
        .get(..HEADER_LEN as usize)
        .and_then(|b| b.try_into().ok())
        .ok_or("the object is shorter than a header")?;
    let first = decode_header(header).map_err(str::to_owned)?;
    if first != chunk.first {
        return Err(format!(
            "the header says it starts at {first}, the key at {}",
            chunk.first
        ));
    }
    let mut entries = Vec::new();
    let mut at = HEADER_LEN as usize;
    let mut index = chunk.first;
    let mut tail = 0;
    while at < bytes.len() {
        let head =
            verify(index, &bytes[at..]).map_err(|why| format!("{why} at position {index}"))?;
        if index >= from && index <= to {
            if head.id.term < term {
                return Err(format!(
                    "the term goes back to {} at position {index}, after {term}",
                    head.id.term
                ));
            }
            term = head.id.term;
            entries.push(Entry {
                id: head.id,
                kind: head.kind,
                payload: bytes.slice(at + HEAD_LEN..at + HEAD_LEN + head.len),
            });
        }
        tail = head.crc;
        at += HEAD_LEN + head.len;
        index += 1;
    }
    if index != chunk.last + 1 {
        return Err(format!(
            "the key says it ends at {}, the records at {}",
            chunk.last,
            index.wrapping_sub(1)
        ));
    }
    if tail != chunk.tail {
        return Err(format!(
            "the last record's checksum is {tail:08x}, the key's is {:08x}",
            chunk.tail
        ));
    }
    Ok(entries)
}

/// A chunk written to a local file, ready to be put in the archive.
#[derive(Debug)]
pub(crate) struct Staged {
    pub(crate) chunk: Chunk,
    /// The file's size.
    pub(crate) bytes: u64,
}

/// Why a chunk could not be staged.
#[derive(Debug)]
pub(crate) enum StageError {
    Wal(wal::Error),
    Io(io::Error),
    /// The log no longer holds a position it was to ship: it was purged, or
    /// cut, under the reader.
    Missing {
        at: u64,
    },
}

impl std::fmt::Display for StageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Wal(e) => write!(f, "{e}"),
            Self::Io(e) => write!(f, "{e}"),
            Self::Missing { at } => write!(f, "the log no longer holds position {at}"),
        }
    }
}

impl From<wal::Error> for StageError {
    fn from(e: wal::Error) -> Self {
        Self::Wal(e)
    }
}

impl From<io::Error> for StageError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

/// Read the records of `span` from `wal` and write them to the file `path` as a
/// chunk. Every record is read through the log's own check of its checksum and
/// its place, and written again with its own: nothing that does not pass is
/// shipped. The file is not synced: it is a copy of what the log holds, put in
/// the archive straight after.
///
/// Blocking: it reads and writes files.
pub(crate) fn stage(wal: &Wal, span: wal::Span, path: &Path) -> Result<Staged, StageError> {
    /// The bytes one read of the log brings in.
    const READ: usize = 1 << 20;
    let mut out = BufWriter::with_capacity(1 << 20, File::create(path)?);
    out.write_all(&encode_header(span.first, wal.segment_format()))?;
    let mut next = span.first;
    let mut last = None;
    let mut tail = 0;
    let mut bytes = HEADER_LEN;
    while next < span.end {
        let entries = wal.read(next..span.end, READ)?;
        if entries.is_empty() {
            return Err(StageError::Missing { at: next });
        }
        for entry in entries {
            if entry.id.index != next {
                return Err(StageError::Missing { at: next });
            }
            let head = encode_head(
                next,
                &Record {
                    term: entry.id.term,
                    node: entry.id.node,
                    kind: entry.kind,
                    payload: &entry.payload,
                },
            );
            out.write_all(&head)?;
            out.write_all(&entry.payload)?;
            tail = u32::from_le_bytes([head[0], head[1], head[2], head[3]]);
            bytes += (HEAD_LEN + entry.payload.len()) as u64;
            last = Some(entry.id);
            next += 1;
        }
    }
    out.flush()?;
    let last = last.ok_or(StageError::Missing { at: span.first })?;
    Ok(Staged {
        chunk: Chunk {
            first: span.first,
            last: last.index,
            tail,
        },
        bytes,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    use super::*;
    use crate::archive::DirArchive;
    use crate::wal::Options;

    /// A directory removed at the end of the test.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let dir = std::env::temp_dir().join(format!(
                "hashtally-server-archive-log-{name}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Relaxed)
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).expect("a directory");
            Self(dir)
        }

        fn path(&self, name: &str) -> PathBuf {
            self.0.join(name)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// A record of position-dependent bytes that are never zero.
    fn payload(i: u64, len: usize) -> Vec<u8> {
        (0..len)
            .map(|j| (i as u8).wrapping_mul(31).wrapping_add(j as u8) | 1)
            .collect()
    }

    /// A log of `count` records from position `first`: terms rise every five records,
    /// payloads vary in length.
    async fn log_of(dir: &Path, first: u64, count: u64) -> Wal {
        let wal = Wal::open(dir, Options::default()).expect("a log");
        let payloads: Vec<(u64, Vec<u8>)> = (first..first + count)
            .map(|i| (i, payload(i, 10 + (i % 7) as usize * 9)))
            .collect();
        let records: Vec<Record<'_>> = payloads
            .iter()
            .map(|(i, p)| Record {
                term: 1 + i / 5,
                node: 1 + i % 3,
                kind: (i % 4) as u8,
                payload: p,
            })
            .collect();
        wal.append_at(first, &records)
            .expect("an append")
            .await
            .expect("durable");
        wal
    }

    fn span(wal: &Wal, from: u64, to_exclusive: u64) -> wal::Span {
        wal.span(from..to_exclusive, u64::MAX).expect("a span")
    }

    fn chunk(first: u64, last: u64, tail: u32) -> Chunk {
        Chunk { first, last, tail }
    }

    #[test]
    fn a_key_names_the_run_and_the_tail_and_sorts_as_the_last_position_does() {
        let c = chunk(100, 250, 0x00ab_cdef);
        assert_eq!(
            c.key(),
            "log/00000000000000000250-00000000000000000100-00abcdef"
        );
        assert_eq!(Chunk::parse(&c.key()), Some(c));
        assert_eq!(c.len(), 151);
        let one = chunk(0, 0, 0);
        assert_eq!(Chunk::parse(&one.key()), Some(one));
        let big = chunk(1, u64::MAX, u32::MAX);
        assert_eq!(Chunk::parse(&big.key()), Some(big));
        // Keys sort by the last position, then the first: as the numbers do.
        let mut keys: Vec<String> = [
            chunk(9, 10, 1),
            chunk(1, 9, 1),
            chunk(10, 100, 1),
            chunk(2, 100, 1),
            chunk(0, 1_000_000, 1),
        ]
        .iter()
        .map(Chunk::key)
        .collect();
        keys.sort();
        let lasts: Vec<u64> = keys.iter().map(|k| Chunk::parse(k).unwrap().last).collect();
        assert_eq!(lasts, [9, 10, 100, 100, 1_000_000]);
        assert_eq!(Chunk::parse(&keys[2]).unwrap().first, 2);
    }

    #[test]
    fn what_is_not_exactly_a_key_is_not_a_chunk() {
        let good = chunk(5, 9, 0xdead_beef).key();
        assert!(Chunk::parse(&good).is_some());
        for bad in [
            "",
            "log/",
            "log",
            "segments/00000000000000000009-00000000000000000005-deadbeef",
            "log/9-5-deadbeef",
            "log/00000000000000000009-00000000000000000005",
            "log/00000000000000000009-00000000000000000005-deadbeef-1",
            "log/00000000000000000009-00000000000000000005-DEADBEEF",
            "log/00000000000000000009-00000000000000000005-deadbee",
            "log/0000000000000000000x-00000000000000000005-deadbeef",
            // Ends before it begins.
            "log/00000000000000000005-00000000000000000009-deadbeef",
            // Past what 64 bits hold.
            "log/99999999999999999999-00000000000000000005-deadbeef",
            "log/00000000000000000009-00000000000000000005-deadbeef.tmp",
        ] {
            assert_eq!(Chunk::parse(bad), None, "{bad}");
        }
    }

    #[test]
    fn the_end_of_the_archive_is_the_chunk_that_reaches_furthest() {
        assert_eq!(end(&[]), None);
        let chunks = [
            chunk(1, 50, 1),
            chunk(40, 90, 2),
            chunk(60, 70, 3),
            chunk(1, 90, 2),
        ];
        assert_eq!(end(&chunks).unwrap().last, 90);
    }

    #[test]
    fn a_cover_takes_each_position_from_one_chunk_and_names_a_gap() {
        let chunks = [
            chunk(1, 10, 1),
            chunk(11, 20, 2),
            chunk(21, 30, 3),
            chunk(31, 40, 4),
        ];
        let range = |from, to| -> Vec<(u64, u64)> {
            cover(&chunks, from, to)
                .unwrap()
                .iter()
                .map(|c| (c.first, c.last))
                .collect()
        };
        assert_eq!(range(1, 40), [(1, 10), (11, 20), (21, 30), (31, 40)]);
        // Only the chunks the range touches.
        assert_eq!(range(15, 25), [(11, 20), (21, 30)]);
        assert_eq!(range(20, 21), [(11, 20), (21, 30)]);
        assert_eq!(range(12, 12), [(11, 20)]);
        assert_eq!(range(10, 11), [(1, 10), (11, 20)]);
        assert_eq!(range(5, 4), []);
        assert!(matches!(cover(&chunks, 1, 41), Err(Error::Gap { at: 41 })));
        assert!(matches!(cover(&chunks, 0, 5), Err(Error::Gap { at: 0 })));
        assert!(matches!(cover(&chunks, 50, 60), Err(Error::Gap { at: 50 })));
        // A hole in the middle is named at its first position.
        let holed = [chunk(1, 10, 1), chunk(14, 20, 2)];
        assert!(matches!(cover(&holed, 1, 20), Err(Error::Gap { at: 11 })));
        assert_eq!(cover(&holed, 14, 20).unwrap().len(), 1);
    }

    #[test]
    fn overlapping_and_contained_chunks_are_covered_by_the_fewest_whichever_order_they_come_in() {
        // Two leaders that did not know of each other, and a retry: the chunks
        // overlap, and one lies inside another.
        let chunks = [
            chunk(1, 50, 1),
            chunk(30, 80, 2),
            chunk(30, 60, 3),
            chunk(51, 120, 4),
            chunk(100, 130, 5),
            chunk(70, 75, 6),
            chunk(131, 140, 7),
        ];
        let want = |from, to| -> Vec<(u64, u64)> {
            cover(&chunks, from, to)
                .unwrap()
                .iter()
                .map(|c| (c.first, c.last))
                .collect()
        };
        assert_eq!(want(1, 140), [(1, 50), (51, 120), (100, 130), (131, 140)]);
        let mut reversed = chunks;
        reversed.reverse();
        assert_eq!(
            cover(&reversed, 1, 140).unwrap(),
            cover(&chunks, 1, 140).unwrap()
        );
        // A window inside several chunks reads the one that reaches furthest.
        assert_eq!(want(72, 74), [(51, 120)]);
        assert_eq!(want(80, 125), [(51, 120), (100, 130)]);
        assert_eq!(want(35, 45), [(30, 80)]);
        // Every position of every window is covered exactly by what is chosen.
        for from in 1..=140 {
            for to in [from, from + 3, 140] {
                let to = to.min(140);
                let picked = cover(&chunks, from, to).unwrap();
                let mut next = from;
                for c in &picked {
                    assert!(
                        c.first <= next && c.last >= next,
                        "{from}..{to}: {c:?} at {next}"
                    );
                    next = c.last + 1;
                }
                assert!(next > to, "{from}..{to} reaches {next}");
            }
        }
    }

    /// The archive of a log: chunks of `size` records each, from `first`.
    async fn archive_of(
        dir: &TempDir,
        wal: &Wal,
        first: u64,
        end: u64,
        size: u64,
    ) -> (DirArchive, Vec<Chunk>) {
        let archive = DirArchive::open(dir.path("archive")).expect("an archive");
        std::fs::create_dir_all(dir.path("stage")).unwrap();
        let mut chunks = Vec::new();
        let mut at = first;
        while at < end {
            let staged = stage(
                wal,
                span(wal, at, (at + size).min(end)),
                &dir.path("stage/chunk"),
            )
            .expect("a chunk is staged");
            assert_eq!(staged.chunk.first, at);
            archive
                .put_if_absent(&staged.chunk.key(), &dir.path("stage/chunk"))
                .await
                .expect("a put");
            at = staged.chunk.last + 1;
            chunks.push(staged.chunk);
        }
        (archive, chunks)
    }

    async fn read_all(
        archive: &DirArchive,
        dir: &TempDir,
        chunks: &[Chunk],
        from: u64,
        to: u64,
    ) -> Result<Vec<Entry>, Error> {
        std::fs::create_dir_all(dir.path("read")).unwrap();
        let wanted = cover(chunks, from, to)?;
        let mut reader = Reader::new(archive, wanted, from, to, dir.path("read"));
        let mut all = Vec::new();
        while let Some(entries) = reader.next_batch().await? {
            all.extend(entries);
        }
        assert_eq!(
            std::fs::read_dir(dir.path("read")).unwrap().count(),
            0,
            "a chunk's file is removed once it is read"
        );
        Ok(all)
    }

    #[tokio::test]
    async fn a_log_is_staged_shipped_and_read_back_as_it_was_for_any_window() {
        let dir = TempDir::new("roundtrip");
        // A log that starts at position 0, as a group's does.
        let wal = log_of(&dir.path("wal"), 0, 40).await;
        let whole = wal.read(0..100, usize::MAX).unwrap();
        let (archive, chunks) = archive_of(&dir, &wal, 0, 40, 7).await;
        assert_eq!(chunks.len(), 6);
        assert_eq!(chunks.last().unwrap().last, 39);
        for (from, to) in [
            (0, 39),
            (0, 0),
            (6, 7),
            (7, 8),
            (13, 30),
            (39, 39),
            (20, 20),
        ] {
            let got = read_all(&archive, &dir, &chunks, from, to).await.unwrap();
            assert_eq!(got, &whole[from as usize..=to as usize], "{from}..={to}");
        }
        // The chunk is a segment of the log in all but its name.
        let listed = list(&archive, None).await.unwrap();
        assert_eq!(listed, chunks);
        // Listing after a position gives the chunks that reach past it.
        for (after, want) in [(0, 6), (5, 6), (6, 5), (7, 5), (13, 4), (38, 1), (39, 0)] {
            let got = list(&archive, Some(after)).await.unwrap();
            assert_eq!(
                got.len(),
                want,
                "after {after}: a chunk that ends at {after} is not after it"
            );
            assert!(got.iter().all(|c| c.last > after));
        }
        assert_eq!(end(&listed).unwrap().last, 39);
    }

    #[tokio::test]
    async fn a_chunk_over_the_byte_cap_ends_where_the_cap_does_and_a_big_record_is_alone() {
        let dir = TempDir::new("cap");
        let wal = Wal::open(dir.path("wal"), Options::default()).unwrap();
        let big = vec![7u8; 5000];
        let small = vec![9u8; 30];
        let records = [
            Record {
                term: 1,
                node: 1,
                kind: 1,
                payload: &small,
            },
            Record {
                term: 1,
                node: 1,
                kind: 1,
                payload: &small,
            },
            Record {
                term: 1,
                node: 1,
                kind: 1,
                payload: &big,
            },
            Record {
                term: 1,
                node: 1,
                kind: 1,
                payload: &small,
            },
        ];
        wal.append(&records).unwrap().await.unwrap();
        let first = wal.span(1..5, 130).unwrap();
        assert_eq!(
            (first.first, first.end),
            (1, 3),
            "two small ones fit a cap of 130"
        );
        let second = wal.span(3..5, 130).unwrap();
        assert_eq!(
            (second.first, second.end),
            (3, 4),
            "a record over the cap goes alone"
        );
        std::fs::create_dir_all(dir.path("stage")).unwrap();
        let staged = stage(&wal, second, &dir.path("stage/chunk")).unwrap();
        assert_eq!(staged.chunk.len(), 1);
        assert_eq!(
            staged.bytes,
            HEADER_LEN + (HEAD_LEN + 5000) as u64,
            "the bytes are the header and the record"
        );
        assert_eq!(
            std::fs::metadata(dir.path("stage/chunk")).unwrap().len(),
            staged.bytes
        );
    }

    #[tokio::test]
    async fn a_chunk_is_staged_in_the_segment_format_of_the_level_the_log_writes_at() {
        let dir = TempDir::new("chunk-level");
        let level = crate::release::Level::default();
        let wal = Wal::open(
            dir.path("wal"),
            Options {
                level: level.clone(),
                ..Options::default()
            },
        )
        .unwrap();
        let body = vec![5u8; 40];
        let records: Vec<Record<'_>> = (0..4)
            .map(|_| Record {
                term: 1,
                node: 1,
                kind: 1,
                payload: &body,
            })
            .collect();
        wal.append(&records).unwrap().await.unwrap();
        std::fs::create_dir_all(dir.path("stage")).unwrap();
        // The format is the two bytes after the magic: of a group that is not
        // finalized, the one the release before reads, so that what the archive
        // holds can be restored by the release a rollback goes back to.
        let format_of = |name: &str| {
            let bytes = std::fs::read(dir.path(name)).unwrap();
            u16::from_le_bytes([bytes[4], bytes[5]])
        };
        stage(&wal, span(&wal, 1, 5), &dir.path("stage/before")).unwrap();
        assert_eq!(format_of("stage/before"), 1);
        level.raise(crate::release::RELEASE);
        stage(&wal, span(&wal, 1, 5), &dir.path("stage/after")).unwrap();
        assert_eq!(
            format_of("stage/after"),
            crate::release::formats_at(crate::release::RELEASE).wal_segment
        );
        for name in ["stage/before", "stage/after"] {
            let bytes = std::fs::read(dir.path(name)).unwrap();
            assert_eq!(
                decode_header(bytes[..HEADER_LEN as usize].try_into().unwrap()),
                Ok(1),
                "{name} is read back by this release"
            );
        }
    }

    #[tokio::test]
    async fn a_chunk_that_is_not_what_its_key_says_is_refused_wherever_it_is_damaged() {
        let dir = TempDir::new("damage");
        let wal = log_of(&dir.path("wal"), 1, 6).await;
        let (archive, chunks) = archive_of(&dir, &wal, 1, 7, 6).await;
        assert_eq!(chunks.len(), 1);
        let key = chunks[0].key();
        let object = dir.path("archive").join(&key);
        let pristine = std::fs::read(&object).unwrap();
        assert_eq!(
            read_all(&archive, &dir, &chunks, 1, 6).await.unwrap().len(),
            6
        );
        let refused = |why: &str, got: Result<Vec<Entry>, Error>| {
            assert!(matches!(got, Err(Error::Corrupt { .. })), "{why}: {got:?}");
        };
        // A bit flipped anywhere, header and records, fails the chunk: the
        // window is the whole of it, and a position outside the window is
        // checked all the same.
        for at in 0..pristine.len() {
            let mut damaged = pristine.clone();
            damaged[at] ^= 0x01;
            std::fs::write(&object, &damaged).unwrap();
            refused(
                &format!("byte {at}"),
                read_all(&archive, &dir, &chunks, 1, 6).await,
            );
            refused(
                &format!("byte {at}, a window"),
                read_all(&archive, &dir, &chunks, 3, 3).await,
            );
        }
        // Cut short at every length.
        for len in 0..pristine.len() {
            std::fs::write(&object, &pristine[..len]).unwrap();
            refused(
                &format!("cut at {len}"),
                read_all(&archive, &dir, &chunks, 1, 6).await,
            );
        }
        // Bytes after the last record.
        let mut longer = pristine.clone();
        longer.extend_from_slice(&[0; 5]);
        std::fs::write(&object, &longer).unwrap();
        refused(
            "trailing bytes",
            read_all(&archive, &dir, &chunks, 1, 6).await,
        );
        std::fs::write(&object, &pristine).unwrap();
        assert!(read_all(&archive, &dir, &chunks, 1, 6).await.is_ok());

        // A key that says something else about the same bytes.
        for liar in [
            chunk(chunks[0].first, chunks[0].last, chunks[0].tail ^ 1),
            chunk(chunks[0].first, chunks[0].last - 1, chunks[0].tail),
            chunk(chunks[0].first - 1, chunks[0].last, chunks[0].tail),
        ] {
            archive.put(&liar.key(), &object).await.expect("a put");
            refused(
                &format!("{liar:?}"),
                read_all(&archive, &dir, &[liar], liar.first, liar.last).await,
            );
        }
    }

    #[tokio::test]
    async fn a_term_that_goes_back_is_refused_and_chunks_that_do_not_meet_are_a_gap() {
        let dir = TempDir::new("terms");
        let wal = Wal::open(dir.path("wal"), Options::default()).unwrap();
        let records: Vec<Record<'_>> = [1u64, 1, 2, 2, 1, 1]
            .iter()
            .map(|&term| Record {
                term,
                node: 1,
                kind: 1,
                payload: b"x",
            })
            .collect();
        wal.append(&records).unwrap().await.unwrap();
        let (archive, chunks) = archive_of(&dir, &wal, 1, 7, 3).await;
        // The terms go back from 2 to 1 inside the second chunk.
        assert!(matches!(
            read_all(&archive, &dir, &chunks, 1, 6).await,
            Err(Error::Corrupt { .. })
        ));
        // Across two chunks too, when the first is read.
        assert!(matches!(
            read_all(&archive, &dir, &chunks, 1, 3)
                .await
                .map(|e| e.len()),
            Ok(3)
        ));
        // A reader given chunks that do not reach the end says where it stopped.
        let mut reader = Reader::new(&archive, chunks[..1].to_vec(), 1, 6, dir.path("read"));
        std::fs::create_dir_all(dir.path("read")).unwrap();
        assert_eq!(reader.next_batch().await.unwrap().unwrap().len(), 3);
        assert!(matches!(
            reader.next_batch().await,
            Err(Error::Gap { at: 4 })
        ));
    }

    #[tokio::test]
    async fn chunks_that_overlap_are_read_once_from_the_chunk_that_covers_each_position() {
        let dir = TempDir::new("overlap");
        let wal = log_of(&dir.path("wal"), 0, 30).await;
        let whole = wal.read(0..100, usize::MAX).unwrap();
        let archive = DirArchive::open(dir.path("archive")).unwrap();
        std::fs::create_dir_all(dir.path("stage")).unwrap();
        let mut chunks = Vec::new();
        // [0,9] and [0,14] and [5,19] and [20,29]: two leaders and a retry.
        for (from, to) in [(0, 10), (0, 15), (5, 20), (20, 30)] {
            let staged = stage(&wal, span(&wal, from, to), &dir.path("stage/chunk")).unwrap();
            archive
                .put_if_absent(&staged.chunk.key(), &dir.path("stage/chunk"))
                .await
                .unwrap();
            chunks.push(staged.chunk);
        }
        let got = read_all(&archive, &dir, &chunks, 0, 29).await.unwrap();
        assert_eq!(got, whole);
        // A node that ships the same records again finds its chunk stored.
        let again = stage(&wal, span(&wal, 5, 20), &dir.path("stage/chunk")).unwrap();
        assert_eq!(again.chunk, chunks[2]);
        assert_eq!(
            archive
                .put_if_absent(&again.chunk.key(), &dir.path("stage/chunk"))
                .await
                .unwrap(),
            crate::archive::Stored::Existing
        );
        assert_eq!(list(&archive, None).await.unwrap().len(), 4);
    }

    #[tokio::test]
    async fn objects_under_the_prefix_that_are_not_chunks_are_left_out_of_a_listing() {
        let dir = TempDir::new("foreign");
        let wal = log_of(&dir.path("wal"), 1, 4).await;
        let (archive, chunks) = archive_of(&dir, &wal, 1, 5, 2).await;
        std::fs::write(dir.path("junk"), b"not a chunk").unwrap();
        archive.put("log/README", &dir.path("junk")).await.unwrap();
        archive
            .put("log/00000000000000000002", &dir.path("junk"))
            .await
            .unwrap();
        assert_eq!(list(&archive, None).await.unwrap(), chunks);
    }
}
