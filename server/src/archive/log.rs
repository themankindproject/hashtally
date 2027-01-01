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
//! - **Chunks may overlap** (the archiver says how). Every record in the
//!   archive was committed, and a committed record is the same on every node,
//!   so two chunks that overlap agree on the records they share. A reader takes
//!   each position once, from the chunk that covers it (see [`cover`]).
//! - **There is no gap** where the archive is continued (see the archiver). The
//!   archive may *begin* anywhere: where the first node that archived it began
//!   its log.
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
mod tests;
