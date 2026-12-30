//! Segment files: their names, their header, and the walk over their records
//! that recovery and the in-memory index are built from.

use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, IoSlice, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::record::{
    HEAD_LEN, Head, LogId, MAX_PAYLOAD, ParsedHead, Record, checksum, encode_head, parse_head,
};

/// Bytes before a segment's first record.
pub(crate) const HEADER_LEN: u64 = 20;

const MAGIC: [u8; 4] = *b"HTWL";

/// The formats a segment may be in, which a build reads (see
/// [`crate::release`]: it reads its own release's and the one before it); the
/// one it writes is the node's level's.
use crate::release::WAL_SEGMENT_READS;

/// The longest file a segment's 32-bit offsets can describe.
const MAX_LEN: u64 = u32::MAX as u64;

/// Bytes one step of a scan reads from the file.
const SCAN_BUFFER: usize = 1 << 20;

/// A segment's file name: its first index, in 20 digits so that names sort
/// as the indexes do.
pub(crate) fn file_name(first: u64) -> String {
    format!("{first:020}.wal")
}

/// The first index in a segment's file name, if it is one.
pub(crate) fn parse_file_name(name: &str) -> Option<u64> {
    let digits = name.strip_suffix(".wal")?;
    (digits.len() == 20 && digits.bytes().all(|b| b.is_ascii_digit()))
        .then(|| digits.parse().ok())
        .flatten()
}

/// The header of a segment of `format` whose first record is `first`.
pub(crate) fn encode_header(first: u64, format: u16) -> [u8; HEADER_LEN as usize] {
    let mut header = [0u8; HEADER_LEN as usize];
    header[0..4].copy_from_slice(&MAGIC);
    header[4..6].copy_from_slice(&format.to_le_bytes());
    header[8..16].copy_from_slice(&first.to_le_bytes());
    let crc = crc32c::crc32c(&header[..16]);
    header[16..20].copy_from_slice(&crc.to_le_bytes());
    header
}

/// The first index a header names, or why it is not one.
pub(crate) fn decode_header(header: &[u8; HEADER_LEN as usize]) -> Result<u64, &'static str> {
    if header[0..4] != MAGIC {
        return Err("segment header has the wrong magic");
    }
    let crc = u32::from_le_bytes(header[16..20].try_into().expect("4 bytes"));
    if crc != crc32c::crc32c(&header[..16]) {
        return Err("segment header fails its checksum");
    }
    if !WAL_SEGMENT_READS.contains(&u16::from_le_bytes(
        header[4..6].try_into().expect("2 bytes"),
    )) {
        return Err("segment is in a format this version does not read");
    }
    Ok(u64::from_le_bytes(
        header[8..16].try_into().expect("8 bytes"),
    ))
}

/// A segment file kept open: the one being appended to, and any file a sync
/// is still owed on after the log has moved on.
#[derive(Debug)]
pub(crate) struct Handle {
    pub(crate) file: File,
    pub(crate) path: PathBuf,
}

/// One segment, as the log knows it.
#[derive(Debug)]
pub(crate) struct Segment {
    /// The index of the segment's first record, also its file name.
    pub(crate) first: u64,
    /// Where each record starts. A record ends where the next starts, the
    /// last at `end`: four bytes a record is all the memory the index costs.
    pub(crate) offsets: Vec<u32>,
    /// Where the next record goes, the length of the valid part of the file.
    pub(crate) end: u64,
    /// Open for appending: only the last segment holds one. A sealed segment
    /// is opened when a read needs it, so that a log of many segments does not
    /// hold a descriptor for each.
    pub(crate) handle: Option<Arc<Handle>>,
}

impl Segment {
    /// The index after the segment's last record.
    pub(crate) fn next_index(&self) -> u64 {
        self.first + self.offsets.len() as u64
    }

    /// The bytes of records `from..to` (positions within the segment).
    pub(crate) fn span(&self, from: usize, to: usize) -> (u64, u64) {
        let start = u64::from(self.offsets[from]);
        let end = self.offsets.get(to).map_or(self.end, |&o| u64::from(o));
        (start, end)
    }
}

/// What a walk over a segment's records found.
#[derive(Debug)]
pub(crate) struct Scan {
    pub(crate) offsets: Vec<u32>,
    /// Where the valid records stop.
    pub(crate) end: u64,
    /// The id of the last valid record.
    pub(crate) last: Option<LogId>,
    /// Why the walk stopped before the end of the file, if it did.
    pub(crate) damage: Option<&'static str>,
}

/// Walk the records of a segment of `len` bytes whose header has been
/// checked, verifying each one, and stop at the first that is short, too
/// long, out of sequence or fails its checksum.
///
/// The file is read in order through a 1 MiB buffer and a payload is checked
/// as it streams past, so a record of any size costs no memory.
pub(crate) fn scan(file: &File, len: u64, first: u64) -> io::Result<Scan> {
    let mut reader = BufReader::with_capacity(SCAN_BUFFER, file);
    reader.seek(SeekFrom::Start(HEADER_LEN))?;
    let mut offsets = Vec::new();
    let mut last = None;
    let mut pos = HEADER_LEN;
    let damage = loop {
        if pos == len {
            break None;
        }
        if pos > MAX_LEN {
            break Some("segment is longer than its offsets can describe");
        }
        if len - pos < HEAD_LEN as u64 {
            break Some("record head is cut short");
        }
        let mut head: Head = [0; HEAD_LEN];
        reader.read_exact(&mut head)?;
        let parsed = parse_head(&head);
        if parsed.len > MAX_PAYLOAD {
            break Some("record is longer than the limit");
        }
        if len - pos - (HEAD_LEN as u64) < parsed.len as u64 {
            break Some("record is cut short");
        }
        if parsed.id.index != first + offsets.len() as u64 {
            break Some("record is out of sequence");
        }
        let mut crc = crc32c::crc32c(&head[4..]);
        let mut left = parsed.len;
        while left > 0 {
            let chunk = reader.fill_buf()?;
            if chunk.is_empty() {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            let n = chunk.len().min(left);
            crc = crc32c::crc32c_append(crc, &chunk[..n]);
            reader.consume(n);
            left -= n;
        }
        if crc != parsed.crc {
            break Some("record fails its checksum");
        }
        offsets.push(pos as u32);
        last = Some(parsed.id);
        pos += (HEAD_LEN + parsed.len) as u64;
    };
    Ok(Scan {
        offsets,
        end: pos,
        last,
        damage,
    })
}

/// Whether the first `len` bytes of `file` are all zeros.
pub(crate) fn is_zeros(file: &File, len: u64) -> io::Result<bool> {
    let mut reader = BufReader::with_capacity(SCAN_BUFFER, file);
    reader.seek(SeekFrom::Start(0))?;
    let mut left = len;
    while left > 0 {
        let chunk = reader.fill_buf()?;
        if chunk.is_empty() {
            break;
        }
        let n = chunk.len().min(usize::try_from(left).unwrap_or(usize::MAX));
        if chunk[..n].iter().any(|&b| b != 0) {
            return Ok(false);
        }
        reader.consume(n);
        left -= n as u64;
    }
    Ok(true)
}

/// Verify a record read back whole: its head, its payload and its place.
pub(crate) fn verify(expected: u64, bytes: &[u8]) -> Result<ParsedHead, &'static str> {
    let head: &Head = bytes
        .get(..HEAD_LEN)
        .and_then(|b| b.try_into().ok())
        .ok_or("record head is cut short")?;
    let parsed = parse_head(head);
    let payload = bytes
        .get(HEAD_LEN..HEAD_LEN + parsed.len)
        .ok_or("record is cut short")?;
    if checksum(head, payload) != parsed.crc {
        return Err("record fails its checksum");
    }
    if parsed.id.index != expected {
        return Err("record is out of sequence");
    }
    Ok(parsed)
}

/// Make a new segment file for records from `first` on, with its header.
///
/// Nothing is synced: the first sync of a batch written to it makes the
/// header and the records durable, and the flusher syncs the directory.
pub(crate) fn create(dir: &Path, first: u64, format: u16) -> io::Result<Segment> {
    let path = dir.join(file_name(first));
    let file = OpenOptions::new()
        .read(true)
        .append(true)
        .create_new(true)
        .open(&path)?;
    (&file).write_all(&encode_header(first, format))?;
    Ok(Segment {
        first,
        offsets: Vec::with_capacity(1024),
        end: HEADER_LEN,
        handle: Some(Arc::new(Handle { file, path })),
    })
}

/// Write `records`, numbered from `first`, at the end of `file`: each
/// record's head and its payload go out in one vectored write with the
/// others', straight from the caller's memory. Nothing is copied or
/// allocated: the heads are built on the stack, sixteen records at a time.
pub(crate) fn append_records(file: &File, first: u64, records: &[Record<'_>]) -> io::Result<()> {
    const CHUNK: usize = 16;
    let mut index = first;
    for chunk in records.chunks(CHUNK) {
        let mut heads = [[0u8; HEAD_LEN]; CHUNK];
        for (head, record) in heads.iter_mut().zip(chunk) {
            *head = encode_head(index, record);
            index += 1;
        }
        let mut slices = [IoSlice::new(&[]); 2 * CHUNK];
        let (pairs, _) = slices.as_chunks_mut::<2>();
        for (pair, (head, record)) in pairs.iter_mut().zip(heads.iter().zip(chunk)) {
            *pair = [IoSlice::new(head), IoSlice::new(record.payload)];
        }
        write_all_vectored(file, &mut slices[..2 * chunk.len()])?;
    }
    Ok(())
}

fn write_all_vectored(mut file: &File, mut slices: &mut [IoSlice<'_>]) -> io::Result<()> {
    IoSlice::advance_slices(&mut slices, 0);
    while !slices.is_empty() {
        match file.write_vectored(slices) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => IoSlice::advance_slices(&mut slices, n),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Make the directory entries of `dir` durable.
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}
