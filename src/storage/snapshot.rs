//! Snapshot files (`std`): little-endian arrays behind a small header,
//! every section 8-byte aligned, closed by checksums.
//!
//! Segment snapshot, version 1:
//!
//! ```text
//! 0   "AFIX"            4   version u32 = 1
//! 8   time_bits u32     12  layout u32         (the reference width, or u32::MAX: gaps)
//! 16  key_count u64     24  posting_count u64
//! 32  min_ref u32       36  max_ref u32      (both 0 without postings)
//! 40  ref_bits u64                           (bits of the coded references)
//! 48  times   ceil(posting_count × time_bits / 8) bytes   (zero-padded to 8)
//!     refs    ceil(ref_bits / 8) bytes                    (zero-padded to 8)
//!     keys    u32 × key_count                             (zero-padded to 8)
//!     offsets u64 × (key_count + 1)
//!     ref_offsets u64 × (key_count + 1)                   (references coded as gaps only)
//!     mults   u8  × key_count                             (zero-padded to 8)
//!     checksum u64 of times, as little-endian 64-bit words in four lanes
//!     checksum u64 of refs, likewise
//!     checksum u64 of the keys and both offsets as values, then the
//!     multiplicities as little-endian 64-bit words
//!     checksum u64 of the header words (time_bits and the layout,
//!     key_count, posting_count, min_ref and max_ref, ref_bits) and the
//!     three checksums before it
//! ```
//!
//! Times are packed at the width of the largest in the segment, and the
//! references as the layout word says (see [`crate::RefCoding`]): packed
//! at the width it gives, or coded run by run in blocks that each hold a
//! whole reference and the gaps after it (see [`crate::codec::refs`]), both in
//! little-endian bit order, as held in memory. `offsets` holds where each
//! key's run starts among the postings and `ref_offsets` where its coded
//! references start, in bits; each closes with the total. Packed
//! references store no `ref_offsets`: a run's start at the width is its
//! offset. `mults` holds per key what a directory slot
//! records of its run: the most postings any one reference has in it,
//! saturating at 255. `min_ref` and `max_ref` are the smallest and the
//! largest reference in the segment. A load would otherwise recompute both
//! from the runs one posting at a time; stored, a trusted load can take
//! them, and a full load checks them.
//!
//! The postings come first and every section has a checksum of its own so
//! that a merge can write the file in one pass
//! ([`crate::index::segment::to_file`]), the counts in the header being
//! known only once the last posting is. The times come before the
//! references because their size is known from the posting count alone. A
//! reader likewise sums the two arrays apart; a mapped one does it on one
//! core while the others check the runs.
//!
//! The two arrays, nearly all of a file, are summed in four lanes:
//! word `i` goes into lane `i % 4`, and the lanes are folded together at
//! the end. Each lane is a chain of multiplications that waits for the
//! one before it, so one chain runs at the latency of a multiply; four
//! run side by side, and a load or a write sums at memory speed.
//!
//! Catalog snapshot, version 1:
//!
//! ```text
//! 0   "AFCT"            4   version u32 = 1
//! 8   flags u32         12  removals u32         (flags bit 0: references coded as gaps)
//! 16  reference_count u64   24  segment_count u64
//! 32  live bitmap, one bit per id, LSB first, ceil(n / 8) bytes (zero-padded to 8)
//!     checksum u64 over the header counts and the bitmap bytes
//!     segment_count segment snapshots, back to back
//! ```
//!
//! A flag or a layout word this version does not know is refused.
//!
//! `removals` records what the catalog knew of its largest segment's
//! removals when it was written: bit 31 is set in every word this version
//! writes, bit 30 says the segment may hold postings of removed
//! references, and bits 0 to 29 count the removals weighed against it
//! (saturating). Earlier versions write the word as zero and ignore it; a
//! zero word records nothing, and the segment is then taken to hold the
//! postings of every removed reference in its range. Of the other
//! segments nothing is recorded.

use std::io::{Read, Write};
use std::ops::RangeInclusive;
use std::sync::{Mutex, PoisonError};
use std::vec::Vec;

use crate::codec::packed::Packed;
use crate::codec::refs::{self, Layout, RefCoding, Refs};
use crate::codec::simd::{self, Decoder, Pass};
use crate::index::catalog::Removals;
use crate::index::segment::MAX_POSTINGS;
use crate::util::par::{lock, run_tasks, slots, threads};
use crate::{Catalog, Segment, StorageError};

pub(crate) const SEGMENT_MAGIC: [u8; 4] = *b"AFIX";
const CATALOG_MAGIC: [u8; 4] = *b"AFCT";
const VERSION: u32 = 1;
/// Bytes before the first array of a segment snapshot.
pub(crate) const HEADER: usize = 48;
/// Bytes of the four checksums that close a segment snapshot.
pub(crate) const FOOTER: usize = 32;
/// Bytes before the first array of a catalog snapshot, which has no
/// reference range.
const CATALOG_HEADER: usize = 32;
/// Bytes read or written per call while streaming an array.
const CHUNK: usize = 1 << 18;
/// Sanity bound on the segment count a catalog snapshot may declare; the
/// merge policy keeps real catalogs far below it.
const MAX_SEGMENTS: u64 = 1 << 16;

/// Order-sensitive 64-bit checksum over words: catches corruption, not
/// tampering.
pub(crate) struct Checksum(u64);

impl Checksum {
    const PRIME: u64 = 0x9E37_79B9_7F4A_7C15;

    pub(crate) fn new() -> Self {
        Self(0x4146_4958_0000_0001)
    }

    #[inline]
    pub(crate) fn word(&mut self, w: u64) {
        self.0 = Self::mix(self.0, w);
    }

    #[inline]
    fn mix(state: u64, w: u64) -> u64 {
        (state.rotate_left(29) ^ w).wrapping_mul(Self::PRIME)
    }

    /// Fold in `bytes` as little-endian 64-bit words, the last one
    /// zero-padded: how the packed arrays are covered. Bytes fed in several
    /// calls must be cut at multiples of 8.
    pub(crate) fn words(&mut self, bytes: &[u8]) {
        let mut state = Self(self.0);
        let (words, rest) = bytes.as_chunks::<8>();
        for &w in words {
            state.word(u64::from_le_bytes(w));
        }
        if !rest.is_empty() {
            let mut last = [0u8; 8];
            last[..rest.len()].copy_from_slice(rest);
            state.word(u64::from_le_bytes(last));
        }
        *self = state;
    }

    pub(crate) fn finish(self) -> u64 {
        let mut h = self.0;
        h ^= h >> 32;
        h = h.wrapping_mul(Self::PRIME);
        h ^ (h >> 29)
    }
}

const SUM_LANES: usize = 4;

/// The checksum of a packed array: its bytes as little-endian 64-bit
/// words, the last one zero-padded, word `i` folded into lane `i % 4` by
/// the step of [`Checksum`]; the lanes and the word count are then
/// folded into one [`Checksum`]. Which lane a word goes into depends on
/// its place in the array only, so bytes fed in several calls give the
/// sum of all of them at once, as long as every call but the last feeds
/// whole words.
pub(crate) struct WordSum {
    lanes: [u64; SUM_LANES],
    /// Words folded in so far.
    words: u64,
}

impl WordSum {
    pub(crate) fn new() -> Self {
        let seed = Checksum::new().0;
        Self {
            lanes: core::array::from_fn(|i| seed.wrapping_add(i as u64)),
            words: 0,
        }
    }

    #[inline]
    fn word(&mut self, w: u64) {
        let lane = &mut self.lanes[(self.words % SUM_LANES as u64) as usize];
        *lane = Checksum::mix(*lane, w);
        self.words += 1;
    }

    /// Fold in `bytes`, which start at a word boundary of the array.
    pub(crate) fn words(&mut self, mut bytes: &[u8]) {
        let le = |w: &[u8]| u64::from_le_bytes(w.try_into().expect("8 bytes"));
        while !self.words.is_multiple_of(SUM_LANES as u64) && bytes.len() >= 8 {
            self.word(le(&bytes[..8]));
            bytes = &bytes[8..];
        }
        // Then a word per lane at a time, the lanes in registers.
        let mut lanes = self.lanes;
        let (blocks, tail) = bytes.as_chunks::<{ 8 * SUM_LANES }>();
        for block in blocks {
            let (block, _) = block.as_chunks::<8>();
            for (lane, &w) in lanes.iter_mut().zip(block) {
                *lane = Checksum::mix(*lane, u64::from_le_bytes(w));
            }
        }
        self.lanes = lanes;
        self.words += (blocks.len() * SUM_LANES) as u64;
        let (words, rest) = tail.as_chunks::<8>();
        for &w in words {
            self.word(u64::from_le_bytes(w));
        }
        if !rest.is_empty() {
            let mut last = [0u8; 8];
            last[..rest.len()].copy_from_slice(rest);
            self.word(u64::from_le_bytes(last));
        }
    }

    pub(crate) fn finish(self) -> u64 {
        let mut ck = Checksum::new();
        for lane in self.lanes {
            ck.word(lane);
        }
        ck.word(self.words);
        ck.finish()
    }
}

/// The checksum of a packed array whose bytes arrive in pieces cut
/// anywhere: what [`WordSum::words`] gives for all of them at once.
#[cfg(feature = "mmap")]
pub(crate) struct ByteSum {
    sum: WordSum,
    /// The bytes of a word that is not whole yet.
    carry: [u8; 8],
    held: usize,
}

#[cfg(feature = "mmap")]
impl ByteSum {
    pub(crate) fn new() -> Self {
        Self {
            sum: WordSum::new(),
            carry: [0; 8],
            held: 0,
        }
    }

    pub(crate) fn feed(&mut self, mut bytes: &[u8]) {
        if self.held > 0 {
            let take = (8 - self.held).min(bytes.len());
            self.carry[self.held..self.held + take].copy_from_slice(&bytes[..take]);
            self.held += take;
            bytes = &bytes[take..];
            if self.held < 8 {
                return;
            }
            self.sum.words(&self.carry);
            self.held = 0;
        }
        let whole = bytes.len() - bytes.len() % 8;
        self.sum.words(&bytes[..whole]);
        let rest = &bytes[whole..];
        self.carry[..rest.len()].copy_from_slice(rest);
        self.held = rest.len();
    }

    pub(crate) fn finish(mut self) -> u64 {
        if self.held > 0 {
            self.carry[self.held..].fill(0);
            self.sum.words(&self.carry);
        }
        self.sum.finish()
    }
}

/// Zero bytes that bring `pos` to the next multiple of 8.
pub(crate) fn pad_len(pos: u64) -> usize {
    (pos.next_multiple_of(8) - pos) as usize
}

fn write_pad<W: Write>(w: &mut W, pos: usize) -> std::io::Result<usize> {
    let pad = pad_len(pos as u64);
    w.write_all(&[0u8; 8][..pad])?;
    Ok(pos + pad)
}

fn write_values<W: Write, T: Copy, const N: usize>(
    w: &mut W,
    values: &[T],
    bytes: impl Fn(T) -> [u8; N],
) -> std::io::Result<()> {
    let mut buf = Vec::with_capacity(CHUNK);
    for block in values.chunks(CHUNK / N) {
        buf.clear();
        buf.extend(block.iter().flat_map(|&v| bytes(v)));
        w.write_all(&buf)?;
    }
    Ok(())
}

/// The reference offsets a segment file stores: none when the references
/// are packed, where a run's are its first posting times the width.
pub(crate) fn stored_ref_offsets(layout: Layout, ref_offsets: &[u64]) -> &[u64] {
    match layout {
        Layout::Packed(_) => &[],
        Layout::Gaps => ref_offsets,
    }
}

/// Write the keys, the offsets, the reference offsets
/// ([`stored_ref_offsets`]) and the multiplicities of a segment whose
/// arrays end at `pos`, each padded to 8 bytes.
pub(crate) fn write_index<W: Write>(
    w: &mut W,
    keys: &[u32],
    (offsets, ref_offsets): (&[u64], &[u64]),
    mults: &[u8],
) -> std::io::Result<()> {
    write_values(w, keys, u32::to_le_bytes)?;
    w.write_all(&[0u8; 8][..pad_len(4 * keys.len() as u64)])?;
    write_values(w, offsets, u64::to_le_bytes)?;
    write_values(w, ref_offsets, u64::to_le_bytes)?;
    w.write_all(mults)?;
    w.write_all(&[0u8; 8][..pad_len(mults.len() as u64)])
}

pub(crate) fn index_sum(
    keys: &[u32],
    (offsets, ref_offsets): (&[u64], &[u64]),
    mults: &[u8],
) -> u64 {
    let mut ck = Checksum::new();
    for &key in keys {
        ck.word(u64::from(key));
    }
    for &offset in offsets.iter().chain(ref_offsets) {
        ck.word(offset);
    }
    ck.words(mults);
    ck.finish()
}

/// Whether a stored checksum is the one computed. Always under
/// `cfg(fuzzing)`, so that a fuzzer's changes reach the checks past it.
#[inline]
pub(crate) fn sums_match<T: PartialEq>(stored: &T, computed: &T) -> bool {
    cfg!(fuzzing) || stored == computed
}

fn packed_sum(bytes: &[u8]) -> u64 {
    let mut ck = WordSum::new();
    ck.words(bytes);
    ck.finish()
}

pub(crate) fn range_word((min, max): (u32, u32)) -> u64 {
    u64::from(min) | u64::from(max) << 32
}

/// Write a header: magic, version, two 32-bit fields, two counts.
pub(crate) fn write_header<W: Write>(
    w: &mut W,
    magic: [u8; 4],
    fields: (u32, u32),
    a: u64,
    b: u64,
) -> std::io::Result<()> {
    w.write_all(&magic)?;
    w.write_all(&VERSION.to_le_bytes())?;
    w.write_all(&fields.0.to_le_bytes())?;
    w.write_all(&fields.1.to_le_bytes())?;
    w.write_all(&a.to_le_bytes())?;
    w.write_all(&b.to_le_bytes())
}

type Header = ((u32, u32), u64, u64);

/// Read a header of `magic`; a segment header's reference range follows
/// it.
fn read_header<R: Read>(r: &mut R, magic: [u8; 4]) -> Result<Header, StorageError> {
    let mut head = [0u8; CATALOG_HEADER];
    r.read_exact(&mut head)?;
    if head[..4] != magic {
        return Err(StorageError::BadMagic);
    }
    let version = u32::from_le_bytes([head[4], head[5], head[6], head[7]]);
    if version != VERSION {
        return Err(StorageError::UnsupportedVersion(version));
    }
    let f0 = u32::from_le_bytes([head[8], head[9], head[10], head[11]]);
    let f1 = u32::from_le_bytes([head[12], head[13], head[14], head[15]]);
    let a = u64::from_le_bytes(head[16..24].try_into().expect("8 bytes"));
    let b = u64::from_le_bytes(head[24..32].try_into().expect("8 bytes"));
    Ok(((f0, f1), a, b))
}

fn read_range<R: Read>(r: &mut R) -> Result<(u32, u32), StorageError> {
    let mut buf = [0u8; 8];
    r.read_exact(&mut buf)?;
    let min = u32::from_le_bytes(buf[..4].try_into().expect("4 bytes"));
    let max = u32::from_le_bytes(buf[4..].try_into().expect("4 bytes"));
    Ok((min, max))
}

/// Skip the padding after `pos` bytes; positions are 64-bit so a crafted
/// count cannot wrap them on 32-bit targets.
fn read_pad<R: Read>(r: &mut R, pos: u64) -> Result<u64, StorageError> {
    let pad = pad_len(pos);
    let mut buf = [0u8; 8];
    r.read_exact(&mut buf[..pad])?;
    Ok(pos + pad as u64)
}

fn read_u64<R: Read>(r: &mut R) -> Result<u64, StorageError> {
    let mut buf = [0u8; 8];
    r.read_exact(&mut buf)?;
    Ok(u64::from_le_bytes(buf))
}

/// Grow `out` for at least `take` more items, doubling when possible but
/// never past `remaining`, so a corrupt count cannot force a huge
/// allocation and a correct one ends with no spare capacity.
fn grow<T>(out: &mut Vec<T>, take: usize, remaining: usize) {
    let spare = out.capacity() - out.len();
    if spare < take {
        out.reserve_exact(remaining.min(out.len().max(take)));
    }
}

fn read_values<R: Read, T, const N: usize>(
    r: &mut R,
    n: usize,
    value: fn([u8; N]) -> T,
) -> Result<Vec<T>, StorageError> {
    let mut out = Vec::new();
    let mut buf = vec![0u8; CHUNK];
    let mut remaining = n;
    while remaining > 0 {
        let take = remaining.min(CHUNK / N);
        r.read_exact(&mut buf[..take * N])?;
        grow(&mut out, take, remaining);
        out.extend(buf[..take * N].as_chunks::<N>().0.iter().map(|&c| value(c)));
        remaining -= take;
    }
    Ok(out)
}

/// Read `n` single bytes (the multiplicities).
fn read_u8s<R: Read>(r: &mut R, n: usize) -> Result<Vec<u8>, StorageError> {
    let mut out = Vec::new();
    let mut remaining = n;
    while remaining > 0 {
        let take = remaining.min(CHUNK);
        grow(&mut out, take, remaining);
        read_into(r, &mut out, take)?;
        remaining -= take;
    }
    Ok(out)
}

/// A segment's keys, offsets, reference offsets and multiplicities.
struct Index {
    keys: Vec<u32>,
    offsets: Vec<u64>,
    ref_offsets: Vec<u64>,
    mults: Vec<u8>,
    layout: Layout,
}

impl Index {
    fn sum(&self) -> u64 {
        let ref_offsets = stored_ref_offsets(self.layout, &self.ref_offsets);
        index_sum(&self.keys, (&self.offsets, ref_offsets), &self.mults)
    }
}

/// Read the keys, the offsets, the reference offsets and the
/// multiplicities of a segment of `n_keys` keys whose references are held
/// as `layout` says, with the padding of each. Packed references have no
/// offsets, stored or held: each run's is its first posting times the
/// width.
fn read_index<R: Read>(r: &mut R, n_keys: usize, layout: Layout) -> Result<Index, StorageError> {
    let keys = read_values(r, n_keys, u32::from_le_bytes)?;
    read_pad(r, 4 * n_keys as u64)?;
    let offsets = read_values(r, n_keys + 1, u64::from_le_bytes)?;
    let ref_offsets = match layout {
        Layout::Packed(_) => Vec::new(),
        Layout::Gaps => read_values(r, n_keys + 1, u64::from_le_bytes)?,
    };
    let mults = read_u8s(r, n_keys)?;
    read_pad(r, n_keys as u64)?;
    Ok(Index {
        keys,
        offsets,
        ref_offsets,
        mults,
        layout,
    })
}

/// Append exactly `n` bytes from `r` to `out`, which has room for them:
/// the reader fills the spare capacity itself, with no buffer in between.
fn read_into<R: Read>(r: &mut R, out: &mut Vec<u8>, n: usize) -> Result<(), StorageError> {
    let got = r.by_ref().take(n as u64).read_to_end(out)?;
    if got == n {
        Ok(())
    } else {
        Err(StorageError::Truncated)
    }
}

/// Read `n` values of `bits` packed, summed as little-endian 64-bit
/// words (the last one zero-padded) if `ck` is given.
fn read_packed<R: Read>(
    r: &mut R,
    n: usize,
    bits: u32,
    mut ck: Option<&mut WordSum>,
) -> Result<Packed, StorageError> {
    if bits > u32::BITS {
        return Err(StorageError::Corrupt("a width exceeds 32 bits"));
    }
    let mut out = Vec::new();
    let mut remaining = Packed::data_len(n, bits);
    // `CHUNK` is a multiple of 8, so word boundaries match the writer's.
    while remaining > 0 {
        let take = remaining.min(CHUNK);
        // The last block leaves room for the slack as well, which
        // `Packed::from_bytes` then appends without moving the array.
        let room = if take == remaining {
            take + Packed::SLACK
        } else {
            take
        };
        grow(&mut out, room, remaining.saturating_add(Packed::SLACK));
        let at = out.len();
        read_into(r, &mut out, take)?;
        if let Some(ck) = ck.as_deref_mut() {
            ck.words(&out[at..]);
        }
        remaining -= take;
    }
    Packed::from_bytes(out, n, bits).ok_or(StorageError::Corrupt("packed array length"))
}

fn to_usize(n: u64) -> Result<usize, StorageError> {
    usize::try_from(n).map_err(|_| StorageError::Corrupt("a count exceeds the address space"))
}

/// Start a checksum with the header words it covers.
fn checksum_of(fields: (u32, u32), a: u64, b: u64) -> Checksum {
    let mut ck = Checksum::new();
    ck.word(u64::from(fields.0) | u64::from(fields.1) << 32);
    ck.word(a);
    ck.word(b);
    ck
}

/// What a segment snapshot's header says of the segment.
#[derive(Clone, Copy)]
pub(crate) struct Head {
    pub(crate) time_bits: u32,
    pub(crate) refs: Layout,
    pub(crate) keys: u64,
    pub(crate) postings: u64,
    /// Smallest and largest reference, both zero without postings.
    pub(crate) range: (u32, u32),
    pub(crate) ref_bits: u64,
}

impl Head {
    /// The two 32-bit fields of the header: the time width and the
    /// references' layout ([`layout_word`]).
    fn fields(&self) -> (u32, u32) {
        (self.time_bits, layout_word(self.refs))
    }

    /// The header as it lies in the file.
    pub(crate) fn bytes(&self) -> [u8; HEADER] {
        let mut out = [0u8; HEADER];
        let mut w = out.as_mut_slice();
        write_header(
            &mut w,
            SEGMENT_MAGIC,
            self.fields(),
            self.keys,
            self.postings,
        )
        .and_then(|()| w.write_all(&range_word(self.range).to_le_bytes()))
        .and_then(|()| w.write_all(&self.ref_bits.to_le_bytes()))
        .expect("the header is 48 bytes");
        out
    }

    fn read<R: Read>(r: &mut R) -> Result<Self, StorageError> {
        let ((time_bits, refs), keys, postings) = read_header(r, SEGMENT_MAGIC)?;
        let range = read_range(r)?;
        let ref_bits = read_u64(r)?;
        let refs = layout_of_word(refs)?;
        if time_bits > u32::BITS {
            return Err(StorageError::Corrupt("a width exceeds 32 bits"));
        }
        Ok(Self {
            time_bits,
            refs,
            keys,
            postings,
            range,
            ref_bits,
        })
    }

    /// The four checksums that close the snapshot, from those of its
    /// sections: the times', the references' and the index's, then one
    /// over the header words and those three.
    pub(crate) fn footer(&self, sums: [u64; 3]) -> [u8; FOOTER] {
        let mut ck = checksum_of(self.fields(), self.keys, self.postings);
        ck.word(range_word(self.range));
        ck.word(self.ref_bits);
        let mut out = [0u8; FOOTER];
        for (sum, bytes) in sums.iter().zip(out.as_chunks_mut::<8>().0) {
            ck.word(*sum);
            *bytes = sum.to_le_bytes();
        }
        out[24..].copy_from_slice(&ck.finish().to_le_bytes());
        out
    }
}

/// The header word of a layout: the width references are packed at (0 to
/// 32), or [`GAPS`].
fn layout_word(layout: Layout) -> u32 {
    match layout {
        Layout::Packed(width) => width,
        Layout::Gaps => GAPS,
    }
}

const GAPS: u32 = u32::MAX;

fn layout_of_word(word: u32) -> Result<Layout, StorageError> {
    match word {
        GAPS => Ok(Layout::Gaps),
        width if width <= u32::BITS => Ok(Layout::Packed(width)),
        _ => Err(StorageError::Corrupt("an unknown reference layout")),
    }
}

/// The checksums a snapshot stores for its times and its references, once
/// the footer is read and found to agree with the header and the index.
///
/// Those two are the checks that read no posting, so a trusted load makes
/// them too.
fn read_footer<R: Read>(r: &mut R, head: &Head, index: &Index) -> Result<(u64, u64), StorageError> {
    let mut stored = [0u8; FOOTER];
    r.read_exact(&mut stored)?;
    let word = |i: usize| u64::from_le_bytes(stored[8 * i..8 * i + 8].try_into().expect("8 bytes"));
    let (times, refs) = (word(0), word(1));
    if !sums_match(&stored, &head.footer([times, refs, index.sum()])) {
        return Err(StorageError::Checksum);
    }
    Ok((times, refs))
}

fn write_segment<W: Write>(seg: &Segment, w: &mut W) -> std::io::Result<()> {
    let n_post = seg.len() as u64;
    // One walk of the directory gives what the directory records of every
    // run, in key order: where it and its references start, which the
    // offsets need, and its multiplicity. The segment keeps its reference
    // range.
    let n_keys = seg.hash_count();
    let mut offsets = Vec::with_capacity(n_keys + 1);
    // Packed references store no offsets (see `stored_ref_offsets`).
    let gaps = seg.refs().layout() == Layout::Gaps;
    let mut ref_offsets = Vec::with_capacity(if gaps { n_keys + 1 } else { 0 });
    let mut mults = Vec::with_capacity(n_keys);
    for (start, at, mult) in seg.index_walk() {
        offsets.push(start);
        if gaps {
            ref_offsets.push(at);
        }
        mults.push(mult);
    }
    offsets.push(n_post);
    if gaps {
        ref_offsets.push(seg.refs().bit_len());
    }
    let head = Head {
        time_bits: seg.time_bits(),
        refs: seg.refs().layout(),
        keys: n_keys as u64,
        postings: n_post,
        range: seg.ids().unwrap_or((0, 0)),
        ref_bits: seg.refs().bit_len(),
    };
    w.write_all(&head.bytes())?;
    let mut sums = [0u64; 3];
    for (bytes, sum) in [seg.times().data(), seg.refs().data()]
        .into_iter()
        .zip(&mut sums)
    {
        *sum = packed_sum(bytes);
        w.write_all(bytes)?;
        w.write_all(&[0u8; 8][..pad_len(bytes.len() as u64)])?;
    }
    let stored = stored_ref_offsets(head.refs, &ref_offsets);
    sums[2] = index_sum(seg.hashes(), (&offsets, stored), &mults);
    write_index(w, seg.hashes(), (&offsets, stored), &mults)?;
    w.write_all(&head.footer(sums))
}

/// The key and posting counts of a segment header as sizes, and the
/// length and width of the array its references are held in, refused when
/// implausible before anything is allocated.
fn segment_counts(head: &Head) -> Result<(usize, usize, (usize, u32)), StorageError> {
    let (n_keys, n_post) = (head.keys, head.postings);
    let (ref_len, ref_width) = match head.refs {
        Layout::Packed(width) => {
            if head.ref_bits != n_post.saturating_mul(u64::from(width)) {
                return Err(StorageError::Corrupt(
                    "the reference bits are not the postings' at their width",
                ));
            }
            (n_post, width)
        }
        Layout::Gaps => {
            if head.ref_bits > refs::bound_bits(n_post, n_keys) {
                return Err(StorageError::Corrupt(
                    "more references than the postings can code",
                ));
            }
            (head.ref_bits, 1)
        }
    };
    if n_post >= MAX_POSTINGS {
        return Err(StorageError::Corrupt("too many postings for a segment"));
    }
    // Distinct `u32` keys: at most 2^32 of them.
    if n_keys > 1 << 32 {
        return Err(StorageError::Corrupt("too many keys for a segment"));
    }
    // A run's postings are distinct (reference, time) pairs, so arrays this
    // narrow hold only so many a key. Arrays of no bits at all would
    // otherwise let a few bytes of header name billions of postings, which
    // a full load then walks one by one.
    if let Layout::Packed(width) = head.refs {
        let bits = head.time_bits.saturating_add(width);
        if bits < 64 && u128::from(n_post) > u128::from(n_keys) << bits {
            return Err(StorageError::Corrupt(
                "more postings than the widths leave distinct pairs",
            ));
        }
    }
    let n_keys = to_usize(n_keys)?;
    let n_post = to_usize(n_post)?;
    if n_keys > n_post {
        return Err(StorageError::Corrupt("more keys than postings"));
    }
    Ok((n_keys, n_post, (to_usize(ref_len)?, ref_width)))
}

/// Refuse a segment with a reference a catalog of `n_refs` ids cannot
/// hold.
fn check_id_space(ids: Ids, n_refs: usize) -> Result<(), StorageError> {
    if ids.is_some_and(|(_, max)| max as usize >= n_refs) {
        return Err(StorageError::Corrupt(
            "a posting references an id outside the id space",
        ));
    }
    Ok(())
}

/// How much of a snapshot a load checks.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Check {
    /// Everything: the checksums and the order of every run too.
    Full,
    /// Everything but the checksums and the order of the runs, the checks
    /// that read every posting; each run's multiplicity and the
    /// segment's reference range come from the header and read no posting.
    Trusted,
}

/// The smallest and the largest reference of a segment, if it has any.
type Ids = Option<(u32, u32)>;

/// Read a segment snapshot and report the range of its references.
fn read_segment<R: Read>(r: &mut R, check: Check) -> Result<(Segment, Ids), StorageError> {
    let head = Head::read(r)?;
    let (n_keys, n_post, (ref_len, ref_width)) = segment_counts(&head)?;
    let full = check == Check::Full;
    let (mut times_sum, mut refs_sum) = (WordSum::new(), WordSum::new());
    let times = read_packed(r, n_post, head.time_bits, full.then_some(&mut times_sum))?;
    read_pad(r, times.data().len() as u64)?;
    let refs = read_packed(r, ref_len, ref_width, full.then_some(&mut refs_sum))?;
    read_pad(r, refs.data().len() as u64)?;
    let index = read_index(r, n_keys, head.refs)?;
    let stored = read_footer(r, &head, &index)?;
    if full && !sums_match(&stored, &(times_sum.finish(), refs_sum.finish())) {
        return Err(StorageError::Checksum);
    }
    finish_segment(
        &head,
        index,
        (Refs::new(refs, head.refs), times),
        check,
        |_, _| true,
    )
}

/// Segments with at least this many postings have their runs checked on
/// every core, and on the mapped path checksummed on a core of their own
/// at the same time.
#[cfg(not(test))]
const PARALLEL_MIN: usize = 1 << 22;
/// Small enough for the tests' segments to take the parallel path.
#[cfg(test)]
const PARALLEL_MIN: usize = 1 << 10;

/// Check that the arrays describe a valid segment (see [`check_segment`])
/// and assemble it, with each run's multiplicity for its directory slot and
/// the range of the references.
fn finish_segment(
    head: &Head,
    index: Index,
    (refs, times): (Refs, Packed),
    check: Check,
    checksum: impl FnOnce(&Refs, &Packed) -> bool + Send,
) -> Result<(Segment, Ids), StorageError> {
    let ids = check_segment(head, &index, (&refs, &times), check, checksum)?;
    let Index {
        keys,
        offsets,
        ref_offsets,
        mults,
        ..
    } = index;
    let segment = Segment::from_parts(keys, (&offsets, &ref_offsets, &mults), refs, times, ids);
    Ok((segment, ids))
}

/// Check that the arrays describe a valid segment (keys ascending, offsets
/// consistent, each run coded as [`crate::codec::refs`] codes it and sorted by
/// `(reference, time)` without duplicates), and return the range of its
/// references.
///
/// The file stores each run's multiplicity and the range, so a trusted load
/// takes them as they are and reads no posting: it checks only that the
/// range is not inverted (see [`check_range`]). A full load walks the runs
/// ([`CheckRuns`]) and refuses a file whose stored multiplicities or range
/// differ from what the runs hold.
///
/// `checksum` checks the two arrays, unless the caller already has (it
/// then returns `true`); a mismatch is reported before anything else,
/// though the runs are checked while it runs.
fn check_segment(
    head: &Head,
    index: &Index,
    (refs, times): (&Refs, &Packed),
    check: Check,
    checksum: impl FnOnce(&Refs, &Packed) -> bool + Send,
) -> Result<Ids, StorageError> {
    let Index {
        keys,
        offsets,
        ref_offsets,
        mults,
        ..
    } = index;
    let checked = check_index(
        keys,
        offsets,
        ref_offsets,
        (times.len(), refs.bit_len(), refs.layout()),
    );
    let side = || checksum(refs, times);
    // A segment without postings has no reference range.
    let stored = (head.postings > 0).then_some(head.range);
    // The walk relies on the index, so it runs only once that holds.
    let (summed, walk) = match (check, checked.is_ok()) {
        (_, false) | (Check::Trusted, true) => (side(), None),
        (Check::Full, true) => {
            let (summed, walk) = walk_runs(
                offsets,
                |keys| CheckRuns {
                    offsets: &offsets[keys.clone()],
                    ref_offsets: ref_offsets.get(keys).unwrap_or_default(),
                    refs,
                    times,
                },
                side,
            );
            (summed, Some(walk))
        }
    };
    if !summed {
        return Err(StorageError::Checksum);
    }
    checked?;
    let ids = match walk {
        None => {
            check_range(stored)?;
            stored
        }
        Some(walk) => {
            let (found_mults, found_ids) = walk?;
            if found_mults != *mults || found_ids != stored {
                return Err(StorageError::Corrupt(
                    "the stored multiplicities or reference range are not the runs'",
                ));
            }
            found_ids
        }
    };
    Ok(ids)
}

/// Check a stored reference range that no walk has confirmed: it must not
/// be inverted, and a segment without postings has none.
fn check_range(ids: Ids) -> Result<(), StorageError> {
    match ids {
        Some((min, max)) if min > max => {
            Err(StorageError::Corrupt("the reference range is inverted"))
        }
        _ => Ok(()),
    }
}

/// Keys strictly ascending; offsets strictly ascending from 0 to the
/// posting count; for packed references (which have no reference offsets)
/// a bit count of the postings times the width, and for gaps reference
/// offsets from 0 to the bit count, each run's coding no shorter than a
/// run's can be and no longer than its postings' can be
/// ([`refs::max_run_bits`]): what the walk over the runs and the directory
/// rely on.
fn check_index(
    keys: &[u32],
    offsets: &[u64],
    ref_offsets: &[u64],
    (n_post, ref_bits, layout): (usize, u64, Layout),
) -> Result<(), StorageError> {
    if !keys.windows(2).all(|w| w[0] < w[1]) {
        return Err(StorageError::Corrupt("keys not strictly ascending"));
    }
    if offsets.first() != Some(&0) || offsets.last().copied() != Some(n_post as u64) {
        return Err(StorageError::Corrupt("offsets do not span the postings"));
    }
    if !offsets.windows(2).all(|w| w[0] < w[1]) {
        return Err(StorageError::Corrupt("offsets not strictly ascending"));
    }
    let spans = match layout {
        Layout::Packed(width) => (n_post as u64).checked_mul(u64::from(width)) == Some(ref_bits),
        Layout::Gaps => {
            ref_offsets.len() == offsets.len()
                && ref_offsets.first() == Some(&0)
                && ref_offsets.last().copied() == Some(ref_bits)
        }
    };
    if !spans {
        return Err(StorageError::Corrupt(
            "reference offsets do not span the references",
        ));
    }
    let fits = match layout {
        // Every run starts at its first posting times the width, which
        // the bit count bounds.
        Layout::Packed(_) => true,
        Layout::Gaps => offsets
            .windows(2)
            .zip(ref_offsets.windows(2))
            .all(|(run, bits)| {
                let coded = bits[1].wrapping_sub(bits[0]);
                bits[0] <= bits[1]
                    && coded >= refs::MIN_RUN_BITS
                    && coded <= refs::max_run_bits(run[1] - run[0])
            }),
    };
    if !fits {
        return Err(StorageError::Corrupt(
            "a run's references do not fit its postings",
        ));
    }
    Ok(())
}

/// Each run's multiplicity and the range of the references, or the error
/// of the first run in key order that fails the check.
type Walk = Result<(Vec<u8>, Ids), StorageError>;

/// Walk every run with the pass `piece` makes for a range of keys (the
/// range of their offsets, each key's start and the end of the last), and
/// run `side` meanwhile; return what `side` returned and the walk.
///
/// A large segment's runs are cut into pieces of about equal postings, a
/// few per core so that a slow piece does not hold the rest up, and every
/// thread takes the next task until none are left: task 0 is `side`, task
/// `i` is piece `i - 1`, so the checksum starts as soon as a thread is
/// free rather than waiting for a walk. The calling thread works too, so a
/// thread that cannot be spawned costs nothing but parallelism. A small
/// segment, or a single core, does it all in order on the calling thread.
fn walk_runs<T: Send, P: Pass<Out = Walk>>(
    offsets: &[u64],
    piece: impl Fn(RangeInclusive<usize>) -> P + Sync,
    side: impl FnOnce() -> T + Send,
) -> (T, Walk) {
    let n_keys = offsets.len() - 1;
    let n_post = offsets[n_keys];
    let threads = threads();
    if threads <= 1 || n_post < PARALLEL_MIN as u64 {
        let out = side();
        return (out, simd::run(piece(0..=n_keys)));
    }
    // Piece `i` is keys `bounds[i]..bounds[i + 1]`.
    let pieces = threads * 4;
    let mut bounds = vec![0];
    for piece in 1..pieces {
        let target = (u128::from(n_post) * piece as u128 / pieces as u128) as u64;
        let k = offsets.partition_point(|&o| o < target).min(n_keys);
        if k > bounds[bounds.len() - 1] {
            bounds.push(k);
        }
    }
    if bounds[bounds.len() - 1] < n_keys {
        bounds.push(n_keys);
    }
    let n = bounds.len() - 1;
    let side = Mutex::new(Some(side));
    let side_out = Mutex::new(None);
    let walks = slots::<Walk>(n);
    run_tasks(threads, n + 1, |task| {
        if task == 0 {
            let side = lock(&side).take().expect("task 0 is `side`");
            *lock(&side_out) = Some(side());
        } else {
            *lock(&walks[task - 1]) = Some(simd::run(piece(bounds[task - 1]..=bounds[task])));
        }
    });
    let out = side_out
        .into_inner()
        .unwrap_or_else(PoisonError::into_inner)
        .expect("task 0 ran `side`");
    let mut mults = Vec::with_capacity(n_keys);
    let mut ids: Ids = None;
    for walk in walks {
        let walk = walk
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner)
            .expect("every piece is taken");
        match walk {
            Ok((piece, piece_ids)) => {
                mults.extend_from_slice(&piece);
                ids = match (ids, piece_ids) {
                    (Some((lo, hi)), Some((a, b))) => Some((lo.min(a), hi.max(b))),
                    (a, b) => a.or(b),
                };
            }
            Err(e) => return (out, Err(e)),
        }
    }
    (out, Ok((mults, ids)))
}

/// The walk over every run of a segment being loaded: each run coded as
/// [`crate::codec::refs`] codes it, ending where the next begins, and sorted by
/// `(reference, time)` without duplicates. Returns each run's
/// multiplicity and the range of the references.
#[derive(Clone, Copy)]
struct CheckRuns<'a> {
    offsets: &'a [u64],
    /// As long as `offsets` for references coded as gaps; empty for
    /// packed ones, which start at their first posting times the width.
    ref_offsets: &'a [u64],
    refs: &'a Refs,
    times: &'a Packed,
}

const UNSORTED: StorageError = StorageError::Corrupt("a run is not sorted by (reference, time)");

impl Pass for CheckRuns<'_> {
    type Out = Result<(Vec<u8>, Ids), StorageError>;

    /// A posting is compared with the one before it as one word that
    /// orders as `(reference, time)` does; the references come from the
    /// checked decode of their run, the times one at a time.
    #[inline(always)]
    fn run<D: Decoder>(self, decoder: D) -> Self::Out {
        let mut mults = Vec::with_capacity(self.offsets.len().saturating_sub(1));
        let mut ids: Ids = None;
        let times = self.times.view();
        let bits_at = |k: usize| match self.refs.layout() {
            Layout::Packed(width) => self.offsets[k] * u64::from(width),
            Layout::Gaps => self.ref_offsets[k],
        };
        for (k, w) in self.offsets.windows(2).enumerate() {
            let (lo, hi) = (w[0] as usize, w[1] as usize);
            let bits = [bits_at(k), bits_at(k + 1)];
            let (mut mult, mut streak) = (0u32, 0u32);
            let (mut prev, mut first, mut sorted) = (None::<u64>, None, true);
            let mut i = lo;
            self.refs
                .run(bits[0], lo, hi - lo)
                .check(decoder, bits[1], |reference| {
                    let cur = u64::from(reference) << 32 | u64::from(times.get(i));
                    i += 1;
                    match prev {
                        Some(p) if cur <= p => sorted = false,
                        Some(p) if cur >> 32 == p >> 32 => streak = streak.saturating_add(1),
                        _ => streak = 1,
                    }
                    mult = mult.max(streak);
                    first.get_or_insert(reference);
                    prev = Some(cur);
                })
                .map_err(StorageError::Corrupt)?;
            if !sorted {
                return Err(UNSORTED);
            }
            mults.push(u8::try_from(mult).unwrap_or(u8::MAX));
            // Sorted, so the run's first reference is its smallest and its
            // last one its largest.
            let (Some(first), Some(last)) = (first, prev) else {
                return Err(StorageError::Corrupt("a run has no postings"));
            };
            let last = (last >> 32) as u32;
            ids = Some(ids.map_or((first, last), |(min, max)| (min.min(first), max.max(last))));
        }
        Ok((mults, ids))
    }
}

#[cfg_attr(docsrs, doc(cfg(feature = "std")))]
impl Segment {
    /// Write the segment as a snapshot (format in the module docs).
    ///
    /// # Errors
    ///
    /// Any error of the writer.
    pub fn write_to<W: Write>(&self, mut w: W) -> std::io::Result<()> {
        write_segment(self, &mut w)?;
        w.flush()
    }

    /// Read a snapshot written by [`Segment::write_to`], checking the
    /// checksum and that the arrays describe a valid segment: keys
    /// ascending, offsets consistent, each run sorted by
    /// `(reference, time)` without duplicates.
    ///
    /// # Errors
    ///
    /// [`StorageError`] on a read failure, a wrong magic or version, a
    /// checksum mismatch, or inconsistent arrays.
    pub fn read_from<R: Read>(mut r: R) -> Result<Segment, StorageError> {
        read_segment(&mut r, Check::Full).map(|(seg, _)| seg)
    }

    /// Read a snapshot as [`Segment::read_from`] does, without the checks
    /// that read every posting, under the terms of
    /// [`Catalog::read_from_trusted`].
    ///
    /// # Errors
    ///
    /// As [`Segment::read_from`], except checksum mismatches and unsorted
    /// runs, which go unnoticed.
    pub fn read_from_trusted<R: Read>(mut r: R) -> Result<Segment, StorageError> {
        read_segment(&mut r, Check::Trusted).map(|(seg, _)| seg)
    }
}

#[cfg_attr(docsrs, doc(cfg(feature = "std")))]
impl Catalog {
    /// Write the catalog as a snapshot: the id space, the liveness table
    /// and every segment as it stands, with the write buffer as one segment
    /// more (format in the module docs). Call [`Catalog::compact`] first
    /// to leave removed references' postings out.
    ///
    /// # Errors
    ///
    /// Any error of the writer.
    pub fn write_to<W: Write>(&self, mut w: W) -> std::io::Result<()> {
        let live = self.live_table();
        let buffered = self.buffered();
        let segments = || self.segments().chain(buffered.as_ref());
        let (n_refs, n_segments) = (live.len() as u64, segments().count() as u64);
        let base = self.removals().next().unwrap_or_default();
        let fields = (coding_flags(self.ref_coding()), base.0);
        write_header(&mut w, CATALOG_MAGIC, fields, n_refs, n_segments)?;
        let mut ck = checksum_of(fields, n_refs, n_segments);
        let bitmap = live_bitmap(live);
        for &b in &bitmap {
            ck.word(u64::from(b));
        }
        w.write_all(&bitmap)?;
        write_pad(&mut w, CATALOG_HEADER + bitmap.len())?;
        w.write_all(&ck.finish().to_le_bytes())?;
        for seg in segments() {
            write_segment(seg, &mut w)?;
        }
        w.flush()
    }

    /// Read a snapshot written by [`Catalog::write_to`]. Ids, liveness and
    /// segments come back as written, so the next [`Catalog::add`] returns
    /// the id it would have returned before the round trip.
    ///
    /// # Errors
    ///
    /// [`StorageError`] on a read failure, a wrong magic or version, a
    /// checksum mismatch, or a segment that references an id outside the
    /// id space.
    pub fn read_from<R: Read>(mut r: R) -> Result<Catalog, StorageError> {
        read_catalog(&mut r, Check::Full)
    }

    /// Read a snapshot as [`Catalog::read_from`] does, without the checks
    /// that read every posting: the segments' checksums, and the order of
    /// each run. For a file this process or a pipeline it trusts wrote and
    /// has checked once, when the time to load it matters, as on a
    /// restart.
    ///
    /// The headers, the sizes, the keys, the offsets, the stored
    /// multiplicities and reference ranges and the id space are still
    /// checked, but no posting is read: the search takes each run's
    /// multiplicity from the file. A file damaged since it was checked can
    /// load without an error; searches and changes on it then return wrong
    /// candidates or panic, but do nothing undefined.
    ///
    /// # Errors
    ///
    /// As [`Catalog::read_from`], except checksum mismatches in the
    /// segments and unsorted runs, which go unnoticed.
    pub fn read_from_trusted<R: Read>(mut r: R) -> Result<Catalog, StorageError> {
        read_catalog(&mut r, Check::Trusted)
    }
}

fn read_catalog<R: Read>(r: &mut R, check: Check) -> Result<Catalog, StorageError> {
    let (live, n_segments, _, coding, base) = read_catalog_head(r)?;
    let mut segments = Vec::with_capacity(n_segments);
    for _ in 0..n_segments {
        let (seg, ids) = read_segment(r, check)?;
        check_id_space(ids, live.len())?;
        segments.push((seg, ids));
    }
    Ok(Catalog::from_parts(segments, live, coding, base))
}

/// The flags, of a catalog snapshot and of a manifest, that record `coding`
/// (bit 0: references coded as gaps).
pub(crate) fn coding_flags(coding: RefCoding) -> u32 {
    match coding {
        RefCoding::Packed => 0,
        RefCoding::Gaps => 1,
    }
}

/// The coding such flags name; a flag this version does not know is refused.
pub(crate) fn coding_of_flags(flags: u32) -> Result<RefCoding, StorageError> {
    match flags {
        0 => Ok(RefCoding::Packed),
        1 => Ok(RefCoding::Gaps),
        _ => Err(StorageError::Corrupt("a flag this version does not know")),
    }
}

/// The liveness bitmap of a catalog: one bit per id, LSB first.
pub(crate) fn live_bitmap(live: &[bool]) -> Vec<u8> {
    let mut bitmap = vec![0u8; live.len().div_ceil(8)];
    for (i, &l) in live.iter().enumerate() {
        if l {
            bitmap[i / 8] |= 1 << (i % 8);
        }
    }
    bitmap
}

/// The liveness of `n` ids from `bitmap`.
pub(crate) fn live_of_bitmap(bitmap: &[u8], n: usize) -> Vec<bool> {
    (0..n)
        .map(|i| bitmap[i / 8] & (1 << (i % 8)) != 0)
        .collect()
}

/// What a catalog snapshot's header holds: the live table, the segment
/// count, the bytes consumed (where the first segment starts), how the
/// catalog stores references, and what it records of the largest
/// segment's removals.
type CatalogHead = (Vec<bool>, usize, usize, RefCoding, Removals);

fn read_catalog_head<R: Read>(r: &mut R) -> Result<CatalogHead, StorageError> {
    let (fields, n_refs, n_segments) = read_header(r, CATALOG_MAGIC)?;
    let coding = coding_of_flags(fields.0)?;
    if n_refs > u64::from(u32::MAX) {
        return Err(StorageError::Corrupt("id space exceeds u32"));
    }
    if n_segments > MAX_SEGMENTS {
        return Err(StorageError::Corrupt("implausible segment count"));
    }
    let mut ck = checksum_of(fields, n_refs, n_segments);
    let n_refs = to_usize(n_refs)?;
    let bitmap = read_u8s(r, n_refs.div_ceil(8))?;
    for &b in &bitmap {
        ck.word(u64::from(b));
    }
    let end = read_pad(r, (CATALOG_HEADER + bitmap.len()) as u64)?;
    if !sums_match(&read_u64(r)?, &ck.finish()) {
        return Err(StorageError::Checksum);
    }
    let live = live_of_bitmap(&bitmap, n_refs);
    Ok((
        live,
        n_segments as usize,
        end as usize + 8,
        coding,
        Removals(fields.1),
    ))
}

#[cfg(feature = "mmap")]
mod mapped {
    use std::path::Path;
    use std::sync::Arc;

    use memmap2::Mmap;

    use super::{
        Check, Head, Ids, Index, SegmentShape, check_id_space, check_segment, finish_segment,
        packed_sum, read_catalog_head, read_footer, read_index, read_pad, segment_counts,
    };
    use crate::codec::packed::Packed;
    use crate::codec::refs::Refs;
    use crate::{Catalog, Segment, StorageError};

    /// Map `path` read-only, with its pages faulted in unless `populate`
    /// is false.
    #[expect(
        unsafe_code,
        reason = "mapping a file is the one operation the crate cannot do safely"
    )]
    fn map_file(path: &Path, populate: bool) -> Result<Arc<Mmap>, StorageError> {
        let file = std::fs::File::open(path)?;
        let mut options = memmap2::MmapOptions::new();
        if populate {
            options.populate();
        }
        // SAFETY: a read-only mapping that this crate never writes through.
        // The contract on `map_from` is that nothing modifies or truncates
        // the file while the mapping lives; that is the one condition
        // `memmap2` cannot enforce.
        let map = unsafe { options.map(&file)? };
        Ok(Arc::new(map))
    }

    /// Wrap the packed array whose data starts at `start` (where `r` also
    /// stands) and move `r` past it.
    fn map_packed(
        map: &Arc<Mmap>,
        start: usize,
        n: usize,
        bits: u32,
        lazy: bool,
        r: &mut &[u8],
    ) -> Result<Packed, StorageError> {
        if bits > u32::BITS {
            return Err(StorageError::Corrupt("a width exceeds 32 bits"));
        }
        let packed =
            Packed::mapped(Arc::clone(map), start, n, bits, lazy).ok_or(StorageError::Truncated)?;
        *r = r
            .get(packed.data().len()..)
            .ok_or(StorageError::Truncated)?;
        Ok(packed)
    }

    /// A segment snapshot at some position of a mapping, read and not
    /// checked: the keys, offsets and multiplicities are copied, and the
    /// packed arrays are left in the mapping.
    struct Parsed {
        head: Head,
        index: Index,
        refs: Refs,
        times: Packed,
        /// The checksums of the two packed arrays, as the file stores them.
        stored: (u64, u64),
        /// The position after the snapshot.
        end: usize,
    }

    /// Read the segment snapshot at `pos` in `map`, which `lazy` says was
    /// made without its pages faulted in.
    fn parse_at(map: &Arc<Mmap>, pos: usize, lazy: bool) -> Result<Parsed, StorageError> {
        let mut r: &[u8] = map.get(pos..).ok_or(StorageError::Truncated)?;
        let head = Head::read(&mut r)?;
        let (n_keys, n_post, (ref_len, ref_width)) = segment_counts(&head)?;
        let at = |r: &[u8]| map.len() - r.len();
        let times = map_packed(map, at(r), n_post, head.time_bits, lazy, &mut r)?;
        read_pad(&mut r, times.data().len() as u64)?;
        let refs = map_packed(map, at(r), ref_len, ref_width, lazy, &mut r)?;
        read_pad(&mut r, refs.data().len() as u64)?;
        let index = read_index(&mut r, n_keys, head.refs)?;
        let stored = read_footer(&mut r, &head, &index)?;
        let refs = Refs::new(refs, head.refs);
        Ok(Parsed {
            head,
            index,
            refs,
            times,
            stored,
            end: at(r),
        })
    }

    /// The check of the two packed arrays against their stored sums, for
    /// `check`. The arrays are nearly all of the bytes: they are summed on
    /// a core of their own while the runs are checked.
    fn summing(stored: (u64, u64), check: Check) -> impl FnOnce(&Refs, &Packed) -> bool + Send {
        move |refs, times| {
            check == Check::Trusted
                || super::sums_match(
                    &stored,
                    &(packed_sum(times.data()), packed_sum(refs.data())),
                )
        }
    }

    /// The segment snapshot at `pos` in `map`: keys, offsets and
    /// multiplicities copied, the packed arrays left in the mapping, which
    /// `lazy` says was made without its pages faulted in. Returns the
    /// segment, the range of its references, and the position after it.
    fn read_segment_at(
        map: &Arc<Mmap>,
        pos: usize,
        check: Check,
        lazy: bool,
    ) -> Result<(Segment, Ids, usize), StorageError> {
        let Parsed {
            head,
            index,
            refs,
            times,
            stored,
            end,
        } = parse_at(map, pos, lazy)?;
        let (seg, ids) =
            finish_segment(&head, index, (refs, times), check, summing(stored, check))?;
        Ok((seg, ids, end))
    }

    /// Check the segment file at `path` in full, as [`segment_with`] does
    /// for a full load, without building the segment: no directory is made
    /// and no array is kept, which is what a check of a large file wants.
    pub(super) fn shape(path: &Path) -> Result<SegmentShape, StorageError> {
        let map = map_file(path, false)?;
        let Parsed {
            head,
            index,
            refs,
            times,
            stored,
            end,
        } = parse_at(&map, 0, true)?;
        at_end(&map, end)?;
        let ids = check_segment(
            &head,
            &index,
            (&refs, &times),
            Check::Full,
            summing(stored, Check::Full),
        )?;
        Ok(SegmentShape {
            hashes: index.keys.len() as u64,
            postings: times.len() as u64,
            ids,
        })
    }

    pub(super) fn catalog(path: &Path, check: Check) -> Result<Catalog, StorageError> {
        let map = map_file(path, true)?;
        let mut head: &[u8] = &map;
        let (live, n_segments, mut pos, coding, base) = read_catalog_head(&mut head)?;
        let mut segments = Vec::with_capacity(n_segments);
        for _ in 0..n_segments {
            let (seg, ids, next) = read_segment_at(&map, pos, check, false)?;
            check_id_space(ids, live.len())?;
            segments.push((seg, ids));
            pos = next;
        }
        at_end(&map, pos)?;
        Ok(Catalog::from_parts(segments, live, coding, base))
    }

    /// A file is one snapshot and nothing after it: a shorter snapshot
    /// written over a longer file without cutting it, or a file someone
    /// appended to, is refused rather than read as its first part.
    fn at_end(map: &Mmap, end: usize) -> Result<(), StorageError> {
        if end == map.len() {
            Ok(())
        } else {
            Err(StorageError::Corrupt("bytes after the end of the snapshot"))
        }
    }

    pub(super) fn segment_with(
        path: &Path,
        check: Check,
        populate: bool,
    ) -> Result<(Segment, Ids), StorageError> {
        let map = map_file(path, populate)?;
        let (seg, ids, end) = read_segment_at(&map, 0, check, !populate)?;
        at_end(&map, end)?;
        Ok((seg, ids))
    }
}

#[cfg(feature = "mmap")]
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
impl Catalog {
    /// Map a snapshot written by [`Catalog::write_to`] instead of reading
    /// it. The keys and directories are built in memory; the packed
    /// postings stay in the file's pages, shared with every other process
    /// that maps the same file and reclaimable by the kernel without a
    /// write. On Linux and Android the pages are faulted in before this
    /// returns, where the kernel maps them populated (`MAP_POPULATE`);
    /// elsewhere they arrive as the checks reach them. The checksums and
    /// structural checks of [`Catalog::read_from`] run in full either way.
    /// [`Catalog::heap_bytes`] then counts the in-memory part only.
    ///
    /// The file must not be modified or truncated while this catalog, any
    /// clone of it, or any catalog that still shares a segment with it is
    /// alive: a write through another handle is undefined behaviour for
    /// the mapping. Write a new snapshot to a fresh name and rename it
    /// over the old one.
    ///
    /// # Errors
    ///
    /// As [`Catalog::read_from`], plus any error opening or mapping the
    /// file.
    pub fn map_from(path: impl AsRef<std::path::Path>) -> Result<Catalog, StorageError> {
        mapped::catalog(path.as_ref(), Check::Full)
    }

    /// Map a snapshot as [`Catalog::map_from`] does, without the checks
    /// that read every posting, under the terms of
    /// [`Catalog::read_from_trusted`].
    ///
    /// The pages are still faulted in before this returns where
    /// `map_from` faults them in (Linux and Android): the file is read
    /// once, and no search waits for the disk afterwards.
    /// [`Catalog::map_dir_trusted`] maps a catalog directory without
    /// that, and only the pages a search touches arrive.
    ///
    /// # Errors
    ///
    /// As [`Catalog::map_from`], except checksum mismatches in the
    /// segments and unsorted runs, which go unnoticed.
    pub fn map_from_trusted(path: impl AsRef<std::path::Path>) -> Result<Catalog, StorageError> {
        mapped::catalog(path.as_ref(), Check::Trusted)
    }
}

#[cfg(feature = "mmap")]
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
impl Segment {
    /// Map a snapshot written by [`Segment::write_to`] instead of reading
    /// it, under the same contract as [`Catalog::map_from`].
    ///
    /// # Errors
    ///
    /// As [`Segment::read_from`], plus any error opening or mapping the
    /// file.
    pub fn map_from(path: impl AsRef<std::path::Path>) -> Result<Segment, StorageError> {
        mapped::segment_with(path.as_ref(), Check::Full, true).map(|(seg, _)| seg)
    }

    /// Map a snapshot as [`Segment::map_from`] does, without the checks
    /// that read every posting, under the terms of
    /// [`Catalog::read_from_trusted`]. The pages are faulted in as
    /// [`Catalog::map_from_trusted`] faults them in.
    ///
    /// # Errors
    ///
    /// As [`Segment::map_from`], except checksum mismatches and unsorted
    /// runs, which go unnoticed.
    pub fn map_from_trusted(path: impl AsRef<std::path::Path>) -> Result<Segment, StorageError> {
        mapped::segment_with(path.as_ref(), Check::Trusted, true).map(|(seg, _)| seg)
    }
}

/// What a segment file holds, as a manifest entry declares it.
#[cfg(feature = "mmap")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SegmentShape {
    pub(crate) hashes: u64,
    pub(crate) postings: u64,
    /// The range of the references, `None` without postings.
    pub(crate) ids: Ids,
}

#[cfg(feature = "mmap")]
impl SegmentShape {
    /// What `segment` holds, with the range of its references `ids`.
    pub(crate) fn of(segment: &Segment, ids: Ids) -> Self {
        Self {
            hashes: segment.hash_count() as u64,
            postings: segment.len() as u64,
            ids,
        }
    }
}

/// Check the segment snapshot at `path` in full, as `map_segment` does for
/// a full map, and say what it holds. Nothing is kept: the file is read
/// through a mapping that is dropped on return.
#[cfg(feature = "mmap")]
pub(crate) fn check_segment_file(path: &std::path::Path) -> Result<SegmentShape, StorageError> {
    mapped::shape(path)
}

/// Map the segment snapshot at `path`, its pages not faulted in. A trusted
/// map takes the stored multiplicities and range.
#[cfg(feature = "mmap")]
pub(crate) fn map_segment(
    path: &std::path::Path,
    trusted: bool,
) -> Result<(Segment, Option<(u32, u32)>), StorageError> {
    let check = if trusted { Check::Trusted } else { Check::Full };
    mapped::segment_with(path, check, false)
}

#[cfg(test)]
mod tests;
