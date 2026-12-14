//! Merges that write straight into a snapshot file (`std`).
//!
//! [`merge_to_file`] joins segments the way [`Segment::merge_all`] does and
//! writes the result as a segment snapshot (see [`crate::storage::snapshot`])
//! without ever holding the result in memory. The merge is cut into pieces
//! by hash, as the merge on every core cuts it ([`Plan`]), and each piece
//! is appended to the file in piece order as soon as the pieces before it
//! are. The bytes are the ones [`Segment::write_to`] writes for the merged
//! segment.
//!
//! One pass is enough because of how a snapshot is laid out: the two
//! arrays of postings come first, each with a checksum of its own, and
//! everything that is known only at the end (the counts in the header, the
//! keys, the offsets, the multiplicities) is small and written last. The
//! times are appended right behind the header through one handle and the
//! coded references through another, which starts where the references of
//! a merge that drops nothing belong: the times are packed at one width,
//! so theirs is known in advance, and the references, whose coding has no
//! size until it is done, come last and grow as far as they need. Most
//! merges drop nothing; when one did (removed references, repeated
//! postings), the references are moved down to where the times ended,
//! which is the one part of the file written twice.
//!
//! A piece rarely ends on a whole byte, so the byte two pieces share is
//! put together in memory as the pieces arrive and every other byte has a
//! single writer.
//!
//! Memory is bounded by what a piece is worth and by what the result holds
//! per distinct hash (its key, the start of its run and its multiplicity,
//! 13 bytes, and the start of its references when they are coded as gaps,
//! 21), never by the posting count. A piece holds at most [`PIECE`]
//! postings of input, and no piece is started while it is
//! more than [`WINDOW`] times the thread count ahead of the one the file
//! waits for, so pieces that merge early cannot pile up.

use alloc::vec::Vec;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::{Condvar, Mutex, PoisonError};

use super::parallel::Plan;
use super::{
    MAX_POSTINGS, Parts, Segment, copied_ids, keys, layout_of, postings, time_bits, union_ids,
};
use crate::codec::packed::Packed;
use crate::codec::refs::{Layout, RefCoding};
use crate::storage::snapshot::{
    ByteSum, HEADER, Head, index_sum, pad_len, stored_ref_offsets, write_index,
};
use crate::util::par::{lock, run_tasks, slots};

/// Postings of input a piece holds at most: a piece in flight is tens of
/// megabytes however large the merge is.
const PIECE: usize = 1 << 22;

/// Pieces a thread may start beyond the one the file waits for, as a
/// multiple of the thread count.
const WINDOW: usize = 2;

/// Bytes gathered in a buffer before they go to a handle.
const BUFFER: usize = 1 << 18;

/// Bytes moved per read when the times are moved down.
const MOVE: usize = 1 << 20;

/// What a merge wrote.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Written {
    /// Smallest and largest reference, or `None` when every posting was
    /// dropped and the file holds an empty segment.
    pub(crate) ids: Option<(u32, u32)>,
    /// The most pieces merged and not yet in the file at one time: what a
    /// test holds against the window.
    #[cfg_attr(not(test), expect(dead_code))]
    pub(crate) held: usize,
}

/// How a merge to a file runs: the threads, the size of a piece, and a
/// limit on the bytes a handle takes before a write fails, which the tests
/// use to reach the error paths.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Settings {
    /// Threads the pieces merge on, or 0 for what [`crate::util::par::threads`]
    /// says when the merge starts, so that a cap set after a store opened
    /// still holds for its merges.
    pub(crate) threads: usize,
    /// Postings of input a piece holds at most.
    pub(crate) piece: usize,
    /// Bytes a handle writes before it fails, or `None` to write.
    pub(crate) fail_after: Option<u64>,
    /// Sync the file before the merge returns. A file that is merged again
    /// and deleted, as a bulk build's intermediate files are, needs no
    /// sync: only the one a manifest will name must be durable.
    pub(crate) sync: bool,
    /// Sync the file's data each time a handle has written this many bytes
    /// since its last sync, or `None` to leave it to the kernel. A merge
    /// that writes gigabytes otherwise leaves them all dirty in the page
    /// cache, and once the kernel throttles writers to flush them, every
    /// other writer to the disk waits too, a write-ahead log's appends
    /// among them; synced as it goes, the merge waits for its own writes
    /// and no one else does. For a merge on a thread of its own.
    pub(crate) sync_every: Option<u64>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            threads: 0,
            piece: PIECE,
            fail_after: None,
            sync: true,
            sync_every: None,
        }
    }
}

/// Merge `sides` as [`Segment::merge_all`] does, the references stored as
/// `coding` says, and write the result to `path` as a segment snapshot,
/// holding no array of the result in memory.
///
/// The file is removed again if anything fails, so a caller never finds a
/// half-written snapshot where it asked for one. `settings` says how the
/// merge runs; [`Settings::default`] is the threads of the machine and the
/// default piece size.
///
/// # Errors
///
/// Any error of creating, writing or syncing the file, and an error rather
/// than the panic [`Segment::merge_all`] raises when the result would hold
/// 2<sup>40</sup> postings.
pub(crate) fn merge_to_file<F: Fn(u32) -> bool + Sync>(
    sides: &[(&Segment, Option<&F>)],
    path: &Path,
    coding: RefCoding,
    settings: Settings,
) -> std::io::Result<Written> {
    // The result holds at most the postings of its sources.
    let most = postings(sides);
    let pieces = most.div_ceil(settings.piece.max(1)).max(1);
    let layout = layout_of(sides, coding);
    let plan = Plan::new(sides, pieces, layout);
    let guard = RemoveOnFailure::new(path);
    // Runs of a source without a `keep` are copied unread; every posting of
    // such a source is in the merge, and so its range.
    let copied = copied_ids(sides);
    let written = write_pieces(
        &plan,
        path,
        (time_bits(sides), layout, copied),
        (most, keys(sides)),
        settings,
    )?;
    guard.keep();
    Ok(written)
}

/// Where the section after a packed array of `n` values of `bits` starts,
/// when the array starts at `at`.
fn after_packed(at: u64, n: usize, bits: u32) -> u64 {
    (at + Packed::data_len(n, bits) as u64).next_multiple_of(8)
}

/// A path written here, removed again unless the merge finished.
struct RemoveOnFailure<'a> {
    path: &'a Path,
    keep: bool,
}

impl<'a> RemoveOnFailure<'a> {
    fn new(path: &'a Path) -> Self {
        Self { path, keep: false }
    }

    fn keep(mut self) {
        self.keep = true;
    }
}

impl Drop for RemoveOnFailure<'_> {
    fn drop(&mut self) {
        if !self.keep {
            let _ = std::fs::remove_file(self.path);
        }
    }
}

/// Merge every piece and append it to the file in piece order, then write
/// what only the whole merge knows: the keys, the offsets, the
/// multiplicities, the checksums and the header. `copied` is the range of
/// the sources whose runs the pieces may copy unread.
fn write_pieces<F: Fn(u32) -> bool + Sync>(
    plan: &Plan<'_, F>,
    path: &Path,
    (time_bits, layout, copied): (u32, Layout, Option<(u32, u32)>),
    (most, most_keys): (usize, usize),
    settings: Settings,
) -> std::io::Result<Written> {
    let mut head = Handle::create(path, settings.fail_after)?.syncing(settings.sync_every);
    // Each array is written through a handle of its own, so that both are
    // appended in piece order at once. The references start where they
    // belong if no posting is dropped.
    let times_at = HEADER as u64;
    let room = after_packed(times_at, most, time_bits);
    let times = Handle::open_at(path, times_at, settings.fail_after)?.syncing(settings.sync_every);
    let refs = Handle::open_at(path, room, settings.fail_after)?.syncing(settings.sync_every);
    let writer = Writer {
        next: 0,
        postings: 0,
        ref_bits: 0,
        // The sources' keys bound the result's: the arrays are reserved
        // once instead of doubling as the pieces arrive, and pages of the
        // bound the merge does not fill are never taken.
        keys: Vec::with_capacity(most_keys),
        starts: Vec::with_capacity(most_keys.saturating_add(1)),
        ref_starts: match layout {
            Layout::Packed(_) => Vec::new(),
            Layout::Gaps => Vec::with_capacity(most_keys.saturating_add(1)),
        },
        mults: Vec::with_capacity(most_keys),
        ids: copied,
        refs: Sink::new(refs),
        times: Sink::new(times),
        held: 0,
        high: 0,
        stop: false,
    };
    let gate = Gate {
        wake: Condvar::new(),
        writer: Mutex::new(writer),
    };
    write_in_pieces(plan, &gate, settings)?;
    let Writer {
        mut starts,
        mut ref_starts,
        keys,
        mults,
        ids,
        refs,
        times,
        postings,
        ref_bits,
        high,
        ..
    } = gate
        .writer
        .into_inner()
        .unwrap_or_else(PoisonError::into_inner);
    if postings >= MAX_POSTINGS {
        return Err(std::io::Error::other(
            "the merged segment holds 2^40 postings or more",
        ));
    }
    // No more than the sources hold, which are in this address space.
    let n = usize::try_from(postings).unwrap_or(most);
    let ref_len = usize::try_from(ref_bits)
        .map_err(|_| std::io::Error::other("the references exceed the address space"))?;
    // The last start is where the postings end, which closes the offsets,
    // and likewise for the references.
    starts.push(postings);
    if layout == Layout::Gaps {
        ref_starts.push(ref_bits);
    }
    let times_sum = times.finish()?;
    let refs_sum = refs.finish()?;
    let refs_at = after_packed(times_at, n, time_bits);
    let index_at = after_packed(refs_at, ref_len, 1);
    if refs_at != room {
        head.move_down(room, refs_at, index_at - refs_at)?;
    }
    head.seek_to(index_at)?;
    let stored = stored_ref_offsets(layout, &ref_starts);
    write_index(&mut head, &keys, (&starts, stored), &mults)?;
    let header = Head {
        time_bits,
        refs: layout,
        keys: keys.len() as u64,
        postings,
        range: ids.unwrap_or((0, 0)),
        ref_bits,
    };
    let index = index_sum(&keys, (&starts, stored), &mults);
    head.put(&header.footer([times_sum, refs_sum, index]))?;
    // References that moved down left their old bytes past the end.
    head.end_here()?;
    head.seek_to(0)?;
    head.put(&header.bytes())?;
    head.flush()?;
    if settings.sync {
        head.sync()?;
    }
    Ok(Written { ids, held: high })
}

/// The file as the pieces are written into it, and how many of them are
/// merged but not yet written.
struct Writer {
    /// The next piece to write.
    next: usize,
    /// Postings and bits of references written so far.
    postings: u64,
    ref_bits: u64,
    keys: Vec<u32>,
    /// Where each key's run starts, counted from the file's first posting.
    starts: Vec<u64>,
    /// Where each key's coded references start, counted from the first,
    /// when they are coded as gaps; empty for packed references.
    ref_starts: Vec<u64>,
    mults: Vec<u8>,
    /// The range of the references written so far.
    ids: Option<(u32, u32)>,
    refs: Sink,
    times: Sink,
    /// Pieces merged but not yet written.
    held: usize,
    /// The most pieces held at one time.
    high: usize,
    /// Set once a write has failed: no other piece is merged.
    stop: bool,
}

impl Writer {
    /// Append one merged piece after the pieces before it.
    fn place(&mut self, parts: &Parts) -> std::io::Result<()> {
        self.keys.extend_from_slice(&parts.keys);
        self.starts
            .extend(parts.starts.iter().map(|&start| start + self.postings));
        self.ref_starts
            .extend(parts.ref_starts.iter().map(|&at| at + self.ref_bits));
        self.mults.extend_from_slice(&parts.mults);
        self.ids = union_ids(self.ids, parts.ids);
        self.times.append(&parts.times)?;
        self.refs.append(&parts.refs)?;
        self.postings += parts.times.len() as u64;
        self.ref_bits += parts.refs.bit_len();
        self.next += 1;
        Ok(())
    }
}

/// The writer and the threads waiting for room ahead of it.
struct Gate {
    writer: Mutex<Writer>,
    wake: Condvar,
}

/// Merge the pieces a thread at a time and write them in order, never
/// starting one more than [`WINDOW`] times the thread count ahead of the
/// one the file waits for (see the module docs).
fn write_in_pieces<F: Fn(u32) -> bool + Sync>(
    plan: &Plan<'_, F>,
    gate: &Gate,
    settings: Settings,
) -> std::io::Result<()> {
    let threads = match settings.threads {
        0 => crate::util::par::threads(),
        n => n,
    };
    let window = WINDOW * threads;
    let failure: Mutex<Option<std::io::Error>> = Mutex::new(None);
    let merged = slots::<Parts>(plan.pieces);
    plan.deal(threads);
    run_tasks(threads, plan.pieces, |piece| {
        let _stop = StopOnUnwind(gate);
        // Wait for the piece to come within the window; the piece the file
        // waits for is always within it, so a thread holding a piece always
        // makes progress.
        {
            let mut w = lock(&gate.writer);
            while !w.stop && piece >= w.next + window {
                w = gate.wake.wait(w).unwrap_or_else(PoisonError::into_inner);
            }
            if w.stop {
                return;
            }
        }
        let parts = plan.merge(piece);
        {
            // The piece is published under the writer's lock, so that the
            // count of pieces held moves with it: the thread that writes
            // it takes it and gives the count back.
            let mut w = lock(&gate.writer);
            w.held += 1;
            w.high = w.high.max(w.held);
            *lock(&merged[piece]) = Some(parts);
        }
        // Write every piece that is next in line: this one, or the ones
        // before it that finished first.
        loop {
            let mut w = lock(&gate.writer);
            if w.stop {
                return;
            }
            let Some(piece) = merged.get(w.next).and_then(|slot| lock(slot).take()) else {
                return;
            };
            let placed = w.place(&piece);
            w.held -= 1;
            gate.wake.notify_all();
            if let Err(e) = placed {
                w.stop = true;
                *lock(&failure) = Some(e);
                gate.wake.notify_all();
                return;
            }
        }
    });
    if let Some(e) = failure.into_inner().unwrap_or_else(PoisonError::into_inner) {
        return Err(e);
    }
    let w = lock(&gate.writer);
    if w.next != plan.pieces || w.held != 0 {
        return Err(std::io::Error::other("a piece of the merge is missing"));
    }
    Ok(())
}

/// Stops the merge when the thread of a piece unwinds, and wakes the
/// threads waiting for room: the piece it held never reaches the file, so
/// they would otherwise wait for it forever and the merge would never
/// return to propagate the panic.
struct StopOnUnwind<'a>(&'a Gate);

impl Drop for StopOnUnwind<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            lock(&self.0.writer).stop = true;
            self.0.wake.notify_all();
        }
    }
}

/// A handle on the file being written, buffered, with a byte count a test
/// can make fail.
struct Handle {
    out: BufWriter<File>,
    /// Bytes put through this handle.
    written: u64,
    /// Bytes after which a write fails, or `None` to write.
    fail_after: Option<u64>,
    /// Bytes between two syncs of the file's data, or `None` for none.
    sync_every: Option<u64>,
    /// Bytes put since the last of them.
    unsynced: u64,
}

impl Handle {
    /// Create `path`, or empty it, for writing and for reading back what
    /// was written.
    fn create(path: &Path, fail_after: Option<u64>) -> std::io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        Ok(Self::wrap(file, fail_after))
    }

    /// A handle on `path` positioned at byte `at`.
    fn open_at(path: &Path, at: u64, fail_after: Option<u64>) -> std::io::Result<Self> {
        let mut file = OpenOptions::new().write(true).open(path)?;
        file.seek(SeekFrom::Start(at))?;
        Ok(Self::wrap(file, fail_after))
    }

    fn wrap(file: File, fail_after: Option<u64>) -> Self {
        Self {
            out: BufWriter::with_capacity(BUFFER, file),
            written: 0,
            fail_after,
            sync_every: None,
            unsynced: 0,
        }
    }

    /// The same handle, syncing the file's data every `every` bytes it
    /// writes.
    fn syncing(self, every: Option<u64>) -> Self {
        Self {
            sync_every: every,
            ..self
        }
    }

    fn put(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.written += bytes.len() as u64;
        if self.fail_after.is_some_and(|limit| self.written > limit) {
            return Err(std::io::Error::other("the merge to a file failed a write"));
        }
        self.out.write_all(bytes)?;
        if let Some(every) = self.sync_every {
            self.unsynced += bytes.len() as u64;
            if self.unsynced >= every {
                self.unsynced = 0;
                self.out.flush()?;
                self.out.get_ref().sync_data()?;
            }
        }
        Ok(())
    }

    fn seek_to(&mut self, at: u64) -> std::io::Result<()> {
        self.out.seek(SeekFrom::Start(at))?;
        Ok(())
    }

    /// Move the `len` bytes at `from` down to `to`, a block at a time from
    /// the front, so that a block is read before anything is written over
    /// it.
    fn move_down(&mut self, from: u64, to: u64, len: u64) -> std::io::Result<()> {
        debug_assert!(to < from, "bytes move towards the start of the file");
        self.out.flush()?;
        let mut buf = alloc::vec![0u8; MOVE.min(usize::try_from(len).unwrap_or(MOVE))];
        let mut done = 0;
        while done < len {
            let n = (len - done).min(buf.len() as u64) as usize;
            let file = self.out.get_mut();
            file.seek(SeekFrom::Start(from + done))?;
            file.read_exact(&mut buf[..n])?;
            file.seek(SeekFrom::Start(to + done))?;
            self.put(&buf[..n])?;
            self.out.flush()?;
            done += n as u64;
        }
        Ok(())
    }

    /// End the file where this handle stands.
    fn end_here(&mut self) -> std::io::Result<()> {
        let at = self.out.stream_position()?;
        self.out.get_ref().set_len(at)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.out.flush()
    }

    fn sync(&mut self) -> std::io::Result<()> {
        self.out.get_ref().sync_all()
    }
}

impl Write for Handle {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.put(bytes)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Self::flush(self)
    }
}

/// One packed array's section: the values appended so far, the bits
/// already placed in the byte at bit `at` on (its low `at % 8` of them),
/// and the checksum of the bytes written.
struct Sink {
    out: Handle,
    sum: ByteSum,
    /// Bits appended so far.
    at: u64,
    /// The placed bits of the byte `at` falls in, below `at % 8`.
    pending: u8,
    /// Bytes gathered between writes.
    buf: Vec<u8>,
}

impl Sink {
    fn new(out: Handle) -> Self {
        Self {
            out,
            sum: ByteSum::new(),
            at: 0,
            pending: 0,
            buf: Vec::new(),
        }
    }

    /// Write `bytes` of the array and sum them.
    fn put(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.sum.feed(bytes);
        self.out.put(bytes)
    }

    /// Append `piece`'s values after the values appended so far.
    fn append(&mut self, piece: &Packed) -> std::io::Result<()> {
        let total = piece.bit_len();
        if total == 0 {
            return Ok(());
        }
        let phase = self.at % 8;
        let mut from = 0;
        if phase != 0 {
            // The piece's first bits finish the byte the piece before it
            // ended in.
            let k = (8 - phase).min(total);
            self.pending |= (piece.bits_at(0, k as u32) << phase) as u8;
            if phase + k == 8 {
                self.put(&[self.pending])?;
                self.pending = 0;
            }
            from = k;
        }
        // From there the piece's bits start a byte of the file, so the
        // whole bytes among them are copied as they are.
        let own = (total - from) / 8;
        // Every byte of a block is written by the copy, so the buffer is
        // sized once and never cleared.
        let mut buf = core::mem::take(&mut self.buf);
        buf.resize(BUFFER, 0);
        let mut done = 0;
        while done < own {
            let n = (own - done).min(BUFFER as u64) as usize;
            piece.copy_bits_into(&mut buf[..n], from + 8 * done);
            self.put(&buf[..n])?;
            done += n as u64;
        }
        let rest = (total - from) % 8;
        if rest > 0 {
            // The piece's last bits start the next shared byte.
            self.pending = piece.bits_at(total - rest, rest as u32) as u8;
        }
        self.at += total;
        self.buf = buf;
        Ok(())
    }

    /// Write what is left of the array, pad its section to 8 bytes and
    /// return the checksum of the array.
    fn finish(mut self) -> std::io::Result<u64> {
        if !self.at.is_multiple_of(8) {
            let last = self.pending;
            self.put(&[last])?;
        }
        // Zero bytes sum as the zeros a last word is padded with.
        let pad = pad_len(self.at.div_ceil(8));
        self.put(&[0u8; 8][..pad])?;
        self.out.flush()?;
        Ok(self.sum.finish())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Posting;

    use crate::util::test_util::TempDir;

    use crate::util::test_util::Rng;

    /// `rows` postings over `hashes` hashes and `refs` references.
    fn segment(rng: &mut Rng, rows: usize, hashes: u64, refs: u32, max_time: u64) -> Segment {
        Segment::from_postings(
            (0..rows)
                .map(|_| {
                    Posting::new(
                        (rng.below(hashes) as u32).wrapping_mul(2_654_435_761),
                        rng.below(u64::from(refs)) as u32,
                        rng.below(max_time) as u32,
                    )
                })
                .collect(),
        )
    }

    type Keep<'a> = &'a (dyn Fn(u32) -> bool + Sync);

    /// What `Segment::merge_all` gives, written by `Segment::write_to`:
    /// the bytes every merge to a file must match.
    fn expected<F: Fn(u32) -> bool + Sync>(
        sides: &[(&Segment, Option<&F>)],
        coding: RefCoding,
    ) -> (Vec<u8>, Segment) {
        let merged = Segment::merge_all(sides, coding);
        let mut bytes = Vec::new();
        merged.write_to(&mut bytes).expect("writing to memory");
        (bytes, merged)
    }

    /// Merge to a file, references packed and coded as gaps, and check it
    /// against the bytes of the same merge in memory; return the packed
    /// merge.
    fn check<F: Fn(u32) -> bool + Sync>(
        sides: &[(&Segment, Option<&F>)],
        settings: Settings,
        what: &str,
    ) -> Segment {
        let mut packed = None;
        for coding in [RefCoding::Gaps, RefCoding::Packed] {
            let (want, merged) = expected(sides, coding);
            let scratch = TempDir::new(what);
            let path = scratch.0.join("out.afs");
            let written = merge_to_file(sides, &path, coding, settings).expect("the merge writes");
            let got = std::fs::read(&path).expect("the file it wrote");
            assert_eq!(got, want, "{what}, {coding:?}: bytes");
            let refs = || merged.postings().map(|p| p.reference);
            assert_eq!(
                written.ids,
                refs().min().zip(refs().max()),
                "{what}: the range"
            );
            let back = Segment::read_from(got.as_slice()).expect("a valid snapshot");
            assert_eq!(back, merged, "{what}: the file reads back");
            packed = Some(merged);
        }
        packed.expect("a merge of each coding")
    }

    /// The settings a test merges with: `threads` threads and pieces of
    /// `piece` postings.
    fn settings(threads: usize, piece: usize) -> Settings {
        Settings {
            threads,
            piece,
            fail_after: None,
            sync: false,
            sync_every: None,
        }
    }

    /// [`check`] for sources that really are cut into several pieces.
    fn check_cut<F: Fn(u32) -> bool + Sync>(
        sides: &[(&Segment, Option<&F>)],
        settings: Settings,
        what: &str,
    ) -> Segment {
        assert!(
            postings(sides) > settings.piece,
            "{what}: {} postings in pieces of {} is one piece",
            postings(sides),
            settings.piece
        );
        check(sides, settings, what)
    }

    /// Random sources, one to six of them, some with a `keep`: a keep that
    /// drops some references, one that leaves whole runs empty, and one
    /// that keeps nothing. Every thread count and piece size gives the
    /// bytes `Segment::write_to` writes for the same merge.
    #[test]
    fn random_sources_agree_with_a_merge_in_memory() {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        let a = segment(&mut rng, 9_000, 600, 400, 40_000);
        let b = segment(&mut rng, 3_000, 600, 300, 70);
        let c = segment(&mut rng, 1_500, 40, 900, 40_000);
        let one = Segment::from_postings(vec![Posting::new(5, 1, 1)]);
        let empty = Segment::default();
        let keeps: [Keep<'_>; 5] = [
            &|_| true,
            &|r| r % 3 != 0,
            &|r| r >= 290,
            &|r| r < 40,
            &|_| false,
        ];
        let sets: [&[&Segment]; 6] = [
            &[&a],
            &[&a, &b],
            &[&a, &b, &c],
            &[&c, &a],
            &[&one, &empty],
            &[&a, &empty, &b],
        ];
        for set in &sets {
            for keep in &keeps {
                let sides: Vec<(&Segment, Option<&Keep<'_>>)> =
                    set.iter().map(|&s| (s, Some(keep))).collect();
                // Pieces of 300 postings cut the 13 500 rows into 45 of
                // them, so a piece ends inside a byte at many phases.
                for (threads, piece) in [(1, 300), (3, 700), (4, 2_500), (2, 4_500)] {
                    let settings = settings(threads, piece);
                    if postings(&sides) > settings.piece {
                        check_cut(&sides, settings, "keep");
                    } else {
                        check(&sides, settings, "keep, one piece");
                    }
                }
            }
            // Four merges without a filter, two of them the same segment.
            let sides: Vec<(&Segment, Option<&Keep<'_>>)> =
                set.iter().map(|&s| (s, None)).collect();
            let settings = settings(1, 800);
            if postings(&sides) > settings.piece {
                check_cut(&sides, settings, "no keep");
            } else {
                check(&sides, settings, "no keep, one piece");
            }
        }
    }

    /// References and times of widths 0, 1, 17 and 32, and runs of one
    /// hash whose references interleave, so that pieces end inside bytes at
    /// every phase.
    #[test]
    fn every_width_and_interleaved_runs_agree_with_a_merge_in_memory() {
        // Width 0: one reference of time 0, the result of a single posting
        // of reference 0 at time 0.
        let zero = Segment::from_postings(vec![Posting::new(3, 0, 0)]);
        assert_eq!((zero.max_reference(), zero.time_bits()), (Some(0), 0));
        // Width 1: references 0 and 1, times 0 and 1.
        let one = Segment::from_postings(vec![
            Posting::new(3, 1, 1),
            Posting::new(4, 0, 0),
            Posting::new(5, 1, 0),
        ]);
        assert_eq!((one.max_reference(), one.time_bits()), (Some(1), 1));
        // Width 17: a reference and a time above 2^16.
        let seventeen = Segment::from_postings(vec![
            Posting::new(7, 70_000, 90_000),
            Posting::new(7, 70_000, 31),
            Posting::new(8, 65_537, 65_536),
        ]);
        assert_eq!(seventeen.time_bits(), 17);
        // Width 32: the widest reference and time.
        let full = Segment::from_postings(vec![
            Posting::new(9, u32::MAX, u32::MAX),
            Posting::new(9, u32::MAX - 1, 1),
        ]);
        assert_eq!(
            (full.max_reference(), full.time_bits()),
            (Some(u32::MAX), 32)
        );
        // Runs of one hash that interleave: every reference of each source
        // sits between two of the other's.
        let a = Segment::from_postings(vec![
            Posting::new(1, 0, 0),
            Posting::new(1, 2, 2),
            Posting::new(1, 4, 4),
        ]);
        let b = Segment::from_postings(vec![
            Posting::new(1, 1, 1),
            Posting::new(1, 3, 3),
            Posting::new(1, 5, 5),
        ]);
        let sets: [&[&Segment]; 5] = [
            &[&zero],
            &[&one, &zero],
            &[&seventeen, &one],
            &[&full, &seventeen, &zero],
            &[&a, &b],
        ];
        for set in sets {
            let sides: Vec<(&Segment, Option<&Keep<'_>>)> =
                set.iter().copied().map(|s| (s, None)).collect();
            for (threads, piece) in [(1, 1), (2, 2), (3, 3)] {
                let merged = check(&sides, settings(threads, piece), "widths");
                assert!(!merged.is_empty() || set.iter().all(|s| s.is_empty()));
            }
            let kept = |_| true;
            let keep: Keep<'_> = &kept;
            let filtered: Vec<(&Segment, Option<&Keep<'_>>)> =
                set.iter().copied().map(|s| (s, Some(&keep))).collect();
            check(&filtered, settings(2, 2), "widths, kept");
        }
    }

    /// A merge whose result is empty, and one a `keep` empties: the file is
    /// the one an empty segment writes, with no reference range.
    #[test]
    fn an_empty_result_writes_an_empty_segment() {
        let scratch = TempDir::new("empty");
        let nothing: [(&Segment, Option<&Keep<'_>>); 0] = [];
        for (sides, what) in [
            (nothing.as_slice(), "no source"),
            (&[(&Segment::default(), None)][..], "an empty source"),
        ] {
            let path = scratch.0.join("empty.afs");
            let written = merge_to_file(sides, &path, RefCoding::Packed, Settings::default())
                .expect("the merge writes");
            assert_eq!(written.ids, None, "{what}");
            let mut want = Vec::new();
            Segment::default()
                .write_to(&mut want)
                .expect("writing to memory");
            assert_eq!(std::fs::read(&path).expect("the file"), want, "{what}");
            let back = Segment::read_from(want.as_slice()).expect("a valid snapshot");
            assert!(back.is_empty());
        }
        // A keep that rejects every reference empties a segment of its
        // postings, at every piece size.
        let mut rng = Rng(0x4146);
        let source = segment(&mut rng, 2_000, 200, 100, 500);
        let none = |_: u32| false;
        let keep: Keep<'_> = &none;
        let sides: Vec<(&Segment, Option<&Keep<'_>>)> = vec![(&source, Some(&keep))];
        for (threads, piece) in [(1, 100), (3, 300), (2, 5_000)] {
            let settings = settings(threads, piece);
            let merged = check(&sides, settings, "everything rejected");
            assert!(merged.is_empty(), "{threads} threads, pieces of {piece}");
        }
    }

    /// A source mapped from a file rather than owned merges to the same
    /// bytes, and the result maps back equal to the merge in memory.
    #[cfg(feature = "mmap")]
    #[test]
    fn a_mapped_source_agrees_with_a_merge_in_memory() {
        let mut rng = Rng(0x2545_F491_4F6C_DD1D);
        let owned = segment(&mut rng, 12_000, 900, 300, 9_000);
        let other = segment(&mut rng, 4_000, 900, 150, 3_000);
        let scratch = TempDir::new("mapped-source");
        let source = scratch.0.join("source.afs");
        let mut bytes = Vec::new();
        owned.write_to(&mut bytes).expect("writing to memory");
        std::fs::write(&source, &bytes).expect("writing the source file");
        let mapped = Segment::map_from(&source).expect("a valid snapshot");
        assert_eq!(mapped, owned);

        let kept = |r: u32| !r.is_multiple_of(3);
        let keep: Keep<'_> = &kept;
        for (threads, piece) in [(1, 500), (3, 900), (4, 7_000)] {
            let sides: Vec<(&Segment, Option<&Keep<'_>>)> =
                vec![(&mapped, Some(&keep)), (&other, None)];
            let (want, merged) = expected(&sides, RefCoding::Gaps);
            let path = scratch.0.join("merged-by-pieces.afs");
            let settings = settings(threads, piece);
            merge_to_file(&sides, &path, RefCoding::Gaps, settings).expect("the merge writes");
            assert_eq!(
                std::fs::read(&path).expect("the file it wrote"),
                want,
                "{threads} threads, pieces of {piece}"
            );
            // The result maps back to what the merge in memory is, and its
            // pages are the file's.
            let back = Segment::map_from(&path).expect("a valid snapshot");
            assert_eq!(back, merged, "the file maps back");
            for &hash in merged.hashes() {
                assert_eq!(
                    back.range_mult(hash),
                    merged.range_mult(hash),
                    "the run of {hash}"
                );
            }
        }
        // A source that is itself a file a merge wrote.
        let sides: Vec<(&Segment, Option<&Keep<'_>>)> = vec![(&mapped, None)];
        let path = scratch.0.join("twice.afs");
        merge_to_file(&sides, &path, RefCoding::Gaps, settings(2, 300)).expect("the merge writes");
        let once = Segment::map_from(&path).expect("a valid snapshot");
        let again = scratch.0.join("thrice.afs");
        let sides: Vec<(&Segment, Option<&Keep<'_>>)> = vec![(&once, None)];
        merge_to_file(&sides, &again, RefCoding::Gaps, settings(3, 400))
            .expect("the second merge writes");
        let (want, _) = expected(&sides, RefCoding::Gaps);
        assert_eq!(std::fs::read(&again).expect("the second file"), want);
    }

    /// A merge of many small pieces on several threads holds no more than
    /// the window plus one piece per thread.
    #[test]
    fn the_pieces_held_stay_inside_the_window() {
        let mut rng = Rng(0x0DDB_A110_5EED_1234);
        let a = segment(&mut rng, 20_000, 2_000, 500, 5_000);
        let b = segment(&mut rng, 8_000, 2_000, 200, 5_000);
        let sides: Vec<(&Segment, Option<&Keep<'_>>)> = vec![(&a, None), (&b, None)];
        let scratch = TempDir::new("window");
        for threads in [1usize, 2, 4] {
            // Pieces of 32 postings: 875 of them, so threads run well
            // ahead of the file if the merge lets them.
            let written = merge_to_file(
                &sides,
                &scratch.0.join("window.afs"),
                RefCoding::Gaps,
                settings(threads, 32),
            )
            .expect("the merge writes");
            assert!(
                written.held <= WINDOW * threads + threads,
                "{threads} threads held {} pieces",
                written.held
            );
        }
    }

    /// A path in a directory that does not exist is an error and leaves no
    /// file, and a write that fails after the file was created removes it.
    #[test]
    fn a_failed_merge_removes_its_file() {
        let mut rng = Rng(0x4146_4958_0000_0001);
        let a = segment(&mut rng, 6_000, 800, 200, 3_000);
        let sides: Vec<(&Segment, Option<&Keep<'_>>)> = vec![(&a, None)];
        let scratch = TempDir::new("failed-merge");
        let missing = scratch.0.join("no-such-directory").join("out.afs");
        let err = merge_to_file(&sides, &missing, RefCoding::Gaps, Settings::default())
            .expect_err("no such directory");
        assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
        assert!(
            !missing.exists(),
            "no file in a directory that is not there"
        );

        // A limit below the first byte that reaches a handle: the file is
        // created and then removed.
        // Every handle counts its own bytes, so these limits fail the
        // header, one of the packed arrays, and the keys and offsets
        // written after the pass.
        for limit in [1u64, 64, 1_000, 5_000] {
            let path = scratch.0.join("doomed.afs");
            let settings = Settings {
                threads: 2,
                piece: 500,
                fail_after: Some(limit),
                sync: true,
                sync_every: None,
            };
            let err = merge_to_file(&sides, &path, RefCoding::Gaps, settings)
                .expect_err("the write fails");
            assert_eq!(err.kind(), std::io::ErrorKind::Other, "{limit}");
            assert!(!path.exists(), "the file went with the error at {limit}");
        }
        // And the next merge without the limit writes the file.
        let path = scratch.0.join("fine.afs");
        merge_to_file(&sides, &path, RefCoding::Gaps, Settings::default())
            .expect("the merge writes");
        assert!(path.exists());
    }

    /// A piece whose merge panics stops the others, the panic reaches the
    /// caller and the file is removed, on every thread count: the threads
    /// waiting for room behind the lost piece are woken rather than left
    /// to wait for it.
    #[test]
    fn a_panicking_piece_stops_the_merge() {
        use std::panic::{AssertUnwindSafe, catch_unwind};
        use std::sync::atomic::{AtomicUsize, Ordering};
        for threads in [1usize, 2, 4] {
            let (done, outcome) = std::sync::mpsc::channel();
            let scratch = TempDir::new("panicking-piece");
            let path = scratch.0.join("panic.afs");
            let worker_path = path.clone();
            std::thread::spawn(move || {
                let mut rng = Rng(0x5EED_0FA1_1000_0001);
                let a = segment(&mut rng, 20_000, 2_000, 500, 5_000);
                let calls = AtomicUsize::new(0);
                // Fails a few pieces in, with many pieces of 32 postings
                // still to come, so other threads are waiting for room.
                let failing = |_: u32| {
                    assert!(
                        calls.fetch_add(1, Ordering::Relaxed) != 2_000,
                        "a keep that fails"
                    );
                    true
                };
                let keep: Keep<'_> = &failing;
                let sides: Vec<(&Segment, Option<&Keep<'_>>)> = vec![(&a, Some(&keep))];
                let merged = catch_unwind(AssertUnwindSafe(|| {
                    merge_to_file(&sides, &worker_path, RefCoding::Gaps, settings(threads, 32))
                }));
                let _ = done.send(merged.is_err());
            });
            let panicked = outcome
                .recv_timeout(std::time::Duration::from_secs(60))
                .expect("the merge returns instead of waiting forever");
            assert!(panicked, "{threads} threads: the panic reaches the caller");
            assert!(!path.exists(), "{threads} threads: the file is removed");
        }
    }

    /// A merge that syncs its file as it writes, every few bytes, writes
    /// the bytes of one that does not.
    #[test]
    fn syncing_as_it_writes_changes_no_byte() {
        let mut rng = Rng(0x5EC0_0001);
        let a = segment(&mut rng, 5_000, 900, 40, 1 << 12);
        let b = segment(&mut rng, 3_000, 900, 40, 1 << 20);
        let keep = |r: u32| !r.is_multiple_of(3);
        let keep: Keep<'_> = &keep;
        for every in [1, 64, 4_096] {
            let settings = Settings {
                piece: 512,
                sync_every: Some(every),
                ..Settings::default()
            };
            check(
                &[(&a, None), (&b, Some(&keep))],
                settings,
                &format!("sync every {every}"),
            );
        }
    }
}
