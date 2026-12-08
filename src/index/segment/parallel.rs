//! Merges and directories on every core (`std`).
//!
//! A merge is cut into pieces by hash: piece `i` holds the hashes from
//! `bounds[i]` up to `bounds[i + 1]`, chosen so that the pieces hold about
//! equal postings. Every piece is merged on its own by the same code as a
//! merge on one thread, and the pieces are then joined in order. The
//! result is the same segment posting for posting; only where the
//! directory puts each key may differ, which no lookup can tell.
//!
//! Three passes, each spread over every core:
//!
//! 1. Each source's directory is read in memory order, a stretch per task,
//!    and its runs are dealt out to the pieces by where they start. A run's
//!    start fixes its key's place, so a piece gets exactly its keys' runs.
//! 2. Each piece sorts its runs by start, as [`Segment::source`] does for a
//!    whole segment, and merges them into a [`Writer`] of its own.
//! 3. As soon as every piece before it is merged, a piece is copied into
//!    the joined arrays and freed, by whichever thread finds it next in
//!    line; meanwhile other threads merge and copy other pieces. A piece
//!    rarely ends on a whole byte: the bytes two pieces share are put
//!    together as the pieces are placed, and every other byte has a single
//!    writer.

use alloc::vec;
use alloc::vec::Vec;
use std::sync::{Mutex, PoisonError};

use super::{
    Index, MAX_POSTINGS, Parts, REGION_SLOTS, Refs, Segment, Stored, Walk, Writer, build_table,
    copied_ids, keys, max_ref, measure, merge_sources, place, postings, ref_room, slot_of,
    time_bits, union_ids,
};
use crate::Posting;
use crate::codec::packed::Packed;
use crate::codec::refs;
use crate::codec::refs::{Layout, RefCoding};
use crate::util::par::{lock, run_tasks, slots, threads};

/// Postings below which a merge runs on the calling thread: below this,
/// starting threads costs more than it saves.
const MERGE_MIN: usize = 1 << 20;

/// Directory slots below which a directory is filled on the calling
/// thread.
const TABLE_MIN: usize = 1 << 20;

/// Directory slots per task when a source's runs are dealt out.
const SCAN_SLOTS: usize = 1 << 18;

/// The joined arrays are sized to the inputs, which no merge outgrows.
const ROOM: &str = "room for every piece";

/// [`Segment::merge_all`] on every core, or `None` for a merge too small
/// to be worth it or a single core.
pub(super) fn merge_all<F: Fn(u32) -> bool + Sync>(
    sides: &[(&Segment, Option<&F>)],
    layout: Layout,
) -> Option<Segment> {
    let (threads, pieces) = fan_out(postings(sides))?;
    Some(merge_in_pieces(sides, threads, pieces, layout))
}

/// The threads and the pieces to cut `n` postings into, or `None` for a
/// job too small to be worth it or a single core.
fn fan_out(n: usize) -> Option<(usize, usize)> {
    // The size first: asking for the threads costs more than a small
    // job's test.
    if n < MERGE_MIN {
        return None;
    }
    let threads = threads();
    if threads <= 1 {
        return None;
    }
    // Several pieces per thread: a slow piece holds the rest up less, and
    // the pieces merged but not yet copied, the memory beyond the output,
    // are smaller. Each holds at least 2^16 postings, so that cutting
    // costs little against merging.
    Some((threads, (threads * 8).min(n >> 16).max(1)))
}

/// The rest of [`Segment::from_postings`] once `rows` are sorted, on every
/// core, or the rows back for an input too small to be worth it or a
/// single core.
pub(super) fn pack_sorted(rows: Vec<Posting>, coding: RefCoding) -> Result<Segment, Vec<Posting>> {
    match fan_out(rows.len()) {
        Some((threads, pieces)) => Ok(pack_in_pieces(rows, threads, pieces, coding)),
        None => Err(rows),
    }
}

/// [`pack_sorted`] in up to `pieces` pieces on up to `threads` threads,
/// whatever the size.
///
/// The sorted rows are cut at hash boundaries, so a run and the duplicates
/// in it, which the sort put side by side, are in one piece. A first pass
/// finds the widths and every piece's distinct hashes; a second packs and
/// joins each piece as passes 2 and 3 above do. The rows go before the
/// directory is built, as they do on one thread.
fn pack_in_pieces(rows: Vec<Posting>, threads: usize, pieces: usize, coding: RefCoding) -> Segment {
    let bounds = hash_cuts(&rows, pieces);
    let n = bounds.len() - 1;
    let piece = |i: usize| &rows[bounds[i]..bounds[i + 1]];
    // The largest reference and time and the distinct hashes of a piece.
    let counted = slots::<(u32, u32, usize)>(n);
    run_tasks(threads, n, |i| {
        *lock(&counted[i]) = Some(measure(piece(i)));
    });
    let counted: Vec<(u32, u32, usize)> = counted
        .into_iter()
        .map(|slot| {
            slot.into_inner()
                .unwrap_or_else(PoisonError::into_inner)
                .expect("every piece is counted")
        })
        .collect();
    let (max_ref, max_time, keys) = counted
        .iter()
        .fold((0, 0, 0), |(r, t, k), c| (r.max(c.0), t.max(c.1), k + c.2));
    let time_bits = Packed::bits_for(max_time);
    let layout = Layout::new(coding, max_ref);
    let mut out = Output::with_capacity(keys, rows.len(), time_bits, layout, max_ref);
    let packed = slots::<Parts>(n);
    let joined = Mutex::new(out.joined());
    run_tasks(threads, n, |i| {
        let rows = piece(i);
        let room = ref_room(rows.len(), counted[i].2, max_ref);
        let mut writer = Writer::with_capacity(rows.len(), counted[i].2, room, time_bits, layout);
        for run in rows.chunk_by(|a, b| a.hash == b.hash) {
            // Exact duplicates are neighbours in a sorted run; the first
            // of each is kept, as `Vec::dedup` keeps it.
            let pairs = run
                .iter()
                .enumerate()
                .filter(move |&(k, p)| k == 0 || run[k - 1] != *p)
                .map(|(_, p)| (p.reference, p.time));
            writer.push_run(run[0].hash, pairs);
        }
        *lock(&packed[i]) = Some(writer.into_parts());
        drain(&joined, &packed);
    });
    let done = finish_join(joined, n);
    drop(rows);
    out.into_segment(done, None)
}

/// Copy every piece that is next in line into the joined arrays: the one
/// just merged, or later ones that finished first.
fn drain(joined: &Mutex<Joined<'_>>, merged: &[Mutex<Option<Parts>>]) {
    loop {
        // Not a `while let`: that would hold the lock across `fill` and
        // serialise the copies.
        let next = lock(joined).place_next(merged);
        match next {
            Some((place, parts)) => place.fill(parts),
            None => break,
        }
    }
}

/// The join once every one of the `n` pieces is placed.
fn finish_join(joined: Mutex<Joined<'_>>, n: usize) -> Done {
    let joined = joined.into_inner().unwrap_or_else(PoisonError::into_inner);
    assert_eq!(joined.next, n, "every piece is joined");
    joined.finish()
}

/// Where sorted `rows` are cut into about `pieces` pieces of about equal
/// rows, each cut at the start of a hash's run: the first bound is 0, the
/// last the length, and none is repeated.
fn hash_cuts(rows: &[Posting], pieces: usize) -> Vec<usize> {
    let mut bounds = vec![0];
    for i in 1..pieces {
        let target = (rows.len() as u128 * i as u128 / pieces as u128) as usize;
        let last = bounds[bounds.len() - 1];
        if target <= last || target >= rows.len() {
            continue;
        }
        // Back to the first row of the hash the target falls in.
        let hash = rows[target].hash;
        let cut = rows[last..target].partition_point(|p| p.hash < hash) + last;
        if cut > last {
            bounds.push(cut);
        }
    }
    bounds.push(rows.len());
    bounds
}

/// Where the pieces start in one source: the index of each piece's first
/// key, the entry its run starts at (the source's length past the last
/// key), and the bit its coded references start at (the bit count past
/// the last key).
struct Cuts {
    keys: Vec<usize>,
    starts: Vec<usize>,
    bits: Vec<u64>,
}

impl Segment {
    /// The entry key `k`'s run starts at and the bit its coded references
    /// start at, or the length and the bit count for `k` past the last key.
    fn cut_of_key(&self, k: usize) -> (usize, u64) {
        self.keys
            .get(k)
            .and_then(|&key| self.locate(key))
            .map_or((self.len(), self.refs.bit_len()), |run| (run.lo, run.at))
    }

    /// Keys below hash `bound`.
    fn keys_below(&self, bound: u64) -> usize {
        self.keys.partition_point(|&k| u64::from(k) < bound)
    }
}

/// Hash bounds that cut `sides` into at most `pieces` pieces of about
/// equal postings: piece `i` is the hashes from `bounds[i]` up to
/// `bounds[i + 1]`, the first bound 0 and the last 2<sup>32</sup>.
fn split<F>(sides: &[(&Segment, Option<&F>)], pieces: usize) -> Vec<u64> {
    const END: u64 = 1 << 32;
    let below = |bound: u64| -> usize {
        sides
            .iter()
            .map(|&(s, _)| s.cut_of_key(s.keys_below(bound)).0)
            .sum()
    };
    let total = postings(sides);
    let mut bounds = vec![0];
    for i in 1..pieces {
        let target = (total as u128 * i as u128 / pieces as u128) as usize;
        // The smallest bound with `target` postings below it.
        let (mut lo, mut hi) = (bounds[bounds.len() - 1], END);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if below(mid) < target {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo > bounds[bounds.len() - 1] && lo < END {
            bounds.push(lo);
        }
    }
    bounds.push(END);
    bounds
}

/// [`Segment::merge_all`] in up to `pieces` pieces on up to `threads`
/// threads, whatever the size.
pub(super) fn merge_in_pieces<F: Fn(u32) -> bool + Sync>(
    sides: &[(&Segment, Option<&F>)],
    threads: usize,
    pieces: usize,
    layout: Layout,
) -> Segment {
    let plan = Plan::new(sides, pieces, layout);
    plan.deal(threads);
    // The second and third passes. A thread that copies a piece frees it
    // before it takes the next, so the pieces in flight at once are about
    // all the memory beyond the joined arrays.
    let mut out = Output::with_capacity(
        keys(sides),
        postings(sides),
        plan.time_bits,
        layout,
        max_ref(sides),
    );
    let merged = slots::<Parts>(plan.pieces);
    let joined = Mutex::new(out.joined());
    run_tasks(threads, plan.pieces, |piece| {
        *lock(&merged[piece]) = Some(plan.merge(piece));
        drain(&joined, &merged);
    });
    drop(plan);
    let done = finish_join(joined, merged.len());
    out.into_segment(done, copied_ids(sides))
}

/// One stretch of a source's runs, dealt out: per piece, a walk over the
/// runs it takes.
type Deal = Vec<Walk>;

/// A merge cut into pieces: which keys and runs of every source each
/// piece takes.
pub(super) struct Plan<'a, F> {
    sides: &'a [(&'a Segment, Option<&'a F>)],
    time_bits: u32,
    /// How the merge lays its references out.
    layout: Layout,
    pub(super) pieces: usize,
    cuts: Vec<Cuts>,
    /// Stretches of the sources' directories, one per task of the deal:
    /// the source, and the first slot and the end.
    scans: Vec<(usize, usize, usize)>,
    /// Per stretch, its runs dealt out to the pieces.
    dealt: Vec<Mutex<Option<Deal>>>,
}

impl<'a, F: Fn(u32) -> bool + Sync> Plan<'a, F> {
    pub(super) fn new(
        sides: &'a [(&'a Segment, Option<&'a F>)],
        pieces: usize,
        layout: Layout,
    ) -> Self {
        let time_bits = time_bits(sides);
        let bounds = split(sides, pieces.max(1));
        let cuts = sides
            .iter()
            .map(|&(s, _)| {
                let keys: Vec<usize> = bounds.iter().map(|&b| s.keys_below(b)).collect();
                let (starts, bits) = keys.iter().map(|&k| s.cut_of_key(k)).unzip();
                Cuts { keys, starts, bits }
            })
            .collect();
        let mut scans = Vec::new();
        for (side, &(s, _)) in sides.iter().enumerate() {
            let n = s.table.len().div_ceil(SCAN_SLOTS).max(1);
            // In 64 bits: the product of a table's length and a stretch
            // number passes a 32-bit `usize` from 2^25 slots on.
            let cut = |c: usize| (s.table.len() as u64 * c as u64 / n as u64) as usize;
            scans.extend((0..n).map(|c| (side, cut(c), cut(c + 1))));
        }
        let dealt = slots(scans.len());
        Self {
            sides,
            time_bits,
            layout,
            pieces: bounds.len() - 1,
            cuts,
            scans,
            dealt,
        }
    }

    /// The first pass: deal every source's runs out to the pieces, a
    /// stretch of its directory per task.
    pub(super) fn deal(&self, threads: usize) {
        let pieces = self.pieces;
        run_tasks(threads, self.scans.len(), |task| {
            let (side, lo, hi) = self.scans[task];
            let starts = &self.cuts[side].starts;
            let segment = self.sides[side].0;
            let mut out: Deal = vec![Walk::default(); pieces];
            segment.table.for_each_in(lo, hi, |slot| {
                let start = slot.start() as usize;
                let piece = starts.partition_point(|&b| b <= start) - 1;
                out[piece.min(pieces - 1)].push(segment, &slot);
            });
            *lock(&self.dealt[task]) = Some(out);
        });
    }

    /// The second pass, for one piece: merge it on its own.
    pub(super) fn merge(&self, piece: usize) -> Parts {
        let mut sources = Vec::with_capacity(self.sides.len());
        let (mut capacity, mut keys, mut ref_bits) = (0, 0, 0u64);
        for (side, &(s, keep)) in self.sides.iter().enumerate() {
            let cut = &self.cuts[side];
            let (k0, k1) = (cut.keys[piece], cut.keys[piece + 1]);
            // The piece's runs, taken out of the deal so that their memory
            // goes as the pieces are merged.
            let mut order = Walk::default();
            for (task, &(of, _, _)) in self.scans.iter().enumerate() {
                if of == side {
                    let mut runs = lock(&self.dealt[task]);
                    let runs = runs.as_mut().expect("every source was dealt");
                    let runs = core::mem::take(&mut runs[piece]);
                    if order.is_empty() {
                        // The first stretch's runs, with room for the rest
                        // of the piece's: no doubling as they are added.
                        order = runs;
                        order.reserve_exact((k1 - k0).saturating_sub(order.len()));
                    } else {
                        order.append(&runs);
                    }
                }
            }
            debug_assert_eq!(order.len(), k1 - k0, "a piece gets its keys' runs");
            let (end, end_bit) = (cut.starts[piece + 1], cut.bits[piece + 1]);
            capacity += end - cut.starts[piece];
            keys += k1 - k0;
            ref_bits += end_bit - cut.bits[piece];
            sources.push(s.source_of(keep, &s.keys[k0..k1], order, (end, end_bit)));
        }
        // `keys` counts a hash in several sources once per source, so it is
        // an upper bound on the piece's own key count, as a whole merge's
        // is.
        let mut out = Writer::with_capacity(capacity, keys, ref_bits, self.time_bits, self.layout);
        merge_sources(&mut out, &mut sources);
        drop(sources);
        out.into_parts()
    }
}

/// The joined arrays. They are zeroed at the size of the inputs, which no
/// merge outgrows, and cut to the output's at the end: a page is only
/// taken when a piece is copied into it. References coded as gaps have no
/// size before they are coded, so theirs is a bound on any coding of the
/// postings, given the largest reference ([`refs::bound_bits_to`]): pages
/// past what the pieces fill are never taken, but where memory is
/// committed as it is reserved the bound is what a merge is charged.
struct Output {
    keys: Vec<u32>,
    starts: Vec<u64>,
    ref_starts: Vec<u64>,
    mults: Vec<u8>,
    refs: Vec<u8>,
    times: Vec<u8>,
    time_bits: u32,
    layout: Layout,
}

impl Output {
    /// Room for `keys` distinct hashes and `postings` postings, times of
    /// `time_bits` and references up to `max_ref` laid out as `layout`
    /// says.
    fn with_capacity(
        keys: usize,
        postings: usize,
        time_bits: u32,
        layout: Layout,
        max_ref: u32,
    ) -> Self {
        let ref_bits = match layout {
            Layout::Packed(width) => postings as u64 * u64::from(width),
            Layout::Gaps => refs::bound_bits_to(postings as u64, keys as u64, max_ref),
        };
        let ref_bits = usize::try_from(ref_bits).expect("room for the references");
        Self {
            keys: vec![0; keys],
            starts: vec![0; keys + 1],
            // Packed references start where their runs do.
            ref_starts: match layout {
                Layout::Packed(_) => Vec::new(),
                Layout::Gaps => vec![0; keys + 1],
            },
            mults: vec![0; keys],
            refs: vec![0; Packed::data_len(ref_bits, 1) + Packed::SLACK],
            times: vec![0; Packed::data_len(postings, time_bits) + Packed::SLACK],
            time_bits,
            layout,
        }
    }

    /// The arrays to place the pieces in.
    fn joined(&mut self) -> Joined<'_> {
        let keys = self.keys.len();
        Joined {
            keys: &mut self.keys,
            starts: &mut self.starts[..keys],
            ref_starts: self.ref_starts.get_mut(..keys).unwrap_or_default(),
            mults: &mut self.mults,
            refs: Bits::new(&mut self.refs),
            times: Bits::new(&mut self.times),
            next: 0,
            postings: 0,
            ref_bits: 0,
            key_count: 0,
            ids: None,
        }
    }

    /// The segment, once every piece is placed; `copied` is the range of
    /// the sources whose runs the pieces may have copied unread.
    fn into_segment(mut self, done: Done, copied: Option<(u32, u32)>) -> Segment {
        let Done {
            key_count,
            postings,
            ref_bits,
            ids,
            ref_shared,
            time_shared,
        } = done;
        for (at, value) in ref_shared {
            self.refs[at] = value;
        }
        for (at, value) in time_shared {
            self.times[at] = value;
        }
        assert!(
            (postings as u64) < MAX_POSTINGS,
            "a segment holds fewer than 2^40 postings, not {postings}"
        );
        self.keys.truncate(key_count);
        self.keys.shrink_to_fit();
        self.starts[key_count] = postings as u64;
        if let Some(end) = self.ref_starts.get_mut(key_count) {
            *end = ref_bits;
        }
        let directory = build_table(
            Index {
                keys: &self.keys,
                offsets: &self.starts[..=key_count],
                ref_starts: self.ref_starts.get(..=key_count).unwrap_or_default(),
                mults: &self.mults[..key_count],
            },
            self.layout,
        );
        // Past the output the arrays were never written: their first bytes
        // there are the slack, zero.
        let cut = |mut bytes: Vec<u8>, n: usize, bits| {
            bytes.truncate(Packed::data_len(n, bits) + Packed::SLACK);
            bytes.shrink_to_fit();
            Packed::from_padded(bytes, n, bits)
        };
        let refs = match self.layout {
            Layout::Packed(width) => cut(self.refs, postings, width),
            Layout::Gaps => {
                let ref_len = usize::try_from(ref_bits).expect("the references fit their room");
                cut(self.refs, ref_len, 1)
            }
        };
        Segment::assemble(
            self.keys,
            Refs::new(refs, self.layout),
            cut(self.times, postings, self.time_bits),
            directory,
            union_ids(ids, copied),
        )
    }
}

/// What the join leaves to do once every piece is placed: how many keys,
/// postings and bits of references there are, the range of the
/// references the pieces coded, and the shared bytes of each packed array.
struct Done {
    key_count: usize,
    postings: usize,
    ref_bits: u64,
    ids: Option<(u32, u32)>,
    ref_shared: Vec<(usize, u8)>,
    time_shared: Vec<(usize, u8)>,
}

/// The joined arrays as the pieces are placed in them, in order: what is
/// left of each to fill.
struct Joined<'a> {
    keys: &'a mut [u32],
    starts: &'a mut [u64],
    ref_starts: &'a mut [u64],
    mults: &'a mut [u8],
    refs: Bits<'a>,
    times: Bits<'a>,
    /// The next piece to place.
    next: usize,
    /// Postings, bits of references and keys placed so far.
    postings: u64,
    ref_bits: u64,
    key_count: usize,
    /// The range of the references the pieces placed so far coded.
    ids: Option<(u32, u32)>,
}

impl<'a> Joined<'a> {
    /// The next piece's place and parts, if it is merged.
    fn place_next(&mut self, merged: &[Mutex<Option<Parts>>]) -> Option<(Place<'a>, Parts)> {
        let parts = lock(merged.get(self.next)?).take()?;
        self.next += 1;
        let n = parts.keys.len();
        let (refs, refs_from) = self.refs.place(&parts.refs);
        let (times, times_from) = self.times.place(&parts.times);
        let place = Place {
            keys: self.keys.split_off_mut(..n).expect(ROOM),
            starts: self.starts.split_off_mut(..n).expect(ROOM),
            // Empty for packed references, as each piece's are.
            ref_starts: if self.ref_starts.is_empty() {
                &mut []
            } else {
                self.ref_starts.split_off_mut(..n).expect(ROOM)
            },
            mults: self.mults.split_off_mut(..n).expect(ROOM),
            refs,
            times,
            offset: self.postings,
            ref_offset: self.ref_bits,
            refs_from,
            times_from,
        };
        self.postings += parts.times.len() as u64;
        self.ref_bits += parts.refs.bit_len();
        self.key_count += n;
        self.ids = union_ids(self.ids, parts.ids);
        Some((place, parts))
    }

    fn finish(self) -> Done {
        Done {
            key_count: self.key_count,
            postings: self.postings as usize,
            ref_bits: self.ref_bits,
            ids: self.ids,
            ref_shared: self.refs.finish(),
            time_shared: self.times.finish(),
        }
    }
}

/// One packed array being joined: the bytes not yet given out, and the
/// byte the last piece placed ended part-way through.
///
/// A piece's own bytes are those whose bits are all its own; it fills
/// them. A byte a piece starts or ends inside is shared with its
/// neighbours: its bits are put together here as the pieces are placed,
/// and written once every piece is.
struct Bits<'a> {
    /// The bytes after the last one given out or shared.
    rest: &'a mut [u8],
    /// Bits placed so far.
    at: u64,
    /// The placed bits of byte `at / 8`, the low `at % 8` of it.
    pending: u8,
    /// Shared bytes, with their values.
    shared: Vec<(usize, u8)>,
}

impl<'a> Bits<'a> {
    fn new(bytes: &'a mut [u8]) -> Self {
        Self {
            rest: bytes,
            at: 0,
            pending: 0,
            shared: Vec::new(),
        }
    }

    /// Place `piece` after the pieces placed so far: its own bytes, and
    /// the bit of `piece` they start at.
    fn place(&mut self, piece: &Packed) -> (&'a mut [u8], u64) {
        let total = piece.bit_len();
        let (start, end) = (self.at, self.at + total);
        let mut from = 0;
        if start % 8 != 0 && total > 0 {
            // The first bits finish the byte the pieces before ended in.
            let k = (8 - start % 8).min(total);
            self.pending |= (piece.bits_at(0, k as u32) << (start % 8)) as u8;
            if start % 8 + k == 8 {
                self.shared.push(((start / 8) as usize, self.pending));
                self.pending = 0;
            }
            from = k;
        }
        let first = start.div_ceil(8);
        let own = (end / 8).saturating_sub(first) as usize;
        let bytes = self.rest.split_off_mut(..own).expect(ROOM);
        if end % 8 != 0 && end / 8 >= first {
            // The piece ends inside a byte of its own: its last bits start
            // the next shared byte.
            let r = end % 8;
            self.pending = piece.bits_at(total - r, r as u32) as u8;
            self.rest.split_off_mut(..1).expect(ROOM);
        }
        self.at = end;
        (bytes, from)
    }

    /// The shared bytes, the last one included if the array ends inside
    /// it.
    fn finish(mut self) -> Vec<(usize, u8)> {
        if !self.at.is_multiple_of(8) {
            self.shared.push(((self.at / 8) as usize, self.pending));
        }
        self.shared
    }
}

/// Where one piece goes in the joined arrays.
struct Place<'a> {
    keys: &'a mut [u32],
    starts: &'a mut [u64],
    ref_starts: &'a mut [u64],
    mults: &'a mut [u8],
    refs: &'a mut [u8],
    times: &'a mut [u8],
    /// The piece's first posting in the joined arrays.
    offset: u64,
    /// The piece's first bit of references in the joined stream.
    ref_offset: u64,
    /// The bit of the piece's references and times that `refs` and
    /// `times` start at.
    refs_from: u64,
    times_from: u64,
}

impl Place<'_> {
    /// Copy `parts` here and free them.
    fn fill(self, parts: Parts) {
        let Parts {
            keys,
            starts,
            ref_starts,
            mults,
            refs,
            times,
            ..
        } = parts;
        self.keys.copy_from_slice(&keys);
        for (out, start) in self.starts.iter_mut().zip(starts) {
            *out = start + self.offset;
        }
        for (out, at) in self.ref_starts.iter_mut().zip(ref_starts) {
            *out = at + self.ref_offset;
        }
        self.mults.copy_from_slice(&mults);
        if !self.refs.is_empty() {
            refs.copy_bits_into(self.refs, self.refs_from);
        }
        if !self.times.is_empty() {
            times.copy_bits_into(self.times, self.times_from);
        }
    }
}

/// Place `by_region`, the slots of a directory sorted by the region their
/// key's home falls in (region `r`'s from `region_starts[r]`), into
/// `table` on every core; `false`, with nothing placed, for a directory
/// too small to be worth it or a single core.
///
/// Each task fills a stretch of whole regions on its own. A key whose
/// probe runs past the end of its stretch is placed after every task is
/// done: by then the slots it ran over are still taken, so it lands where
/// a lookup's probe will find it, and a probe never passes an empty slot.
pub(super) fn place_by_region<T: Stored>(
    table: &mut [T],
    by_region: &[T],
    region_starts: &[usize],
) -> bool {
    if table.len() < TABLE_MIN {
        return false;
    }
    let threads = threads();
    if threads <= 1 {
        return false;
    }
    place_in_stretches(table, by_region, region_starts, threads, threads * 4);
    true
}

/// [`place_by_region`] in up to `stretches` stretches on up to `threads`
/// threads, whatever the size; returns how many keys ran past their
/// stretch.
pub(super) fn place_in_stretches<T: Stored>(
    table: &mut [T],
    by_region: &[T],
    region_starts: &[usize],
    threads: usize,
    stretches: usize,
) -> usize {
    let slots = table.len();
    let regions = region_starts.len() - 1;
    let stretches = stretches.clamp(1, regions.max(1));
    let mut jobs = Vec::with_capacity(stretches);
    {
        let mut rest = &mut table[..];
        let mut at = 0;
        for i in 0..stretches {
            let (r0, r1) = (regions * i / stretches, regions * (i + 1) / stretches);
            let end = (r1 * REGION_SLOTS).min(slots);
            let (chunk, tail) = rest.split_at_mut(end - at);
            rest = tail;
            let items = &by_region[region_starts[r0]..region_starts[r1]];
            jobs.push(Mutex::new(Some((chunk, at, items))));
            at = end;
        }
    }
    let spilled = slots_of_vecs(stretches);
    run_tasks(threads, stretches, |i| {
        let (chunk, base, items) = lock(&jobs[i]).take().expect("each stretch is filled once");
        let mut spill = Vec::new();
        for &slot in items {
            let mut j = slot_of(slot.key(), slots) - base;
            while j < chunk.len() && chunk[j].len() != 0 {
                j += 1;
            }
            match chunk.get_mut(j) {
                Some(free) => *free = slot,
                None => spill.push(slot),
            }
        }
        *lock(&spilled[i]) = spill;
    });
    drop(jobs);
    let mut late = 0;
    for spill in spilled {
        for slot in spill.into_inner().unwrap_or_else(PoisonError::into_inner) {
            place(table, slot);
            late += 1;
        }
    }
    late
}

fn slots_of_vecs<T>(n: usize) -> Vec<Mutex<Vec<T>>> {
    (0..n).map(|_| Mutex::new(Vec::new())).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Posting;
    use crate::index::segment::{
        Index, Slot, build_table_with, dense_slots, layout_of, sparse_slots,
    };

    type Keep<'a> = &'a (dyn Fn(u32) -> bool + Sync);

    use crate::util::test_util::Rng;

    /// Every key's run, and a lookup of hashes the segment does not hold,
    /// agree between `got` and `want`, as do the postings in order.
    fn assert_same(got: &Segment, want: &Segment, what: &str) {
        assert_eq!(got, want, "{what}: postings");
        assert_eq!(got.hashes(), want.hashes(), "{what}: keys");
        for &k in want.hashes() {
            assert_eq!(got.range_mult(k), want.range_mult(k), "{what}: run of {k}");
        }
        for h in [1u32, 7, 1 << 20, u32::MAX - 1] {
            if want.hashes().binary_search(&h).is_err() {
                assert_eq!(got.range_mult(h), None, "{what}: absent {h}");
            }
        }
    }

    fn segment(rng: &mut Rng, rows: usize, hashes: u64, refs: (u64, u64), time: u64) -> Segment {
        Segment::from_postings(
            (0..rows)
                .map(|_| {
                    Posting::new(
                        // Spread over the whole hash space, so the cuts land
                        // everywhere.
                        (rng.below(hashes) as u32).wrapping_mul(2_654_435_761),
                        (refs.0 + rng.below(refs.1 - refs.0)) as u32,
                        rng.below(time) as u32,
                    )
                })
                .collect(),
        )
    }

    /// Pieces of every count, from one to more than there are hashes, give
    /// the merge of one thread: with and without filters, with sources
    /// that share hashes and references (runs that interleave and repeat),
    /// with sources of different widths, with references of width 0, and
    /// with pieces left empty by a filter.
    #[test]
    fn pieces_agree_with_one_thread() {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        let a = segment(&mut rng, 4_000, 700, (0, 300), 5_000);
        let b = segment(&mut rng, 900, 700, (300, 400), 70);
        let c = segment(&mut rng, 600, 50, (250, 350), 5_000);
        let zero = segment(&mut rng, 300, 200, (0, 1), 3);
        let one = Segment::from_postings(vec![Posting::new(5, 1, 1)]);
        let empty = Segment::default();
        let keeps: [Keep<'_>; 4] = [&|_| true, &|r| r % 3 != 0, &|r| r >= 290, &|_| false];
        let sets: [&[&Segment]; 6] = [
            &[&a, &b],
            &[&a, &b, &c],
            &[&c, &a],
            &[&zero, &one],
            &[&a, &empty],
            &[&one],
        ];
        for (n, set) in sets.iter().enumerate() {
            for (k, keep) in keeps.iter().enumerate() {
                let sides: Vec<(&Segment, Option<&Keep<'_>>)> =
                    set.iter().map(|&s| (s, Some(keep))).collect();
                if n == 0 {
                    // The cuts do cut: 700 hashes over the whole hash space
                    // make sixteen pieces of about equal postings.
                    let bounds = split(&sides, 16);
                    assert_eq!(bounds.len(), 17);
                    let below = |b: u64| -> usize {
                        sides
                            .iter()
                            .map(|&(s, _)| s.cut_of_key(s.keys_below(b)).0)
                            .sum()
                    };
                    for w in bounds.windows(2) {
                        let piece = below(w[1]) - below(w[0]);
                        assert!((200..=500).contains(&piece), "a piece of {piece} postings");
                    }
                }
                for coding in [RefCoding::Packed, RefCoding::Gaps] {
                    let layout = layout_of(&sides, coding);
                    let want = Segment::merge_serial(&sides, layout);
                    for (threads, pieces) in [(1, 1), (2, 2), (3, 7), (4, 16), (2, 200), (8, 800)] {
                        let got = merge_in_pieces(&sides, threads, pieces, layout);
                        assert_same(
                            &got,
                            &want,
                            &alloc::format!("set {n}, keep {k}, {pieces} pieces, {coding:?}"),
                        );
                    }
                }
            }
        }
    }

    /// A directory filled in stretches finds every key where a directory
    /// filled in order does, including keys whose probe crosses from one
    /// stretch into the next and wraps past the end of the table, at the
    /// sparse load a small segment gets and at the dense one a large
    /// segment uses.
    #[test]
    fn stretches_find_every_key() {
        let mut rng = Rng(0x2545_F491_4F6C_DD1D);
        let mut late = 0;
        for keys in [10_000usize, 70_000, 200_000] {
            // Crowd a few regions so that probes cross stretches, and the
            // last region so that some wrap.
            let mut hashes: Vec<u32> = (0..keys)
                .map(|i| match i % 4 {
                    0 => rng.below(1 << 32) as u32,
                    1 => (rng.below(1 << 8) as u32) << 24,
                    2 => u32::MAX - rng.below(1 << 12) as u32,
                    _ => rng.below(1 << 16) as u32,
                })
                .collect();
            hashes.sort_unstable();
            hashes.dedup();
            let n = hashes.len();
            let offsets: Vec<u64> = (0..=n as u64).map(|i| 3 * i).collect();
            let ref_starts: Vec<u64> = (0..=n as u64).map(|i| 50 * i).collect();
            let mults: Vec<u8> = (0..n).map(|i| (i % 7) as u8 + 1).collect();
            let index = Index {
                keys: &hashes,
                offsets: &offsets,
                ref_starts: &ref_starts,
                mults: &mults,
            };
            let pages = super::super::pages_of(index);
            let find = |table: &[Slot], key: u32| {
                let mut i = slot_of(key, table.len());
                loop {
                    let s = table[i];
                    if s.len() == 0 {
                        return None;
                    }
                    if s.key == key {
                        return Some((s.start(), s.len(), s.mult()));
                    }
                    i = (i + 1) % table.len();
                }
            };
            // Both loads: the sparse one this key count gets, and the dense
            // one a segment above `SPARSE_KEYS` gets, which is a shorter
            // table whose probes run further.
            for slots in [sparse_slots(n), dense_slots(n)] {
                let want = build_table_with(index, &pages, slots);
                for (threads, stretches) in [(1, 1), (2, 3), (4, 16), (3, 1_000)] {
                    let regions = slots.div_ceil(REGION_SLOTS);
                    let mut by_region: Vec<Slot> = (0..n)
                        .map(|k| Slot::new(hashes[k], offsets[k], 3, mults[k], 0))
                        .collect();
                    by_region.sort_by_key(|s| slot_of(s.key, slots) / REGION_SLOTS);
                    let mut region_starts = vec![0usize; regions + 1];
                    for s in &by_region {
                        region_starts[slot_of(s.key, slots) / REGION_SLOTS + 1] += 1;
                    }
                    for r in 0..regions {
                        region_starts[r + 1] += region_starts[r];
                    }
                    let mut table = vec![Slot::default(); slots];
                    late += place_in_stretches(
                        &mut table,
                        &by_region,
                        &region_starts,
                        threads,
                        stretches,
                    );
                    for &h in &hashes {
                        assert_eq!(
                            find(&table, h),
                            find(&want, h),
                            "{keys} keys, {slots} slots, {stretches} stretches, {h}"
                        );
                    }
                    assert_eq!(table.iter().filter(|s| s.len() != 0).count(), n);
                }
            }
        }
        // The crowded regions did send probes across stretches.
        assert!(late > 0);
    }

    /// Packing sorted rows in pieces gives the segment, byte for byte, that
    /// packing them on one thread gives: with duplicates, a hash whose run
    /// spans many cuts, rows that arrive sorted, and every width from 0 to
    /// 32 bits.
    #[test]
    fn packing_in_pieces_agrees_with_one_thread() {
        let mut rng = Rng(0x7AC4_5EED_0000_0001);
        let mut sets: Vec<Vec<Posting>> = Vec::new();
        // Random rows with duplicates among them.
        let mut random: Vec<Posting> = (0..30_000)
            .map(|_| {
                Posting::new(
                    rng.below(2_000) as u32,
                    rng.below(700) as u32,
                    rng.below(9_000) as u32,
                )
            })
            .collect();
        random.extend_from_within(..3_000);
        sets.push(random);
        // One hash holds most rows, so cuts fall inside its run.
        sets.push(
            (0..20_000u32)
                .map(|i| Posting::new(if i % 10 == 0 { i } else { 77 }, i % 300, i))
                .collect(),
        );
        // Already sorted, a posting per hash.
        sets.push((0..10_000u32).map(|i| Posting::new(i, i, i)).collect());
        // The widest values, and the narrowest.
        sets.push(
            (0..5_000u32)
                .map(|i| Posting::new(i % 97, u32::MAX - i % 3, u32::MAX - i))
                .collect(),
        );
        sets.push((0..5_000u32).map(|i| Posting::new(i % 50, 0, 0)).collect());
        for (s, rows) in sets.into_iter().enumerate() {
            for coding in [RefCoding::Packed, RefCoding::Gaps] {
                let want = Segment::from_postings_coded(rows.clone(), coding);
                let mut want_bytes = Vec::new();
                want.write_to(&mut want_bytes).expect("writing to memory");
                for (threads, pieces) in [(1, 1), (2, 3), (4, 16), (3, 64)] {
                    let mut sorted = rows.clone();
                    crate::util::sort::sort_postings(&mut sorted);
                    let got = pack_in_pieces(sorted, threads, pieces, coding);
                    let mut got_bytes = Vec::new();
                    got.write_to(&mut got_bytes).expect("writing to memory");
                    assert_eq!(got, want, "set {s}, {threads} threads, {pieces} pieces");
                    assert_eq!(got_bytes, want_bytes, "set {s}, {coding:?}: bytes");
                }
            }
        }
    }
}
