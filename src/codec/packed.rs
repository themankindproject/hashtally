//! Fixed-width integers packed back to back.

use alloc::vec::Vec;
use core::fmt;
use core::ops::Range;

use crate::codec::simd::{Decoder, LANES, WINDOW};

/// Unsigned integers of one width, `bits` each, packed back to back in
/// little-endian bit order. Reading one is an unaligned 64-bit load, a
/// shift and a mask; eight slack bytes at the end keep every such window
/// inside the buffer. Width 0 holds only zeros and no data bytes.
#[derive(Clone)]
pub(crate) struct Packed {
    bytes: Bytes,
    bits: u32,
    mask: u64,
    len: usize,
}

/// Where a packed array's bytes live: a vector of its own, or a window of
/// a memory-mapped snapshot (`mmap`), slack included in both.
#[derive(Clone)]
enum Bytes {
    Owned(Vec<u8>),
    #[cfg(feature = "mmap")]
    Mapped {
        map: alloc::sync::Arc<memmap2::Mmap>,
        start: usize,
        len: usize,
        /// The mapping was made without its pages faulted in, so a read
        /// may wait for the disk unless the pages are asked for first
        /// ([`Packed::will_need`]).
        lazy: bool,
    },
}

impl Bytes {
    #[inline]
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Owned(v) => v,
            #[cfg(feature = "mmap")]
            Self::Mapped {
                map, start, len, ..
            } => &map[*start..*start + *len],
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::Owned(v) => v.capacity(),
            #[cfg(feature = "mmap")]
            Self::Mapped { .. } => 0,
        }
    }
}

/// Mask of the low `bits` bits.
const fn mask_of(bits: u32) -> u64 {
    if bits == 0 {
        0
    } else {
        u64::MAX >> (64 - bits)
    }
}

impl Packed {
    /// Bytes past the data so the 64-bit window at the last value is in
    /// bounds.
    pub(crate) const SLACK: usize = 8;

    /// `len` values of `bits` in `bytes`, slack included.
    fn new(bytes: Bytes, len: usize, bits: u32) -> Self {
        Self {
            bytes,
            bits,
            mask: mask_of(bits),
            len,
        }
    }

    /// Width that holds every value up to `max`.
    pub(crate) const fn bits_for(max: u32) -> u32 {
        u32::BITS - max.leading_zeros()
    }

    /// Data bytes for `len` values of `bits` (saturating, so an absurd
    /// count becomes an absurd length rather than a small one).
    pub(crate) fn data_len(len: usize, bits: u32) -> usize {
        let bits_total = len as u128 * u128::from(bits);
        usize::try_from(bits_total.div_ceil(8)).unwrap_or(usize::MAX)
    }

    /// Wrap the data bytes of `len` values of `bits`, as written by
    /// [`Packed::data`]; `None` if the length or width is wrong.
    #[cfg(any(feature = "std", test))]
    pub(crate) fn from_bytes(mut bytes: Vec<u8>, len: usize, bits: u32) -> Option<Self> {
        if bits > u32::BITS || bytes.len() != Self::data_len(len, bits) {
            return None;
        }
        // Exactly the slack: a vector with no spare room would double.
        bytes.reserve_exact(Self::SLACK);
        bytes.resize(bytes.len() + Self::SLACK, 0);
        Some(Self::new(Bytes::Owned(bytes), len, bits))
    }

    /// Wrap the data bytes of `len` values of `bits` followed by the
    /// slack, which must be zero.
    #[cfg(feature = "std")]
    pub(crate) fn from_padded(bytes: Vec<u8>, len: usize, bits: u32) -> Self {
        assert!(bits <= u32::BITS, "width of {bits} bits is above 32");
        assert_eq!(
            bytes.len(),
            Self::data_len(len, bits) + Self::SLACK,
            "data and slack"
        );
        Self::new(Bytes::Owned(bytes), len, bits)
    }

    /// The `n` bits (at most 57) from bit `bit` of the data on, in the low
    /// end of a word. A start past the data reads as zero; bits past its
    /// end are the slack's, zero only in an array of its own (a mapped
    /// array's slack is whatever follows it in the file).
    #[cfg(feature = "std")]
    pub(crate) fn bits_at(&self, bit: u64, n: u32) -> u64 {
        debug_assert!(n <= 57, "{n} bits");
        let data = Self::data_len(self.len, self.bits) as u64;
        if bit >= data * 8 {
            return 0;
        }
        self.view().window(bit) & mask_of(n)
    }

    /// Fill `dst` with the data bits from bit `from` on: byte `i` of `dst`
    /// gets bits `from + 8i` to `from + 8i + 7`, which must all be data.
    ///
    /// Where `from` is a whole byte this is a copy; otherwise each word
    /// is put together from two loads.
    #[cfg(feature = "std")]
    pub(crate) fn copy_bits_into(&self, dst: &mut [u8], from: u64) {
        debug_assert!(
            from + 8 * dst.len() as u64 <= self.len as u64 * u64::from(self.bits),
            "bits past the data"
        );
        let src = self.bytes.as_slice();
        let (at, shift) = ((from >> 3) as usize, (from & 7) as u32);
        if shift == 0 {
            dst.copy_from_slice(&src[at..at + dst.len()]);
            return;
        }
        let word = |i: usize| u64::from_le_bytes(src[i..i + 8].try_into().expect("8 bytes"));
        let (words, rest) = dst.as_chunks_mut::<8>();
        let mut i = at;
        for out in words {
            // The 8 bytes from `i` hold all but the top `shift` bits of
            // this word; the byte after them holds the rest. The slack
            // keeps both loads in bounds.
            let w = word(i) >> shift | u64::from(src[i + 8]) << (64 - shift);
            *out = w.to_le_bytes();
            i += 8;
        }
        for out in rest {
            *out = (src[i] >> shift) | (src[i + 1] << (8 - shift));
            i += 1;
        }
    }

    /// Wrap `len` values of `bits` whose data bytes (as written by
    /// [`Packed::data`]) start at `map[start]`; `None` if the width is
    /// wrong or the data plus the slack runs past the mapping. `lazy` says
    /// the mapping was made without its pages faulted in.
    #[cfg(feature = "mmap")]
    pub(crate) fn mapped(
        map: alloc::sync::Arc<memmap2::Mmap>,
        start: usize,
        len: usize,
        bits: u32,
        lazy: bool,
    ) -> Option<Self> {
        if bits > u32::BITS {
            return None;
        }
        let window = Self::data_len(len, bits).checked_add(Self::SLACK)?;
        if start.checked_add(window)? > map.len() {
            return None;
        }
        Some(Self::new(
            Bytes::Mapped {
                map,
                start,
                len: window,
                lazy,
            },
            len,
            bits,
        ))
    }

    /// Pack `values` at the width of the largest.
    #[cfg(test)]
    pub(crate) fn from_values(values: &[u32]) -> Self {
        let bits = Self::bits_for(values.iter().copied().max().unwrap_or(0));
        Self::pack(values, bits, values.len())
    }

    /// Pack `values` at `bits` through a builder with room for `capacity`.
    #[cfg(test)]
    pub(crate) fn pack(values: &[u32], bits: u32, capacity: usize) -> Self {
        let mut out = PackedBuilder::with_capacity(capacity, bits);
        out.extend(values.iter().copied());
        assert_eq!(out.len(), values.len());
        out.finish()
    }

    /// Value `i`.
    #[inline]
    pub(crate) fn get(&self, i: usize) -> u32 {
        debug_assert!(i < self.len, "index {i} past {}", self.len);
        let bit = i as u64 * u64::from(self.bits);
        let byte = (bit >> 3) as usize;
        let bytes = self.bytes.as_slice();
        let w = u64::from_le_bytes(bytes[byte..byte + 8].try_into().expect("8 bytes"));
        ((w >> (bit & 7)) & self.mask) as u32
    }

    /// Whether this array is a window of a mapping made without its pages
    /// faulted in, whose reads may wait for the disk.
    pub(crate) fn is_lazy(&self) -> bool {
        match &self.bytes {
            Bytes::Owned(_) => false,
            #[cfg(feature = "mmap")]
            Bytes::Mapped { lazy, .. } => *lazy,
        }
    }

    /// Ask the kernel to start reading values `lo..hi` from the file, where
    /// this array is a window of a mapping made without its pages faulted
    /// in (`madvise(MADV_WILLNEED)`): the call returns at once and the
    /// reads go on behind it, so that many asked for together are read in
    /// parallel instead of one fault at a time. Nothing otherwise, and a
    /// refusal is ignored: the values arrive when read either way.
    pub(crate) fn will_need(&self, lo: usize, hi: usize) {
        #[cfg(all(feature = "mmap", unix))]
        if let Bytes::Mapped {
            map,
            start,
            len,
            lazy: true,
        } = &self.bytes
        {
            let bits = u64::from(self.bits);
            let first = (lo as u64 * bits / 8) as usize;
            let last = ((hi as u64 * bits).div_ceil(8) as usize + Self::SLACK).min(*len);
            if first < last {
                let _ = map.advise_range(memmap2::Advice::WillNeed, start + first, last - first);
            }
        }
        #[cfg(not(all(feature = "mmap", unix)))]
        let _ = (self, lo, hi);
    }

    /// The values behind one borrow of the bytes, for loops that read many:
    /// where the bytes live is decided once rather than per value.
    #[inline]
    pub(crate) fn view(&self) -> View<'_> {
        View {
            bytes: self.bytes.as_slice(),
            bits: u64::from(self.bits),
            mask: self.mask,
            len: self.len,
        }
    }

    /// Entries a range must have before it is decoded in blocks: below
    /// this, setting a kernel up costs more than the values it decodes.
    pub(crate) const BLOCK_MIN: usize = 4;

    pub(crate) const fn len(&self) -> usize {
        self.len
    }

    pub(crate) const fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub(crate) const fn bits(&self) -> u32 {
        self.bits
    }

    /// Bits of data: the values times their width.
    #[inline]
    pub(crate) const fn bit_len(&self) -> u64 {
        self.len as u64 * self.bits as u64
    }

    /// The data bytes and the slack after them: what a reader that loads
    /// a window at a time reads from.
    #[inline]
    pub(crate) fn raw(&self) -> &[u8] {
        self.bytes.as_slice()
    }

    /// The data bytes, without the slack.
    #[cfg(any(feature = "std", test))]
    pub(crate) fn data(&self) -> &[u8] {
        &self.bytes.as_slice()[..Self::data_len(self.len, self.bits)]
    }

    /// Bytes owned on the heap; a mapped array owns none.
    pub(crate) fn heap_bytes(&self) -> usize {
        self.bytes.heap_bytes()
    }

    /// Values `range`, in order.
    #[inline]
    pub(crate) fn iter(&self, range: Range<usize>) -> impl ExactSizeIterator<Item = u32> + '_ {
        range.map(move |i| self.get(i))
    }
}

/// A cursor over a [`Packed`] array in blocks of [`LANES`] values
/// (see [`Packed::blocks`]).
pub(crate) struct Blocks<'a, K> {
    bytes: &'a [u8],
    kernel: K,
    /// Byte the next block's first value starts in.
    byte: usize,
    /// Bytes per block.
    step: usize,
}

impl<K: Fn(&[u8; WINDOW]) -> [u32; LANES]> Blocks<'_, K> {
    /// Decode blocks into `out`, one each, for as many as there are slots or
    /// windows, and return how many: fewer than the slots only within a
    /// window of the end of the bytes.
    ///
    /// The windows are taken from a slice that shrinks by a block's bytes
    /// each time, so that a window is found by one comparison of the
    /// slice's length and the step needs none.
    #[inline(always)]
    pub(crate) fn fill(&mut self, out: &mut [[u32; LANES]]) -> usize {
        // A block is at most a window of bytes, so the step stays inside
        // what is left of a slice that holds a window.
        let step = self.step.min(WINDOW);
        let Some(mut rest) = self.bytes.get(self.byte..) else {
            return 0;
        };
        let mut done = 0;
        for slot in out {
            let Some(window) = rest.first_chunk::<WINDOW>() else {
                break;
            };
            *slot = (self.kernel)(window);
            rest = &rest[step..];
            done += 1;
        }
        self.byte += done * self.step;
        done
    }

    /// The next [`LANES`] values, or `None` within a window of the end of
    /// the bytes, where the caller reads what is left one value at a
    /// time. Lanes past the array's length hold no particular value.
    #[inline(always)]
    pub(crate) fn next(&mut self) -> Option<[u32; LANES]> {
        let window = self.bytes.get(self.byte..)?.first_chunk::<WINDOW>()?;
        self.byte += self.step;
        Some((self.kernel)(window))
    }
}

/// A borrowed [`Packed`]: the same values, with the bytes already located.
#[derive(Clone, Copy)]
pub(crate) struct View<'a> {
    bytes: &'a [u8],
    bits: u64,
    mask: u64,
    len: usize,
}

impl<'a> View<'a> {
    /// Value `i`.
    #[inline]
    pub(crate) fn get(&self, i: usize) -> u32 {
        debug_assert!(i < self.len, "index {i} past {}", self.len);
        (self.window(i as u64 * self.bits) & self.mask) as u32
    }

    /// Bits per value: no value has more.
    #[inline]
    pub(crate) const fn bits(&self) -> u32 {
        self.bits as u32
    }

    /// The data bytes and the slack after them: what a reader that loads
    /// a window at a time reads from.
    #[inline]
    pub(crate) fn raw(&self) -> &'a [u8] {
        self.bytes
    }

    /// Call `f` with entries `lo..hi` in order. A streaming decode: one
    /// word load every few entries instead of one per entry, and no
    /// per-entry bounds check.
    #[inline]
    pub(crate) fn for_each(&self, lo: usize, hi: usize, mut f: impl FnMut(u32)) {
        debug_assert!(lo <= hi && hi <= self.len, "{lo}..{hi} past {}", self.len);
        if lo >= hi {
            return;
        }
        let bits = self.bits;
        let mask = self.mask;
        let start = lo as u64 * bits;
        let mut byte = (start >> 3) as usize;
        // Bits of the word already consumed; at most 32 at the top of the
        // loop, so a 32-bit entry always lies inside the word.
        let mut shift = start & 7;
        let bytes = self.bytes;
        let mut w = u64::from_le_bytes(bytes[byte..byte + 8].try_into().expect("8 bytes"));
        for _ in lo..hi {
            f(((w >> shift) & mask) as u32);
            shift += bits;
            if shift > 32 {
                byte += (shift >> 3) as usize;
                shift &= 7;
                w = u64::from_le_bytes(bytes[byte..byte + 8].try_into().expect("8 bytes"));
            }
        }
    }

    /// A cursor over the entries from `at` on in blocks of [`LANES`], if
    /// `decoder` has a kernel for this width.
    #[inline(always)]
    pub(crate) fn blocks<D: Decoder>(
        &self,
        at: usize,
        decoder: D,
    ) -> Option<Blocks<'a, D::Kernel>> {
        debug_assert!(at <= self.len, "{at} past {}", self.len);
        let start = at as u64 * self.bits;
        let kernel = decoder.kernel(self.bits as u32, (start & 7) as usize)?;
        Some(Blocks {
            bytes: self.bytes,
            kernel,
            byte: (start >> 3) as usize,
            // A block of eight values is `bits` whole bytes.
            step: self.bits as usize,
        })
    }

    /// Call `f` with entries `lo..hi` in blocks of up to [`LANES`], as far
    /// as `decoder` has a kernel for them, and return the entry it stopped
    /// at: `hi`, or an earlier one the caller reads the rest from.
    ///
    /// `f` gets the index of the block's first entry, the block, and how
    /// many of its lanes are entries of the range (all of them but in the
    /// last block); the other lanes hold no particular value. Nothing is
    /// decoded this way without a kernel, for a range shorter than
    /// [`Packed::BLOCK_MIN`], or within a window of the array's end.
    #[inline(always)]
    pub(crate) fn for_each_block<D: Decoder>(
        &self,
        lo: usize,
        hi: usize,
        decoder: D,
        mut f: impl FnMut(usize, &[u32; LANES], usize),
    ) -> usize {
        debug_assert!(lo <= hi && hi <= self.len, "{lo}..{hi} past {}", self.len);
        if hi - lo < Packed::BLOCK_MIN {
            return lo;
        }
        let Some(mut blocks) = self.blocks(lo, decoder) else {
            return lo;
        };
        let mut i = lo;
        while i < hi {
            let Some(block) = blocks.next() else { break };
            let n = (hi - i).min(LANES);
            f(i, &block, n);
            i += n;
        }
        i
    }

    /// Append entries `lo..hi` to `buf`, which holds `filled` entries, as
    /// `decoder` decodes them: in blocks where it has a kernel and as a
    /// stream otherwise. Whenever a block no longer fits, `f` is called with
    /// the entries held and the buffer starts again; the entries left
    /// at the end are the caller's.
    ///
    /// The whole blocks are decoded straight into the buffer a stretch at a
    /// time, with nothing between them but the kernel; what is left of the
    /// range (a last, partial block, or the values within a window of the
    /// array's end) is decoded after them.
    #[inline(always)]
    pub(crate) fn fill_chunks<D: Decoder, const N: usize>(
        &self,
        lo: usize,
        hi: usize,
        decoder: D,
        buf: &mut [u32; N],
        filled: &mut usize,
        mut f: impl FnMut(&[u32]),
    ) {
        const { assert!(N >= LANES) };
        debug_assert!(lo <= hi && hi <= self.len, "{lo}..{hi} past {}", self.len);
        debug_assert!(*filled <= N, "{filled} entries in a buffer of {N}");
        let (mut at, mut left) = (lo, hi - lo);
        let blocks = if left >= Packed::BLOCK_MIN {
            self.blocks(lo, decoder)
        } else {
            None
        };
        if let Some(mut blocks) = blocks {
            while left >= LANES {
                if N - *filled < LANES {
                    f(&buf[..*filled]);
                    *filled = 0;
                }
                let (_, room) = buf.split_at_mut(*filled);
                let (room, _) = room.as_chunks_mut::<LANES>();
                let take = room.len().min(left / LANES);
                let done = blocks.fill(&mut room[..take]);
                *filled += done * LANES;
                left -= done * LANES;
                at += done * LANES;
                if done < take {
                    break;
                }
            }
            if 0 < left && left < LANES {
                if N - *filled < LANES {
                    f(&buf[..*filled]);
                    *filled = 0;
                }
                if let Some(block) = blocks.next() {
                    buf[*filled..*filled + LANES].copy_from_slice(&block);
                    *filled += left;
                    at += left;
                }
            }
        }
        self.for_each(at, hi, |v| {
            if *filled == N {
                f(&buf[..]);
                *filled = 0;
            }
            buf[*filled] = v;
            *filled += 1;
        });
    }

    /// Call `f` with entries `lo..hi` in order, decoded in blocks where
    /// `decoder` has a kernel and as a stream ([`Packed::for_each`])
    /// otherwise.
    #[inline(always)]
    pub(crate) fn for_each_in<D: Decoder>(
        &self,
        lo: usize,
        hi: usize,
        decoder: D,
        mut f: impl FnMut(u32),
    ) {
        let rest = self.for_each_block(
            lo,
            hi,
            decoder,
            // Left to itself the inliner keeps a larger `f` out of the
            // caller, and with it this closure: outside the function that
            // enabled the kernel's instructions a block costs calls.
            #[inline(always)]
            |_, block, n| {
                if n == LANES {
                    // The common block, with a loop of fixed length.
                    for &v in block {
                        f(v);
                    }
                } else {
                    for &v in &block[..n] {
                        f(v);
                    }
                }
            },
        );
        self.for_each(rest, hi, f);
    }

    /// First index in `lo..hi` whose value fails `pred`, or `hi`; the
    /// values in the range must be partitioned by `pred`.
    #[inline]
    pub(crate) fn partition_point(
        &self,
        mut lo: usize,
        mut hi: usize,
        pred: impl Fn(u32) -> bool,
    ) -> usize {
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if pred(self.get(mid)) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }
    /// The bits from position `bit` on, in the low end of a word: at least
    /// 57 of them are data (or slack past the last value).
    #[inline]
    fn window(&self, bit: u64) -> u64 {
        let byte = (bit >> 3) as usize;
        let w = u64::from_le_bytes(self.bytes[byte..byte + 8].try_into().expect("8 bytes"));
        w >> (bit & 7)
    }
}

/// Appends values of one width and finishes into a [`Packed`].
///
/// Values gather in a 64-bit accumulator that is written out 32 bits at a
/// time, so a push is a shift and an or rather than a load, a merge and a
/// store on bytes the previous push has just written.
pub(crate) struct PackedBuilder {
    bytes: Vec<u8>,
    /// Bits appended but not yet written: the low `fill` bits, `fill < 32`.
    acc: u64,
    fill: u32,
    bits: u32,
    mask: u64,
    /// Values appended so far.
    len: usize,
}

impl PackedBuilder {
    /// Room for `len` values of `bits`; appends past it grow the buffer.
    pub(crate) fn with_capacity(len: usize, bits: u32) -> Self {
        assert!(bits <= u32::BITS, "width of {bits} bits is above 32");
        let room = Packed::data_len(len, bits).saturating_add(Packed::SLACK);
        Self {
            bytes: Vec::with_capacity(room),
            acc: 0,
            fill: 0,
            bits,
            mask: mask_of(bits),
            len: 0,
        }
    }

    /// Values appended so far.
    pub(crate) const fn len(&self) -> usize {
        self.len
    }

    /// Append `values`, each of which must fit the width.
    ///
    /// The accumulator is a local for the length of the loop, so it stays
    /// in registers; keep a caller's loop to one `extend` at a time.
    #[inline]
    pub(crate) fn extend(&mut self, values: impl Iterator<Item = u32>) {
        let (mut acc, mut fill, mut pushed) = (self.acc, self.fill, 0usize);
        for v in values {
            debug_assert!(
                u64::from(v) <= self.mask,
                "{v} does not fit {} bits",
                self.bits
            );
            // Masked as well as asserted: a value too wide for the width
            // must not spill into its neighbours in a release build. At
            // most 31 pending bits and 32 new ones, so nothing is lost.
            acc |= (u64::from(v) & self.mask) << fill;
            fill += self.bits;
            if fill >= u32::BITS {
                self.bytes.extend_from_slice(&(acc as u32).to_le_bytes());
                acc >>= u32::BITS;
                fill -= u32::BITS;
            }
            pushed += 1;
        }
        (self.acc, self.fill) = (acc, fill);
        self.len += pushed;
    }

    /// Append the low `n` bits of `v` (at most 32) to an array of single
    /// bits, as `n` values: how a bit stream of fields of varying widths
    /// is written.
    #[inline]
    pub(crate) fn push_bits(&mut self, v: u64, n: u32) {
        debug_assert_eq!(self.bits, 1, "fields go into an array of single bits");
        debug_assert!(n <= u32::BITS, "a field of {n} bits");
        self.put(v, n);
        self.len += n as usize;
    }

    /// Add the low `n` bits of `v` (at most 32) to the pending ones, and
    /// write out 32 of them once there are that many.
    #[inline]
    fn put(&mut self, v: u64, n: u32) {
        // At most 31 pending bits and 32 new ones, so nothing is lost.
        self.acc |= (v & mask_of(n)) << self.fill;
        self.fill += n;
        if self.fill >= u32::BITS {
            self.bytes
                .extend_from_slice(&(self.acc as u32).to_le_bytes());
            self.acc >>= u32::BITS;
            self.fill -= u32::BITS;
        }
    }

    /// Append values `lo..hi` of `src`.
    ///
    /// At the same width a stretch of values is never decoded: its bits
    /// are copied from wherever they start in `src` to wherever this array
    /// ends. Decoding is the only way across widths, and the cheaper one
    /// for a few values.
    ///
    /// Forced inline: a merge of small segments calls this twice per run
    /// for one or two values, and as a call of its own the entry and exit
    /// cost more than the values. The copy of a long stretch stays out of
    /// line.
    #[inline(always)]
    pub(crate) fn extend_from(&mut self, src: View<'_>, lo: usize, hi: usize) {
        debug_assert!(lo <= hi && hi <= src.len, "{lo}..{hi} past {}", src.len);
        if src.bits == u64::from(self.bits) && hi - lo >= Self::COPY_MIN {
            self.extend_bits(src, lo, hi);
        } else {
            self.extend((lo..hi).map(|i| src.get(i)));
        }
    }

    /// Values from which a stretch is copied as bits rather than decoded.
    const COPY_MIN: usize = 4;

    /// Append the bits of values `lo..hi` of `src`, which has this
    /// builder's width, 32 at a time.
    ///
    /// The destination grows once, by exactly the whole words, and the
    /// words are written in place: its length changes once per stretch,
    /// and no buffer of a fixed size is cleared for a short one.
    #[inline(never)]
    fn extend_bits(&mut self, src: View<'_>, lo: usize, hi: usize) {
        let total = (hi - lo) as u64 * src.bits;
        let mut bit = lo as u64 * src.bits;
        // Whole 32-bit steps leave the count of pending bits as it is.
        let (mut acc, fill) = (self.acc, self.fill);
        let steps = (total / u64::from(u32::BITS)) as usize;
        let at = self.bytes.len();
        self.bytes.resize(at + 4 * steps, 0);
        for out in self.bytes[at..].as_chunks_mut::<4>().0 {
            acc |= (src.window(bit) & u64::from(u32::MAX)) << fill;
            *out = (acc as u32).to_le_bytes();
            acc >>= u32::BITS;
            bit += u64::from(u32::BITS);
        }
        (self.acc, self.len) = (acc, self.len + (hi - lo));
        let rest = (total % u64::from(u32::BITS)) as u32;
        if rest > 0 {
            self.put(src.window(bit), rest);
        }
    }

    /// Write out the pending bits and the slack, and drop the capacity
    /// beyond them: a capacity hint can overshoot.
    pub(crate) fn finish(mut self) -> Packed {
        let pending = self.fill.div_ceil(8) as usize;
        self.bytes
            .extend_from_slice(&self.acc.to_le_bytes()[..pending]);
        // A hard check, once per array: a count of bits that wrapped a
        // 32-bit `usize` (a gap-coded stream of 512 MiB) must not become a
        // snapshot that names fewer values than it holds.
        assert_eq!(
            self.bytes.len(),
            Packed::data_len(self.len, self.bits),
            "the values counted are the bytes written"
        );
        self.bytes.resize(self.bytes.len() + Packed::SLACK, 0);
        self.bytes.shrink_to_fit();
        Packed::new(Bytes::Owned(self.bytes), self.len, self.bits)
    }
}

impl Default for Packed {
    fn default() -> Self {
        PackedBuilder::with_capacity(0, 0).finish()
    }
}

impl PartialEq for Packed {
    /// Same values, whatever the widths.
    fn eq(&self, other: &Self) -> bool {
        self.len == other.len && self.iter(0..self.len).eq(other.iter(0..other.len))
    }
}

impl Eq for Packed {}

impl fmt::Debug for Packed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Packed")
            .field("len", &self.len)
            .field("bits", &self.bits)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::test_util::Rng;
    use alloc::format;
    use core::iter::once;

    /// `n` random values of at most `bits` bits.
    fn random(rng: &mut Rng, n: usize, bits: u32) -> Vec<u32> {
        (0..n).map(|_| rng.bits(bits)).collect()
    }

    #[test]
    fn round_trips_every_width() {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        for bits in 0..=32u32 {
            let values = random(&mut rng, 1_000, bits);
            // Through a small capacity, so pushes grow the buffer.
            let p = Packed::pack(&values, bits, 3);
            assert_eq!(p.len(), values.len());
            assert_eq!(p.bits(), bits);
            assert_eq!(p.iter(0..p.len()).collect::<Vec<_>>(), values);
            assert_eq!(p.data().len(), Packed::data_len(values.len(), bits));
            assert_eq!(p.heap_bytes(), p.data().len() + Packed::SLACK);
            let back = Packed::from_bytes(p.data().to_vec(), values.len(), bits).unwrap();
            assert_eq!(back, p);
            assert_eq!(back.iter(0..back.len()).max(), values.iter().copied().max());
            // A count the bytes cannot hold is refused (width 0 holds any).
            if bits > 0 {
                assert!(Packed::from_bytes(p.data().to_vec(), values.len() + 64, bits).is_none());
            }
        }
        assert!(Packed::from_bytes(Vec::new(), 0, 33).is_none());
        assert_eq!(Packed::bits_for(0), 0);
        assert_eq!(Packed::bits_for(1), 1);
        assert_eq!(Packed::bits_for(u32::MAX), 32);
    }

    /// Values appended in several calls, decoded or as raw bits, pack
    /// exactly as they do in one: every width, every alignment of the
    /// source range and of the destination's end.
    #[test]
    fn appends_resume_where_the_last_one_stopped() {
        let mut rng = Rng(0x1234_5678_9ABC_DEF1);
        for bits in 0..=32u32 {
            let values = random(&mut rng, 300, bits);
            let whole = Packed::pack(&values, bits, values.len());
            // The same width copies bits; a wider destination decodes.
            for out_bits in [bits, 32] {
                let mut b = PackedBuilder::with_capacity(0, out_bits);
                let (mut at, mut step) = (0, 0);
                while at < values.len() {
                    // Stretches of 0, 1, 2, ... values, alternately decoded
                    // and copied from the packed source.
                    let to = (at + step).min(values.len());
                    if step % 2 == 0 {
                        b.extend(values[at..to].iter().copied());
                    } else {
                        b.extend_from(whole.view(), at, to);
                    }
                    (at, step) = (to, step + 1);
                }
                assert_eq!(b.len(), values.len());
                let got = b.finish();
                assert_eq!(got.bits(), out_bits);
                assert_eq!(got, whole, "{bits} bits into {out_bits}");
                if out_bits == bits {
                    assert_eq!(got.data(), whole.data(), "{bits} bits");
                }
            }
        }
    }

    /// Stretches long enough to be copied a word at a time, and longer
    /// than one stack block of words, from every bit offset in the source
    /// to every bit offset in the destination.
    #[test]
    fn long_stretches_copy_as_they_decode() {
        let mut rng = Rng(0x0DDB_A110_5EED_1234);
        for bits in [1u32, 3, 7, 8, 13, 15, 17, 24, 31, 32] {
            let values = random(&mut rng, 5_000, bits);
            let whole = Packed::pack(&values, bits, values.len());
            for lead in 0..9 {
                for (lo, hi) in [
                    (0, 5_000),
                    (lead, 4_999),
                    (3 * lead, 40),
                    (17, 17 + 40 * lead),
                ] {
                    let hi = hi.max(lo);
                    let mut b = PackedBuilder::with_capacity(0, bits);
                    b.extend(values[..lead].iter().copied());
                    b.extend_from(whole.view(), lo, hi);
                    // A value after the stretch shows where it left the
                    // pending bits.
                    b.extend(once(values[0]));
                    let want: Vec<u32> = values[..lead]
                        .iter()
                        .chain(&values[lo..hi])
                        .chain(&values[..1])
                        .copied()
                        .collect();
                    let got = b.finish();
                    assert_eq!(got.len(), want.len());
                    assert_eq!(
                        got.data(),
                        Packed::pack(&want, bits, 0).data(),
                        "{bits} bits, {lead} before, {lo}..{hi}"
                    );
                }
            }
        }
    }

    #[test]
    fn for_each_matches_get_at_every_width() {
        let mut rng = Rng(0x2545_F491_4F6C_DD1D);
        for bits in [0u32, 1, 7, 13, 17, 24, 31, 32] {
            let values = random(&mut rng, 500, bits);
            let p = Packed::pack(&values, bits, values.len());
            for (lo, hi) in [
                (0, 0),
                (0, 1),
                (0, 500),
                (3, 4),
                (5, 499),
                (123, 321),
                (499, 500),
            ] {
                let mut got = Vec::new();
                p.view().for_each(lo, hi, |v| got.push(v));
                assert_eq!(got, values[lo..hi], "bits {bits}, {lo}..{hi}");
            }
        }
    }

    /// Fills a buffer of `N` through whatever decoder it is given, from a
    /// buffer already holding `lead` marker values.
    struct Fill<'a, const N: usize> {
        view: View<'a>,
        lo: usize,
        hi: usize,
        lead: usize,
    }

    impl<const N: usize> crate::codec::simd::Pass for Fill<'_, N> {
        type Out = Vec<u32>;

        #[inline(always)]
        fn run<D: Decoder>(self, decoder: D) -> Vec<u32> {
            let mut buf = [0u32; N];
            for (i, slot) in buf[..self.lead].iter_mut().enumerate() {
                *slot = MARK + i as u32;
            }
            let mut filled = self.lead;
            let mut got = Vec::new();
            self.view
                .fill_chunks(self.lo, self.hi, decoder, &mut buf, &mut filled, |held| {
                    got.extend_from_slice(held);
                });
            got.extend_from_slice(&buf[..filled]);
            got
        }
    }

    /// A value no entry of the arrays below can be, as bits 0 to 24 only.
    const MARK: u32 = 1 << 30;

    /// Every entry of the range comes out once and in order, between the
    /// ones the buffer held to begin with, however the range falls on
    /// blocks and however full the buffer is.
    fn fill_chunks_agrees<const N: usize>() {
        use crate::codec::simd::{self, Pass, Scalar};

        let mut rng = Rng(0x00F1_11C4);
        for bits in [0u32, 1, 7, 13, 17, 24] {
            let values = random(&mut rng, 700, bits);
            let p = Packed::pack(&values, bits, values.len());
            for (lo, hi) in [
                (0, 0),
                (0, 1),
                (0, 7),
                (0, 8),
                (0, 9),
                (3, 4),
                (3, 50),
                (8, 16),
                (5, 699),
                (123, 321),
                (0, 700),
                (690, 700),
                (699, 700),
                (400, 400),
            ] {
                for lead in [0, 1, N / 2, N - LANES, N - LANES + 1, N - 1, N] {
                    let want: Vec<u32> = (0..lead as u32)
                        .map(|i| MARK + i)
                        .chain(values[lo..hi].iter().copied())
                        .collect();
                    let fill = || Fill::<N> {
                        view: p.view(),
                        lo,
                        hi,
                        lead,
                    };
                    let what = format!("{bits} bits, {lo}..{hi}, {lead} held of {N}");
                    assert_eq!(fill().run(Scalar), want, "scalar, {what}");
                    assert_eq!(simd::run(fill()), want, "picked, {what}");
                }
            }
        }
    }

    #[test]
    fn fill_chunks_matches_for_each_through_small_and_large_buffers() {
        fill_chunks_agrees::<8>();
        fill_chunks_agrees::<16>();
        fill_chunks_agrees::<24>();
        fill_chunks_agrees::<512>();
    }

    #[test]
    fn partition_point_and_value_equality() {
        let p = Packed::from_values(&[1, 3, 3, 3, 8, 9]);
        assert_eq!(p.view().partition_point(0, 6, |x| x < 3), 1);
        assert_eq!(p.view().partition_point(1, 6, |x| x == 3), 4);
        assert_eq!(p.view().partition_point(0, 6, |x| x < 100), 6);
        assert_eq!(p.view().partition_point(2, 2, |_| true), 2);
        let wide = Packed::pack(&[1, 3, 3, 3, 8, 9], 32, 6);
        assert_eq!(p, wide);
        assert_ne!(p, Packed::from_values(&[1, 3, 3, 3, 8]));
        assert!(Packed::default().is_empty());
        assert!(alloc::format!("{p:?}").starts_with("Packed { len: 6, bits: 4"));
    }

    /// A value wider than the width is a caller bug (asserted in debug);
    /// in release it is masked rather than spilled into its neighbours.
    #[test]
    #[cfg_attr(debug_assertions, should_panic(expected = "does not fit 4 bits"))]
    fn push_masks_a_value_wider_than_the_width() {
        let p = Packed::pack(&[0xF, 0x1F5, 0x3], 4, 3);
        assert_eq!(p.iter(0..3).collect::<Vec<_>>(), [0xF, 0x5, 0x3]);
    }
}
