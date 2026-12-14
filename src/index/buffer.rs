//! The write buffer: the references added since the last flush, kept in a
//! table that every clone of the catalog reads and one of them appends to.
//!
//! A catalog that adds a reference to a segment builds a segment for it
//! and merges it into the tail, and every posting is merged again each
//! time the tail doubles: about twenty times over the life of a large
//! catalog, the first ten of them while the segments are small and cost
//! the most per posting. A buffer takes a reference's rows with a few
//! stores each, and once it holds its limit the catalog builds one segment
//! of all of them (see [`Catalog::set_buffer_limit`]).
//!
//! A search finds a hash's buffered postings through a chain per bucket of
//! hashes, newest first, and builds a small segment of what it found for
//! the passes to read with the catalog's own.
//!
//! [`Catalog::set_buffer_limit`]: crate::Catalog::set_buffer_limit

use alloc::boxed::Box;

use crate::Posting;

use super::catalog::Shared;

use word::Word;

/// A `u32` one thread writes while others read it: an atomic where the
/// target has them, a cell otherwise (a catalog is then neither `Send`
/// nor `Sync`, so no other thread reads it).
#[cfg(target_has_atomic = "ptr")]
mod word {
    use core::sync::atomic::{AtomicU32, Ordering};

    #[derive(Default)]
    pub(super) struct Word(AtomicU32);

    impl Word {
        #[inline]
        pub(super) fn get(&self) -> u32 {
            self.0.load(Ordering::Relaxed)
        }

        #[inline]
        pub(super) fn set(&self, value: u32) {
            self.0.store(value, Ordering::Relaxed);
        }

        /// A value [`Word::publish`] stored, with every store the
        /// publishing thread made before it.
        #[inline]
        pub(super) fn get_published(&self) -> u32 {
            self.0.load(Ordering::Acquire)
        }

        /// Store `value` after every store this thread made before.
        #[inline]
        pub(super) fn publish(&self, value: u32) {
            self.0.store(value, Ordering::Release);
        }

        /// Move from `from` to `to`, unless the value is no longer `from`.
        #[inline]
        pub(super) fn claim(&self, from: u32, to: u32) -> bool {
            self.0
                .compare_exchange(from, to, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
        }
    }
}

#[cfg(not(target_has_atomic = "ptr"))]
mod word {
    use core::cell::Cell;

    #[derive(Default)]
    pub(super) struct Word(Cell<u32>);

    impl Word {
        #[inline]
        pub(super) fn get(&self) -> u32 {
            self.0.get()
        }

        #[inline]
        pub(super) fn set(&self, value: u32) {
            self.0.set(value);
        }

        #[inline]
        pub(super) fn get_published(&self) -> u32 {
            self.0.get()
        }

        #[inline]
        pub(super) fn publish(&self, value: u32) {
            self.0.set(value);
        }

        #[inline]
        pub(super) fn claim(&self, from: u32, to: u32) -> bool {
            let claimed = self.0.get() == from;
            if claimed {
                self.0.set(to);
            }
            claimed
        }
    }
}

/// The fields of a buffered posting, in the order a row holds them.
const HASH: usize = 0;
const REFERENCE: usize = 1;
const TIME: usize = 2;
/// One more than the index of the posting before it in its bucket, or 0
/// for none.
const NEXT: usize = 3;

/// The most postings a buffer holds: rows are numbered from 1 in a `u32`.
pub(crate) const MAX_BUFFER: usize = 1 << 30;

/// Postings the first table of a buffer has room for. A table that fills
/// before the limit is copied to one twice as large, so a large limit
/// costs memory only once the postings come.
const FIRST_TABLE: usize = 1 << 16;

/// The postings of one buffer, written once each, in the order they were
/// added.
struct Table {
    rows: Box<[[Word; 4]]>,
    /// Per bucket, one more than the index of its newest posting, or 0.
    heads: Box<[Word]>,
    /// Postings written so far: a catalog appends only where its own
    /// postings end and this says the table ends, so that of two clones
    /// that hold the same postings, only one writes after them.
    written: Word,
    /// Shift that takes a scrambled hash to its bucket.
    shift: u32,
}

impl Table {
    /// Room for `capacity` postings, at least one.
    fn new(capacity: usize) -> Self {
        let capacity = capacity.clamp(1, MAX_BUFFER);
        // About one posting per bucket when full: a search walks one or two
        // rows per hash it looks up, and the heads take 4 bytes a posting.
        let buckets = capacity.next_power_of_two().max(2);
        Self {
            rows: core::iter::repeat_with(Default::default)
                .take(capacity)
                .collect(),
            heads: core::iter::repeat_with(Word::default)
                .take(buckets)
                .collect(),
            written: Word::default(),
            shift: u32::BITS - buckets.trailing_zeros(),
        }
    }

    /// The bucket of `hash`: its bits scrambled, since a fingerprinter's
    /// hashes crowd into parts of their range.
    #[inline]
    fn bucket(&self, hash: u32) -> usize {
        (hash.wrapping_mul(0x9E37_79B1) >> self.shift) as usize
    }

    fn capacity(&self) -> usize {
        self.rows.len()
    }

    /// Write posting `at` and make it the newest of its bucket. Only the
    /// catalog that claimed `at` calls this.
    #[inline]
    fn put(&self, at: usize, hash: u32, reference: u32, time: u32) {
        let row = &self.rows[at];
        row[HASH].set(hash);
        row[REFERENCE].set(reference);
        row[TIME].set(time);
        let head = &self.heads[self.bucket(hash)];
        row[NEXT].set(head.get());
        // A reader that sees the new head sees the row it names, and every
        // row the chain leads on to.
        head.publish(at as u32 + 1);
    }

    fn posting(&self, at: usize) -> Posting {
        let row = &self.rows[at];
        Posting::new(row[HASH].get(), row[REFERENCE].get(), row[TIME].get())
    }
}

/// The write buffer of a catalog: its limit, and the first `len` postings
/// of a table it may share with its clones.
#[derive(Clone, Default)]
pub(crate) struct Buffer {
    /// Postings the buffer holds before the catalog flushes it, or `None`
    /// for no buffer.
    limit: Option<usize>,
    table: Option<Shared<Table>>,
    /// Postings of `table` this catalog holds.
    len: usize,
}

impl Buffer {
    pub(crate) fn limit(&self) -> Option<usize> {
        self.limit
    }

    /// Set the limit, capped at [`MAX_BUFFER`]; `Some(0)` is no buffer.
    /// The caller flushes first a buffer the new limit no longer allows.
    pub(crate) fn set_limit(&mut self, limit: Option<usize>) {
        self.limit = limit.filter(|&l| l > 0).map(|l| l.min(MAX_BUFFER));
    }

    /// Postings buffered.
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Whether a reference of `rows` rows goes to the buffer, which it
    /// does when it is smaller than the limit.
    pub(crate) fn takes(&self, rows: usize) -> bool {
        self.limit.is_some_and(|limit| rows < limit)
    }

    /// Whether `rows` more fit before the limit.
    pub(crate) fn fits(&self, rows: usize) -> bool {
        self.limit
            .is_some_and(|limit| self.len.saturating_add(rows) <= limit)
    }

    /// Append reference `id`'s `(hash, time)` rows, `n` of them. The
    /// caller checked that they fit.
    pub(crate) fn push(&mut self, id: u32, n: usize, rows: impl Iterator<Item = (u32, u32)>) {
        debug_assert!(self.fits(n), "the caller flushes a full buffer first");
        let at = self.len;
        let end = at + n;
        let table = self.claim(end);
        let mut i = at;
        for (hash, time) in rows.take(n) {
            table.put(i, hash, id, time);
            i += 1;
        }
        debug_assert_eq!(i, end, "the rows the caller counted");
        self.len = end;
    }

    /// The table, with postings `len..end` claimed for this catalog: its
    /// own while it has room and no clone wrote after the postings they
    /// share, or else a copy of the postings this catalog holds in a
    /// larger one.
    fn claim(&mut self, end: usize) -> &Table {
        let (at, to) = (self.len as u32, end as u32);
        let owned = self
            .table
            .as_deref()
            .is_some_and(|table| end <= table.capacity() && table.written.claim(at, to));
        if !owned {
            let grown = self
                .table
                .as_deref()
                .map_or(0, |table| table.capacity().saturating_mul(2));
            let limit = self.limit.unwrap_or(end);
            let table = Table::new(grown.max(FIRST_TABLE).min(limit).max(end));
            if let Some(old) = self.table.as_deref() {
                for k in 0..self.len {
                    let p = old.posting(k);
                    table.put(k, p.hash, p.reference, p.time);
                }
            }
            table.written.set(to);
            self.table = Some(Shared::new(table));
        }
        self.table.as_deref().expect("claimed just now")
    }

    /// Forget every posting; the table goes when no clone holds it.
    pub(crate) fn clear(&mut self) {
        self.table = None;
        self.len = 0;
    }

    /// Call `visit` with the reference and time of every buffered posting
    /// of `hash`, newest first.
    #[inline]
    pub(crate) fn for_each(&self, hash: u32, mut visit: impl FnMut(u32, u32)) {
        let Some(table) = self.table.as_deref() else {
            return;
        };
        let mut next = table.heads[table.bucket(hash)].get_published();
        while next != 0 {
            let at = next as usize - 1;
            let row = &table.rows[at];
            // Rows a clone wrote after this catalog's are passed over.
            if at < self.len && row[HASH].get() == hash {
                visit(row[REFERENCE].get(), row[TIME].get());
            }
            next = row[NEXT].get();
        }
    }

    /// Every buffered posting, in the order they were added.
    pub(crate) fn postings(&self) -> impl Iterator<Item = Posting> + '_ {
        self.table
            .iter()
            .flat_map(move |table| (0..self.len).map(|at| table.posting(at)))
    }

    /// Heap bytes of the table.
    pub(crate) fn heap_bytes(&self) -> usize {
        self.table.as_deref().map_or(0, |table| {
            table.rows.len() * size_of::<[Word; 4]>() + table.heads.len() * size_of::<Word>()
        })
    }
}

impl core::fmt::Debug for Buffer {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Buffer")
            .field("limit", &self.limit)
            .field("len", &self.len)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::vec::Vec;

    fn found(buffer: &Buffer, hash: u32) -> Vec<(u32, u32)> {
        let mut got = Vec::new();
        buffer.for_each(hash, |r, t| got.push((r, t)));
        got.sort_unstable();
        got
    }

    #[test]
    fn a_hash_finds_its_postings_and_no_other() {
        let mut buffer = Buffer::default();
        buffer.set_limit(Some(64));
        // Hashes that share buckets with a table this small.
        let rows: Vec<(u32, u32)> = (0..20u32).map(|i| (i % 7, i)).collect();
        buffer.push(3, rows.len(), rows.iter().copied());
        buffer.push(4, 2, [(5, 100), (99, 101)].into_iter());
        for hash in 0..7 {
            let mut want: Vec<(u32, u32)> = rows
                .iter()
                .filter(|&&(h, _)| h == hash)
                .map(|&(_, t)| (3, t))
                .collect();
            if hash == 5 {
                want.push((4, 100));
            }
            want.sort_unstable();
            assert_eq!(found(&buffer, hash), want, "hash {hash}");
        }
        assert_eq!(found(&buffer, 99), [(4, 101)]);
        assert_eq!(found(&buffer, 1234), []);
        assert_eq!(buffer.len(), 22);
        assert_eq!(buffer.postings().count(), 22);
    }

    #[test]
    fn clones_that_both_add_keep_apart() {
        let mut a = Buffer::default();
        a.set_limit(Some(16));
        a.push(1, 2, [(10, 1), (11, 2)].into_iter());
        let mut b = a.clone();
        let c = a.clone();
        a.push(2, 1, [(10, 5)].into_iter());
        // b holds the postings a holds, so it may not write after them.
        b.push(3, 1, [(10, 7)].into_iter());
        assert_eq!(found(&a, 10), [(1, 1), (2, 5)]);
        assert_eq!(found(&b, 10), [(1, 1), (3, 7)]);
        assert_eq!(found(&c, 10), [(1, 1)], "a clone sees what it held");
        a.push(4, 1, [(11, 9)].into_iter());
        assert_eq!(found(&a, 11), [(1, 2), (4, 9)]);
        assert_eq!(found(&b, 11), [(1, 2)]);
    }

    #[test]
    fn a_raised_limit_moves_the_postings_to_a_larger_table() {
        let mut buffer = Buffer::default();
        buffer.set_limit(Some(2));
        buffer.push(1, 2, [(1, 1), (2, 2)].into_iter());
        buffer.set_limit(Some(8));
        buffer.push(2, 3, [(1, 3), (2, 4), (3, 5)].into_iter());
        assert_eq!(found(&buffer, 1), [(1, 1), (2, 3)]);
        assert_eq!(found(&buffer, 3), [(2, 5)]);
        buffer.clear();
        assert!(buffer.is_empty());
        assert_eq!(found(&buffer, 1), []);
    }

    #[cfg(feature = "std")]
    #[test]
    fn readers_on_other_threads_see_what_their_clone_holds() {
        let mut writer = Buffer::default();
        writer.set_limit(Some(1 << 16));
        std::thread::scope(|s| {
            for round in 0..200u32 {
                writer.push(round, 50, (0..50).map(|i| (i, round)));
                let reader = writer.clone();
                s.spawn(move || {
                    for hash in 0..50 {
                        let got = found(&reader, hash);
                        assert_eq!(
                            got.len(),
                            round as usize + 1,
                            "hash {hash} at round {round}"
                        );
                    }
                });
            }
        });
    }
}
