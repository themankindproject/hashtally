use alloc::vec::Vec;
use core::fmt;

use super::buffer::Buffer;
use crate::{Posting, RefCoding, Segment};

/// Reference-counted segment handle: `Arc` where the target has atomics,
/// `Rc` otherwise (a catalog is then not `Send`).
#[cfg(target_has_atomic = "ptr")]
pub(crate) type Shared<T> = alloc::sync::Arc<T>;
#[cfg(not(target_has_atomic = "ptr"))]
pub(crate) type Shared<T> = alloc::rc::Rc<T>;

/// A merge the catalog's policy asks for, carried out by the caller.
///
/// [`merge_tail_in`] and [`merge_from`] decide when the
/// catalog merges and which parts it merges; a catalog on the heap and one
/// in a directory differ only in the implementation of this trait, so the
/// policy exists once.
pub(crate) trait MergeParts {
    /// Why a merge can fail; a merge in memory cannot.
    type Error;

    /// What a change returns when it needs an id and every one has been
    /// given. A catalog on the heap, whose changes return no error, panics.
    fn exhausted() -> Self::Error;

    /// Merge `sides`, each filtered by its `keep` if it has one, into one
    /// part stored as `coding` says, or `None` when no posting is left.
    ///
    /// The part's range is the one its segment holds, which removals can
    /// make narrower than the union of the sides' ranges: removed
    /// references compacted away leave the range, so later removals are
    /// weighed against the references that are left
    /// ([`Catalog::compaction_due`]).
    fn merge<F: Fn(u32) -> bool + Sync>(
        &mut self,
        sides: &[(&Segment, Option<&F>)],
        coding: RefCoding,
    ) -> Result<Option<Part>, Self::Error>;
}

/// The merge of catalog parts in memory: what a catalog without a
/// directory does.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct InMemory;

impl MergeParts for InMemory {
    type Error = core::convert::Infallible;

    #[cold]
    fn exhausted() -> Self::Error {
        panic!("reference ids exhausted")
    }

    // Nothing a merge in memory returns is an error, so the caller's error
    // path compiles away once this is inlined.
    #[inline(always)]
    fn merge<F: Fn(u32) -> bool + Sync>(
        &mut self,
        sides: &[(&Segment, Option<&F>)],
        coding: RefCoding,
    ) -> Result<Option<Part>, Self::Error> {
        Ok(Part::of_merge(Segment::merge_all(sides, coding)))
    }
}

/// The value of a result that cannot fail, for the in-memory merge.
pub(crate) fn never<T>(result: Result<T, core::convert::Infallible>) -> T {
    let Ok(value) = result;
    value
}

/// A searchable set of references: segments, plus which reference ids are
/// live.
///
/// Reference ids are dense `u32`s. [`CatalogBuilder::add`] and
/// [`Catalog::add`] assign them in order, and they never change or get
/// reused; a catalog snapshot keeps the whole id space
/// ([`Catalog::write_to`](crate::Catalog::write_to), `std`). A removed
/// reference is tombstoned: searches skip it immediately, and its postings
/// leave memory the next time the segment holding them is merged or
/// compacted.
///
/// # Segments
///
/// A catalog keeps a list of immutable segments with geometrically
/// decreasing sizes: each is less than half of the one before it.
/// [`Catalog::add`] builds a one-reference segment and then merges from
/// the tail while a segment is at least half of its predecessor, so a
/// posting takes part in `O(log n)` merges over its life and the list
/// stays about `log2(largest / smallest)` long. A search looks every query
/// hash up in every segment, so call [`Catalog::compact_deltas`] (cheap)
/// or [`Catalog::compact`] (one pass over everything) when the list grows:
/// [`Catalog::compaction_due`] says which, by a [`CompactionPolicy`].
///
/// Segments are shared, so `clone` costs `O(segments + ids)` and the clone
/// keeps the postings alive: a server can clone, compact the clone, and
/// swap it in without blocking searches on the original.
///
/// # Storing the references
///
/// [`Catalog::set_ref_coding`] chooses how the segments the catalog builds
/// and merges store their reference ids: packed, for the fastest searches
/// (the default), or as gaps, for a catalog 12.5 % smaller (see
/// [`RefCoding`]). A segment keeps its coding until a merge rewrites it, so
/// a catalog may hold both for a while; [`Catalog::compact`] rewrites
/// every segment at once. A catalog snapshot records the choice.
///
/// # Memory
///
/// The liveness table costs one byte per id, and a [`Scratch`](crate::Scratch)
/// the address space of another five per id, whether or not the id has
/// postings; of a scratch's, only the pages of ids that searches found
/// votes for take memory.
///
/// A catalog is `Send + Sync` where the target has atomic pointers;
/// searches take `&self`, so threads share one catalog and own a
/// `Scratch` each.
#[derive(Clone, Default)]
pub struct Catalog {
    /// Sizes non-increasing; `parts[0]` is the snapshot when one exists.
    parts: Vec<Part>,
    live: Vec<bool>,
    live_count: usize,
    /// How the segments built and merged from now on store their
    /// references.
    coding: RefCoding,
    /// References removed from the largest segment's id range since it
    /// last held no removed reference: what a full compaction would drop
    /// from it, counted for [`Catalog::compaction_due`].
    base_removed: usize,
    /// The merges of the tail left to run elsewhere: see
    /// [`Catalog::set_merge_limit`].
    deferral: Deferral,
    /// The references added since the last flush, held outside the
    /// segments: see [`Catalog::set_buffer_limit`].
    buffer: Buffer,
}

/// What a catalog keeps of the merges it leaves to another thread.
#[derive(Clone, Debug, Default)]
struct Deferral {
    /// A merge of the tail over this many postings is left for
    /// [`Catalog::take_merge`]; `None` runs every merge inline.
    limit: Option<usize>,
    /// The parts a merge was left for, `first..end` of the parts: they stay
    /// as they are until its result is installed, and the merges of the
    /// tail stop short of them.
    pending: Option<core::ops::Range<usize>>,
    /// The pending merge was handed out.
    taken: bool,
    /// Removals so far, so that an installed merge knows whether a
    /// reference was removed while it ran.
    removals: u64,
    /// Counts the changes that rewrite parts a pending merge may hold (the
    /// compactions), after which its result is out of date.
    epoch: u64,
}

impl Deferral {
    /// The first part a merge of the tail may join.
    fn floor(&self) -> usize {
        self.pending.as_ref().map_or(0, |pending| pending.end)
    }

    /// Forget the pending merge: a result of it is out of date.
    fn cancel(&mut self) {
        self.pending = None;
        self.taken = false;
        self.epoch += 1;
    }
}

/// Which parts a [`DeferredMerge`] joins, as the catalog stood when it
/// was taken: what [`Catalog::install_merge`] checks its result against.
#[derive(Clone, Debug)]
pub(crate) struct Ticket {
    range: core::ops::Range<usize>,
    /// The postings of each part joined.
    lens: Vec<usize>,
    epoch: u64,
    removals: u64,
}

/// A merge of a catalog's tail that a change left to run elsewhere, taken
/// with [`Catalog::take_merge`]: the segments it joins, which it shares
/// with the catalog, and what it needs to drop the postings of removed
/// references. [`DeferredMerge::run`] does the work, on any thread, while
/// the catalog goes on changing and serving.
pub struct DeferredMerge {
    inputs: Vec<(Shared<Segment>, bool)>,
    /// Whether each reference from `lo` on was live when the merge was
    /// taken; empty when no input may hold a removed reference.
    live: Vec<bool>,
    lo: u32,
    coding: RefCoding,
    ticket: Ticket,
}

impl DeferredMerge {
    /// The postings of the segments it joins.
    #[must_use]
    pub fn postings(&self) -> usize {
        self.inputs
            .iter()
            .fold(0usize, |n, (segment, _)| n.saturating_add(segment.len()))
    }

    /// The segments it joins.
    #[must_use]
    pub fn segments(&self) -> usize {
        self.inputs.len()
    }

    /// Merge the segments, in memory, for [`Catalog::install_merge`].
    #[must_use]
    pub fn run(self) -> MergedTail {
        let part = never(self.run_with(&mut InMemory));
        MergedTail {
            ticket: self.ticket,
            part,
        }
    }

    /// Merge the segments with `merges`.
    pub(crate) fn run_with<M: MergeParts>(&self, merges: &mut M) -> Result<Option<Part>, M::Error> {
        // The closure captures these two alone: it has to be `Sync`, which the
        // whole of `self` is not where the segments are `Rc`.
        let (lo, live) = (self.lo, &self.live);
        let keep = |reference: u32| {
            reference
                .checked_sub(lo)
                .and_then(|at| live.get(at as usize))
                .copied()
                .unwrap_or(true)
        };
        let sides: Vec<(&Segment, Option<&_>)> = self
            .inputs
            .iter()
            .map(|(segment, stale)| (&**segment, stale.then_some(&keep)))
            .collect();
        merges.merge(&sides, self.coding)
    }

    /// What the catalog checks the result against.
    #[cfg(feature = "mmap")]
    pub(crate) fn into_ticket(self) -> Ticket {
        self.ticket
    }
}

impl fmt::Debug for DeferredMerge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeferredMerge")
            .field("segments", &self.segments())
            .field("postings", &self.postings())
            .finish_non_exhaustive()
    }
}

/// The result of a [`DeferredMerge`], for [`Catalog::install_merge`].
pub struct MergedTail {
    pub(crate) ticket: Ticket,
    pub(crate) part: Option<Part>,
}

impl fmt::Debug for MergedTail {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MergedTail")
            .field("segments", &self.ticket.lens.len())
            .field(
                "postings",
                &self.part.as_ref().map_or(0, |part| part.segment.len()),
            )
            .finish_non_exhaustive()
    }
}

/// When [`Catalog::compaction_due`] calls for a compaction.
///
/// A search looks every query hash up in every segment and reads one run
/// per segment that holds the hash, so each delta beside the largest
/// segment costs every search: on a synthetic catalog of 60 M postings, a
/// delta of 0.5 % of them added 7 % to a search and one of 15 % added
/// 48 %. Removed references cost too until a merge drops their postings.
/// Compacting costs a rewrite: [`Catalog::compact_deltas`] rewrites the
/// deltas, [`Catalog::compact`] everything.
#[derive(Clone, Copy, Debug, PartialEq)]
#[non_exhaustive]
pub struct CompactionPolicy {
    /// A full compaction once the deltas hold more postings than this
    /// share of the largest segment's.
    pub delta_share: f64,
    /// A full compaction once more than this share of the largest
    /// segment's id range has been removed since it was last clean.
    pub removed_share: f64,
    /// The deltas merged into one once there are more than this many. Zero
    /// counts as one: a single delta is already merged into one, and
    /// asking for that again would be asked for forever.
    pub deltas: usize,
}

impl Default for CompactionPolicy {
    fn default() -> Self {
        Self {
            delta_share: 0.05,
            removed_share: 0.05,
            deltas: 8,
        }
    }
}

/// The compaction [`Catalog::compaction_due`] calls for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Compaction {
    /// [`Catalog::compact_deltas`]: merge every segment but the largest.
    Deltas,
    /// [`Catalog::compact`]: merge everything into one segment.
    Full,
}

/// A catalog's counters and the shape of each of its segments, as
/// [`Catalog::stats`] gathers them.
///
/// New fields may be added in a minor release, so the struct can be read
/// but not built outside the crate.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct CatalogStats {
    /// Ids assigned so far, live or not: [`Catalog::reference_count`].
    pub reference_count: usize,
    /// References not removed: [`Catalog::live_count`].
    pub live_count: usize,
    /// Postings across all segments and the write buffer, including those
    /// of removed references not yet compacted away:
    /// [`Catalog::posting_count`].
    pub posting_count: usize,
    /// Postings in the write buffer: [`Catalog::buffered_postings`].
    pub buffered_postings: usize,
    /// Heap bytes held by the segments and the liveness table:
    /// [`Catalog::heap_bytes`]. A mapped segment's postings are in its
    /// file's pages and not counted here.
    pub heap_bytes: usize,
    /// One entry per segment, largest first, as [`Catalog::segments`]
    /// lists them.
    pub segments: Vec<SegmentStats>,
}

/// The shape of one segment of a catalog, an entry of
/// [`CatalogStats::segments`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SegmentStats {
    /// Postings in the segment: [`Segment::len`].
    pub posting_count: usize,
    /// Distinct hashes in the segment: [`Segment::hash_count`].
    pub hash_count: usize,
    /// Heap bytes the segment holds: [`Segment::heap_bytes`].
    pub heap_bytes: usize,
    /// How the segment stores its references.
    pub ref_coding: RefCoding,
    /// Smallest and largest reference that may have a posting in the
    /// segment, or `None` when it has no postings.
    pub references: Option<(u32, u32)>,
}

/// A segment of a catalog and what the catalog knows of its references.
#[derive(Clone)]
pub(crate) struct Part {
    pub(crate) segment: Shared<Segment>,
    /// Every reference with a posting in the segment lies in
    /// `ids.0..=ids.1`.
    pub(crate) ids: (u32, u32),
    /// `true` while the segment may hold postings of removed references.
    /// A segment that cannot is merged without a look at its references.
    pub(crate) stale: bool,
    /// The segment file the part was read from or written to in a catalog
    /// directory, or [`NO_FILE`]: what `save` compares the directory with.
    /// A plain `u32` rather than an `Option` keeps the part at 24 bytes, of
    /// which a catalog of many segments holds one each.
    #[cfg(feature = "mmap")]
    pub(crate) file: u32,
}

/// The file id of a part that has no segment file.
#[cfg(feature = "mmap")]
pub(crate) const NO_FILE: u32 = u32::MAX;

/// What a saved catalog records of a segment's removals, in a word that
/// earlier versions write as zero and ignore on read: whether the segment
/// may hold postings of removed references and, for the largest, how many
/// removals count against it since it last held none (what
/// [`Catalog::compaction_due`] weighs). A zero word records nothing, and
/// the segment is then taken to hold the postings of every removed
/// reference in its range, as earlier versions take every segment.
///
/// What a load takes from the word only narrows that guess: a segment
/// with no removed reference in its range is clean whatever the word says,
/// and a count is never more than the removed references in the range. So
/// a damaged word can only delay or hasten a compaction; searches skip
/// removed references either way.
#[cfg(feature = "std")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Removals(pub(crate) u32);

#[cfg(feature = "std")]
impl Removals {
    /// Set in every word this version writes.
    const KNOWN: u32 = 1 << 31;
    /// The segment may hold postings of removed references.
    const STALE: u32 = 1 << 30;
    /// The removals counted against the largest segment, saturating.
    const COUNT: u32 = Self::STALE - 1;

    fn of(stale: bool, counted: usize) -> Self {
        if stale {
            let count = u32::try_from(counted).map_or(Self::COUNT, |n| n.min(Self::COUNT));
            Self(Self::KNOWN | Self::STALE | count)
        } else {
            Self(Self::KNOWN)
        }
    }

    /// Whether a segment over `ids` may hold postings of removed
    /// references, as far as `live` and this word tell.
    pub(crate) fn stale(self, ids: (u32, u32), live: &[bool]) -> bool {
        // An id outside the id space counts as removed; the readers refuse
        // such a segment anyway.
        let removed = live
            .get(ids.0 as usize..=ids.1 as usize)
            .is_none_or(|range| range.contains(&false));
        removed && (self.0 & Self::KNOWN == 0 || self.0 & Self::STALE != 0)
    }

    /// The removals counted against a stale largest segment over `ids`:
    /// the count recorded, but never more than the removed references in
    /// its range, which stand in when none is.
    fn counted(self, ids: (u32, u32), live: &[bool]) -> usize {
        let in_range = live
            .get(ids.0 as usize..=ids.1 as usize)
            .map_or(0, |range| range.iter().filter(|&&l| !l).count());
        let recorded = (self.0 & Self::COUNT) as usize;
        if self.0 & Self::KNOWN != 0 && recorded > 0 {
            recorded.min(in_range)
        } else {
            in_range
        }
    }
}

impl Part {
    /// A part whose references all lie in `ids` and are all live.
    pub(crate) fn new(segment: Segment, ids: (u32, u32)) -> Self {
        Self {
            segment: Shared::new(segment),
            ids,
            stale: false,
            #[cfg(feature = "mmap")]
            file: NO_FILE,
        }
    }

    /// The part of a merge's segment, over the references the segment
    /// holds, or `None` when it holds no posting.
    pub(crate) fn of_merge(merged: Segment) -> Option<Self> {
        let ids = merged.ids()?;
        Some(Self::new(merged, ids))
    }

    /// Hold the mapping of segment file `file` in place of the segment it
    /// was written from. `ids` is the range the file holds, when it holds
    /// a posting: it can only be narrower than the part's.
    #[cfg(feature = "mmap")]
    pub(crate) fn move_to_file(&mut self, mapped: Segment, ids: Option<(u32, u32)>, file: u32) {
        debug_assert_eq!(mapped.len(), self.segment.len(), "the same segment");
        self.segment = Shared::new(mapped);
        self.ids = ids.unwrap_or(self.ids);
        self.file = file;
    }

    /// The segment file of the part, if it has one.
    #[cfg(feature = "mmap")]
    pub(crate) fn file(&self) -> Option<u32> {
        (self.file != NO_FILE).then_some(self.file)
    }

    /// Whether this part holds the very segment `other` does: one of them
    /// is a clone of the other, or of a part that was.
    #[cfg(feature = "mmap")]
    pub(crate) fn shares(&self, other: &Part) -> bool {
        Shared::ptr_eq(&self.segment, &other.segment)
    }

    /// Hold what `moved` holds: the mapping of the segment file that a
    /// clone of this part was written to, in place of the segment on the
    /// heap, as [`Part::move_to_file`] does for the part that was written.
    #[cfg(feature = "mmap")]
    pub(crate) fn adopt_file(&mut self, moved: &Part) {
        debug_assert_eq!(moved.segment.len(), self.segment.len(), "the same segment");
        self.segment = Shared::clone(&moved.segment);
        self.ids = moved.ids;
        self.file = moved.file;
    }
}

impl Catalog {
    /// An empty catalog.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Bulk-build a catalog with one sort over every posting.
    #[must_use]
    pub fn builder() -> CatalogBuilder {
        CatalogBuilder::default()
    }

    /// Wrap a segment whose reference ids the caller assigned. The catalog
    /// stores references as the segment does.
    ///
    /// Every id from `0` to the largest id in the segment is live, including
    /// ids with no postings, and [`Catalog::add`] continues after the
    /// largest. To persist a catalog that has seen removals, use the catalog
    /// snapshot instead, which keeps the id space and the liveness table.
    ///
    /// # Panics
    ///
    /// Panics if the segment holds the id `u32::MAX`, which no catalog
    /// assigns: the ids stop one short of it, so that their count fits a
    /// `u32` (and a snapshot can hold it).
    #[must_use]
    pub fn from_segment(segment: Segment) -> Self {
        let max = segment.max_reference();
        let coding = segment.ref_coding();
        let n = max.map_or(0, |m| {
            assert!(
                m < u32::MAX,
                "reference ids exhausted: the segment holds u32::MAX"
            );
            // Below `u32::MAX`, so one more fits a `usize` on every target.
            m as usize + 1
        });
        Self {
            parts: max
                .map(|max| Part::new(segment, (0, max)))
                .into_iter()
                .collect(),
            live: alloc::vec![true; n],
            live_count: n,
            coding,
            base_removed: 0,
            deferral: Deferral::default(),
            buffer: Buffer::default(),
        }
    }

    /// Assemble from validated parts (snapshot reader): each segment with
    /// the smallest and largest reference it holds, if it holds any, and
    /// what the snapshot records of the largest segment's removals; it
    /// records nothing of the others'.
    #[cfg(feature = "std")]
    pub(crate) fn from_parts(
        segments: Vec<(Segment, Option<(u32, u32)>)>,
        live: Vec<bool>,
        coding: RefCoding,
        base: Removals,
    ) -> Self {
        let parts: Vec<Part> = segments
            .into_iter()
            .filter_map(|(segment, ids)| Some(Part::new(segment, ids?)))
            .enumerate()
            .map(|(i, part)| {
                let removals = if i == 0 { base } else { Removals::default() };
                Part {
                    stale: removals.stale(part.ids, &live),
                    ..part
                }
            })
            .collect();
        Self::from_files(parts, live, coding, base)
    }

    /// Assemble from parts already validated: segments with the file they
    /// came from if any, and the liveness table they share. `base` is what
    /// was recorded of the first part's removals.
    #[cfg(feature = "std")]
    pub(crate) fn from_files(
        parts: Vec<Part>,
        live: Vec<bool>,
        coding: RefCoding,
        base: Removals,
    ) -> Self {
        let live_count = live.iter().filter(|&&l| l).count();
        let base_removed = parts
            .first()
            .filter(|part| part.stale)
            .map_or(0, |part| base.counted(part.ids, &live));
        Self {
            parts,
            live,
            live_count,
            coding,
            base_removed,
            deferral: Deferral::default(),
            buffer: Buffer::default(),
        }
    }

    /// How the segments this catalog builds and merges store their
    /// references.
    #[must_use]
    pub fn ref_coding(&self) -> RefCoding {
        self.coding
    }

    /// Store the references of the segments built and merged from now on
    /// as `coding` says (see [`RefCoding`]). The segments already here keep
    /// theirs until a merge rewrites them: [`Catalog::compact`] rewrites
    /// them all, [`Catalog::compact_deltas`] all but the largest.
    pub fn set_ref_coding(&mut self, coding: RefCoding) {
        self.coding = coding;
    }

    #[cfg(feature = "std")]
    pub(crate) fn live_table(&self) -> &[bool] {
        &self.live
    }

    /// The parts that make the catalog, in order.
    #[cfg(feature = "mmap")]
    pub(crate) fn parts(&self) -> &[Part] {
        &self.parts
    }

    /// The parts that make the catalog, in order, for a store that
    /// rewrites them.
    #[cfg(feature = "mmap")]
    pub(crate) fn parts_mut(&mut self) -> &mut Vec<Part> {
        &mut self.parts
    }

    /// Add a reference from its `(hash, time)` rows and return its id.
    ///
    /// The rows become one sorted segment, which is then merged from the
    /// tail (see the type docs), or go to the write buffer when the
    /// catalog has one ([`Catalog::set_buffer_limit`]). Exact duplicate
    /// rows are dropped.
    ///
    /// # Panics
    ///
    /// Panics once every id below `u32::MAX` has been assigned.
    #[inline]
    pub fn add(&mut self, rows: impl IntoIterator<Item = (u32, u32)>) -> u32 {
        never(self.add_of(rows, &mut InMemory))
    }

    /// [`Catalog::add`], with `merges` deciding where a merge goes.
    ///
    /// A merge that fails leaves the catalog as it was.
    #[inline]
    pub(crate) fn add_of<M: MergeParts>(
        &mut self,
        rows: impl IntoIterator<Item = (u32, u32)>,
        merges: &mut M,
    ) -> Result<u32, M::Error> {
        let id = self.next_id().ok_or_else(M::exhausted)?;
        let rows = sorted_rows(rows);
        self.live.push(true);
        self.live_count += 1;
        if rows.is_empty() {
            return Ok(id);
        }
        if self.buffer.takes(rows.len()) {
            if !self.buffer.fits(rows.len()) {
                self.flush_of(merges).inspect_err(|_| self.take_back(1))?;
            }
            let rows_of = rows.iter().map(|&row| ((row >> 32) as u32, row as u32));
            self.buffer.push(id, rows.len(), rows_of);
            return Ok(id);
        }
        // What the buffer holds goes first, so that the ids keep rising
        // along the parts.
        self.flush_of(merges).inspect_err(|_| self.take_back(1))?;
        let part = Part::new(Segment::from_reference(id, &rows, self.coding), (id, id));
        self.merge_in(part, merges)
            .map(|()| id)
            .inspect_err(|_| self.take_back(1))
    }

    /// Push `part` and merge from the tail, with `merges` carrying the
    /// merges out. A merge that fails leaves the parts as they were, the
    /// new one included: [`merge_tail_in`] replaces the parts it joined
    /// only once their merge has returned.
    #[inline]
    fn merge_in<M: MergeParts>(&mut self, part: Part, merges: &mut M) -> Result<(), M::Error> {
        self.parts.push(part);
        let added = self.parts.len() - 1;
        // The merge left the parts it joined where they were, so the one
        // this call added comes off and nothing else moves.
        merge_tail_in(
            &mut self.parts,
            &self.live,
            self.coding,
            &mut self.deferral,
            merges,
        )
        .inspect_err(|_| self.parts.truncate(added))
    }

    /// Add several references, each from its `(hash, time)` rows, and
    /// return the range of ids they were given. One sort builds one
    /// segment for the batch, and one merge from the tail follows, where
    /// [`Catalog::add`] would sort and merge once per reference.
    ///
    /// Ids are assigned from the next one upward, in the order the
    /// references come, exactly as repeated [`Catalog::add`] calls would
    /// assign them. A reference without rows still takes an id. An empty
    /// batch changes nothing and returns the empty range at the id the
    /// next reference would get, so the returned range always starts at
    /// that id. The catalog is changed only once the input is consumed,
    /// so a panicking iterator leaves it as it was. Exact duplicate rows
    /// are dropped.
    ///
    /// # Panics
    ///
    /// Panics once every id below `u32::MAX` has been assigned.
    pub fn add_many<I, R>(&mut self, references: I) -> core::ops::Range<u32>
    where
        I: IntoIterator<Item = R>,
        R: IntoIterator<Item = (u32, u32)>,
    {
        never(self.add_many_of(references, &mut InMemory))
    }

    /// [`Catalog::add_many`], with `merges` deciding where a merge goes.
    ///
    /// A merge that fails leaves the catalog as it was.
    pub(crate) fn add_many_of<I, R, M: MergeParts>(
        &mut self,
        references: I,
        merges: &mut M,
    ) -> Result<core::ops::Range<u32>, M::Error>
    where
        I: IntoIterator<Item = R>,
        R: IntoIterator<Item = (u32, u32)>,
    {
        let start = self.live.len();
        let mut rows = Vec::new();
        let mut count = 0usize;
        for reference in references {
            // The check `next_id` makes, once per reference.
            let id = start
                .checked_add(count)
                .and_then(|id| u32::try_from(id).ok())
                .filter(|&id| id < u32::MAX)
                .ok_or_else(M::exhausted)?;
            count += 1;
            rows.extend(reference.into_iter().map(|(hash, time)| Posting {
                hash,
                reference: id,
                time,
            }));
        }
        if count == 0 {
            // No id is taken, but the range still starts where the next
            // reference's would. There are at most `u32::MAX` ids.
            let next = u32::try_from(start).expect("the count of the ids fits a u32");
            return Ok(next..next);
        }
        // Every id in the batch passed the check above, so both fit.
        let first = u32::try_from(start).expect("checked with the ids");
        let last = first + (count - 1) as u32;
        self.live.resize(start + count, true);
        self.live_count += count;
        if rows.is_empty() {
            return Ok(first..last + 1);
        }
        if self.buffer.takes(rows.len()) {
            if !self.buffer.fits(rows.len()) {
                self.flush_of(merges)
                    .inspect_err(|_| self.take_back(count))?;
            }
            // Each reference's rows are together, in the order they came.
            for reference in rows.chunk_by(|a, b| a.reference == b.reference) {
                let sorted = sorted_rows(reference.iter().map(|p| (p.hash, p.time)));
                let rows_of = sorted.iter().map(|&row| ((row >> 32) as u32, row as u32));
                self.buffer
                    .push(reference[0].reference, sorted.len(), rows_of);
            }
            return Ok(first..last + 1);
        }
        self.flush_of(merges)
            .inspect_err(|_| self.take_back(count))?;
        let part = Part::new(
            Segment::from_postings_coded(rows, self.coding),
            (first, last),
        );
        self.merge_in(part, merges)
            .inspect_err(|_| self.take_back(count))?;
        Ok(first..last + 1)
    }

    /// Hold the references added from now on in a write buffer of up to
    /// `postings` postings rather than in a segment each, or, with `None`
    /// (the default), build a segment for every addition. A buffer smaller
    /// than the one the catalog holds is flushed first.
    ///
    /// Every posting of a catalog is merged again each time its tail
    /// doubles, and the small merges, which come first, cost the most per
    /// posting. A buffer takes an addition's rows with a few stores each;
    /// when the next addition would pass the limit, the buffer becomes one
    /// segment, merged from the tail as an addition's would be, and every
    /// merge smaller than the limit is skipped. An addition of as many rows
    /// as the limit or more goes straight to a segment, after the buffer.
    ///
    /// Searches read the buffer: each looks its hashes up there and reads
    /// what it finds with the segments. Clones share the buffer and each
    /// sees what it held when it was made, so a writer can hand clones to
    /// readers after every change. A buffer of `n` postings takes about
    /// `20 n` bytes, in a table that grows as it fills.
    /// [`Catalog::segments`] and [`Catalog::segment_count`] leave the
    /// buffer out; [`Catalog::flush`] moves it into the segments, and a
    /// snapshot, a compaction and a store's checkpoint take it with them.
    pub fn set_buffer_limit(&mut self, postings: Option<usize>) {
        never(self.set_buffer_limit_of(postings, &mut InMemory));
    }

    /// [`Catalog::set_buffer_limit`], with `merges` deciding where the
    /// merge of a flush goes.
    pub(crate) fn set_buffer_limit_of<M: MergeParts>(
        &mut self,
        postings: Option<usize>,
        merges: &mut M,
    ) -> Result<(), M::Error> {
        if !postings.is_some_and(|limit| limit > 0 && self.buffer.len() <= limit) {
            self.flush_of(merges)?;
        }
        self.buffer.set_limit(postings);
        Ok(())
    }

    /// The limit [`Catalog::set_buffer_limit`] set, capped at 2³⁰.
    #[must_use]
    pub fn buffer_limit(&self) -> Option<usize> {
        self.buffer.limit()
    }

    /// Postings in the write buffer, of removed references too.
    #[must_use]
    pub fn buffered_postings(&self) -> usize {
        self.buffer.len()
    }

    /// Move the write buffer into a segment, merged from the tail as an
    /// addition's segment is. A no-op without buffered postings.
    pub fn flush(&mut self) {
        never(self.flush_of(&mut InMemory));
    }

    /// [`Catalog::flush`], with `merges` deciding where a merge goes. A
    /// merge that fails leaves the buffer and the parts as they were.
    pub(crate) fn flush_of<M: MergeParts>(&mut self, merges: &mut M) -> Result<(), M::Error> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        if let Some(part) = self.buffered().and_then(Part::of_merge) {
            self.merge_in(part, merges)?;
        }
        self.buffer.clear();
        Ok(())
    }

    /// The buffered postings of live references as a segment, stored as
    /// the catalog stores references, or `None` without one.
    pub(crate) fn buffered(&self) -> Option<Segment> {
        if self.buffer.is_empty() {
            return None;
        }
        let rows: Vec<Posting> = self
            .buffer
            .postings()
            .filter(|p| self.is_live(p.reference))
            .collect();
        (!rows.is_empty()).then(|| Segment::from_postings_coded(rows, self.coding))
    }

    /// The buffered postings of live references with one of `hashes`, as
    /// a segment a search reads with the others, or `None` without one.
    pub(crate) fn buffered_for(&self, hashes: &[u32]) -> Option<Segment> {
        if self.buffer.is_empty() {
            return None;
        }
        let mut rows = Vec::new();
        for &hash in hashes {
            self.buffer.for_each(hash, |reference, time| {
                if self.is_live(reference) {
                    rows.push(Posting::new(hash, reference, time));
                }
            });
        }
        (!rows.is_empty()).then(|| Segment::from_postings_coded(rows, self.coding))
    }

    /// Push the buffer's segment as the last part, for a compaction that
    /// merges from the tail anyway, and say whether there was one.
    fn push_buffered(&mut self) -> bool {
        let part = self.buffered().and_then(Part::of_merge);
        let pushed = part.is_some();
        self.parts.extend(part);
        pushed
    }

    /// Settle a compaction that ran after [`Catalog::push_buffered`]: the
    /// buffer is in the parts if it went through, and the part it pushed
    /// comes off again if it failed.
    fn settle_buffered<E>(&mut self, pushed: bool, merged: Result<(), E>) -> Result<(), E> {
        match merged {
            Ok(()) => {
                self.buffer.clear();
                Ok(())
            }
            Err(e) => {
                if pushed {
                    self.parts.pop();
                }
                Err(e)
            }
        }
    }

    /// Give every id that is left to references that are removed.
    #[cfg(all(
        test,
        feature = "mmap",
        target_os = "linux",
        target_pointer_width = "64"
    ))]
    pub(crate) fn exhaust_ids(&mut self) {
        let mut live = alloc::vec![false; u32::MAX as usize];
        live[..self.live.len()].copy_from_slice(&self.live);
        self.live = live;
    }

    /// Give back the last `n` ids, all live, after a call that added them
    /// failed.
    fn take_back(&mut self, n: usize) {
        self.live.truncate(self.live.len() - n);
        self.live_count -= n;
    }

    /// The id the next reference gets, or `None` once every one below
    /// `u32::MAX` has been given.
    fn next_id(&self) -> Option<u32> {
        u32::try_from(self.live.len())
            .ok()
            .filter(|&id| id < u32::MAX)
    }

    /// Tombstone a reference. Returns `false` if the id is unknown or
    /// already removed.
    pub fn remove(&mut self, id: u32) -> bool {
        match self.live.get_mut(id as usize) {
            Some(live) if *live => {
                *live = false;
                self.live_count -= 1;
                self.deferral.removals += 1;
                if let Some(base) = self.parts.first()
                    && (base.ids.0..=base.ids.1).contains(&id)
                {
                    // A clean largest segment starts the count again.
                    self.base_removed = if base.stale { self.base_removed + 1 } else { 1 };
                }
                for part in &mut self.parts {
                    part.stale |= (part.ids.0..=part.ids.1).contains(&id);
                }
                true
            }
            _ => false,
        }
    }

    /// `true` if `id` was assigned and has not been removed.
    #[must_use]
    pub fn is_live(&self, id: u32) -> bool {
        self.live.get(id as usize).copied().unwrap_or(false)
    }

    /// Number of live references.
    #[must_use]
    pub fn live_count(&self) -> usize {
        self.live_count
    }

    /// Number of ids assigned so far, live or not. The next
    /// [`Catalog::add`] returns this value.
    #[must_use]
    pub fn reference_count(&self) -> usize {
        self.live.len()
    }

    /// Postings held across all segments and the write buffer, including
    /// those of removed references not yet compacted away.
    #[must_use]
    pub fn posting_count(&self) -> usize {
        self.segments().map(Segment::len).sum::<usize>() + self.buffer.len()
    }

    /// Number of segments, the write buffer left out.
    #[must_use]
    pub fn segment_count(&self) -> usize {
        self.parts.len()
    }

    /// Segment `i`, largest first; `0` is the snapshot when one exists.
    #[must_use]
    pub fn segment(&self, i: usize) -> Option<&Segment> {
        self.parts.get(i).map(|part| &*part.segment)
    }

    /// The segments, largest first.
    pub fn segments(&self) -> impl ExactSizeIterator<Item = &Segment> + '_ {
        self.parts.iter().map(|part| &*part.segment)
    }

    /// Read every page of every segment's packed references once, and
    /// return how many bytes they hold.
    ///
    /// Every search reads the references of the runs it matches, and reads
    /// the times of its survivors only. A catalog mapped without its pages
    /// faulted in, as [`Catalog::map_dir`] and a `CatalogStore` map it,
    /// pays a read from the disk for each page a search touches first;
    /// calling this after a load puts the references in memory in one
    /// sequential read and leaves the times, nearly half of a file, on the
    /// disk until a survivor needs them. On a catalog held on the heap it
    /// only reads memory. Whether the pages stay is the kernel's choice: it
    /// can drop them again under memory pressure.
    #[cfg(feature = "mmap")]
    #[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
    pub fn warm_references(&self) -> usize {
        // One byte per page brings the page in; the read-ahead of a
        // sequential walk brings the pages after it.
        const PAGE: usize = 4096;
        let mut bytes = 0;
        let mut acc = 0u8;
        for segment in self.segments() {
            let data = segment.refs().data();
            bytes += data.len();
            acc ^= data.iter().step_by(PAGE).fold(0u8, |a, &b| a ^ b);
        }
        core::hint::black_box(acc);
        bytes
    }

    /// Heap bytes held by the segments, the write buffer and the liveness
    /// table.
    #[must_use]
    pub fn heap_bytes(&self) -> usize {
        self.segments().map(Segment::heap_bytes).sum::<usize>()
            + self.parts.capacity() * size_of::<Part>()
            + self.live.capacity()
            + self.buffer.heap_bytes()
    }

    /// What a save records of each segment's removals, in segment order.
    #[cfg(feature = "std")]
    pub(crate) fn removals(&self) -> impl Iterator<Item = Removals> + '_ {
        self.parts
            .iter()
            .enumerate()
            .map(|(i, part)| Removals::of(part.stale, if i == 0 { self.base_removed } else { 0 }))
    }

    /// The catalog's counters and each segment's shape, in one call: what a
    /// server exports as metrics after each change.
    ///
    /// Every field is a counter the catalog already keeps or a segment
    /// already knows, so a call costs one small allocation, an entry per
    /// segment, and reads no posting.
    #[must_use]
    pub fn stats(&self) -> CatalogStats {
        let segments: Vec<SegmentStats> = self
            .parts
            .iter()
            .map(|part| SegmentStats {
                posting_count: part.segment.len(),
                hash_count: part.segment.hash_count(),
                heap_bytes: part.segment.heap_bytes(),
                ref_coding: part.segment.ref_coding(),
                references: (!part.segment.is_empty()).then_some(part.ids),
            })
            .collect();
        CatalogStats {
            reference_count: self.reference_count(),
            live_count: self.live_count,
            posting_count: segments.iter().map(|s| s.posting_count).sum::<usize>()
                + self.buffer.len(),
            buffered_postings: self.buffer.len(),
            heap_bytes: self.heap_bytes(),
            segments,
        }
    }

    /// The compaction `policy` calls for now, if any: cheap enough to ask
    /// after every change.
    ///
    /// A server that changes its catalog while it serves can ask after
    /// each batch of changes and run what it gets on a copy, as
    /// [`Catalog::compact`] explains, so searches keep the catalog they
    /// started on.
    #[must_use]
    pub fn compaction_due(&self, policy: &CompactionPolicy) -> Option<Compaction> {
        let base = self.parts.first()?;
        let base_postings = base.segment.len() as f64;
        let deltas: usize = self.parts[1..].iter().map(|part| part.segment.len()).sum();
        let span = f64::from(base.ids.1 - base.ids.0) + 1.0;
        let removed = if base.stale { self.base_removed } else { 0 };
        if deltas as f64 > policy.delta_share * base_postings
            || removed as f64 > policy.removed_share * span
        {
            return Some(Compaction::Full);
        }
        (self.parts.len() - 1 > policy.deltas.max(1)).then_some(Compaction::Deltas)
    }

    /// Merge every segment but the largest into one, dropping the postings
    /// of removed references from them. The deltas are merged in one pass,
    /// which rewrites each of their postings once; the largest segment is
    /// not rewritten, so the result may break the half-size rule until the
    /// next [`Catalog::add`] merges them. A no-op when there is at most one
    /// delta, it has nothing to drop and it stores its references as the
    /// catalog does ([`Catalog::ref_coding`]).
    pub fn compact_deltas(&mut self) {
        never(self.compact_deltas_of(&mut InMemory));
    }

    /// [`Catalog::compact_deltas`], with `merges` deciding where a merge
    /// goes. A merge that fails leaves the catalog as it was.
    pub(crate) fn compact_deltas_of<M: MergeParts>(
        &mut self,
        merges: &mut M,
    ) -> Result<(), M::Error> {
        // The merge rewrites the parts a pending merge joins.
        self.deferral.cancel();
        let with_buffer = self.push_buffered();
        let outcome = merge_from(&mut self.parts, 1, &self.live, self.coding, merges);
        self.settle_buffered(with_buffer, outcome)
    }

    /// Merge everything into one segment, dropping the postings of removed
    /// references, in one pass that rewrites each posting once. While it
    /// runs, the result is held next to the segments it replaces. A no-op
    /// when there is one segment, it has nothing to drop and it stores its
    /// references as the catalog does ([`Catalog::ref_coding`]).
    pub fn compact(&mut self) {
        never(self.compact_of(&mut InMemory));
    }

    /// [`Catalog::compact`], with `merges` deciding where a merge goes. A
    /// merge that fails leaves the catalog as it was.
    pub(crate) fn compact_of<M: MergeParts>(&mut self, merges: &mut M) -> Result<(), M::Error> {
        self.deferral.cancel();
        let with_buffer = self.push_buffered();
        let outcome = merge_from(&mut self.parts, 0, &self.live, self.coding, merges);
        self.settle_buffered(with_buffer, outcome)
    }

    /// Leave a merge of the tail of more than `postings` postings to run
    /// on another thread, or, with `None` (the default), run every merge
    /// inside the change that calls for it.
    ///
    /// A change ([`Catalog::add`] and the like) merges from the tail to
    /// keep each segment under half of the one before it, and now and then
    /// that merge reaches far back and rewrites most of the catalog, which
    /// holds the change up for as long. With a limit, such a merge is left
    /// pending instead: the change returns at once, the segments it would
    /// have joined stay as they are (searches read them as before), and
    /// [`Catalog::take_merge`] hands the merge out to run elsewhere. Until
    /// its result is installed the merges of the tail stop short of those
    /// segments, and one that would still be over the limit waits, so
    /// segments can pile up meanwhile; a search reads each of them.
    pub fn set_merge_limit(&mut self, postings: Option<usize>) {
        self.deferral.limit = postings;
    }

    /// The limit [`Catalog::set_merge_limit`] set.
    #[must_use]
    pub fn merge_limit(&self) -> Option<usize> {
        self.deferral.limit
    }

    /// The merge a change left pending, to run with [`DeferredMerge::run`]
    /// on any thread and give back to [`Catalog::install_merge`]; `None`
    /// when none is pending or the pending one was taken already.
    ///
    /// Costs a copy of the liveness of the references the merge holds, a
    /// byte each, when one of them was removed.
    pub fn take_merge(&mut self) -> Option<DeferredMerge> {
        let range = self.deferral.pending.clone()?;
        if self.deferral.taken {
            return None;
        }
        self.deferral.taken = true;
        let parts = &self.parts[range.clone()];
        let (lo, hi) = parts.iter().fold((u32::MAX, 0), |(lo, hi), part| {
            (lo.min(part.ids.0), hi.max(part.ids.1))
        });
        let live = if parts.iter().any(|part| part.stale) {
            self.live[lo as usize..=hi as usize].to_vec()
        } else {
            Vec::new()
        };
        Some(DeferredMerge {
            inputs: parts
                .iter()
                .map(|part| (Shared::clone(&part.segment), part.stale))
                .collect(),
            live,
            lo,
            coding: self.coding,
            ticket: Ticket {
                range,
                lens: parts.iter().map(|part| part.segment.len()).collect(),
                epoch: self.deferral.epoch,
                removals: self.deferral.removals,
            },
        })
    }

    /// Put the result of a merge taken from this catalog in place of the
    /// segments it joined, then merge from the tail as a change would
    /// (which may leave another merge pending). Returns `false`, and changes
    /// nothing, for a result that is out of date: a compaction ran since
    /// the merge was taken, or it was not taken from this catalog.
    pub fn install_merge(&mut self, merged: MergedTail) -> bool {
        if !self.put_merged(&merged.ticket, merged.part) {
            return false;
        }
        never(self.settle_of(&mut InMemory));
        true
    }

    /// Give up the pending merge, if one is: a result of it is out of date
    /// from now on, and the next change may leave another. For a merge that
    /// was taken and will not come back.
    pub fn cancel_merge(&mut self) {
        if self.deferral.pending.is_some() {
            self.deferral.cancel();
        }
    }

    /// Whether a merge is pending, taken or not.
    #[must_use]
    pub fn merge_pending(&self) -> bool {
        self.deferral.pending.is_some()
    }

    /// Replace the parts `ticket` names with `part`; `false` and no change
    /// when they are not the parts it was taken from.
    pub(crate) fn put_merged(&mut self, ticket: &Ticket, part: Option<Part>) -> bool {
        let deferral = &self.deferral;
        let current = deferral.taken
            && deferral.epoch == ticket.epoch
            && deferral.pending.as_ref() == Some(&ticket.range)
            && self.parts.get(ticket.range.clone()).is_some_and(|parts| {
                parts
                    .iter()
                    .map(|part| part.segment.len())
                    .eq(ticket.lens.iter().copied())
            });
        if !current {
            return false;
        }
        // A reference removed while the merge ran may have postings in it.
        let removed_since = deferral.removals != ticket.removals;
        let part = part.map(|part| Part {
            stale: part.stale || removed_since,
            ..part
        });
        let first = ticket.range.start;
        self.parts.splice(ticket.range.clone(), part);
        if first == 0 && self.parts.first().is_some_and(|base| !base.stale) {
            self.base_removed = 0;
        }
        self.deferral.pending = None;
        self.deferral.taken = false;
        true
    }

    /// Forget the pending merge `ticket` names, after it failed, so that
    /// a later change may leave it again.
    #[cfg(feature = "mmap")]
    pub(crate) fn drop_merge(&mut self, ticket: &Ticket) {
        if self.deferral.epoch == ticket.epoch
            && self.deferral.pending.as_ref() == Some(&ticket.range)
        {
            self.deferral.pending = None;
            self.deferral.taken = false;
        }
    }

    /// Merge from the tail, as a change does after it adds.
    pub(crate) fn settle_of<M: MergeParts>(&mut self, merges: &mut M) -> Result<(), M::Error> {
        merge_tail_in(
            &mut self.parts,
            &self.live,
            self.coding,
            &mut self.deferral,
            merges,
        )
    }
}

impl fmt::Debug for Catalog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Catalog")
            .field("references", &self.live.len())
            .field("live", &self.live_count)
            .field("postings", &self.posting_count())
            .field("segments", &self.parts.len())
            .field("buffered", &self.buffer.len())
            .field("ref_coding", &self.coding)
            .finish_non_exhaustive()
    }
}

/// One reference's rows as `hash << 32 | time`, which sort as one 64-bit
/// key, ascending and without duplicates.
fn sorted_rows(rows: impl IntoIterator<Item = (u32, u32)>) -> Vec<u64> {
    let mut rows: Vec<u64> = rows
        .into_iter()
        .map(|(hash, time)| u64::from(hash) << 32 | u64::from(time))
        .collect();
    // A radix sort, linear in the rows: a digit that every row has the
    // same (the unused bits above the times and the hashes) costs no pass.
    // A comparison sort took a quarter more instructions per add.
    let bits = u64::BITS - rows.iter().fold(0, |any, &row| any | row).leading_zeros();
    crate::util::sort::radix_sort_by_key(&mut rows, &mut Vec::new(), bits, |&row| row);
    rows.dedup();
    rows
}

/// Segments `first..` of `parts` as one part without the postings `live`
/// rejects, its references stored as `coding` says, or `None` if no
/// posting is left. A lone segment with nothing to drop, already stored
/// that way, is shared rather than copied.
///
/// One pass over all of them, so a posting is rewritten once however many
/// segments are merged. Only segments that may hold postings of removed
/// references are filtered; the others are copied run by run. `merges`
/// carries out the merge, in memory or to a file.
fn merge_from<M: MergeParts>(
    parts: &mut Vec<Part>,
    first: usize,
    live: &[bool],
    coding: RefCoding,
    merges: &mut M,
) -> Result<(), M::Error> {
    let tail = parts.get(first..).unwrap_or_default();
    match tail {
        [] => return Ok(()),
        [only] if !only.stale && only.segment.ref_coding() == coding => return Ok(()),
        _ => {}
    }
    let keep = |reference: u32| live[reference as usize];
    let sides: Vec<(&Segment, Option<&_>)> = tail
        .iter()
        .map(|part| (&*part.segment, part.stale.then_some(&keep)))
        .collect();
    let only = merges.merge(&sides, coding)?;
    parts.truncate(first);
    parts.extend(only);
    Ok(())
}

/// Restore the size invariant from the tail of `parts`: the last segment
/// joins the one before it while it is at least half of it, and the two
/// together may then be half of the next. The segments such a cascade
/// reaches are merged in one pass rather than two at a time.
///
/// One merge is all it takes: [`tail_start`] stops at a part more than
/// twice the size of everything after it, and the merge of those comes out
/// no larger than their sum (removed references and duplicates only
/// shrink it). So a merge that fails has changed nothing, and its result
/// replaces the parts it joined only once it has returned.
///
/// With a merge limit ([`Catalog::set_merge_limit`]), a merge over it is
/// left pending rather than run, unless one is pending already, when it
/// waits; and no merge reaches back into the parts a pending merge joins.
fn merge_tail_in<M: MergeParts>(
    parts: &mut Vec<Part>,
    live: &[bool],
    coding: RefCoding,
    deferral: &mut Deferral,
    merges: &mut M,
) -> Result<(), M::Error> {
    let floor = deferral.floor();
    let Some(first) = tail_start(parts, floor) else {
        return Ok(());
    };
    let first = match deferral.limit {
        Some(limit)
            if parts[first..]
                .iter()
                .fold(0usize, |n, part| n.saturating_add(part.segment.len()))
                > limit =>
        {
            if deferral.pending.is_none() {
                deferral.pending = Some(first..parts.len());
                deferral.taken = false;
                return Ok(());
            }
            // One is pending: merge as much of the tail as the limit allows,
            // so that what is added meanwhile gathers into segments about
            // the limit's size rather than one segment a change.
            match limited_start(parts, floor, limit) {
                Some(first) => first,
                None => return Ok(()),
            }
        }
        _ => first,
    };
    merge_from(parts, first, live, coding, merges)?;
    debug_assert!(
        deferral.pending.is_some() || tail_is_settled(parts, first),
        "one merge restores the size rule"
    );
    Ok(())
}

/// Whether the part a merge left at `at`, if it left one, is less than
/// half of the part before it.
fn tail_is_settled(parts: &[Part], at: usize) -> bool {
    match (at.checked_sub(1).and_then(|i| parts.get(i)), parts.get(at)) {
        (Some(before), Some(merged)) => merged.segment.len() * 2 < before.segment.len(),
        _ => true,
    }
}

/// The first part a merge from the tail has to reach, or `None` when the
/// sizes already obey the half-size rule.
/// The first part of the merge from the tail that [`tail_start`] would
/// make, cut short where it would join more than `limit` postings; `None`
/// when that leaves less than two parts.
fn limited_start(parts: &[Part], floor: usize, limit: usize) -> Option<usize> {
    let last = parts.last()?;
    let mut first = parts.len() - 1;
    let mut size = last.segment.len();
    while first > floor {
        let before = parts[first - 1].segment.len();
        if size.saturating_mul(2) < before || size.saturating_add(before) > limit {
            break;
        }
        first -= 1;
        size += before;
    }
    (first + 1 < parts.len()).then_some(first)
}

/// It looks no further back than part `floor`.
fn tail_start(parts: &[Part], floor: usize) -> Option<usize> {
    let last = parts.last()?;
    let mut first = parts.len() - 1;
    // Sizes are below 2^40, so the sums and doublings fit.
    let mut size = last.segment.len() as u64;
    while first > floor && size * 2 >= parts[first - 1].segment.len() as u64 {
        first -= 1;
        size += parts[first].segment.len() as u64;
    }
    (first + 1 != parts.len()).then_some(first)
}

/// Collects references and builds a [`Catalog`] with one sort.
///
/// Ids are assigned in call order starting at `0`, exactly as
/// [`Catalog::add`] would, so a builder-built catalog and an add-built one
/// agree on every id.
#[derive(Clone, Default)]
pub struct CatalogBuilder {
    rows: Vec<Posting>,
    next: u32,
    coding: RefCoding,
}

impl fmt::Debug for CatalogBuilder {
    /// The rows are counted rather than listed: a bulk build holds every
    /// posting of the catalog.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CatalogBuilder")
            .field("references", &self.next)
            .field("postings", &self.rows.len())
            .field("ref_coding", &self.coding)
            .finish()
    }
}

impl CatalogBuilder {
    /// Add a reference from its `(hash, time)` rows and return its id.
    ///
    /// # Panics
    ///
    /// Panics once every id below `u32::MAX` has been assigned.
    pub fn add(&mut self, rows: impl IntoIterator<Item = (u32, u32)>) -> u32 {
        let id = self.next;
        assert!(id < u32::MAX, "reference ids exhausted");
        self.next = id + 1;
        self.rows
            .extend(rows.into_iter().map(|(hash, time)| Posting {
                hash,
                reference: id,
                time,
            }));
        id
    }

    /// Postings collected so far.
    #[must_use]
    pub fn posting_count(&self) -> usize {
        self.rows.len()
    }

    /// Store the references as `coding` says (see [`RefCoding`]), in the
    /// segment the build makes and in the catalog's later merges.
    pub fn ref_coding(&mut self, coding: RefCoding) -> &mut Self {
        self.coding = coding;
        self
    }

    /// Sort everything once and build the catalog.
    #[must_use]
    pub fn build(self) -> Catalog {
        let n = self.next as usize;
        let mut cat = Catalog {
            parts: Vec::new(),
            live: alloc::vec![true; n],
            live_count: n,
            coding: self.coding,
            base_removed: 0,
            deferral: Deferral::default(),
            buffer: Buffer::default(),
        };
        let segment = Segment::from_postings_coded(self.rows, self.coding);
        // A posting implies a reference, so `next` is at least one here.
        if !segment.is_empty() {
            cat.parts.push(Part::new(segment, (0, self.next - 1)));
        }
        cat
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(seed: u32, n: u32) -> Vec<(u32, u32)> {
        (0..n)
            .map(|i| (seed.wrapping_mul(31).wrapping_add(i * 7), i))
            .collect()
    }

    /// Deltas past their share of the largest segment, or removals past
    /// theirs, call for a full compaction, and too many deltas for merging
    /// them; each compaction leaves nothing due.
    #[test]
    fn compaction_due_follows_the_policy() {
        let policy = CompactionPolicy::default();
        assert_eq!(Catalog::new().compaction_due(&policy), None);
        let mut b = Catalog::builder();
        for i in 0..200 {
            b.add(rows(i, 100));
        }
        let mut cat = b.build();
        assert_eq!(cat.compaction_due(&policy), None);
        // 5 % of 20,000 postings is 1,000: ten more references reach it.
        for i in 200..210 {
            cat.add(rows(i, 100));
            assert_eq!(cat.compaction_due(&policy), None, "{i}");
        }
        cat.add(rows(210, 100));
        assert_eq!(cat.compaction_due(&policy), Some(Compaction::Full));
        cat.compact();
        assert_eq!(cat.compaction_due(&policy), None);

        // Ten removals stay under 5 % of the 211 ids; the eleventh passes it.
        for id in 0..10 {
            assert!(cat.remove(id));
        }
        assert_eq!(cat.compaction_due(&policy), None);
        assert!(cat.remove(10));
        assert_eq!(cat.compaction_due(&policy), Some(Compaction::Full));
        cat.compact();
        assert_eq!(cat.compaction_due(&policy), None);
        // A clean largest segment starts the count again.
        assert!(cat.remove(11));
        assert_eq!(cat.compaction_due(&policy), None);

        // With room for any size of delta but only one of them.
        let policy = CompactionPolicy {
            delta_share: f64::INFINITY,
            deltas: 1,
            ..CompactionPolicy::default()
        };
        let mut i = 300;
        while cat.segment_count() <= 2 {
            assert_eq!(cat.compaction_due(&policy), None);
            cat.add(rows(i, 100));
            i += 1;
        }
        assert_eq!(cat.compaction_due(&policy), Some(Compaction::Deltas));
        cat.compact_deltas();
        assert_eq!(cat.compaction_due(&policy), None);
    }

    /// A snapshot keeps what the catalog knew of its largest segment's
    /// removals: read back, it calls for the compactions the catalog would.
    #[cfg(feature = "std")]
    #[test]
    fn a_snapshot_keeps_the_removals_of_its_largest_segment() {
        let policy = CompactionPolicy::default();
        let round_trip = |cat: &Catalog| {
            let mut bytes = Vec::new();
            cat.write_to(&mut bytes).expect("a snapshot");
            Catalog::read_from(bytes.as_slice()).expect("it reads")
        };
        let mut cat = Catalog::new();
        for i in 0..100 {
            cat.add(rows(i, 20));
        }
        cat.compact();
        for id in 10..30 {
            assert!(cat.remove(id));
        }
        cat.compact();
        let mut cat = round_trip(&cat);
        assert_eq!(cat.compaction_due(&policy), None, "nothing to drop");
        for id in 40..45 {
            assert!(cat.remove(id));
            cat = round_trip(&cat);
            assert_eq!(cat.compaction_due(&policy), None, "{id}");
        }
        assert!(cat.remove(45));
        let cat = round_trip(&cat);
        assert_eq!(cat.compaction_due(&policy), Some(Compaction::Full));
    }

    /// A policy of no deltas allows one: a single delta with nothing to
    /// drop is what [`Catalog::compact_deltas`] leaves, so a policy that
    /// called for that compaction would call for it after every one.
    #[test]
    fn a_policy_of_no_deltas_allows_one() {
        let policy = CompactionPolicy {
            delta_share: f64::INFINITY,
            deltas: 0,
            ..CompactionPolicy::default()
        };
        let mut b = Catalog::builder();
        for i in 0..200 {
            b.add(rows(i, 100));
        }
        let mut cat = b.build();
        let mut i = 200;
        while cat.segment_count() < 2 {
            cat.add(rows(i, 100));
            i += 1;
        }
        assert_eq!(cat.compaction_due(&policy), None);
        while cat.segment_count() < 3 {
            cat.add(rows(i, 100));
            i += 1;
        }
        assert_eq!(cat.compaction_due(&policy), Some(Compaction::Deltas));
        cat.compact_deltas();
        assert_eq!(cat.segment_count(), 2);
        assert_eq!(cat.compaction_due(&policy), None);
    }

    /// No catalog assigns the id `u32::MAX`, so a segment that holds it is
    /// refused before an id space one past it is allocated.
    #[test]
    #[should_panic(expected = "reference ids exhausted")]
    fn a_segment_holding_the_last_id_is_refused() {
        let seg = Segment::from_postings(alloc::vec![Posting::new(1, u32::MAX, 0)]);
        let _ = Catalog::from_segment(seg);
    }

    /// A merge keeps the range of the references its segment holds, not the
    /// union of the ranges it merged: once removed references are compacted
    /// away, later removals are weighed against the references left.
    #[test]
    fn a_merge_keeps_the_range_its_segment_holds() {
        let policy = CompactionPolicy::default();
        let mut cat = Catalog::new();
        for i in 0..100 {
            cat.add(rows(i, 20));
        }
        for id in 0..90 {
            assert!(cat.remove(id));
        }
        cat.compact();
        assert_eq!(cat.stats().segments[0].references, Some((90, 99)));
        assert_eq!(cat.compaction_due(&policy), None);
        // One of the ten references left holds a tenth of the postings.
        assert!(cat.remove(90));
        assert_eq!(cat.compaction_due(&policy), Some(Compaction::Full));
        cat.compact();
        assert_eq!(cat.stats().segments[0].references, Some((91, 99)));
        assert_eq!(cat.compaction_due(&policy), None);
    }

    #[test]
    fn ids_are_dense_and_never_reused() {
        let mut cat = Catalog::new();
        assert_eq!(cat.add(rows(1, 10)), 0);
        assert_eq!(cat.add(rows(2, 10)), 1);
        assert!(cat.remove(0));
        assert!(!cat.remove(0));
        assert!(!cat.remove(9));
        assert_eq!(cat.add(rows(3, 10)), 2);
        assert_eq!(cat.live_count(), 2);
        assert_eq!(cat.reference_count(), 3);
        assert!(!cat.is_live(0));
        assert!(cat.is_live(1));
        assert!(!cat.is_live(3));
    }

    #[test]
    fn segment_sizes_stay_geometric() {
        let mut cat = Catalog::new();
        for i in 0..200 {
            cat.add(rows(i, 100));
            let sizes: Vec<usize> = cat.segments().map(Segment::len).collect();
            assert!(sizes.windows(2).all(|w| w[1] * 2 < w[0]), "sizes {sizes:?}");
        }
        assert!(cat.segment_count() <= 9, "{} segments", cat.segment_count());
        assert_eq!(cat.posting_count(), 200 * 100);
    }

    #[test]
    fn compaction_drops_dead_postings_and_keeps_live_ones() {
        let mut cat = Catalog::new();
        for i in 0..20 {
            cat.add(rows(i, 50));
        }
        for id in [0, 5, 19] {
            assert!(cat.remove(id));
        }
        let before = cat.posting_count();
        cat.compact_deltas();
        assert!(cat.segment_count() >= 1);
        cat.compact();
        assert_eq!(cat.segment_count(), 1);
        assert_eq!(cat.posting_count(), 17 * 50);
        assert!(cat.posting_count() < before);
        assert!(
            cat.segment(0)
                .unwrap()
                .postings()
                .all(|p| cat.is_live(p.reference))
        );
        // Compacting again is a no-op: the segment is the same allocation.
        // A clone keeps the old segment alive, so a rewrite cannot land on
        // the same address through allocator reuse.
        let keep = cat.clone();
        let before: *const Segment = cat.segment(0).unwrap();
        cat.compact();
        assert!(core::ptr::eq(before, cat.segment(0).unwrap()));
        // A removal makes the next compaction rewrite it once, not forever.
        assert!(cat.remove(7));
        cat.compact();
        assert!(!core::ptr::eq(before, cat.segment(0).unwrap()));
        drop(keep);
        let keep = cat.clone();
        let after: *const Segment = cat.segment(0).unwrap();
        cat.compact();
        assert!(core::ptr::eq(after, cat.segment(0).unwrap()));
        drop(keep);
        // Removing everything leaves no segments.
        for id in 0..20 {
            cat.remove(id);
        }
        cat.compact();
        assert_eq!(cat.segment_count(), 0);
        assert_eq!(cat.live_count(), 0);
    }

    #[test]
    fn compact_deltas_leaves_the_snapshot_alone() {
        // A snapshot far larger than the deltas, so `add` never merges into it.
        let mut b = Catalog::builder();
        for i in 0..400 {
            b.add(rows(i, 50));
        }
        let mut cat = b.build();
        let keep = cat.clone();
        let snapshot: *const Segment = cat.segment(0).unwrap();
        for i in 400..420 {
            cat.add(rows(i, 50));
        }
        cat.remove(401);
        assert!(cat.segment_count() > 2);
        cat.compact_deltas();
        assert_eq!(cat.segment_count(), 2);
        assert!(core::ptr::eq(snapshot, cat.segment(0).unwrap()));
        assert_eq!(cat.segment(1).unwrap().len(), 19 * 50);
        assert!(
            cat.segment(1)
                .unwrap()
                .postings()
                .all(|p| p.reference != 401)
        );
        drop(keep);
    }

    #[test]
    fn clone_shares_segments() {
        let mut cat = Catalog::new();
        cat.add(rows(1, 10));
        let copy = cat.clone();
        assert!(core::ptr::eq(
            cat.segment(0).unwrap(),
            copy.segment(0).unwrap()
        ));
        cat.add(rows(2, 10));
        assert_eq!(copy.segment_count(), 1);
        assert_eq!(copy.reference_count(), 1);
    }

    #[test]
    fn builder_and_incremental_agree_on_ids_and_postings() {
        let mut b = Catalog::builder();
        let mut inc = Catalog::new();
        for i in 0..7 {
            assert_eq!(b.add(rows(i, 30)), inc.add(rows(i, 30)));
        }
        assert_eq!(b.posting_count(), 7 * 30);
        let built = b.build();
        inc.compact();
        assert_eq!(built.segment(0), inc.segment(0));
    }

    /// The same references through `add_many` and through repeated `add`
    /// calls give equal ids, counts and (after compaction, which puts them
    /// in one segment either way) equal segments.
    #[test]
    fn add_many_agrees_with_repeated_add() {
        let references: Vec<Vec<(u32, u32)>> = (0..30u32).map(|i| rows(i, 40 + i % 7)).collect();
        let mut many = Catalog::new();
        let mut one = Catalog::new();
        let range = many.add_many(references.iter().map(|r| r.iter().copied()));
        assert_eq!(range, 0..30);
        for (i, r) in references.iter().enumerate() {
            assert_eq!(one.add(r.iter().copied()), i as u32);
        }
        assert_eq!(many.reference_count(), one.reference_count());
        assert_eq!(many.live_count(), one.live_count());
        assert_eq!(many.posting_count(), one.posting_count());
        many.compact();
        one.compact();
        assert_eq!(many.segment_count(), 1);
        assert_eq!(many.segment(0), one.segment(0));

        // A second batch continues the ids where the first stopped.
        let more: Vec<Vec<(u32, u32)>> = (0..5u32).map(|i| rows(100 + i, 30)).collect();
        assert_eq!(
            many.add_many(more.iter().map(|r| r.iter().copied())),
            30..35
        );
        for (i, r) in more.iter().enumerate() {
            assert_eq!(one.add(r.iter().copied()), 30 + i as u32);
        }
        many.compact();
        one.compact();
        assert_eq!(many.segment(0), one.segment(0));
    }

    /// An empty batch changes nothing and takes no id, but its range still
    /// starts at the id the next reference would get; a batch of empty
    /// references takes their ids and adds no postings, as repeated `add`
    /// calls would.
    #[test]
    fn add_many_covers_empty_batches_and_empty_references() {
        let mut cat = Catalog::new();
        let nothing: Vec<Vec<(u32, u32)>> = Vec::new();
        assert_eq!(cat.add_many(nothing), 0..0);
        assert_eq!(cat.reference_count(), 0);
        assert_eq!(cat.segment_count(), 0);
        assert_eq!(cat.live_count(), 0);

        assert_eq!(cat.add_many([Vec::new(), rows(1, 5), Vec::new()]), 0..3);
        assert_eq!(cat.reference_count(), 3);
        assert_eq!(cat.live_count(), 3);
        assert!(cat.is_live(0) && cat.is_live(2));
        assert_eq!(cat.posting_count(), 5);
        assert_eq!(cat.segment_count(), 1);
        assert_eq!(cat.segment(0).unwrap().max_reference(), Some(1));

        // A batch of nothing but empty references leaves no segment.
        let before = cat.segment_count();
        assert_eq!(cat.add_many([Vec::new(), Vec::new()]), 3..5);
        assert_eq!(cat.segment_count(), before);
        assert_eq!(cat.reference_count(), 5);

        // An empty batch now starts its range at the next id, 5, and the
        // next `add` still gets that id.
        assert_eq!(cat.add_many(Vec::<Vec<(u32, u32)>>::new()), 5..5);
        assert_eq!(cat.reference_count(), 5);
        assert_eq!(cat.add(rows(2, 3)), 5);
        assert_eq!(cat.add_many(Vec::<Vec<(u32, u32)>>::new()), 6..6);
    }

    #[test]
    fn from_segment_marks_every_id_live() {
        let seg = Segment::from_postings(alloc::vec![Posting::new(1, 4, 0), Posting::new(2, 1, 0)]);
        let mut cat = Catalog::from_segment(seg);
        assert_eq!(cat.reference_count(), 5);
        assert_eq!(cat.live_count(), 5);
        assert!(cat.is_live(2));
        assert_eq!(cat.add(rows(1, 3)), 5);
        let empty = Catalog::from_segment(Segment::default());
        assert_eq!(empty.reference_count(), 0);
        assert_eq!(empty.segment_count(), 0);
    }

    #[test]
    fn empty_references_take_an_id_but_no_segment() {
        let mut cat = Catalog::new();
        assert_eq!(cat.add(Vec::<(u32, u32)>::new()), 0);
        assert_eq!(cat.segment_count(), 0);
        assert_eq!(cat.live_count(), 1);
        assert!(cat.heap_bytes() >= 1);
        let dbg = alloc::format!("{cat:?}");
        assert!(dbg.contains("references: 1"));
    }

    #[test]
    fn compact_deltas_dedups_overlapping_segments() {
        // The public API keeps a reference in one segment; a crafted
        // snapshot need not. Overlapping deltas must compact to one copy
        // of each posting rather than a run with duplicates.
        let big = Segment::from_postings((0..100u32).map(|i| Posting::new(i, 0, i)).collect());
        let d1 = Segment::from_postings(alloc::vec![
            Posting::new(7, 1, 1),
            Posting::new(7, 1, 2),
            Posting::new(9, 2, 5),
        ]);
        let d2 = Segment::from_postings(alloc::vec![
            Posting::new(7, 1, 2),
            Posting::new(9, 2, 5),
            Posting::new(9, 2, 6),
        ]);
        let mut cat = Catalog {
            parts: [big, d1, d2]
                .into_iter()
                .map(|segment| Part::new(segment, (0, 2)))
                .collect(),
            live: alloc::vec![true; 3],
            live_count: 3,
            coding: RefCoding::Packed,
            base_removed: 0,
            deferral: Deferral::default(),
            buffer: Buffer::default(),
        };
        cat.compact_deltas();
        assert_eq!(cat.segment_count(), 2);
        let delta: Vec<Posting> = cat.segment(1).unwrap().postings().collect();
        assert_eq!(
            delta,
            [
                Posting::new(7, 1, 1),
                Posting::new(7, 1, 2),
                Posting::new(9, 2, 5),
                Posting::new(9, 2, 6),
            ]
        );
        assert_eq!(cat.posting_count(), 104);
    }

    /// A compaction that panics part-way, as one over a damaged catalog
    /// loaded without its checks does, leaves the segments where they
    /// were instead of a catalog with none.
    #[cfg(feature = "std")]
    #[test]
    fn a_panicking_compaction_leaves_the_segments_in_place() {
        use std::panic::{AssertUnwindSafe, catch_unwind};
        // References 0 to 39 in a catalog of ten ids, one of them removed,
        // so the merge filters and reads past the liveness table.
        let rows: Vec<crate::Posting> = (0..40u32).map(|r| crate::Posting::new(1, r, 0)).collect();
        let mut live = alloc::vec![true; 10];
        live[3] = false;
        let mut catalog = Catalog::from_parts(
            alloc::vec![(Segment::from_postings(rows), Some((0, 9)))],
            live,
            RefCoding::Packed,
            Removals::default(),
        );
        let postings = catalog.posting_count();
        for compaction in [Catalog::compact, Catalog::compact_deltas] {
            let outcome = catch_unwind(AssertUnwindSafe(|| {
                // `compact_deltas` leaves the first segment alone, so give
                // it a second one to merge.
                catalog.parts.push(catalog.parts[0].clone());
                compaction(&mut catalog);
            }));
            assert!(outcome.is_err(), "the damaged catalog panics");
            assert_eq!(catalog.segment_count(), 2);
            assert_eq!(catalog.posting_count(), 2 * postings);
            catalog.parts.truncate(1);
        }
    }

    /// Warming reads the references of every segment and reports their
    /// bytes, on a catalog of several segments and on an empty one.
    #[cfg(feature = "mmap")]
    #[test]
    fn warming_reads_every_segments_references() {
        assert_eq!(Catalog::new().warm_references(), 0);
        let mut catalog = Catalog::builder();
        for r in 0..50u32 {
            catalog.add((0..40u32).map(|i| (i * 7 + r, i)));
        }
        let mut catalog = catalog.build();
        catalog.add([(3, 1), (4, 2)]);
        assert!(catalog.segment_count() > 1);
        let bytes: usize = catalog.segments().map(|s| s.refs().data().len()).sum();
        assert!(bytes > 0);
        assert_eq!(catalog.warm_references(), bytes);
    }
    /// `stats` gathers the counters the catalog keeps and the shape of
    /// each segment, largest first.
    #[test]
    fn stats_gather_the_counters_and_each_segment() {
        let empty = Catalog::new().stats();
        assert_eq!(empty.reference_count, 0);
        assert_eq!(empty.posting_count, 0);
        assert_eq!(empty.segments, Vec::<SegmentStats>::new());

        let mut builder = Catalog::builder();
        for r in 0..30u32 {
            builder.add((0..20u32).map(|i| (i * 5 + r, i)));
        }
        let mut catalog = builder.build();
        catalog.set_ref_coding(RefCoding::Gaps);
        catalog.add([(3, 1), (4, 2)]);
        catalog.remove(2);
        let stats = catalog.stats();
        assert_eq!(stats.reference_count, catalog.reference_count());
        assert_eq!(stats.live_count, catalog.live_count());
        assert_eq!(stats.live_count, 30);
        assert_eq!(stats.posting_count, catalog.posting_count());
        assert_eq!(stats.heap_bytes, catalog.heap_bytes());
        assert_eq!(stats.segments.len(), catalog.segment_count());
        for (s, segment) in stats.segments.iter().zip(catalog.segments()) {
            assert_eq!(s.posting_count, segment.len());
            assert_eq!(s.hash_count, segment.hash_count());
            assert_eq!(s.heap_bytes, segment.heap_bytes());
            assert_eq!(s.ref_coding, segment.ref_coding());
        }
        assert_eq!(stats.segments[0].references, Some((0, 29)));
        assert_eq!(stats.segments[1].references, Some((30, 30)));
        assert_eq!(stats.segments[1].ref_coding, RefCoding::Gaps);
    }

    /// The live postings of `cat`, whatever segments hold them.
    fn live_postings(cat: &Catalog) -> alloc::collections::BTreeSet<(u32, u32, u32)> {
        cat.parts
            .iter()
            .flat_map(|part| part.segment.postings())
            .filter(|p| cat.is_live(p.reference))
            .map(|p| (p.hash, p.reference, p.time))
            .collect()
    }

    /// Adds, removals and merges left pending, then run and installed some
    /// changes later, give the catalog that merging inline gives; no change
    /// rewrites more postings than the limit, and the segments a pending
    /// merge joins stay as they are until it is installed.
    #[test]
    fn deferred_merges_give_the_catalog_inline_merges_give() {
        let limit = 1_500;
        let mut rng = crate::util::test_util::Rng(0x5EED_CAFE);
        let mut inline = Catalog::new();
        let mut deferred = Catalog::new();
        deferred.set_merge_limit(Some(limit));
        let mut running: Option<DeferredMerge> = None;
        let mut installed = 0;
        for i in 0..600u32 {
            let added = rows(i, 20 + rng.below(80) as u32);
            let before: Vec<Shared<Segment>> = deferred
                .parts
                .iter()
                .map(|p| Shared::clone(&p.segment))
                .collect();
            assert_eq!(inline.add(added.clone()), deferred.add(added));
            for part in &deferred.parts {
                if !before.iter().any(|b| Shared::ptr_eq(b, &part.segment)) {
                    assert!(
                        part.segment.len() <= limit,
                        "change {i} merged {} postings",
                        part.segment.len()
                    );
                }
            }
            // Beyond a pending merge, what is added gathers into segments of
            // about the limit's size: a few per limit's worth, not one a
            // change.
            let beyond: usize = deferred.parts[deferred.deferral.floor()..]
                .iter()
                .map(|p| p.segment.len())
                .sum();
            let tail = deferred.parts.len() - deferred.deferral.floor();
            assert!(
                tail <= 2 * beyond.div_ceil(limit) + 16,
                "change {i}: {tail} segments hold {beyond} postings beyond the pending merge"
            );
            if let Some(range) = running.as_ref().map(|m| m.ticket.range.clone()) {
                let held = deferred.parts[range.clone()].iter().zip(&before[range]);
                assert!(
                    held.into_iter()
                        .all(|(part, was)| Shared::ptr_eq(&part.segment, was)),
                    "change {i} merged into a pending merge"
                );
            }
            if rng.below(7) == 0 {
                let id = rng.below(u64::from(i) + 1) as u32;
                assert_eq!(inline.remove(id), deferred.remove(id));
            }
            match running.take() {
                None => running = deferred.take_merge(),
                Some(merge) if rng.below(40) == 0 => {
                    assert!(deferred.install_merge(merge.run()), "change {i}");
                    installed += 1;
                }
                Some(merge) => running = Some(merge),
            }
            if i % 50 == 0 {
                assert_eq!(
                    live_postings(&inline),
                    live_postings(&deferred),
                    "after {i}"
                );
            }
        }
        if let Some(merge) = running.take() {
            assert!(deferred.install_merge(merge.run()));
        }
        assert!(installed > 5, "{installed} merges installed");
        assert_eq!(live_postings(&inline), live_postings(&deferred));
        assert_eq!(inline.live_count(), deferred.live_count());
        inline.compact();
        deferred.compact();
        let all = |c: &Catalog| c.segment(0).unwrap().postings().collect::<Vec<_>>();
        assert_eq!(all(&inline), all(&deferred));
    }

    /// One merge is pending at a time, and a compaction makes its result
    /// out of date: it is not installed, and the catalog is the compaction's.
    #[test]
    fn a_compaction_makes_a_taken_merge_out_of_date() {
        let mut cat = Catalog::new();
        cat.set_merge_limit(Some(300));
        let mut i = 0;
        let merge = loop {
            cat.add(rows(i, 50));
            i += 1;
            if let Some(merge) = cat.take_merge() {
                break merge;
            }
        };
        assert!(cat.merge_pending());
        assert!(cat.take_merge().is_none(), "one at a time");
        let before = live_postings(&cat);
        cat.compact();
        assert!(!cat.merge_pending());
        assert!(!cat.install_merge(merge.run()));
        assert_eq!(live_postings(&cat), before);
        assert_eq!(cat.segment_count(), 1);
    }

    /// A reference removed while a merge runs may keep postings in its
    /// result, which is marked so; the next merge over it drops them.
    #[test]
    fn a_removal_while_a_merge_runs_is_dropped_by_a_later_merge() {
        let mut cat = Catalog::new();
        cat.set_merge_limit(Some(300));
        let mut i = 0;
        let merge = loop {
            cat.add(rows(i, 50));
            i += 1;
            if let Some(merge) = cat.take_merge() {
                break merge;
            }
        };
        let range = merge.ticket.range.clone();
        let id = cat.parts[range.start].ids.0;
        assert!(cat.remove(id));
        let merged = merge.run();
        assert!(
            merged
                .part
                .as_ref()
                .unwrap()
                .segment
                .postings()
                .any(|p| p.reference == id)
        );
        assert!(cat.install_merge(merged));
        assert!(
            cat.parts[range.start].stale,
            "the result may hold a removed reference"
        );
        cat.compact();
        assert!(
            cat.segment(0)
                .unwrap()
                .postings()
                .all(|p| p.reference != id)
        );
    }

    /// A merge given up is out of date, and the next change may leave
    /// another.
    #[test]
    fn a_cancelled_merge_is_not_installed() {
        let mut cat = Catalog::new();
        cat.set_merge_limit(Some(300));
        let mut i = 0;
        let merge = loop {
            cat.add(rows(i, 50));
            i += 1;
            if let Some(merge) = cat.take_merge() {
                break merge;
            }
        };
        cat.cancel_merge();
        assert!(!cat.install_merge(merge.run()));
        let again = loop {
            cat.add(rows(i, 50));
            i += 1;
            if let Some(merge) = cat.take_merge() {
                break merge;
            }
        };
        assert!(cat.install_merge(again.run()));
    }

    /// The live postings of every segment and of the write buffer.
    fn held(cat: &Catalog) -> alloc::collections::BTreeSet<(u32, u32, u32)> {
        let mut flushed = cat.clone();
        flushed.flush();
        assert_eq!(flushed.buffered_postings(), 0);
        live_postings(&flushed)
    }

    /// Catalogs with and without a write buffer, changed alike by adds of
    /// every size (some past the limit), batches, removals, flushes and
    /// compactions: every search finds the same candidates in both, and
    /// they hold the same live postings.
    #[test]
    fn a_buffered_catalog_finds_what_an_unbuffered_one_finds() {
        use crate::{Query, Scratch, SearchOptions};
        let mut rng = crate::util::test_util::Rng(0xB0FF_E401);
        let limit = 2_000;
        let mut plain = Catalog::new();
        let mut buffered = Catalog::new();
        buffered.set_buffer_limit(Some(limit));
        let mut refs: Vec<Vec<(u32, u32)>> = Vec::new();
        let options = SearchOptions::default();
        let (mut s1, mut s2) = (Scratch::new(), Scratch::new());
        let mut searched_with_a_buffer = 0;
        let row = |rng: &mut crate::util::test_util::Rng| (rng.bits(10), rng.below(600) as u32);
        for step in 0..500 {
            match rng.below(20) {
                0..=11 => {
                    let n = if rng.below(15) == 0 {
                        limit as u64 + rng.below(800)
                    } else {
                        rng.below(300)
                    };
                    let r: Vec<(u32, u32)> = (0..n).map(|_| row(&mut rng)).collect();
                    assert_eq!(
                        plain.add(r.iter().copied()),
                        buffered.add(r.iter().copied())
                    );
                    refs.push(r);
                }
                12..=13 => {
                    let batch: Vec<Vec<(u32, u32)>> = (0..rng.below(6))
                        .map(|_| (0..rng.below(400)).map(|_| row(&mut rng)).collect())
                        .collect();
                    let each = || batch.iter().map(|r| r.iter().copied());
                    assert_eq!(plain.add_many(each()), buffered.add_many(each()));
                    refs.extend(batch);
                }
                14..=16 if !refs.is_empty() => {
                    let id = rng.below(refs.len() as u64) as u32;
                    assert_eq!(plain.remove(id), buffered.remove(id));
                }
                17 => buffered.flush(),
                18 => buffered.compact_deltas(),
                19 if rng.below(4) == 0 => buffered.compact(),
                _ => {}
            }
            assert_eq!(plain.live_count(), buffered.live_count());
            assert_eq!(plain.reference_count(), buffered.reference_count());
            if step % 4 == 0 && !refs.is_empty() {
                let src = &refs[rng.below(refs.len() as u64) as usize];
                let noise: Vec<(u32, u32)> = (0..20).map(|_| row(&mut rng)).collect();
                let q = Query::from_pairs(
                    src.iter().take(80).map(|&(h, t)| (h, t + 7)).chain(noise),
                    Some(8),
                );
                let want = plain.search(&q, &options, &mut s1).expect("searches");
                let got = buffered.search(&q, &options, &mut s2).expect("searches");
                assert_eq!(got, want, "step {step}");
                searched_with_a_buffer += usize::from(buffered.buffered_postings() > 0);
            }
        }
        assert!(
            searched_with_a_buffer > 20,
            "{searched_with_a_buffer} searches with a buffer"
        );
        assert_eq!(held(&buffered), held(&plain));
        assert!(buffered.segment_count() <= plain.segment_count() + 1);
    }

    /// A clone keeps finding what it held when it was made while the
    /// catalog it came from adds, removes and flushes, and a clone that
    /// adds keeps its additions to itself.
    #[test]
    fn a_clone_keeps_the_buffer_it_was_made_with() {
        let mut cat = Catalog::new();
        cat.set_buffer_limit(Some(10_000));
        for seed in 0..10 {
            cat.add(rows(seed, 300));
        }
        let frozen = cat.clone();
        let want = held(&frozen);
        assert_eq!(want.len(), 3_000);
        for seed in 10..60 {
            cat.add(rows(seed, 300));
        }
        cat.remove(3);
        assert!(cat.buffered_postings() < 10_000 && cat.segment_count() > 0);
        assert_eq!(held(&frozen), want, "the clone saw nothing of it");
        let mut fork = frozen.clone();
        let id = fork.add(rows(100, 50));
        assert_eq!(id, 10);
        let forked = held(&fork);
        assert_eq!(forked.len(), 3_050);
        assert!(want.is_subset(&forked));
        assert_eq!(held(&frozen), want, "nor of the fork's");
        assert!(!held(&cat).iter().any(|&(_, r, _)| r == 3));
    }

    /// Lowering the limit below what the buffer holds, or taking it away,
    /// flushes it; an addition of the limit or more goes to a segment
    /// after the buffer, so the ids keep rising along the parts.
    #[test]
    fn the_limit_decides_what_is_buffered() {
        let mut cat = Catalog::new();
        cat.set_buffer_limit(Some(1_000));
        cat.add(rows(1, 400));
        cat.add(rows(2, 400));
        assert_eq!((cat.buffered_postings(), cat.segment_count()), (800, 0));
        cat.add(rows(3, 400));
        assert_eq!((cat.buffered_postings(), cat.segment_count()), (400, 1));
        cat.add(rows(4, 1_000));
        assert_eq!(cat.buffered_postings(), 0);
        let ids: Vec<(u32, u32)> = cat.parts.iter().map(|p| p.ids).collect();
        assert!(ids.windows(2).all(|w| w[0].1 < w[1].0), "{ids:?}");
        cat.add(rows(5, 300));
        cat.set_buffer_limit(Some(500));
        assert_eq!(cat.buffered_postings(), 300, "still fits");
        cat.set_buffer_limit(Some(200));
        assert_eq!(cat.buffered_postings(), 0);
        cat.add(rows(6, 100));
        cat.set_buffer_limit(None);
        assert_eq!((cat.buffered_postings(), cat.buffer_limit()), (0, None));
        assert_eq!(cat.posting_count(), 400 * 3 + 1_000 + 300 + 100);
        let stats = cat.stats();
        assert_eq!(stats.posting_count, cat.posting_count());
        assert_eq!(stats.buffered_postings, 0);
    }

    /// A snapshot holds the buffer as one segment more, without the
    /// postings of removed references.
    #[cfg(feature = "std")]
    #[test]
    fn a_snapshot_holds_the_buffer() {
        let mut cat = Catalog::new();
        cat.set_buffer_limit(Some(5_000));
        for seed in 0..30 {
            cat.add(rows(seed, 400));
        }
        cat.remove(29);
        assert!(cat.buffered_postings() > 0);
        let mut bytes = Vec::new();
        cat.write_to(&mut bytes).expect("writes to memory");
        let back = Catalog::read_from(bytes.as_slice()).expect("reads back");
        assert_eq!(back.buffered_postings(), 0);
        assert_eq!(back.segment_count(), cat.segment_count() + 1);
        assert_eq!(live_postings(&back), held(&cat));
        assert_eq!(back.reference_count(), cat.reference_count());
        assert!(!back.is_live(29));
    }
}
