//! The exact search: a query's rows grouped by hash, every posting of
//! those hashes counted against the vote floor, and the references that
//! reach it binned by time offset.

pub(crate) mod query;

use alloc::collections::BinaryHeap;
use alloc::vec::Vec;
use core::cmp::Reverse;
use core::fmt;
#[cfg(feature = "std")]
use core::ops::Range;

use crate::codec::packed::{Packed, View};
use crate::codec::refs::{Coded, Run as CodedRun};
use crate::codec::simd::{self, Decoder, LANES, Pass, Scalar};
use crate::index::segment::Reads;
use crate::{Catalog, Query, SearchError, Segment};

/// Bounds and statistics parameters for a search.
///
/// Start from [`SearchOptions::default`] and assign the fields to change:
///
/// ```
/// # use hashtally::SearchOptions;
/// let mut options = SearchOptions::default();
/// options.min_total_votes = 84;
/// ```
///
/// Fields may be added in `0.x` releases, which is why the struct cannot
/// be built with a literal, even one that fills the rest from the default:
///
/// ```compile_fail,E0639
/// let options = hashtally::SearchOptions { min_total_votes: 84, ..Default::default() };
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SearchOptions {
    /// Most postings of one `(hash, reference)` pair that may vote: the
    /// first `fanout` by time. `None` lets every posting vote, and
    /// `Some(0)` none, so that search finds nothing. Default 64.
    ///
    /// Together with the query's `max_times_per_hash` this bounds the votes
    /// one pair can cast and so the cost of a hash that is common in both.
    pub fanout: Option<usize>,
    /// Vote floor: a reference needs at least this many total votes to
    /// become a survivor and get a histogram. `0` and `1` are equivalent.
    /// Default 1; see [`vote_floor`] for a query-proportional value.
    pub min_total_votes: u32,
    /// Floor on the best bin: a survivor none of whose bins holds this many
    /// votes is left out, by [`Catalog::search`] and
    /// [`Catalog::search_with`] alike. `0` and `1` leave every survivor
    /// in. Default 0.
    ///
    /// Set it to the fewest votes a match needs at one offset, which spares
    /// binning the survivors that cannot match. That saves most where the
    /// floor on the total is much lower than this one times the share of
    /// votes a match puts in its best bin: a long query then turns up many
    /// survivors whose votes are spread over many offsets. On the real
    /// clips at a total floor of 16, a floor of 16 here made a search two
    /// to three times faster.
    ///
    /// When the survivors' votes are many beside the postings the search
    /// reads, a pass over those postings counts every survivor's votes
    /// into one-byte counters by a hash of reference and Δ, which puts
    /// every vote of one bin in the same counter, and only the survivors
    /// that bring a counter to the floor are binned. Their bins then decide,
    /// so the result is exactly the survivors whose best bin reaches the
    /// floor. The pass holds a byte per four survivor votes up to 64 MiB in
    /// the [`Scratch`]. A pass with much to do runs on up to
    /// [`SearchOptions::threads`] threads, each counting the votes of its
    /// own range of references, which leaves the result as it is. When the
    /// votes are few, binning them all costs less, and the floor is applied
    /// to the bins. Either way the totals pass is the same, and so are its
    /// errors; [`SearchOptions::max_votes`] applies to the survivors that
    /// are binned. Those include survivors without a bin at the floor whose
    /// bins share a counter with others'. The counters are laid out by
    /// ranges of reference ids that only the survivors decide, and a bin
    /// shares a counter only with the bins of its own range, so which
    /// survivors those are, and whether `max_votes` refuses the search, are
    /// the same on every number of threads. They may differ from one
    /// version of this crate to the next.
    ///
    /// A search whose runs hold 12 postings or more per live reference, with
    /// [`SearchOptions::min_total_votes`] at or below this floor, leaves the
    /// totals pass out: so many postings bring nearly every reference to the
    /// floor on the total, and a reference with a bin at this floor reaches
    /// it anyway. Every live reference's votes go to the pass over the
    /// postings, and the totals of the survivors it lets through are counted
    /// from their postings. The candidates and their totals are the same as
    /// with the totals pass, and so is the overflow error, since a search in
    /// which a total could overflow keeps the pass; which survivors without
    /// a bin at the floor are binned, and so whether `max_votes` refuses a
    /// search near it, can differ. On the real catalog the slowest tenth of
    /// the loose clips, which read 25 to 43 postings per reference, searched
    /// a fifth faster.
    pub min_best_votes: u32,
    /// Bins within `±offset_tolerance` of a candidate's best Δ are excluded
    /// from its noise statistics. Default 2.
    pub offset_tolerance: u32,
    /// Fewer noise bins than this report zero mean, deviation and max
    /// (`NoiseStats::bins` still counts them). Default 10.
    pub min_noise_bins: usize,
    /// Most votes the survivors of one search may scatter in total; the
    /// histogram pass holds 8 bytes per vote and 32 per group of a
    /// survivor's postings in one run, so 40 bytes per vote at worst, when
    /// every posting is a group of its own. Exceeding it returns
    /// [`SearchError::TooManyVotes`]. Default `1 << 26` (about 0.5 GiB of
    /// votes, up to 2.5 GiB with the groups). The scratch keeps what a
    /// search grew; [`Scratch::shrink_to_fit`] gives it back. This bounds
    /// one search: [`Catalog::search_within`] is for a bound over several.
    pub max_votes: usize,
    /// Threads one search may run on (`std`): a search that reads many
    /// postings counts them on up to this many threads, at most the
    /// hardware's, the calling thread among them, and so does the pass of a
    /// [best-bin floor](SearchOptions::min_best_votes) that has much to
    /// do. Neither the results nor whether `max_votes` refuses a search
    /// depend on it. Each thread beyond the first keeps counters of its own
    /// in the [`Scratch`]: a byte per reference id, and four more per
    /// reference whose total there passes 255, and a buffer for the times of
    /// the longest run the best-bin pass reads. Default 1, which suits a
    /// server that already runs a search per core. Without `std` every
    /// search runs on the calling thread.
    pub threads: usize,
    /// Scoring extra: report in each [`Candidate`] the votes in the bins
    /// within `±near_bins` of its best Δ, the best bin included, as
    /// [`Candidate::near_votes`]. `Some(0)` reports the best bin's own
    /// votes and `Some(1)` the three bins around it, which is what a
    /// matcher that tolerates a frame of drift scores. `None` reports
    /// nothing and costs nothing. Default `None`.
    ///
    /// Taken from the survivor's bins, one pass over them for each survivor
    /// that is reduced to a candidate.
    pub near_bins: Option<u32>,
    /// Scoring extra: report in each [`Candidate`] its second peak, the bin
    /// with the most votes among those more than `offset_tolerance` from
    /// its best Δ, as [`Candidate::second_peak`]. A matcher that takes the
    /// ratio of the two peaks as a measure of ambiguity needs it. Default
    /// `false`, which reports nothing and costs nothing.
    ///
    /// Taken from the survivor's bins, one pass over them for each survivor
    /// that is reduced to a candidate.
    pub second_peak: bool,
    /// Scoring extra: [`Catalog::search`] returns only the `top_k`
    /// candidates with the most votes in their best bin, most first, ties
    /// to the smaller reference id, instead of every survivor in ascending
    /// reference order. `Some(0)` returns none. A search that has many
    /// survivors keeps only `top_k` candidates at a time and reduces only
    /// the survivors that make the cut. [`Catalog::search_with`] hands out
    /// every survivor whatever this says. Default `None`.
    pub top_k: Option<usize>,
}

impl Default for SearchOptions {
    fn default() -> Self {
        Self {
            fanout: Some(64),
            min_total_votes: 1,
            min_best_votes: 0,
            offset_tolerance: 2,
            min_noise_bins: 10,
            max_votes: 1 << 26,
            threads: 1,
            near_bins: None,
            second_peak: false,
            top_k: None,
        }
    }
}

/// Votes of one survivor at one offset.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Bin {
    /// `reference_time − query_time` shared by every vote in the bin.
    pub delta: i64,
    /// Votes in the bin.
    pub votes: u32,
    /// Smallest query time among the votes.
    pub first_time: u32,
    /// Largest query time among the votes.
    pub last_time: u32,
}

impl Bin {
    /// A bin of `votes` at `delta` whose query times span `first_time` to
    /// `last_time`, for callers that reduce their own bins with
    /// [`Candidate::from_bins`].
    #[must_use]
    pub const fn new(delta: i64, votes: u32, first_time: u32, last_time: u32) -> Self {
        Self {
            delta,
            votes,
            first_time,
            last_time,
        }
    }
}

/// Statistics over a candidate's bins outside `±offset_tolerance` of its
/// best Δ.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
#[non_exhaustive]
pub struct NoiseStats {
    /// Number of such bins.
    pub bins: usize,
    /// Mean votes per bin, or `0.0` below `min_noise_bins`.
    pub mean: f64,
    /// Population standard deviation of votes per bin, or `0.0` below
    /// `min_noise_bins`.
    pub std_dev: f64,
    /// Largest votes in one bin, or `0` below `min_noise_bins`.
    pub max: u32,
}

/// A survivor's best bin and noise statistics.
#[derive(Clone, Copy, Debug, PartialEq)]
#[non_exhaustive]
pub struct Candidate {
    /// Reference id.
    pub reference: u32,
    /// Votes over all of the reference's bins.
    pub total_votes: u32,
    /// Δ of the best bin (most votes; ties go to the smaller Δ).
    pub delta: i64,
    /// Votes in the best bin.
    pub votes: u32,
    /// Smallest query time in the best bin.
    pub first_time: u32,
    /// Largest query time in the best bin.
    pub last_time: u32,
    /// Statistics over the other bins.
    pub noise: NoiseStats,
    /// Votes in the bins within `±`[`SearchOptions::near_bins`] of the best
    /// Δ, the best bin included; `None` unless that option is set.
    pub near_votes: Option<u32>,
    /// The bin with the most votes among those more than
    /// [`SearchOptions::offset_tolerance`] from the best Δ (ties go to the
    /// smaller Δ): the second peak. `None` unless
    /// [`SearchOptions::second_peak`] is set, and when no bin lies that far
    /// from the best.
    pub second_peak: Option<Bin>,
}

impl Candidate {
    /// Reduce a survivor's bins (sorted by Δ ascending, each Δ once) to a
    /// candidate. `None` if `bins` is empty. The votes near the best bin
    /// (`options.near_bins`) are read off its neighbours, so they are
    /// unspecified for bins out of order.
    #[must_use]
    #[inline(always)]
    pub fn from_bins(
        reference: u32,
        total_votes: u32,
        bins: &[Bin],
        options: &SearchOptions,
    ) -> Option<Self> {
        // The first of the bins with the most votes and then the smallest Δ.
        let best = *bins.iter().min_by_key(|b| (Reverse(b.votes), b.delta))?;
        let tol = u64::from(options.offset_tolerance);
        let noise = || bins.iter().filter(|x| x.delta.abs_diff(best.delta) > tol);
        let (mut n, mut sum, mut max) = (0usize, 0.0f64, 0u32);
        for x in noise() {
            n += 1;
            sum += f64::from(x.votes);
            max = max.max(x.votes);
        }
        let (near_votes, second_peak) = if options.near_bins.is_some() || options.second_peak {
            scoring_extras(bins, &best, tol, max, options)
        } else {
            (None, None)
        };
        let noise = if n > 0 && n >= options.min_noise_bins {
            let mean = sum / n as f64;
            let var = noise()
                .map(|x| {
                    let d = f64::from(x.votes) - mean;
                    d * d
                })
                .sum::<f64>()
                / n as f64;
            NoiseStats {
                bins: n,
                mean,
                std_dev: libm::sqrt(var),
                max,
            }
        } else {
            NoiseStats {
                bins: n,
                ..NoiseStats::default()
            }
        };
        Some(Self {
            reference,
            total_votes,
            delta: best.delta,
            votes: best.votes,
            first_time: best.first_time,
            last_time: best.last_time,
            noise,
            near_votes,
            second_peak,
        })
    }
}

/// The scoring extras of a survivor whose best bin is `best` and whose bins
/// more than `tol` from its Δ have at most `max` votes: the votes near the
/// best bin and the second peak, the first of those bins with `max` votes
/// (the one with the smaller Δ, for bins in order). Out of line, so that a
/// search that asks for neither does not carry it.
#[cold]
#[inline(never)]
fn scoring_extras(
    bins: &[Bin],
    best: &Bin,
    tol: u64,
    max: u32,
    options: &SearchOptions,
) -> (Option<u32>, Option<Bin>) {
    let near_votes = options.near_bins.map(|k| votes_near(bins, best, k));
    let second_peak = if options.second_peak {
        bins.iter()
            .find(|b| b.votes == max && b.delta.abs_diff(best.delta) > tol)
            .copied()
    } else {
        None
    };
    (near_votes, second_peak)
}

/// The votes in the bins within `k` of `best`'s Δ, `best` included, read
/// off its neighbours in `bins` (sorted by Δ ascending); added up without
/// overflowing.
fn votes_near(bins: &[Bin], best: &Bin, k: u32) -> u32 {
    let k = u64::from(k);
    let at = bins.partition_point(|b| b.delta < best.delta);
    let below = bins[..at]
        .iter()
        .rev()
        .take_while(|b| best.delta.abs_diff(b.delta) <= k);
    let above = bins[at..]
        .iter()
        .take_while(|b| b.delta.abs_diff(best.delta) <= k);
    below
        .chain(above)
        .fold(0u32, |n, b| n.saturating_add(b.votes))
}

/// A reference that reached the vote floor, as [`Catalog::search_with`]
/// hands it to the visitor.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct Survivor<'a> {
    /// Reference id.
    pub reference: u32,
    /// Votes over all of the reference's bins.
    pub total_votes: u32,
    /// The bins, sorted by Δ ascending; never empty.
    pub bins: &'a [Bin],
}

impl Survivor<'_> {
    /// The reduction [`Catalog::search`] applies: best bin and noise
    /// statistics.
    ///
    /// # Panics
    ///
    /// Never for a survivor this crate hands out: its bins are never empty.
    #[must_use]
    #[inline(always)]
    pub fn candidate(&self, options: &SearchOptions) -> Candidate {
        Candidate::from_bins(self.reference, self.total_votes, self.bins, options)
            .expect("a survivor has at least one bin")
    }
}

/// A vote floor proportional to the query: the smallest `v` with
/// `v / query_rows >= min_density`, but at least `min_votes`.
///
/// `query_rows` of `0`, or a `min_density` that is not positive, yields
/// `min_votes`; a product beyond `u32::MAX` yields `u32::MAX`. With
/// `min_votes = 16` and `min_density = 0.02`, a query of 4,200 rows needs
/// 84 votes and one of 100 rows needs 16.
#[must_use]
pub fn vote_floor(query_rows: usize, min_votes: u32, min_density: f64) -> u32 {
    if query_rows == 0 || min_density.is_nan() || min_density <= 0.0 {
        return min_votes;
    }
    let n = query_rows as f64;
    let want = libm::ceil(min_density * n);
    if want >= f64::from(u32::MAX) {
        return u32::MAX;
    }
    let mut v = want.max(0.0) as u64;
    // Correct for rounding in the product: step down while the previous
    // integer still meets the density, then up until this one does.
    while v > 0 && (v - 1) as f64 / n >= min_density {
        v -= 1;
    }
    while (v as f64) / n < min_density {
        v += 1;
    }
    u32::try_from(v).unwrap_or(u32::MAX).max(min_votes)
}

/// Where one query hash's run lives: segment, query hash index, entries.
#[derive(Clone, Copy, Debug)]
struct RunLoc {
    segment: u32,
    hash: u32,
    lo: usize,
    hi: usize,
    /// Where the run's coded references start.
    at: u64,
    /// Most postings any one reference has in the run (saturating).
    mult: u8,
    /// Query times of the hash: the vote weight of a posting.
    weight: u32,
}

impl RunLoc {
    /// The run's coded references.
    #[inline]
    fn refs<'a>(&self, segments: &[Reads<'a>]) -> CodedRun<'a> {
        segments[self.segment as usize].run(self.at, self.lo, self.hi - self.lo)
    }
}

/// Per-thread buffers a search reuses.
///
/// Holds a one-byte counter, a 32-bit word, one bit and a sixty-fourth of
/// a byte per reference id of the largest catalog searched (the word for
/// a total past 255 and for the survivor index of the histogram pass, so
/// that most of its pages are never written; a bit for the survivor
/// test of the histogram pass, and a byte per block of 64 counters, which
/// a search that reads few postings sets as it writes a block so that its
/// survivor scan can leave the others out), plus the run, group, vote and
/// bin buffers. A scratch that a catalog has outgrown takes a quarter more
/// ids than the catalog has, as zeros whose pages are not written.
/// After the first search on a catalog, [`Catalog::search_with`] on a
/// query of similar size allocates nothing but the small vector of
/// segment views it collects on every search that finds one of its
/// hashes; [`Catalog::search`] also allocates its result. A search on several threads
/// ([`SearchOptions::threads`]) also starts its threads and keeps a
/// scratch per thread beyond the first in this one. One scratch serves any number of catalogs.
/// Searches leave it clean, including on an error, and so does a panic
/// inside a visitor. A search that panics part-way, which a damaged
/// catalog loaded without its checks can cause, leaves counters behind;
/// the scratch remembers that, and the next search clears every counter
/// before it counts.
#[derive(Default)]
pub struct Scratch {
    /// The high part of each reference's vote total during the totals
    /// pass ([`Tally`]), written only for a total past 255; survivor index
    /// plus one per survivor during the histogram pass; zero otherwise.
    totals: Vec<u32>,
    /// The low byte of each reference's vote total during the totals pass;
    /// zero otherwise.
    counts: Vec<u8>,
    /// The references whose totals passed 255 in the totals pass, and the
    /// survivors among them with their totals during the survivor scan.
    carried: Vec<u32>,
    carried_hits: Vec<(u32, u32)>,
    /// One byte per block of [`SCAN_BLOCK`] counters, set by the totals
    /// pass of a search that tracks and cleared by the survivor scan: the
    /// blocks that hold a counter to look at.
    touched: Vec<u8>,
    /// One bit per reference, set for survivors during the histogram pass:
    /// an L1-resident membership test for the walk of a run.
    survivor_bits: Vec<u64>,
    runs: Vec<RunLoc>,
    groups: Vec<Group>,
    survivors: Vec<u32>,
    survivor_totals: Vec<u32>,
    slots: Vec<usize>,
    cursor: Vec<usize>,
    votes: Vec<Vote>,
    bins: Vec<Bin>,
    /// The one-byte counters of the best-bin pass
    /// ([`SearchOptions::min_best_votes`]), zero between searches; the
    /// survivors it found; and the times of the run it is reading.
    bin_counts: Vec<u8>,
    bin_flags: Vec<bool>,
    run_times: Vec<u32>,
    /// Set while a search may have counters, marks or survivor bits
    /// written, cleared once it has reset them: still set at the next
    /// search only if a search stopped by panicking in between.
    dirty: bool,
    /// The scratches of the threads of a search that runs on several.
    #[cfg(feature = "std")]
    workers: Vec<std::sync::Mutex<Scratch>>,
    /// Tests force how the survivor scan finds the counters the totals
    /// pass wrote: `Some(true)` for the record of written blocks,
    /// `Some(false)` for a scan of every counter, `None` for the search's
    /// own choice.
    #[cfg(test)]
    track: Option<bool>,
    /// Tests force whether the best-bin pass runs, and its number of
    /// counters for each block of references that has survivors (at least
    /// two) so that bins share them.
    #[cfg(test)]
    bin_pass: Option<bool>,
    #[cfg(test)]
    bin_counters: Option<usize>,
    /// Tests force the number of threads (and so groups of blocks of
    /// references) of the best-bin pass.
    #[cfg(test)]
    bin_threads: Option<usize>,
    /// Tests force whether a search leaves its totals pass out and takes
    /// every live reference as a survivor: `Some(true)` wherever it may
    /// ([`may_take_all_live`]), `Some(false)` never, `None` as the search
    /// chooses.
    #[cfg(test)]
    all_live: Option<bool>,
}

impl Scratch {
    /// An empty scratch; buffers grow on first use.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Release every buffer; the next search grows them again.
    pub fn shrink_to_fit(&mut self) {
        *self = Self::default();
    }

    /// Heap bytes currently held.
    #[must_use]
    pub fn heap_bytes(&self) -> usize {
        #[cfg(feature = "std")]
        let workers = self.workers.capacity() * size_of::<std::sync::Mutex<Scratch>>()
            + self
                .workers
                .iter()
                .map(|w| crate::util::par::lock(w).heap_bytes())
                .sum::<usize>();
        #[cfg(not(feature = "std"))]
        let workers = 0;
        self.totals.capacity() * size_of::<u32>()
            + self.counts.capacity()
            + self.carried.capacity() * size_of::<u32>()
            + self.carried_hits.capacity() * size_of::<(u32, u32)>()
            + self.touched.capacity()
            + self.survivor_bits.capacity() * size_of::<u64>()
            + self.runs.capacity() * size_of::<RunLoc>()
            + self.groups.capacity() * size_of::<Group>()
            + self.survivors.capacity() * size_of::<u32>()
            + self.survivor_totals.capacity() * size_of::<u32>()
            + self.slots.capacity() * size_of::<usize>()
            + self.cursor.capacity() * size_of::<usize>()
            + self.votes.capacity() * size_of::<Vote>()
            + self.bins.capacity() * size_of::<Bin>()
            + self.bin_counts.capacity()
            + self.bin_flags.capacity()
            + self.run_times.capacity() * size_of::<u32>()
            + workers
    }

    fn fit(&mut self, n_refs: usize) {
        self.fit_counters(n_refs);
        if self.survivor_bits.len() < n_refs.div_ceil(64) {
            renew(&mut self.survivor_bits, self.totals.len().div_ceil(64));
        }
    }

    /// Size the counters and their marks for `n_refs` references, and
    /// clean them if a search panicked: all a thread of a parallel search
    /// counts into, without the survivor bits only the caller's scratch
    /// uses.
    fn fit_counters(&mut self, n_refs: usize) {
        if self.dirty {
            self.totals.fill(0);
            self.counts.fill(0);
            self.carried.clear();
            self.touched.fill(0);
            self.survivor_bits.fill(0);
            self.bin_counts.fill(0);
            self.dirty = false;
        }
        if self.totals.len() < n_refs {
            // Zeroed memory from the allocator, never a longer `Vec`: pages
            // are taken as counters in them are first written, so a thread
            // of a parallel search holds only the pages of its own range,
            // and the high parts only the pages of totals past 255. A
            // `Vec` that grows writes its new zeros, and a catalog that is
            // written to gives ids for ever: every id would take its five
            // bytes in every scratch. What is let go is all zero, so there
            // is nothing to copy. A scratch that has to grow takes a quarter
            // more than it needs, so that one in use next to a writer does
            // not start on fresh pages at every search.
            let n = if self.totals.is_empty() {
                n_refs
            } else {
                n_refs.saturating_add(n_refs / 4)
            };
            renew(&mut self.totals, n);
            renew(&mut self.counts, n);
            renew(&mut self.touched, n.div_ceil(SCAN_BLOCK));
        }
    }
}

/// Put `n` zeros from the allocator in place of `counters`, which are all
/// zero, and let the old ones go first.
fn renew<T: Clone + Default>(counters: &mut Vec<T>, n: usize) {
    *counters = Vec::new();
    *counters = alloc::vec![T::default(); n];
}

impl fmt::Debug for Scratch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scratch")
            .field("reference_capacity", &self.totals.len())
            .field("vote_capacity", &self.votes.capacity())
            .field("heap_bytes", &self.heap_bytes())
            .finish_non_exhaustive()
    }
}

/// Postings in `runs`, saturating.
fn postings_of(runs: &[RunLoc]) -> usize {
    runs.iter()
        .fold(0usize, |n, run| n.saturating_add(run.hi - run.lo))
}

/// The votes the survivors will scatter, or the error when they pass
/// `options.max_votes`.
fn vote_count(survivor_totals: &[u32], options: &SearchOptions) -> Result<usize, SearchError> {
    let n_votes = survivor_totals
        .iter()
        .fold(0u64, |acc, &t| acc.saturating_add(u64::from(t)));
    if n_votes > options.max_votes as u64 {
        return Err(SearchError::TooManyVotes {
            votes: n_votes,
            max: options.max_votes,
        });
    }
    Ok(n_votes as usize)
}

/// The histogram pass for the survivors `scratch` holds: each survivor's
/// groups are found in the runs, each survivor gets a slice of the vote
/// array sized by its exact total (a counting sort keyed by survivor), and
/// its votes are scattered there. `n_votes` is the votes of all the
/// survivors, or `None` for survivors taken without the totals pass
/// ([`Catalog::take_all_live`]): their totals are then summed from their
/// groups, and `options.max_votes` checked on them, before any vote is
/// written. `allow` is asked before the groups or the votes take more memory
/// than the scratch holds ([`Room`]). The counters and the survivor bits are
/// zero again at the end, error or not.
// Out of line: inlined into the search it moved the hot passes' code
// layout and cost about 0.5% of a search's instructions.
#[inline(never)]
fn scatter_phase(
    segments: &[Reads<'_>],
    query: &Query,
    options: &SearchOptions,
    scratch: &mut Scratch,
    n_votes: Option<usize>,
    allow: &mut dyn FnMut(usize) -> bool,
) -> Result<(), SearchError> {
    let fanout = options.fanout;
    let Scratch {
        totals,
        survivor_bits,
        runs,
        groups,
        survivors,
        survivor_totals,
        slots,
        cursor,
        votes,
        dirty,
        ..
    } = scratch;
    // The vote buffer grows by doubling, as a vector's would, but stops at
    // what `max_votes` allows.
    let grown = |held: usize, wanted: usize| {
        if held >= wanted {
            held
        } else {
            wanted
                .max(held.saturating_mul(2))
                .min(options.max_votes.max(wanted))
        }
    };
    let mut room = Room {
        query,
        allow,
        runs: runs.capacity() * size_of::<RunLoc>(),
        votes: grown(votes.len(), n_votes.unwrap_or(0)),
        most: n_votes.unwrap_or(options.max_votes),
        dropped: 0,
        refused: None,
    };
    let first = groups.capacity().max(FIRST_GROUPS);
    room.ask(first)?;
    groups.clear();
    groups.reserve_exact(first);
    // The zeroed counters hold the survivor indices (plus one) while the
    // groups are found.
    *dirty = true;
    for (i, &r) in survivors.iter().enumerate() {
        totals[r as usize] = i as u32 + 1;
        survivor_bits[(r >> 6) as usize] |= 1u64 << (r & 63);
    }
    simd::run(FindGroups {
        segments,
        fanout,
        runs,
        survivors,
        survivor_bits,
        index: totals,
        groups,
        room: &mut room,
    });
    for &r in survivors.iter() {
        totals[r as usize] = 0;
        survivor_bits[(r >> 6) as usize] &= !(1u64 << (r & 63));
    }
    *dirty = false;
    if let Some(refused) = room.refused {
        return Err(refused);
    }
    if room.dropped > 0 {
        return Err(SearchError::TooManyVotes {
            votes: room.dropped.saturating_add(votes_of(groups, query)),
            max: options.max_votes,
        });
    }
    let n_votes = if let Some(n) = n_votes {
        n
    } else {
        // A group is a survivor's postings in a run, `fanout`-capped,
        // each paired with every query time of its hash. No total
        // reaches 2³² − 1 ([`may_take_all_live`]), so the sums fit.
        survivor_totals.fill(0);
        for g in groups.iter() {
            let weight = query.times(g.hash as usize).len() as u32;
            survivor_totals[g.survivor as usize] += (g.hi - g.lo) as u32 * weight;
        }
        let n = vote_count(survivor_totals, options)?;
        room.votes = grown(votes.len(), n);
        room.ask(groups.capacity())?;
        n
    };
    slots.clear();
    slots.push(0);
    let mut end = 0;
    for &total in survivor_totals.iter() {
        end += total as usize;
        slots.push(end);
    }
    // The scatter writes every slot of `votes[..n_votes]` exactly once
    // (the cursors end at the slice ends), so stale contents need no zero
    // fill; only grow when a search needs more, to a fresh buffer after the
    // old one is freed: its contents are dead, so nothing is copied and the
    // two are never held at once.
    if votes.len() < n_votes {
        *votes = Vec::new();
        votes.resize(room.votes, (0, 0));
    }
    let votes = &mut votes[..n_votes];
    cursor.clear();
    cursor.extend_from_slice(&slots[..survivors.len()]);
    write_votes(segments, query, groups, cursor, votes);
    debug_assert!(
        cursor.iter().zip(&slots[1..]).all(|(c, s)| c == s),
        "scatter count mismatch"
    );
    Ok(())
}

/// Most one-byte counters the best-bin pass has in all (64 MiB), give or
/// take the fewest of a block. Past it the counters are shared by more bins,
/// which lets more survivors through to be binned but leaves none out.
const BIN_COUNTERS_MOST: usize = 1 << 26;

/// Fewest counters of a block of references that has survivors: few enough
/// that a search of a few survivors holds next to none.
const BIN_BLOCK_COUNTERS: usize = 16;

/// Most blocks the best-bin pass cuts the references into (a power of two,
/// so that a block's index needs no bounds check).
const BIN_BLOCKS: usize = 256;

/// Multiplier of the hash that spreads `(reference, Δ)` over the counters
/// of the best-bin pass: the top bits of the product depend on every bit
/// of the pair.
const BIN_HASH: u64 = 0x9E37_79B9_7F4A_7C15;

/// Postings of the runs the best-bin pass reads per vote of the survivors,
/// at most: where there are more, the survivors are few, and binning their
/// votes costs less than the pass.
const BIN_PASS_POSTINGS: usize = 16;

/// Postings of the runs per live reference from which a search with a
/// best-bin floor leaves its totals pass out ([`Catalog::all_live`]): with
/// that many, nearly every reference reaches the floor on the total, so the
/// pass would leave out next to none. On the real catalog (120,329
/// references), the slowest tenth of the loose clips (floors of 16) read 25
/// to 43 postings per reference, the pass kept 90 to 98 % of the
/// references, and they searched a fifth faster without it, on one thread
/// and on four; clips under 10 postings per reference searched slower
/// without it, up to six times for the smallest.
const ALL_LIVE_POSTINGS: usize = 12;

/// The references a [`BinPass`] casts votes for: `lo..hi`, `hi` at most 2³².
#[derive(Clone, Copy)]
struct Share {
    lo: u64,
    hi: u64,
}

impl Share {
    /// Every reference.
    const ALL: Self = Self {
        lo: 0,
        hi: 1 << u32::BITS,
    };

    /// Whether some references are left out.
    #[inline(always)]
    fn is_cut(self) -> bool {
        self.lo != 0 || self.hi < Self::ALL.hi
    }

    #[inline(always)]
    fn holds(self, r: u32) -> bool {
        self.lo <= u64::from(r) && u64::from(r) < self.hi
    }

    /// Whether a block of references in `base..=bound` may hold one.
    #[inline(always)]
    fn overlaps(self, base: u32, bound: u32) -> bool {
        u64::from(bound) >= self.lo && u64::from(base) < self.hi
    }
}

/// The counters of the best-bin pass for one block of references: a power
/// of two of them from `base`, which `shift` says how many (`64 - shift` is
/// their base-2 logarithm), so that the top bits of a hash index them.
#[derive(Clone, Copy, Default)]
struct BinBlock {
    base: u32,
    shift: u32,
}

/// How the best-bin pass lays out its counters, which the survivors, their
/// totals and the floor decide and nothing else does.
///
/// The references are cut into blocks of `1 << span`, the fewest that reach
/// the last survivor with at most [`BIN_BLOCKS`] blocks, and every block that
/// holds survivors has counters of its own, one to every quarter of the
/// floor in its survivors' votes. A bin's counter is one of its block's,
/// so a bin shares a counter only with bins of its own block: which
/// survivors without a bin at the floor the pass flags is the same however
/// the blocks are shared out between threads.
#[cfg_attr(test, derive(Clone))]
struct BinLayout {
    /// The references of a block are those that agree on every bit from
    /// this one up.
    span: u32,
    /// The blocks up to the last survivor's.
    #[cfg(feature = "std")]
    len: usize,
    /// The votes of each block's survivors.
    votes: [usize; BIN_BLOCKS],
    blocks: [BinBlock; BIN_BLOCKS],
    /// The counters of all the blocks.
    counters: usize,
}

impl BinLayout {
    /// The blocks that hold `survivors` (ascending, not empty) and their
    /// votes, given the survivors' `totals`; no counters yet.
    fn new(survivors: &[u32], totals: &[u32]) -> Self {
        let last = survivors.last().copied().unwrap_or(0);
        let span = (u32::BITS - last.leading_zeros()).saturating_sub(BIN_BLOCKS.ilog2());
        let mut votes = [0usize; BIN_BLOCKS];
        for (&r, &total) in survivors.iter().zip(totals) {
            let block = &mut votes[(r >> span) as usize % BIN_BLOCKS];
            *block = block.saturating_add(total as usize);
        }
        Self {
            span,
            #[cfg(feature = "std")]
            len: (last >> span) as usize + 1,
            votes,
            blocks: [BinBlock::default(); BIN_BLOCKS],
            counters: 0,
        }
    }

    /// The votes of every survivor, saturating.
    fn votes(&self) -> usize {
        self.votes.iter().fold(0, |n, &v| n.saturating_add(v))
    }

    /// The blocks that hold survivors.
    #[cfg(any(feature = "std", test))]
    fn used(&self) -> usize {
        self.votes.iter().filter(|&&v| v > 0).count()
    }

    /// Give each block with votes its counters, one after another, a power
    /// of two to each. A counter takes a quarter of the floor in votes on
    /// average, at most: few enough that votes of different bins rarely add
    /// up to the floor in one (at a floor of 16, about one counter in
    /// 150,000), and few counters enough to stay in a core's cache. A table
    /// of four times as many counters ran a sixth slower on the real clips,
    /// and one of half as many a seventh slower. Past [`BIN_COUNTERS_MOST`]
    /// in all every block has fewer, in proportion. Tests set `forced`
    /// counters for every block, so that bins share them.
    fn size(&mut self, floor: u32, forced: Option<usize>) {
        // The base-2 logarithm of each block's counters.
        let mut logs = [0u8; BIN_BLOCKS];
        for (log, &votes) in logs.iter_mut().zip(&self.votes) {
            if votes > 0 {
                let wanted = match forced {
                    Some(n) => n.max(2),
                    None => (votes.saturating_mul(4) / floor as usize).max(BIN_BLOCK_COUNTERS),
                };
                *log = wanted.next_power_of_two().ilog2() as u8;
            }
        }
        let counters = |logs: &[u8; BIN_BLOCKS]| {
            logs.iter()
                .zip(&self.votes)
                .filter(|&(_, &votes)| votes > 0)
                .fold(0usize, |n, (&log, _)| n.saturating_add(1 << log))
        };
        if forced.is_none() {
            // Halve the counters of every block that has more than its
            // fewest until all fit.
            let fewest = BIN_BLOCK_COUNTERS.ilog2() as u8;
            while counters(&logs) > BIN_COUNTERS_MOST {
                for log in logs.iter_mut().filter(|log| **log > fewest) {
                    *log -= 1;
                }
            }
        }
        let mut base = 0u32;
        for ((block, &votes), &log) in self.blocks.iter_mut().zip(&self.votes).zip(&logs) {
            *block = if votes > 0 {
                BinBlock {
                    base,
                    shift: u64::BITS - u32::from(log),
                }
            } else {
                // No survivor casts a vote in this block.
                BinBlock {
                    base,
                    shift: u64::BITS - 1,
                }
            };
            if votes > 0 {
                base += 1 << log;
            }
        }
        self.counters = base as usize;
    }

    /// The first counter of block `b`, or the end of them all for the block
    /// after the last.
    #[cfg(feature = "std")]
    fn base(&self, b: usize) -> usize {
        if b < self.len {
            self.blocks[b].base as usize
        } else {
            self.counters
        }
    }

    /// Cut the blocks into at most `threads` groups of neighbouring blocks
    /// whose survivors cast about the same votes, and make the base of each
    /// block the offset in its own group's counters.
    #[cfg(feature = "std")]
    fn split(&mut self, survivors: &[u32], threads: usize) -> Vec<BinGroup> {
        // Group `t` starts at the block where the votes before it reach its
        // share.
        let votes = self.votes();
        let mut cuts = Vec::with_capacity(threads + 1);
        cuts.push(0);
        let (mut next, mut seen) = (0, 0usize);
        for t in 1..threads {
            let share = votes / threads * t;
            while next < self.len && seen < share {
                seen = seen.saturating_add(self.votes[next]);
                next += 1;
            }
            cuts.push(next);
        }
        cuts.push(self.len);
        let first_survivor =
            |block: usize| survivors.partition_point(|&r| ((r >> self.span) as usize) < block);
        let groups: Vec<BinGroup> = cuts
            .windows(2)
            .filter(|cut| cut[0] < cut[1])
            .map(|cut| BinGroup {
                blocks: cut[0]..cut[1],
                counters: self.base(cut[0])..self.base(cut[1]),
                survivors: first_survivor(cut[0])..first_survivor(cut[1]),
            })
            .collect();
        for group in &groups {
            let from = group.counters.start as u32;
            for block in &mut self.blocks[group.blocks.clone()] {
                block.base -= from;
            }
        }
        groups
    }
}

/// What one thread of the best-bin pass counts: the references of a run of
/// blocks, with the counters and the survivors that are theirs.
#[cfg(feature = "std")]
struct BinGroup {
    blocks: Range<usize>,
    counters: Range<usize>,
    survivors: Range<usize>,
}

/// Leave out the survivors in `scratch` that have no bin of
/// `options.min_best_votes` votes ([`SearchOptions::min_best_votes`]), or
/// enough of them that binning the rest costs less than finding them.
///
/// A survivor with fewer votes in all than the floor goes first. If the
/// others' votes are few beside the postings of the runs, they stay as
/// they are, and their bins decide. Otherwise the best-bin pass
/// ([`BinPass`]) counts their votes into one-byte counters by a hash of
/// reference and Δ, and keeps the survivors one of whose votes brought a
/// counter to the floor: every survivor with a bin that reaches it, and
/// perhaps some whose bins share a counter, which their bins then show.
/// The counters are laid out by blocks of references ([`BinLayout`]), so
/// the survivors kept are the same on every number of threads, and so is
/// their count of votes, which `options.max_votes` bounds. A search that
/// reads many postings cuts the blocks into one group per thread
/// ([`BinWork::run_parallel`]). The counters and the survivor bits are zero
/// again at the end.
#[inline(never)]
fn best_bin_filter(
    segments: &[Reads<'_>],
    query: &Query,
    options: &SearchOptions,
    scratch: &mut Scratch,
    references: usize,
) {
    let floor = options.min_best_votes;
    #[cfg(test)]
    let (forced_pass, forced_counters, forced_threads) =
        (scratch.bin_pass, scratch.bin_counters, scratch.bin_threads);
    let Scratch {
        totals,
        survivor_bits,
        runs,
        survivors,
        survivor_totals,
        bin_counts,
        bin_flags,
        run_times,
        dirty,
        #[cfg(feature = "std")]
        workers,
        ..
    } = scratch;
    keep_survivors(survivors, survivor_totals, |_, total| total >= floor);
    if survivors.is_empty() {
        return;
    }
    let mut layout = BinLayout::new(survivors, survivor_totals);
    let votes = layout.votes();
    let worth = votes.saturating_mul(BIN_PASS_POSTINGS) >= postings_of(runs);
    #[cfg(test)]
    let worth = forced_pass.unwrap_or(worth);
    if !worth {
        return;
    }
    // The threads the pass runs on, one group of blocks each.
    #[cfg(feature = "std")]
    let threads = bin_threads(
        options,
        postings_of(runs).saturating_add(votes),
        layout.used(),
    );
    #[cfg(not(feature = "std"))]
    let threads = 1;
    // Without `std` there is only the one thread, whatever a test forces.
    #[cfg(test)]
    let threads = forced_threads.map_or(threads, |t| {
        if cfg!(feature = "std") {
            t.clamp(1, layout.used())
        } else {
            1
        }
    });
    #[cfg(test)]
    let forced = forced_counters;
    #[cfg(not(test))]
    let forced = None;
    layout.size(floor, forced);
    if bin_counts.len() < layout.counters {
        bin_counts.resize(layout.counters, 0);
    }
    bin_flags.clear();
    bin_flags.resize(survivors.len(), false);
    *dirty = true;
    for (i, &r) in survivors.iter().enumerate() {
        totals[r as usize] = i as u32 + 1;
        survivor_bits[(r >> 6) as usize] |= 1u64 << (r & 63);
    }
    #[cfg(feature = "std")]
    let groups = if threads > 1 {
        layout.split(survivors, threads)
    } else {
        Vec::new()
    };
    #[cfg(not(feature = "std"))]
    debug_assert_eq!(threads, 1, "one thread without `std`");
    let pass = BinWork {
        segments,
        query,
        fanout: options.fanout,
        runs,
        survivor_bits,
        index: totals,
        blocks: &layout.blocks,
        span: layout.span,
        // A counter counts to 255 at most, which is then all it says of a
        // floor above that.
        reach: u8::try_from(floor).unwrap_or(u8::MAX),
        // The survivors are distinct references of the catalog.
        every: survivors.len() == references,
    };
    let counts = &mut bin_counts[..layout.counters];
    #[cfg(feature = "std")]
    if groups.len() > 1 {
        pass.run_parallel(&groups, counts, bin_flags, run_times, workers);
    } else {
        pass.run_share(Share::ALL, 0, counts, bin_flags, run_times);
    }
    #[cfg(not(feature = "std"))]
    pass.run_share(Share::ALL, 0, counts, bin_flags, run_times);
    for &r in survivors.iter() {
        totals[r as usize] = 0;
        survivor_bits[(r >> 6) as usize] &= !(1u64 << (r & 63));
    }
    *dirty = false;
    keep_survivors(survivors, survivor_totals, |i, _| bin_flags[i]);
}

/// Keep the survivors (and their totals) for which `keep`, given the
/// survivor's index and total, holds, in their order.
fn keep_survivors(
    survivors: &mut Vec<u32>,
    survivor_totals: &mut Vec<u32>,
    mut keep: impl FnMut(usize, u32) -> bool,
) {
    let mut kept = 0;
    for i in 0..survivors.len() {
        if keep(i, survivor_totals[i]) {
            survivors[kept] = survivors[i];
            survivor_totals[kept] = survivor_totals[i];
            kept += 1;
        }
    }
    survivors.truncate(kept);
    survivor_totals.truncate(kept);
}

/// What the threads of the best-bin pass share while they count.
struct BinWork<'a> {
    segments: &'a [Reads<'a>],
    query: &'a Query,
    fanout: Option<usize>,
    runs: &'a [RunLoc],
    survivor_bits: &'a [u64],
    index: &'a [u32],
    /// The counters of each block of references (see [`BinLayout`]), as
    /// offsets in the counters of the thread that has the block.
    blocks: &'a [BinBlock; BIN_BLOCKS],
    span: u32,
    reach: u8,
    /// Every reference of the catalog is a survivor, so that a posting
    /// needs no look at the survivor bits.
    every: bool,
}

impl BinWork<'_> {
    /// Count the votes of the references `share` holds into `counts`, which
    /// are zero again at the end. `found` is the flags of their survivors,
    /// which begin at survivor `first`, and `times` a buffer for the times
    /// of a run.
    fn run_share(
        &self,
        share: Share,
        first: usize,
        counts: &mut [u8],
        found: &mut [bool],
        times: &mut Vec<u32>,
    ) {
        if self.every {
            simd::run(self.pass::<true>(share, first, counts, found, times));
        } else {
            simd::run(self.pass::<false>(share, first, counts, found, times));
        }
        counts.fill(0);
    }

    /// The pass of [`BinWork::run_share`], compiled without the look at the
    /// survivor bits when `EVERY` reference is a survivor.
    #[inline(always)]
    fn pass<'s, const EVERY: bool>(
        &'s self,
        share: Share,
        first: usize,
        counts: &'s mut [u8],
        found: &'s mut [bool],
        times: &'s mut Vec<u32>,
    ) -> BinPass<'s, EVERY> {
        BinPass {
            segments: self.segments,
            query: self.query,
            fanout: self.fanout,
            runs: self.runs,
            survivor_bits: self.survivor_bits,
            index: self.index,
            share,
            blocks: self.blocks,
            span: self.span,
            counts,
            reach: self.reach,
            found,
            first,
            times,
        }
    }

    /// [`BinWork::run_share`] on a thread for each of `groups`: a group
    /// has the references of a run of blocks, and a thread reads only the
    /// postings of those (a packed run is halved to find them, a run coded
    /// as gaps is read by the blocks that can hold them). The first group is
    /// the calling thread's, with the scratch's own buffer for times; the
    /// others take the buffer of a worker scratch. The groups have counters
    /// and flags of their own, so the threads share nothing they write.
    ///
    /// A counter is shared by the bins of one block only, whichever thread
    /// has it, so the survivors found are those of one thread.
    #[cfg(feature = "std")]
    fn run_parallel(
        &self,
        groups: &[BinGroup],
        counts: &mut [u8],
        found: &mut [bool],
        times: &mut Vec<u32>,
        workers: &mut Vec<std::sync::Mutex<Scratch>>,
    ) {
        use crate::util::par::{lock, run_tasks};
        use std::sync::Mutex;
        let threads = groups.len();
        while workers.len() < threads - 1 {
            workers.push(Mutex::new(Scratch::default()));
        }
        let workers = &workers[..threads - 1];
        let (mut counts, mut found, mut times) = (counts, found, Some(times));
        let mut tasks = Vec::with_capacity(threads);
        for group in groups {
            let (mine, rest) = counts.split_at_mut(group.counters.len());
            counts = rest;
            let (flags, rest) = found.split_at_mut(group.survivors.len());
            found = rest;
            tasks.push(Mutex::new(Some((mine, flags, times.take()))));
        }
        run_tasks(threads, threads, |t| {
            let (counts, found, own) = lock(&tasks[t]).take().expect("a task is run once");
            let group = &groups[t];
            let share = Share {
                lo: (group.blocks.start as u64) << self.span,
                hi: (group.blocks.end as u64) << self.span,
            };
            if let Some(times) = own {
                self.run_share(share, group.survivors.start, counts, found, times);
            } else {
                let mut worker = lock(&workers[t - 1]);
                self.run_share(
                    share,
                    group.survivors.start,
                    counts,
                    found,
                    &mut worker.run_times,
                );
            }
        });
    }
}

/// The best-bin pass of [`best_bin_filter`]: every vote of a survivor
/// whose reference `share` holds is counted into one of `counts`, one-byte
/// counters, by a hash of its reference and its Δ within the counters of
/// its reference's block, and a survivor is found once one of its votes
/// brings its counter to `reach` or past it. A counter stops at one short
/// of `reach`, so that a vote that finds it there is the one that brings it
/// to the floor, and so is every vote after it.
///
/// Every vote of one bin goes to the same counter (a Δ is hashed as its
/// low 32 bits, which are the same for every vote of the bin), so every
/// survivor with a bin of `reach` votes is found. The runs are read in
/// order, each with its times, as the totals pass reads them: a
/// reference's postings past the fanout cast no votes here either.
/// `survivor_bits` and `index` hold the survivors as for [`FindGroups`],
/// and `found` gets a flag per survivor the share holds, from survivor
/// `first`.
///
/// A share of some of the references reads only their postings: in a
/// packed run the pass finds them by halving it, and in a run coded as gaps
/// it skips the blocks whose references lie outside.
///
/// On a large catalog much of the pass waits for counters to arrive from
/// a table larger than a core's cache, which it prefetches `BIN_AHEAD`
/// votes ahead where the decoder can. Counting the votes in blocks of
/// 32 KiB of counters instead, each vote held in its block's list until a megabyte of them
/// had gathered, ran no faster on 962,632 references and 8 % slower on the
/// real catalog: writing and reading the lists cost what the misses
/// had.
struct BinPass<'a, const EVERY: bool> {
    segments: &'a [Reads<'a>],
    query: &'a Query,
    fanout: Option<usize>,
    runs: &'a [RunLoc],
    survivor_bits: &'a [u64],
    index: &'a [u32],
    share: Share,
    blocks: &'a [BinBlock; BIN_BLOCKS],
    span: u32,
    counts: &'a mut [u8],
    reach: u8,
    found: &'a mut [bool],
    first: usize,
    /// The times of the run being read.
    times: &'a mut Vec<u32>,
}

/// First entry in `lo..hi` whose reference is not below `bound`, or `hi`,
/// for a bound that may lie past the references.
#[inline(always)]
fn first_not_below_in<D: Decoder>(
    refs: View<'_>,
    lo: usize,
    hi: usize,
    bound: u64,
    decoder: D,
) -> usize {
    match u32::try_from(bound) {
        Ok(0) => lo,
        Ok(r) => first_not_below(refs, lo, hi, r, decoder),
        Err(_) => hi,
    }
}

/// Call `f` with the references of `run` that `share` holds, and their
/// positions in it: a packed run has been cut to the share already.
#[inline(always)]
fn for_each_held<D: Decoder>(
    run: &CodedRun<'_>,
    share: Share,
    decoder: D,
    mut f: impl FnMut(usize, u32),
) {
    match run {
        CodedRun::Gaps(coded) if share.is_cut() => coded.for_each_where(
            decoder,
            |base, bound| share.overlaps(base, bound),
            #[inline(always)]
            |i, r| {
                if share.holds(r) {
                    f(i, r);
                }
            },
        ),
        _ => run.for_each_in(decoder, f),
    }
}

/// Decode the times of entries `span` of `run`'s segment into `times`.
#[inline(always)]
fn read_times<D: Decoder>(
    segments: &[Reads<'_>],
    run: &RunLoc,
    (lo, hi): (usize, usize),
    decoder: D,
    times: &mut Vec<u32>,
) {
    times.clear();
    times.reserve(hi - lo);
    let view = segments[run.segment as usize].times();
    // Whole blocks as they come, then the values past the last one.
    let rest = view.for_each_block(
        lo,
        hi,
        decoder,
        #[inline(always)]
        |_, block, n| {
            if n == LANES {
                times.extend_from_slice(block);
            } else {
                times.extend_from_slice(&block[..n]);
            }
        },
    );
    view.for_each(rest, hi, |t| times.push(t));
}

/// The entries of each run of the batch of `runs` from `from` that `share`
/// reads, with their references and times loaded, while the batch before it
/// is read: a packed run is cut at the share's references, and any other is
/// read whole.
#[inline(always)]
fn load_spans<D: Decoder>(
    segments: &[Reads<'_>],
    runs: &[RunLoc],
    from: usize,
    share: Share,
    decoder: D,
    spans: &mut [(usize, usize); RUN_BATCH],
) {
    let cut = share.is_cut();
    let batch = &runs[from.min(runs.len())..(from + RUN_BATCH).min(runs.len())];
    let mut acc = 0u32;
    for (run, span) in batch.iter().zip(spans.iter_mut()) {
        let segment = &segments[run.segment as usize];
        *span = (run.lo, run.hi);
        if cut && let CodedRun::Packed { refs, lo, hi } = run.refs(segments) {
            let from = first_not_below_in(refs, lo, hi, share.lo, decoder);
            let to = first_not_below_in(refs, from, hi, share.hi, decoder);
            *span = (from, to);
            if from < to {
                // Packed references are `bits` each from where the run
                // starts.
                let at = run.at + (from - lo) as u64 * u64::from(refs.bits());
                acc ^=
                    segment.touch_refs(at, to - from, simd::WINDOW - 1) ^ segment.times().get(from);
            }
        } else {
            acc ^= segment.touch_refs(run.at, run.hi - run.lo, simd::WINDOW - 1)
                ^ segment.times().get(run.lo);
        }
    }
    core::hint::black_box(acc);
}

impl<const EVERY: bool> Pass for BinPass<'_, EVERY> {
    type Out = ();

    #[inline(always)]
    #[expect(
        clippy::too_many_lines,
        reason = "one loop that is inlined whole: counting through a type of its own cost 9 % more instructions"
    )]
    fn run<D: Decoder>(self, decoder: D) {
        let Self {
            segments,
            query,
            fanout,
            runs,
            survivor_bits,
            index,
            share,
            blocks,
            span,
            counts,
            reach,
            found,
            first,
            times,
        } = self;
        // With `EVERY`, every reference is a survivor.
        let is_survivor =
            |r: u32| EVERY || survivor_bits[(r >> 6) as usize] & (1u64 << (r & 63)) != 0;
        // The counter and the reference of each vote cast whose counter is
        // on its way, where the decoder prefetches: the last `BIN_AHEAD` of
        // the `cast` so far, by `cast % BIN_AHEAD`.
        let mut pending = [(0u32, 0u32); BIN_AHEAD];
        let mut cast = 0usize;
        let mut count = |r: u32, delta: u32| {
            let pair = u64::from(r) << 32 | u64::from(delta);
            let block = blocks[(r >> span) as usize % BIN_BLOCKS];
            let at = block.base as usize + (pair.wrapping_mul(BIN_HASH) >> block.shift) as usize;
            if D::PREFETCH {
                // Ask for this vote's counter, and count the vote cast
                // `BIN_AHEAD` votes ago, whose counter has had time to come.
                decoder.prefetch(&counts[at]);
                let slot = cast % BIN_AHEAD;
                if cast >= BIN_AHEAD {
                    let (was, from) = pending[slot];
                    if bump(counts, was as usize, reach) {
                        found[index[from as usize] as usize - 1 - first] = true;
                    }
                }
                // Fewer counters than 2³² (`BIN_COUNTERS_MOST`).
                pending[slot] = (at as u32, r);
                cast += 1;
            } else if bump(counts, at, reach) {
                found[index[r as usize] as usize - 1 - first] = true;
            }
        };
        // As in `count_run!`: the largest multiplicity that proves no
        // reference of a run reaches the fanout.
        let whole = fanout.map_or(0, |f| f.min(usize::from(u8::MAX) - 1));
        let n = runs.len();
        let cut = share.is_cut();
        let (mut now, mut ahead) = ([(0, 0); RUN_BATCH], [(0, 0); RUN_BATCH]);
        load_spans(segments, runs, 0, share, decoder, &mut now);
        for k in (0..n).step_by(RUN_BATCH) {
            load_spans(segments, runs, k + RUN_BATCH, share, decoder, &mut ahead);
            for (run, &(lo, hi)) in runs[k..(k + RUN_BATCH).min(n)].iter().zip(&now) {
                if lo == hi {
                    continue;
                }
                read_times(segments, run, (lo, hi), decoder, times);
                let times = &times[..];
                let qts = query.times(run.hash as usize);
                let refs = match run.refs(segments) {
                    CodedRun::Packed { refs, .. } if cut => CodedRun::Packed { refs, lo, hi },
                    refs => refs,
                };
                match fanout {
                    Some(f) if usize::from(run.mult) > whole => {
                        let (mut last, mut streak) = (!refs.first(), 0usize);
                        for_each_held(
                            &refs,
                            share,
                            decoder,
                            #[inline(always)]
                            |i, r| {
                                streak = if r == last { streak + 1 } else { 0 };
                                last = r;
                                if streak < f && is_survivor(r) {
                                    for &qt in qts {
                                        count(r, times[i].wrapping_sub(qt));
                                    }
                                }
                            },
                        );
                    }
                    // Every posting votes, which on real catalogs is nearly
                    // every run, and most hashes are at one query time.
                    _ => {
                        if let [qt] = *qts {
                            for_each_held(
                                &refs,
                                share,
                                decoder,
                                #[inline(always)]
                                |i, r| {
                                    if is_survivor(r) {
                                        count(r, times[i].wrapping_sub(qt));
                                    }
                                },
                            );
                        } else {
                            for_each_held(
                                &refs,
                                share,
                                decoder,
                                #[inline(always)]
                                |i, r| {
                                    if is_survivor(r) {
                                        for &qt in qts {
                                            count(r, times[i].wrapping_sub(qt));
                                        }
                                    }
                                },
                            );
                        }
                    }
                }
            }
            (now, ahead) = (ahead, now);
        }
        // The votes still pending, in the order they were cast.
        for k in cast.saturating_sub(BIN_AHEAD)..cast {
            let (at, r) = pending[k % BIN_AHEAD];
            if bump(counts, at as usize, reach) {
                found[index[r as usize] as usize - 1 - first] = true;
            }
        }
    }
}

/// Count a vote in counter `at`, and say whether it brings the counter to
/// `reach`. A counter stops one short of `reach`: the vote that finds it
/// there brings it to the floor, as does every one after it.
#[inline(always)]
fn bump(counts: &mut [u8], at: usize, reach: u8) -> bool {
    let c = &mut counts[at];
    let n = *c + 1;
    if n >= reach {
        true
    } else {
        *c = n;
        false
    }
}

/// Votes the best-bin pass casts between asking for a vote's counter and
/// counting the vote in it, where the decoder prefetches
/// ([`Decoder::PREFETCH`]): the line arrives while the votes in between
/// are decoded and counted. On an AWS `m8id.2xlarge` with the real
/// catalog grown to 2 B postings, 8, 16, 32 and 64 votes ahead summed
/// 1,379, 1,279, 1,271 and 1,319 ms over the clips; 16 and 32 were equal
/// at 0.5 B.
const BIN_AHEAD: usize = 32;

/// Postings a search reads before it is cut across threads. Starting the
/// threads and adding their counters together costs a few tenths of a
/// millisecond; on the real clips that paid only for searches of 5 ms and
/// more on one thread, about two million postings.
/// Unit tests lower it so that their small catalogs take the parallel
/// path.
#[cfg(feature = "std")]
const PARALLEL_POSTINGS: usize = if cfg!(test) { 64 } else { 1 << 21 };

/// The threads a search over `runs` runs on, or `None` for one: what the
/// options ask for, at most the hardware's, and only for a search that
/// reads enough postings.
#[cfg(feature = "std")]
fn parallel_threads(options: &SearchOptions, runs: &[RunLoc]) -> Option<usize> {
    if options.threads <= 1 {
        return None;
    }
    let postings = postings_of(runs);
    if postings < PARALLEL_POSTINGS {
        return None;
    }
    // Every thread gets a quarter of the threshold's postings at least.
    let threads = options
        .threads
        .min(crate::util::par::hardware())
        .min(postings / (PARALLEL_POSTINGS / 4));
    (threads > 1).then_some(threads)
}

/// Postings read and votes cast, together, that a thread of the best-bin
/// pass has at least. On the real clips the pass took about 2.5 ns for each
/// of them, so a thread has 0.65 ms of work at least, against about 0.2 ms
/// to start it and join it: a pass of 2.8 ms on one thread took 1.6 ms on
/// four.
/// Unit tests lower it so that their small catalogs take the parallel
/// path.
#[cfg(feature = "std")]
const BIN_THREAD_WORK: usize = if cfg!(test) { 32 } else { 1 << 18 };

/// The threads the best-bin pass runs on, for a pass that reads and casts
/// `work` postings and votes between `survivors` survivors: what the
/// options ask for, at most the hardware's, and no more than keep each
/// thread busy ([`BIN_THREAD_WORK`]) and give each a survivor.
#[cfg(feature = "std")]
fn bin_threads(options: &SearchOptions, work: usize, survivors: usize) -> usize {
    options
        .threads
        .min(crate::util::par::hardware())
        .min(work / BIN_THREAD_WORK)
        .min(survivors)
        .max(1)
}

/// Query hashes per directory batch. The batch after the one being
/// resolved is loaded first, so its slots arrive while this one resolves:
/// plain loads whose results go nowhere, which overlap in the memory
/// system the way a prefetch would, on every target and without `unsafe`.
/// The batch sizes were swept: half of these cost 13 % of search time,
/// twice these gained nothing more.
const LOOKUP_BATCH: usize = 32;
/// Runs per totals batch, loaded one batch ahead the same way.
const RUN_BATCH: usize = 16;
/// Vote groups per batch of the histogram pass, loaded one batch ahead.
const GROUP_BATCH: usize = 32;
/// Counters per block of the survivor scan; a block is reduced with a
/// bitwise OR, which a 32-bit lane does without SSE4.1, and all-zero
/// blocks are skipped. In a search that records which blocks its totals
/// pass wrote, one byte of the scratch stands for each block.
const SCAN_BLOCK: usize = 64;

/// Locate every query hash's run in every segment.
///
/// A lookup is one directory slot whose address depends only on the hash,
/// so the lookups are independent: the slots of the hashes ahead are asked
/// for while the one before resolves (see [`Segment::locate_each`]). Hashes
/// the query kept no times for cast no votes and are not located.
///
/// Kept out of line, as the other phases are: the lookup loops then
/// compile the same whatever the search around them does.
#[inline(never)]
fn locate<'a>(segments: impl Iterator<Item = &'a Segment>, query: &Query, runs: &mut Vec<RunLoc>) {
    simd::run(Locate {
        segments,
        query,
        runs,
    });
}

/// [`locate`] as a pass, so that where the CPU can prefetch it asks for the
/// slots ahead with a prefetch, which holds nothing up, where loading them
/// held the instructions after the load up until they arrived.
struct Locate<'a, 'q, I: Iterator<Item = &'a Segment>> {
    segments: I,
    query: &'q Query,
    runs: &'q mut Vec<RunLoc>,
}

impl<'a, I: Iterator<Item = &'a Segment>> Pass for Locate<'a, '_, I> {
    type Out = ();

    #[inline(always)]
    fn run<D: Decoder>(self, decoder: D) {
        let Self {
            segments,
            query,
            runs,
        } = self;
        runs.clear();
        // A hash keeps no times only when the cap is zero, and then none does.
        if query.is_empty() {
            return;
        }
        let hashes = query.hashes();
        for (si, seg) in segments.enumerate() {
            seg.locate_each(decoder, hashes, LOOKUP_BATCH, |qi, run| {
                runs.push(RunLoc {
                    segment: si as u32,
                    hash: qi as u32,
                    lo: run.lo,
                    hi: run.hi,
                    at: run.at,
                    mult: run.mult,
                    weight: u32::try_from(query.times(qi).len()).unwrap_or(u32::MAX),
                });
            });
        }
    }
}

/// How the totals pass records the blocks of counters it writes.
///
/// A search picks one of the two implementations once, before the pass,
/// and the pass is compiled for it: whether a counter store also marks
/// its block costs no branch per posting. What a store needs sits beside
/// the counters in [`Counters`], and is nothing at all for [`ScanAll`],
/// so that path's store is the bare counter add.
trait Marks: Copy {
    /// What marks the blocks written, if anything.
    type Store<'a>;

    /// Note that the counter of reference `r` is written.
    fn mark(store: &mut Self::Store<'_>, r: u32);
}

/// Record nothing: the survivor scan reads every counter, which on a
/// catalog of few references is cheaper than a byte store per posting.
#[derive(Clone, Copy)]
struct ScanAll;

impl Marks for ScanAll {
    type Store<'a> = ();

    #[inline(always)]
    fn mark((): &mut Self::Store<'_>, _: u32) {}
}

/// Record the block of [`SCAN_BLOCK`] counters that holds reference `r`.
#[derive(Clone, Copy)]
struct MarkBlocks;

impl Marks for MarkBlocks {
    type Store<'a> = &'a mut [u8];

    #[inline(always)]
    fn mark(touched: &mut Self::Store<'_>, r: u32) {
        touched[r as usize / SCAN_BLOCK] = 1;
    }
}

/// The counters of the totals pass, and the record of which blocks of
/// them were written. A pass takes the two halves apart once and then
/// writes both together, so the record stays in step with the counters
/// whichever way the pass counts.
struct Counters<'a, M: Marks> {
    /// One vote total per reference.
    tally: Tally<'a>,
    /// What marks the blocks written: one byte per [`SCAN_BLOCK`]
    /// counters, or nothing.
    marks: M::Store<'a>,
}

/// The vote totals of the totals pass, each in two parts: its low byte in
/// `low`, one per reference, which nearly every add touches alone, and the
/// rest (the total shifted right by eight) in `high`, which only a total
/// past 255 reaches. `carried` lists the references whose high part is
/// not zero, in the order they first carried.
///
/// A byte per reference keeps the counters a posting adds to in a core's
/// cache well past a million references, where a 32-bit total did not:
/// adding up the references of the real clips over 962,632 references
/// took 1.1 ns a posting in bytes and 2.5 ns in 32-bit totals, and the
/// adds were two thirds of a search's time.
struct Tally<'a> {
    low: &'a mut [u8],
    high: &'a mut [u32],
    carried: &'a mut Vec<u32>,
}

impl Tally<'_> {
    /// Add `votes` to reference `r`'s total, which must stay below 2³².
    #[inline(always)]
    fn add(&mut self, r: u32, votes: u32) {
        let low = &mut self.low[r as usize];
        let sum = u32::from(*low) + votes;
        *low = sum as u8;
        if sum > 0xFF {
            self.carry(r, sum >> 8);
        }
    }

    /// Add `votes` to `r`'s total, saturating: a total of `u32::MAX` or
    /// more reads as `u32::MAX`, so an overflow is detectable afterwards.
    #[inline]
    fn add_saturating(&mut self, r: u32, votes: u32) {
        let low = &mut self.low[r as usize];
        let sum = u64::from(*low) + u64::from(votes);
        *low = sum as u8;
        if sum > 0xFF {
            self.carry(r, u32::try_from(sum >> 8).unwrap_or(u32::MAX));
        }
    }

    /// Add `high` to `r`'s high part, saturating, and list `r` if it had
    /// none: out of line, as a total past 255 is rare.
    #[cold]
    #[inline(never)]
    fn carry(&mut self, r: u32, high: u32) {
        let h = &mut self.high[r as usize];
        if *h == 0 {
            self.carried.push(r);
        }
        *h = h.saturating_add(high);
    }

    /// `r`'s total, or `u32::MAX` for a total of that or more.
    fn total(&self, r: u32) -> u32 {
        let total = u64::from(self.high[r as usize]) << 8 | u64::from(self.low[r as usize]);
        u32::try_from(total).unwrap_or(u32::MAX)
    }
}

/// [`Tally::carry`] on the parts of a tally, for the loops that hold them
/// apart so as to keep their addresses in registers: add `add` to `r`'s high
/// part, saturating, and list `r` in `carried` if it had none.
#[cold]
#[inline(never)]
fn carry_into(high: &mut [u32], carried: &mut Vec<u32>, r: u32, add: u32) {
    let h = &mut high[r as usize];
    if *h == 0 {
        carried.push(r);
    }
    *h = h.saturating_add(add);
}

/// How many runs ahead of the one a block-decoding totals pass is counting
/// have their first lines asked for.
const AHEAD_RUNS: usize = 6;
/// The most lines of a run asked for ahead: as many as the run covers, up
/// to this; the rest of a long run arrives as the decoder streams through
/// it. 16 lines was slower everywhere, 8 left a sixth of the gain at 2 B
/// postings on a Xeon 6975P-C (and, as a fixed count, cost small catalogs
/// what it gained large ones).
const AHEAD_LINES: usize = 12;

/// Ask `decoder` for the first lines of `run`'s coded references (at most
/// [`AHEAD_LINES`]), ahead of the pass that reads them.
#[inline(always)]
fn prefetch_run<D: Decoder>(segments: &[Reads<'_>], decoder: D, run: &RunLoc) {
    segments[run.segment as usize].prefetch_refs::<D, AHEAD_LINES>(
        decoder,
        run.at,
        run.hi - run.lo,
    );
}

/// References a block-decoding totals pass decodes before it counts them:
/// a run of up to this many is decoded whole, a longer one in pieces.
const STRETCH: usize = 512;

/// Add `votes` to the counter of every reference in `refs`: the counting
/// half of the totals pass, over references a decoder has just written.
///
/// Out of line and over a slice, so that the counters' address and length
/// stay in registers for the whole loop: counted straight from a vector
/// block's lanes inside the pass, they were reloaded from the stack for
/// every reference.
#[inline(never)]
fn count_stretch<M: Marks>(
    tally: &mut Tally<'_>,
    marks: &mut M::Store<'_>,
    refs: &[u32],
    votes: u32,
) {
    let Tally { low, high, carried } = tally;
    for &r in refs {
        let slot = &mut low[r as usize];
        let sum = u32::from(*slot) + votes;
        *slot = sum as u8;
        if sum > 0xFF {
            carry_into(high, carried, r, sum >> 8);
        }
        M::mark(marks, r);
    }
}

/// [`count_stretch`] for a vote of one, which is nearly every run: a counter
/// is incremented and carries when it wraps, four references at a time
/// so that the loop's own branch is one in four.
#[inline(never)]
fn count_ones<M: Marks>(tally: &mut Tally<'_>, marks: &mut M::Store<'_>, refs: &[u32]) {
    let Tally { low, high, carried } = tally;
    let (quads, rest) = refs.as_chunks::<4>();
    for quad in quads {
        for &r in quad {
            let slot = &mut low[r as usize];
            *slot = slot.wrapping_add(1);
            if *slot == 0 {
                carry_into(high, carried, r, 1);
            }
            M::mark(marks, r);
        }
    }
    for &r in rest {
        let slot = &mut low[r as usize];
        *slot = slot.wrapping_add(1);
        if *slot == 0 {
            carry_into(high, carried, r, 1);
        }
        M::mark(marks, r);
    }
}

/// Totals pass: each run adds `query_times × min(count, fanout)` to each
/// reference in it.
///
/// When no counter can overflow (every run's full contribution fits in
/// 32 bits, which is every practical query) the runs are decoded eight
/// references at a time where the CPU can (the `simd` feature), as a
/// stream otherwise, and counted with plain adds; when one can, they are
/// counted with saturating adds, so an overflow stays detectable
/// afterwards.
fn totals_pass<'a, M: Marks>(
    counters: Counters<'a, M>,
    segments: &'a [Reads<'a>],
    fanout: Option<usize>,
    runs: &'a [RunLoc],
) {
    if u32::try_from(vote_bound(runs, fanout)).is_ok() {
        simd::run(CountPlain {
            segments,
            fanout,
            runs,
            counters,
        });
    } else {
        count_direct(segments, fanout, runs, counters);
    }
}

/// Most votes one reference can collect from `runs` (saturating): no
/// reference has more than `mult` postings in a run (unless that is
/// saturated), and no more than `fanout` of them vote, so a total gains at
/// most this much from each run.
fn vote_bound(runs: &[RunLoc], fanout: Option<usize>) -> u64 {
    let cap = fanout.unwrap_or(usize::MAX);
    runs.iter().fold(0u64, |b, run| {
        let most = if run.mult == u8::MAX {
            usize::MAX
        } else {
            usize::from(run.mult)
        };
        let per_reference = (run.hi - run.lo).min(cap).min(most) as u64;
        b.saturating_add(per_reference.saturating_mul(u64::from(run.weight)))
    })
}

/// Whether a search with `options` over `runs` may leave its totals pass
/// out and take every live reference as a survivor
/// ([`Catalog::take_all_live`]) with none of its candidates, their totals
/// or its overflow error changed: it has a best-bin floor, which the
/// best-bin pass then applies to every live reference's votes; the floor
/// on the total is at or below it, so that a reference with a bin at the
/// best-bin floor reaches it too; and no total can reach 2³² − 1, which
/// the totals pass would report as an overflow.
fn may_take_all_live(options: &SearchOptions, runs: &[RunLoc]) -> bool {
    options.min_best_votes > 1
        && options.min_total_votes <= options.min_best_votes
        && vote_bound(runs, options.fanout) < u64::from(u32::MAX)
}

/// The body of [`for_each_run`], and of its copy inside a block-decoding
/// pass.
macro_rules! for_each_run {
    ($segments:expr, $runs:expr, $reach:expr, $visit:expr) => {{
        let (segments, runs): (&[Reads<'_>], &[RunLoc]) = ($segments, $runs);
        let mut visit = $visit;
        let n = runs.len();
        let touch = |from: usize, to: usize| {
            let acc = runs[from.min(n)..to.min(n)].iter().fold(0u32, |acc, run| {
                acc ^ segments[run.segment as usize].touch_refs(run.at, run.hi - run.lo, $reach)
            });
            core::hint::black_box(acc);
        };
        touch(0, RUN_BATCH);
        for k in (0..n).step_by(RUN_BATCH) {
            touch(k + RUN_BATCH, k + 2 * RUN_BATCH);
            for run in &runs[k..(k + RUN_BATCH).min(n)] {
                visit(run.refs(segments), run.weight, run.mult);
            }
        }
    }};
}

/// Visit every run's references with its vote weight. Each batch of runs
/// is loaded while the batch before it is visited.
fn for_each_run(segments: &[Reads<'_>], runs: &[RunLoc], visit: impl FnMut(CodedRun<'_>, u32, u8)) {
    // One field at a time reads 8 bytes from the byte a field starts in.
    for_each_run!(segments, runs, Packed::SLACK, visit);
}

/// The plain totals pass over one run: `$each` reads a run in which every
/// posting counts, which is how the stream and the block passes differ.
///
/// Inside a run a reference's postings are neighbours, so an entry is its
/// reference's `fanout + 1`th or later posting exactly when the
/// `fanout` entries before it have its reference: a count of the streak
/// so far answers that without a second read of the run.
macro_rules! count_run {
    ($decoder:expr, $fanout:expr, $tally:expr, $marks:expr, $each:expr) => {{
        let fanout: Option<usize> = $fanout;
        // The largest multiplicity that proves no reference of a run
        // reaches the fanout. A saturated multiplicity is only a lower
        // bound, so it proves nothing whatever the fanout.
        let whole = fanout.map_or(0, |f| f.min(usize::from(u8::MAX) - 1));
        let each = $each;
        move |run: CodedRun<'_>, qc: u32, mult: u8| match fanout {
            // Every posting counts, which on real catalogs is nearly every
            // run.
            Some(_) if usize::from(mult) <= whole => each(run, qc, &mut *$tally, &mut *$marks),
            Some(f) => {
                // Unlike the first reference, so the first entry starts a
                // streak.
                let (mut last, mut streak) = (!run.first(), 0usize);
                run.for_each_in(
                    $decoder,
                    // Forced in, as the plain pass's closure is: outside
                    // the function that enabled the kernel's instructions
                    // a block costs calls.
                    #[inline(always)]
                    |_, r| {
                        streak = if r == last { streak + 1 } else { 0 };
                        last = r;
                        $tally.add(r, qc * u32::from(streak < f));
                        M::mark(&mut *$marks, r);
                    },
                );
            }
            None => each(run, qc, &mut *$tally, &mut *$marks),
        }
    }};
}

/// The arms of [`count_run`] for the block pass, with one call of `$each`
/// where `count_run` has two: it is inlined where the pass that enabled the
/// kernel's instructions is, which it is not with the arms' two calls.
macro_rules! count_arm {
    ($run:expr, $qc:expr, $mult:expr, $fanout:expr, $whole:expr, $decoder:expr, $tally:expr, $marks:expr, $each:expr) => {{
        let (run, qc, mult): (CodedRun<'_>, u32, u8) = ($run, $qc, $mult);
        // Every posting counts, which on real catalogs is nearly every
        // run. One call of `$each`, so that it is inlined where the pass
        // that enabled the kernel's instructions is.
        if $fanout.is_none() || usize::from(mult) <= $whole {
            $each(run, qc, &mut *$tally, &mut *$marks);
        } else {
            let f = $fanout.unwrap_or(usize::MAX);
            // Unlike the first reference, so the first entry starts a
            // streak.
            let (mut last, mut streak) = (!run.first(), 0usize);
            run.for_each_in(
                $decoder,
                // Forced in, as the plain pass's closure is: outside
                // the function that enabled the kernel's instructions
                // a block costs calls.
                #[inline(always)]
                |_, r| {
                    streak = if r == last { streak + 1 } else { 0 };
                    last = r;
                    $tally.add(r, qc * u32::from(streak < f));
                    M::mark(&mut *$marks, r);
                },
            );
        }
    }};
}

/// The totals pass with plain adds.
struct CountPlain<'a, M: Marks> {
    segments: &'a [Reads<'a>],
    fanout: Option<usize>,
    runs: &'a [RunLoc],
    counters: Counters<'a, M>,
}

impl<M: Marks> Pass for CountPlain<'_, M> {
    type Out = ();

    /// Without a kernel this is [`count_plain`], a function of its own
    /// whose code does not depend on this module; with one, the same pass
    /// with whole runs decoded in blocks, inlined into the caller that
    /// enabled the kernel's instructions.
    #[inline(always)]
    fn run<D: Decoder>(self, decoder: D) {
        let Self {
            segments,
            fanout,
            runs,
            counters,
        } = self;
        if !D::BLOCKS {
            return count_plain(segments, fanout, runs, counters);
        }
        let Counters {
            mut tally,
            mut marks,
        } = counters;
        let (tally, marks) = (&mut tally, &mut marks);
        // The references of the runs that vote once each are decoded into
        // one buffer, which is counted whenever it is full: a count loop
        // that runs for the length of a buffer rather than a run is
        // mispredicted once in many runs. Zeroed once for the pass.
        let mut stretch = [0u32; STRETCH];
        let mut filled = 0usize;
        let whole = fanout.map_or(0, |f| f.min(usize::from(u8::MAX) - 1));
        let mut each =
            |run: CodedRun<'_>, qc: u32, tally: &mut Tally<'_>, marks: &mut M::Store<'_>| {
                if qc == 1 {
                    run.fill_chunks(
                        decoder,
                        &mut stretch,
                        &mut filled,
                        // Forced in with the block loop around it: outside the
                        // function that enabled the kernel's instructions a
                        // block costs calls.
                        #[inline(always)]
                        |refs| count_ones::<M>(tally, marks, refs),
                    );
                } else {
                    // Another weight is counted on its own, after what the
                    // buffer holds: the order of the adds does not matter.
                    count_ones::<M>(tally, marks, &stretch[..filled]);
                    filled = 0;
                    run.fill_chunks(
                        decoder,
                        &mut stretch,
                        &mut filled,
                        #[inline(always)]
                        |refs| count_stretch::<M>(tally, marks, refs, qc),
                    );
                    count_stretch::<M>(tally, marks, &stretch[..filled], qc);
                    filled = 0;
                }
            };
        // Where the decoder prefetches, the first lines of the runs `AHEAD_RUNS`
        // ahead are asked for as the pass goes: spread over the pass they
        // overlap with its work, where loading a batch of runs at a time
        // stalled it.
        for next in runs.iter().take(AHEAD_RUNS) {
            prefetch_run(segments, decoder, next);
        }
        for (k, run) in runs.iter().enumerate() {
            if let Some(next) = runs.get(k + AHEAD_RUNS) {
                prefetch_run(segments, decoder, next);
            }
            // A block reads a window from the byte its first gap starts in.
            count_arm!(
                run.refs(segments),
                run.weight,
                run.mult,
                fanout,
                whole,
                decoder,
                tally,
                marks,
                each
            );
        }
        count_ones::<M>(tally, marks, &stretch[..filled]);
    }
}

/// Count every run with plain adds, decoding each run a field at a time.
fn count_plain<M: Marks>(
    segments: &[Reads<'_>],
    fanout: Option<usize>,
    runs: &[RunLoc],
    counters: Counters<'_, M>,
) {
    let Counters {
        mut tally,
        mut marks,
    } = counters;
    let (tally, marks) = (&mut tally, &mut marks);
    let each = |run: CodedRun<'_>, qc: u32, tally: &mut Tally<'_>, marks: &mut M::Store<'_>| {
        run.for_each(|r| {
            tally.add(r, qc);
            M::mark(marks, r);
        });
    };
    for_each_run(
        segments,
        runs,
        count_run!(Scalar, fanout, tally, marks, each),
    );
}

/// Count every run straight into the counters, saturating at `u32::MAX`
/// so an overflow is detectable afterwards. An entry counts unless the
/// `fanout` entries before it have its reference.
fn count_direct<M: Marks>(
    segments: &[Reads<'_>],
    fanout: Option<usize>,
    runs: &[RunLoc],
    counters: Counters<'_, M>,
) {
    let Counters {
        mut tally,
        mut marks,
    } = counters;
    let marks = &mut marks;
    let f = fanout.unwrap_or(usize::MAX);
    for_each_run(segments, runs, |run, qc, _| {
        let (mut last, mut streak) = (!run.first(), 0usize);
        run.for_each(|r| {
            streak = if r == last { streak + 1 } else { 0 };
            last = r;
            let v = if streak < f { qc } else { 0 };
            tally.add_saturating(r, v);
            M::mark(marks, r);
        });
    });
}

/// One survivor's postings in one run, `fanout`-capped: entries
/// `lo..hi` of `segment`, each paired with every time of query hash
/// `hash`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Group {
    segment: u32,
    hash: u32,
    survivor: u32,
    lo: usize,
    hi: usize,
}

/// The votes `groups` cast, saturating.
fn votes_of(groups: &[Group], query: &Query) -> u64 {
    groups.iter().fold(0u64, |n, g| {
        let weight = query.times(g.hash as usize).len() as u64;
        n.saturating_add(((g.hi - g.lo) as u64).saturating_mul(weight))
    })
}

/// Groups the first buffer for them has room for: 2.5 KiB.
const FIRST_GROUPS: usize = 64;

/// The memory of the histogram pass, of which the groups and the votes are
/// all but a little: how much more it takes is asked before it takes it.
struct Room<'a> {
    query: &'a Query,
    /// Asked with the bytes the runs, groups and votes would come to hold in
    /// all.
    allow: &'a mut dyn FnMut(usize) -> bool,
    /// The bytes of the runs, which are located by now.
    runs: usize,
    /// The votes there will be room for, as far as they are known.
    votes: usize,
    /// The most groups a search that is let through has. Each casts a vote at
    /// least, so more of them are past the search's votes, or past
    /// `max_votes` where those are not counted yet.
    most: usize,
    /// The votes of the groups dropped once there were more than `most`: the
    /// search is past `max_votes`, and only their number is still wanted.
    dropped: u64,
    /// Why the groups may not grow, once they may not.
    refused: Option<SearchError>,
}

impl Room<'_> {
    /// Ask to hold `groups` groups beside the rest.
    fn ask(&mut self, groups: usize) -> Result<(), SearchError> {
        let bytes = groups
            .saturating_mul(size_of::<Group>())
            .saturating_add(self.votes.saturating_mul(size_of::<Vote>()))
            .saturating_add(self.runs);
        if (self.allow)(bytes) {
            Ok(())
        } else {
            Err(SearchError::Refused { bytes })
        }
    }

    /// Make room in `groups`, which is full, for one more. It grows by
    /// doubling, as a vector would, but to no more than `most` and one, and
    /// not without asking. Where it may not grow it is emptied: the search is
    /// refused, and what is left of its run writes over the room it has.
    #[cold]
    #[inline(never)]
    fn grow(&mut self, groups: &mut Vec<Group>) {
        let held = groups.len();
        if held > self.most {
            self.dropped = self.dropped.saturating_add(votes_of(groups, self.query));
            groups.clear();
            return;
        }
        let capacity = held
            .saturating_mul(2)
            .min(self.most.saturating_add(1))
            .max(held + 1);
        if self.refused.is_none() {
            self.refused = self.ask(capacity).err();
        }
        if self.refused.is_none() {
            groups.reserve_exact(capacity - held);
        } else {
            groups.clear();
        }
    }
}

/// First half of the histogram pass: find every survivor's group in every
/// run, in run order then reference order (`index` then holds each
/// survivor's index plus one, and `survivors` ascend).
///
/// A run is grouped by reference, ascending. Packed references are read
/// where they are: a run with few survivors relative to its length is
/// searched for each survivor, and a run with many is walked once with a
/// bitmap membership test per group. References coded as gaps are read in
/// order, but every block of them starts from a whole reference, so only
/// the blocks whose span of references holds a survivor are decoded; the
/// rest cost a read of their first fields. A group of a survivor never
/// reaches into a block passed over, which would have held the survivor,
/// so a group ends where the reference changes or the decoded stretch
/// does. A group is no longer than the run's multiplicity, so its end is
/// not looked for when that is one. The references are decoded through
/// the pass's decoder and are still cached from the totals pass.
struct FindGroups<'a, 'r> {
    segments: &'a [Reads<'a>],
    fanout: Option<usize>,
    runs: &'a [RunLoc],
    survivors: &'a [u32],
    survivor_bits: &'a [u64],
    index: &'a [u32],
    groups: &'a mut Vec<Group>,
    room: &'a mut Room<'r>,
}

impl Pass for FindGroups<'_, '_> {
    type Out = ();

    #[inline(always)]
    #[allow(
        clippy::too_many_lines,
        reason = "one loop that is inlined whole, with an arm for each way to read a run"
    )]
    fn run<D: Decoder>(self, decoder: D) {
        let Self {
            segments,
            fanout,
            runs,
            survivors,
            survivor_bits,
            index,
            groups,
            room,
        } = self;
        groups.clear();
        debug_assert!(survivors.is_sorted(), "survivors ascend");
        let n_surv = survivors.len();
        let is_survivor = |r: u32| survivor_bits[(r >> 6) as usize] & (1u64 << (r & 63)) != 0;
        // The runs were read by the totals pass, but a clip reads more of
        // them than the cache holds and a search for a reference in a run
        // is a chain of dependent loads: the first lines of the runs ahead
        // are asked for, as in the totals pass.
        for next in runs.iter().take(AHEAD_RUNS) {
            prefetch_run(segments, decoder, next);
        }
        for (k, run) in runs.iter().enumerate() {
            if let Some(next) = runs.get(k + AHEAD_RUNS) {
                prefetch_run(segments, decoder, next);
            }
            let (run_lo, run_hi) = (run.lo, run.hi);
            let len = run_hi - run_lo;
            if room.refused.is_some() {
                break;
            }
            // Groups as entries of the segment. A full buffer is the one
            // branch a push has anyway, so asking for more costs the others
            // nothing.
            let mut push = |i: usize, j: usize, survivor: u32| {
                let end = fanout.map_or(j, |f| j.min(i.saturating_add(f)));
                if groups.len() == groups.capacity() {
                    room.grow(groups);
                }
                groups.push(Group {
                    segment: run.segment,
                    hash: run.hash,
                    survivor,
                    lo: i,
                    hi: end,
                });
            };
            let refs = match run.refs(segments) {
                CodedRun::Packed { refs, .. } => refs,
                CodedRun::Gaps(coded) => {
                    gap_groups(
                        &coded,
                        run_lo,
                        run.mult,
                        survivors,
                        is_survivor,
                        index,
                        decoder,
                        &mut push,
                    );
                    continue;
                }
            };
            // Probing costs about `survivors × log2(len)`; walking costs `len`.
            let probe_cost =
                n_surv.saturating_mul((usize::BITS - len.leading_zeros()) as usize + 1);
            if probe_cost < len {
                // The most postings a group can have; a saturated multiplicity
                // is only a lower bound.
                let longest = if run.mult == u8::MAX {
                    len
                } else {
                    usize::from(run.mult)
                };
                let mut lo = run_lo;
                for (sv, &r) in survivors.iter().enumerate() {
                    let i = first_not_below(refs, lo, run_hi, r, decoder);
                    if i == run_hi {
                        break;
                    }
                    lo = i;
                    if refs.get(i) != r {
                        continue;
                    }
                    let j = if longest == 1 {
                        i + 1
                    } else {
                        let end = run_hi.min(i.saturating_add(longest));
                        refs.partition_point(i + 1, end, |x| x == r)
                    };
                    push(i, j, sv as u32);
                    lo = j;
                }
            } else if run.mult == 1 {
                // Every posting is its own group: a membership test per
                // posting, no search for the group's end.
                let mut i = run_lo;
                refs.for_each_in(run_lo, run_hi, decoder, |r| {
                    if is_survivor(r) {
                        push(i, i + 1, index[r as usize] - 1);
                    }
                    i += 1;
                });
            } else {
                // One read of the run: a group ends where the reference
                // changes.
                let (mut i, mut start, mut current) = (run_lo, run_lo, refs.get(run_lo));
                refs.for_each_in(run_lo, run_hi, decoder, |r| {
                    if r != current {
                        if is_survivor(current) {
                            push(start, i, index[current as usize] - 1);
                        }
                        (start, current) = (i, r);
                    }
                    i += 1;
                });
                if is_survivor(current) {
                    push(start, run_hi, index[current as usize] - 1);
                }
            }
        }
    }
}

/// Longest range a search for a reference reads in blocks, where the
/// decoder has a kernel: a block answers for eight entries without a
/// branch that depends on them, which beats halving up to three blocks.
/// Measured on runs of 17, 48 and 136 postings: reading runs of 17 this
/// way took a tenth off the pass; reading up to 64 entries, or halving a
/// longer range down to 32 first, cost a sixth to a half more.
const SCAN: usize = 24;

/// First entry in `lo..hi` whose reference is not below `r`, or `hi`; the
/// references in the range are ascending.
#[inline(always)]
fn first_not_below<D: Decoder>(
    refs: View<'_>,
    mut lo: usize,
    hi: usize,
    r: u32,
    decoder: D,
) -> usize {
    if hi - lo >= Packed::BLOCK_MIN
        && hi - lo <= SCAN
        && let Some(mut blocks) = refs.blocks(lo, decoder)
    {
        while lo < hi {
            let Some(block) = blocks.next() else {
                return refs.partition_point(lo, hi, |x| x < r);
            };
            let n = (hi - lo).min(LANES);
            // Ascending, so the entries below `r` are the block's
            // first ones and their count is where `r` belongs.
            let below = block
                .iter()
                .enumerate()
                .filter(|&(lane, &x)| lane < n && x < r)
                .count();
            lo += below;
            if below < n {
                break;
            }
        }
        return lo;
    }
    refs.partition_point(lo, hi, |x| x < r)
}

/// The groups of [`FindGroups`] in a run of references coded as gaps,
/// at positions from `run_lo`: only the blocks whose span of references
/// holds a survivor are decoded, and a group ends where the reference
/// changes or the decoded stretch does.
#[expect(clippy::too_many_arguments, reason = "the state of `FindGroups`")]
#[inline(always)]
fn gap_groups<D: Decoder>(
    coded: &Coded<'_>,
    run_lo: usize,
    mult: u8,
    survivors: &[u32],
    is_survivor: impl Fn(u32) -> bool,
    index: &[u32],
    decoder: D,
    mut push: impl FnMut(usize, usize, u32),
) {
    // The first survivor not below the blocks offered so far.
    let mut next = 0;
    let want = |lo: u32, hi: u32| {
        next += survivors[next..].partition_point(|&s| s < lo);
        survivors.get(next).is_some_and(|&s| s <= hi)
    };
    if mult == 1 {
        coded.for_each_where(decoder, want, |i, r| {
            if is_survivor(r) {
                push(run_lo + i, run_lo + i + 1, index[r as usize] - 1);
            }
        });
        return;
    }
    // The group being read (its first position and reference), and the
    // position after the last one read.
    let mut open: Option<(usize, u32)> = None;
    let mut after = 0;
    coded.for_each_where(decoder, want, |i, r| {
        match open {
            Some((_, current)) if i == after && r == current => {}
            _ => {
                if let Some((start, current)) = open
                    && is_survivor(current)
                {
                    push(run_lo + start, run_lo + after, index[current as usize] - 1);
                }
                open = Some((i, r));
            }
        }
        after = i + 1;
    });
    if let Some((start, current)) = open
        && is_survivor(current)
    {
        push(run_lo + start, run_lo + after, index[current as usize] - 1);
    }
}

/// Second half of the histogram pass: write each group's votes at its
/// survivor's cursor. The times of a group are the first cold lines of the
/// search, so each batch of groups is loaded while the batch before it is
/// written.
fn write_votes(
    segments: &[Reads<'_>],
    query: &Query,
    groups: &[Group],
    cursor: &mut [usize],
    votes: &mut [Vote],
) {
    let n = groups.len();
    let touch = |from: usize, to: usize| {
        let acc = groups[from.min(n)..to.min(n)].iter().fold(0u32, |acc, g| {
            acc ^ segments[g.segment as usize].times().get(g.lo)
        });
        core::hint::black_box(acc);
    };
    touch(0, GROUP_BATCH);
    for k in (0..n).step_by(GROUP_BATCH) {
        touch(k + GROUP_BATCH, k + 2 * GROUP_BATCH);
        for g in &groups[k..(k + GROUP_BATCH).min(n)] {
            let times = segments[g.segment as usize].times();
            let qts = query.times(g.hash as usize);
            let c = &mut cursor[g.survivor as usize];
            let postings = (g.lo..g.hi).map(|i| times.get(i));
            // Most hashes are at one query time, and a loop over one is
            // compiled for many: it costs more than the vote it writes.
            if let [qt] = *qts {
                for t in postings {
                    votes[*c] = vote(t, qt);
                    *c += 1;
                }
            } else {
                for t in postings {
                    for &qt in qts {
                        votes[*c] = vote(t, qt);
                        *c += 1;
                    }
                }
            }
        }
    }
}

/// One vote: its Δ modulo 2³², read as a signed number, and the query time
/// it was cast at. Eight bytes, where the whole Δ beside the query time
/// took sixteen.
///
/// Nothing is lost: the posting's time is the two added back, and the Δ is
/// that time less the query time. While no time of a search reaches 2³¹
/// the signed number is the Δ itself and the votes are sorted by it as
/// they are; otherwise [`bins_of`] sorts them by the Δ it works out.
type Vote = (i32, u32);

/// The vote of a posting at `time` that met `query_time`.
#[inline]
fn vote(time: u32, query_time: u32) -> Vote {
    (time.wrapping_sub(query_time).cast_signed(), query_time)
}

/// The Δ of a vote: `reference_time − query_time`.
#[inline]
fn delta_of((wrapped, query_time): Vote) -> i64 {
    i64::from(query_time.wrapping_add_signed(wrapped)) - i64::from(query_time)
}

/// Sort one survivor's votes by Δ and merge equal Δs into bins. `narrow`
/// says that no time of the search reaches 2³¹, so that every Δ fits the
/// 32 bits a [`Vote`] keeps of it.
fn bins_of(votes: &mut [Vote], narrow: bool, bins: &mut Vec<Bin>) {
    if narrow {
        bins_by(votes, bins, |vote| vote.0);
    } else {
        bins_by(votes, bins, delta_of);
    }
}

/// Sort votes by `delta`, which is their Δ, and merge equal Δs into bins.
fn bins_by<D>(votes: &mut [Vote], bins: &mut Vec<Bin>, delta: impl Fn(Vote) -> D)
where
    D: Ord + Copy + Into<i64>,
{
    votes.sort_unstable_by_key(|&vote| delta(vote));
    bins.clear();
    let mut i = 0;
    while i < votes.len() {
        let at = delta(votes[i]);
        let (mut n, mut first, mut last) = (0u32, u32::MAX, 0u32);
        while i < votes.len() && delta(votes[i]) == at {
            n += 1;
            first = first.min(votes[i].1);
            last = last.max(votes[i].1);
            i += 1;
        }
        bins.push(Bin {
            delta: at.into(),
            votes: n,
            first_time: first,
            last_time: last,
        });
    }
}

/// A candidate on the heap of a search that keeps its `top_k`: ordered
/// from the one to keep first to the one to drop first, by the votes in its
/// best bin, most first, and then by its reference, smallest first.
struct Ranked {
    votes: u32,
    candidate: Candidate,
}

impl Ranked {
    fn key(&self) -> (Reverse<u32>, u32) {
        (Reverse(self.votes), self.candidate.reference)
    }
}

// Two candidates of one search never share a reference, so the key is a
// total order.
impl PartialEq for Ranked {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

impl Eq for Ranked {}

impl PartialOrd for Ranked {
    fn partial_cmp(&self, other: &Self) -> Option<core::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Ranked {
    fn cmp(&self, other: &Self) -> core::cmp::Ordering {
        self.key().cmp(&other.key())
    }
}

impl Catalog {
    /// Search for references that reach the vote floor and return one
    /// [`Candidate`] per survivor, in ascending reference order; with
    /// [`SearchOptions::top_k`], only the candidates with the most votes in
    /// their best bin, most first.
    ///
    /// # Errors
    ///
    /// [`SearchError`] when a reference's vote total overflows or the
    /// survivors would scatter more than `options.max_votes` votes. Both
    /// are detected before any vote is written.
    pub fn search(
        &self,
        query: &Query,
        options: &SearchOptions,
        scratch: &mut Scratch,
    ) -> Result<Vec<Candidate>, SearchError> {
        self.search_all(query, options, scratch, &mut |_| true)
    }

    /// [`Catalog::search`] that asks `allow` before it takes the memory of
    /// its histogram, for a caller that shares its memory between searches
    /// or wants to give one up part-way.
    ///
    /// Most of a search's memory is that of its survivors' votes, and how
    /// many they are is known only once the postings are counted: next to none
    /// for a floor that few references reach, and up to 40 bytes for each of
    /// [`SearchOptions::max_votes`] for one that most do. `allow` is given the
    /// bytes the buffers of `scratch` for them would come to hold, what they
    /// hold already included, and answers whether they may. It is asked once
    /// by a search that has survivors, before the histogram pass, and again
    /// each time that pass finds it needs more than it asked for, never with
    /// less; a search without survivors does not ask. The rest of a
    /// scratch, its counters above all, is sized by the catalog and is not in
    /// the number.
    ///
    /// ```
    /// use hashtally::{Catalog, Posting, Query, Scratch, SearchError, SearchOptions, Segment};
    ///
    /// let rows = [Posting::new(7, 0, 10), Posting::new(8, 0, 11)];
    /// let catalog = Catalog::from_segment(Segment::from_postings(rows.to_vec()));
    /// let query = Query::from_pairs([(7, 0), (8, 1)], None);
    /// let options = SearchOptions::default();
    /// let mut scratch = Scratch::new();
    /// let found = catalog.search_within(&query, &options, &mut scratch, |bytes| bytes < 1 << 20)?;
    /// assert_eq!(found[0].votes, 2);
    /// let refused = catalog.search_within(&query, &options, &mut scratch, |_| false);
    /// assert!(matches!(refused, Err(SearchError::Refused { .. })));
    /// # Ok::<(), SearchError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// As [`Catalog::search`], and [`SearchError::Refused`] when `allow` says
    /// no.
    pub fn search_within<A>(
        &self,
        query: &Query,
        options: &SearchOptions,
        scratch: &mut Scratch,
        mut allow: A,
    ) -> Result<Vec<Candidate>, SearchError>
    where
        A: FnMut(usize) -> bool,
    {
        self.search_all(query, options, scratch, &mut allow)
    }

    /// [`Catalog::search_within`] for any check: one copy of the search in a
    /// program, however many checks it has.
    fn search_all(
        &self,
        query: &Query,
        options: &SearchOptions,
        scratch: &mut Scratch,
        allow: &mut dyn FnMut(usize) -> bool,
    ) -> Result<Vec<Candidate>, SearchError> {
        if let Some(k) = options.top_k {
            return self.search_top(query, options, scratch, k, allow);
        }
        let mut out = Vec::new();
        let visit = |s: Survivor<'_>| out.push(s.candidate(options));
        self.search_asking(query, options, scratch, visit, allow)?;
        Ok(out)
    }

    /// [`Catalog::search`] for the `k` candidates with the most votes in
    /// their best bin: a heap of `k` holds the best so far, and a survivor
    /// is reduced to a candidate only when it beats the worst of them.
    fn search_top(
        &self,
        query: &Query,
        options: &SearchOptions,
        scratch: &mut Scratch,
        k: usize,
        allow: &mut dyn FnMut(usize) -> bool,
    ) -> Result<Vec<Candidate>, SearchError> {
        let mut heap = BinaryHeap::with_capacity(k.min(1 << 10));
        let visit = |s: Survivor<'_>| {
            // The best bin's votes, which `Candidate::votes` will say.
            let votes = s.bins.iter().map(|b| b.votes).max().unwrap_or(0);
            let key = (Reverse(votes), s.reference);
            if heap.len() < k {
                heap.push(Ranked {
                    votes,
                    candidate: s.candidate(options),
                });
            } else if let Some(mut worst) = heap.peek_mut()
                && key < worst.key()
            {
                *worst = Ranked {
                    votes,
                    candidate: s.candidate(options),
                };
            }
        };
        self.search_asking(query, options, scratch, visit, allow)?;
        Ok(heap
            .into_sorted_vec()
            .into_iter()
            .map(|r| r.candidate)
            .collect())
    }

    /// Like [`Catalog::search`], but hand each [`Survivor`] to `visit`
    /// instead of reducing it, in ascending reference order.
    /// [`Survivor::candidate`] is the reduction `search` applies.
    ///
    /// # Errors
    ///
    /// As [`Catalog::search`].
    pub fn search_with<F>(
        &self,
        query: &Query,
        options: &SearchOptions,
        scratch: &mut Scratch,
        visit: F,
    ) -> Result<(), SearchError>
    where
        F: FnMut(Survivor<'_>),
    {
        self.search_asking(query, options, scratch, visit, &mut |_| true)
    }

    /// Every search: [`Catalog::search_with`] with the check of
    /// [`Catalog::search_within`].
    fn search_asking<F>(
        &self,
        query: &Query,
        options: &SearchOptions,
        scratch: &mut Scratch,
        mut visit: F,
        allow: &mut dyn FnMut(usize) -> bool,
    ) -> Result<(), SearchError>
    where
        F: FnMut(Survivor<'_>),
    {
        let fanout = options.fanout;
        // A fanout of zero lets no posting vote; the passes below assume
        // at least one posting per `(hash, reference)` pair counts.
        if fanout == Some(0) {
            return Ok(());
        }
        // The write buffer's postings of the query's hashes, read as one
        // segment more. Without one the lookups are those of a catalog
        // that never had a buffer, compiled alike.
        let buffered = self.buffered_for(query.hashes());
        match &buffered {
            None => locate(self.segments(), query, &mut scratch.runs),
            Some(segment) => locate(
                self.segments().chain(Some(segment)),
                query,
                &mut scratch.runs,
            ),
        }
        // No hash of the query is in the catalog: no counter would be
        // written, so none is sized or scanned.
        if scratch.runs.is_empty() {
            return Ok(());
        }
        // Segments are shared handles; the passes take a view of what
        // they read of each, with the bytes of its arrays located once.
        // The small vector is the only per-search allocation beyond the
        // scratch.
        let mut segments: Vec<Reads<'_>> = self.segments().map(Segment::reads).collect();
        segments.extend(buffered.as_ref().map(Segment::reads));
        let segments: &[Reads<'_>] = &segments;
        scratch.fit(self.reference_count());
        let best_floor = options.min_best_votes;
        if best_floor > 1 {
            self.prefetch_times(&scratch.runs);
        }
        let all_live = self.all_live(options, &scratch.runs);
        #[cfg(test)]
        let all_live = scratch.all_live.map_or(all_live, |forced| {
            forced && may_take_all_live(options, &scratch.runs)
        });
        if all_live {
            self.take_all_live(best_floor, scratch);
        } else {
            self.count_phase(segments, options, scratch)?;
        }
        if best_floor > 1 {
            best_bin_filter(segments, query, options, scratch, self.reference_count());
        }
        if scratch.survivors.is_empty() {
            return Ok(());
        }
        // Survivors taken without the totals pass have their totals summed
        // from the groups the histogram pass finds.
        let n_votes = if all_live {
            None
        } else {
            Some(vote_count(&scratch.survivor_totals, options)?)
        };
        scatter_phase(segments, query, options, scratch, n_votes, allow)?;
        // Whether every Δ fits the 32 bits a vote keeps of it: no time at
        // 2³¹ or past it, in the query or in a segment.
        let narrow = query.latest() < 1 << 31 && segments.iter().all(|s| s.times().bits() < 32);
        for (sv, &r) in scratch.survivors.iter().enumerate() {
            let slot = scratch.slots[sv]..scratch.slots[sv + 1];
            bins_of(&mut scratch.votes[slot], narrow, &mut scratch.bins);
            // The best-bin filter can let through a survivor without a
            // bin at the floor; its bins say whether it has one.
            if best_floor > 1 && scratch.bins.iter().all(|b| b.votes < best_floor) {
                continue;
            }
            visit(Survivor {
                reference: r,
                total_votes: scratch.survivor_totals[sv],
                bins: &scratch.bins,
            });
        }
        Ok(())
    }

    /// Ask for the times of every run in `runs` that lies in a segment
    /// mapped without its pages faulted in, so that the disk reads them
    /// while the totals pass runs: the best-bin filter reads the times of
    /// nearly every run, where a search without it reads those of a few
    /// survivors. Nothing for a catalog in memory or mapped populated, nor
    /// for the segment of the write buffer, which is on the heap.
    fn prefetch_times(&self, runs: &[RunLoc]) {
        if !self.segments().any(Segment::times_lazy) {
            return;
        }
        for run in runs {
            if let Some(segment) = self.segment(run.segment as usize) {
                segment.will_need_times(run.lo, run.hi);
            }
        }
    }

    /// Whether a search leaves its totals pass out and takes every live
    /// reference as a survivor ([`Catalog::take_all_live`]): it may
    /// ([`may_take_all_live`]), and its runs hold at least
    /// [`ALL_LIVE_POSTINGS`] postings per live reference, so many that the
    /// pass would leave out next to none.
    fn all_live(&self, options: &SearchOptions, runs: &[RunLoc]) -> bool {
        options.min_best_votes > 1
            && postings_of(runs) >= self.live_count().saturating_mul(ALL_LIVE_POSTINGS)
            && may_take_all_live(options, runs)
    }

    /// Take every live reference as a survivor, in place of the totals
    /// pass and the survivor scan, for the best-bin pass to read the votes
    /// of. Their totals are not known: each gets the runs' votes shared out
    /// evenly, and at least `floor` so that the pass keeps it, which only
    /// sizes the pass's counters ([`BinLayout`]). The histogram pass sums
    /// the exact totals of the survivors the pass lets through.
    fn take_all_live(&self, floor: u32, scratch: &mut Scratch) {
        let Scratch {
            runs,
            survivors,
            survivor_totals,
            ..
        } = scratch;
        let votes = runs.iter().fold(0u64, |n, run| {
            n.saturating_add(((run.hi - run.lo) as u64).saturating_mul(u64::from(run.weight)))
        });
        let even = votes / self.live_count().max(1) as u64;
        let total = u32::try_from(even.max(u64::from(floor))).unwrap_or(u32::MAX);
        survivors.clear();
        survivors.extend((0..self.reference_count() as u32).filter(|&r| self.is_live(r)));
        survivor_totals.clear();
        survivor_totals.resize(survivors.len(), total);
    }

    /// The totals pass and the survivor scan over the runs `scratch` has
    /// located: the survivors and their totals are left in the scratch, and
    /// the counters are zero again, error or not. The counters are zero at
    /// entry too.
    fn count_phase(
        &self,
        segments: &[Reads<'_>],
        options: &SearchOptions,
        scratch: &mut Scratch,
    ) -> Result<(), SearchError> {
        let floor = options.min_total_votes.max(1);
        #[cfg(feature = "std")]
        if let Some(threads) = parallel_threads(options, &scratch.runs) {
            return self.count_parallel(segments, options.fanout, scratch, threads, floor);
        }
        let n_refs = self.reference_count();
        #[cfg(test)]
        let scratch_track = scratch.track;
        let Scratch {
            totals,
            counts,
            carried,
            carried_hits,
            touched,
            runs,
            survivors,
            survivor_totals,
            dirty,
            ..
        } = scratch;
        let (low, high) = (&mut counts[..n_refs], &mut totals[..n_refs]);
        let n_blocks = n_refs.div_ceil(SCAN_BLOCK);
        // The record costs a byte store per posting and spares the scan
        // the blocks nothing wrote. With as many postings as blocks or
        // more, nearly every block is written and the scan has all of them
        // to read anyway, so the stores are pure cost; with fewer, the
        // blocks left out are worth more than the stores. A short query
        // over a catalog of many references records; a long one over the
        // same catalog does not.
        let track = postings_of(runs) < n_blocks;
        #[cfg(test)]
        let track = scratch_track.unwrap_or(track);
        let fanout = options.fanout;
        *dirty = true;
        // The path is chosen once, and the pass is compiled for it, so
        // marking a block costs no branch per posting.
        let scan = SurvivorScan::new(survivors, survivor_totals, carried_hits);
        let taken = if track {
            totals_pass(
                Counters::<MarkBlocks> {
                    tally: Tally {
                        low: &mut *low,
                        high: &mut *high,
                        carried: &mut *carried,
                    },
                    marks: &mut touched[..n_blocks],
                },
                segments,
                fanout,
                runs,
            );
            self.take_touched(
                Tally { low, high, carried },
                &mut touched[..n_blocks],
                floor,
                scan,
            )
        } else {
            totals_pass(
                Counters::<ScanAll> {
                    tally: Tally {
                        low: &mut *low,
                        high: &mut *high,
                        carried: &mut *carried,
                    },
                    marks: (),
                },
                segments,
                fanout,
                runs,
            );
            self.take_survivors(Tally { low, high, carried }, floor, scan)
        };
        // The counters are clean again, whether or not the pass found an
        // overflow.
        *dirty = false;
        taken
    }

    /// [`Catalog::count_phase`] with its totals pass on `threads`
    /// threads.
    ///
    /// The runs are cut into one share per thread of about equal postings,
    /// and each share is counted with the totals pass of a search on one
    /// thread, marking the blocks it writes: the first share into the
    /// scratch's own counters, every other into the counters of a worker
    /// scratch. The calling thread then adds the workers' marked blocks into
    /// the scratch's counters, saturating so that an overflow is caught as
    /// it is on one thread, and the survivor scan reads the marked blocks.
    /// A run is never cut, so no thread looks anything up to split the
    /// work.
    #[cfg(feature = "std")]
    fn count_parallel(
        &self,
        segments: &[Reads<'_>],
        fanout: Option<usize>,
        scratch: &mut Scratch,
        threads: usize,
        floor: u32,
    ) -> Result<(), SearchError> {
        use crate::util::par::{lock, run_tasks};
        use std::sync::Mutex;
        let n_refs = self.reference_count();
        let n_blocks = n_refs.div_ceil(SCAN_BLOCK);
        while scratch.workers.len() < threads - 1 {
            scratch.workers.push(Mutex::new(Scratch::default()));
        }
        let Scratch {
            totals,
            counts,
            carried,
            carried_hits,
            touched,
            runs,
            survivors,
            survivor_totals,
            dirty,
            workers,
            ..
        } = scratch;
        // Share `t` is `runs[cuts[t]..cuts[t + 1]]`.
        let runs: &[RunLoc] = runs;
        let total = postings_of(runs);
        let mut cuts = Vec::with_capacity(threads + 1);
        cuts.push(0);
        let mut seen = 0usize;
        for (i, run) in runs.iter().enumerate() {
            if cuts.len() < threads && seen >= total / threads * cuts.len() {
                cuts.push(i);
            }
            seen += run.hi - run.lo;
        }
        while cuts.len() <= threads {
            cuts.push(runs.len());
        }
        let workers = &workers[..threads - 1];
        *dirty = true;
        // The scratch's own counters, for whichever thread takes share 0.
        let own = Mutex::new(Some(Counters::<MarkBlocks> {
            tally: Tally {
                low: &mut counts[..n_refs],
                high: &mut totals[..n_refs],
                carried: &mut *carried,
            },
            marks: &mut touched[..n_blocks],
        }));
        run_tasks(threads, threads, |t| {
            let share = &runs[cuts[t]..cuts[t + 1]];
            if t == 0 {
                let counters = lock(&own).take().expect("share 0 is counted once");
                totals_pass(counters, segments, fanout, share);
                return;
            }
            let mut worker = lock(&workers[t - 1]);
            let worker = &mut *worker;
            worker.fit_counters(n_refs);
            worker.dirty = true;
            totals_pass(
                Counters::<MarkBlocks> {
                    tally: Tally {
                        low: &mut worker.counts[..n_refs],
                        high: &mut worker.totals[..n_refs],
                        carried: &mut worker.carried,
                    },
                    marks: &mut worker.touched[..n_blocks],
                },
                segments,
                fanout,
                share,
            );
        });
        let mut tally = Tally {
            low: &mut counts[..n_refs],
            high: &mut totals[..n_refs],
            carried,
        };
        let touched = &mut touched[..n_blocks];
        for worker in workers {
            merge_worker(&mut tally, touched, &mut lock(worker), n_blocks);
        }
        let scan = SurvivorScan::new(survivors, survivor_totals, carried_hits);
        let taken = self.take_touched(tally, touched, floor, scan);
        *dirty = false;
        taken
    }

    /// Move the survivors out of the counters, reading every block: the
    /// references that were touched, are live and reach `floor`, in
    /// ascending order, each with its total. The scan also resets the
    /// counters, so the scratch is clean from here on. The totals past 255
    /// are taken first ([`Catalog::take_carried`]), and every other total
    /// is its low byte. A block's bitwise OR decides whether it holds
    /// anything to look at: every counter is at most the OR of its block,
    /// and the OR is zero exactly when the block is all zero.
    fn take_survivors(
        &self,
        mut tally: Tally<'_>,
        floor: u32,
        mut scan: SurvivorScan<'_>,
    ) -> Result<(), SearchError> {
        self.take_carried(&mut tally, floor, &mut scan);
        let (blocks, rest) = tally.low.as_chunks_mut::<SCAN_BLOCK>();
        for (b, block) in blocks.iter_mut().enumerate() {
            self.drain_block(b, block, floor, &mut scan);
        }
        self.drain_rest(blocks.len(), rest, floor, &mut scan);
        scan.finish()
    }

    /// Move the survivors out of the counters, reading the blocks the
    /// totals pass marked and clearing each mark: the counters outside
    /// those blocks were zero before the pass and are zero now, so they
    /// hold no survivor.
    fn take_touched(
        &self,
        mut tally: Tally<'_>,
        touched: &mut [u8],
        floor: u32,
        mut scan: SurvivorScan<'_>,
    ) -> Result<(), SearchError> {
        self.take_carried(&mut tally, floor, &mut scan);
        let low = &mut *tally.low;
        // Eight mark bytes per word, read as one little-endian `u64`: a
        // zero word skips eight blocks, and `set` names the marked bytes
        // of a word that has any. A bit index names a byte, so a set bit
        // `k` marks block `8 * w + k / 8`.
        let whole = touched.len() / size_of::<u64>() * size_of::<u64>();
        let (words, rest) = touched.split_at_mut(whole);
        for (w, word) in words.as_chunks_mut::<8>().0.iter_mut().enumerate() {
            let mut set = u64::from_le_bytes(*word);
            if set == 0 {
                continue;
            }
            word.fill(0);
            while set != 0 {
                let bit = set.trailing_zeros() as usize;
                set &= set - 1;
                self.scan_block(w * 8 + bit / 8, low, floor, &mut scan);
            }
        }
        // The bytes after the last whole word are the blocks after it, one
        // byte per block.
        for (w, byte) in rest.iter_mut().enumerate() {
            if *byte == 0 {
                continue;
            }
            *byte = 0;
            self.scan_block(whole + w, low, floor, &mut scan);
        }
        debug_assert!(touched.iter().all(|&t| t == 0), "marks left behind");
        scan.finish()
    }

    /// Take the references whose totals passed 255 out of `tally`, before
    /// the blocks are scanned: each one's total is read whole and both its
    /// parts are reset, and a live one is noted as a survivor or as an
    /// overflow. The blocks then hold only totals below 256, which a byte
    /// holds whole.
    fn take_carried(&self, tally: &mut Tally<'_>, floor: u32, scan: &mut SurvivorScan<'_>) {
        for &r in tally.carried.iter() {
            let total = tally.total(r);
            tally.high[r as usize] = 0;
            tally.low[r as usize] = 0;
            // A removed reference is skipped before anything else, as in
            // the blocks.
            if !self.is_live(r) {
                continue;
            }
            if total == u32::MAX {
                scan.overflow = Some(scan.overflow.map_or(r, |o| o.min(r)));
            } else if total >= floor {
                scan.hits.push((r, total));
            }
        }
        tally.carried.clear();
        scan.hits.sort_unstable();
    }

    /// Take and reset the survivors of block `b`, which the totals pass
    /// marked: its counters are read, the ones at the floor collected, and
    /// the block zeroed. Only the block a mark names is ever scanned, so a
    /// block past the counters is a wrong block number, not an empty
    /// block: the slice is taken from the counters' start, and only the
    /// end of the last block is cut to their length.
    fn scan_block(&self, b: usize, low: &mut [u8], floor: u32, scan: &mut SurvivorScan<'_>) {
        let lo = b * SCAN_BLOCK;
        assert!(lo < low.len(), "block {b} is past the counters");
        let block = &mut low[lo..];
        match block.first_chunk_mut::<SCAN_BLOCK>() {
            Some(block) => self.drain_block(b, block, floor, scan),
            None => self.drain_rest(b, block, floor, scan),
        }
    }

    /// Collect the survivors of block `b` and zero it. A full block is
    /// an array of known length, so the zeroing is plain stores: the
    /// short block after the last full one goes through
    /// [`Catalog::drain_rest`], a function of its own, because a zeroing
    /// of either length in one function is compiled as one call to
    /// `memset` with the length as an argument, which cost a search of
    /// many references 3 % of its instructions.
    #[inline]
    fn drain_block(
        &self,
        b: usize,
        block: &mut [u8; SCAN_BLOCK],
        floor: u32,
        scan: &mut SurvivorScan<'_>,
    ) {
        let any = block.iter().fold(0u8, |m, &t| m | t);
        if any != 0 {
            self.collect_block(b, block, any, floor, scan);
            *block = [0; SCAN_BLOCK];
        }
    }

    /// [`Catalog::drain_block`] for the counters after the last full
    /// block, fewer than [`SCAN_BLOCK`] and possibly none: once per scan
    /// at most, so it is kept out of the full blocks' code.
    #[inline(never)]
    fn drain_rest(&self, b: usize, block: &mut [u8], floor: u32, scan: &mut SurvivorScan<'_>) {
        let any = block.iter().fold(0u8, |m, &t| m | t);
        if any != 0 {
            self.collect_block(b, block, any, floor, scan);
            block.fill(0);
        }
    }

    /// Append the survivors of block `b`, whose low bytes OR to `any`
    /// and are their totals whole.
    fn collect_block(
        &self,
        b: usize,
        block: &mut [u8],
        any: u8,
        floor: u32,
        scan: &mut SurvivorScan<'_>,
    ) {
        if u32::from(any) < floor {
            return;
        }
        for (i, &t) in block.iter().enumerate() {
            if u32::from(t) >= floor {
                let r = (b * SCAN_BLOCK + i) as u32;
                // A removed reference is skipped before anything else: its
                // postings are nobody's problem.
                if !self.is_live(r) {
                    continue;
                }
                scan.survivors.push(r);
                scan.totals.push(u32::from(t));
            }
        }
    }
}

/// Add a worker's counters into `tally`, marking in `touched` the blocks
/// they were in, and leave the worker's clean: its high parts first, each
/// a whole number of 256 votes, then the low bytes of its marked blocks.
#[cfg(feature = "std")]
fn merge_worker(tally: &mut Tally<'_>, touched: &mut [u8], worker: &mut Scratch, n_blocks: usize) {
    let Scratch {
        counts: theirs,
        totals: their_high,
        carried: their_carried,
        touched: marked,
        dirty: their_dirty,
        ..
    } = worker;
    for &r in their_carried.iter() {
        let high = core::mem::take(&mut their_high[r as usize]);
        tally.carry(r, high);
    }
    their_carried.clear();
    // Eight marks to a word, read as in `take_touched`: a zero word passes
    // over eight blocks.
    let marked = &mut marked[..n_blocks];
    let whole = n_blocks / 8 * 8;
    let (words, rest) = marked.split_at_mut(whole);
    for (w, word) in words.as_chunks_mut::<8>().0.iter_mut().enumerate() {
        let mut set = u64::from_le_bytes(*word);
        if set == 0 {
            continue;
        }
        *word = [0; 8];
        while set != 0 {
            let bit = set.trailing_zeros() as usize;
            set &= set - 1;
            add_block(w * 8 + bit / 8, tally, touched, theirs);
        }
    }
    for (i, mark) in rest.iter_mut().enumerate() {
        if *mark != 0 {
            *mark = 0;
            add_block(whole + i, tally, touched, theirs);
        }
    }
    *their_dirty = false;
}

/// Add block `b` of a worker's low bytes (`theirs`) into `tally`,
/// saturating, mark it in `touched`, and zero it in `theirs`. Its high
/// parts are added before.
#[cfg(feature = "std")]
fn add_block(b: usize, tally: &mut Tally<'_>, touched: &mut [u8], theirs: &mut [u8]) {
    touched[b] = 1;
    let lo = b * SCAN_BLOCK;
    let hi = (lo + SCAN_BLOCK).min(tally.low.len());
    for (r, count) in (lo..).zip(&mut theirs[lo..hi]) {
        let count = core::mem::take(count);
        if count != 0 {
            tally.add_saturating(r as u32, u32::from(count));
        }
    }
}

/// The survivors of one scan, which starts from empty buffers: those of
/// the blocks, the carried ones (`hits`, ascending) to merge in at the
/// end, and the first reference whose total overflowed.
struct SurvivorScan<'a> {
    survivors: &'a mut Vec<u32>,
    totals: &'a mut Vec<u32>,
    hits: &'a mut Vec<(u32, u32)>,
    overflow: Option<u32>,
}

impl<'a> SurvivorScan<'a> {
    fn new(
        survivors: &'a mut Vec<u32>,
        totals: &'a mut Vec<u32>,
        hits: &'a mut Vec<(u32, u32)>,
    ) -> Self {
        survivors.clear();
        totals.clear();
        hits.clear();
        Self {
            survivors,
            totals,
            hits,
            overflow: None,
        }
    }

    /// The overflow, if any; otherwise the carried survivors merged in
    /// among the others, so that all of them ascend.
    fn finish(self) -> Result<(), SearchError> {
        let Self {
            survivors,
            totals,
            hits,
            overflow,
        } = self;
        if let Some(reference) = overflow {
            hits.clear();
            return Err(SearchError::TotalsOverflow { reference });
        }
        // From the back: the block survivors move up past the carried ones
        // above them. The two sets do not meet, as the carried totals were
        // reset before the blocks were read.
        let (n, k) = (survivors.len(), hits.len());
        survivors.resize(n + k, 0);
        totals.resize(n + k, 0);
        let (mut i, mut j) = (n, k);
        for w in (0..n + k).rev() {
            if j == 0 {
                break;
            }
            if i > 0 && survivors[i - 1] > hits[j - 1].0 {
                i -= 1;
                survivors[w] = survivors[i];
                totals[w] = totals[i];
            } else {
                j -= 1;
                (survivors[w], totals[w]) = hits[j];
            }
        }
        hits.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Posting;
    use crate::util::test_util::Rng;
    use alloc::vec;

    fn bin(delta: i64, votes: u32) -> Bin {
        Bin {
            delta,
            votes,
            first_time: 0,
            last_time: 0,
        }
    }

    #[test]
    fn vote_floor_matches_the_documented_values() {
        assert_eq!(vote_floor(0, 16, 0.02), 16);
        assert_eq!(vote_floor(4_200, 16, 0.02), 84);
        assert_eq!(vote_floor(100, 16, 0.02), 16);
        assert_eq!(vote_floor(1_000, 16, 0.02), 20);
        assert_eq!(vote_floor(50, 1, 0.02), 1);
        assert_eq!(vote_floor(51, 1, 0.02), 2);
        assert_eq!(vote_floor(10, 3, 0.0), 3);
        assert_eq!(vote_floor(10, 3, f64::NAN), 3);
        assert_eq!(vote_floor(10, 3, -1.0), 3);
        assert_eq!(vote_floor(10, 0, 1.0), 10);
        assert_eq!(vote_floor(10, 0, 5.0), 50);
        assert_eq!(vote_floor(10, 0, f64::INFINITY), u32::MAX);
        assert_eq!(vote_floor(10, 0, 1e30), u32::MAX);
        assert_eq!(vote_floor(usize::MAX, 0, 1.0), u32::MAX);
        // Every answer is the smallest integer meeting the density.
        for rows in 1..300usize {
            for density in [0.01, 0.02, 0.1, 0.333, 0.5] {
                let v = vote_floor(rows, 0, density);
                assert!(f64::from(v) / rows as f64 >= density);
                assert!(v == 0 || f64::from(v - 1) / (rows as f64) < density);
            }
        }
    }

    /// The bins of votes given as `(time, query_time)`, from a map.
    fn bins_slowly(pairs: &[(u32, u32)]) -> Vec<Bin> {
        let mut bins = alloc::collections::BTreeMap::<i64, Bin>::new();
        for &(t, qt) in pairs {
            let delta = i64::from(t) - i64::from(qt);
            let bin = bins.entry(delta).or_insert(Bin::new(delta, 0, qt, qt));
            bin.votes += 1;
            bin.first_time = bin.first_time.min(qt);
            bin.last_time = bin.last_time.max(qt);
        }
        bins.into_values().collect()
    }

    /// A vote keeps 32 bits of its Δ and gives all of it back, and the
    /// bins come out in the order of their Δ at every time a posting or a
    /// query can have: sorted by those 32 bits while no time reaches 2³¹,
    /// and by the whole Δ at any time.
    #[test]
    fn bins_come_out_by_delta_at_every_time() {
        let mut rng = Rng(0x0B17_5EED);
        let edges = [
            0,
            1,
            2,
            (1 << 31) - 1,
            1 << 31,
            (1 << 31) + 1,
            u32::MAX - 1,
            u32::MAX,
        ];
        let mut time = |early: bool| match rng.bits(2) {
            0 if early => (1 << 31) - 1 - rng.bits(3),
            0 => edges[rng.bits(3) as usize],
            1 => rng.bits(if early { 31 } else { 32 }),
            2 => rng.bits(3),
            _ => (1 << 31) - 12 + rng.bits(3),
        };
        let (mut narrow_rounds, mut wide_votes) = (0, 0);
        for round in 0..400 {
            let early = round % 2 == 0;
            let pairs: Vec<(u32, u32)> = (0..round % 60)
                .map(|_| (time(early), time(early)))
                .collect();
            for &(t, qt) in &pairs {
                let delta = i64::from(t) - i64::from(qt);
                assert_eq!(delta_of(vote(t, qt)), delta);
                assert_eq!(vote(t, qt).1, qt);
                wide_votes += usize::from(i32::try_from(delta).is_err());
            }
            let want = bins_slowly(&pairs);
            let mut votes: Vec<Vote> = pairs.iter().map(|&(t, qt)| vote(t, qt)).collect();
            let mut bins = vec![Bin::new(9, 9, 9, 9)];
            bins_of(&mut votes, false, &mut bins);
            assert_eq!(bins, want, "round {round}");
            if pairs.iter().all(|&(t, qt)| t.max(qt) < 1 << 31) {
                votes.reverse();
                bins_of(&mut votes, true, &mut bins);
                assert_eq!(bins, want, "round {round}, narrow");
                narrow_rounds += 1;
            }
        }
        assert!(
            narrow_rounds >= 200 && wide_votes > 100,
            "{narrow_rounds}, {wide_votes}"
        );
    }

    /// A search bins as exactly with times at 2³¹ and past it, in the
    /// catalog, in the query or in both, where a Δ needs 33 bits, as with
    /// the small ones a vote is laid out for.
    #[test]
    fn a_search_bins_exactly_at_every_time() {
        let late = [0, 5, (1 << 31) - 1, 1 << 31, u32::MAX - 5, u32::MAX];
        let early = [0, 5, 9, (1 << 31) - 1];
        let o = SearchOptions {
            fanout: None,
            ..SearchOptions::default()
        };
        for (times, query_times) in [(late, &early[..]), (late, &late[..])].into_iter().chain(
            [(early, &late[..]), (early, &early[..])]
                .map(|(t, q)| ([t[0], t[1], t[2], t[3], 7, 8], q)),
        ) {
            let rows: Vec<Posting> = times.iter().map(|&t| Posting::new(1, 0, t)).collect();
            let cat = Catalog::from_segment(Segment::from_postings(rows));
            let q = Query::from_pairs(query_times.iter().map(|&qt| (1, qt)), None);
            let pairs: Vec<(u32, u32)> = times
                .iter()
                .flat_map(|&t| query_times.iter().map(move |&qt| (t, qt)))
                .collect();
            let mut got = Vec::new();
            cat.search_with(&q, &o, &mut Scratch::new(), |s| {
                got.extend_from_slice(s.bins);
            })
            .unwrap();
            assert_eq!(
                got,
                bins_slowly(&pairs),
                "{times:?} against {query_times:?}"
            );
        }
    }

    #[test]
    fn best_bin_ties_go_to_the_smaller_delta() {
        let o = SearchOptions::default();
        let bins = [bin(-5, 2), bin(0, 3), bin(4, 3), bin(100, 1)];
        let c = Candidate::from_bins(7, 9, &bins, &o).unwrap();
        assert_eq!((c.reference, c.total_votes, c.delta, c.votes), (7, 9, 0, 3));
        // Bins at -5, 4 and 100 lie outside ±2 of 0; below the 10-bin
        // minimum they are counted but not summarised.
        assert_eq!(
            c.noise,
            NoiseStats {
                bins: 3,
                ..NoiseStats::default()
            }
        );
        assert!(Candidate::from_bins(0, 0, &[], &o).is_none());
        // Extreme deltas do not overflow the distance.
        let bins = [bin(i64::MIN, 1), bin(i64::MAX, 1)];
        let c = Candidate::from_bins(0, 2, &bins, &o).unwrap();
        assert_eq!(c.delta, i64::MIN);
        assert_eq!(c.noise.bins, 1);
    }

    #[test]
    fn noise_statistics_above_the_minimum() {
        let o = SearchOptions {
            min_noise_bins: 3,
            offset_tolerance: 0,
            ..SearchOptions::default()
        };
        let bins = [bin(0, 10), bin(1, 1), bin(2, 2), bin(3, 3)];
        let c = Candidate::from_bins(1, 16, &bins, &o).unwrap();
        assert_eq!(c.delta, 0);
        assert_eq!(c.noise.bins, 3);
        assert!((c.noise.mean - 2.0).abs() < 1e-12);
        assert!((c.noise.std_dev - libm::sqrt(2.0 / 3.0)).abs() < 1e-12);
        assert_eq!(c.noise.max, 3);
        let o = SearchOptions {
            min_noise_bins: 0,
            ..o
        };
        let c = Candidate::from_bins(1, 10, &[bin(0, 10)], &o).unwrap();
        assert_eq!(c.noise, NoiseStats::default());
    }

    #[test]
    fn options_default_is_the_documented_one() {
        let o = SearchOptions::default();
        assert_eq!(o.fanout, Some(64));
        assert_eq!(o.min_total_votes, 1);
        assert_eq!(o.min_best_votes, 0);
        assert_eq!(o.offset_tolerance, 2);
        assert_eq!(o.min_noise_bins, 10);
        assert_eq!(o.max_votes, 1 << 26);
        assert_eq!(o.near_bins, None);
        assert!(!o.second_peak);
        assert_eq!(o.top_k, None);
    }

    /// The scoring extras: the votes within `near_bins` of the best Δ, the
    /// best bin included, and the second peak, the bin with the most votes
    /// more than the tolerance from the best Δ, ties to the smaller Δ.
    /// Nothing else about the candidate changes, and nothing is reported
    /// unless asked for.
    #[test]
    fn the_scoring_extras_come_from_the_bins() {
        let bins = [
            Bin::new(-5, 4, 40, 41),
            Bin::new(-1, 6, 10, 11),
            Bin::new(0, 9, 20, 29),
            Bin::new(1, 7, 12, 13),
            Bin::new(2, 2, 14, 15),
            Bin::new(6, 8, 50, 58),
            Bin::new(7, 8, 51, 57),
            Bin::new(30, 1, 60, 60),
        ];
        let off = SearchOptions::default();
        let plain = Candidate::from_bins(3, 45, &bins, &off).unwrap();
        assert_eq!((plain.near_votes, plain.second_peak), (None, None));
        let with = |near_bins, second_peak, offset_tolerance| SearchOptions {
            offset_tolerance,
            near_bins,
            second_peak,
            ..off
        };
        for (k, want) in [
            (0, 9),
            (1, 22),
            (2, 24),
            (5, 28),
            (6, 36),
            (30, 45),
            (u32::MAX, 45),
        ] {
            let c = Candidate::from_bins(3, 45, &bins, &with(Some(k), false, 2)).unwrap();
            assert_eq!(c.near_votes, Some(want), "near_bins {k}");
            assert_eq!(c.second_peak, None);
            assert_eq!(
                Candidate {
                    near_votes: None,
                    ..c
                },
                plain
            );
        }
        for (tolerance, want) in [
            (0, Some(bins[5])),
            (2, Some(bins[5])),
            (6, Some(bins[6])),
            (7, Some(bins[7])),
            (30, None),
        ] {
            let c = Candidate::from_bins(3, 45, &bins, &with(None, true, tolerance)).unwrap();
            assert_eq!(c.second_peak, want, "tolerance {tolerance}");
            assert_eq!(c.near_votes, None);
            assert_eq!(
                Candidate {
                    second_peak: None,
                    ..c
                }
                .near_votes,
                None
            );
        }
        let both = Candidate::from_bins(3, 45, &bins, &with(Some(1), true, 2)).unwrap();
        assert_eq!(
            (both.near_votes, both.second_peak),
            (Some(22), Some(bins[5]))
        );
        assert_eq!(
            Candidate {
                near_votes: None,
                second_peak: None,
                ..both
            },
            plain
        );
        // A lone bin has no second peak and is all of its own window.
        let lone =
            Candidate::from_bins(0, 5, &[Bin::new(9, 5, 1, 2)], &with(Some(0), true, 2)).unwrap();
        assert_eq!((lone.near_votes, lone.second_peak), (Some(5), None));
        // Votes add up without overflowing, and Δs at the ends of `i64` are
        // as far apart as they are.
        let huge = [bin(0, u32::MAX), bin(1, 5)];
        let c = Candidate::from_bins(0, u32::MAX, &huge, &with(Some(1), true, 0)).unwrap();
        assert_eq!(
            (c.near_votes, c.second_peak),
            (Some(u32::MAX), Some(huge[1]))
        );
        let ends = [bin(i64::MIN, 3), bin(i64::MAX, 2)];
        let c = Candidate::from_bins(0, 5, &ends, &with(Some(u32::MAX), true, 2)).unwrap();
        assert_eq!((c.near_votes, c.second_peak), (Some(3), Some(ends[1])));
    }

    /// Totals through every path of the plain pass: the fixed ring, a
    /// fanout past the ring, and no fanout; the saturating path is covered
    /// by the overflow tests in `tests/model.rs`.
    #[test]
    fn totals_agree_across_fanouts_and_paths() {
        let mut rows: Vec<Posting> = (0..150).map(|t| Posting::new(7, 0, t)).collect();
        rows.extend((0..10).map(|t| Posting::new(7, 1, t)));
        let cat = Catalog::from_segment(Segment::from_postings(rows));
        let q = Query::from_pairs((0..3).map(|t| (7, t)), None);
        let mut s = Scratch::new();
        for (fanout, want0, want1) in [
            (Some(3), 9, 9),
            (Some(64), 192, 30),
            (Some(100), 300, 30),
            (None, 450, 30),
        ] {
            let o = SearchOptions {
                fanout,
                ..SearchOptions::default()
            };
            let got = cat.search(&q, &o, &mut s).unwrap();
            let totals: Vec<(u32, u32)> =
                got.iter().map(|c| (c.reference, c.total_votes)).collect();
            assert_eq!(totals, [(0, want0), (1, want1)], "fanout {fanout:?}");
        }
        // Many query times per hash: the weight is applied once per posting.
        let many = Query::from_pairs((0..1 << 19).map(|t| (7, t)), None);
        let o = SearchOptions {
            fanout: Some(3),
            max_votes: usize::MAX,
            ..SearchOptions::default()
        };
        let got = cat.search(&many, &o, &mut s).unwrap();
        assert_eq!(got[0].total_votes, 3 << 19);
        assert_eq!(got[1].total_votes, 3 << 19);
    }

    /// A run where no reference reaches the fanout counts every posting on
    /// the plain path and agrees with the capped paths.
    #[test]
    fn plain_path_agrees_with_capped_paths_below_the_fanout() {
        // Hash 5: reference 0 twice, 1 once, 2 twice. Hash 6: one each.
        let rows = vec![
            Posting::new(5, 0, 0),
            Posting::new(5, 0, 1),
            Posting::new(5, 1, 0),
            Posting::new(5, 2, 3),
            Posting::new(5, 2, 9),
            Posting::new(6, 0, 0),
            Posting::new(6, 1, 0),
            Posting::new(6, 2, 0),
        ];
        let cat = Catalog::from_segment(Segment::from_postings(rows));
        let q = Query::from_pairs([(5, 0), (5, 1), (5, 2), (5, 3), (6, 0)], None);
        let mut s = Scratch::new();
        for (fanout, want) in [
            (Some(1), [5, 5, 5]),
            (Some(2), [9, 5, 9]),
            (Some(64), [9, 5, 9]),
            (None, [9, 5, 9]),
        ] {
            let o = SearchOptions {
                fanout,
                ..SearchOptions::default()
            };
            let got = cat.search(&q, &o, &mut s).unwrap();
            let totals: Vec<u32> = got.iter().map(|c| c.total_votes).collect();
            assert_eq!(totals, want, "fanout {fanout:?}");
        }
    }

    /// Many references, every one a survivor.
    #[test]
    fn totals_over_many_references() {
        let n = 3 * 8192 + 5;
        let rows: Vec<Posting> = (0..n as u32).map(|r| Posting::new(1, r, r % 7)).collect();
        let cat = Catalog::from_segment(Segment::from_postings(rows));
        let q = Query::from_pairs([(1, 0), (1, 10)], Some(64));
        let o = SearchOptions {
            min_total_votes: 2,
            ..SearchOptions::default()
        };
        let mut s = Scratch::new();
        let got = cat.search(&q, &o, &mut s).unwrap();
        assert_eq!(got.len(), n);
        assert!(
            got.iter()
                .enumerate()
                .all(|(i, c)| c.reference as usize == i && c.total_votes == 2)
        );
    }

    /// Room for as many groups as a pass finds, when `allow` says yes.
    fn open_room<'a>(query: &'a Query, allow: &'a mut dyn FnMut(usize) -> bool) -> Room<'a> {
        Room {
            query,
            allow,
            runs: 0,
            votes: 0,
            most: usize::MAX,
            dropped: 0,
            refused: None,
        }
    }

    /// The totals and the groups are the same through the scalar decoder
    /// and through whatever `simd::run` picks, and the groups are the ones
    /// a walk of every run finds: over runs of 1 to 700 postings, with and
    /// without repeated references, for one survivor up to all of them.
    #[test]
    fn passes_agree_across_decoders() {
        use crate::codec::simd::Scalar;

        let mut rng = Rng(0x9E37_79B9_7F4A_7C15u64);
        let mut below = move |n: u64| rng.below(n) as u32;
        let mut rows = Vec::new();
        for hash in 0..48u32 {
            let len = [1, 3, 4, 7, 8, 9, 31, 32, 33, 64, 100, 700][hash as usize % 12];
            let mut reference = below(4);
            for _ in 0..len {
                // Odd hashes repeat some references, a few past the fanouts
                // below.
                let burst = if hash % 2 == 1 && below(4) == 0 {
                    1 + below(6)
                } else {
                    1
                };
                rows.extend((0..burst).map(|t| Posting::new(hash, reference, t)));
                reference += 1 + below(5);
            }
        }
        let seg = Segment::from_postings(rows);
        let n_refs = seg.max_reference().unwrap() as usize + 1;
        let segments = [seg.reads()];
        // One, two and three times per hash, so the runs counted a vote at a
        // time and those counted with a weight come in every order.
        let query = Query::from_pairs(
            (0..48).flat_map(|h| (0..1 + h % 3 + h / 24).map(move |t| (h, t * 5))),
            None,
        );
        let mut runs = Vec::new();
        locate(core::iter::once(&seg), &query, &mut runs);
        assert_eq!(runs.len(), 48);
        assert!(
            [1, 2, 3, 4]
                .iter()
                .all(|w| runs.iter().any(|r| r.weight == *w))
        );

        for fanout in [Some(64), Some(3), Some(1), None] {
            let (mut scalar, mut picked) = (OwnedTally::new(n_refs), OwnedTally::new(n_refs));
            let pass = |tally| CountPlain {
                segments: &segments,
                fanout,
                runs: &runs,
                counters: Counters::<ScanAll> { tally, marks: () },
            };
            pass(scalar.tally()).run(Scalar);
            simd::run(pass(picked.tally()));
            assert_eq!(
                scalar.totals(),
                picked.totals(),
                "totals, fanout {fanout:?}"
            );

            for step in [1, 2, 7, 50, 400, n_refs] {
                let survivors: Vec<u32> = (0..n_refs as u32).rev().step_by(step).rev().collect();
                let mut bits = vec![0u64; n_refs.div_ceil(64)];
                let mut index = vec![0u32; n_refs];
                for (i, &r) in survivors.iter().enumerate() {
                    bits[(r >> 6) as usize] |= 1u64 << (r & 63);
                    index[r as usize] = i as u32 + 1;
                }
                let mut want = Vec::new();
                for run in &runs {
                    let refs: Vec<u32> = run.refs(&segments).cursor().collect();
                    let get = |i: usize| refs[i - run.lo];
                    let mut i = run.lo;
                    while i < run.hi {
                        let r = get(i);
                        let j = (i..run.hi).find(|&j| get(j) != r).unwrap_or(run.hi);
                        if index[r as usize] != 0 {
                            want.push(Group {
                                segment: 0,
                                hash: run.hash,
                                survivor: index[r as usize] - 1,
                                lo: i,
                                hi: fanout.map_or(j, |f| j.min(i + f)),
                            });
                        }
                        i = j;
                    }
                }
                let (mut scalar, mut picked) = (Vec::new(), Vec::new());
                let (mut yes, mut always) = (|_| true, |_| true);
                let mut rooms = [open_room(&query, &mut yes), open_room(&query, &mut always)];
                let [first, second] = &mut rooms;
                let pass = |groups, room| FindGroups {
                    segments: &segments,
                    fanout,
                    runs: &runs,
                    survivors: &survivors,
                    survivor_bits: &bits,
                    index: &index,
                    groups,
                    room,
                };
                pass(&mut scalar, first).run(Scalar);
                simd::run(pass(&mut picked, second));
                assert_eq!(
                    scalar, want,
                    "scalar groups, fanout {fanout:?}, step {step}"
                );
                assert_eq!(picked, want, "groups, fanout {fanout:?}, step {step}");
            }
        }
    }

    #[test]
    fn scratch_reports_and_releases_memory() {
        let mut s = Scratch::new();
        assert_eq!(s.heap_bytes(), 0);
        s.fit(100);
        // A counter per reference and a bit per reference.
        assert!(s.heap_bytes() >= 400 + 16);
        assert!(alloc::format!("{s:?}").contains("reference_capacity: 100"));
        s.shrink_to_fit();
        assert_eq!(s.heap_bytes(), 0);
    }

    /// A scratch that a catalog outgrew has clean counters for every id again,
    /// and some to spare; one that is large enough is left alone.
    #[test]
    fn a_scratch_grows_by_a_quarter_and_stays_clean() {
        let mut s = Scratch::new();
        s.fit(1_000);
        assert_eq!(s.totals.len(), 1_000, "the first time as many as asked");
        s.fit(1_001);
        assert_eq!(s.totals.len(), 1_251);
        for n in [1_002, 1_251, 10] {
            s.fit(n);
            assert_eq!(s.totals.len(), 1_251, "enough for {n}");
        }
        s.fit(5_000);
        assert_eq!((s.totals.len(), s.counts.len()), (6_250, 6_250));
        assert_eq!(s.touched.len(), 6_250usize.div_ceil(SCAN_BLOCK));
        assert_eq!(s.survivor_bits.len(), 6_250usize.div_ceil(64));
        assert!(s.totals.iter().all(|&t| t == 0) && s.counts.iter().all(|&c| c == 0));
    }

    /// The block filter is an OR, so a block can pass it with no counter at
    /// the floor: 16 and 4 OR to 20 while neither reaches it. Nothing comes
    /// out, and the counters are still reset.
    #[test]
    fn block_or_at_the_floor_without_a_survivor() {
        let rows = vec![Posting::new(1, 0, 0), Posting::new(1, 1, 0)];
        let cat = Catalog::from_segment(Segment::from_postings(rows));
        assert_eq!(scan_all(&cat, &[16, 4], 20), Ok(vec![]));
        // The same block with one counter that reaches the floor keeps it.
        assert_eq!(scan_all(&cat, &[20, 4], 20), Ok(vec![(0, 20)]));
    }

    /// A tally that owns its parts, for the tests that hand one to a pass
    /// or a scan.
    struct OwnedTally {
        low: Vec<u8>,
        high: Vec<u32>,
        carried: Vec<u32>,
    }

    impl OwnedTally {
        fn new(n: usize) -> Self {
            Self {
                low: vec![0; n],
                high: vec![0; n],
                carried: Vec::new(),
            }
        }

        /// One holding `totals`, as a pass that added them leaves it.
        fn from_totals(totals: &[u32]) -> Self {
            let mut owned = Self::new(totals.len());
            let mut tally = owned.tally();
            for (r, &v) in totals.iter().enumerate() {
                tally.add_saturating(r as u32, v);
            }
            owned
        }

        fn tally(&mut self) -> Tally<'_> {
            Tally {
                low: &mut self.low,
                high: &mut self.high,
                carried: &mut self.carried,
            }
        }

        /// Every reference's total.
        fn totals(&mut self) -> Vec<u32> {
            let tally = self.tally();
            (0..tally.low.len() as u32)
                .map(|r| tally.total(r))
                .collect()
        }
    }

    /// The survivors, with their totals, that a scan of every block takes
    /// out of `totals` at `floor`, or its error; the tally is checked to
    /// be clean afterwards either way.
    fn scan_all(cat: &Catalog, totals: &[u32], floor: u32) -> Result<Vec<(u32, u32)>, SearchError> {
        let mut owned = OwnedTally::from_totals(totals);
        let (mut survivors, mut survivor_totals, mut hits) = (Vec::new(), Vec::new(), Vec::new());
        let taken = cat.take_survivors(
            owned.tally(),
            floor,
            SurvivorScan::new(&mut survivors, &mut survivor_totals, &mut hits),
        );
        assert!(owned.low.iter().all(|&c| c == 0), "low bytes reset");
        assert!(owned.high.iter().all(|&c| c == 0), "high parts reset");
        assert!(owned.carried.is_empty(), "carried list cleared");
        taken.map(|()| survivors.into_iter().zip(survivor_totals).collect())
    }

    /// Totals past a byte carry into the high part, and the scan reads
    /// them whole: at the edges of a byte and of 16 bits, above and below
    /// floors under and over 255, among totals a byte holds, with a
    /// removed reference and with an overflow, which is the smallest
    /// reference's that overflows.
    #[test]
    fn totals_past_a_byte_are_taken_whole() {
        let n = 4 * SCAN_BLOCK + 5;
        let mut cat = empty_catalog(n);
        let mut totals = vec![0u32; n];
        let set = [
            (0, 255),
            (1, 256),
            (2, 257),
            (3, 511),
            (64, 65_535),
            (65, 65_536),
            (130, 20),
            (131, 300),
            (200, 1_000_000),
        ];
        for (r, t) in set {
            totals[r] = t;
        }
        let want = |floor: u32| -> Vec<(u32, u32)> {
            set.iter()
                .filter(|&&(_, t)| t >= floor)
                .map(|&(r, t)| (r as u32, t))
                .collect()
        };
        for floor in [1, 20, 255, 256, 257, 300, 65_536, 1_000_001] {
            assert_eq!(
                scan_all(&cat, &totals, floor),
                Ok(want(floor)),
                "floor {floor}"
            );
        }
        assert!(cat.remove(131));
        let mut gone = want(20);
        gone.retain(|&(r, _)| r != 131);
        assert_eq!(scan_all(&cat, &totals, 20), Ok(gone));
        totals[66] = u32::MAX;
        totals[200] = u32::MAX - 1;
        totals[201] = u32::MAX;
        assert_eq!(
            scan_all(&cat, &totals, 20),
            Err(SearchError::TotalsOverflow { reference: 66 })
        );
    }

    /// Adds that carry, one by one and in sums, saturating and not, leave
    /// the totals the sums say.
    #[test]
    fn adds_carry_into_the_high_part() {
        let mut owned = OwnedTally::new(4);
        let mut tally = owned.tally();
        for _ in 0..1_000 {
            tally.add(0, 1);
        }
        tally.add(1, 255);
        tally.add(1, 1);
        tally.add(2, 70_000);
        tally.add(2, 255);
        tally.add_saturating(3, u32::MAX - 10);
        tally.add_saturating(3, 9);
        assert_eq!(owned.totals(), [1_000, 256, 70_255, u32::MAX - 1]);
        assert_eq!(owned.carried, [0, 1, 2, 3], "each listed once, in order");
        owned.tally().add_saturating(3, 1);
        assert_eq!(owned.totals()[3], u32::MAX);
        owned.tally().add_saturating(3, u32::MAX);
        assert_eq!(owned.totals()[3], u32::MAX, "saturates");
    }

    /// [`Catalog::search`] with the block record forced on or off.
    fn candidates(
        cat: &Catalog,
        query: &Query,
        options: &SearchOptions,
        scratch: &mut Scratch,
        track: bool,
    ) -> Result<Vec<Candidate>, SearchError> {
        scratch.track = Some(track);
        let found = cat.search(query, options, scratch);
        scratch.track = None;
        found
    }

    /// Every search of a pair below runs with the block record on and off,
    /// so both survivor scans see the same catalog, and the pair agrees on
    /// the candidates. Each search runs on the other one's scratch too, so
    /// a search after a search must see clean counters.
    fn both_paths(
        cat: &Catalog,
        query: &Query,
        options: &SearchOptions,
    ) -> (Vec<Candidate>, Vec<Candidate>) {
        let mut first = Scratch::new();
        let mut second = Scratch::new();
        let with = |track, scratch: &mut Scratch| {
            candidates(cat, query, options, scratch, track).expect("the search succeeds")
        };
        // A search on each scratch first, then the opposite path on the
        // same scratch: neither leaves a counter, a mark or a survivor bit
        // behind.
        with(true, &mut first);
        assert_scratch_clean(cat, &first);
        let scanned = with(false, &mut first);
        assert_scratch_clean(cat, &first);
        with(false, &mut second);
        assert_scratch_clean(cat, &second);
        let tracked = with(true, &mut second);
        assert_scratch_clean(cat, &second);
        (tracked, scanned)
    }

    /// The block record and the full scan agree on `query` through every
    /// arm of `count_run!`: the whole run (multiplicity below the fanout),
    /// the fixed ring, a fanout past the ring, and no fanout.
    fn agree_across_fanouts(cat: &Catalog, query: &Query) {
        for fanout in [Some(64), Some(32), Some(1), None] {
            let o = SearchOptions {
                fanout,
                ..SearchOptions::default()
            };
            let (tracked, scanned) = both_paths(cat, query, &o);
            assert_eq!(tracked, scanned, "fanout {fanout:?}");
        }
    }

    /// Both errors a search can report, on a catalog whose reference 0 has
    /// 70,000 postings of hash 5, each by both survivor scans and each
    /// leaving the scratch clean for the search that follows.
    fn check_error_paths(cat: &Catalog) {
        // The saturating path, and the totals error it reports: 70,000
        // postings of one hash against 65,000 query times need 4.55
        // billion votes, past what a 32-bit counter holds.
        let wide = Query::from_pairs((0..65_000u32).map(|t| (5, t)), None);
        let o = SearchOptions {
            fanout: None,
            max_votes: usize::MAX,
            ..SearchOptions::default()
        };
        let mut s = Scratch::new();
        for track in [true, false] {
            assert_eq!(
                candidates(cat, &wide, &o, &mut s, track).unwrap_err(),
                SearchError::TotalsOverflow { reference: 0 },
                "overflow, tracking {track}"
            );
            assert_scratch_clean(cat, &s);
        }
        assert_eq!(
            cat.search(&wide, &o, &mut s).unwrap_err(),
            SearchError::TotalsOverflow { reference: 0 },
            "the same scratch still sees clean counters"
        );
        // A best-bin floor does not leave the totals pass out of a search
        // in which a total can overflow, so the error is the same.
        let best = SearchOptions {
            min_total_votes: 2,
            min_best_votes: 2,
            ..o
        };
        s.all_live = Some(true);
        assert_eq!(
            cat.search(&wide, &best, &mut s).unwrap_err(),
            SearchError::TotalsOverflow { reference: 0 },
            "overflow with a best-bin floor"
        );
        s.all_live = None;
        assert_scratch_clean(cat, &s);

        // The other error: hash 5 gives reference 0 64 × 65,000 votes.
        let mut pairs: Vec<(u32, u32)> = (0..65_000u32).map(|t| (5, t)).collect();
        pairs.extend((0..65u32).map(|t| (6, t)));
        let q = Query::from_pairs(pairs, None);
        let tight = SearchOptions {
            fanout: Some(64),
            max_votes: 1_000,
            ..SearchOptions::default()
        };
        for track in [true, false] {
            assert!(
                matches!(
                    candidates(cat, &q, &tight, &mut s, track),
                    Err(SearchError::TooManyVotes { max: 1_000, .. })
                ),
                "too many votes, tracking {track}"
            );
            assert_scratch_clean(cat, &s);
        }
        let small = Query::from_pairs([(5, 0), (6, 0)], Some(64));
        let got = cat
            .search(&small, &SearchOptions::default(), &mut s)
            .unwrap();
        let (tracked, scanned) = both_paths(cat, &small, &SearchOptions::default());
        assert_eq!(got, tracked);
        assert_eq!(got, scanned);
    }

    /// The counters and the block marks a search's totals pass writes, as
    /// the pass leaves them and before the survivor scan reads them: what
    /// [`Catalog::take_touched`] is handed.
    fn marked(cat: &Catalog, query: &Query, options: &SearchOptions) -> (Vec<u32>, Vec<u8>) {
        let n = cat.reference_count();
        let blocks = n.div_ceil(SCAN_BLOCK);
        let mut owned = OwnedTally::new(n);
        let mut touched = alloc::vec![0u8; blocks];
        let segments: Vec<Reads<'_>> = cat.segments().map(Segment::reads).collect();
        let mut runs = Vec::new();
        locate(cat.segments(), query, &mut runs);
        totals_pass(
            Counters::<MarkBlocks> {
                tally: owned.tally(),
                marks: &mut touched,
            },
            &segments,
            options.fanout,
            &runs,
        );
        (owned.totals(), touched)
    }

    /// A catalog of 3,001 references in four segments whose searches mark
    /// every block of counters: every reference has a posting of hash 1, so
    /// a query of hash 1 touches all of them, and the even ones also have
    /// hash 2, so a floor of two keeps them and drops the odd ones. The
    /// last block holds 57 counters, so the marks fill five whole words and
    /// seven bytes past them, and every byte position of a word carries a
    /// mark.
    fn many_block_catalog() -> Catalog {
        let mut catalog = Catalog::new();
        let mut next = 0u32;
        // Sizes that do not merge, so four segments stay.
        for batch in [1_800usize, 800, 300, 101] {
            let rows: Vec<Vec<(u32, u32)>> = (0..batch)
                .map(|_| {
                    let id = next;
                    next += 1;
                    let mut rows = vec![(1, id)];
                    if id.is_multiple_of(2) {
                        rows.push((2, id));
                    }
                    // One reference with many postings of one hash, so the
                    // fanout caps its contribution and the ring answers
                    // the test. It sits in the first batch so the extra
                    // postings do not grow the last segment enough to
                    // merge the tail.
                    if id == 1_799 {
                        rows.extend((0..200u32).map(|t| (7, t)));
                    }
                    rows
                })
                .collect();
            catalog.add_many(rows);
        }
        assert_eq!(catalog.reference_count(), 3_001);
        assert!(catalog.segment_count() > 2, "several segments");
        // A removed reference at the floor: it has hash 1 and hash 2, two
        // votes, and no longer surfaces.
        assert!(catalog.remove(1_000));
        catalog
    }

    /// The block record and the full scan agree on a catalog whose
    /// references span many blocks, so that marks land in every byte
    /// position of a word, in several words and in the trailing bytes after
    /// the last whole word: over survivors, a removed reference at the
    /// floor and references touched below it, through every arm of the
    /// totals pass and both of the errors it can report.
    #[test]
    fn both_survivor_scans_agree_across_many_blocks() {
        let catalog = many_block_catalog();
        let n_blocks = catalog.reference_count().div_ceil(SCAN_BLOCK);
        assert_eq!(n_blocks, 47, "five words and seven trailing bytes");
        assert_ne!(n_blocks % size_of::<u64>(), 0, "trailing bytes");

        // Hash 1 is in every reference, so a floor of one makes every live
        // reference a survivor and hash 2 with a floor of two keeps the
        // even ones and leaves the odd ones below the floor: both are
        // spread over every block.
        let query = Query::from_pairs([(1, 0), (2, 0)], Some(64));
        for floor in [1u32, 2, 3] {
            let o = SearchOptions {
                min_total_votes: floor,
                ..SearchOptions::default()
            };
            // The marks reach every block the counters have, byte positions
            // and trailing bytes alike.
            let (totals, touched) = marked(&catalog, &query, &o);
            assert_eq!(touched, alloc::vec![1u8; n_blocks], "floor {floor}");
            assert_eq!(totals[..2], [2, 1], "floor {floor}");
            let (tracked, scanned) = both_paths(&catalog, &query, &o);
            assert_eq!(tracked, scanned, "floor {floor}");
            let want = match floor {
                1 => 3_000,
                2 => 1_500,
                _ => 0,
            };
            assert_eq!(tracked.len(), want, "floor {floor}");
            assert!(tracked.iter().all(|c| c.reference != 1_000));
            if floor == 2 {
                assert!(tracked.iter().all(|c| c.reference.is_multiple_of(2)));
            }
        }

        agree_across_fanouts(
            &catalog,
            &Query::from_pairs([(1, 0), (2, 0), (7, 0), (7, 5)], None),
        );

        // Both errors, on a catalog of many blocks: reference 0 has 70,000
        // postings of hash 5 and every reference one of hash 6.
        let mut rows: Vec<Posting> = (0..70_000u32).map(|t| Posting::new(5, 0, t)).collect();
        rows.extend((0..70_000u32).map(|r| Posting::new(6, r, 0)));
        let sat = Catalog::from_segment(Segment::from_postings(rows));
        assert!(sat.reference_count().div_ceil(SCAN_BLOCK) > 1_000);
        check_error_paths(&sat);
    }

    /// A catalog searched with the block record forced on and forced off
    /// gives the same candidates, through several segments, a removed
    /// reference at the floor, every arm of the totals pass and both of the
    /// errors it can report.
    #[test]
    fn both_survivor_scans_agree() {
        let mut rng = Rng(0x2F6E_2B1D_9C4E_7A31u64);
        let mut below = move |n: u64| rng.below(n);
        // Four segments of growing size, so a search looks in all of them.
        let mut catalog = Catalog::new();
        for n_rows in [40u32, 90, 200, 400] {
            catalog.add((0..n_rows).map(|_| {
                let hash = below(48) as u32;
                (hash, below(3_000) as u32)
            }));
        }
        // A reference with many postings of one hash, so the fanout caps
        // its contribution and the ring answers the test.
        catalog.add((0..200u32).map(|t| (7, t)));
        // A removed reference whose counter still reaches the floor.
        let doomed = catalog.add((0..40u32).map(|t| (11, t)));
        assert!(catalog.remove(doomed));
        assert!(
            catalog.segment_count() > 2,
            "several segments, {}",
            catalog.segment_count()
        );

        let o = SearchOptions::default();
        for qrows in [1usize, 30, 800] {
            let pairs: Vec<(u32, u32)> = (0..qrows)
                .map(|_| (below(48) as u32, below(3_000) as u32))
                .collect();
            let query = Query::from_pairs(pairs, Some(64));
            let (tracked, scanned) = both_paths(&catalog, &query, &o);
            assert_eq!(tracked, scanned, "{qrows} rows");
        }

        agree_across_fanouts(
            &catalog,
            &Query::from_pairs((0..48u32).flat_map(|h| [(h, 0), (h, 5)]), None),
        );

        // Both errors: 70,000 postings of hash 5 for reference 0 and ten
        // for reference 1.
        let mut rows: Vec<Posting> = (0..70_000u32).map(|i| Posting::new(5, 0, i)).collect();
        rows.extend((0..10u32).map(|i| Posting::new(5, 1, i)));
        check_error_paths(&Catalog::from_segment(Segment::from_postings(rows)));
    }

    /// A random catalog of `refs` references over `hashes` hashes in
    /// several `add_many` batches, with some references removed. Every
    /// reference has a posting of hash 3, so a query of hash 3 lights up
    /// every counter and marks every block.
    fn random_catalog(rng: &mut Rng, refs: usize, hashes: u32) -> Catalog {
        let mut catalog = Catalog::new();
        let mut next = 0usize;
        while next < refs {
            // Batches of unrelated sizes, so the segments stay apart.
            let batch = (1 + rng.below(700) as usize).min(refs - next);
            let rows: Vec<Vec<(u32, u32)>> = (0..batch)
                .map(|_| {
                    let mut rows: Vec<(u32, u32)> = (0..=rng.below(4))
                        .map(|_| (rng.below(u64::from(hashes)) as u32, rng.below(4_000) as u32))
                        .collect();
                    rows.push((3, rng.below(4_000) as u32));
                    rows
                })
                .collect();
            catalog.add_many(rows);
            next += batch;
        }
        assert_eq!(catalog.reference_count(), refs);
        assert!(catalog.segment_count() > 1, "several segments");
        for _ in 0..refs / 40 {
            let id = rng.below(refs as u64) as u32;
            let _ = catalog.remove(id);
        }
        catalog
    }

    /// For a few seeds, a random catalog of a few thousand references in
    /// several segments with some removed, searched with random queries and
    /// floors: the recorded path and the full scan give identical
    /// candidates, and afterwards every counter, mark and survivor bit of
    /// the scratch is zero.
    #[test]
    fn both_survivor_scans_agree_on_random_catalogs() {
        for seed in [0x5EED_0001u64, 0x5EED_0002, 0x5EED_0003] {
            let mut rng = Rng(seed);
            let refs = 2_500 + rng.below(2_000) as usize;
            let hashes = 40 + rng.below(60) as u32;
            let catalog = random_catalog(&mut rng, refs, hashes);
            assert!(refs.div_ceil(SCAN_BLOCK) > 8, "many blocks of counters");
            let mut scratch = Scratch::new();
            for _ in 0..12 {
                let qrows = 1 + rng.below(60) as usize;
                let mut pairs: Vec<(u32, u32)> = (0..qrows)
                    .map(|_| (rng.below(u64::from(hashes)) as u32, rng.below(4_000) as u32))
                    .collect();
                pairs.push((3, rng.below(4_000) as u32));
                let query = Query::from_pairs(pairs, Some(64));
                let o = SearchOptions {
                    min_total_votes: 1 + rng.below(4) as u32,
                    fanout: [Some(64), Some(3), Some(1), None][rng.below(4) as usize],
                    ..SearchOptions::default()
                };
                let tracked =
                    candidates(&catalog, &query, &o, &mut scratch, true).expect("recorded path");
                assert_scratch_clean(&catalog, &scratch);
                let scanned =
                    candidates(&catalog, &query, &o, &mut scratch, false).expect("scanned path");
                assert_scratch_clean(&catalog, &scratch);
                assert_eq!(tracked, scanned, "seed {seed:#x}");
            }
        }
    }

    /// A catalog of `n` references with no postings, so that a scratch
    /// sized for it has exactly `n.div_ceil(SCAN_BLOCK)` blocks of counters
    /// and the marks can be set by hand.
    fn empty_catalog(n: usize) -> Catalog {
        let mut b = Catalog::builder();
        for _ in 0..n {
            b.add(Vec::<(u32, u32)>::new());
        }
        b.build()
    }

    /// Set the counters and the marks of a hand-built scan: every block of
    /// `marked` holds a survivor at its first counter, one vote below
    /// `floor` at its second and zero elsewhere, and its mark is set; every
    /// other block holds a counter that would be a survivor if the scan
    /// read it. Returns the survivors a scan of the marked blocks must
    /// find.
    fn mark_blocks(
        totals: &mut [u32],
        touched: &mut [u8],
        marked: &[usize],
        floor: u32,
    ) -> Vec<(u32, u32)> {
        touched.fill(0);
        for (b, byte) in touched.iter_mut().enumerate() {
            let lo = b * SCAN_BLOCK;
            if marked.contains(&b) {
                *byte = 1;
                totals[lo] = floor + b as u32 % 3;
                totals[lo + 1] = floor - 1;
            } else {
                totals[lo] = floor + 100;
            }
        }
        marked
            .iter()
            .map(|&b| ((b * SCAN_BLOCK) as u32, totals[b * SCAN_BLOCK]))
            .collect()
    }

    /// [`Catalog::take_touched`] alone: marks set at the first block, the
    /// last, each byte position of a word and the trailing bytes after the
    /// last whole word name exactly the counters the scan reads and resets;
    /// the counters of unmarked blocks are neither read nor reset.
    #[test]
    fn take_touched_reads_exactly_the_marked_blocks() {
        // 47 blocks of 64 counters: five whole words of marks (blocks 0 to
        // 39) and seven bytes past them (blocks 40 to 46), so both loops of
        // the scan run. The last block is cut to 57 counters.
        let n_blocks = 47usize;
        let n = (n_blocks - 1) * SCAN_BLOCK + 57;
        let mut cat = empty_catalog(n);
        assert_eq!(cat.reference_count(), n);

        let floor = 7u32;
        // Every byte position of word 0, the first bytes of the next words,
        // the last byte of a word, and three of the trailing bytes.
        let marked = [0, 1, 2, 3, 4, 5, 6, 7, 8, 15, 16, 32, 39, 40, 43, 46];
        let mut totals = alloc::vec![0u32; n];
        let mut touched = alloc::vec![0u8; n_blocks];
        let want = mark_blocks(&mut totals, &mut touched, &marked, floor);
        // The survivors with their totals, or the error, of one scan.
        // The totals go in as a tally and come back out of it.
        let take = |cat: &Catalog, totals: &mut [u32], touched: &mut [u8]| {
            let mut owned = OwnedTally::from_totals(totals);
            let (mut survivors, mut survivor_totals, mut hits) =
                (Vec::new(), Vec::new(), Vec::new());
            let taken = cat.take_touched(
                owned.tally(),
                touched,
                floor,
                SurvivorScan::new(&mut survivors, &mut survivor_totals, &mut hits),
            );
            totals.copy_from_slice(&owned.totals());
            taken.map(|()| {
                survivors
                    .into_iter()
                    .zip(survivor_totals)
                    .collect::<Vec<(u32, u32)>>()
            })
        };
        // Every counter of a marked block is zero again.
        let assert_reset = |totals: &[u32]| {
            for &b in &marked {
                let lo = b * SCAN_BLOCK;
                let hi = (lo + SCAN_BLOCK).min(n);
                assert_eq!(
                    totals[lo..hi],
                    alloc::vec![0u32; hi - lo],
                    "block {b} reset"
                );
            }
        };
        let got = take(&cat, &mut totals, &mut touched).expect("no counter overflows");
        assert_eq!(got, want, "the survivors of the marked blocks, ascending");
        assert_eq!(touched, alloc::vec![0u8; n_blocks], "every mark cleared");
        assert_reset(&totals);
        for b in (0..n_blocks).filter(|b| !marked.contains(b)) {
            assert_eq!(totals[b * SCAN_BLOCK], floor + 100, "block {b} left alone");
        }

        // A removed reference at the floor in a marked block is not a
        // survivor, and its counter is still reset.
        let gone = 8 * SCAN_BLOCK + 1;
        assert!(cat.remove(gone as u32));
        mark_blocks(&mut totals, &mut touched, &marked, floor);
        totals[gone] = floor + 1;
        let got = take(&cat, &mut totals, &mut touched).expect("no counter overflows");
        assert_eq!(got.len(), marked.len());
        assert!(got.iter().all(|&(r, _)| r as usize != gone));
        assert_eq!(totals[gone], 0, "a removed reference's counter is reset");
        assert_eq!(touched, alloc::vec![0u8; n_blocks]);

        // An overflowing counter in a marked block is the error the scan
        // reports, and the marks and counters are still clean afterwards.
        mark_blocks(&mut totals, &mut touched, &marked, floor);
        totals[16 * SCAN_BLOCK + 5] = u32::MAX;
        assert_eq!(
            take(&cat, &mut totals, &mut touched).unwrap_err(),
            SearchError::TotalsOverflow {
                reference: (16 * SCAN_BLOCK + 5) as u32
            }
        );
        assert_eq!(touched, alloc::vec![0u8; n_blocks]);
        assert_reset(&totals);
    }

    /// The counters, the block marks and the survivor bits of `scratch`
    /// are as a fresh scratch leaves them: the search that ran before it
    /// left nothing behind. The counters and marks are checked over the ids
    /// and blocks the catalog uses.
    fn assert_scratch_clean(cat: &Catalog, scratch: &Scratch) {
        let n = cat.reference_count();
        assert_eq!(scratch.totals[..n], alloc::vec![0u32; n]);
        assert_eq!(scratch.counts[..n], alloc::vec![0u8; n]);
        assert!(scratch.carried.is_empty() && scratch.carried_hits.is_empty());
        let blocks = n.div_ceil(SCAN_BLOCK);
        assert_eq!(scratch.touched[..blocks], alloc::vec![0u8; blocks]);
        assert!(scratch.survivor_bits.iter().all(|&b| b == 0));
        assert!(scratch.bin_counts.iter().all(|&c| c == 0));
    }

    /// A catalog whose references share a few hashes at times close
    /// together, so that a query casts several votes into many of their
    /// bins: references in several segments, with some removed.
    fn dense_catalog(rng: &mut Rng, refs: usize) -> Catalog {
        dense_catalog_coded(rng, refs, crate::RefCoding::Packed)
    }

    /// [`dense_catalog`] with the references of its segments stored as
    /// `coding` says.
    fn dense_catalog_coded(rng: &mut Rng, refs: usize, coding: crate::RefCoding) -> Catalog {
        let mut catalog = Catalog::new();
        catalog.set_ref_coding(coding);
        let mut next = 0usize;
        while next < refs {
            let batch = (1 + rng.below(300) as usize).min(refs - next);
            let rows: Vec<Vec<(u32, u32)>> = (0..batch)
                .map(|_| {
                    (0..=rng.below(40))
                        .map(|_| (rng.below(12) as u32, rng.below(150) as u32))
                        .collect()
                })
                .collect();
            catalog.add_many(rows);
            next += batch;
        }
        for _ in 0..refs / 30 {
            let _ = catalog.remove(rng.below(refs as u64) as u32);
        }
        catalog
    }

    /// The best-bin floor leaves out exactly the candidates whose best bin
    /// is below it, and changes nothing about the others: on catalogs whose
    /// references get several votes in many bins, with the counters as a
    /// search sizes them and with two counters, which every bin shares, and
    /// with floors past what a one-byte counter holds, on one thread and
    /// on several, each with counters of its own. The scratch is clean
    /// after every search.
    #[test]
    fn the_best_bin_floor_leaves_out_exactly_the_weaker_candidates() {
        for seed in [0xB1_0001u64, 0xB1_0002, 0xB1_0003] {
            let mut rng = Rng(seed);
            let refs = 1_000 + rng.below(1_500) as usize;
            let catalog = dense_catalog(&mut rng, refs);
            let mut scratch = Scratch::new();
            let mut kept = 0;
            for _ in 0..20 {
                let pairs: Vec<(u32, u32)> = (0..=rng.below(80))
                    .map(|_| (rng.below(14) as u32, rng.below(150) as u32))
                    .collect();
                let query = Query::from_pairs(pairs, Some([64, 2][rng.below(2) as usize]));
                let mut o = SearchOptions {
                    min_total_votes: 1 + rng.below(6) as u32,
                    fanout: [Some(64), Some(3), Some(1), None][rng.below(4) as usize],
                    ..SearchOptions::default()
                };
                let all = catalog.search(&query, &o, &mut scratch).expect("search");
                for floor in [2, 3, 5, 9, 300] {
                    let want: Vec<Candidate> =
                        all.iter().filter(|c| c.votes >= floor).copied().collect();
                    o.min_best_votes = floor;
                    for (pass, counters, threads) in [
                        (None, None, None),
                        (Some(true), None, None),
                        (Some(true), Some(2), None),
                        (Some(true), Some(1 << 4), None),
                        (Some(false), None, None),
                        (Some(true), None, Some(2)),
                        (Some(true), Some(2), Some(3)),
                        (Some(true), Some(1 << 4), Some(7)),
                    ] {
                        for all_live in [None, Some(true), Some(false)] {
                            scratch.bin_pass = pass;
                            scratch.bin_counters = counters;
                            scratch.bin_threads = threads;
                            scratch.all_live = all_live;
                            let got = catalog.search(&query, &o, &mut scratch).expect("search");
                            scratch.bin_pass = None;
                            scratch.bin_counters = None;
                            scratch.bin_threads = None;
                            scratch.all_live = None;
                            assert_scratch_clean(&catalog, &scratch);
                            assert_eq!(
                                got, want,
                                "seed {seed:#x} floor {floor} pass {pass:?} counters {counters:?} threads {threads:?} all live {all_live:?}"
                            );
                        }
                    }
                    kept += want.len();
                    o.min_best_votes = 0;
                }
            }
            assert!(kept > 0, "some candidates reach a floor");
        }
    }

    /// What a search hands out: each survivor's reference, total and bins.
    #[cfg(feature = "std")]
    fn handed_out(
        cat: &Catalog,
        query: &Query,
        options: &SearchOptions,
        scratch: &mut Scratch,
    ) -> Result<Vec<(u32, u32, Vec<Bin>)>, SearchError> {
        let mut out = Vec::new();
        cat.search_with(query, options, scratch, |s| {
            out.push((s.reference, s.total_votes, s.bins.to_vec()));
        })?;
        Ok(out)
    }

    /// The bytes of the buffers a search asks for.
    fn asked_for(scratch: &Scratch) -> usize {
        scratch.runs.capacity() * size_of::<RunLoc>()
            + scratch.groups.capacity() * size_of::<Group>()
            + scratch.votes.len() * size_of::<Vote>()
    }

    /// A search asks for every byte its runs, groups and votes come to hold
    /// before they hold it, and finds what it finds unasked. Refused at any
    /// of its questions it holds no more than it was let, and leaves the
    /// scratch clean for a search that finds the same again: with the totals
    /// pass and without it, over references packed and coded as gaps, and
    /// keeping every candidate or the best few.
    #[test]
    fn a_search_asks_before_it_takes_memory_and_can_be_refused() {
        use crate::RefCoding;
        let (mut asked_most, mut refusals) = (0, 0);
        for (seed, coding) in [
            (0xC1_0001u64, RefCoding::Packed),
            (0xC1_0002, RefCoding::Gaps),
        ] {
            let mut rng = Rng(seed);
            let refs = 1_000 + rng.below(1_000) as usize;
            let catalog = dense_catalog_coded(&mut rng, refs, coding);
            for round in 0..12 {
                let pairs: Vec<(u32, u32)> = (0..=rng.below(80))
                    .map(|_| (rng.below(14) as u32, rng.below(150) as u32))
                    .collect();
                let query = Query::from_pairs(pairs, Some(64));
                let options = SearchOptions {
                    min_total_votes: 2,
                    min_best_votes: [0, 2, 5][rng.below(3) as usize],
                    fanout: [Some(64), Some(3), None][rng.below(3) as usize],
                    top_k: [None, Some(3)][rng.below(2) as usize],
                    ..SearchOptions::default()
                };
                let fresh = || {
                    let mut scratch = Scratch::new();
                    scratch.all_live = Some(round % 2 == 0);
                    scratch
                };
                let context = alloc::format!("{coding:?} round {round}, {options:?}");
                let want = catalog
                    .search(&query, &options, &mut fresh())
                    .expect("a search");

                let mut scratch = fresh();
                let mut asked = Vec::new();
                let got = catalog.search_within(&query, &options, &mut scratch, |bytes| {
                    asked.push(bytes);
                    true
                });
                assert_eq!(got.as_ref(), Ok(&want), "{context}");
                assert!(asked.is_sorted(), "{context}: {asked:?}");
                assert!(!asked.is_empty() || want.is_empty(), "{context}");
                if let Some(&last) = asked.last() {
                    let held = asked_for(&scratch);
                    assert!(held <= last, "{context}: {held} held, {asked:?}");
                }
                asked_most = asked_most.max(asked.len());

                for refused in 0..asked.len() {
                    let mut scratch = fresh();
                    let mut n = 0;
                    let got = catalog.search_within(&query, &options, &mut scratch, |_| {
                        n += 1;
                        n <= refused
                    });
                    assert_eq!(
                        got,
                        Err(SearchError::Refused {
                            bytes: asked[refused]
                        }),
                        "{context}: question {refused}"
                    );
                    let let_ = if refused == 0 {
                        scratch.runs.capacity() * size_of::<RunLoc>()
                    } else {
                        asked[refused - 1]
                    };
                    assert!(asked_for(&scratch) <= let_, "{context}: question {refused}");
                    assert_scratch_clean(&catalog, &scratch);
                    let again = catalog.search(&query, &options, &mut scratch);
                    assert_eq!(again.as_ref(), Ok(&want), "{context}: after a refusal");
                    refusals += 1;
                }
            }
        }
        assert!(
            asked_most > 2 && refusals > 0,
            "{asked_most} questions, {refusals} refusals"
        );
    }

    /// `max_votes` bounds the groups of a search that left its totals pass
    /// out, whose votes are counted from them: it holds the groups of
    /// `max_votes` votes and of one run at most, however many the survivors
    /// have, and its error still says how many votes they would scatter.
    #[test]
    fn max_votes_bounds_the_groups_of_a_search_without_the_totals_pass() {
        let mut rng = Rng(0xC2_0001);
        let catalog = dense_catalog(&mut rng, 2_000);
        let query = Query::from_pairs((0..14).map(|hash| (hash, hash)), None);
        let mut options = SearchOptions {
            min_total_votes: 2,
            min_best_votes: 2,
            fanout: None,
            ..SearchOptions::default()
        };
        let mut scratch = Scratch::new();
        scratch.all_live = Some(true);
        catalog
            .search(&query, &options, &mut scratch)
            .expect("a search");
        let all = scratch.groups.len();
        options.max_votes = 0;
        let Err(SearchError::TooManyVotes { votes, .. }) =
            catalog.search(&query, &options, &mut scratch)
        else {
            panic!("no votes are allowed");
        };
        for max in [10, 500] {
            options.max_votes = max;
            let mut scratch = Scratch::new();
            scratch.all_live = Some(true);
            assert_eq!(
                catalog.search(&query, &options, &mut scratch),
                Err(SearchError::TooManyVotes { votes, max })
            );
            assert_scratch_clean(&catalog, &scratch);
            let run = scratch.runs.iter().map(|run| run.hi - run.lo).max();
            let most = max + run.expect("a run");
            assert!(all > 2 * most, "{all} groups are not many beside {most}");
            let held = scratch.groups.capacity();
            assert!(held <= most, "{held} groups held, {most} allowed");
        }
    }

    /// A search that leaves its totals pass out and takes every live
    /// reference as a survivor hands out the survivors, totals and bins the
    /// search with the pass does: over references packed and coded as gaps
    /// in several segments, removed references, fanouts that cut runs,
    /// query hashes at several times, total floors at and below the best-bin
    /// floor, best-bin floors past what a one-byte counter holds, and one
    /// thread or several. Whether `max_votes` refuses it, and with what
    /// error, is the same on every thread count, and the scratch is clean
    /// after every search.
    #[cfg(feature = "std")]
    #[test]
    fn leaving_out_the_totals_pass_finds_the_same() {
        use crate::RefCoding;
        let (mut found, mut refused) = (0, 0);
        for (seed, coding) in [
            (0xA1_0001u64, RefCoding::Packed),
            (0xA1_0002, RefCoding::Gaps),
            (0xA1_0003, RefCoding::Packed),
        ] {
            let mut rng = Rng(seed);
            let refs = 1_000 + rng.below(1_500) as usize;
            let catalog = dense_catalog_coded(&mut rng, refs, coding);
            assert!(
                catalog.live_count() < catalog.reference_count(),
                "some removed"
            );
            let mut scratch = Scratch::new();
            let mut runs = Vec::new();
            for _ in 0..12 {
                let pairs: Vec<(u32, u32)> = (0..=rng.below(80))
                    .map(|_| (rng.below(14) as u32, rng.below(150) as u32))
                    .collect();
                let query = Query::from_pairs(pairs, Some([64, 2][rng.below(2) as usize]));
                locate(catalog.segments(), &query, &mut runs);
                for floor in [2u32, 5, 9, 300] {
                    let mut o = SearchOptions {
                        min_total_votes: 1 + rng.below(u64::from(floor)) as u32,
                        min_best_votes: floor,
                        fanout: [Some(64), Some(3), Some(1), None][rng.below(4) as usize],
                        ..SearchOptions::default()
                    };
                    assert!(may_take_all_live(&o, &runs), "seed {seed:#x} floor {floor}");
                    scratch.all_live = Some(false);
                    let want =
                        handed_out(&catalog, &query, &o, &mut scratch).expect("with the pass");
                    found += want.len();
                    scratch.all_live = Some(true);
                    for threads in [1, 2, 7] {
                        o.threads = threads;
                        let got =
                            handed_out(&catalog, &query, &o, &mut scratch).expect("without it");
                        assert_scratch_clean(&catalog, &scratch);
                        assert_eq!(got, want, "seed {seed:#x} floor {floor} threads {threads}");
                    }
                    // The votes of the survivors binned, which a bound of
                    // none reports, refuse the search one under them and
                    // let it through at them, on every thread count.
                    o.max_votes = 0;
                    o.threads = 1;
                    if let Err(SearchError::TooManyVotes { votes, .. }) =
                        handed_out(&catalog, &query, &o, &mut scratch)
                    {
                        let bound = votes as usize;
                        for threads in [1, 2, 3, 7] {
                            o.threads = threads;
                            o.max_votes = bound - 1;
                            assert_eq!(
                                handed_out(&catalog, &query, &o, &mut scratch),
                                Err(SearchError::TooManyVotes {
                                    votes,
                                    max: bound - 1
                                }),
                                "seed {seed:#x} floor {floor} threads {threads}: under the bound"
                            );
                            assert_scratch_clean(&catalog, &scratch);
                            o.max_votes = bound;
                            assert_eq!(
                                handed_out(&catalog, &query, &o, &mut scratch).as_ref(),
                                Ok(&want),
                                "seed {seed:#x} floor {floor} threads {threads}: at the bound"
                            );
                        }
                        refused += 1;
                    }
                    scratch.all_live = None;
                }
            }
        }
        assert!(found > 0 && refused > 0, "found {found}, refused {refused}");
    }

    /// A search chooses to leave its totals pass out only with a best-bin
    /// floor at or above its total floor and its runs holding
    /// [`ALL_LIVE_POSTINGS`] postings or more per live reference. (A search
    /// in which a total could overflow keeps it: [`check_error_paths`].)
    #[test]
    fn a_search_leaves_the_totals_pass_out_only_where_it_may() {
        let mut catalog = Catalog::new();
        // Every reference has hash 7 at ten times, and hash 8 at one.
        for r in 0..100u32 {
            let mut rows: Vec<(u32, u32)> = (0..10).map(|t| (7, t * 3 + r % 5)).collect();
            rows.push((8, r));
            catalog.add(rows);
        }
        let mut runs = Vec::new();
        let loose = SearchOptions {
            min_total_votes: 16,
            min_best_votes: 16,
            ..SearchOptions::default()
        };
        // 1,000 postings over 100 references: 10 per reference, too few.
        locate(
            catalog.segments(),
            &Query::from_pairs([(7, 0)], None),
            &mut runs,
        );
        assert!(!catalog.all_live(&loose, &runs));
        // 1,100: 11, still too few; with 9 removed, 1,100 over 91 live
        // references is 12 or more.
        locate(
            catalog.segments(),
            &Query::from_pairs([(7, 0), (8, 0)], None),
            &mut runs,
        );
        assert!(!catalog.all_live(&loose, &runs));
        for r in 0..9 {
            assert!(catalog.remove(r));
        }
        assert!(catalog.all_live(&loose, &runs), "1,100 postings, 91 live");
        let strict = SearchOptions {
            min_best_votes: 0,
            ..loose
        };
        assert!(!catalog.all_live(&strict, &runs), "no best-bin floor");
        let above = SearchOptions {
            min_total_votes: 17,
            ..loose
        };
        assert!(!catalog.all_live(&above, &runs), "a total floor above it");
    }

    /// The survivors a best-bin pass leaves in `scratch`, before their bins
    /// are looked at: what the pass flagged, after the totals pass.
    #[cfg(feature = "std")]
    fn flagged(
        cat: &Catalog,
        query: &Query,
        options: &SearchOptions,
        scratch: &mut Scratch,
    ) -> Vec<u32> {
        flagged_among(cat, query, options, scratch, cat.reference_count()).1
    }

    /// [`flagged`], telling the pass the catalog has `references`
    /// references; also the survivors of the totals pass.
    #[cfg(feature = "std")]
    fn flagged_among(
        cat: &Catalog,
        query: &Query,
        options: &SearchOptions,
        scratch: &mut Scratch,
        references: usize,
    ) -> (usize, Vec<u32>) {
        locate(cat.segments(), query, &mut scratch.runs);
        let segments: Vec<Reads<'_>> = cat.segments().map(Segment::reads).collect();
        scratch.fit(cat.reference_count());
        cat.count_phase(&segments, options, scratch)
            .expect("the totals pass");
        let before = scratch.survivors.len();
        best_bin_filter(&segments, query, options, scratch, references);
        (before, scratch.survivors.clone())
    }

    /// Where every reference of the catalog survives the totals pass, the
    /// best-bin pass leaves out its look at the survivor bits, and flags
    /// exactly the survivors the pass with it flags, on any threads and
    /// counters, over references packed and coded as gaps.
    #[cfg(feature = "std")]
    #[test]
    fn a_pass_where_every_reference_survives_flags_what_the_bits_would() {
        use crate::RefCoding;
        for (seed, coding) in [
            (0xB1_0401u64, RefCoding::Packed),
            (0xB1_0402, RefCoding::Gaps),
        ] {
            let mut rng = Rng(seed);
            // As `dense_catalog_coded` makes them, but with none removed.
            let mut catalog = Catalog::new();
            catalog.set_ref_coding(coding);
            for _ in 0..3 {
                let rows: Vec<Vec<(u32, u32)>> = (0..300)
                    .map(|_| {
                        (0..=rng.below(40))
                            .map(|_| (rng.below(12) as u32, rng.below(150) as u32))
                            .collect()
                    })
                    .collect();
                catalog.add_many(rows);
            }
            let n = catalog.reference_count();
            let mut scratch = Scratch::new();
            let mut every = 0;
            for _ in 0..6 {
                // Every hash the catalog holds, at many times: every
                // reference gets votes.
                let pairs: Vec<(u32, u32)> = (0..14u32)
                    .flat_map(|h| (0..4).map(move |k| (h, k * 37)))
                    .chain(
                        (0..=rng.below(60)).map(|_| (rng.below(14) as u32, rng.below(150) as u32)),
                    )
                    .collect();
                let query = Query::from_pairs(pairs, Some(64));
                let o = SearchOptions {
                    min_total_votes: 1,
                    min_best_votes: [3u32, 6, 40][rng.below(3) as usize],
                    fanout: [Some(64), Some(3), None][rng.below(3) as usize],
                    ..SearchOptions::default()
                };
                scratch.bin_pass = Some(true);
                for counters in [2, 1 << 4, 1 << 12] {
                    scratch.bin_counters = Some(counters);
                    for threads in [1, 3] {
                        scratch.bin_threads = Some(threads);
                        let (before, fast) = flagged_among(&catalog, &query, &o, &mut scratch, n);
                        assert_scratch_clean(&catalog, &scratch);
                        // One more reference than the catalog has: never
                        // every one, so the pass reads the bits.
                        let (_, bits) = flagged_among(&catalog, &query, &o, &mut scratch, n + 1);
                        assert_scratch_clean(&catalog, &scratch);
                        assert_eq!(
                            fast, bits,
                            "{coding:?} seed {seed:#x}, {counters} counters, {threads} threads"
                        );
                        every += usize::from(before == n);
                    }
                }
                scratch.bin_pass = None;
                scratch.bin_counters = None;
                scratch.bin_threads = None;
            }
            assert!(every > 0, "{coding:?}: no pass had every reference survive");
        }
    }

    /// The pass on several threads flags every survivor that has a bin at
    /// the floor, as the pass on one thread does, over references packed
    /// and coded as gaps, with counters shared by every bin and by some
    /// (floors that a counter cannot reach included), and the candidates
    /// that come out are the same: a thread keeps to its own counters,
    /// which are all zero again at the end.
    #[cfg(feature = "std")]
    #[test]
    fn the_best_bin_pass_flags_every_survivor_with_a_bin_at_the_floor_on_any_threads() {
        use crate::RefCoding;
        for (seed, coding) in [
            (0xB1_0201u64, RefCoding::Packed),
            (0xB1_0202, RefCoding::Gaps),
        ] {
            let mut rng = Rng(seed);
            let refs = 1_200 + rng.below(500) as usize;
            let catalog = dense_catalog_coded(&mut rng, refs, coding);
            let mut scratch = Scratch::new();
            let mut checked = 0;
            for _ in 0..4 {
                let pairs: Vec<(u32, u32)> = (0..=rng.below(80))
                    .map(|_| (rng.below(14) as u32, rng.below(150) as u32))
                    .collect();
                let query = Query::from_pairs(pairs, Some(64));
                let mut o = SearchOptions {
                    min_total_votes: 2,
                    fanout: [Some(64), Some(3), None][rng.below(3) as usize],
                    ..SearchOptions::default()
                };
                let all = catalog.search(&query, &o, &mut scratch).expect("search");
                for floor in [3u32, 9, 300] {
                    o.min_best_votes = floor;
                    let want: Vec<Candidate> =
                        all.iter().filter(|c| c.votes >= floor).copied().collect();
                    scratch.bin_pass = Some(true);
                    for counters in [2, 1 << 4, 1 << 12] {
                        scratch.bin_counters = Some(counters);
                        for threads in [1, 2, 3, 8] {
                            scratch.bin_threads = Some(threads);
                            let got = flagged(&catalog, &query, &o, &mut scratch);
                            assert_scratch_clean(&catalog, &scratch);
                            let context = format!(
                                "{coding:?} seed {seed:#x} floor {floor}, {counters} counters, {threads} threads"
                            );
                            assert!(
                                want.iter().all(|c| got.binary_search(&c.reference).is_ok()),
                                "{context}: a survivor with a bin at the floor is not flagged"
                            );
                            checked += got.len();
                            if counters == 1 << 4 {
                                let found =
                                    catalog.search(&query, &o, &mut scratch).expect("search");
                                assert_eq!(found, want, "{context}");
                            }
                        }
                    }
                    scratch.bin_pass = None;
                    scratch.bin_counters = None;
                    scratch.bin_threads = None;
                }
            }
            assert!(checked > 0, "some survivors are flagged");
        }
    }

    /// Where no two bins that matter share a counter, the pass flags
    /// exactly the survivors with a bin at the floor, so the threads find
    /// exactly the survivors one thread finds: a catalog of references of
    /// noise, a few of which hold part of the query shifted by a time of
    /// their own, searched with a million counters for each thread.
    #[cfg(feature = "std")]
    #[test]
    fn threads_flag_exactly_the_survivors_one_thread_flags_where_no_counters_are_shared() {
        use crate::RefCoding;
        for coding in [RefCoding::Packed, RefCoding::Gaps] {
            let mut rng = Rng(0xB1_0300);
            let query_rows: Vec<(u32, u32)> = (0..100u32)
                .map(|i| (rng.below(4_000) as u32, i * 7))
                .collect();
            let mut catalog = Catalog::new();
            catalog.set_ref_coding(coding);
            let mut copies = Vec::new();
            for r in 0..800u32 {
                let mut rows: Vec<(u32, u32)> = (0..60)
                    .map(|_| (rng.below(4_000) as u32, rng.below(3_000) as u32))
                    .collect();
                if r % 13 == 5 {
                    // A copy of 40 to 99 of the query's rows, shifted.
                    let shift = 100 + rng.below(2_000) as u32;
                    let kept = 40 + rng.below(60) as usize;
                    rows.extend(query_rows[..kept].iter().map(|&(h, t)| (h, t + shift)));
                    copies.push(r);
                }
                catalog.add(rows);
            }
            let query = Query::from_pairs(query_rows.iter().copied(), Some(64));
            let mut o = SearchOptions {
                min_total_votes: 2,
                min_best_votes: 9,
                ..SearchOptions::default()
            };
            let mut scratch = Scratch::new();
            scratch.bin_pass = Some(true);
            scratch.bin_counters = Some(1 << 12);
            for threads in [1, 2, 3, 5, 8] {
                scratch.bin_threads = Some(threads);
                assert_eq!(
                    flagged(&catalog, &query, &o, &mut scratch),
                    copies,
                    "{coding:?}, {threads} threads"
                );
                assert_scratch_clean(&catalog, &scratch);
            }
            // The same candidates come out of a search on several threads
            // as out of one, and they are the copies.
            scratch.bin_pass = None;
            scratch.bin_counters = None;
            scratch.bin_threads = None;
            let one = catalog
                .search(&query, &o, &mut scratch)
                .expect("one thread");
            let refs: Vec<u32> = one.iter().map(|c| c.reference).collect();
            assert_eq!(refs, copies, "{coding:?}");
            o.threads = 4;
            assert_eq!(
                catalog
                    .search(&query, &o, &mut scratch)
                    .expect("four threads"),
                one,
                "{coding:?}"
            );
        }
    }

    /// `layout` cut for `threads` threads: neighbouring groups that cover
    /// every block, counter and survivor once, each survivor in a block of
    /// its group, and the counters of each block inside its group's.
    #[cfg(feature = "std")]
    fn check_split(layout: &BinLayout, survivors: &[u32], threads: usize, context: &str) {
        let mut split = layout.clone();
        let groups = split.split(survivors, threads);
        assert!(!groups.is_empty() && groups.len() <= threads, "{context}");
        let (mut block, mut counter, mut survivor) = (0, 0, 0);
        for group in &groups {
            assert_eq!(group.blocks.start, block, "{context}");
            assert_eq!(group.counters.start, counter, "{context}");
            assert_eq!(group.survivors.start, survivor, "{context}");
            for &r in &survivors[group.survivors.clone()] {
                let b = (r >> split.span) as usize;
                assert!(group.blocks.contains(&b), "{context}");
            }
            for b in group.blocks.clone() {
                let (was, now) = (layout.blocks[b], split.blocks[b]);
                assert_eq!(was.shift, now.shift, "{context}");
                assert_eq!(
                    was.base as usize - group.counters.start,
                    now.base as usize,
                    "{context}"
                );
                if layout.votes[b] > 0 {
                    let size = 1usize << (u64::BITS - now.shift);
                    assert!(
                        now.base as usize + size <= group.counters.len(),
                        "{context}"
                    );
                }
            }
            (block, counter, survivor) =
                (group.blocks.end, group.counters.end, group.survivors.end);
        }
        assert_eq!(block, layout.len, "{context}");
        assert_eq!(counter, layout.counters, "{context}");
        assert_eq!(survivor, survivors.len(), "{context}");
    }

    /// The layout of the best-bin pass puts each survivor's votes in its own
    /// block, gives each block with votes a power of two of counters (a quarter
    /// of the floor in votes at least, the fewest at least, and all of them
    /// no more than the most), and cuts into groups of neighbouring blocks
    /// that cover every block, counter and survivor once, with the counters
    /// of each block inside its group's.
    #[cfg(feature = "std")]
    #[test]
    fn the_best_bin_layout_fits_its_counters_and_its_groups() {
        let mut rng = Rng(0xB1_0501);
        for (n_refs, count, heavy) in [
            (10u32, 3usize, false),
            (300, 120, false),
            (50_000, 4_000, false),
            (1 << 24, 1_000, true),
            (u32::MAX, 500, true),
        ] {
            let mut survivors: Vec<u32> = (0..count)
                .map(|_| rng.below(u64::from(n_refs)) as u32)
                .collect();
            survivors.sort_unstable();
            survivors.dedup();
            let totals: Vec<u32> = survivors
                .iter()
                .map(|_| 1 + rng.below(if heavy { 1 << 31 } else { 500 }) as u32)
                .collect();
            let mut layout = BinLayout::new(&survivors, &totals);
            for (b, &votes) in layout.votes.iter().enumerate() {
                let want: usize = survivors
                    .iter()
                    .zip(&totals)
                    .filter(|&(&r, _)| (r >> layout.span) as usize == b)
                    // Saturating, as the layout's sums are: on a 32-bit
                    // target the heavy totals pass `usize::MAX`.
                    .fold(0, |n: usize, (_, &t)| n.saturating_add(t as usize));
                assert_eq!(votes, want, "{n_refs} references: block {b}");
            }
            let last = survivors.last().copied().expect("a survivor");
            assert_eq!(layout.len, (last >> layout.span) as usize + 1);
            assert!(layout.len <= BIN_BLOCKS, "{n_refs} references");
            for floor in [2u32, 16, 255, 1_000] {
                layout.size(floor, None);
                let mut next = 0;
                for (b, &votes) in layout.votes.iter().enumerate() {
                    let block = layout.blocks[b];
                    assert_eq!(
                        block.base as usize, next,
                        "block {b} follows the one before"
                    );
                    if votes == 0 {
                        continue;
                    }
                    let size = 1usize << (u64::BITS - block.shift);
                    assert!(
                        size >= BIN_BLOCK_COUNTERS,
                        "{n_refs} references, floor {floor}"
                    );
                    if layout.counters < BIN_COUNTERS_MOST / 2 {
                        assert!(
                            size >= votes.saturating_mul(4) / floor as usize,
                            "{n_refs} references, floor {floor}: block {b} has {size} counters for {votes} votes"
                        );
                    }
                    next += size;
                }
                assert_eq!(layout.counters, next);
                assert!(
                    layout.counters <= BIN_COUNTERS_MOST,
                    "{n_refs} references, floor {floor}: {} counters",
                    layout.counters
                );
                for threads in 1..=8 {
                    let context = format!("{n_refs} references, floor {floor}, {threads} threads");
                    check_split(&layout, &survivors, threads, &context);
                }
            }
        }
    }

    /// [`flagged`] with the votes of the survivors it leaves, which is
    /// what `max_votes` counts.
    #[cfg(feature = "std")]
    fn flagged_votes(
        cat: &Catalog,
        query: &Query,
        options: &SearchOptions,
        scratch: &mut Scratch,
    ) -> (Vec<u32>, usize) {
        let survivors = flagged(cat, query, options, scratch);
        let votes = scratch.survivor_totals.iter().map(|&t| t as usize).sum();
        (survivors, votes)
    }

    /// A search is refused by `max_votes` or not, with the same error, on
    /// every thread count from one to eight, at the bound and one vote
    /// under it: over references packed and coded as gaps, with counters
    /// that every bin shares and counters that few do, so that the pass
    /// flags survivors without a bin at the floor. The votes of the
    /// survivors it flags, which `max_votes` counts, are the same on every
    /// thread count.
    #[cfg(feature = "std")]
    #[test]
    fn a_search_near_max_votes_is_refused_alike_on_every_thread_count() {
        use crate::RefCoding;
        let (mut refused, mut let_through) = (0, 0);
        for (seed, coding) in [
            (0xB1_0401u64, RefCoding::Packed),
            (0xB1_0402, RefCoding::Gaps),
        ] {
            let mut rng = Rng(seed);
            let refs = 1_200 + rng.below(500) as usize;
            let catalog = dense_catalog_coded(&mut rng, refs, coding);
            let mut scratch = Scratch::new();
            scratch.bin_pass = Some(true);
            // [`flagged_votes`] finds the survivors through the totals pass,
            // so the searches keep it too
            // ([`leaving_out_the_totals_pass_finds_the_same`] holds a search
            // without it to the same).
            scratch.all_live = Some(false);
            for _ in 0..4 {
                let pairs: Vec<(u32, u32)> = (0..=rng.below(80))
                    .map(|_| (rng.below(14) as u32, rng.below(150) as u32))
                    .collect();
                let query = Query::from_pairs(pairs, Some(64));
                let mut o = SearchOptions {
                    min_total_votes: 2,
                    fanout: [Some(64), Some(3), None][rng.below(3) as usize],
                    ..SearchOptions::default()
                };
                for floor in [3u32, 9] {
                    o.min_best_votes = floor;
                    for counters in [Some(2), Some(1 << 4), None] {
                        scratch.bin_counters = counters;
                        scratch.bin_threads = Some(1);
                        o.threads = 1;
                        let all = catalog.search(&query, &o, &mut scratch).expect("search");
                        let (one, bound) = flagged_votes(&catalog, &query, &o, &mut scratch);
                        if bound == 0 {
                            continue;
                        }
                        for threads in 1..=8 {
                            scratch.bin_threads = Some(threads);
                            o.threads = threads;
                            let context = format!(
                                "{coding:?} seed {seed:#x} floor {floor}, {counters:?} counters, {threads} threads"
                            );
                            for max in [bound - 1, bound] {
                                o.max_votes = max;
                                let got = catalog.search(&query, &o, &mut scratch);
                                assert_scratch_clean(&catalog, &scratch);
                                if max < bound {
                                    let err = SearchError::TooManyVotes {
                                        votes: bound as u64,
                                        max,
                                    };
                                    assert_eq!(got, Err(err), "{context}: max {max}");
                                    refused += 1;
                                } else {
                                    assert_eq!(got.as_ref(), Ok(&all), "{context}: max {max}");
                                    let_through += 1;
                                }
                            }
                            o.max_votes = SearchOptions::default().max_votes;
                            assert_eq!(
                                flagged_votes(&catalog, &query, &o, &mut scratch),
                                (one.clone(), bound),
                                "{context}: the survivors flagged and their votes"
                            );
                        }
                    }
                }
            }
        }
        assert!(
            refused > 0 && let_through > 0,
            "searches at the bound and just under it: {refused} refused, {let_through} let through"
        );
    }

    /// The floors `0` and `1` leave every survivor in, through the totals
    /// pass.
    #[test]
    fn a_best_bin_floor_of_one_or_less_changes_nothing() {
        let mut rng = Rng(0xB1_0100);
        let catalog = dense_catalog(&mut rng, 800);
        let query = Query::from_pairs((0..40).map(|i| (i % 12, i * 3)), None);
        let mut s = Scratch::new();
        let mut o = SearchOptions::default();
        let all = catalog.search(&query, &o, &mut s).expect("search");
        assert_ne!(all, []);
        for floor in [0, 1] {
            o.min_best_votes = floor;
            assert_eq!(catalog.search(&query, &o, &mut s).expect("search"), all);
        }
    }

    /// `top_k` keeps the candidates with the most votes in their best bin,
    /// most first and ties to the smaller reference, whatever the options
    /// that shape the candidates: they are the candidates of a search
    /// without it, ranked and cut, with their extras. A search that errs
    /// errs as it did, and the scratch is clean.
    #[test]
    fn a_search_keeps_the_top_k_by_votes() {
        let mut rng = Rng(0xB1_0701);
        let catalog = dense_catalog(&mut rng, 900);
        let mut scratch = Scratch::new();
        let (mut cut, mut ties, mut refused) = (0, 0, 0);
        for _ in 0..12 {
            let pairs: Vec<(u32, u32)> = (0..=rng.below(60))
                .map(|_| (rng.below(14) as u32, rng.below(150) as u32))
                .collect();
            let query = Query::from_pairs(pairs, Some(64));
            let mut o = SearchOptions {
                min_total_votes: 1 + rng.below(4) as u32,
                min_best_votes: [0, 3][rng.below(2) as usize],
                fanout: [Some(64), Some(3), None][rng.below(3) as usize],
                near_bins: [None, Some(1)][rng.below(2) as usize],
                second_peak: rng.below(2) == 0,
                threads: 1 + rng.below(3) as usize,
                ..SearchOptions::default()
            };
            let all = catalog.search(&query, &o, &mut scratch).expect("search");
            let mut ranked = all.clone();
            ranked.sort_by_key(|c| (Reverse(c.votes), c.reference));
            ties += ranked
                .windows(2)
                .filter(|w| w[0].votes == w[1].votes)
                .count();
            for k in [0, 1, 2, 5, all.len(), all.len() + 3] {
                o.top_k = Some(k);
                let got = catalog.search(&query, &o, &mut scratch).expect("top k");
                assert_scratch_clean(&catalog, &scratch);
                assert_eq!(got, ranked[..k.min(ranked.len())], "k {k} of {}", all.len());
                cut += usize::from(k < all.len());
            }
            o.top_k = Some(3);
            o.max_votes = 1;
            let err = catalog.search(&query, &o, &mut scratch);
            o.top_k = None;
            assert_eq!(err, catalog.search(&query, &o, &mut scratch));
            assert_scratch_clean(&catalog, &scratch);
            refused += usize::from(err.is_err());
        }
        assert!(cut > 0, "some searches have more candidates than k");
        assert!(ties > 0, "some candidates tie on their votes");
        assert!(refused > 0, "some searches are refused");
    }

    /// A search that panics in the totals pass, as one over a damaged
    /// catalog loaded without its checks does, leaves counters behind; the
    /// next search on the same scratch still counts from zero.
    #[cfg(feature = "std")]
    #[test]
    fn a_panic_in_the_totals_pass_does_not_leak_into_the_next_search() {
        use std::panic::{AssertUnwindSafe, catch_unwind};
        // References 0 to 39 in a catalog that says it holds ten ids: what
        // a flipped bit in a trusted snapshot can give.
        let rows: Vec<Posting> = (0..40u32).map(|r| Posting::new(1, r, 0)).collect();
        let damaged = Catalog::from_parts(
            vec![(Segment::from_postings(rows), Some((0, 9)))],
            vec![true; 10],
            crate::RefCoding::Packed,
            crate::index::catalog::Removals::default(),
        );
        let mut healthy = Catalog::new();
        for _ in 0..10 {
            healthy.add([(1, 0), (2, 0)]);
        }
        let query = Query::from_pairs([(1, 0), (2, 0)], None);
        let options = SearchOptions {
            min_total_votes: 1,
            ..SearchOptions::default()
        };
        let expected = healthy
            .search(&query, &options, &mut Scratch::new())
            .expect("healthy search");
        let mut scratch = Scratch::new();
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            damaged.search(&query, &options, &mut scratch)
        }));
        assert!(outcome.is_err(), "the damaged catalog panics");
        let got = healthy
            .search(&query, &options, &mut scratch)
            .expect("search after the panic");
        assert_eq!(got, expected);
    }

    /// The shares of a search on several threads carry as one thread does:
    /// a reference whose total passes 255 within one share, one that
    /// passes it only once the shares are added, and one that stays below
    /// it, each with the totals and bins one thread finds.
    #[cfg(feature = "std")]
    #[test]
    fn a_search_on_several_threads_carries_as_one_does() {
        let mut catalog = Catalog::new();
        // Reference 0 in all 400 hashes, 1 in every second, 2 in every
        // tenth; at three query times a hash, 1,200, 600 and 120 votes.
        catalog.add((0..400).map(|h| (h, h)));
        catalog.add((0..400).step_by(2).map(|h| (h, h + 1)));
        catalog.add((0..400).step_by(10).map(|h| (h, 7)));
        let query = Query::from_pairs((0..400).flat_map(|h| [(h, h), (h, h + 1), (h, 2)]), None);
        let one = catalog
            .search(&query, &SearchOptions::default(), &mut Scratch::new())
            .expect("one thread");
        let totals: Vec<u32> = one.iter().map(|c| c.total_votes).collect();
        assert_eq!(totals, [1_200, 600, 120]);
        for threads in [2, 3, 4, 7] {
            let o = SearchOptions {
                threads,
                ..SearchOptions::default()
            };
            let mut scratch = Scratch::new();
            assert_eq!(
                catalog.search(&query, &o, &mut scratch).expect("threads"),
                one,
                "{threads} threads"
            );
            assert_scratch_clean(&catalog, &scratch);
            for worker in &scratch.workers {
                assert_scratch_clean(&catalog, &crate::util::par::lock(worker));
            }
        }
    }

    /// A search on several threads hands out the survivors, totals and
    /// bins a search on one thread does, in the same order, and fails with
    /// the same error: over several segments, with removed references, a
    /// fanout that cuts runs, queries of every size, and every thread
    /// count from one to seven.
    #[cfg(feature = "std")]
    #[test]
    fn a_search_on_several_threads_finds_what_one_finds() {
        let mut rng = Rng(0x005E_A2C4);
        let mut next = |n: u32| rng.below(u64::from(n)) as u32;
        let mut catalog = Catalog::new();
        for r in 0..400u32 {
            // A clip of each reference, and hashes shared by many.
            let rows: Vec<(u32, u32)> = (0..60)
                .map(|i| {
                    (
                        if i % 5 == 0 { next(30) } else { next(3_000) },
                        i * 3 + r % 7,
                    )
                })
                .collect();
            catalog.add(rows);
            if r % 37 == 0 {
                catalog.remove(r / 2);
            }
        }
        assert!(catalog.segment_count() > 1);
        let collect = |options: &SearchOptions, query: &Query, scratch: &mut Scratch| {
            let mut out = Vec::new();
            let result = catalog.search_with(query, options, scratch, |s| {
                out.push((s.reference, s.total_votes, s.bins.to_vec()));
            });
            result.map(|()| out)
        };
        let mut one = Scratch::new();
        let mut many = Scratch::new();
        // Whatever the floors below say of the best bin, the pass runs.
        one.bin_pass = Some(true);
        many.bin_pass = Some(true);
        for q in 0..12u32 {
            let r = next(400);
            let mut pairs: Vec<(u32, u32)> = (0..(20 + q * 9)).map(|i| (next(3_000), i)).collect();
            pairs.extend((0..40).map(|i| (next(30), i + 1_000)));
            pairs.push((r, 0));
            let query = Query::from_pairs(pairs, Some(8));
            for (fanout, floor, best) in [(Some(64), 2, 0), (Some(2), 3, 3), (None, 1, 2)] {
                let mut options = SearchOptions {
                    fanout,
                    min_total_votes: floor,
                    min_best_votes: best,
                    ..SearchOptions::default()
                };
                let want = collect(&options, &query, &mut one).expect("one thread");
                for threads in [2, 3, 7] {
                    options.threads = threads;
                    let got = collect(&options, &query, &mut many).expect("several threads");
                    assert_eq!(
                        got, want,
                        "query {q}, {threads} threads, fanout {fanout:?}, best bin {best}"
                    );
                }
                options.threads = 1;
                // The bound on the votes holds over all the ranges at once.
                let votes: u64 = want.iter().map(|s| u64::from(s.1)).sum();
                if votes > 1 {
                    options.max_votes = (votes - 1) as usize;
                    let one_err = collect(&options, &query, &mut one).expect_err("too many");
                    options.threads = 4;
                    let many_err = collect(&options, &query, &mut many).expect_err("too many");
                    assert_eq!(one_err, many_err, "query {q}, best bin {best}");
                }
            }
        }
        // The scratches are clean: a search on one thread with the scratch
        // that served several finds the same.
        let query = Query::from_pairs((0..300).map(|i| (next(3_000), i)), None);
        let options = SearchOptions::default();
        assert_eq!(
            collect(&options, &query, &mut many).unwrap(),
            collect(&options, &query, &mut Scratch::new()).unwrap()
        );
    }
}
