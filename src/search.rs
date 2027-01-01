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
    /// reads, a pass over those postings counts each survivor's votes into
    /// one-byte counters by a hash of reference and Δ, which puts every vote
    /// of one bin in the same counter, and only the survivors that bring a
    /// counter to the floor are binned. Their bins then decide, so the
    /// result is exactly the survivors whose best bin reaches the floor. The
    /// pass holds a byte per four survivor votes up to 64 MiB in the
    /// [`Scratch`], and runs on up to [`SearchOptions::threads`] threads when
    /// it has much to do, which leaves the result as it is. When the votes
    /// are few, binning them all costs less, and the floor is applied to the
    /// bins. Either way the totals pass and its errors are the same;
    /// [`SearchOptions::max_votes`] applies to the survivors that are binned,
    /// which include some without a bin at the floor whose bins share a
    /// counter with others'. Which those are, and whether `max_votes`
    /// refuses the search, is the same on every number of threads, but may
    /// differ from one version of this crate to the next.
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
    /// search near it, can differ.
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
    #[inline]
    fn refs<'a>(&self, segments: &[Reads<'a>]) -> CodedRun<'a> {
        segments[self.segment as usize].run(self.at, self.lo, self.hi - self.lo)
    }
}

/// Per-thread buffers a search reuses.
///
/// Holds a one-byte counter, a 32-bit word, a bit and a sixty-fourth of
/// a byte per reference id of the largest catalog searched (see the
/// fields), plus the run, group, vote and bin buffers. A scratch that a
/// catalog has outgrown takes a quarter more ids than the catalog has,
/// as zeros whose pages are not written.
///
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
    const ALL: Self = Self {
        lo: 0,
        hi: 1 << u32::BITS,
    };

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
    votes: [usize; BIN_BLOCKS],
    blocks: [BinBlock; BIN_BLOCKS],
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
/// ([`BinPass`]) keeps the survivors one of whose votes brought a counter
/// to the floor: every survivor with a bin that reaches it, and perhaps
/// some whose bins share a counter, which their bins then show. The
/// counters are laid out by blocks of references ([`BinLayout`]), so the
/// survivors kept are the same on every number of threads, and so is
/// their count of votes, which `options.max_votes` bounds. The counters
/// and the survivor bits are zero again at the end.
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

/// The groups of [`FindGroups`] in a run of references coded as gaps, at
/// positions from `run_lo`.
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
    /// [`ALL_LIVE_POSTINGS`] postings per live reference.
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
mod tests;
