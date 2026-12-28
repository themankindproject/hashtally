# Using hashtally

The [README](../README.md) covers installation and a first search. This
guide is the reference for everything after that: what the index stores,
what a search computes and costs, how to read and act on its results, how
a catalog changes while it serves, what it holds in memory, how snapshots
work, and how to run it in production. The API itself is documented in the
rustdoc (`cargo doc --open --all-features`); measurements are in
[PERFORMANCE.md](PERFORMANCE.md).

Every Rust example here is a complete function or type, compiled as a
doctest of the crate (with the `mmap` feature; the first one also uses
`audiofp`), so it matches the API as published.

1. [Concepts](#1-concepts)
2. [Feeding the index](#2-feeding-the-index)
3. [Reference ids](#3-reference-ids)
4. [Building a catalog](#4-building-a-catalog)
5. [Queries](#5-queries)
6. [Searching](#6-searching)
7. [Search options](#7-search-options)
8. [Reading candidates](#8-reading-candidates)
9. [Your own scoring: `search_with`](#9-your-own-scoring-search_with)
10. [Changing a catalog](#10-changing-a-catalog)
11. [Threads and serving](#11-threads-and-serving)
12. [Memory](#12-memory)
13. [Snapshots](#13-snapshots)
14. [Working with segments directly](#14-working-with-segments-directly)
15. [Errors](#15-errors)
16. [Features, platforms and `no_std`](#16-features-platforms-and-no_std)
17. [Running in production](#17-running-in-production)
18. [Troubleshooting](#18-troubleshooting)

---

## 1. Concepts

A landmark fingerprinter turns audio into **rows** `(hash, time)`: a 32-bit
hash of a local feature (for Wang, a pair of spectral peaks) and the frame
where that feature starts. Two recordings of the same audio produce many of
the same hashes, and the times of those shared hashes differ by one
constant: the offset between the two recordings. Everything in this crate
follows from that.

| Term | Meaning |
|---|---|
| **reference** | One indexed recording (a track, an ad, an episode), identified by a dense `u32` id |
| **posting** | One row of a reference: `(hash, reference, time)` (`Posting`) |
| **run** | All postings of one hash in one segment, grouped by reference, times ascending |
| **segment** | An immutable, sorted, packed set of postings with a directory from hash to run |
| **catalog** | A list of segments plus the table of which ids are live |
| **query** | A clip's rows grouped by hash |
| **vote** | One query row and one posting with the same hash: a vote for `(reference, Δ)` |
| **Δ (delta)** | `reference_time − query_time` of a vote, in frames; signed (`i64`) |
| **bin** | All votes of one reference at one Δ |
| **survivor** | A reference whose total votes reach the vote floor |
| **candidate** | A survivor reduced to its best bin plus statistics over its other bins |

A true copy piles its votes into one bin, at the Δ where the clip sits in
the reference. A chance collision casts single votes at scattered offsets.
The search finds every reference with enough votes in total, builds its
histogram over Δ, and reports the best bin.

**What "exact" means.** Every vote the rules below allow is counted;
nothing is sampled, pruned by a heuristic or approximated. The rules are
the caps you choose (the query's times per hash and the fanout per
`(hash, reference)`, [section 7](#7-search-options)) and the vote floor.
Results are deterministic: the same catalog and query give the same
candidates in the same order on every build, feature set and CPU, with or
without `simd`.

**What it does not do.** It does not fingerprint audio, decide what counts
as a match (it reports evidence; [section 8](#8-reading-candidates) shows
how to decide), store names or metadata for references, or find copies
played at a different speed (their Δ drifts, so their votes spread over
many bins; see [section 9](#9-your-own-scoring-search_with) for a
tolerance).

---

## 2. Feeding the index

### What a row must be

- **`hash: u32`** - any 32-bit value. Hashes should spread: the cost of a
  search is the number of postings in the runs it reads, so a hash shared
  by a large share of the catalog makes every query that contains it
  slow. On the real catalog of 499 M postings, 3.66 M distinct hashes
  averaged 136 postings each, which is a comfortable shape; aim for runs
  of a few hundred postings at that scale.
- **`time: u32`** - in a unit where a copy's offset is constant: STFT
  frames, not wall-clock milliseconds rounded per row. Query and reference
  times must use the same unit and frame rate.

Times are relative to the start of each recording (reference times from
the start of the reference, query times from the start of the clip, or
any constant origin; see Δ in [section 8](#8-reading-candidates)).

### From audiofp

[`audiofp`](https://crates.io/crates/audiofp) produces exactly these rows.
Its Wang fingerprinter takes 8 kHz mono `f32` audio and returns
`WangHash { hash, t_anchor }`, where `t_anchor` is an STFT frame at 62.5
frames per second:

```rust
use audiofp::classical::Wang;
use audiofp::{Fingerprinter, SampleRate};

/// The rows of 8 kHz mono audio, one per Wang hash.
pub fn wang_rows(samples_8k_mono: &[f32]) -> Result<Vec<(u32, u32)>, audiofp::AfpError> {
    let fingerprint = Wang::default().extract(samples_8k_mono, SampleRate::HZ_8000)?;
    Ok(fingerprint
        .hashes
        .iter()
        .map(|h| (h.hash, h.t_anchor))
        .collect())
}
```

audiofp's Panako hashes (`PanakoHash { hash, t_anchor, .. }`) feed the
index the same way, as `(h.hash, h.t_anchor)`. Panako's hashes survive a
change of tempo, but the index's Δ voting still assumes the same speed:
an exact-speed copy is found as with Wang, a tempo-shifted one spreads
its votes (audiofp's `PanakoMatcher` handles tempo).

Rules that keep it working:

- **The same fingerprinter configuration on both sides.** A different
  `WangConfig` (fan-out, target zone) or sample rate produces different
  hashes, and nothing matches.
- **Decode, mix to mono and resample before fingerprinting.** audiofp's
  `io` module does this with its `std-*` codec features
  (`decode_to_mono_at(path, 8_000)`).
- **Frames, not `TimestampMs`.** audiofp's streaming fingerprinters also
  return a timestamp in milliseconds; index `t_anchor`.
- `examples/audiofp.rs` runs the whole path, including a clip with
  another track mixed underneath, and checks the offset it finds.

### Other fingerprinters

Anything that emits `(u32, u32)` rows with the properties above works:
your own landmark hashes, a 64-bit hash folded to 32 bits (`(h ^ (h >> 32))
as u32`; collisions only add chance votes), or per-frame sub-fingerprints
used as exact-match keys. Hashes wider than 32 bits must be folded; the
index keys on `u32`.

### Long references and the width of a time

A segment packs every time at the width of the largest time it holds
([section 12](#12-memory)). At 62.5 frames per second, 8.7 minutes fit 15
bits, 45 minutes 18 bits and 3 hours 20 bits. One very long reference
therefore widens every posting of the segment it lands in. If your
catalog mixes songs with multi-hour recordings, consider indexing long
recordings as consecutive chunks (each a reference of its own, with your
own map from chunk id to recording and start frame): every chunk then
keeps times small, and a match's position in the recording is the chunk's
start plus Δ.

### Hashes that appear everywhere

Silence, hum, clicks and test tones produce the same hashes in a large
share of the references. They cost the most (long runs) and tell the
least (votes everywhere). Drop them from queries before searching, or
from references before indexing. [Section 14](#14-working-with-segments-directly)
shows how to find them from the catalog itself.

### Duplicates

Exact duplicate postings (same hash, reference and time) are dropped when
a segment is built: a reference votes at most once per row. Duplicate
query rows are kept: each is a query row and votes on its own.

---

## 3. Reference ids

Ids are dense `u32`s assigned in call order, starting at `0`:

- `CatalogBuilder::add` and `Catalog::add` return the next id; a
  builder-built catalog and an add-built one agree on every id.
- An id is never reused. `Catalog::remove` tombstones it; it stays
  assigned, and `Catalog::reference_count()` (the number of ids assigned,
  which is also the next id `add` returns) counts it.
- A catalog snapshot keeps the whole id space and the liveness table, so
  ids survive a restart and the next `add` returns the id it would have
  returned before.
- There are 2<sup>32</sup> − 1 of them, and a replaced or removed reference
  does not give its id back. Past the last, a `CatalogStore` and its builder
  answer `StorageError::IdsExhausted` and are left as they were;
  `Catalog::add`, which returns no error, panics. Watch
  `reference_count()` against `live_count()`: a catalog that has given many
  more ids than it has live references spends memory on them, and is best
  built anew from its source.

The catalog stores no names. Keep your own table from id to whatever
identifies a recording, and persist it next to the snapshot:

```rust
use hashtally::Catalog;

/// A catalog plus the name of every id it assigned, removed ones included.
#[derive(Default)]
pub struct Library {
    pub catalog: Catalog,
    names: Vec<String>,
}

impl Library {
    /// Index a recording and remember its name; returns its id.
    pub fn add(&mut self, name: String, rows: Vec<(u32, u32)>) -> u32 {
        let id = self.catalog.add(rows);
        // Ids are dense and in call order, so the table stays aligned.
        debug_assert_eq!(id as usize, self.names.len());
        self.names.push(name);
        id
    }

    /// Stop matching a recording. Its id and name stay assigned.
    pub fn remove(&mut self, id: u32) -> bool {
        self.catalog.remove(id)
    }

    /// The name of a live id.
    pub fn name(&self, id: u32) -> Option<&str> {
        self.catalog
            .is_live(id)
            .then(|| self.names[id as usize].as_str())
    }
}
```

A catalog in a directory can keep your keys for you: `CatalogStore::upsert`
gives a reference a 16-byte key of yours and a version, saves them with
the catalog, and ignores a retried or out-of-date change
([section 13](#a-catalog-in-a-directory)).

If your ids come from elsewhere (a database export), build a `Segment`
with them and wrap it in `Catalog::from_segment`
([section 14](#14-working-with-segments-directly)): every id from `0` to the
largest in the segment is then live, including ids without postings, and
the next `add` continues after the largest. Keep such ids dense: a scratch
spends four bytes and a bit per id up to the largest, whether or not the
id has postings ([section 12](#12-memory)).

---

## 4. Building a catalog

### All at once: `CatalogBuilder`

```rust
use hashtally::Catalog;

/// Build a catalog from every reference's rows with one sort.
pub fn build(references: &[Vec<(u32, u32)>]) -> Catalog {
    let mut builder = Catalog::builder();
    for rows in references {
        builder.add(rows.iter().copied());
    }
    builder.build()
}
```

The builder collects postings (12 bytes each, up to twice that while its
vector grows) and sorts them once, in place, with a radix sort on the hash; with `std`, the buckets of that
sort are sorted on every core, and a build of a million postings or more
is then packed on every core too, in pieces cut at hash boundaries. The segment's arrays (about 8 bytes per
posting before packing) are allocated while the collected rows are still
alive, so peak memory is about 20 bytes per posting during `build`, then
drops to the packed size. 60 M postings build in 2.4–2.7 s; the real
catalog of 499 M postings built from rows in memory in 8.3 s.

### One at a time: `Catalog::add`

`Catalog::new()` (or a loaded snapshot) plus `add` per reference. Each
`add` sorts its reference into a small segment and merges segments from
the tail while one is at least half the size of the one before it, so a
posting takes part in `O(log n)` merges over its life. Adding 3,000 rows
to a catalog of 60 M postings took 1.15 ms on average and 209 ms at
worst on two hardware threads, the worst being the addition whose merge
reaches furthest; with `std`, a merge of a million postings or more runs
on every core, and the worst took 88 ms on 8 vCPUs and 62 ms on 16.

Use the builder for an initial or periodic full build, and `add` for
references that arrive while the catalog serves
([section 10](#10-changing-a-catalog)).

---

## 5. Queries

```rust
use hashtally::Query;

/// Group a clip's rows by hash, keeping the first 64 times of each hash.
pub fn query_of(clip_rows: Vec<(u32, u32)>) -> Query {
    Query::from_pairs(clip_rows, Some(64))
}
```

`Query::from_pairs(rows, max_times_per_hash)`:

- groups the rows by hash (distinct hashes, ascending);
- keeps, for each hash, its **first** `max_times_per_hash` times **in
  input order** (`None` keeps all). Feed rows in time order if the cap
  should keep the earliest times; audiofp's output is already sorted by
  `(t_anchor, hash)`;
- keeps duplicate rows (each votes on its own).

What it reports: `hash_count()` distinct hashes, `len()` rows kept after
the cap, `input_rows()` rows given before the cap (the usual input to
`vote_floor`), and `hashes()`, `times(i)` and `iter()` to look inside.

A `Query` is independent of any catalog: build it once and search it
against as many catalogs as you like. Building one is cheap (about 10 µs
for 800 rows).

**Clip length.** A true match's votes grow with the clip: about 300 Wang
hashes per second of music means a 10-second clip has about 3,000 rows. A
proportional floor (`vote_floor`, next section) keeps the bar the same
for short and long clips. Very short clips (a second or two) carry few
votes and are hard to tell from chance at any floor.

---

## 6. Searching

```rust
use hashtally::{Candidate, Catalog, Query, Scratch, SearchError, SearchOptions, vote_floor};

/// Search one clip with the options used on the real catalog.
pub fn search_clip(
    catalog: &Catalog,
    clip_rows: Vec<(u32, u32)>,
    scratch: &mut Scratch,
) -> Result<Vec<Candidate>, SearchError> {
    let query = Query::from_pairs(clip_rows, Some(64));
    let mut options = SearchOptions::default(); // fanout 64
    options.min_total_votes = vote_floor(query.input_rows(), 16, 0.02);
    catalog.search(&query, &options, scratch)
}
```

- The catalog is borrowed (`&self`): any number of threads search one
  catalog at the same time.
- A `Scratch`
  holds the per-search buffers. Keep one per thread and reuse it: after
  the first search, `search_with` allocates nothing for a query of similar
  size, and `search` allocates only its result. One scratch serves any
  number of catalogs. It is left clean after every search, including one
  that fails and one whose visitor panics.
- Candidates come back one per survivor, in ascending reference order.

### What a search does, step by step

1. **Lookup.** Every query hash is looked up in every segment's directory
   (one read each; a hash's slot depends only on the hash, so the lookups
   of a query are independent and overlap in the memory system). Each hit
   is a run.
2. **Totals pass.** For every run, each posting adds its query hash's
   number of kept times to its reference's counter, counting at most
   `fanout` postings per `(hash, reference)` (the first by time). The
   counters are a dense array of one byte per reference id; a total past
   255 carries into a 32-bit array that only those references touch, so
   the counters stay in a core's cache past a million references. Runs
   where no reference has as many postings as the fanout skip the fanout
   test.
3. **Survivors.** One scan of the counters collects the references whose
   total reaches `min_total_votes`, skips removed references, and resets
   the counters. Two bounds are checked here, before any histogram work
   ([section 15](#15-errors)); with a best-bin floor, the vote bound is
   checked after the filter below, on the survivors it leaves.
   **Best-bin filter** (only with `min_best_votes`). Survivors with fewer
   votes in all than the floor go first. If the rest cast many votes
   beside the postings of the runs, the runs are read once more, with
   their times, and each survivor's votes are counted into one-byte
   counters by a hash of reference and Δ; a survivor goes on only if one
   of its votes brings a counter to the floor. Every vote of one bin lands
   in the same counter, so no survivor with a bin at the floor is lost.
   The counters are laid out by blocks of reference ids, each block that
   holds survivors with counters of its own, so a bin shares a counter
   only with bins of its block. With `threads` above 1 a filter with much
   to do cuts the blocks into one group per thread, each thread reading
   only the postings of its group's references. Which survivors get
   through, and so whether `max_votes` refuses the search, are the same on
   every number of threads.
   **Without the totals pass.** A search with a best-bin floor whose runs
   hold 12 postings or more per live reference, and whose total floor is
   at or below the best-bin floor, leaves out the totals pass and the
   survivor scan: so many postings bring nearly every reference to the
   total floor (on the real catalog the slowest loose clips kept 90 to 98 %
   of the references), and a reference with a bin at the best-bin floor
   reaches it anyway. Every live reference goes to the best-bin filter, and
   the exact totals of those it lets through are counted from their
   postings in the histogram pass, where `max_votes` is checked. A search
   in which a total could overflow keeps the totals pass, so its error is
   the same. The candidates and their totals do not change; on the real
   catalog the slowest tenth of the loose clips searched a fifth faster.
4. **Histogram pass.** The runs are walked again; each vote of a survivor
   (query time, reference time) becomes `(Δ, query time)`, scattered by
   survivor with a counting sort, then sorted by Δ and merged into bins
   that record the votes and the first and last query time.
5. **Reduction.** Each survivor's bins become a `Candidate`: the best bin
   (most votes; ties to the smaller Δ) and noise statistics over the bins
   outside `±offset_tolerance` of it (`search`), or are handed to your
   closure as they are (`search_with`).

Chance matches stop at step 3: only survivors pay for a histogram, which
is why a floor that rejects them early matters more than anything else
for speed.

### What a search costs

- **Time** is dominated by the postings of the runs the query reads,
  decoded in the totals pass (three quarters of a search on the real
  catalog) and again for survivors in the histogram pass. Long runs
  (common hashes) and many segments (a lookup per hash per segment) make
  it slower; see [section 18](#18-troubleshooting).
- **Memory** is the scratch: 4 bytes and a bit per reference id, plus 16
  bytes per survivor vote and 32 bytes per survivor group while the
  histogram is built.

On the real catalog (120,329 references, 499 M postings) a search of one
of 104 real clips takes 0.65 ms at the median and 4.5 ms at p95 on one
hardware thread of an AWS `m7i-flex.large`, `simd` build.

---

## 7. Search options

`SearchOptions` is `#[non_exhaustive]`: start from the default and assign
fields.

| Field | Default | What it does | Cost and tuning |
|---|---|---|---|
| `fanout` | `Some(64)` | At most this many postings of one `(hash, reference)` vote: the first by time. `None`: all. `Some(0)`: none (the search finds nothing). | Bounds the votes one reference can collect from a hash it repeats (a sustained tone). Lower is faster on such runs; higher rarely changes results. |
| `min_total_votes` | `1` | The vote floor: a reference needs this many votes in total to survive. `0` and `1` are equivalent. | The most important knob. Too low and chance matches pay for histograms (slow, many weak candidates); too high and short or noisy true matches are lost. Use `vote_floor`. |
| `min_best_votes` | `0` | Floor on the best bin: a survivor none of whose bins has this many votes is left out. `0` and `1` leave every survivor in. | Set it to the fewest votes a match needs at one offset. It pays when the total floor is low beside it (a loose tier): on the real clips at a total floor of 16, a best-bin floor of 16 made searches 2 to 3 times faster. With a strict total floor it costs nothing: the filter skips itself when the survivors' votes are few. Holds a byte per four survivor votes in the scratch, up to 64 MiB. |
| `offset_tolerance` | `2` | Bins within `±offset_tolerance` frames of the best Δ are left out of the noise statistics. | At 62.5 frames per second, 2 frames is ±32 ms. Raise it if true matches smear over neighbouring bins (resampling, slight drift). Does not change `votes`. |
| `min_noise_bins` | `10` | With fewer noise bins than this, the noise mean, deviation and max are reported as `0`. | Avoids statistics from a handful of bins. `noise.bins` always counts them. |
| `max_votes` | `1 << 26` | Most votes the survivors of one search may scatter; the histogram holds 8 bytes per vote and 32 per group, and in the worst case (every posting its own group) 40 bytes per vote: about 0.5 GiB at the default, up to 2.5 GiB. Exceeding it returns `TooManyVotes`. With a best-bin floor it counts the survivors the filter lets through, which are those with a bin at the floor and a few that share a counter with others, the same ones on every number of threads. | A guard against a query with a floor so low that the histogram would exhaust memory. Lower it on small machines. It bounds one search; for several that share memory, see `search_within` in [section 15](#15-errors). |
| `threads` | `1` | Threads one search may run on (`std`): a search that reads two million postings or more splits its runs between them, up to the hardware's thread count, and a best-bin filter that reads and casts a quarter of a million postings and votes a thread has splits its references between them. Results do not change, and neither does whether `max_votes` refuses the search. | Leave it at 1 when the server already runs a search per core. Where cores sit idle, 4 took a third off the searches of 5 ms and more on the real clips and left the others as they were; each extra thread keeps its own counters in the scratch (1 byte per id, and 4 more per reference whose total passes 255). |
| `near_bins` | `None` | Scoring extra: report in `Candidate::near_votes` the votes in the bins within `±near_bins` frames of the best Δ, the best bin included. `Some(0)` is the best bin's own votes, `Some(1)` the three bins around it. | For a copy that drifts a frame now and then, which spreads its votes over neighbouring bins. Read off the best bin's neighbours: 5 to 14 ns a candidate over 8 to 400 bins. `None` costs nothing. |
| `second_peak` | `false` | Scoring extra: report in `Candidate::second_peak` the bin with the most votes among those more than `offset_tolerance` frames from the best Δ (ties to the smaller Δ). | For a matcher that takes the ratio of the two peaks as a measure of ambiguity. A scan of the bins that stops at the peak: about 4 ns a candidate over 8 bins, 12 over 30, 35 over 100. `false` costs nothing. |
| `top_k` | `None` | Scoring extra: `Catalog::search` returns only the `top_k` candidates with the most votes in their best bin, most first (ties to the smaller reference id), instead of every survivor in ascending reference order. `search_with` still hands out every survivor. | For a matcher that takes the best few. A search holds `top_k` candidates at a time and reduces only the survivors that make the cut, which with 8,300 survivors and `top_k = 10` was 4 to 5 % faster than the whole list. |

Together, the query's `max_times_per_hash` and the `fanout` bound the
votes one `(hash, reference)` pair can cast: `times × min(fanout,
postings)`, at most 64 × 64 with the usual values.

### `vote_floor`

```rust
use hashtally::vote_floor;

/// The floor used on the real catalog: 2 % of the clip's rows, at least 16.
pub fn floor_for(rows: usize) -> u32 {
    vote_floor(rows, 16, 0.02)
}
```

`vote_floor(query_rows, min_votes, min_density)` is the smallest `v` with
`v / query_rows >= min_density`, but at least `min_votes`: 16 for a clip
of 100 rows, 84 for 4,200 rows. A `query_rows` of `0` or a non-positive
density yields `min_votes`.

Calibrate the two numbers on labelled clips: the floor should sit above
the totals of non-matching references and below those of true matches at
the shortest clip length you need. The values above (16 votes, 2 %) are
the ones used against a real catalog of 120,329 references, and gave the
same candidates as a SQL query capped at 64 postings per hash on 103 of
104 clips (the last differs because the query keeps an arbitrary 64 of a
hash's 74 postings).

---

## 8. Reading candidates

| Field | Meaning |
|---|---|
| `reference` | The reference id |
| `total_votes` | Votes over all of the reference's bins (what passed the floor) |
| `delta` | Δ of the best bin, in frames |
| `votes` | Votes in the best bin |
| `first_time`, `last_time` | Smallest and largest query time among the best bin's votes |
| `noise.bins` | Bins outside `±offset_tolerance` of the best Δ |
| `noise.mean`, `noise.std_dev`, `noise.max` | Votes per noise bin: mean, population standard deviation, largest (zero below `min_noise_bins`) |
| `near_votes` | With `near_bins`: the votes in the bins within `±near_bins` of the best Δ, the best bin included; otherwise `None` |
| `second_peak` | With `second_peak`: the `Bin` with the most votes among those more than `offset_tolerance` from the best Δ, or `None` when no bin lies that far out; otherwise `None` |

### Where the clip is

Δ is `reference_time − query_time`. The query's frame `t` lines up with
the reference's frame `t + Δ`:

- if the clip's frames start at `0`, Δ is where the clip starts in the
  reference; at 62.5 frames per second, `Δ / 62.5` seconds;
- the matched stretch of the clip is `first_time..=last_time` (query
  frames), which is `first_time + Δ ..= last_time + Δ` in the reference;
- a negative Δ means the clip starts before the reference does (the
  clip has audio before the reference's first frame).

### Is it a match?

The crate reports evidence, not a verdict. A true match concentrates its
votes: `votes` is far above the noise bins of the same reference, and a
large share of `total_votes`. A starting point to calibrate on labelled
data:

```rust
use hashtally::Candidate;

/// A first rule to calibrate: enough votes in the best bin, standing well
/// above that reference's other bins.
pub fn looks_like_a_match(c: &Candidate, min_votes: u32, min_z: f64) -> bool {
    if c.votes < min_votes {
        return false;
    }
    if c.noise.std_dev > 0.0 {
        (f64::from(c.votes) - c.noise.mean) / c.noise.std_dev >= min_z
    } else {
        // Too few noise bins to judge: rely on the vote count alone.
        true
    }
}
```

Other useful signals: `votes as f64 / total_votes as f64` (the share in
the best bin), `votes` against the clip's row count (a density), and
`last_time - first_time` against the clip length (how much of the clip
matched). When several candidates come back, rank them by `votes`; two
strong candidates usually mean the same audio is in two references
(re-releases, compilations).

### Scoring extras

Three options, all off by default, add what a matcher otherwise works out
from `search_with`'s bins. With them off a candidate has the same fields
with the same values as it always had, and the two new ones are `None`.

- `near_bins = Some(k)` puts the votes in the bins within `±k` of the best
  Δ in `near_votes`, the best bin included. A copy that drifts by a frame
  puts its votes in two or three neighbouring bins; `Some(1)` adds them
  up.
- `second_peak = true` puts the bin with the most votes outside
  `±offset_tolerance` of the best Δ in `second_peak`, with its Δ, votes and
  query times. The ratio of its votes to `votes` says how much of an
  outlier the best bin is.
- `top_k = Some(k)` makes `search` return only the `k` candidates with the
  most votes in their best bin, most first, ties to the smaller reference
  id. It applies to `search` only: `search_with` hands out every survivor.

```rust
use hashtally::{Catalog, Query, Scratch, SearchError, SearchOptions};

/// The second peak's votes over the best bin's, for the candidate with
/// the most votes: near `0.0` for a clean match, near `1.0` for an
/// ambiguous one. `None` without a candidate, or when the candidate has
/// no bin outside the tolerance.
pub fn ambiguity(
    catalog: &Catalog,
    query: &Query,
    scratch: &mut Scratch,
) -> Result<Option<f64>, SearchError> {
    let mut options = SearchOptions::default();
    options.min_total_votes = 16;
    options.second_peak = true;
    options.top_k = Some(1);
    let best = catalog.search(query, &options, scratch)?;
    Ok(best
        .first()
        .and_then(|c| c.second_peak.map(|p| f64::from(p.votes) / f64::from(c.votes))))
}
```

A `Candidate` with the extras is 104 bytes where it was 64, whether they
are on or not, and a `SearchOptions` 80 where it was 56.

---

## 9. Your own scoring: `search_with`

`Catalog::search_with` hands each survivor's bins to a closure instead of
reducing them, in ascending reference order, and allocates nothing after
warm-up. `Survivor { reference, total_votes, bins }` has its bins sorted by
Δ ascending and never empty; `survivor.candidate(&options)` is the
reduction `search` applies, and `Candidate::from_bins` with `Bin::new`
applies it to bins you build yourself.

A copy that is slightly faster or slower than the reference (resampling,
broadcast speed-up) drifts by a frame every so often, spreading its votes
over neighbouring bins. Summing a window of bins recovers them:

```rust
use hashtally::{Catalog, Query, Scratch, SearchError, SearchOptions};

/// For each survivor, the most votes in any window of Δ at most `2 * half_width`
/// frames wide: `(reference, first Δ of that window, votes in it)`.
pub fn windowed_votes(
    catalog: &Catalog,
    query: &Query,
    options: &SearchOptions,
    scratch: &mut Scratch,
    half_width: i64,
) -> Result<Vec<(u32, i64, u32)>, SearchError> {
    let mut out = Vec::new();
    catalog.search_with(query, options, scratch, |survivor| {
        let bins = survivor.bins; // sorted by Δ, never empty
        let (mut lo, mut sum) = (0, 0u32);
        let mut best = (bins[0].delta, 0u32);
        for hi in 0..bins.len() {
            sum += bins[hi].votes;
            while bins[hi].delta - bins[lo].delta > 2 * half_width {
                sum -= bins[lo].votes;
                lo += 1;
            }
            if sum > best.1 {
                best = (bins[lo].delta, sum);
            }
        }
        out.push((survivor.reference, best.0, best.1));
    })?;
    Ok(out)
}
```

Other uses: writing bins to your own store for offline analysis, or
scoring with weights per Δ. The votes near the best bin, the second peak and
the top N by votes need no closure: they are options
([section 8](#scoring-extras)).

---

## 10. Changing a catalog

```rust
use hashtally::Catalog;

/// The whole life of a reference in a live catalog.
pub fn lifecycle(catalog: &mut Catalog, rows: Vec<(u32, u32)>) {
    let id = catalog.add(rows); // one sorted delta segment, merged in
    assert!(catalog.is_live(id));
    catalog.remove(id); // tombstone: skipped by every later search
    catalog.compact_deltas(); // merge the deltas, drop dead postings
    catalog.compact(); // one segment for everything
}

/// A day of additions in one call: one sort and one merge for the batch.
pub fn load_day(catalog: &mut Catalog, day: Vec<Vec<(u32, u32)>>) -> core::ops::Range<u32> {
    catalog.add_many(day) // the ids the batch was given, in order
}
```

### Segments

A catalog is a list of immutable segments, largest first, each less than
half the size of the one before it: a catalog of one snapshot plus a day
of additions holds about ten. A search looks every query hash up in
every segment, so more segments mean more lookups (cheap individually,
but they add up), and a hash split across segments is read as several
shorter runs.

| Operation | What it does | Cost |
|---|---|---|
| `add(rows)` | Sorts the reference into a segment and merges from the tail while a segment is at least half its predecessor | Usually about a millisecond; occasionally a merge reaches a large segment (209 ms at worst at 60 M postings) |
| `add_many(references)` | Collects a batch of references, sorts them into one segment and merges from the tail once; returns the ids in order | One sort over the batch's postings plus one merge, so a batch costs a fraction of the same references added one by one: 0.14 ms per reference for a batch of 600 against 0.92 ms for `add` |
| `remove(id)` | Tombstones the id; returns `false` if unknown or already removed | Constant. The postings stay until a merge or compaction drops them |
| `compact_deltas()` | Merges every segment but the largest into one, dropping removed references' postings | One pass over the deltas (0.23 s for four deltas of 5.4 M postings) |
| `compact()` | Merges everything into one segment, dropping removed postings | One pass over everything (0.58 s for 65 M postings); holds the result next to the segments it replaces while it runs |

The times are for two hardware threads of one core (an AWS
`m7i-flex.large`). With `std`, a merge of a million postings or more runs
on every core: `compact` took 0.22 s on 8 vCPUs and 0.15 s on 16, and the
result is the same segment as on one thread. Besides the result, it holds
the pieces being merged at the time, about an eighth of the output; the
peak memory of a whole build, change and reload cycle was 2 % higher on
two hardware threads and 9–15 % higher on 8 and 16 vCPUs; see
[Parallel merge](PERFORMANCE.md#parallel-merge).

A merge is one pass over every segment it joins, however many, so an
addition that cascades through several sizes rewrites each posting once.
Runs that need no change are copied as packed bits without being decoded,
and only segments that may hold a removed reference have their references
looked at (a catalog tracks the id range of each segment).

### Removed references still cost until compaction

A tombstoned reference never appears in results, but its postings stay in
their segment until that segment is merged: the totals pass still reads
them, and `posting_count()` and `heap_bytes()` still count them. After
removing many references, `compact_deltas` (if they were recent) or
`compact` gives the time and memory back.

### When to compact

A search looks every query hash up in every segment and reads a run in
each one that holds the hash, so it pays for every delta, not only for
the postings the deltas add. On a synthetic catalog of 60 M postings
(3,000 per reference over 3.6 M hashes, queries of 750 rows), counted in
instructions:

| beside the largest segment | hashes the deltas hold | search cost |
|---|---|---|
| nothing | | 1 |
| a delta of 0.5 % of its postings | 8 % | 1.07 |
| a delta of 1.5 % | 22 % | 1.12 |
| a delta of 5 % | 57 % | 1.28 |
| a delta of 15 % | 92 % | 1.48 |
| four deltas of 15 % in all, as `add` leaves them | 92 % | 1.69 |

`Catalog::compaction_due` says when a compaction pays, by a
`CompactionPolicy`: `Compaction::Full` once the deltas hold more than
`delta_share` of the largest segment's postings (5 % by default) or more
than `removed_share` of its id range has been removed since it was last
clean (5 %), and `Compaction::Deltas` once there are more than `deltas`
deltas (8). It costs a few comparisons, so ask after every change. A
snapshot and a catalog directory keep what it weighs, so a catalog loaded
again calls for what the one saved would have.

- The default keeps searches within about a third of a compacted
  catalog's cost. A tighter `delta_share` keeps them closer at the cost
  of more full compactions, each a pass over every posting.
- A smaller `deltas` costs more than it gains: `add` already keeps the
  deltas to about one per doubling of what was added, and merging them
  into one rewrites the largest delta each time. With at most four, a
  writer adding and removing on the synthetic catalog managed 40 % fewer
  additions a second for no faster searches (`examples/serve.rs`).
- `posting_count()` against the postings of live references tells you how
  much removed data is still held.
- Compact on a clone, not on the catalog that serves (next section).
- Compact before writing a snapshot to leave removed postings out of it.

---

## 11. Threads and serving

`Catalog` is `Send + Sync` on targets with atomic pointers. Searches take
`&self`; each thread owns a `Scratch`:

```rust
use hashtally::{Candidate, Catalog, Query, Scratch, SearchError, SearchOptions};

/// Search many queries on `threads` threads, results in query order.
pub fn search_many(
    catalog: &Catalog,
    queries: &[Query],
    options: &SearchOptions,
    threads: usize,
) -> Vec<Result<Vec<Candidate>, SearchError>> {
    let chunk = queries.len().div_ceil(threads.max(1)).max(1);
    std::thread::scope(|s| {
        let handles: Vec<_> = queries
            .chunks(chunk)
            .map(|part| {
                s.spawn(move || {
                    let mut scratch = Scratch::new(); // one per thread, reused
                    part.iter()
                        .map(|q| catalog.search(q, options, &mut scratch))
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().expect("a search thread panicked"))
            .collect()
    })
}
```

A search uses one thread unless `SearchOptions::threads` asks for more
([section 7](#7-search-options)), which only a search that reads two
million postings or more takes up; run as many search threads as
hardware threads. Two hardware threads of one core share its caches and execution
units: on an `m7i-flex.large` (two hardware threads of one core), two
threads answered 779 searches per second on the real catalog. Separate
cores scale further: four laptop cores answered 33,000–34,000 searches per
second on the synthetic catalog.

### The threads a build, merge or load takes

A search uses the thread that calls it, or the threads its options ask
for, and `set_max_threads` does not change that. The passes that have work
to spread do not: a segment's sort, a merge, a large directory's fill and a
large segment's check at load each hand their tasks to up to as many
threads as the machine has. A server that shares its host with other work,
or that would rather its background compactions did not take the cores its
searches run on, can cap that process-wide:

```rust
use hashtally::{Catalog, max_threads, set_max_threads};

/// Cap the passes of this process once, before it serves: a host with 8
/// hardware threads can leave a core for something else out of process,
/// or run its compactions on the calling thread alone.
pub fn start(cap: usize) {
    set_max_threads(cap); // 0: no cap, the machine's hardware threads
    assert!(max_threads() >= 1);
}

/// A compaction on a copy, whatever cap the process runs under.
pub fn compact_on_a_copy(catalog: &Catalog) -> Catalog {
    let mut next = catalog.clone(); // shares the segments
    next.compact();
    next
}
```

`set_max_threads(n)` caps the threads a pass may take at `n`, and `0`
removes the cap; `max_threads()` reports what a pass would take now, which
is the machine's hardware parallelism unless a cap is set below it. The
setting is process-wide, and a pass reads it when it starts rather than
once at startup: a thread that caps one background compaction and then
removes the cap makes every other thread's compactions and loads run
single-threaded while the cap holds. Set it once, before work starts; a
process that wants different caps for different kinds of work has to
serialize the changes itself. `set_max_threads(1)` keeps every sort,
merge, directory fill and load on the calling thread. The hardware
parallelism itself is asked once per process (on Linux that takes dozens
of system calls), so a CPU quota changed while the process runs is not
seen: set a cap to follow it.

The cap changes only how many threads a pass takes, never what it
computes: the same segment, the same loaded catalog and the same
candidates come out under any cap. A pass too small to be worth threads,
and a machine with one hardware thread, run on the calling thread
whichever cap is set. Searches are not affected: they use the thread that
calls them ([section 11](#11-threads-and-serving)).

### Changing a catalog while it serves

Mutations take `&mut self`, and a clone shares its segments (it costs
`O(segments + ids)`, not a copy of the postings). The usual pattern is a
writer that changes a private copy and publishes it:

```rust
use std::sync::{Arc, RwLock};

use hashtally::{Catalog, Compaction, CompactionPolicy};

/// The catalog searches read, swapped whole by a single writer.
pub struct Served {
    current: RwLock<Arc<Catalog>>,
}

impl Served {
    pub fn new(catalog: Catalog) -> Self {
        Self {
            current: RwLock::new(Arc::new(catalog)),
        }
    }

    /// For a search: the catalog as it is now. Hold it for the search only.
    pub fn get(&self) -> Arc<Catalog> {
        Arc::clone(&self.current.read().expect("lock poisoned"))
    }

    /// For the writer: add references and compact on a copy, then swap it in.
    /// Searches never wait for the work, only for the swap.
    pub fn add_all(&self, references: Vec<Vec<(u32, u32)>>) -> Vec<u32> {
        let mut next = (*self.get()).clone(); // shares the segments
        let ids = next.add_many(references).collect();
        Self::publish(&self.current, next);
        ids
    }

    /// For the writer: remove references the same way.
    pub fn remove_all(&self, ids: &[u32]) {
        let mut next = (*self.get()).clone();
        for &id in ids {
            next.remove(id);
        }
        Self::publish(&self.current, next);
    }

    /// Run the compaction the catalog is due for, if any, and swap it in.
    fn publish(current: &RwLock<Arc<Catalog>>, mut next: Catalog) {
        match next.compaction_due(&CompactionPolicy::default()) {
            Some(Compaction::Deltas) => next.compact_deltas(),
            // `Compaction::Full`, or whatever a later version calls for.
            Some(_) => next.compact(),
            None => {}
        }
        *current.write().expect("lock poisoned") = Arc::new(next);
    }
}
```

Keep one writer: two writers working on copies of the same catalog would
assign the same ids. Searches running on the old `Arc` finish on it; its
segments are freed when the last search lets go.

`examples/serve.rs` runs this arrangement: search threads beside a writer
that alternately adds and removes references, under each policy it is
given. On a four-core laptop with the 60 M-posting synthetic catalog,
three search threads and a writer adding one reference and removing one
per change:

| | searches per second | references added per second |
|---|---|---|
| no writes | 12,600–19,700 | |
| writes, default policy | 7,500–7,700 | 330 |
| writes, never compacted | 5,400–6,300 | 400–410 |
| writes in batches of 100 (`add_many`), default policy | 7,200 | 590 |

A removal costs microseconds; an addition of one reference a
millisecond or so, and the change that runs a full compaction about a
second, on a copy while the searches go on. The searches lose most of
what they lose to the cores the writer's merges take: a merge of a
million postings or more runs on every core unless `set_max_threads`
caps it.

---

## 12. Memory

| What | Cost |
|---|---|
| A posting | Its reference (17 bits packed on the real catalog, 12.5 coded as gaps) plus its time width, in bits (`Segment::bits`, `Segment::time_bits`) |
| A distinct hash, per segment | 4 bytes of key plus about 20 of directory (27 over references coded as gaps), or plus about 48 (64) in a segment of fewer than 2<sup>20</sup> keys |
| An id | 1 byte of liveness table |
| A `Scratch`, per thread | 5 bytes and a bit per id of the largest catalog it searched (4 of the bytes are written only for survivors and for totals past 255), plus buffers that grow with the queries; once a catalog has outgrown it, up to a quarter more, zeros that take no memory until a search touches them; a search on several threads adds a byte per id (and 4 per total past 255) for each thread beyond the first |
| A search's histogram | 8 bytes per survivor vote and 32 bytes per survivor group, while it runs |
| Building with `CatalogBuilder` | 12 bytes per collected posting, about 20 while `build` runs |

**References and times.** A segment holds its references in one of two
ways, a trade of memory for search time that `RefCoding` names:

- `RefCoding::Packed`, the default: each at the width of the largest id,
  17 bits for the 120,329 ids of the real catalog. A search reads a run's
  references where they are, and searches inside a long run for the few
  references still in the running.
- `RefCoding::Gaps`: inside a run the references ascend, so they are
  coded as the gaps between neighbours, in blocks of 65 that each start
  from a whole reference and take the width of their widest gap
  ([The format](#the-format)): 12.5 bits a reference on the real
  catalog. Where a run's references start no longer follows from where
  its postings do, so the directory's slots take 16 bytes instead of 12.
  Decoding costs a search 7–12 % when its runs are not already in the
  cache, about half again when they are, and eight threads answer 10 %
  fewer searches
  ([PERFORMANCE.md](PERFORMANCE.md#references-coded-as-gaps)).

`Catalog::set_ref_coding`, `CatalogBuilder::ref_coding`,
`CatalogStore::set_ref_coding` and `CatalogStoreBuilder::ref_coding` choose it;
`Segment::from_postings_coded` and `Segment::to_ref_coding` do for a
bare segment. A catalog builds and merges its segments in its coding from
then on, segments of either coding search together, and `compact`
rewrites every segment in the catalog's coding. A snapshot and a store's
manifest keep the choice. Code as gaps when memory, the page cache or the
disk is what limits a host; keep the default when latency or throughput
is.

Times are packed at the bits of the largest time: up to 32,767 frames
(8.7 minutes at 62.5 frames per second) take 15. The real catalog,
packed: 499.4 M postings × 32 bits = 1.86 GiB, plus 3.66 M hashes × 24
bytes = 0.08 GiB, is the 1.94 GiB it measures, 51 % less than 32-bit
arrays; coded as gaps, 27.5 bits = 1.60 GiB plus 31 bytes a hash = 0.10
GiB is 1.70 GiB, 12 % less again.

**The directory** is an open-addressing table rebuilt from the keys
whenever a segment is built or loaded (never stored). A slot holds the
run's start and length and the most postings any one reference has in
it, which is what lets the search skip the fanout test on most runs, and
over references coded as gaps where its coded references start.
A directory of fewer than 2<sup>20</sup> keys leaves four slots per key
instead of the 1.7 of a larger one: a lookup that misses then reaches an
empty slot in under two probes instead of five, which is what most
lookups in a delta segment are, at 48 bytes per key instead of 20 (64
instead of 27 over gaps; at most about 50 MB, or 67 MB over gaps, for a
segment that small). There is no offsets array:
iteration in key order looks each key up in the directory, and a merge
recovers the order of the runs from one scan of the directory and a sort
of what it finds (8 bytes per distinct hash while the merge runs, 16
over gaps, and as much again while it sorts them). A
directory too large for the cache is filled a region at a time from a
copy of its entries sorted by region, another slot per hash until it
is built.

**Measuring.** `Catalog::heap_bytes()` (segments and liveness table),
`Segment::heap_bytes()`, `Scratch::heap_bytes()`, and
`Scratch::shrink_to_fit()` to give a scratch's buffers back after an
unusually large query. A mapped catalog's `heap_bytes()` counts only what
is on the heap (keys and directories, about a quarter of the catalog).

---

## 13. Snapshots

The `std` feature writes and reads checksummed snapshot files; `mmap`
maps them.

### Writing and reading

```rust
use std::fs::File;
use std::io::BufWriter;
use std::path::Path;

use hashtally::{Catalog, StorageError};

/// Write a snapshot so that a crash leaves either the old file or the new one.
pub fn save(catalog: &Catalog, path: &Path) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    let mut out = BufWriter::with_capacity(1 << 23, File::create(&tmp)?);
    catalog.write_to(&mut out)?;
    out.into_inner().map_err(|e| e.into_error())?.sync_all()?;
    std::fs::rename(&tmp, path)?;
    // Make the rename itself durable (directories can be synced on Unix).
    #[cfg(unix)]
    {
        let dir = path.parent().filter(|d| !d.as_os_str().is_empty());
        File::open(dir.unwrap_or(Path::new(".")))?.sync_all()?;
    }
    Ok(())
}

/// Read a snapshot into memory.
pub fn load(path: &Path) -> Result<Catalog, StorageError> {
    Catalog::read_from(File::open(path)?)
}

/// Map a snapshot instead (`mmap` feature).
pub fn map(path: &Path) -> Result<Catalog, StorageError> {
    Catalog::map_from(path)
}
```

A **catalog snapshot** stores the id space, the liveness table and every
segment as it stands: ids and removals survive the round trip, and the
next `add` returns the id it would have returned before. Call `compact`
first to leave removed postings out. `Segment::write_to`, `read_from` and
`map_from` do the same for one segment.

Give the writer a large buffer (8 MiB above): it moves gigabytes. The
reader reads in large blocks of its own straight into the catalog's
arrays, so hand it the file itself: a `BufReader` around it only adds a
copy of every byte.

### What a load checks

Reading verifies, before the catalog is usable:

- the magic (`AFCT` for a catalog, `AFIX` for a segment) and the format
  version (5);
- a checksum over the header and every array;
- that the arrays describe a valid segment: keys ascending, offsets
  consistent, each run sorted by `(reference, time)` without duplicates,
  and every reference inside the id space;
- that the multiplicities and the reference range the file stores are the
  ones the runs hold (see [Trusted loads](#trusted-loads)).

A large segment's runs are checked on every core. A file that fails any
check returns a `StorageError` ([section 15](#15-errors)) instead of a
catalog. The checksum is a fast 64-bit hash that catches accidents
(truncation, bit rot, a partial copy), not tampering: load snapshots only
from where you write them.

The load is bound by that check, then by the checksum and the directory.
On the real catalog (1.94 GiB with packed references) on two hardware threads, `read_from` takes
about 2 s and `map_from` about 1 s with the `simd` feature (2.7 s and
1.6 s without it), and huge pages for the heap take `read_from` down to
1.5 s.

### Trusted loads

`Catalog::read_from_trusted` and, with `mmap`, `Catalog::map_from_trusted`
(and the same pair on `Segment`) skip the two checks that read every
posting: the checksum of each segment, and the order of each run. The
header, the sizes, the keys and offsets, the liveness table and its
checksum, and the id space are still checked, and so is the stored
reference range (that its smallest reference is not above its largest),
and that each run's coded references take a length its postings can
take. No posting is read at all, because each run's multiplicity and the segment's reference
range are stored in the file (see [The format](#the-format)).

```rust
use std::path::Path;

use hashtally::{Catalog, StorageError};

/// Map a snapshot this service wrote and has loaded with every check before.
pub fn restart(path: &Path) -> Result<Catalog, StorageError> {
    Catalog::map_from_trusted(path)
}
```

Use them for files you wrote and have checked once, when the time to load
matters: a server restarting on the snapshot it saved, or a fleet that
checks a new snapshot on one host before every host maps it. A file
damaged since loads without an error, and searches and changes on it
return wrong candidates or panic; nothing undefined happens. Because the
file stores each run's multiplicity and the reference range, a trusted
load reads no posting: it is the checksum and the run check that it
skips, and on the real catalog that is most of a load. A trusted map of
the real catalog takes 0.14 s against 0.91 s for a full map, and a trusted
read 0.71 s against 1.62 s for a full read. The instruction counts are in
[PERFORMANCE.md](PERFORMANCE.md#what-a-trusted-load-recomputes).

### Mapping: `map_from`

With the `mmap` feature, `Catalog::map_from(path)` and
`Segment::map_from(path)` map the file instead of reading it:

- The packed postings stay in the file's pages: shared by every process
  that maps the same file, and reclaimable by the kernel without a write
  (they are clean file pages). Only the keys and the directories are
  built on the heap.
- The pages are faulted in before the call returns on Linux and Android,
  where the mapping asks the kernel to (`MAP_POPULATE`); elsewhere they
  are faulted in as the checks reach them, and the same checksum and
  structural checks run in full.
- **The file must not be modified or truncated while the catalog, any
  clone of it, or any catalog still sharing one of its segments is
  alive.** A write through another handle is undefined behaviour for the
  mapping. Replace a snapshot by writing a new file and renaming it over
  the old one (as `save` above does): processes that mapped the old file
  keep its pages until they let go.

Prefer `map_from` when several processes serve the same catalog on one
host, when restarts should be fast, or when the kernel should be able to
reclaim the catalog's memory under pressure; prefer `read_from` for a
catalog you will change heavily (merges copy the postings to the heap
anyway).

### The format

Both formats are version 1: little-endian arrays behind a header, every
section 8-byte aligned, closed by checksums. References and times are
stored as they are in memory, so a file is about the size of the
catalog, references packed or coded as gaps as the catalog holds them. A
file of another version is refused with
`StorageError::UnsupportedVersion`: this crate has no reader for it.

```text
Segment snapshot
0   "AFIX"            4   version u32 = 1
8   time_bits u32     12  layout u32  (the reference width 0–32, or u32::MAX: gaps)
16  key_count u64     24  posting_count u64
32  min_ref u32       36  max_ref u32      (both 0 without postings)
40  ref_bits u64                           (bits of the coded references)
48  times   ceil(posting_count × time_bits / 8) bytes   (zero-padded to 8)
    refs    ceil(ref_bits / 8) bytes                    (zero-padded to 8)
    keys    u32 × key_count                             (zero-padded to 8)
    offsets u64 × (key_count + 1)
    ref_offsets u64 × (key_count + 1)                   (gaps only)
    mults   u8  × key_count                             (zero-padded to 8)
    checksum u64 of times, in four lanes
    checksum u64 of refs, in four lanes
    checksum u64 of keys, both offsets and mults
    checksum u64 of the header and the three checksums before it

Catalog snapshot
0   "AFCT"            4   version u32 = 1
8   flags u32         12  removals u32       (flags bit 0: the catalog codes references as gaps)
16  reference_count u64   24  segment_count u64
32  live bitmap, one bit per id, LSB first              (zero-padded to 8)
    checksum u64
    segment_count segment snapshots, back to back
```

Packed references are one array at the width the layout word gives, a
posting's reference at its index, so a run's start among the postings
is where its references are and no `ref_offsets` are stored. References
coded as gaps are coded run by run in blocks of up to 65, in one stream
of bits for the whole segment, little-endian bit order:

```text
run    := width(5) block+
block  := base(width) [width(5) gap(width) × (count − 1)]
```

The run's width is that of its largest base (its last block's), a
block's base is its first reference whole, and its gaps, between
neighbours, take the width of the widest; a block of one reference has
no gap width. A width field names 0 to 30 bits, or 32 for 31 (a value of
31 bits is stored at 32). The coding is canonical (every width the
smallest that holds its field), which a full load checks, so equal runs
are equal bits. `offsets` holds where each key's run starts among the
postings and `ref_offsets` where its coded references start, in bits;
each closes with the total.

The postings come first and each section has its own checksum so that a
merge can write a segment file in one pass: the times and the coded
references grow side by side, each summed as it is written, and the counts and the index
are known, and written, only once the last posting is. A load checks the
last checksum and the index's on every load, trusted or not, since they
read no posting; a full load also sums the two arrays, on a core of
their own while the runs are checked on the others for a mapped file. The two arrays are summed in four interleaved
lanes (word `i` of an array goes into lane `i % 4`), so that the sum
runs at memory speed rather than at the latency of one multiplication
per word.

`mults` is, per key, what the directory records of its run: the most
postings any one reference has in it, saturating at 255. `min_ref` and
`max_ref` are the smallest and the largest reference in the segment.
A load would otherwise walk every run for the two, a posting at a time;
stored, a trusted load takes them and reads no posting, while a full load
checks them against the runs it walks (`Corrupt` if they differ). One walk
of the directory gives the writer what it needs: the start of each run
and of its coded references, which the two offsets hold, and its
multiplicity. Each run is sorted by
reference, so its first and last posting bound the segment's range.

A flag or a layout word this version does not know is refused as
`Corrupt`. `removals` is what the catalog knew of its largest segment's
removals, so that a catalog read back calls for the compactions it would
have: bit 31 is set in every word this version writes, bit 30 says the
segment may hold postings of removed references, and bits 0 to 29 count
the removals weighed against it. Earlier versions write the word as
zero and ignore it; a zero word records nothing, and the segment is then
taken to hold the postings of every removed reference in its range. The
directory is not stored; it is rebuilt from the keys and the
multiplicities on load (0.05 s on the real catalog).

### A catalog in a directory

With `mmap`, a catalog can live in a directory instead of one process's
heap, for a catalog larger than memory:

```text
<dir>/MANIFEST           which segments make the catalog, the id space, the removals
<dir>/seg-<8 hex>.afs    one segment snapshot per segment, immutable
<dir>/keys-<8 hex>.afk   the caller's keys of some references, immutable
<dir>/seg-<8 hex>.tmp    a segment or key file being written
<dir>/MANIFEST.tmp       a manifest being written
```

`CatalogStore` is the one writer of such a directory. It holds the
catalog in memory as a `Catalog` does and decides, merge by merge, whether
the result goes to the heap or straight into a new segment file: a merge
whose inputs hold at least `spill_postings()` postings (2<sup>26</sup> by
default) is written to a file and mapped back, so a large segment's
postings stay in its file's pages. A smaller merge stays on the heap until
a save writes it. `Catalog::map_dir` reads the directory without writing to
it and without faulting its pages in.

```rust
use hashtally::{Catalog, CatalogStore, Query, Scratch, SearchOptions};
use std::path::Path;

/// Build a catalog in a directory, save it, reopen it, and search it.
pub fn directory_tour(dir: &Path) -> usize {
    let mut store = CatalogStore::create(dir).expect("a fresh directory");
    // Every merge goes to a segment file: what a catalog larger than
    // memory does. The default is 2^26 postings of input.
    store.set_spill_postings(0);
    store.add([(7u32, 10u32), (7, 11), (9, 4)]).expect("an addition");
    store.add([(7, 30), (9, 24)]).expect("an addition");
    assert_eq!(store.catalog().segment_count(), 2);
    // The durable point: segments, then the manifest, then the deletions.
    store.save().expect("a save");
    drop(store);

    let catalog = Catalog::map_dir(dir).expect("a mapped directory");
    let query = Query::from_pairs([(7u32, 0u32), (9, 0)], Some(64));
    let candidates = catalog
        .search(&query, &SearchOptions::default(), &mut Scratch::new())
        .expect("a search");
    candidates.len()
}
```

The layout:

```text
0   "AFCM"            4   version u32 = 2
8   generation u64    16  reference_count u64
24  segment_count u64 32  next_file u32
36  flags u32         (bit 0: the catalog codes references as gaps)
40  store id, 16 bytes
56  section_count u32 60  zero u32
64  live bitmap, one bit per id, LSB first, ceil(n / 8) bytes
    (zero-padded to 8)
    segment_count entries of 40 bytes, in catalog order (largest first)
    section_count sections, each:
      tag u32, flags u32, len u64, then len bytes (zero-padded to 8)
    checksum u64
```

Whatever the manifest holds beyond the segments is in a section: the
metadata (tag 1) and the list of key files (tag 2), each written only when
it has something to hold. Sections let a later version add to the manifest
without a new format, and their flags tell an older version what to do with
a section it does not know:

- **required** (bit 0): the reader refuses the manifest with
  `StorageError::UnsupportedFeature(tag)`. It is set on a section the
  catalog cannot be read without, and on one that names files, which a
  replica made by a version that did not know it would leave behind.
- **keep** (bit 1): a store keeps the section unchanged in every manifest
  it saves. A store refuses to open a directory with an unknown section
  that lacks this flag, as it could not keep that section right, while a
  mapping of the directory still reads it.

So a version of this crate reads the directories of a later one unless
that one added something it must understand, and then it says so instead
of reading them wrong.

hashtally 0.1 wrote format 1, without the store id and the sections (the
bitmap starts at byte 40, and the checksum follows the entries). Such a
directory opens as before, and a store's first save rewrites its manifest
in format 2, which 0.1 refuses as an unsupported version: **upgrade the
processes that read a directory, and its replicas, before its writer.**

Each entry is the segment's file id (`u32`), its removals word (as a
catalog snapshot's, for each segment), its length in bytes, its key
count, its posting count and its reference range. A load checks every
file against its entry, so a segment that does not match its manifest is
`StorageError::Corrupt` rather than a wrong catalog. The removals word
is outside the checksum, as earlier versions write it as zero and
compute the sum without it; a load takes from it only what narrows the
guess those versions make, so a damaged word can delay or hasten a
compaction and nothing else.

**`save` is the durable point.** It syncs the segment files that merges
wrote since the last save (a merge to a file leaves the sync to the save
that names its file, since the next merge may replace it first), writes
every segment that has no file
to `seg-<id>.tmp`, syncs it and renames it to `.afs`; then writes
`MANIFEST.tmp`, syncs it and renames it over `MANIFEST`; syncs the
directory (on Unix); and only then deletes the segment files the previous
manifest named and the new one does not. A crash at any point leaves the
directory as the catalog of the last `save` that returned, and so does a
`save` that returns an error before it has replaced the manifest: the
segment files it finished stay, and the next `save` goes on from them.
A `save` returns a `Saved`: the generation of the manifest it wrote and
the files and bytes it added to the catalog on disk, for a log line or a
metric.
**What was added or removed since the last `save` is lost.** The crate
keeps no log of its own: the source of truth the catalog follows (a
database, a queue) is the log. Before each save, record how far the
catalog has caught up with it in the store's **metadata**, bytes the
crate saves in the same manifest as the catalog and never reads:
`set_metadata` sets them, the next `save` writes them, and after a crash
`open` gives back the catalog of the last `save` that returned with the
position it had reached. The caller replays its source from there:

```rust
use hashtally::CatalogStore;
use std::path::Path;

/// A change of the source of truth: a new reference's rows, at a
/// position in the source's log.
pub struct Change {
    pub position: u64,
    pub rows: Vec<(u32, u32)>,
}

/// Open the directory and replay the source from the position the last
/// save recorded; `changes(from)` reads the source from `from` on.
pub fn resume(
    dir: &Path,
    changes: impl Fn(u64) -> Vec<Change>,
) -> Result<CatalogStore, Box<dyn std::error::Error>> {
    let mut store = CatalogStore::open(dir)?;
    // Nothing was recorded before the first save.
    let from = match store.metadata() {
        [] => 0,
        bytes => u64::from_le_bytes(bytes.try_into()?),
    };
    let mut caught_up = from;
    for change in changes(from) {
        store.add(change.rows)?;
        caught_up = change.position + 1;
    }
    store.set_metadata(caught_up.to_le_bytes());
    store.save()?;
    Ok(store)
}
```

Every call of a store returns a `StorageError`, boxed here. Three of its
variants ask a writer for an answer of its own: `Locked` from `open`
(another store has the directory: wait for it), `Conflict` from a change
or a `save` (another writer changed the directory: stop), and
`SyncFailed` from `save` (open the directory again, below). After any
other error of a change or a `save`, the store is as it was before the
call, and the call can be made again. A reader that maps the directory finds the
metadata of the very catalog it mapped with `MappedDir::map`, which
returns the manifest beside the catalog (its generation, its store id and
its metadata) and the keys saved with it.

**Your own keys.** Ids are dense and private to a directory; your source
of truth has ids of its own. `upsert(key, version, rows)` takes a 16-byte
key (a UUID, or an integer in its first bytes) and the version of the
change in your source, for example the commit sequence of the row:

- a key the store does not know gets `rows` added as a new reference
  (`Upsert::Added`);
- a key known at an older version gets `rows` as a new reference, and its
  old reference is removed (`Upsert::Replaced`);
- a key known at this version or a later one, or removed at one, is left
  alone (`Upsert::Ignored`). A change delivered twice, retried after a
  crash, or arriving after a newer one, changes nothing.

`remove_key(key, version)` removes the key's reference and records the
version, so an older upsert that arrives late stays ignored. With versions
from the source, the catalog follows it whatever the order and the
repetitions of the changes it is fed, so a queue that delivers at least
once is enough. `store.keys()` (and `MappedDir::keys` for a reader)
turns a candidate's `reference` into your key:

```rust
use hashtally::{CatalogStore, Query, Scratch, SearchOptions, Upsert};
use std::path::Path;

/// Index two recordings under their own ids, re-index one, and find it.
pub fn keyed(dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let mut store = CatalogStore::create(dir)?;
    let (song, jingle) = (*b"song-0000000001\0", *b"jingle-000000002");
    let rows: Vec<(u32, u32)> = (0..50).map(|i| (1_000 + i, 10 * i)).collect();
    store.upsert(song, 1, rows.iter().copied())?;
    store.upsert(jingle, 1, [(7, 0), (8, 4)])?;
    // The same change again: ignored. A newer one: the reference replaced.
    assert_eq!(store.upsert(song, 1, rows.iter().copied())?, Upsert::Ignored);
    assert!(matches!(
        store.upsert(song, 2, rows.iter().copied())?,
        Upsert::Replaced { .. }
    ));
    store.save()?;

    let query = Query::from_pairs(rows.iter().copied(), Some(64));
    let mut options = SearchOptions::default();
    options.min_total_votes = 10;
    let found = store
        .catalog()
        .search(&query, &options, &mut Scratch::new())?;
    assert_eq!(store.keys().key(found[0].reference), Some(&song));
    Ok(())
}
```

The keys are saved append-only: each save writes the key and version of
the references added since the last one to a small key file
(`keys-<8 hex>.afk`, 24 bytes a reference), which the manifest names
beside the segments, and joins it with the key file before once it is
half that file's size or more. A save costs what changed, not the whole
table, and a directory keeps a handful of key files. In memory the keys
take about 32 bytes per id plus a table entry per key. A key's record
outlives its removal, so that a late change stays ignored.

**A failed sync stops the store.** When the sync of a file a merge wrote,
or of the directory, fails, `save` returns `StorageError::SyncFailed`
with the error as its source, and so does every later `save` of that
store: the kernel may have dropped the pages it
could not write, and a second sync would then succeed with the data gone.
Drop the store and `open` the directory again, which gives back the
catalog of the last `save` that returned, and replay from its metadata.
A failure to write or sync a new segment or the manifest does not stop
the store, since the next `save` writes those again from memory.

**Saving without stopping the writer.** A `save` holds the store for all of
its writing, which on a large catalog is seconds in which nothing can be
added; a server that applies changes on one thread and acknowledges them
after applying cannot afford that. `checkpoint`, `Checkpoint::write` and
`finish` are the three steps of a `save` taken apart. `checkpoint` freezes
the catalog in the time of a clone: a handle per segment, a byte per id and
a copy of the key records not yet saved, with the metadata as it is, and it
reserves the ids of the files to write. `write` takes no borrow of the
store and can run anywhere: it writes and syncs the segment and key files
and `MANIFEST.tmp`. `finish` renames the manifest into place, syncs the
directory, swaps the heap segments that were written for their files where
the catalog still holds them, and removes the files nothing names
(`finish_deferred` leaves that removal, and the freeing of the segments
it swapped out, to a `Leftovers` that any thread can `clear`). The
manifest is the catalog as it was when it froze, with the metadata set
before then, so what was applied after the freeze is in the next one.
Meanwhile `add`, `upsert`, `remove` and merges go on, merges that join
frozen segments included: they leave the files of the segments the
checkpoint froze, and the checkpoint keeps their postings alive until it is
finished or dropped. A store has one checkpoint in flight
(`StorageError::CheckpointInFlight` for a second one and for `save`).
A checkpoint or a written one that is dropped changes nothing on disk that
a reader sees; the next save removes its files. A write that fails removes
its files and leaves the store as it was, and a sync that fails in a write
stops the store as one in `save` does. A crash before `finish` renames the
manifest leaves the last finished checkpoint, and one after it the new one.

```rust
use hashtally::{CatalogStore, StorageError};
use std::thread;

/// Save while this thread keeps changing the store.
pub fn save_aside(store: &mut CatalogStore) -> Result<(), StorageError> {
    let checkpoint = store.checkpoint()?;
    let writer = thread::spawn(move || checkpoint.write());
    // Changes made here are in the next checkpoint, not in this one.
    store.add([(7u32, 10u32), (9, 4)])?;
    let written = writer.join().expect("the writer does not panic")?;
    store.finish(written)?;
    Ok(())
}
```

**Each directory has an id.** A store draws a random 128-bit **store id**
when it is created and records it in every manifest
(`CatalogStore::store_id`, `Manifest::store_id`); a store that opens the
directory keeps it, and a copy keeps it. The generation counts the saves
of one store and starts over at 1 when a directory is created again, so
`(store_id, generation)` is what names one save of one catalog.

**A bulk build larger than memory.** `CatalogStore::builder` assigns ids
as `CatalogBuilder` does, but sorts every `chunk_postings` rows
(2<sup>24</sup> unless set) into a temporary segment file and frees them;
`finish` merges the files eight at a time, each merge written straight to
a file, and saves the one segment left as the directory's catalog. The
catalog is the one `CatalogBuilder` builds from the same calls. A build
that fails or is dropped leaves nothing in the directory. A build from a
snapshot of the source of truth records the position of that snapshot
with `builder.metadata(...)`, which `finish` saves with the catalog.

A build of keyed references calls `builder.upsert(key, version, rows)`
where a store would, and gets the answers, ids, keys and versions that
the same calls to `CatalogStore::upsert` give: each key ends with its
highest version, a lower or equal one is `Upsert::Ignored` and its rows are
not read, and a higher one replaces the reference the key had. Feeding the
rows of one key's versions together, highest last or first, and passing only
the highest, adds no reference that is later replaced; a replaced
reference's rows stay in the segment, removed, until a compaction, as they
do in a store. `finish` saves the keys with the catalog, in key files, so
that a store opens the directory and goes on with `upsert`.

```rust
use hashtally::{CatalogStore, StorageError};
use std::path::Path;

/// Build a catalog directory from references too many to hold at once.
pub fn bulk(dir: &Path, references: impl Iterator<Item = Vec<(u32, u32)>>) -> Result<CatalogStore, StorageError> {
    let mut builder = CatalogStore::builder(dir)?;
    for rows in references {
        builder.add(rows)?;
    }
    builder.finish()
}
```

```rust
use hashtally::{CatalogStore, Key, StorageError};
use std::path::Path;

/// Build a keyed catalog directory from the `(key, version, rows)` of an export.
pub fn bulk_keyed(
    dir: &Path,
    export: impl Iterator<Item = (Key, u64, Vec<(u32, u32)>)>,
) -> Result<CatalogStore, StorageError> {
    let mut builder = CatalogStore::builder(dir)?;
    for (key, version, rows) in export {
        builder.upsert(key, version, rows)?;
    }
    builder.finish()
}
```

The heap holds one chunk while references are added, and during the
merges the keys and directory of each file a merge joins (about 32 bytes
per distinct hash each); neither grows with the number of postings. The
keys of an `upsert` build are the one thing that grows with the number of
references: 107 bytes a key, so a million keys take about 107 MB.

**One writer, one directory.** A store is the only writer of its
directory, and the directory is the store's: `open` and `save` remove the
segment and temporary files (the names above) that the manifest does not
name, which is what a crash or a replaced segment leaves behind. Files of
any other name are left alone. A store, and a builder, hold an exclusive
lock on the directory's `LOCK` file for as long as they live, so a second
one, in the same process or another, fails to open with
`StorageError::Locked` rather than removing the files the first has not
saved yet. The
lock goes with the process, so a crash leaves none behind; a new process
in a rolling deploy waits for the old one to drop its store (or exit)
before it opens the directory. `map_dir` takes no lock. Where locks are
not honoured (some network file systems), two more guards hold: `save`
refuses to replace a manifest whose generation is not the one this store
read or wrote last, and a store never writes a segment file over an
existing one. Both refuse with `StorageError::Conflict`.

**The pages are not faulted in.** `map_dir` and the store map their
segments without asking the kernel to populate them, so opening a catalog
larger than memory costs only the keys and directories it builds. As with
`map_from`, nothing in the directory may change while a catalog mapped from
it, a clone of it or a catalog sharing one of its segments is alive.

**Warm the references, not the times.** A search reads the references of
every run it matches and the times of its survivors only, so the
references are the part of a file that must be in memory, a little over
half of it. After `open_trusted` or `map_dir_trusted`, which read no
posting, the first searches each wait on the disk instead;
`catalog().warm_references()` reads every page of the references once, in
order, and leaves the times on the disk until a survivor needs them. On
the real catalog (499 M postings, 2.0 GB of segment file, NVMe, page cache
emptied first) the 104 clips took 4.5 s, and up to 1.1 s for one clip,
straight after a trusted open; after 1.7 s of `warm_references` they took
0.25 s, and 20 ms at worst, with 1.06 GB of the file in memory. A full
`open` reads every posting to check it, which leaves the pages in the
cache anyway.

**A best-bin floor reads the times too.** A search with
`min_best_votes` reads the times of nearly every run it matches, not only
its survivors'. On a catalog mapped without its pages faulted in, it asks
the kernel for those times as soon as it has found the runs
(`madvise(MADV_WILLNEED)`), so the disk reads them in parallel while the
totals pass runs instead of one fault at a time afterwards. On a catalog of
4 billion postings (a 13.8 GB directory with gap-coded references, on
NVMe) held to 10 GB of memory, loose-tier searches (total floor 16,
best-bin floor 16) ran at 22.7 a second on one thread and 107 on eight,
against 24.1 and 112 with the catalog in memory and 2.0 and 46 without
the requests; held to 8 GB, 11.2 and 32. Strict-tier searches ran as fast
under 8 GB as in memory. The requests cost a system call per run, about a
tenth of a loose search whose pages are all in memory already.

**Copies of a directory.** `hashtally::replica::sync(src, dst)` brings
the directory `dst` up to the catalog of `src`: it copies the segment
files `dst` lacks, checks each one fully as it lands (so `dst` can be
mapped with `map_dir_trusted`), and writes the manifest last, so a reader
of `dst` sees the catalog before or after the sync and never a mix. The
source may be a directory its writer is saving to. A file already in
`dst` is kept when its length and its footer checksums match the
source's, so a source created again from nothing, whose files take the
old names, is copied again rather than mixed in. `replica::prune(dst)`
removes the files the manifest no longer names, once the catalog mapped
from the previous manifest is gone. A replica's directory is an ordinary
one: `CatalogStore::open` on it promotes it to writer. `Manifest::read`
reads a directory's manifest (its generation, store id, metadata, id
space and segment files) without mapping anything. `sync` returns the
store id it copied (`Synced::store_id`): a new one means the source was
created again, and its generations started over.

```rust
use hashtally::{Catalog, replica};
use std::path::Path;

/// Refresh a replica from the writer's directory; the new catalog, if the
/// writer saved since the last refresh.
pub fn refresh(primary: &Path, local: &Path) -> Result<Option<Catalog>, hashtally::StorageError> {
    let synced = replica::sync(primary, local)?;
    if !synced.manifest_replaced {
        return Ok(None);
    }
    // Every file was checked as it was copied.
    let catalog = Catalog::map_dir_trusted(local)?;
    catalog.warm_references();
    // Swap it in for searches; once the old catalog is dropped, call
    // `replica::prune(local)`.
    Ok(Some(catalog))
}
```

**Segment and key files never change.** A segment file and a key file is
written once, under a temporary name, and takes its own name by a rename
when it is finished. From then on its bytes never change, however much the
store merges, compacts, saves or is opened again: a change makes new
files, and a file is only ever removed, by the save or the open that finds
that neither the manifest nor the catalog names it. File ids are never
reused, so no two files that a manifest has named have one name: a name a
manifest has named is the same bytes for as long as the directory has one
store id. (A crash can leave files that no manifest named, which the next
open removes, and their ids are given again; a directory created again from
nothing starts over at the first ids with another store id.) The manifest is
the one name that is reused, and it too is never modified: a save writes the
next one to `MANIFEST.tmp` and renames it over the last, which unnames the
old file and leaves its bytes as they were.

That is what makes a copy cheap and a mapping safe. A hard link to such a
file is a consistent copy of it that nothing the store does afterwards
touches, and a catalog mapped from a directory never has a file modified
under it, which is the condition `map_from` puts on every writer. The
contract is tested: through a long run of changes, merges, saves,
checkpoints with changes between their freeze and their finish, and
reopens, every file a manifest has named is checked after each step to be
as it was, and a name that was removed never to come back. The names are
the store's own; a program that has to handle a catalog's files without
knowing them reads the manifest, or leaves it to `replica::link` and
`replica::sync`.

**Pinning a checkpoint.** `hashtally::replica::link(src, dst)` pins the
catalog the directory `src` holds. It reads the manifest, hard-links every
segment and key file it names into `dst` (made if it is not there) under the
same names, syncs the directory, and writes the manifest last, through a
temporary name and a rename: `dst` holds the whole catalog or none, and
stays that catalog whatever happens to `src`. The files a later merge
replaces are removed from `src` by the store's next save, and stay on disk,
held by the pin, until the pin is removed (`std::fs::remove_dir_all`). A
link costs a system call per file and reads no byte of it, so a catalog of
tens of files and gigabytes is pinned in milliseconds; the manifest is a
copy, not a link. A pin is an ordinary directory: `replica::sync` copies
it out, `CatalogStore::open` takes it over, and `verify::dir` checks it.
The source need not be quiet: a writer that saves between the read of the
manifest and the links removes a file the manifest names, and `link` starts
over from the newer manifest (the `Linked` it returns names the generation
it ended with, and the manifest of `dst` holds the metadata that goes with
it). It never copies in place of a link: where the file system has no hard
links, or `dst` is on another file system than `src`, it fails with the
error of `std::fs::hard_link` (`CrossesDevices`, `Unsupported`,
`PermissionDenied`) and leaves no manifest and no link, and the caller
decides whether to pay for a `replica::sync`.

```rust
use hashtally::{CatalogStore, StorageError, replica};
use std::path::Path;

/// Finish a checkpoint and pin it: the directory `pin` holds the catalog
/// as it froze, for as long as it is kept.
pub fn checkpoint_and_pin(
    store: &mut CatalogStore,
    dir: &Path,
    pin: &Path,
) -> Result<u64, StorageError> {
    let written = store.checkpoint()?.write()?;
    store.finish(written)?;
    // Nothing here needs to know what the files are called.
    let linked = replica::link(dir, pin)?;
    Ok(linked.generation)
}
```

**Checking a directory.** `hashtally::verify::dir(dir)` checks a catalog
directory without opening it, for a directory that arrived from somewhere
(a checkpoint copied from a peer, a restore from an archive) and is about
to be installed. It reads the manifest and every file the manifest names,
checks every checksum and the structure of every run, and checks that the
files agree with each other: each segment holds the hashes, postings and
references its entry declares, the key files hold the ids theirs declare and
agree with the manifest's liveness, and no segment, key or temporary file
of a write that did not finish lies in the directory unnamed. It does not
stop at the first fault: the `Report` lists them all, each a `Fault` that
names the file (`MANIFEST`, `seg-00000003.afs`, or `.` for the directory as
a whole) and what is wrong with it (`FaultKind`: missing, unreadable, the
wrong length, a checksum, an invalid or disagreeing file, an unnamed file, a
leftover), with the manifest it read and how many files and bytes passed. A
file has at most one fault, the first of its checks that fails, and a check
that needs a file that failed is not made. It takes no lock and writes
nothing, so it can run on a directory that a store holds open; run it on one
that no store is saving to, since a writer that removes a file after the
manifest naming it was read makes the report call the file missing. A
directory it calls clean is one that `Catalog::map_dir`,
`MappedDir::map` and `CatalogStore::open` read.

```rust
use hashtally::verify;
use std::path::Path;

/// Check a directory before installing it; the bytes verified, or the first
/// fault and how many more there were.
pub fn check_before_install(dir: &Path) -> Result<u64, String> {
    let report = verify::dir(dir);
    if let Some(fault) = report.faults.first() {
        let more = report.faults.len() - 1;
        return Err(format!("{fault} (and {more} more)"));
    }
    Ok(report.bytes_verified)
}
```

The checks are those of a full `map_dir`, which reads every posting, without
its result: no directory is built and no array kept, so a file is read once
through a mapping the kernel can drop again, and the heap holds about 14
bytes for each distinct hash of the segment being checked (22 with
references coded as gaps) and about 32 for each reference's key. A segment's
checks run on every core (`set_max_threads` caps them). On a generated
directory of one segment, 900 million postings, 16.7 million hashes and
300,000 references, 4.38 GB, on eight vCPUs shared with other work, with the
page cache warm, it took 1.6 s (2.6 GB/s) and 236 MB of heap, where
`map_dir` took 2.2 to 2.6 s and 756 MB; on four threads 2.0 s, on two 2.7 s,
on one 4.0 s (1.1 GB/s). At that rate a 9 GB directory is checked in about
3.5 s. With the cache empty the disk sets the rate, and a disk that reads
at 1 GB/s checks 9 GB in 9 s at best. `examples/verify.rs` runs it on any
directory and prints the rate.

**Reference digests.** To prove that two copies of a catalog hold the same
data (a directory restored from an archive against a follower's, or a
store against the system it was loaded from), compare their reference
digests. A `ReferenceDigest` is the key of a live reference, its version, its
number of rows and a checksum of them; `ReferenceDigests::compute` makes
the digests of every live keyed reference in one pass over the postings,
sorted by key:

```rust
use hashtally::{MappedDir, ReferenceDigests, max_threads};
use std::path::Path;

/// The keys whose references differ between two directories: held by one
/// only, or by both with another version, row count or rows.
pub fn differing(a: &Path, b: &Path) -> Result<Vec<[u8; 16]>, Box<dyn std::error::Error>> {
    let (a, b) = (MappedDir::map(a)?, MappedDir::map(b)?);
    let threads = max_threads();
    let (da, db) = (
        ReferenceDigests::compute(&a.catalog, &a.keys, threads),
        ReferenceDigests::compute(&b.catalog, &b.keys, threads),
    );
    let only_in_a = da.iter().filter(|d| db.get(&d.key) != Some(*d));
    let only_in_b = db.iter().filter(|d| da.get(&d.key).is_none());
    Ok(only_in_a.chain(only_in_b).map(|d| d.key).collect())
}
```

The checksum is the sum, modulo 2^64, of `ReferenceDigest::row_checksum(hash, time)`
over the reference's *distinct* `(hash, time)` rows, and a row's checksum
is XXH64 (seed 0) of its eight bytes: the hash and then the time, each a
little-endian `u32`, which are the bytes of a row in a request body and the
bytes of the `u64` `hash | time << 32`. A sum does not depend on the order
of its terms and a row counts once (a catalog keeps a posting once), so two
catalogs that hold the same rows for a key give the same digest whatever
their segments, merges, reference ids, reference codings or the order the
rows were added in; a row that differs (another hash, another time, one
more or less) changes the checksum, except with probability 2^-64, and a
different version or row count shows in its own field. Nothing of this
crate's is in the definition, so another system can reproduce the checksum
from the same rows. In ClickHouse, over a table of `(hash UInt32, t_anchor UInt32)`
rows per reference (here `landmarks`, with a UUID `ref_key` and an
`index_version`; use your own names), keeping the highest version of
each reference as a load does, the digests are:

```sql
SELECT
    toString(ref_key)  AS key,
    index_version      AS version,
    count()            AS rows,
    sum(xxHash64(bitOr(toUInt64(hash), bitShiftLeft(toUInt64(t_anchor), 32)))) AS checksum
FROM
(
    SELECT DISTINCT ref_key, index_version, hash, t_anchor
    FROM landmarks
    WHERE (ref_key, index_version) IN
        (SELECT ref_key, max(index_version) FROM landmarks GROUP BY ref_key)
)
GROUP BY ref_key, index_version
ORDER BY key
```

The pieces matter. The `DISTINCT` is there because a catalog holds each row of a
reference once and a `ReplacingMergeTree` that has not merged can hold it
twice, and `sum` of a `UInt64` wraps around modulo 2^64 as the crate's sum
does. The hash is of the single `UInt64`, because `xxHash64` of an
integer hashes its bytes as they are in memory (4 for a `UInt32`, 8 for a
`UInt64`) and a list of several arguments is combined in a way that cannot be
reproduced outside ClickHouse. `cityHash64` would not do: of an integer it is
ClickHouse's own `intHash64`, not CityHash. A checksum is a number from 0 to
2^64 − 1 (`toString` of the `UInt64` is its decimal digits; `lower(hex(…))`
drops leading zero bytes). The same checksum in Python is
`sum(xxhash.xxh64_intdigest(struct.pack('<II', h, t)) for h, t in set(rows)) % 2**64`.
A reference that has no rows has a digest of 0 rows and checksum 0, which
ClickHouse, with no rows to hold it, does not list. The query above, run
by ClickHouse 25.8 over the rows of 300 references (a third of them
indexed twice, duplicate rows, hashes up to `u32::MAX`), gave the lines the
crate gave, key, version, rows and checksum, for every one.

`threads` is the most threads the pass may take (at most the hardware's, the
calling thread among them, one for a catalog of fewer than 2^20 postings);
the digests do not depend on it. The pass reads every posting once, in
order, and every page of a mapped catalog's files, the times included; the
sums are 16 bytes for each reference id and thread (at most 256 MiB in
all), and the digests keep 4 more bytes for each live keyed reference and
read each key and version from the `Keys` they borrow. A live reference that
has no key, and a removed key, has no digest. The cost is a posting's
decode, a few multiplications for its row checksum and a read-modify-write
of its reference's sum, which is a cache miss whenever the sums outgrow the
cache. On one segment of 60 million postings, mapped, on a laptop (4 cores,
8 threads, with other jobs running, so the best of several runs): 14 ns a
posting for 20,000 references (320 KB of sums), 0.86 s, and with the
481,316 references of the real catalog (7.7 MB of sums) 45 ns on one thread
(2.7 s), 20 ns on four (1.2 s) and 14 ns on eight (0.82 s). That is about
90 s, 40 s and 27 s for the 2 billion rows of the design size on this
machine; the sort of 481,316 random keys adds 0.25 s.

---

## 14. Working with segments directly

A `Segment` is the immutable unit a catalog is made of, usable on its
own: for an offline batch job that builds once and serves many times, for
ids you assign yourself, or to inspect what the index holds.

```rust
use hashtally::{Catalog, Posting, RefCoding, Segment};

/// Build, inspect, filter and merge segments, then serve one as a catalog.
pub fn segment_tour() -> Catalog {
    let segment = Segment::from_postings(vec![
        Posting::new(7, 0, 10), // hash 7 in reference 0 at frame 10
        Posting::new(7, 1, 3),
        Posting::new(9, 0, 4),
        Posting::new(7, 1, 3), // an exact duplicate: dropped
    ]);
    assert_eq!(segment.len(), 3);
    assert_eq!(segment.hashes(), &[7, 9]);
    assert_eq!(segment.max_reference(), Some(1));

    // A hash's run: (reference, time), grouped by reference, times ascending.
    let run = segment.run(7).expect("hash 7 is indexed");
    assert_eq!(run.iter().collect::<Vec<_>>(), [(0, 10), (1, 3)]);
    assert!(segment.run(8).is_none());

    // Bits in all: the references are packed at the width of the largest,
    // 1 bit for 1, and the times at that of theirs, 4 bits for 10.
    assert_eq!(segment.bits(), (3, 12));
    assert_eq!(segment.time_bits(), 4);
    // Coded as gaps, each run codes its first reference and the gaps after
    // it (hash 7: a 5-bit width, reference 0 in no bits, a 5-bit width and
    // a 1-bit gap; hash 9: a width and reference 0).
    let gaps = segment.to_ref_coding(RefCoding::Gaps);
    assert_eq!(gaps.bits(), (16, 12));
    assert_eq!(gaps.ref_coding(), RefCoding::Gaps);

    // Every posting in (hash, reference, time) order.
    let all: Vec<Posting> = segment.postings().collect();
    assert_eq!(all[0], Posting::new(7, 0, 10));

    // Filter by reference, merge two segments (a posting in both is kept once).
    let without_1 = segment.filter(|reference| reference != 1);
    let merged = Segment::merge(&segment, &without_1, |_| true);
    assert_eq!(merged, segment);

    // Serve a segment whose ids you assigned: ids 0..=1 are live.
    let catalog = Catalog::from_segment(merged);
    assert_eq!(catalog.reference_count(), 2);
    catalog
}
```

With `std`, `merge` and `filter` run on every core once the inputs hold a
million postings, so the `keep` closure must be `Sync` and may be called
from several threads at once.

`Segment` also implements `FromIterator<Posting>`
(`postings.into_iter().collect::<Segment>()`), and a catalog exposes its
segments through `segment_count()`, `segment(i)` (largest first) and
`segments()`.

### Finding the hashes that appear everywhere

```rust
use std::collections::{BTreeMap, BTreeSet};

use hashtally::Catalog;

/// Hashes with more than `max_postings` postings across the catalog's segments.
pub fn common_hashes(catalog: &Catalog, max_postings: usize) -> BTreeSet<u32> {
    let mut postings: BTreeMap<u32, usize> = BTreeMap::new();
    for segment in catalog.segments() {
        for &hash in segment.hashes() {
            let run = segment.run(hash).expect("a key has a run");
            *postings.entry(hash).or_default() += run.len();
        }
    }
    postings
        .into_iter()
        .filter(|&(_, n)| n > max_postings)
        .map(|(hash, _)| hash)
        .collect()
}
```

Then drop them from each clip before building its query
(`rows.retain(|(h, _)| !common.contains(h))`). The walk visits every
distinct hash once per segment: seconds on a catalog of millions of
hashes, so run it offline and keep the set.

---

## 15. Errors

### `SearchError`

Both variants are bounds checked after the totals pass and before any
histogram work. The catalog is never modified and the scratch is left
clean.

| Variant | Cause | What to do |
|---|---|---|
| `TotalsOverflow { reference }` | A live reference's total reached `u32::MAX` | Cap the query's times per hash, lower the fanout, or split the query. Only absurd queries get here (billions of votes). |
| `TooManyVotes { votes, max }` | The survivors would scatter more than `max_votes` votes (8 to 40 bytes each) | Raise the floor (usually the floor is far too low), lower the fanout, or raise `max_votes` if the memory is there |
| `Refused { bytes }` | The check given to `Catalog::search_within` said no to `bytes` | What the check meant by it: try again when other searches have ended, or give up |

`Catalog::search_within` is `Catalog::search` with a check: it asks before the
buffers for its groups and votes grow, with the bytes they would hold in all,
and stops on a no. How much a search takes is known only once its postings are
counted, so a program that runs several at once shares its memory out there,
not before. A search with no survivor does not ask.

```rust
use hashtally::{Candidate, Catalog, Query, Scratch, SearchError, SearchOptions};

/// Search, treating an over-broad query as "no match" rather than a failure.
pub fn search_or_nothing(
    catalog: &Catalog,
    query: &Query,
    options: &SearchOptions,
    scratch: &mut Scratch,
) -> Vec<Candidate> {
    match catalog.search(query, options, scratch) {
        Ok(candidates) => candidates,
        Err(SearchError::TooManyVotes { votes, max }) => {
            eprintln!("query too broad: {votes} votes over the limit of {max}");
            Vec::new()
        }
        Err(SearchError::TotalsOverflow { reference }) => {
            eprintln!("reference {reference} overflowed a vote counter");
            Vec::new()
        }
        // The enum is non-exhaustive: later versions may add bounds.
        Err(other) => {
            eprintln!("search failed: {other}");
            Vec::new()
        }
    }
}
```

### `StorageError` (`std`)

| Variant | Cause |
|---|---|
| `Io(e)` | Reading or writing failed (the error's `source()` is the I/O error) |
| `Truncated` | The input ended before the snapshot did |
| `BadMagic` | Not a snapshot of this kind (a segment snapshot read as a catalog lands here too) |
| `UnsupportedVersion(v)` | Written by a format version this crate does not read |
| `UnsupportedFeature(tag)` | A later version wrote a manifest section this one must understand (or, for a store, cannot keep): upgrade |
| `Checksum` | The data does not hash to the stored checksum |
| `Corrupt(what)` | The header or arrays are inconsistent; `what` names the check |
| `Locked` | Another store holds the directory's lock |
| `Conflict` | Another writer changed the directory under the store: stop the store |
| `SyncFailed(e)` | A sync failed, in this save or an earlier one: open the directory again |
| `IdsExhausted` | Every reference id has been given: the change was not made, and the store is as it was. Build the catalog anew from its source |

`Truncated` to `Corrupt` mean the file is not a usable snapshot or
directory: rebuild it from the source rows, or fall back to the previous
file or a replica. A function that returns `std::io::Result` can use `?`
on a `StorageError`: it converts to an `io::Error` (the error itself for
`Io`, and the variant as the source otherwise).

Before 0.2 this type was called `SnapshotError`, a name kept as a
deprecated alias.

---

## 16. Features, platforms and `no_std`

| Feature | Default | Adds |
|---|---|---|
| `std` | yes | Snapshots (`write_to`, `read_from`, `read_from_trusted`), `std::error::Error` for `StorageError`, sorting the build's buckets, merging, filling directories and checking loads on every core, and `set_max_threads` / `max_threads` to cap those threads |
| `mmap` | no | `Catalog::map_from`, `map_from_trusted` and the same on `Segment` (implies `std`; adds `memmap2`). The mapping call is the feature's one `unsafe` block |
| `simd` | no | AVX2 decoding of packed postings (implies `std`) |

**`simd`.** On x86-64, each pass that reads many packed values asks the
CPU for AVX2 when it starts; if present, it decodes eight values per block
(one byte shuffle and one variable shift) for widths up to 25 bits:
the totals pass, the search for a survivor's group in a short run, and
the check of every run at load. Wider fields, ranges shorter than four
entries, other CPUs and other architectures run the same scalar code as
without the feature, so results never change. Entering the AVX2 code is
the feature's one `unsafe` block; the kernel itself is safe code. On the
real catalog it took 13 % off the summed latency of the clips and a
fifth off `read_from` and over a third off `map_from`.

**`-C target-cpu=native`** gained a further 5 % on a laptop (a vectorised
maximum in the survivor scan, BMI2 shifts in the packed loads) but 9 %
less on an AWS host: measure on yours. The crate sets no target features
itself.

**`no_std + alloc`.** With `default-features = false` the crate needs only
`alloc`: building, changing and searching catalogs, queries and segments
all work; snapshots need `std`.

```toml
[dependencies]
hashtally = { git = "https://github.com/themankindproject/hashtally", tag = "v0.3.0", default-features = false }
```

Segments are shared through `Arc` on targets with atomic pointers and
`Rc` elsewhere, where a catalog is then not `Send`.

**Limits.** A segment holds fewer than 2<sup>40</sup> postings. Ids are
`u32`; once every id below `u32::MAX` is assigned, `Catalog::add` panics
and a `CatalogStore` answers `StorageError::IdsExhausted`. The crate
is tested on 32-bit x86. `Catalog::from_segment` panics on a segment
that holds the id `u32::MAX`, which no catalog assigns.

**Minimum Rust version** 1.93, for the library and the examples.

---

## 17. Running in production

### Huge pages for the heap

On Linux with glibc, start the process with huge pages for the heap:

```bash
GLIBC_TUNABLES=glibc.malloc.hugetlb=1 ./your-service
```

(`Environment=GLIBC_TUNABLES=glibc.malloc.hugetlb=1` in a systemd unit,
`ENV` in a Dockerfile.) On the real catalog this cut search latency by
7–8 %, raised synthetic throughput by 10–11 %, and brought `read_from`
down from 2.0 s to 1.5 s, at the same peak memory. These are figures
from an AWS `m7i-flex.large`; see
[Allocators and huge pages](PERFORMANCE.md#allocators-and-huge-pages).
The tunable needs transparent huge pages set to `madvise` (Ubuntu's
default) or `always` in `/sys/kernel/mm/transparent_hugepage/enabled`,
and it does nothing on `never` or outside glibc. It belongs to the
program, not to the crate: the crate allocates through the global
allocator and sets none.

Prefer the tunable to swapping the allocator. mimalloc gave the same
search gain, all of it from the huge pages it requests itself. It also
loaded more slowly and peaked 21–58 % higher in memory, because it
copies an array that grows where glibc remaps its pages.

### A checklist

- **Build with `simd`** on x86-64 hosts (`features = ["mmap", "simd"]`).
- **One `Scratch` per worker thread**, created once; as many search
  threads as hardware threads. If a compaction or a load shares the host
  with them, cap the threads it takes with `set_max_threads`
  ([section 11](#the-threads-a-build-merge-or-load-takes)).
- **Warm a mapped directory** with `warm_references()` after a trusted
  open, before the first query, so the first searches do not wait on the
  disk ([section 13](#a-catalog-in-a-directory)).
- **Load with `map_from`** for fast restarts and shared pages across
  processes; `read_from` for a catalog that changes heavily. Once a
  snapshot has passed a full load, `map_from_trusted` maps it again
  without reading a posting, in about half the instructions
  ([section 13](#trusted-loads)).
- **Write snapshots atomically** (temporary file, sync, rename) and
  compact first.
- **Keep the id table** (id to recording) next to the snapshot, written in
  the same step, or let a `CatalogStore` keep your keys (`upsert`).
- **Change on a copy and swap** ([section 11](#11-threads-and-serving));
  one writer.
- **Save the source's position with each save** of a `CatalogStore`
  (`set_metadata`), and replay from it after `open`; after a `save`
  that failed to sync, drop the store and open the directory again
  ([section 13](#a-catalog-in-a-directory)).
- **Compact the deltas** when `segment_count()` passes about 10, and
  everything after large removals.
- **Bound the work**: a proportional floor (`vote_floor`), `Some(64)` times
  per hash and fanout, `max_votes` sized to the memory you can spend per
  search, or `search_within` where all of them share one amount.
- **Watch** `stats()` (the counters and each segment's size in one
  call: `posting_count`, `live_count`, `heap_bytes`, the segments) and
  search latency percentiles.
- **Measure on your hardware** with `examples/bench.rs` and
  `examples/lifecycle.rs` ([PERFORMANCE.md](PERFORMANCE.md#reproducing)).

### Sizing

Memory is about 3.5 bytes per posting on the real catalog, plus about 31
bytes per distinct hash, plus 4 bytes and a bit per id per search thread. Estimate
postings from your fingerprinter's density: audiofp's Wang gives about
300 hashes per second of music at its defaults, so a 3-minute track is
about 54,000 postings and 100,000 such tracks about 5.4 G postings, or
17 GiB. The real catalog averages 4,150 postings per reference (499 M
over 120,329) and holds them in 1.70 GiB. Searches are bound by memory
latency: more memory channels and cores scale throughput, and the target
is a host whose catalog fits in RAM with room for the page cache (for
`map_from`). Past one host, shard by reference and serve replicas from
the segment files ([SCALING.md](SCALING.md)).

---

## 18. Troubleshooting

| Symptom | Likely cause | What to try |
|---|---|---|
| No candidates for a clip that should match | Different fingerprinter settings or sample rate on the two sides; times in different units; floor too high for the clip length | Fingerprint both with the same config at the same rate; check `query.len()` and a candidate's `total_votes` with a floor of 1 |
| Many weak candidates | Floor too low | `vote_floor(rows, 16, 0.02)` or higher; calibrate on labelled clips |
| The right reference, wrong Δ | Times not in frames, or a time origin that differs per row | Index the fingerprinter's frame indices as they are |
| Votes smeared over neighbouring Δ | A slight speed difference | `near_bins` ([section 8](#scoring-extras)), `search_with` with a window ([section 9](#9-your-own-scoring-search_with)), a larger `offset_tolerance` |
| Slow searches | Hashes that appear everywhere; many segments; a floor so low that chance matches get histograms; no huge pages | Drop common hashes ([section 14](#14-working-with-segments-directly)); `compact_deltas`; raise the floor; `GLIBC_TUNABLES=glibc.malloc.hugetlb=1`; the `simd` feature |
| `TooManyVotes` | Floor far too low, or a query full of common hashes | Raise the floor; drop common hashes; lower the fanout |
| Memory above the estimate | Removed references not yet compacted; one long reference widening a segment's times; a scratch kept large by one huge query | `compact`; split long recordings into chunks; `Scratch::shrink_to_fit` |
| `StorageError::Checksum` or `Corrupt` | A partial copy or a file changed in place | Write snapshots atomically; rebuild from rows |
| `StorageError::BadMagic` | A segment snapshot read as a catalog or the reverse, or not a snapshot | Use the matching `read_from` |
| A mapped catalog crashes or reads garbage | The file was modified or truncated while mapped | Never write to a mapped snapshot; write a new file and rename it |
