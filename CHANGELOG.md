# Changelog

All notable changes to this crate are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the crate
follows [Semantic Versioning](https://semver.org/).

## [Unreleased]

Snapshots and catalog directories stay readable both ways between this
version and 0.1.x: the one addition is a word that earlier versions write
as zero and ignore.

### Fixed

- A catalog loaded from a snapshot or a directory calls for the
  compactions the catalog saved would. A load took every segment with a
  removed reference in its range to hold that reference's postings, and
  counted every such removal against the largest segment. After a full
  compaction, that called for another full compaction at every restart.
  The catalog snapshot's reserved header word now records the largest
  segment's state, and each manifest entry's reserved word that segment's.
  A zero word, as earlier versions write, is read as before.

- `replica::sync` copies segment files that are read-only at the source.
  A copy took the source's permissions, could not be opened to sync it,
  and the sync failed with `PermissionDenied`.
- `replica::sync` and a store's first save sync the directory's parent,
  so a crash cannot lose a directory just created along with its catalog.
- Opening a catalog directory keeps the file of a segment without
  postings that its manifest names. Opening removed it while the manifest
  on disk still named it, and the next open failed on the missing file.
- A segment that a compaction leaves records the range of the references
  it holds, not the range of the segments merged into it. The wider range
  showed in `SegmentStats::references`, and a removal inside it of a
  reference held elsewhere marked the segment as holding removed postings.
- `CompactionPolicy { deltas: 0, .. }` allows one delta, as `1` does.
  `compaction_due` asked for a delta compaction even when the only delta
  had nothing to drop. That compaction changes nothing, so the policy
  asked for it again after every one.
- `Catalog::from_segment` refuses a segment that holds the id
  `u32::MAX` with the panic its documentation describes, before it
  allocates an id space one past it.
- A save whose manifest generation would pass `u64::MAX` is an error
  rather than a wrap, and `Manifest::posting_count` saturates.
- On 32-bit targets, a packed array whose bit count wraps `usize` panics
  rather than writing a short array; the cut points of a parallel
  directory scan and the piece size of a parallel sort no longer overflow.
- `examples/serve.rs` defaults to the policy `0.05:8`, the library's
  default and the one its documentation describes.

### Changed

- A merge appends runs of one hash whose references follow one another,
  each run's above those of the run before it, as a delta's new ids do.
  Packed references are copied as they are, not decoded into a union and
  coded again. An in-memory compaction of six segments (60.9 M postings)
  takes 22.6 % fewer instructions on one thread, and 12 % less time on one
  thread and 10 % less on eight (medians, alternating rounds).
- `Catalog::add` sorts a reference's rows with a radix sort, and packed
  arrays are appended in place: 600 single additions take 5.2 % fewer
  instructions.
- Searches take 0.5 to 2.4 % fewer instructions. The directory lookup is
  compiled on its own, a query none of whose hashes the catalog holds
  returns before the counters are sized, and a capped fanout decodes runs
  with the vector kernels.
- A search on several threads counts one share into the caller's own
  counters: one set of counters fewer (four bytes per reference id), and
  the workers' marks are read eight blocks at a time.
- The vote buffer grows by doubling up to `max_votes` and is not copied
  when it grows: its contents are dead by then.
- `read_from` reserves the slack of a packed array with its last block,
  so the largest array is not copied again at its end, and a packed array
  read from bytes no longer keeps twice its size reserved.
- `CatalogStoreBuilder` reserves its chunk once the rows reach an eighth
  of it, not at the first row, and a merge written to a file sizes its
  per-key arrays for its largest piece.
- `CatalogBuilder` and `CatalogStoreBuilder` print counts in `Debug`,
  not every row they hold.
- Packed references keep no per-run bit offsets while a segment is
  loaded, built or merged: a run's offset is its first posting times the
  width. A load holds 8 bytes less per key, and a merge's walk over a
  source 8 bytes less per key, and as much again while it sorts. On the
  synthetic catalog of 60 M postings, a load peaks 27 MB lower (634
  against 661 MB) and an in-memory compaction 81 MB lower (884 against
  973 MB) at the same speed.

## [0.1.1] - 2026-11-28

Additions for running replicas and exporting metrics. The file formats
are unchanged: 0.1.0 and 0.1.1 read and write the same directories.

### Added

- `Catalog::stats`, with `CatalogStats` and `SegmentStats`: the
  catalog's counters and each segment's postings, keys, heap bytes,
  reference coding and reference range, in one call.
- `Manifest` and `ManifestEntry` (`mmap`): `Manifest::read(dir)` and
  `Manifest::from_bytes` read a catalog directory's manifest, with every
  check of a load, and give its generation, id space, liveness, reference
  coding and segment files without mapping a segment.
- `replica::sync(src, dst)` (`mmap`): brings a directory up to another
  catalog directory, copying the segment files it lacks, checking each
  fully before it takes its name, and writing the manifest last. A file
  already present is kept only when its length and footer checksums match,
  so a source created again from nothing is copied again rather than mixed
  in. `replica::prune(dir)` removes the files a directory's manifest no
  longer names. Both hold the directory's lock.
- Fuzzing of the manifest reader and of `replica::sync` on damaged
  directories.

## [0.1.0] - 2026-11-25

First release: the engine of the *hashtally* design notes as a library.

### Added

- `Segment`: postings sorted by `(hash, reference, time)` in flat
  arrays, times bit-packed, an open-addressing directory from hash to run
  that also records each run's multiplicity; build from rows, look up,
  iterate, `merge`, `filter`.
- `RefCoding`: references packed at the width of the largest id (the
  default) or coded as the gaps inside each run (12 % smaller, 7–48 %
  slower to search), chosen per catalog or per segment; segments of both
  codings search and merge together.
- `Catalog` and `CatalogBuilder`: dense reference ids, bulk build with one
  sort, `add` and `add_many` into geometrically merged delta segments,
  `remove` by tombstone, `compact_deltas` and `compact`; merges of a
  million postings or more run on every core, and a clone shares its
  segments.
- `Catalog::compaction_due` and `CompactionPolicy`: when a compaction pays
  for itself, by the share of postings the deltas hold, the removals from
  the largest segment, and the number of deltas.
- `Query::from_pairs`, `Catalog::search` (the exact two-pass search:
  totals with a fanout cap, vote floor, histogram, best bin and noise
  statistics), `Catalog::search_with` for callers with their own scoring,
  `vote_floor`, and `SearchOptions::threads` to split one large search
  between threads. `SearchError` reports a totals overflow and the
  `max_votes` bound before any histogram work.
- `std` feature: checksummed snapshot files (format version 1) with
  `write_to`, `read_from` and `read_from_trusted`, references and times
  stored as in memory; `set_max_threads` caps the threads a sort, merge,
  directory fill or load takes.
- `mmap` feature: `map_from` and `map_from_trusted` leave the postings in
  the file's pages; `CatalogStore` keeps a catalog in a directory of
  immutable segment files and a manifest, with merges written straight to
  files, crash-safe `save`, a single-writer lock and a bounded-memory
  `CatalogStore::builder`; `Catalog::map_dir` and `warm_references` serve
  it read-only.
- `simd` feature: AVX2 decoding of packed values, picked at run time on
  x86-64 and a no-op elsewhere.
- `no_std + alloc` core with no `unsafe` code by default (`mmap` and
  `simd` bring one block each); `libm` is the only dependency. Minimum
  Rust version 1.89.
- Examples (`quickstart`, `bench`, `lifecycle`, `serve`, `replay`,
  `profile`, `audiofp`) and documentation: the README, `docs/USAGE.md`,
  `docs/PERFORMANCE.md` and `docs/SCALING.md`.

On an AWS `m7i-flex.large` (two hardware threads) with the 499 M-posting
catalog of the design notes (120,329 references) and its 104 real clips,
`simd` build, references packed: 1.94 GiB in memory (1.70 GiB coded as
gaps), a search takes 0.65 ms at the median and 4.5 ms at p95 on one
thread, two threads answer 779 searches per second, and the snapshot
loads in 2.0 s (`read_from`) or 0.9 s (`map_from`). Candidates are
identical to the design notes' prototype on all 104 clips.
