# Changelog

All notable changes to this crate are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the crate
follows [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Fixed

- The crate builds again on targets without atomic pointers (`thumbv6m` and the
  like), where it did not since 0.4.0.

## [0.4.0] - 2027-01-01

### Added

- `Catalog::search_within(query, options, scratch, allow)`: a search that
  asks `allow` before its histogram takes memory, with the bytes the buffers
  would come to hold, and returns the new `SearchError::Refused { bytes }` on
  a no. For a program that shares its memory between searches, where
  `max_votes` bounds one, or that wants to give a search up part-way.
  `Catalog::search` is the same search with every answer yes.
- `StorageError::IdsExhausted`: a `CatalogStore` (`add`, `add_many`,
  `upsert`, `remove_key`) and its builder answer it once all 2^32 - 1
  reference ids are given, and are left as they were. They panicked.
  `Catalog::add` and `Catalog::add_many`, which return no error, still do.

### Changed

- A `Scratch` that searches a growing catalog no longer writes its counters
  for every new id: it takes fresh zeroed memory, a quarter more than it
  needs, where it lengthened its buffers and so touched every new page. Next
  to a catalog that went from 100,000 ids to 30 million with no more live
  references, a scratch came to hold 31 MB resident where it held 160 MB, and
  to 60 million, nothing measurable where it held 304 MB. A search that does
  not outgrow its scratch takes the same time.

- A search that leaves its totals pass out no longer holds the groups of all
  its survivors before it checks `max_votes`: it holds those of `max_votes`
  votes at most. A million hashes at floors of 2 on the real catalog (499
  million postings) passed 4 GB before they were refused, and are refused at
  2.1 GB now. The error is the same.

- With the `simd` feature on a CPU with AVX2, the totals pass and the
  directory lookups of a search are faster, and so are strict searches,
  which are all totals pass. The totals pass decodes the references of the
  runs that vote once each (nearly all of them) into a buffer of 512 and
  counts the buffer in a loop of its own, four counters an iteration, where
  counting straight from a vector block's lanes reloaded the counters'
  address and length from the stack for every reference (14.0 instructions
  a posting down to 9.4). The runs ahead are asked for with prefetch
  instructions, the first four lines of the run six places on, in place of a
  burst of loads of every line of sixteen runs, the lookups ask for the
  directory slots of the hash 32 places on the same way (two slots each, for
  a slot may straddle a line), and so does the histogram pass's search for a
  survivor in each run. The runs ahead are asked for as far as each run
  reaches, at most twelve lines, and the lookups 16 hashes ahead: a fixed
  four lines suited the short runs of a small catalog but not the long
  runs of a large one. Candidates are identical, on one thread and on any
  number, packed or gap-coded; the pass without `simd`, or on a CPU
  without AVX2, is the code it was. On an AWS `m8id.2xlarge` (Xeon
  6975P-C), the real catalog (499 million postings, 104 real clips; strict
  is `vote_floor(rows, 16, 0.02)` and a fanout of 64) and the same grown to
  2 billion postings, one thread, the builds run alternately: a strict
  search of the clips took 0.82 of the time at 0.5 B and 0.93 at 2 B, a
  loose one 0.92 and 0.97; eight threads at 2 B searched 8 % more strict
  clips a second and 2 % more loose ones. Memory is as it
  was: the buffer is 2 KB of a search thread's stack and nothing on the heap
  (`Scratch::heap_bytes` is unchanged). Measurements and what was tried and
  left out are in docs/PERFORMANCE.md.
- The minimum Rust version is 1.93 (was 1.89): the AVX2 decoder's
  prefetch calls `_mm_prefetch`, a safe function from 1.93 on, so the
  `simd` feature keeps its single `unsafe` block.

### Fixed

- A save or a checkpoint of a `CatalogStore` no longer removes the segment
  file of a merge taken with `take_merge` that is still running, or that has
  run and is not installed yet. The merge failed with a file that was not
  found, or `install_merge` answered `Ok(true)` and every save after it
  failed with `StorageError::SyncFailed`. Only merges that go to a file were
  affected (of 67 million postings or more, unless `set_spill_postings` says
  otherwise), in a store with a merge limit (`set_merge_limit`).

## [0.3.0] - 2026-12-14

Not on crates.io: the crate was deleted from crates.io on 2026-12-14 and
`Cargo.toml` says `publish = false`. Depend on a release tag of the
repository (README, Installation); 0.1.0 to 0.2.0 stay tagged.

### Added

- `CatalogStoreBuilder::upsert(key, version, rows)`: the bulk builder takes
  references under the caller's key and version, with the semantics of
  `CatalogStore::upsert` and its answer (`Upsert::Added`, `Replaced` or
  `Ignored`; the rows of an ignored call are not read). A catalog built from
  the same calls has the same ids, keys, versions, liveness and search
  results as a store that was given them one by one, which a test holds it
  to at four chunk sizes and thread counts, as built, saved, opened and
  compacted. `finish` saves the keys in key files, so the directory opens
  as a keyed store; a reference an upsert replaced leaves its rows in the
  segment, removed, until a compaction, as it does in a store, and the
  segment is marked as holding removed references so that the compaction
  finds them. The builder keeps the keys in memory, 107 bytes a key
  (`Keys::heap_bytes`; a million keys took 107 MB, four million 428 MB and
  1.3 s of upserts); the rows are still bounded by the chunk. A build that
  never calls `upsert` is unchanged.

- `verify::dir`: checks a catalog directory without opening it, for one
  that is about to be installed (a checkpoint copied from a peer, a restore
  from an archive). It reads the manifest and every file it names, checks
  every checksum and the structure of every run, that each file is the one
  its manifest entry describes, that the key files agree with the manifest's
  liveness, and that no segment, key or temporary file lies unnamed in the
  directory, and returns a `Report` of every fault, not the first: each
  `Fault` names the file and a `FaultKind` says what is wrong, beside the
  manifest it read and the files and bytes that passed. It takes no lock and
  changes nothing. The checks are those of a full `Catalog::map_dir`, which
  a directory it calls clean passes, without building the segment's
  directory or keeping its arrays: on a 4.38 GB segment of 900 million
  postings it took 1.6 s (2.6 GB/s) and 236 MB of heap on eight shared vCPUs
  with the page cache warm, where `map_dir` took 2.2 to 2.6 s and 756 MB.
  `examples/verify.rs` runs it on a directory and prints the rate.
- `replica::link` and `Linked`: pins the catalog of a directory by
  hard-linking its segment and key files into another, with the manifest
  written last, so that a program that pins a finished checkpoint (and
  copies it out, or installs it) never needs to know a file's name. A link
  costs a system call and reads no byte; the pin stays the catalog it was
  when the source's store merges, saves and removes the files it replaced.
  It starts over from a newer manifest when the source saves meanwhile,
  replaces nothing in the destination, and never falls back to a copy: where
  there are no hard links, or the two directories are on different file
  systems, it fails with the error of `std::fs::hard_link` and leaves
  nothing behind, and `replica::sync` is the copy.
- The contract that segment and key files never change once they have their
  names is written down (`CatalogStore`, USAGE.md) and tested: through a
  long run of changes, merges, saves, checkpoints and reopens, no file a
  manifest has named changes, and a name that was removed never returns.
- Scoring extras, each an opt-in field of `SearchOptions` and off by
  default. `near_bins: Option<u32>` reports in `Candidate::near_votes` the
  votes in the bins within `±near_bins` of the best Δ, the best bin
  included (`Some(1)` is the three bins around it). `second_peak: bool`
  reports in `Candidate::second_peak` the bin with the most votes among
  those more than `offset_tolerance` from the best Δ, ties to the smaller Δ.
  `top_k: Option<usize>` makes `Catalog::search` return only the `top_k`
  candidates with the most votes in their best bin, most first, ties to
  the smaller reference, and reduce to a candidate only the survivors that
  make the cut; `search_with` still hands out every survivor. They are
  worked out for survivors only, from their bins. With all three off the
  candidates are those of the release before field for field and bit for
  bit, which a differential run checked on 1,440 random searches and 36 of
  a catalog of 15 million postings, and the model of `tests/model.rs`
  checks each extra against a scan of all the bins. A `Candidate` is now
  104 bytes where it was 64 and a `SearchOptions` 80 where it was 56.
  `Candidate::from_bins` takes the three from its options, as it takes the
  tolerance. On a synthetic catalog of 60 million postings with 8,300
  survivors a search, one thread, the best of 30 runs of each query: with
  the options off the search took the same time as before (-0.9 to +0.5 %
  over three runs), `near_bins = Some(1)` with `second_peak` added 0.5 to
  0.9 %, and `top_k = Some(10)` ran 4.4 to 4.9 % faster than the full
  list. Reducing one survivor to a candidate took, with both extras on,
  about 10 ns more over 8 bins, 12 over 30 and 35 over 100.
- `CatalogStore::checkpoint`, `Checkpoint::write` and
  `CatalogStore::finish`: `save` taken apart, for a writer that cannot stop
  while it writes. `checkpoint` freezes the catalog in the time of a
  clone, `write` writes the segment and key files and the manifest on any
  thread with no borrow of the store, and `finish` renames the manifest into
  place. The manifest is the catalog as it froze, metadata included; changes
  made in between are in the next one. A store has one checkpoint in flight,
  and `StorageError::CheckpointInFlight` refuses a second. `save` is the
  three in a row. `finish_deferred` leaves the unlinking of replaced files
  and the freeing of the heap segments it wrote to a `Leftovers`, for
  another thread to clear. `examples/checkpoint.rs` measures the steps.
- `ReferenceDigests::compute` and `ReferenceDigest`: a summary of every live
  keyed reference (its key, version, row count and a checksum of its rows)
  in one pass over the catalog's postings, sorted by key, to prove that two
  copies of a catalog hold the same data: a directory restored from an
  archive against a follower's, or a store against the system it was loaded
  from. The checksum is the sum, modulo 2^64, of `ReferenceDigest::row_checksum`
  over the reference's distinct `(hash, time)` rows, and a row's checksum is
  XXH64 (seed 0) of its eight bytes, the hash and the time as little-endian
  `u32`s. A sum does not depend on order and a row counts once, so two
  catalogs with the same rows for a key give the same digest whatever their
  segments, merges, reference ids, codings or the order the rows came in,
  and a row that differs changes it (a different hash, time, or one row more
  or less, in 150 random changes of the tests, each caught). Another system
  reproduces the checksum from the same rows: ClickHouse's `xxHash64` of the
  row as a `UInt64`, summed with `sum`, which ClickHouse 25.8 gave the
  crate's digests for 300 references (some indexed twice, with duplicate
  rows) line for line; USAGE.md writes the query out. The pass takes up to
  `threads` threads that each sum 16 bytes per reference id (at most 256 MiB
  in all) and the digests keep 4 bytes per live keyed reference more; the
  digests do not depend on the number of threads. On one segment of 60
  million postings, mapped, on a laptop with other jobs running (best of
  several runs): 14 ns a posting with 20,000 references and 45 ns on one
  thread, 20 on four and 14 on eight with the 481,316 references of the real
  catalog, where the sums outgrow the cache: about 90 s, 40 s and 27 s for
  2 billion postings on that machine. Against the pass that counts a
  reference's rows (the first `GET /v1/refs/{key}` of the server), read in
  the same process on 10 million postings of 20,000 references, one thread
  took 1.6 times as long (160 ms against 124 ms, medians of 7 runs) and four
  threads half as long (63 ms).

### Changed

- A search with a best-bin floor whose runs hold 12 postings or more per
  live reference, and whose total floor is at or below the best-bin floor,
  leaves out the totals pass and the survivor scan: every live reference
  goes to the best-bin filter, and the exact totals of those it lets
  through are counted from their postings in the histogram pass, where
  `max_votes` is checked. So many postings bring nearly every reference to
  the total floor (the slowest tenth of the real loose clips kept 90 to 98 %
  of the references), and a reference with a bin at the best-bin floor
  reaches it anyway, so the candidates and their totals are the same; a
  search in which a total could overflow keeps the pass, so its error is the
  same too. Which survivors without a bin at the floor get binned can
  differ, and with them whether `max_votes` refuses a search near it (still
  the same on every thread count). On the real catalog (499 million
  postings, 120,329 references; loose searches with a total and a best-bin
  floor of 16, each clip searched with the pass and without it in turn, on
  an idle machine) the slowest tenth of 104 platform clips searched 21 %
  faster on one thread and 20 % on four, and all 104 clips 15 % and 11 %;
  the 60 matching queries 17 % and 14 %. Against the code before, the loose
  clips run 11 % fewer instructions in all, the strict ones the same number
  (−0.04 %), and every clip finds the same candidates on one thread and on
  four. Below
  10 postings per reference the pass pays for itself, which is why it stays
  there: the smallest clips searched up to six times slower without it.

- The best-bin pass runs on up to `SearchOptions::threads` threads when
  it reads and casts enough (a quarter of a million postings and votes a
  thread). The references are cut into blocks (at most 256), each block
  that holds survivors has counters of its own, sized by its survivors'
  votes, and each thread takes neighbouring blocks that cast about the
  same votes and reads only the postings of their references (a packed
  run is halved to find them, a run coded as gaps is read by the blocks
  that can hold them), so the pass shares nothing between threads. A bin
  shares a counter only with bins of its own block, so the survivors the
  pass lets through, which `max_votes` counts, are the same on one thread
  and on any number: a search near `max_votes` is refused or not alike at
  every thread count, with the same error. A vote that finds its counter
  one short of the floor flags its survivor and no longer writes the
  counter, which saves the saturating add. On a synthetic catalog of 60
  million postings (200,000 references, loose searches with a total and a
  best-bin floor of 16, the old and the new code searching each query in
  turn, the best of 30 runs of each query), the two ran within a percent or
  two of each other with `simd` (the new code 1.8 % faster to 0.6 % slower
  over three runs, on one thread and on four), and the new code ran 1.2 to
  1.4 % slower on one thread without `simd`. A block's counters are a power
  of two, as the whole table's were, so the table holds about as many
  counters as before.

## [0.2.0] - 2026-12-10

### Added

- `SearchOptions::min_best_votes`: a floor on the best bin. A search
  leaves out the survivors none of whose bins reaches it, and finds them
  without binning them where that pays: one more read of the runs counts
  each survivor's votes into one-byte counters by a hash of reference and
  Δ, every vote of one bin into the same counter, and only the survivors
  that bring a counter to the floor are binned. On the real clips at a
  total floor of 16, a floor of 16 here made searches 2 to 3 times faster.
  Default 0, which changes nothing.

### Changed

- A search with a best-bin floor on a catalog mapped without its pages
  faulted in (`Catalog::map_dir`, `map_dir_trusted`, the store's maps)
  asks the kernel for the times of every run it matches as soon as it has
  found them, so the disk reads them in parallel during the totals pass.
  On a 13.8 GB catalog of 4 billion postings held to 10 GB of memory,
  loose-tier searches went from 2.0 a second to 22.7 (24.1 in memory).
- The totals pass counts in one byte per reference instead of four: a
  total past 255 carries into a 32-bit array that only those references
  touch, and the survivor scan reads those totals whole, so results,
  totals and errors are as before. The counters a posting adds to now
  stay in a core's cache past a million references: on a catalog of
  four billion postings and 962,632 references a strict search ran 45 %
  faster (38 % on eight threads), and 7 % on the real catalog of 120,329.

- `CatalogStore::set_metadata` and `metadata`: bytes of the caller's,
  typically the position in its source of truth that the catalog has
  caught up to, saved in the same manifest as the catalog and so in the
  same atomic step. After a crash, `CatalogStore::open` gives back the
  catalog of the last save that returned with the metadata saved with
  it. `CatalogStoreBuilder::metadata` does the same for a bulk build,
  and readers find them in `Manifest::metadata`.
- A store id: 128 random bits drawn when a store is created and kept in
  every manifest (`CatalogStore::store_id`, `Manifest::store_id`,
  `Synced::store_id`). A directory created again from nothing has a new
  one, so `(store_id, generation)` names one save of one catalog.
- Keys of the caller's: `CatalogStore::upsert(key, version, rows)`
  gives a reference a 16-byte key (a UUID or an integer id) and the
  version of the change, and `remove_key(key, version)` removes it. A
  change of a version the key already has, or an older one, is ignored
  (`Upsert::Ignored`), so a change delivered twice or late leaves the
  catalog as it was, and a reference re-indexed at a newer version
  replaces the old one. `Keys` (`CatalogStore::keys`) turns a candidate's
  reference id into the caller's key. The keys are saved with the catalog
  in append-only key files that the manifest names, so a save writes only
  the keys of the references added since the last one.
- `MappedDir::map` and `map_trusted`: the catalog of a directory with
  the manifest it was mapped from and the keys saved with it, so a reader
  knows the generation, store id, metadata and keys of the very catalog
  it mapped.
- `CatalogStore::generation` and `Manifest::format_version`.
- `CatalogStore::save` returns a `Saved`: the generation of the manifest
  it wrote and the files and bytes it added to the catalog on disk.
- `StorageError::Locked`, `Conflict` and `SyncFailed`, so that a writer
  can tell the errors it must answer differently from an I/O error:
  another store has the directory (wait), another writer changed it under
  the store (stop), or a sync failed (open the directory again). They
  were `io::Error`s of the kinds `WouldBlock`, `Other` or
  `AlreadyExists`, and `Other`.
- `StorageError::UnsupportedFeature`: a manifest of a later version holds
  a section that this one must understand to read it, or to keep it in
  the manifests a store saves.
- `From<StorageError> for std::io::Error`, so a function that returns
  `std::io::Result` can still use `?` on the calls of a store.
- `replica::sync` and `prune` copy and keep the key files a manifest
  names, checked in full as they land, and `sync` checks a new manifest
  against them as a load does before it writes it.

### Changed

- `SnapshotError` is renamed `StorageError`, as it is about catalog
  directories and stores as much as snapshots; `SnapshotError` stays as a
  deprecated alias. Its messages no longer say "snapshot" ("the file ends
  early" for `Truncated`).
- Every method of `CatalogStore` and `CatalogStoreBuilder` returns
  `StorageError`: `add`, `add_many`, `upsert`, `remove_key`,
  `compact_deltas`, `compact`, `save`, and the builder's `add` and
  `finish` returned `io::Error`.
- The distinct hashes of a segment are `Segment::hashes` and
  `Segment::hash_count`, as on `Query`, so that "key" names only the
  caller's keys: `Segment::keys`, `Segment::key_count` and
  `ManifestEntry::key_count` are deprecated aliases, and
  `SegmentStats::key_count` is now `hash_count`.
- Catalog directories are saved with manifest format 2, which adds the
  store id and sections: the metadata and the key files go in sections,
  and a later version can add sections without a new format. A section
  says whether a version that does not know it may read the directory
  anyway and whether a store may keep it in the manifests it saves;
  when neither holds, the version refuses with the new
  `SnapshotError::UnsupportedFeature` rather than reading the directory
  wrong. Directories of format 1 open as before, and a store's first save
  rewrites the manifest in format 2.
  **hashtally 0.1 cannot read format 2**: upgrade the processes that read
  a directory, and its replicas, before its writer. Snapshots and segment
  files are written as before.

### Fixed

- A `CatalogStore` whose sync of a file a merge wrote, or of the
  directory, failed refuses every later save. The next save used to sync
  the same file again, and on Linux a sync after a failed one can succeed
  with the data lost, so a manifest could name a file that never reached
  the disk. Open the directory again to go on from the last save that
  returned.

## [0.1.3] - 2026-12-08

A fix to reading catalog directories on Windows while a writer saves.
Snapshots and catalog directories are read and written as before, and the
public API is unchanged.

### Fixed

- On Windows, `Catalog::map_dir`, `map_dir_trusted`, `CatalogStore::open`
  and `replica::sync` could fail with "access denied" when a writer saved
  while they read the directory. A segment file the writer removes keeps
  its name while another catalog still maps it, and Windows refuses to
  open it rather than reporting it missing, so the read gave up instead
  of starting over from the newer manifest. Such a file is now taken as
  gone, as a missing one is. A file that still cannot be opened once the
  reads that start over are spent gives its own error, not `NotFound`.

## [0.1.2] - 2026-12-05

Less work and memory in searches, fixes to catalog directories, and less
waiting for the disk between saves. Snapshots and catalog directories are
read and written as before.

### Fixed

- `CatalogStore` removes the file of a merge once a later merge has
  replaced it, unless the manifest on disk names it. Such a file stayed
  until the next save or open, so a long run of changes between two saves
  could keep several copies of the largest segments on disk.
- `CatalogStoreBuilder` goes no further after an `add` that failed to
  write its chunk: `add` and `finish` return an error. The rows of that
  chunk were gone, and `finish` returned a store without them.
- A store's first save, a bulk build and `replica::sync` sync the entry
  of every directory made for the catalog, not only of the last: a crash
  could lose a directory made above it, with the catalog inside.
- `CatalogStore::open`, `open_trusted` and `replica::prune` leave a
  directory that holds neither a manifest nor a lock file as it was. They
  failed, as they should, but left a `LOCK` file behind.

### Changed

- A merge written to a file is no longer synced as it is written:
  `CatalogStore::save` syncs the files of the merges since the last save
  before the manifest names them. A file merged again before a save never
  waits for the disk, and no addition does.
- A merge written to a file asks whether its file name is free before it
  writes, not after: a store that finds another writer's file there fails
  at once rather than after merging the catalog.
- `replica::sync` looks at the length of a source file before copying it,
  and `sync` and `prune` read a manifest without building its liveness
  table, a byte per id that neither uses.
- A merge on several threads reserves the room of references coded as gaps
  by the largest reference, not at 33 bits a posting: 22 bits for a
  catalog of a million references. Pages a merge does not fill were never
  taken, but where memory is committed as it is reserved a merge is
  charged a third less.
- A search's histogram holds 8 bytes per vote instead of 16: a vote keeps
  its Δ modulo 2³² beside its query time, which is the whole Δ while no
  time of the search reaches 2³¹, and the votes of a search with such a
  time are sorted by the Δ the two give back. The default `max_votes`
  bounds the votes at about 0.5 GiB instead of 1 (2.5 GiB instead of 3
  with the groups).
- Searches take 4.5 to 6.9 % fewer instructions, candidates identical. A
  search locates the bytes of each segment's arrays once, not at every
  read, which a mapped catalog paid for in every loop; a whole block of
  counters is cleared in place, not through a call to `memset`; and a
  hash at one query time writes its votes without a loop over the query
  times. On mapped snapshots of 60 M postings, 120 searches take 5.9 %
  fewer instructions at 133 postings per hash and 6.9 % fewer at 17, and
  4.5 % and 5.0 % fewer with a floor of one vote, where the histogram is
  most of the work.

## [0.1.1] - 2026-12-02

Additions for running replicas and exporting metrics, fixes to compaction
and directories, and less work and memory in merges, additions and
searches. 0.1.0 and 0.1.1 read each other's snapshots and catalog
directories: the one addition is a word that 0.1.0 writes as zero and
ignores.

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

### Fixed

- A catalog loaded from a snapshot or a directory calls for the
  compactions the catalog saved would. A load took every segment with a
  removed reference in its range to hold that reference's postings, and
  counted every such removal against the largest segment. After a full
  compaction, that called for another full compaction at every restart.
  The catalog snapshot's reserved header word now records the largest
  segment's state, and each manifest entry's reserved word that segment's.
  A zero word, as 0.1.0 writes, is read as before.
- A store's first save syncs the directory's parent, so a crash cannot
  lose a directory just created along with its catalog.
- Opening a catalog directory keeps the file of a segment without
  postings that its manifest names. Opening removed it while the manifest
  on disk still named it, and the next open failed on the missing file.
- A segment that a compaction leaves records the range of the references
  it holds, not the range of the segments merged into it. A removal inside
  the wider range of a reference held elsewhere marked the segment as
  holding removed postings.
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

## [0.1.0] - 2026-11-25

First release: an exact inverted index for audio fingerprints.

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
real catalog (120,329 references) and 104 real clips,
`simd` build, references packed: 1.94 GiB in memory (1.70 GiB coded as
gaps), a search takes 0.65 ms at the median and 4.5 ms at p95 on one
thread, two threads answer 779 searches per second, and the snapshot
loads in 2.0 s (`read_from`) or 0.9 s (`map_from`). Candidates are
identical to an earlier prototype's on all 104 clips.
