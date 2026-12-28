//! A bulk build into a catalog directory in bounded memory.

use alloc::vec::Vec;
use core::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use super::{CatalogStore, Faults, claim_new, publish, sync_file, write_file};
use crate::index::catalog::Part;
use crate::index::segment::to_file::{Settings, merge_to_file};
use crate::storage::keys::{Key, Keys, Upsert};
use crate::storage::manifest;
use crate::storage::snapshot::map_segment;
use crate::{Catalog, Posting, RefCoding, Segment, StorageError};

/// Rows a builder holds before it sorts them into a chunk file: 16 M, a
/// few hundred megabytes while they are sorted.
const CHUNK: usize = 1 << 24;

/// Chunk files one merge joins. A merge holds the directory of every
/// source it reads, so this multiplies the memory of a merge.
const FAN_IN: usize = 8;

/// The keep of a merge that drops nothing.
type KeepAll = fn(u32) -> bool;

/// Builds a catalog directory from more postings than fit in memory.
///
/// Ids are assigned in call order from `0`, as [`crate::CatalogBuilder`]
/// assigns them. [`CatalogStoreBuilder::add`] takes a reference without a
/// key; [`CatalogStoreBuilder::upsert`] takes one under the caller's key
/// and version, with the semantics of [`CatalogStore::upsert`], so that a
/// catalog built from an export of a source of truth has the keys,
/// versions and ids that the same references written one by one would
/// have. Rows are collected until a chunk's worth is held; the chunk is
/// then sorted into a segment, written to a temporary file in the
/// directory and freed, so memory peaks at one chunk however large the
/// catalog. [`CatalogStoreBuilder::finish`] merges the chunk files
/// eight at a time, each merge written straight to a file, until one
/// segment is left, and saves it as the catalog of the directory. The
/// result is the catalog [`crate::CatalogBuilder`] builds from the same
/// calls.
///
/// A builder that fails or is dropped before `finish` returns removes its
/// files and leaves no manifest, so the build can start again in the same
/// directory.
///
/// # Memory
///
/// While references are added, one chunk's rows (12 bytes a posting) and
/// then the segment sorted from them. While chunks are merged, each merge
/// holds the keys and the directory of every file it joins, about 32
/// bytes per distinct hash of each, beside the pieces in flight. Neither
/// grows with the number of postings. What grows with the number of
/// references is the table of their keys, which `upsert` fills: 107 bytes
/// a key as [`Keys::heap_bytes`] counts them (a million keys take about
/// 107 MB; measured to 4 million), and 4 bytes for each reference an upsert
/// has replaced.
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
pub struct CatalogStoreBuilder {
    dir: PathBuf,
    rows: Vec<Posting>,
    chunk: usize,
    next: u32,
    /// The files of the chunks written so far, in order.
    chunks: Vec<u32>,
    next_file: u32,
    /// How the chunks and their merges store the references.
    coding: RefCoding,
    /// The owner's bytes, saved with the catalog by `finish`.
    metadata: Vec<u8>,
    settings: Settings,
    faults: Faults,
    /// Set once a chunk could not be written. Its rows are gone, so a
    /// builder that went on would finish a catalog without them.
    failed: bool,
    /// The directories made for the build, as a store counts them.
    made: usize,
    /// The keys and versions of the references added with `upsert`.
    keys: Keys,
    /// The ids `upsert` replaced: removed from the catalog `finish`
    /// returns, their rows still in its segment.
    replaced: Vec<u32>,
    /// The directory's lock, handed to the store `finish` returns.
    lock: Option<std::fs::File>,
}

impl fmt::Debug for CatalogStoreBuilder {
    /// The rows held are counted rather than listed: up to a chunk of them.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CatalogStoreBuilder")
            .field("dir", &self.dir)
            .field("references", &self.next)
            .field("keys", &self.keys.known())
            .field("rows", &self.rows.len())
            .field("chunk", &self.chunk)
            .field("chunks", &self.chunks)
            .field("ref_coding", &self.coding)
            .finish_non_exhaustive()
    }
}

impl CatalogStore {
    /// Start a bulk build of a catalog in `dir`, making the directory if it
    /// does not exist.
    ///
    /// # Errors
    ///
    /// As [`CatalogStore::create`]: an I/O error, `AlreadyExists` when a
    /// manifest is already in `dir`, and [`StorageError::Locked`] when a
    /// store or another builder has the directory.
    pub fn builder(dir: impl AsRef<Path>) -> Result<CatalogStoreBuilder, StorageError> {
        let dir = dir.as_ref();
        let (lock, made) = claim_new(dir)?;
        Ok(CatalogStoreBuilder {
            dir: dir.to_path_buf(),
            rows: Vec::new(),
            chunk: CHUNK,
            next: 0,
            chunks: Vec::new(),
            next_file: 0,
            coding: RefCoding::default(),
            metadata: Vec::new(),
            settings: Settings::default(),
            faults: Faults::default(),
            failed: false,
            made,
            keys: Keys::default(),
            replaced: Vec::new(),
            lock: Some(lock),
        })
    }
}

impl CatalogStoreBuilder {
    /// Set the rows held before they are sorted into a chunk file;
    /// 2<sup>24</sup> unless set. A reference's rows always go into one
    /// chunk, so a chunk can hold more.
    pub fn chunk_postings(&mut self, postings: usize) -> &mut Self {
        self.chunk = postings.max(1);
        self
    }

    /// Store the references as `coding` says (see [`RefCoding`]), in the
    /// segment the build makes and in the catalog's later merges; packed
    /// unless set.
    pub fn ref_coding(&mut self, coding: RefCoding) -> &mut Self {
        self.coding = coding;
        self
    }

    /// Set the bytes [`CatalogStoreBuilder::finish`] saves with the
    /// catalog, as [`CatalogStore::set_metadata`] does for a save: for a
    /// build from a snapshot of the source of truth, the position that
    /// snapshot was taken at.
    pub fn metadata(&mut self, metadata: impl Into<Vec<u8>>) -> &mut Self {
        self.metadata = metadata.into();
        self
    }

    /// Add a reference from its `(hash, time)` rows and return its id.
    ///
    /// # Errors
    ///
    /// Any error of writing a chunk file. The builder is then of no further
    /// use: drop it, which removes its files. The rows of the chunk are
    /// lost with the file, so every later call returns an error rather
    /// than build a catalog without them. [`StorageError::IdsExhausted`] once
    /// every id below `u32::MAX` has been given; the builder can still be
    /// finished.
    pub fn add(&mut self, rows: impl IntoIterator<Item = (u32, u32)>) -> Result<u32, StorageError> {
        self.usable()?;
        let id = self.next;
        if id == u32::MAX {
            return Err(StorageError::IdsExhausted);
        }
        self.next = id + 1;
        // A chunk's rows and the slack of the reference that ends it, so
        // that the rows do not grow to twice a chunk by doubling: reserved
        // once the rows are an eighth of a chunk, so a small build takes
        // only what it adds.
        let full = self.chunk.saturating_add(self.chunk / 8).min(1 << 30);
        if self.rows.capacity() < full && self.rows.len() >= self.chunk / 8 {
            self.rows.reserve_exact(full - self.rows.len());
        }
        self.rows
            .extend(rows.into_iter().map(|(hash, time)| Posting {
                hash,
                reference: id,
                time,
            }));
        if self.rows.len() >= self.chunk {
            self.write_chunk()?;
        }
        Ok(id)
    }

    /// Add or replace the reference of `key`, the caller's own id for it,
    /// at `version`, exactly as [`CatalogStore::upsert`] does, and return
    /// what it did.
    ///
    /// A key the builder does not know, or knows only at an older version,
    /// gets `rows` added as a new reference, with the next id; a reference
    /// the key had is removed from the catalog `finish` returns. A key the
    /// builder knows at `version` or a later one is left alone, and `rows`
    /// is not read. So the versions of a source of truth can be fed as
    /// they come, in any order and repeated, and the catalog holds each
    /// key's highest version, with the ids, keys and answers that the same
    /// calls to `CatalogStore::upsert` give.
    ///
    /// A replaced reference's rows are already in a chunk or among the rows
    /// held, so they stay in the catalog's segment, removed, until a
    /// compaction drops them, as a store's do. A caller that sees all the
    /// versions of a key together can pass only the highest and replace
    /// nothing.
    ///
    /// The keys and versions are saved with the catalog by `finish`, in
    /// key files, as a store saves them.
    ///
    /// # Errors
    ///
    /// As [`CatalogStoreBuilder::add`].
    pub fn upsert(
        &mut self,
        key: Key,
        version: u64,
        rows: impl IntoIterator<Item = (u32, u32)>,
    ) -> Result<Upsert, StorageError> {
        self.usable()?;
        let latest = self.keys.latest(&key);
        if latest.is_some_and(|latest| version <= latest.version) {
            return Ok(Upsert::Ignored);
        }
        let id = self.add(rows)?;
        let old = latest.filter(|latest| latest.live).map(|latest| latest.id);
        if let Some(old) = old {
            self.replaced.push(old);
        }
        self.keys.push(id, key, version, true);
        Ok(match old {
            Some(old) => Upsert::Replaced { id, old },
            None => Upsert::Added { id },
        })
    }

    /// The error of going on after a chunk was lost.
    fn usable(&self) -> Result<(), StorageError> {
        if self.failed {
            return Err(io::Error::other("the builder lost a chunk to an earlier error").into());
        }
        Ok(())
    }

    /// Sort the rows held into a segment and write it to a chunk file.
    fn write_chunk(&mut self) -> Result<(), StorageError> {
        let segment = Segment::from_postings_coded(core::mem::take(&mut self.rows), self.coding);
        if segment.is_empty() {
            return Ok(());
        }
        let file = self.take_file();
        let path = self.temp(file);
        // A chunk is merged and deleted, or synced in `finish` when it is
        // the only one, so it is written without a sync of its own.
        let written = write_file(&mut self.faults, &path, false, |out| segment.write_to(out));
        // The rows went into the segment, which goes with the error.
        self.failed = written.is_err();
        written?;
        self.chunks.push(file);
        Ok(())
    }

    /// Write the last chunk, merge the chunks into one segment and save it
    /// as the catalog of the directory.
    ///
    /// # Errors
    ///
    /// Any error of writing, merging or saving. Nothing is left in the
    /// directory then: no manifest and none of the builder's files.
    pub fn finish(mut self) -> Result<CatalogStore, StorageError> {
        self.usable()?;
        self.write_chunk()?;
        while self.chunks.len() > 1 {
            let level = core::mem::take(&mut self.chunks);
            let mut rest = level.as_slice();
            while !rest.is_empty() {
                let (group, after) = rest.split_at(FAN_IN.min(rest.len()));
                match self.merge(group) {
                    Ok(file) => self.chunks.push(file),
                    Err(e) => {
                        // What is not merged yet goes when the builder does.
                        self.chunks.extend_from_slice(rest);
                        return Err(e);
                    }
                }
                rest = after;
            }
        }
        let n = self.next as usize;
        let mut live = alloc::vec![true; n];
        for &id in &self.replaced {
            live[id as usize] = false;
        }
        let mut parts = Vec::new();
        if let Some(&file) = self.chunks.first() {
            let name = self.dir.join(manifest::segment_name(file));
            // The chunks and the merges between them were written without
            // a sync; the one file the manifest will name is synced here.
            sync_file(&self.temp(file))?;
            publish(&self.temp(file), &name)?;
            self.chunks.clear();
            let (segment, ids) = map_segment(&name, true).inspect_err(|_| {
                let _ = fs::remove_file(&name);
            })?;
            if let Some(ids) = ids {
                // A segment that holds the rows of a replaced reference is
                // stale, as one a store removed a reference from is.
                let stale = live[ids.0 as usize..=ids.1 as usize].contains(&false);
                parts.push(Part {
                    stale,
                    file,
                    ..Part::new(segment, ids)
                });
            }
        }
        let catalog = Catalog::from_files(
            parts,
            live,
            self.coding,
            crate::index::catalog::Removals::default(),
        );
        let mut store = CatalogStore::new(
            &self.dir,
            catalog,
            None,
            self.next_file,
            Vec::new(),
            self.lock.take(),
        );
        store.made = self.made;
        store.keys = core::mem::take(&mut self.keys);
        store.metadata = core::mem::take(&mut self.metadata);
        store.settings = self.settings;
        store.faults = core::mem::take(&mut self.faults);
        if let Err(e) = store.save() {
            // Before the manifest is in place the segment is no catalog's;
            // after it, it is this directory's catalog and stays.
            if store.on_disk.is_some() {
                return Err(e);
            }
            for file in super::files_of(&store.catalog) {
                let _ = fs::remove_file(self.dir.join(manifest::segment_name(file)));
            }
            return Err(e);
        }
        Ok(store)
    }

    /// Merge the chunk files `group` into one, and remove them.
    fn merge(&mut self, group: &[u32]) -> Result<u32, StorageError> {
        if let [only] = group {
            return Ok(*only);
        }
        let mut segments = Vec::with_capacity(group.len());
        for &file in group {
            let (segment, _) = map_segment(&self.temp(file), true)?;
            segments.push(segment);
        }
        let sides: Vec<(&Segment, Option<&KeepAll>)> =
            segments.iter().map(|segment| (segment, None)).collect();
        self.faults.create()?;
        let settings = Settings {
            fail_after: self.faults.write().or(self.settings.fail_after),
            sync: false,
            ..self.settings
        };
        let file = self.take_file();
        merge_to_file(&sides, &self.temp(file), self.coding, settings)?;
        drop(sides);
        drop(segments);
        for &input in group {
            let _ = fs::remove_file(self.temp(input));
        }
        Ok(file)
    }

    fn take_file(&mut self) -> u32 {
        let file = self.next_file;
        self.next_file += 1;
        file
    }

    fn temp(&self, file: u32) -> PathBuf {
        self.dir.join(manifest::temp_name(file))
    }
}

impl Drop for CatalogStoreBuilder {
    fn drop(&mut self) {
        for &file in &self.chunks {
            let _ = fs::remove_file(self.temp(file));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::store::Stop;
    use crate::{CatalogBuilder, MappedDir, Query, Scratch, SearchOptions};
    use alloc::format;

    use crate::util::test_util::TempDir;

    use crate::util::test_util::Rng;

    /// References of random rows, some with none and some with rows
    /// repeated.
    fn references(rng: &mut Rng, n: usize) -> Vec<Vec<(u32, u32)>> {
        (0..n)
            .map(|_| {
                let len = match rng.below(10) {
                    0 => 0,
                    _ => 1 + rng.below(40) as usize,
                };
                let mut rows: Vec<(u32, u32)> = (0..len)
                    .map(|_| (rng.below(300) as u32, rng.below(200) as u32))
                    .collect();
                if len > 0 && rng.below(4) == 0 {
                    rows.push(rows[0]);
                }
                rows
            })
            .collect()
    }

    fn files(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(dir)
            .map(|entries| {
                entries
                    .flatten()
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    // The lock file is the store's, not the catalog's.
                    .filter(|name| name != crate::storage::manifest::LOCK)
                    .collect()
            })
            .unwrap_or_default();
        names.sort();
        names
    }

    fn assert_same(got: &Catalog, want: &Catalog, what: &str) {
        assert_eq!(got.reference_count(), want.reference_count(), "{what}: ids");
        assert_eq!(got.live_count(), want.live_count(), "{what}: live");
        assert_eq!(
            got.segment_count(),
            want.segment_count(),
            "{what}: segments"
        );
        for (a, b) in got.segments().zip(want.segments()) {
            assert_eq!(a, b, "{what}: the segment");
        }
    }

    /// One reference per chunk gives more than 8 × 8 chunks, so the
    /// merges run three levels deep; the catalog is the one
    /// `CatalogBuilder` builds, on one thread and on several, and the
    /// directory opens as it.
    #[test]
    fn builds_what_the_catalog_builder_builds() {
        let mut rng = Rng(0xB01D_5EED);
        let refs = references(&mut rng, 300);
        let mut plain = CatalogBuilder::default();
        for rows in &refs {
            plain.add(rows.iter().copied());
        }
        let want = plain.build();
        let query = Query::from_pairs(
            refs[7].iter().copied().chain(refs[200].iter().copied()),
            Some(64),
        );
        let options = SearchOptions::default();
        let found = want.search(&query, &options, &mut Scratch::new()).unwrap();
        let scratch = TempDir::new("same");
        for threads in [1usize, 4] {
            let dir = scratch.0.join(format!("threads-{threads}"));
            let mut builder = CatalogStore::builder(&dir).unwrap();
            builder.settings.threads = threads;
            builder.chunk_postings(1);
            for (i, rows) in refs.iter().enumerate() {
                assert_eq!(builder.add(rows.iter().copied()).unwrap(), i as u32);
            }
            let store = builder.finish().unwrap();
            assert_same(store.catalog(), &want, "built");
            let got = store
                .catalog()
                .search(&query, &options, &mut Scratch::new())
                .unwrap();
            assert_eq!(got, found, "{threads} threads: candidates");
            assert_eq!(files(&dir).len(), 2, "the manifest and one segment");
            drop(store);
            assert_same(&Catalog::map_dir(&dir).unwrap(), &want, "mapped");
            assert_same(CatalogStore::open(&dir).unwrap().catalog(), &want, "opened");
        }
    }

    /// No reference, references without rows, and a chunk larger than the
    /// whole build.
    #[test]
    fn empty_and_small_builds() {
        let scratch = TempDir::new("empty");
        let dir = scratch.0.join("none");
        let store = CatalogStore::builder(&dir).unwrap().finish().unwrap();
        assert_eq!(store.catalog().reference_count(), 0);
        assert_eq!(files(&dir), ["MANIFEST"]);

        let dir = scratch.0.join("no-rows");
        let mut builder = CatalogStore::builder(&dir).unwrap();
        for _ in 0..5 {
            builder.add([]).unwrap();
        }
        let store = builder.finish().unwrap();
        assert_eq!(store.catalog().reference_count(), 5);
        assert_eq!(store.catalog().live_count(), 5);
        assert_eq!(store.catalog().segment_count(), 0);
        drop(store);
        assert_eq!(
            CatalogStore::open(&dir)
                .unwrap()
                .catalog()
                .reference_count(),
            5
        );

        let dir = scratch.0.join("one-chunk");
        let mut rng = Rng(0x0C40);
        let refs = references(&mut rng, 30);
        let mut builder = CatalogStore::builder(&dir).unwrap();
        let mut plain = CatalogBuilder::default();
        for rows in &refs {
            builder.add(rows.iter().copied()).unwrap();
            plain.add(rows.iter().copied());
        }
        assert_same(
            builder.finish().unwrap().catalog(),
            &plain.build(),
            "one chunk",
        );
        // A directory with a catalog is refused.
        assert!(CatalogStore::builder(&dir).is_err());
    }

    /// A failure while a chunk is written, while chunks are merged, or
    /// while the manifest is written leaves an empty directory, and a
    /// build in it starts again; so does a builder dropped half-way.
    #[test]
    fn a_failed_build_leaves_nothing() {
        let mut rng = Rng(0xFA11_B01D);
        let refs = references(&mut rng, 40);
        let scratch = TempDir::new("failed");
        let dir = scratch.0.join("store");
        for fault in 0..5 {
            let mut builder = CatalogStore::builder(&dir).unwrap();
            builder.chunk_postings(1);
            let mut failed = None;
            for (i, rows) in refs.iter().enumerate() {
                if fault == 0 && i == 20 {
                    builder.faults.write = Some(16);
                }
                if let Err(e) = builder.add(rows.iter().copied()) {
                    failed = Some(e);
                    break;
                }
            }
            match fault {
                0 => assert!(failed.is_some(), "a chunk write fails"),
                1 => builder.faults.write = Some(64),
                2 => builder.faults.create = true,
                3 => builder.faults.stop = Some(Stop::AfterTempManifest),
                _ => {}
            }
            if fault == 0 || fault == 4 {
                drop(builder);
            } else {
                assert!(builder.finish().is_err(), "fault {fault}");
            }
            assert_eq!(files(&dir), Vec::<String>::new(), "fault {fault}");
        }
        let mut builder = CatalogStore::builder(&dir).unwrap();
        builder.chunk_postings(1);
        let mut plain = CatalogBuilder::default();
        for rows in &refs {
            builder.add(rows.iter().copied()).unwrap();
            plain.add(rows.iter().copied());
        }
        assert_same(builder.finish().unwrap().catalog(), &plain.build(), "again");
    }

    /// Once every id is given the builder takes no further reference, and what
    /// it has is still a catalog.
    #[test]
    fn a_builder_out_of_ids_says_so_and_can_be_finished() {
        let scratch = TempDir::new("no-ids");
        let mut builder = CatalogStore::builder(scratch.0.join("store")).expect("a builder");
        builder.upsert([1; 16], 1, [(1, 1)]).expect("an id");
        builder.next = u32::MAX;
        for refused in [
            builder.add([(2, 2)]).map(drop),
            builder.upsert([1; 16], 2, [(2, 2)]).map(drop),
        ] {
            assert!(
                matches!(refused, Err(StorageError::IdsExhausted)),
                "{refused:?}"
            );
        }
        builder.next = 1;
        let store = builder.finish().expect("the catalog");
        assert_eq!(store.catalog().posting_count(), 1);
    }

    /// A builder whose chunk could not be written has lost that chunk's
    /// rows. It takes no further reference and does not finish, where going
    /// on would build a catalog without them; dropped, it leaves nothing.
    #[test]
    fn a_builder_that_lost_a_chunk_goes_no_further() {
        let scratch = TempDir::new("lost");
        let dir = scratch.0.join("store");
        let mut builder = CatalogStore::builder(&dir).unwrap();
        builder.chunk_postings(1);
        assert_eq!(builder.add([(1, 2), (3, 4)]).unwrap(), 0);
        builder.faults.write = Some(16);
        assert!(builder.add([(5, 6)]).is_err(), "the chunk write fails");
        assert!(builder.add([(7, 8)]).is_err(), "no further reference");
        assert!(builder.add([]).is_err(), "not even one without rows");
        assert!(builder.finish().is_err(), "no catalog without the chunk");
        assert_eq!(files(&dir), Vec::<String>::new());
        // The directory is free for a build that starts again.
        let mut builder = CatalogStore::builder(&dir).unwrap();
        builder.add([(1, 2)]).unwrap();
        assert_eq!(builder.finish().unwrap().catalog().posting_count(), 1);
    }

    /// A call of `upsert`: the key, the version and the rows.
    type Call = (Key, u64, Vec<(u32, u32)>);

    /// Calls of `upsert` over a dozen keys at five versions, some with no
    /// rows: a key comes back at a newer, an equal and an older version.
    fn upserts(rng: &mut Rng, n: usize) -> Vec<Call> {
        (0..n)
            .map(|_| {
                let key = [1 + rng.below(12) as u8; 16];
                let version = 1 + rng.below(5);
                let rows = (0..rng.below(30))
                    .map(|_| (rng.below(300) as u32, rng.below(200) as u32))
                    .collect();
                (key, version, rows)
            })
            .collect()
    }

    /// Everything a caller can see of two stores' catalogs: the keys and
    /// versions, the ids and whether each is live, and the answers to
    /// `queries`.
    fn assert_same_keyed(got: &CatalogStore, want: &CatalogStore, queries: &[Query], what: &str) {
        assert_eq!(got.keys(), want.keys(), "{what}: keys");
        let (got, want) = (got.catalog(), want.catalog());
        assert_eq!(got.reference_count(), want.reference_count(), "{what}: ids");
        assert_eq!(got.live_count(), want.live_count(), "{what}: live");
        for id in 0..want.reference_count() as u32 {
            assert_eq!(got.is_live(id), want.is_live(id), "{what}: id {id} live");
        }
        let options = SearchOptions {
            min_total_votes: 2,
            ..SearchOptions::default()
        };
        for (i, query) in queries.iter().enumerate() {
            let found = want.search(query, &options, &mut Scratch::new()).unwrap();
            assert!(!found.is_empty(), "{what}: query {i} finds something");
            let same = got.search(query, &options, &mut Scratch::new()).unwrap();
            assert_eq!(same, found, "{what}: query {i}");
        }
    }

    /// A builder takes the calls of `CatalogStore::upsert` and makes the
    /// store they make: the same answers, ids, keys and versions, liveness
    /// and search results, at every size of chunk and number of threads,
    /// and again once it is saved, opened and compacted. A replaced
    /// reference's rows stay in the segment, removed, as a store's do, so
    /// that a compaction of either drops the same ones.
    #[test]
    fn upserts_build_what_a_store_makes() {
        let mut rng = Rng(0x0B5E_7001);
        let calls = upserts(&mut rng, 150);
        let scratch = TempDir::new("keyed");
        let mut want = CatalogStore::create(scratch.0.join("store")).unwrap();
        let answers: Vec<Upsert> = calls
            .iter()
            .map(|(key, version, rows)| want.upsert(*key, *version, rows.iter().copied()).unwrap())
            .collect();
        let count = |is: fn(&Upsert) -> bool| answers.iter().filter(|a| is(a)).count();
        assert!(count(|a| matches!(a, Upsert::Added { .. })) > 5);
        assert!(count(|a| matches!(a, Upsert::Replaced { .. })) > 5);
        assert!(count(|a| matches!(a, Upsert::Ignored)) > 5);
        // Queries from references that are still live, with rows to find.
        let live: Vec<&Vec<(u32, u32)>> = calls
            .iter()
            .zip(&answers)
            .filter_map(|((_, _, rows), answer)| match answer {
                Upsert::Added { id } | Upsert::Replaced { id, .. }
                    if want.catalog().is_live(*id) && rows.len() > 5 =>
                {
                    Some(rows)
                }
                _ => None,
            })
            .collect();
        let queries: Vec<Query> = live
            .iter()
            .step_by(live.len() / 4)
            .map(|rows| Query::from_pairs(rows.iter().copied(), Some(64)))
            .collect();
        assert!(queries.len() >= 4, "{} queries", queries.len());
        want.compact().unwrap();
        let live_postings = want.catalog().posting_count();

        for (threads, chunk) in [(1usize, 1usize), (4, 1), (1, 25), (4, usize::MAX)] {
            let what = format!("{threads} threads, chunks of {chunk}");
            let dir = scratch.0.join(format!("built-{threads}-{chunk}"));
            let mut builder = CatalogStore::builder(&dir).unwrap();
            builder.settings.threads = threads;
            builder.chunk_postings(chunk);
            for ((key, version, rows), answer) in calls.iter().zip(&answers) {
                let got = builder
                    .upsert(*key, *version, rows.iter().copied())
                    .unwrap();
                assert_eq!(got, *answer, "{what}: the answer");
            }
            let store = builder.finish().unwrap();
            assert_same_keyed(&store, &want, &queries, &what);
            assert!(
                store.catalog().posting_count() > live_postings,
                "{what}: the replaced references' rows are still there"
            );
            drop(store);

            // Saved with its keys: a reader sees them, and a store opens them.
            assert_eq!(
                MappedDir::map(&dir).unwrap().keys,
                *want.keys(),
                "{what}: mapped"
            );
            let mut store = CatalogStore::open(&dir).unwrap();
            assert_same_keyed(&store, &want, &queries, &format!("{what}, opened"));

            // A compaction drops the rows of the references the calls replaced.
            store.compact().unwrap();
            assert_eq!(
                store.catalog().posting_count(),
                live_postings,
                "{what}: compacted"
            );
            assert_same_keyed(&store, &want, &queries, &format!("{what}, compacted"));

            // The store goes on from the keys: the version the key has is
            // ignored, the next one replaces the reference it has.
            let (key, _, rows) = &calls[0];
            let latest = want.keys().version(key).unwrap();
            let old = want.keys().id(key).unwrap();
            let same = store.upsert(*key, latest, rows.iter().copied()).unwrap();
            assert_eq!(same, Upsert::Ignored, "{what}");
            let next = store
                .upsert(*key, latest + 1, rows.iter().copied())
                .unwrap();
            assert!(
                matches!(next, Upsert::Replaced { old: o, .. } if o == old),
                "{what}"
            );
        }
    }

    /// References added with and without keys share one id space, and a
    /// build that holds no key saves none.
    #[test]
    fn keyed_and_keyless_references_share_ids() {
        let scratch = TempDir::new("mixed");
        let dir = scratch.0.join("store");
        let mut builder = CatalogStore::builder(&dir).unwrap();
        assert_eq!(builder.add([(1, 1)]).unwrap(), 0);
        let upsert = builder.upsert([7; 16], 3, [(2, 2)]).unwrap();
        assert_eq!(upsert, Upsert::Added { id: 1 });
        assert_eq!(builder.add([(3, 3)]).unwrap(), 2);
        let upsert = builder.upsert([7; 16], 4, [(4, 4)]).unwrap();
        assert_eq!(upsert, Upsert::Replaced { id: 3, old: 1 });
        // Not read: the key has a later version.
        let upsert = builder.upsert([7; 16], 2, core::iter::from_fn(|| panic!("rows read")));
        assert_eq!(upsert.unwrap(), Upsert::Ignored);
        let store = builder.finish().unwrap();
        let keys = store.keys();
        assert_eq!(
            (keys.key(0), keys.key(1), keys.key(2)),
            (None, Some(&[7; 16]), None)
        );
        assert_eq!(
            (keys.id(&[7; 16]), keys.version(&[7; 16])),
            (Some(3), Some(4))
        );
        assert_eq!(store.catalog().reference_count(), 4);
        assert_eq!(store.catalog().live_count(), 3);
        drop(store);
        let opened = CatalogStore::open(&dir).unwrap();
        assert_eq!(opened.keys().id(&[7; 16]), Some(3));
        assert_eq!(
            opened.keys().version_of(1),
            Some(3),
            "the replaced record is kept"
        );

        let dir = scratch.0.join("keyless");
        let mut builder = CatalogStore::builder(&dir).unwrap();
        builder.add([(1, 1)]).unwrap();
        drop(builder.finish().unwrap());
        assert!(CatalogStore::open(&dir).unwrap().keys().is_empty());
    }
}
