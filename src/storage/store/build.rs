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
    chunks: Vec<u32>,
    next_file: u32,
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
mod tests;
