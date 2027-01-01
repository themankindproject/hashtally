//! A catalog kept in a directory (`mmap`): [`CatalogStore`], its one
//! writer, and [`Catalog::map_dir`] for everyone who only reads it. The
//! files and their order of writing are described on the store; the
//! manifest's layout is in [`crate::storage::manifest`].

use alloc::sync::Arc;
use alloc::vec::Vec;
use std::fs::{self, File, TryLockError};
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

use crate::index::catalog::{
    DeferredMerge, InMemory, MergeParts, NO_FILE, Part, Removals, Ticket, never,
};
use crate::index::segment::to_file::{Settings, merge_to_file};
use crate::storage::keys::{self, Key, KeyFile, Keys, Upsert};
use crate::storage::manifest::{self, LOCK, MANIFEST, Manifest, ManifestEntry, Section};
use crate::storage::snapshot::{SegmentShape, live_of_bitmap, map_segment};
use crate::{Catalog, RefCoding, Segment, StorageError};

mod build;
mod checkpoint;
pub use build::CatalogStoreBuilder;
use checkpoint::Flight;
pub use checkpoint::{Checkpoint, Leftovers, Written};

/// Postings of input from which a merge is written to a file rather than
/// built on the heap: 64 M, about 0.3 GiB of postings at the widths of a
/// real catalog.
const SPILL: usize = 1 << 26;

/// Bytes gathered in the writer of a segment file.
const BUFFER: usize = 1 << 23;

/// Times a read of a directory starts over because a segment file that its
/// manifest names was gone: a writer saved in between.
const RETRIES: usize = 8;

/// The one writer of a catalog directory.
///
/// A catalog of billions of postings does not fit in one process's heap.
/// It is a directory of segment files, each a segment snapshot that never
/// changes once it has a name, and a manifest that says which of them make
/// the catalog:
///
/// ```text
/// <dir>/LOCK               held locked by the store that writes the directory
/// <dir>/MANIFEST           the segments, the id space, the removals
/// <dir>/seg-<8 hex>.afs    one segment snapshot per segment, immutable
/// <dir>/seg-<8 hex>.tmp    a segment being written
/// <dir>/MANIFEST.tmp       a manifest being written
/// ```
///
/// A store holds the catalog in memory as a plain [`Catalog`] does and
/// decides, merge by merge, whether the result goes to the heap or
/// straight into a new segment file. A merge whose inputs hold at least
/// [`CatalogStore::spill_postings`] postings is written by a merge that
/// never holds its result and is mapped back, so a large segment's
/// postings live in its file's pages and never on the heap. A smaller one
/// is merged in memory and stays there until a save writes it.
///
/// [`CatalogStore::save`] is the durable point: it writes every segment
/// that has no file yet and syncs the files merges wrote since the last
/// save, which a merge leaves unsynced since the next merge may replace
/// its file before any manifest names it. Then it writes the manifest, and
/// only then removes the segment files the new manifest does not name. Between saves, the file
/// of a segment that a later merge replaces is removed as soon as it is
/// replaced, unless the manifest on disk names it: the directory holds the
/// files of the last save and of the catalog as it stands, and not every
/// merge made since. A crash before the
/// manifest is replaced leaves the previous catalog, so after a crash the
/// directory opens as the catalog of the last `save` that returned. What
/// was added or removed since then is lost, and the id the next reference
/// gets is [`Catalog::reference_count`] of that catalog, so a caller
/// replays its own log of additions from there. Between saves, the file
/// of a segment that a later merge replaces is removed as soon as it is
/// replaced, unless the manifest on disk names it: the directory holds
/// the files of the last save and of the catalog as it stands, and not
/// every merge made since.
///
/// [`Catalog::map_dir`] reads such a directory without writing to it.
///
/// # Saving without stopping
///
/// A save holds the store for all of its writing, and writing a large
/// catalog takes seconds, in which nothing can be added. A server that
/// applies changes on one thread takes the save apart instead:
/// [`CatalogStore::checkpoint`] freezes the catalog in the time of a clone,
/// [`Checkpoint::write`] writes it on any thread while the store goes on
/// adding, removing and merging, and [`CatalogStore::finish`] renames the
/// manifest into place. The manifest describes the catalog as it froze,
/// metadata set before then included; what changed after is in the next
/// one. [`CatalogStore::save`] is the three in a row.
///
/// ```text
/// checkpoint  nothing on disk changes; the ids of the files to write are reserved
/// write       the new segment and key files, synced and named by no manifest;
///             MANIFEST.tmp, synced; MANIFEST is still the last finished one
/// finish      MANIFEST.tmp renamed over MANIFEST, the directory synced;
///             then the files that neither the manifest nor the catalog names go
/// ```
///
/// A crash before the rename leaves the previous checkpoint's catalog and
/// one after it the new one, and the files of a checkpoint that never
/// finished are removed by the next save or open. Merges after the freeze
/// leave the files of the parts they replace if the checkpoint froze them,
/// and the checkpoint holds their segments until it is gone. A store has
/// one checkpoint in flight at a time.
///
/// # Memory
///
/// The heap holds the segments below the spill threshold that no save has
/// written yet, the keys and the directory of every segment, and a
/// merge's pieces in flight. A merge to a file holds its pieces rather
/// than its result; in proportion to the result it holds 13 bytes per
/// distinct hash (the keys, the start of each run and its multiplicity).
/// A piece of a merge carries whole runs, so such a merge is also bounded
/// from below by the longest run among its inputs.
///
/// # One writer
///
/// A store is the only writer of its directory, and the directory is the
/// store's: [`CatalogStore::open`] and [`CatalogStore::save`] remove the
/// segment and temporary files (the names above) that the manifest does
/// not name, and leave files of any other name alone.
///
/// A store holds an exclusive lock on `LOCK` from the moment it is created
/// or opened until it is dropped, and a second store on the directory, in
/// this process or another, fails to open with a `WouldBlock` error
/// instead of removing the files the first one has not saved yet. The
/// operating system releases the lock when the process ends, so a crash
/// leaves none behind. [`Catalog::map_dir`] takes no lock.
///
/// The lock is advisory and some network file systems do not honour it.
/// Two more things stand in the way of a second writer there: `save`
/// refuses to replace a manifest whose generation is not the one this
/// store last read or wrote (it reads the generation when it starts and
/// again right before the manifest's rename), and no segment file is ever
/// written over another.
///
/// # Files that never change
///
/// A segment file (`seg-<id>.afs`) and a key file (`keys-<id>.afk`) is
/// written once, under a temporary name, and takes its own name by a
/// rename when it is finished. From then on its bytes never change, however
/// much the store merges, compacts, saves or is opened again: a change makes
/// new files, and the files it replaces are only ever removed, by the save
/// or the open that finds neither the manifest nor the catalog naming them.
/// Ids are never reused, so no two files that a manifest has named have one
/// name: a name a manifest has named is the same bytes for as long as the
/// directory has one store id ([`CatalogStore::store_id`]). (A file that no
/// manifest named when a crash stopped the store is removed by the next open,
/// and its id is given again. A directory created again from nothing starts
/// over at the first ids with another store id, and other bytes under the
/// old names.)
///
/// The manifest is the one file whose name is reused, and it too is never
/// modified: a save writes the next one to `MANIFEST.tmp` and renames it
/// over the last, which unnames the old file and leaves its bytes as they
/// were.
///
/// That is what makes a copy cheap and a mapping safe: a hard link to one
/// of these files is a consistent copy that no later change touches
/// ([`replica::link`](crate::replica::link) pins a catalog this way), and
/// a file mapped by [`Catalog::map_dir`] is never modified, as
/// [`Catalog::map_from`] requires of every writer. A file the manifest
/// named is on disk until a save replaces that manifest, so a reader that
/// finds one gone ([`replica::sync`](crate::replica::sync) does) has met a
/// newer manifest, not a damaged directory. The names are the store's:
/// read them from the manifest, or leave them to `replica::link` and
/// `replica::sync`.
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
#[derive(Debug)]
pub struct CatalogStore {
    dir: PathBuf,
    catalog: Catalog,
    /// The generation of the manifest on disk, as this store last read or
    /// wrote it; `None` before the first `save` of a new directory.
    on_disk: Option<u64>,
    /// The id the next segment file gets; ids are never reused.
    next_file: u32,
    /// The segment files the manifest on disk names. They stay until a
    /// save replaces that manifest, whatever becomes of their parts in
    /// this store's catalog: a reader maps them, and so does the store
    /// that opens the directory after a crash.
    named: Vec<u32>,
    /// The segment files a merge wrote that no save has synced yet, all of
    /// them files of the catalog as it stands.
    unsynced: Vec<u32>,
    /// The segment files of the checkpoint in flight that were the
    /// catalog's when it froze: its manifest will name them, so a merge
    /// that replaces their parts leaves them on disk. Only meaningful
    /// while a checkpoint is in flight.
    pinned: Vec<u32>,
    /// The ids of the segment files that merges taken from this store, and
    /// not given back yet, write or have written: no save removes them.
    merging: Vec<u32>,
    flight: Arc<Flight>,
    /// The directories made for this store, `dir` and the ones above it
    /// that were not there: the first save makes their entries durable.
    made: usize,
    /// The spill threshold, in postings of a merge's inputs.
    spill: usize,
    settings: Settings,
    faults: Faults,
    /// Drawn at random when the store was created, or when it opened a
    /// directory of format 1, and saved in every manifest.
    store_id: u128,
    /// The owner's bytes, saved with the catalog at the next save.
    metadata: Vec<u8>,
    /// A sync failed: the files may not hold what the store wrote, and no
    /// save may name them.
    /// The error of a sync that failed, as the saves after it report it.
    sync_failed: Option<(io::ErrorKind, String)>,
    keys: Keys,
    /// The key files the manifest on disk names, in id order.
    key_files: Vec<KeyFile>,
    /// The ids below this one have their records in `key_files`, or none.
    keys_saved: u32,
    /// Sections of the manifest that a later version wrote and asked to be
    /// kept: written back unchanged by every save.
    kept: Vec<Section>,
    /// The lock on the directory's `LOCK` file, held as long as the store
    /// is and as long as a checkpoint of it is; `None` only for a test of
    /// what stands in the way of a second writer without it.
    lock: Option<Arc<File>>,
}

impl CatalogStore {
    /// Create the store of an empty catalog in `dir`, making the directory
    /// if it does not exist.
    ///
    /// # Errors
    ///
    /// [`StorageError::Io`] when the directory cannot be made or read, or
    /// with an `AlreadyExists` error when a manifest is already in `dir`
    /// (taking over a catalog is [`CatalogStore::open`]'s job), and
    /// [`StorageError::Locked`] when another store holds the directory's
    /// lock.
    pub fn create(dir: impl AsRef<Path>) -> Result<Self, StorageError> {
        Self::create_from(dir, Catalog::new())
    }

    /// Create the store of `catalog` in `dir`, making the directory if it
    /// does not exist.
    ///
    /// Nothing is written until [`CatalogStore::save`]; the catalog is
    /// taken as it stands, and `save` writes its segments to files of this
    /// directory.
    ///
    /// # Errors
    ///
    /// As [`CatalogStore::create`].
    pub fn create_from(dir: impl AsRef<Path>, mut catalog: Catalog) -> Result<Self, StorageError> {
        let dir = dir.as_ref();
        let (lock, made) = claim_new(dir)?;
        // The segments come from wherever the catalog was, and this
        // directory holds none of them yet.
        for part in catalog.parts_mut() {
            part.file = NO_FILE;
        }
        let mut store = Self::new(dir, catalog, None, 0, Vec::new(), Some(lock));
        store.made = made;
        Ok(store)
    }

    /// Open the catalog of `dir` and take over as its writer.
    ///
    /// Every check of [`Catalog::map_from`] runs, on every segment, and
    /// each file is checked against the shape its manifest entry declares.
    /// The checks read every page of every file through its mapping, pages
    /// the kernel can drop again, so a catalog larger than memory opens
    /// with only its keys and directories on the heap;
    /// [`CatalogStore::open_trusted`] reads no posting at all. Segment and
    /// temporary files the manifest does not name are removed: a crash can
    /// leave them.
    ///
    /// # Errors
    ///
    /// [`StorageError`] when the manifest is missing or does not read, a
    /// segment file is missing or is not the segment its entry describes,
    /// or a checksum or structural check fails;
    /// [`StorageError::Locked`] when another store holds the directory's
    /// lock; and [`StorageError::UnsupportedFeature`] when a later version
    /// wrote the manifest with a section this one cannot keep. A directory
    /// without a manifest is left as it was, without a lock file.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, StorageError> {
        let dir = dir.as_ref();
        Self::open_with(dir, false, Some(lock_catalog(dir)?))
    }

    /// Open `dir` as [`CatalogStore::open`] does, without the checks that
    /// read every posting, under the terms of
    /// [`Catalog::read_from_trusted`].
    ///
    /// # Errors
    ///
    /// As [`CatalogStore::open`], except checksum mismatches in the
    /// segments and unsorted runs, which go unnoticed.
    pub fn open_trusted(dir: impl AsRef<Path>) -> Result<Self, StorageError> {
        let dir = dir.as_ref();
        Self::open_with(dir, true, Some(lock_catalog(dir)?))
    }

    /// The lock is taken before the directory is read, so that nothing is
    /// swept from under a store that holds it.
    fn open_with(dir: &Path, trusted: bool, lock: Option<File>) -> Result<Self, StorageError> {
        let (catalog, manifest, keys) = load(dir, trusted)?;
        // A section of a later version that does not ask to be kept is one
        // this store could not keep right: it does not take the directory.
        if let Some(section) = manifest.unknown.iter().find(|s| !s.kept()) {
            return Err(StorageError::UnsupportedFeature(section.tag));
        }
        // Every file the manifest names stays, including one of a segment
        // without postings, which the catalog holds no part for: until the
        // next save the manifest on disk still names it.
        let named = named_files(&manifest.entries, &manifest.key_files);
        sweep(dir, &named);
        let mut store = Self::new(
            dir,
            catalog,
            Some(manifest.generation),
            manifest.next_file,
            named,
            lock,
        );
        // A directory of format 1 has no id: the store keeps the one
        // `new` drew, and its first save writes it.
        if let Some(id) = manifest.store_id() {
            store.store_id = id;
        }
        store.keys_saved = store.catalog.reference_count() as u32;
        store.keys = keys;
        store.key_files = manifest.key_files;
        store.metadata = manifest.metadata;
        store.kept = manifest.unknown;
        Ok(store)
    }

    fn new(
        dir: &Path,
        catalog: Catalog,
        on_disk: Option<u64>,
        next_file: u32,
        named: Vec<u32>,
        lock: Option<File>,
    ) -> Self {
        Self {
            dir: dir.to_path_buf(),
            catalog,
            on_disk,
            next_file,
            named,
            unsynced: Vec::new(),
            pinned: Vec::new(),
            merging: Vec::new(),
            flight: Arc::default(),
            made: 0,
            spill: SPILL,
            settings: Settings::default(),
            faults: Faults::default(),
            store_id: new_store_id(),
            metadata: Vec::new(),
            sync_failed: None,
            keys: Keys::default(),
            key_files: Vec::new(),
            keys_saved: 0,
            kept: Vec::new(),
            lock: lock.map(Arc::new),
        }
    }

    /// The catalog as it stands: search it, or clone it for other threads.
    #[must_use]
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// The store's id, which every manifest it saves records
    /// ([`Manifest::store_id`]): drawn at random when the store was
    /// created, kept by every store that opens the directory after it. A
    /// directory of hashtally 0.1, which has none, gets one here and keeps
    /// it from its next save on.
    #[must_use]
    pub fn store_id(&self) -> u128 {
        self.store_id
    }

    /// The generation of the manifest on disk, as this store last read or
    /// wrote it ([`Manifest::generation`]); `None` before the first save of
    /// a new directory.
    #[must_use]
    pub fn generation(&self) -> Option<u64> {
        self.on_disk
    }

    /// The bytes [`CatalogStore::set_metadata`] set last, or that the
    /// directory held when this store opened it: empty when none were
    /// ever set.
    #[must_use]
    pub fn metadata(&self) -> &[u8] {
        &self.metadata
    }

    /// Set the bytes the next [`CatalogStore::save`] records with the
    /// catalog, in the same manifest and so in the same atomic step.
    ///
    /// The crate never reads them. They are meant for the position in the
    /// caller's source of truth (a log offset, a database's change
    /// sequence, a timestamp) that the catalog has caught up to: set it
    /// before each save, and after a crash [`CatalogStore::open`] gives
    /// back the catalog of the last save that returned together with the
    /// position it had reached, from which the caller replays its changes.
    /// Readers find them in [`Manifest::metadata`].
    ///
    /// A save fails with an `InvalidInput` error while they are 4 GiB or
    /// longer; every save writes them whole, so a few kilobytes at most
    /// keep saves cheap.
    pub fn set_metadata(&mut self, metadata: impl Into<Vec<u8>>) {
        self.metadata = metadata.into();
    }

    /// The postings of a merge's inputs from which the merge is written to
    /// a segment file instead of built on the heap; 2<sup>26</sup> unless
    /// set.
    #[must_use]
    pub fn spill_postings(&self) -> usize {
        self.spill
    }

    /// Set the spill threshold: from this many postings of input on, a
    /// merge is written to a file and mapped back, and below it the result
    /// stays on the heap until it is saved.
    ///
    /// Zero sends every merge to a file; [`usize::MAX`] keeps every merge
    /// in memory. Both give the same catalog.
    pub fn set_spill_postings(&mut self, postings: usize) {
        self.spill = postings;
    }

    /// Store the references of the segments built and merged from now on
    /// as `coding` says, as [`Catalog::set_ref_coding`] does. The choice is
    /// recorded in the manifest at the next [`CatalogStore::save`].
    pub fn set_ref_coding(&mut self, coding: RefCoding) {
        self.catalog.set_ref_coding(coding);
    }

    /// Add a reference from its `(hash, time)` rows and return its id, as
    /// [`Catalog::add`] does.
    ///
    /// # Errors
    ///
    /// Any error of a merge that writes a file,
    /// [`StorageError::Conflict`] when another writer has a file of the
    /// name the merge was to write, and [`StorageError::IdsExhausted`] once
    /// every id below `u32::MAX` has been given. The store and its catalog are
    /// then what they were before the call.
    pub fn add(&mut self, rows: impl IntoIterator<Item = (u32, u32)>) -> Result<u32, StorageError> {
        self.change(|catalog, merges| catalog.add_of(rows, merges))
    }

    /// Add several references, each from its `(hash, time)` rows, and
    /// return the range of ids they were given, as [`Catalog::add_many`]
    /// does.
    ///
    /// # Errors
    ///
    /// As [`CatalogStore::add`].
    pub fn add_many<I, R>(&mut self, references: I) -> Result<core::ops::Range<u32>, StorageError>
    where
        I: IntoIterator<Item = R>,
        R: IntoIterator<Item = (u32, u32)>,
    {
        self.change(|catalog, merges| catalog.add_many_of(references, merges))
    }

    /// Tombstone a reference. Returns `false` if the id is unknown or
    /// already removed.
    pub fn remove(&mut self, id: u32) -> bool {
        let removed = self.catalog.remove(id);
        if removed {
            self.keys.removed(id);
        }
        removed
    }

    /// The caller's keys of the references, as [`CatalogStore::upsert`]
    /// and [`CatalogStore::remove_key`] left them: turn a candidate's
    /// `reference` into a key with [`Keys::key`].
    #[must_use]
    pub fn keys(&self) -> &Keys {
        &self.keys
    }

    /// Add or replace the reference of `key`, the caller's own id for it,
    /// at `version`.
    ///
    /// A key the store does not know, or knows only at an older version,
    /// gets `rows` added as a new reference; a reference the key had is
    /// removed. A key the store knows at `version` or a later one, or saw
    /// removed at one, is left alone: an upsert retried after a crash, or
    /// delivered twice, changes nothing, and nor does one that arrives
    /// after a newer one. Versions are the caller's, for example the
    /// commit sequence of the row in its source of truth; within a key they
    /// must grow with every change.
    ///
    /// The key and version are saved with the catalog at the next
    /// [`CatalogStore::save`], in key files the manifest names.
    ///
    /// # Errors
    ///
    /// As [`CatalogStore::add`]. The store, its catalog and its keys are
    /// then what they were before the call.
    pub fn upsert(
        &mut self,
        key: Key,
        version: u64,
        rows: impl IntoIterator<Item = (u32, u32)>,
    ) -> Result<Upsert, StorageError> {
        let latest = self.keys.latest(&key);
        if latest.is_some_and(|latest| version <= latest.version) {
            return Ok(Upsert::Ignored);
        }
        let id = self.add(rows)?;
        let old = latest.filter(|latest| latest.live).map(|latest| latest.id);
        if let Some(old) = old {
            self.catalog.remove(old);
        }
        self.keys.push(id, key, version, true);
        Ok(match old {
            Some(old) => Upsert::Replaced { id, old },
            None => Upsert::Added { id },
        })
    }

    /// Remove the reference of `key` at `version`, and return whether the
    /// key had a live reference.
    ///
    /// The removal is recorded with its version even for a key the store
    /// does not know, so that an upsert of that version or an older one,
    /// arriving late, stays ignored; one of a later version adds the key
    /// again. A removal of a version the key already has, or an older one,
    /// changes nothing and returns `false`. The record takes an id of its
    /// own, without postings, removed from the start.
    ///
    /// # Errors
    ///
    /// As [`CatalogStore::add`].
    pub fn remove_key(&mut self, key: Key, version: u64) -> Result<bool, StorageError> {
        let latest = self.keys.latest(&key);
        if latest.is_some_and(|latest| version <= latest.version) {
            return Ok(false);
        }
        let id = self.add(core::iter::empty())?;
        self.catalog.remove(id);
        let old = latest.filter(|latest| latest.live).map(|latest| latest.id);
        if let Some(old) = old {
            self.catalog.remove(old);
        }
        self.keys.push(id, key, version, false);
        Ok(old.is_some())
    }

    /// Hold the references added from now on in a write buffer of up to
    /// `postings` postings, as [`Catalog::set_buffer_limit`] explains; a
    /// buffer smaller than the one the store holds is flushed first.
    ///
    /// The buffer is in memory only, as every change since the last save
    /// is: a checkpoint flushes it into a segment first, so a save holds
    /// it.
    ///
    /// # Errors
    ///
    /// As [`CatalogStore::add`], from the merge of a flush.
    pub fn set_buffer_limit(&mut self, postings: Option<usize>) -> Result<(), StorageError> {
        self.change(|catalog, merges| catalog.set_buffer_limit_of(postings, merges))
    }

    /// Move the write buffer into a segment, as [`Catalog::flush`] does.
    ///
    /// # Errors
    ///
    /// As [`CatalogStore::add`].
    pub fn flush(&mut self) -> Result<(), StorageError> {
        self.change(|catalog, merges| catalog.flush_of(merges))
    }

    /// Leave a merge of the tail of more than `postings` postings to run on
    /// another thread, as [`Catalog::set_merge_limit`] explains; `None`
    /// (the default) runs every merge inside the change that calls for it.
    ///
    /// A writer that must answer each change quickly sets a limit, and
    /// after each change hands [`CatalogStore::take_merge`]'s merge, if
    /// there is one, to a thread of its own, then gives the result to
    /// [`CatalogStore::install_merge`]. Saves and checkpoints go on as
    /// before meanwhile: they save the segments as they stand.
    pub fn set_merge_limit(&mut self, postings: Option<usize>) {
        self.catalog.set_merge_limit(postings);
    }

    /// The merge a change left pending, if there is one and it was not
    /// taken: run it with [`StoreMerge::run`] on any thread, and give the
    /// result to [`CatalogStore::install_merge`]. A merge over the spill
    /// threshold takes the id of the segment file it will write now.
    pub fn take_merge(&mut self) -> Option<StoreMerge> {
        let merge = self.catalog.take_merge()?;
        let file = (merge.postings() >= self.spill).then(|| {
            let file = self.next_file;
            self.next_file += 1;
            self.merging.push(file);
            (self.dir.clone(), file)
        });
        Some(StoreMerge {
            merge,
            file,
            settings: self.settings,
            store_id: self.store_id,
        })
    }

    /// Put the result of a merge taken from this store in place of the
    /// segments it joined, then merge from the tail as a change does (which
    /// may leave another merge pending). The segment file it wrote, if it
    /// wrote one, is the catalog's from then on and is synced by the next
    /// save, as a merge's file is.
    ///
    /// Returns `false`, and removes the file the merge wrote, for a result
    /// that is out of date: a compaction ran since the merge was taken, or
    /// it is another store's.
    ///
    /// # Errors
    ///
    /// The error of a merge that failed, after which the merge is no longer
    /// pending and a later change may leave it again; and the errors of
    /// [`CatalogStore::add`], for the merge of the tail that follows the
    /// install, which is in place whatever that merge does.
    pub fn install_merge(&mut self, merged: StoreMerged) -> Result<bool, StorageError> {
        if merged.store_id != self.store_id {
            merged.discard();
            return Ok(false);
        }
        let StoreMerged {
            ticket, part, file, ..
        } = merged;
        if let Some((_, file)) = file {
            self.merging.retain(|&out| out != file);
        }
        let part = match part {
            Ok(part) => part,
            Err(e) => {
                // The merge removed what it wrote.
                self.catalog.drop_merge(&ticket);
                return Err(e);
            }
        };
        let wrote = part.as_ref().and_then(Part::file);
        let installed = self.change(|catalog, merger| {
            let installed = catalog.put_merged(&ticket, part);
            if installed {
                merger.created.extend(wrote);
            }
            Ok(installed)
        })?;
        if !installed {
            if let Some(file) = wrote {
                let _ = fs::remove_file(self.dir.join(manifest::segment_name(file)));
            }
            return Ok(false);
        }
        self.change(|catalog, merger| catalog.settle_of(merger))?;
        Ok(true)
    }

    /// Merge every segment but the largest into one, as
    /// [`Catalog::compact_deltas`] does.
    ///
    /// # Errors
    ///
    /// As [`CatalogStore::add`].
    pub fn compact_deltas(&mut self) -> Result<(), StorageError> {
        self.change(|catalog, merges| catalog.compact_deltas_of(merges))
    }

    /// Merge everything into one segment, as [`Catalog::compact`] does.
    ///
    /// # Errors
    ///
    /// As [`CatalogStore::add`].
    pub fn compact(&mut self) -> Result<(), StorageError> {
        self.change(|catalog, merges| catalog.compact_of(merges))
    }

    /// Run `change`, whose merges go where this store's threshold sends
    /// them, and remove the segment files a failed call wrote, or the ones
    /// a call that went through left to no one.
    ///
    /// A merge takes the place of the parts it joins. A file of one of
    /// them that the manifest on disk does not name (a merge wrote it
    /// since the last save, or a save that failed did) is then no
    /// catalog's, and it goes here rather than at the next save: a store
    /// that adds for long between saves would otherwise keep every merge
    /// it has since merged again, several times the catalog on disk. A
    /// file that cannot be removed (Windows refuses while a clone of the
    /// catalog maps it) is left to the sweep of the next save.
    fn change<T>(
        &mut self,
        change: impl FnOnce(&mut Catalog, &mut DirMerger<'_>) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let before = files_of(&self.catalog);
        let mut merger = DirMerger {
            dir: &self.dir,
            next_file: &mut self.next_file,
            spill: self.spill,
            settings: self.settings,
            created: Vec::new(),
            faults: &mut self.faults,
        };
        let outcome = change(&mut self.catalog, &mut merger);
        let created = merger.created;
        if outcome.is_err() {
            // The catalog took none of them: a failed change leaves its
            // parts as they were.
            for file in created {
                let _ = fs::remove_file(self.dir.join(manifest::segment_name(file)));
            }
        } else if !(before.is_empty() && created.is_empty()) {
            let after = files_of(&self.catalog);
            // A checkpoint in flight names the files of the parts it froze,
            // whatever has become of them since.
            let pinned: &[u32] = if self.flight.busy() {
                &self.pinned
            } else {
                &[]
            };
            for file in before {
                if !after.contains(&file) && !self.named.contains(&file) && !pinned.contains(&file)
                {
                    let _ = fs::remove_file(self.dir.join(manifest::segment_name(file)));
                }
            }
            // A merge leaves its file unsynced: the save that names the
            // file syncs it, and a file merged again before that never
            // waits for the disk.
            self.unsynced.extend(created);
            self.unsynced.retain(|file| after.contains(file));
        }
        outcome
    }

    /// Write the catalog to the directory and make it durable.
    ///
    /// The segment files merges wrote since the last save are synced, and
    /// every segment that has no file is written to its temporary name,
    /// synced and renamed into place; then the manifest is written to
    /// `MANIFEST.tmp`, synced and renamed over `MANIFEST`, and the
    /// directory is synced (on Unix). Only then are the segment files the
    /// new manifest does not name removed; a file that cannot be removed
    /// (Windows refuses while a mapping holds it) is tried again by the
    /// next `save`.
    ///
    /// After a crash at any of those points the directory opens as the
    /// catalog of the last `save` that returned.
    ///
    /// Returns what the save did: the generation of the manifest it wrote,
    /// and the files and bytes it added to the catalog on disk.
    ///
    /// A save holds the store for all of it: [`CatalogStore::checkpoint`],
    /// [`Checkpoint::write`] and [`CatalogStore::finish`] are its three steps
    /// taken apart, and `save` is those in a row, with the same errors.
    ///
    /// # Errors
    ///
    /// - [`StorageError::Io`]: writing or renaming a file failed. The
    ///   catalog on disk is as it was and this store's catalog unchanged;
    ///   the files the call wrote are removed or left for the next save to
    ///   remove, and the next `save` writes the segments again. It may be
    ///   tried at once.
    /// - [`StorageError::Conflict`]: the manifest on disk is not the one
    ///   this store read or wrote last, or a file of a name it was to write
    ///   is there: another writer has the directory. Stop this store.
    /// - [`StorageError::SyncFailed`]: a sync of a file a merge wrote or
    ///   of the directory failed, in this save or an earlier one, and this
    ///   store saves nothing more. Open the directory again.
    /// - [`StorageError::CheckpointInFlight`]: a checkpoint of this store
    ///   is neither finished nor dropped.
    pub fn save(&mut self) -> Result<Saved, StorageError> {
        let written = self.checkpoint()?.write();
        self.absorb_flight();
        self.finish(written?)
    }

    /// Pass on the outcome of syncing a file a merge wrote or a directory,
    /// and refuse every save after one that failed.
    ///
    /// A failed sync cannot be retried: the kernel may have dropped the
    /// pages it could not write and marked them clean, and a second sync
    /// then succeeds with the data lost. Such a file is not rewritten from
    /// memory either, since a merge's result lives only in its file. The
    /// files a save writes from the heap (a new segment, the manifest) are
    /// written again from the start by the next save, so a failed sync of
    /// one of those does not count here.
    fn note_sync(&mut self, synced: io::Result<()>) -> Result<(), StorageError> {
        synced.map_err(|e| {
            self.sync_failed = Some((e.kind(), e.to_string()));
            StorageError::SyncFailed(e)
        })
    }
}

/// What a [`CatalogStore::save`] did.
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Saved {
    /// The generation of the manifest the save wrote, which
    /// [`CatalogStore::generation`] gives from now on.
    pub generation: u64,
    /// Files the manifest names that the one before it did not: the
    /// segments and key files this save wrote, and the segment files that
    /// merges wrote since the last save, which this one synced.
    pub files_written: usize,
    /// The bytes of those files.
    pub bytes_written: u64,
}

impl Catalog {
    /// Map the catalog a directory holds, as [`Catalog::map_from`] maps a
    /// catalog snapshot: every segment file stays in the file's pages,
    /// while the keys and the directories are built in memory.
    ///
    /// Nothing is written. The checks read every page through the mapping,
    /// pages the kernel can drop again, so a catalog larger than memory
    /// opens; [`Catalog::map_dir_trusted`] reads no posting, and then only
    /// the pages a search touches arrive.
    /// A writer may replace the manifest and delete a segment file between
    /// the read of the manifest and the mapping of the file; the directory
    /// is then read again, a few times.
    ///
    /// As with [`Catalog::map_from`], nothing in the directory may be
    /// modified or truncated while this catalog, a clone of it or a
    /// catalog sharing one of its segments is alive. A store keeps that
    /// condition for its own files: they never change once written (see
    /// [`CatalogStore`](crate::CatalogStore#files-that-never-change)).
    ///
    /// # Errors
    ///
    /// As [`Catalog::read_from`] for a manifest and every segment it names,
    /// plus any error opening or mapping a file, and a segment file that
    /// does not match the shape its manifest entry declares.
    pub fn map_dir(dir: impl AsRef<Path>) -> Result<Catalog, StorageError> {
        load(dir.as_ref(), false).map(|(catalog, ..)| catalog)
    }

    /// Map a directory as [`Catalog::map_dir`] does, without the checks
    /// that read every posting, under the terms of
    /// [`Catalog::read_from_trusted`].
    ///
    /// # Errors
    ///
    /// As [`Catalog::map_dir`], except checksum mismatches in the segments
    /// and unsorted runs, which go unnoticed.
    pub fn map_dir_trusted(dir: impl AsRef<Path>) -> Result<Catalog, StorageError> {
        load(dir.as_ref(), true).map(|(catalog, ..)| catalog)
    }
}

/// A catalog mapped from a directory, with the manifest it was mapped from
/// and the keys saved with it: the generation, store id and metadata of
/// this very catalog, where a [`Manifest::read`] of its own may find a
/// later save, and the keys of its references.
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
#[derive(Debug)]
#[non_exhaustive]
pub struct MappedDir {
    /// The catalog, as [`Catalog::map_dir`] maps it.
    pub catalog: Catalog,
    /// The manifest it was mapped from.
    pub manifest: Manifest,
    /// The keys saved with it ([`CatalogStore::upsert`]); empty for a
    /// catalog whose references were added without keys.
    pub keys: Keys,
}

impl MappedDir {
    /// Map the catalog of `dir` with every check of [`Catalog::map_dir`],
    /// and read its manifest and key files.
    ///
    /// # Errors
    ///
    /// As [`Catalog::map_dir`], and the same for a key file: missing,
    /// damaged, or holding records that contradict the catalog.
    pub fn map(dir: impl AsRef<Path>) -> Result<Self, StorageError> {
        Self::load(dir.as_ref(), false)
    }

    /// Map the catalog of `dir` as [`Catalog::map_dir_trusted`] does, and
    /// read its manifest and key files. The key files are checked in full
    /// either way: a record is 24 bytes, a small part of a directory.
    ///
    /// # Errors
    ///
    /// As [`MappedDir::map`], except what [`Catalog::map_dir_trusted`]
    /// leaves unchecked.
    pub fn map_trusted(dir: impl AsRef<Path>) -> Result<Self, StorageError> {
        Self::load(dir.as_ref(), true)
    }

    fn load(dir: &Path, trusted: bool) -> Result<Self, StorageError> {
        let (catalog, manifest, keys) = load(dir, trusted)?;
        Ok(Self {
            catalog,
            manifest,
            keys,
        })
    }
}

/// An id for a new store: 128 bits that no other store is expected to
/// share. Not a secret, so the standard library's randomly keyed hasher,
/// fed the time and the process id, is enough, and the crate needs no
/// source of randomness of its own.
fn new_store_id() -> u128 {
    use std::hash::{BuildHasher, Hasher};
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    // Each `RandomState` has keys of its own, so the halves differ.
    let half = || {
        let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
        hasher.write_u128(now);
        hasher.write_u32(std::process::id());
        hasher.finish()
    };
    u128::from(half()) | u128::from(half()) << 64
}

/// Read the manifest of `dir` and map its segments, starting over when a
/// writer saved in between. The manifest keeps its bitmap, a bit per id;
/// the catalog gets its own table of a byte per id.
fn load(dir: &Path, trusted: bool) -> Result<(Catalog, Manifest, Keys), StorageError> {
    let mut gone = None;
    for _ in 0..RETRIES {
        let bytes = fs::read(dir.join(MANIFEST))?;
        let manifest = manifest::read(&bytes)?;
        let live = live_of_bitmap(&manifest.live, manifest.reference_count as usize);
        let mapped = match map_all(dir, &manifest, &live, trusted)? {
            Ok(parts) => read_keys(dir, &manifest, &live)?.map(|keys| (parts, keys)),
            Err(e) => Err(e),
        };
        match mapped {
            Err(e) => gone = Some(e),
            Ok((parts, keys)) => {
                // The first part is the first entry's with postings.
                let base = manifest
                    .entries
                    .iter()
                    .find(|entry| entry.ids.is_some())
                    .map_or_else(Removals::default, |entry| Removals(entry.removals));
                let catalog = Catalog::from_files(parts, live, manifest.ref_coding, base);
                return Ok((catalog, manifest, keys));
            }
        }
    }
    Err(exhausted(
        gone,
        "a segment file the manifest names is missing",
    ))
}

/// Read the key files `manifest` names, of a catalog whose liveness is
/// `live`. `Ok(Err(_))` when one is gone, as in [`map_all`].
fn read_keys(
    dir: &Path,
    manifest: &Manifest,
    live: &[bool],
) -> Result<Attempt<Keys>, StorageError> {
    let mut files = Vec::with_capacity(manifest.key_files.len());
    for key_file in &manifest.key_files {
        match attempt(fs::read(dir.join(key_file.file_name())))? {
            Ok(bytes) => files.push((key_file.first, keys::read(&bytes, key_file)?)),
            Err(gone) => return Ok(Err(gone)),
        }
    }
    Keys::from_files(files, live).map(Ok)
}

/// A read of a catalog directory that starts over from a newer manifest
/// when a segment file is gone: `Err` holds the error that said so.
pub(crate) type Attempt<T> = Result<T, io::Error>;

/// `ERROR_DELETE_PENDING`, Windows' own code for a file being removed.
const ERROR_DELETE_PENDING: i32 = 303;

/// Whether `e`, from opening or reading a segment file a manifest names,
/// says the file is gone: a writer that saved since removed it.
///
/// On Windows a removed file that another handle or mapping still holds
/// (another catalog mapped from the directory) keeps its name until that
/// handle closes, and opening it fails with "access denied" instead of
/// `NotFound`. A file that cannot be opened for any other reason fails
/// again once the reads that start over are spent, and that error is
/// returned (`exhausted`).
pub(crate) fn is_gone(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::NotFound
        || (cfg!(windows)
            && (e.kind() == io::ErrorKind::PermissionDenied
                || e.raw_os_error() == Some(ERROR_DELETE_PENDING)))
}

/// `attempt`'s error once every read that starts over found a segment
/// file gone: `NotFound` with `what` for a missing file, and the error
/// itself for any other, which was not a writer's doing after all.
pub(crate) fn exhausted(gone: Option<io::Error>, what: &'static str) -> StorageError {
    match gone {
        Some(e) if e.kind() != io::ErrorKind::NotFound => e.into(),
        _ => StorageError::Io(io::Error::new(io::ErrorKind::NotFound, what)),
    }
}

/// `Ok(Err(e))` when `result` failed because the file is gone (`is_gone`).
pub(crate) fn attempt<T>(result: io::Result<T>) -> io::Result<Attempt<T>> {
    match result {
        Ok(value) => Ok(Ok(value)),
        Err(e) if is_gone(&e) => Ok(Err(e)),
        Err(e) => Err(e),
    }
}

/// Map every segment a manifest names, checking each file against its
/// entry. `Ok(Err(_))` when one of the files is gone: either a writer
/// saved after the manifest was read, or the directory lost a file.
fn map_all(
    dir: &Path,
    manifest: &Manifest,
    live: &[bool],
    trusted: bool,
) -> Result<Attempt<Vec<Part>>, StorageError> {
    // Every file is looked at before any is mapped: a full check of the
    // ones before a missing or cut file would be wasted, and on a large
    // catalog it takes seconds. Segment files never change once named, so
    // what holds here holds for the mapping below.
    for entry in &manifest.entries {
        let path = dir.join(manifest::segment_name(entry.file));
        match attempt(fs::metadata(&path))? {
            Ok(meta) if meta.len() == entry.bytes => {}
            Ok(_) => {
                return Err(StorageError::Corrupt(
                    "a segment file is not the length its manifest entry declares",
                ));
            }
            Err(gone) => return Ok(Err(gone)),
        }
    }
    let mut parts = Vec::with_capacity(manifest.entries.len());
    for entry in &manifest.entries {
        let path = dir.join(manifest::segment_name(entry.file));
        let (segment, ids) = match map_segment(&path, trusted) {
            Ok(mapped) => mapped,
            Err(StorageError::Io(e)) if is_gone(&e) => return Ok(Err(e)),
            Err(e) => return Err(e),
        };
        if entry.mismatch(SegmentShape::of(&segment, ids)).is_some() {
            return Err(StorageError::Corrupt(
                "a segment does not match its manifest entry",
            ));
        }
        let Some(ids) = ids else { continue };
        parts.push(Part {
            stale: Removals(entry.removals).stale(ids, live),
            file: entry.file,
            ..Part::new(segment, ids)
        });
    }
    Ok(Ok(parts))
}

/// The generation of the manifest in `dir`, or `None` when there is none.
fn disk_generation(dir: &Path) -> io::Result<Option<u64>> {
    let mut file = match File::open(dir.join(MANIFEST)) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    // A file too short to hold a generation is not a manifest a store
    // wrote, and the error is what keeps this store from replacing it.
    let mut head = [0u8; manifest::GENERATION_END];
    file.read_exact(&mut head)?;
    manifest::generation(&head)
        .map(Some)
        .ok_or_else(|| io::Error::other("not a catalog manifest"))
}

/// Take the write lock of `dir`: an exclusive lock on its `LOCK` file,
/// held for as long as the returned handle is.
pub(crate) fn lock_dir(dir: &Path) -> Result<File, StorageError> {
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join(LOCK))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(StorageError::Locked),
        Err(TryLockError::Error(e)) => Err(e.into()),
    }
}

/// Take the write lock of the catalog directory `dir` as [`lock_dir`]
/// does, unless the directory holds neither a lock file nor a manifest.
/// Such a directory is no catalog and no store's, and is not given a lock
/// file it never had: the error is the `NotFound` of its missing manifest.
pub(crate) fn lock_catalog(dir: &Path) -> Result<File, StorageError> {
    if !dir.join(LOCK).try_exists()? {
        fs::metadata(dir.join(MANIFEST))?;
    }
    lock_dir(dir)
}

/// How many directories `create_dir_all(dir)` has to make: `dir` and the
/// ones above it that are not there. A level that cannot be looked at is
/// taken to be there.
pub(crate) fn levels_to_make(dir: &Path) -> usize {
    dir.ancestors()
        .take_while(|level| !level.as_os_str().is_empty() && !level.try_exists().unwrap_or(true))
        .count()
}

/// Make `dir` if need be, lock it for a new catalog, and clear it of what a
/// store that never saved left: without a manifest there is no catalog here.
/// `AlreadyExists` when a manifest is already in `dir`. The count is of the
/// directories made, for [`sync_parents`].
pub(crate) fn claim_new(dir: &Path) -> Result<(File, usize), StorageError> {
    let made = levels_to_make(dir);
    fs::create_dir_all(dir)?;
    let lock = lock_dir(dir)?;
    if dir.join(MANIFEST).try_exists()? {
        return Err(StorageError::Io(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "a catalog manifest is already in this directory",
        )));
    }
    sweep(dir, &[]);
    Ok((lock, made))
}

/// [`StorageError::Conflict`] unless the manifest in `dir` is still at
/// generation `on_disk`, the one this store last read or wrote.
fn unchanged(dir: &Path, on_disk: Option<u64>) -> Result<(), StorageError> {
    if disk_generation(dir)? == on_disk {
        Ok(())
    } else {
        Err(StorageError::Conflict)
    }
}

pub(crate) fn named_files(entries: &[ManifestEntry], key_files: &[KeyFile]) -> Vec<u32> {
    entries
        .iter()
        .map(|entry| entry.file)
        .chain(key_files.iter().map(|key_file| key_file.file))
        .collect()
}

fn files_of(catalog: &Catalog) -> Vec<u32> {
    catalog.parts().iter().filter_map(Part::file).collect()
}

/// Remove what a crash, a failed write or a merge that replaced a segment
/// left in `dir`: every temporary file, and every segment file but those
/// of `keep`. Files of any other name are not the store's to remove.
///
/// A file that cannot be removed stays for the next sweep. Returns the
/// number of files removed.
pub(crate) fn sweep(dir: &Path, keep: &[u32]) -> usize {
    remove_files(&unneeded(dir, keep, &[]))
}

/// The files of `dir` that [`sweep`] removes for `keep`, listed and not
/// removed, without those of the merges `merging`, which are being written or
/// wait to be installed.
pub(crate) fn unneeded(dir: &Path, keep: &[u32], merging: &[u32]) -> Vec<PathBuf> {
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut left = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let unneeded = match manifest::named_id(name) {
            Some(file) => !keep.contains(&file) && !merging.contains(&file),
            None => {
                manifest::is_temp(name)
                    && manifest::temp_id(name).is_none_or(|file| !merging.contains(&file))
            }
        };
        if unneeded {
            left.push(entry.path());
        }
    }
    left
}

/// Remove `files`, each one that can be removed; the others stay for the
/// next sweep. Returns the number removed.
pub(crate) fn remove_files(files: &[PathBuf]) -> usize {
    files
        .iter()
        .filter(|file| fs::remove_file(file).is_ok())
        .count()
}

/// Create `path`, write it with `fill` and, when it must be `durable`,
/// sync it; the file is removed again when any of that fails.
fn write_file(
    faults: &mut Faults,
    path: &Path,
    durable: bool,
    fill: impl FnOnce(&mut BufWriter<Sink>) -> io::Result<()>,
) -> io::Result<()> {
    faults.create()?;
    let after = faults.write();
    let written = File::create(path).and_then(|file| {
        let mut out = BufWriter::with_capacity(BUFFER, Sink::new(file, after));
        fill(&mut out)?;
        let sink = out.into_inner().map_err(io::IntoInnerError::into_error)?;
        if durable {
            sink.file.sync_all()?;
        }
        Ok(())
    });
    if written.is_err() {
        let _ = fs::remove_file(path);
    }
    written
}

/// An error when a file called `name` is there: it is another writer's
/// segment. Asked before a segment is written as well as before it takes
/// the name, so that a merge of the whole catalog is not written only to
/// be refused.
fn free(name: &Path) -> Result<(), StorageError> {
    if name.try_exists()? {
        return Err(StorageError::Conflict);
    }
    Ok(())
}

/// Give the finished file `temp` its name. A file of that name is another
/// writer's segment, which a rename would silently replace.
fn publish(temp: &Path, name: &Path) -> Result<(), StorageError> {
    let renamed = free(name).and_then(|()| Ok(fs::rename(temp, name)?));
    if renamed.is_err() {
        let _ = fs::remove_file(temp);
    }
    renamed
}

/// Sync a file written without a sync of its own. Opened for writing,
/// which some platforms need to flush a file.
pub(crate) fn sync_file(path: &Path) -> io::Result<()> {
    fs::OpenOptions::new().write(true).open(path)?.sync_all()
}

/// Sync a directory entry, where the platform has directory handles.
#[cfg(unix)]
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

#[cfg(not(unix))]
pub(crate) fn sync_dir(_: &Path) -> io::Result<()> {
    Ok(())
}

/// Make the entry of `dir` durable, and those of the directories above it
/// that were made with it, `made` of them in all (see [`levels_to_make`]):
/// what a directory made for a catalog needs once. A directory that was
/// there already still has its own entry synced.
pub(crate) fn sync_parents(dir: &Path, made: usize) -> io::Result<()> {
    dir.ancestors().take(made.max(1)).try_for_each(sync_parent)
}

/// Sync the directory that holds `dir`, so that `dir`'s own entry is
/// durable.
fn sync_parent(dir: &Path) -> io::Result<()> {
    match dir.parent() {
        Some(parent) if parent.as_os_str().is_empty() => sync_dir(Path::new(".")),
        Some(parent) => sync_dir(parent),
        None => Ok(()),
    }
}

/// A merge that writes its result to a segment file when its inputs are
/// large enough, and keeps it on the heap otherwise.
struct DirMerger<'a> {
    dir: &'a Path,
    next_file: &'a mut u32,
    spill: usize,
    settings: Settings,
    /// The files this call wrote, for a caller that removes them again
    /// when it fails.
    created: Vec<u32>,
    faults: &'a mut Faults,
}

impl MergeParts for DirMerger<'_> {
    type Error = StorageError;

    #[cold]
    fn exhausted() -> StorageError {
        StorageError::IdsExhausted
    }

    fn merge<F: Fn(u32) -> bool + Sync>(
        &mut self,
        sides: &[(&Segment, Option<&F>)],
        coding: RefCoding,
    ) -> Result<Option<Part>, StorageError> {
        let total = sides
            .iter()
            .fold(0usize, |n, (segment, _)| n.saturating_add(segment.len()));
        if total < self.spill {
            return Ok(Part::of_merge(Segment::merge_all(sides, coding)));
        }
        let file = *self.next_file;
        free(&self.dir.join(manifest::segment_name(file)))?;
        self.faults.create()?;
        let settings = Settings {
            fail_after: self.faults.write().or(self.settings.fail_after),
            ..self.settings
        };
        let part = merge_into_file(sides, coding, self.dir, file, settings)?;
        *self.next_file = file + 1;
        if part.is_some() {
            self.created.push(file);
        }
        Ok(part)
    }
}

/// Merge `sides` into segment file `file` of `dir` and map it: the part,
/// or `None` and no file when no posting is left. The file is not synced:
/// the save that names it syncs it. A merge that fails removes what it
/// wrote.
fn merge_into_file<F: Fn(u32) -> bool + Sync>(
    sides: &[(&Segment, Option<&F>)],
    coding: RefCoding,
    dir: &Path,
    file: u32,
    settings: Settings,
) -> Result<Option<Part>, StorageError> {
    let name = dir.join(manifest::segment_name(file));
    let temp = dir.join(manifest::temp_name(file));
    let settings = Settings {
        sync: false,
        ..settings
    };
    let written = merge_to_file(sides, &temp, coding, settings)?;
    if written.ids.is_none() {
        // Every posting was a removed reference's: no part, no file.
        let _ = fs::remove_file(&temp);
        return Ok(None);
    }
    publish(&temp, &name)?;
    // The merge summed what it wrote and read the sum back, so the file is
    // mapped without another read of its postings. Its range is the one
    // the file holds, as for a merge in memory.
    let (segment, held) = map_segment(&name, true).inspect_err(|_| {
        let _ = fs::remove_file(&name);
    })?;
    Ok(held.map(|held| Part {
        file,
        ..Part::new(segment, held)
    }))
}

/// Bytes a merge on a thread of its own writes between two syncs of its
/// file: few enough that the page cache never holds so much of the merge
/// that the kernel holds other writers to the disk up, a write-ahead log
/// among them, and many enough that a sync costs little against the writes.
const MERGE_SYNC_EVERY: u64 = 32 << 20;

/// A merge a [`CatalogStore`] left to run on another thread (see
/// [`CatalogStore::set_merge_limit`]): [`StoreMerge::run`] does it, to a
/// segment file of the store's directory when it is over the spill
/// threshold and on the heap otherwise, and
/// [`CatalogStore::install_merge`] puts the result in place.
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
#[derive(Debug)]
pub struct StoreMerge {
    merge: DeferredMerge,
    /// The directory and the id of the segment file the result goes to,
    /// for a merge over the spill threshold.
    file: Option<(PathBuf, u32)>,
    settings: Settings,
    store_id: u128,
}

impl StoreMerge {
    /// The postings of the segments it joins.
    #[must_use]
    pub fn postings(&self) -> usize {
        self.merge.postings()
    }

    /// The segments it joins.
    #[must_use]
    pub fn segments(&self) -> usize {
        self.merge.segments()
    }

    /// Whether the result goes to a segment file.
    #[must_use]
    pub fn to_file(&self) -> bool {
        self.file.is_some()
    }

    /// Run the merge. It takes the threads a merge takes
    /// ([`set_max_threads`](crate::set_max_threads)) and reads nothing of
    /// the store, which goes on changing meanwhile.
    #[must_use]
    pub fn run(self) -> StoreMerged {
        let part = match &self.file {
            None => Ok(never(self.merge.run_with(&mut InMemory))),
            Some((dir, file)) => free(&dir.join(manifest::segment_name(*file))).and_then(|()| {
                self.merge.run_with(&mut OneFile {
                    dir,
                    file: *file,
                    settings: Settings {
                        sync_every: Some(MERGE_SYNC_EVERY),
                        ..self.settings
                    },
                })
            }),
        };
        StoreMerged {
            ticket: self.merge.into_ticket(),
            part,
            file: self.file,
            store_id: self.store_id,
        }
    }
}

/// What [`StoreMerge::run`] made, for [`CatalogStore::install_merge`].
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
pub struct StoreMerged {
    ticket: Ticket,
    part: Result<Option<Part>, StorageError>,
    file: Option<(PathBuf, u32)>,
    store_id: u128,
}

impl core::fmt::Debug for StoreMerged {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("StoreMerged")
            .field(
                "postings",
                &self
                    .part
                    .as_ref()
                    .map(|part| part.as_ref().map(|p| p.segment.len())),
            )
            .field("file", &self.file)
            .finish_non_exhaustive()
    }
}

impl StoreMerged {
    /// The postings of the result, or `None` for a merge that failed.
    #[must_use]
    pub fn postings(&self) -> Option<usize> {
        self.part
            .as_ref()
            .ok()
            .map(|part| part.as_ref().map_or(0, |part| part.segment.len()))
    }

    /// Give the result up without installing it, removing the segment file
    /// the merge wrote: for a store that is gone. A result that is simply
    /// dropped leaves its file to the sweep of the next
    /// [`CatalogStore::open`].
    pub fn abandon(self) {
        self.discard();
    }

    /// Remove the segment file the merge wrote, if it wrote one: its result
    /// is not to be installed. A merge that failed removed what it wrote,
    /// and a file of its name it did not write is not its to remove.
    fn discard(&self) {
        if let (Ok(Some(part)), Some((dir, file))) = (&self.part, &self.file)
            && part.file == *file
        {
            let _ = fs::remove_file(dir.join(manifest::segment_name(*file)));
        }
    }
}

/// The merge of a [`StoreMerge`] over the spill threshold: always to its
/// one file.
struct OneFile<'a> {
    dir: &'a Path,
    file: u32,
    settings: Settings,
}

impl MergeParts for OneFile<'_> {
    type Error = StorageError;

    #[cold]
    fn exhausted() -> StorageError {
        StorageError::IdsExhausted
    }

    fn merge<F: Fn(u32) -> bool + Sync>(
        &mut self,
        sides: &[(&Segment, Option<&F>)],
        coding: RefCoding,
    ) -> Result<Option<Part>, StorageError> {
        merge_into_file(sides, coding, self.dir, self.file, self.settings)
    }
}

/// A step of `save` after which a test stops it. The first two are steps of
/// [`Checkpoint::write`], the others of [`CatalogStore::finish`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stop {
    /// Every segment file is written and renamed.
    AfterSegments,
    /// The temporary manifest is written and synced.
    AfterTempManifest,
    /// The manifest is renamed into place.
    AfterRename,
    /// Everything is durable; only the deletions are left.
    BeforeDeletions,
}

/// Failures a test asks a store for. Nothing sets one outside the tests,
/// where each of these is one branch on a field that never changes.
#[derive(Clone, Copy, Debug, Default)]
struct Faults {
    /// Fail the next creation of a file.
    create: bool,
    /// Fail the next file written after this many bytes.
    write: Option<u64>,
    /// Stop `save` after this step.
    stop: Option<Stop>,
    /// Fail the next sync of a file a merge wrote or of the directory.
    sync: bool,
}

impl Faults {
    fn create(&mut self) -> io::Result<()> {
        if core::mem::take(&mut self.create) {
            return Err(io::Error::other("the store could not create a file"));
        }
        Ok(())
    }

    fn write(&mut self) -> Option<u64> {
        self.write.take()
    }

    fn sync(&mut self) -> io::Result<()> {
        if core::mem::take(&mut self.sync) {
            return Err(io::Error::other("the store could not sync a file"));
        }
        Ok(())
    }

    fn stop_at(&mut self, at: Stop) -> io::Result<()> {
        if self.stop == Some(at) {
            self.stop = None;
            return Err(io::Error::other("the store stopped here"));
        }
        Ok(())
    }

    /// Take on the faults of `other` that this has none of: what a
    /// checkpoint froze with the store's faults and its write did not use.
    fn absorb(&mut self, other: Self) {
        self.create |= other.create;
        self.write = self.write.or(other.write);
        self.stop = self.stop.or(other.stop);
        self.sync |= other.sync;
    }
}

/// The file a segment or a manifest is written to, which fails after a
/// byte count when a test asks for that.
struct Sink {
    file: File,
    /// Bytes after which a write fails, or `None` to write.
    after: Option<u64>,
    written: u64,
}

impl Sink {
    fn new(file: File, after: Option<u64>) -> Self {
        Self {
            file,
            after,
            written: 0,
        }
    }
}

impl Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let take = match self.after {
            None => bytes.len(),
            Some(after) => {
                let left = after.saturating_sub(self.written);
                if left == 0 {
                    return Err(io::Error::other("the store could not write a file"));
                }
                bytes.len().min(usize::try_from(left).unwrap_or(usize::MAX))
            }
        };
        let n = self.file.write(&bytes[..take])?;
        self.written += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

#[cfg(test)]
mod tests;
