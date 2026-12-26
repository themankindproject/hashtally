//! Saving in three steps: [`CatalogStore::checkpoint`] freezes what a save
//! writes, [`Checkpoint::write`] writes it on any thread without a borrow of
//! the store, and [`CatalogStore::finish`] makes it the catalog on disk.
//! [`CatalogStore::save`] is the three in a row.

use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::fmt;
use core::sync::atomic::{AtomicBool, Ordering};
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use super::{
    CatalogStore, Faults, Saved, Stop, files_of, free, named_files, publish, remove_files,
    sync_dir, sync_file, sync_parents, unchanged, unneeded, write_file,
};
use crate::index::catalog::{Part, Removals};
use crate::storage::keys::{self, Key, KeyFile, Keys};
use crate::storage::manifest::{self, MANIFEST, MANIFEST_TEMP, Manifest, ManifestEntry, Section};
use crate::storage::snapshot::{live_bitmap, map_segment};
use crate::{Catalog, Segment, StorageError};

/// What a store and its checkpoint in flight share: what a write on another
/// thread tells the store, which it cannot do through the store's `&mut`.
#[derive(Debug, Default)]
pub(super) struct Flight {
    /// A checkpoint of the store is frozen, and neither finished nor
    /// dropped.
    busy: AtomicBool,
    told: Mutex<Told>,
}

/// What writes told their store.
#[derive(Debug, Default)]
struct Told {
    /// The error of a sync that failed, which the store reports from then
    /// on.
    sync_failed: Option<(io::ErrorKind, String)>,
    /// The files of merges that writes synced and the store does not know
    /// it.
    synced: Vec<u32>,
}

impl Flight {
    /// Whether a checkpoint is in flight.
    pub(super) fn busy(&self) -> bool {
        self.busy.load(Ordering::Acquire)
    }

    /// What writes told the store since it last asked: the sync that
    /// failed, if one did (it stays told), and the files they synced.
    pub(super) fn ask(&self) -> (Option<(io::ErrorKind, String)>, Vec<u32>) {
        let mut told = self.told.lock().expect("lock poisoned");
        (told.sync_failed.clone(), core::mem::take(&mut told.synced))
    }

    /// Pass on the outcome of syncing a file a merge wrote or a directory,
    /// and tell the store when it failed: [`CatalogStore::note_sync`] for a
    /// write that holds no store.
    fn note_sync(&self, synced: io::Result<()>) -> Result<(), StorageError> {
        synced.map_err(|e| {
            let mut told = self.told.lock().expect("lock poisoned");
            told.sync_failed.get_or_insert((e.kind(), e.to_string()));
            StorageError::SyncFailed(e)
        })
    }

    /// Tell the store that the sync of segment file `file` went through.
    fn note_synced(&self, file: u32) {
        self.told.lock().expect("lock poisoned").synced.push(file);
    }
}

/// A checkpoint's hold on its store: the one slot for a checkpoint in
/// flight, and the lock on the directory, which stays held until the
/// checkpoint is gone even when the store is dropped first, so that no other
/// store sweeps or reuses the files being written. Released on drop.
struct Lease {
    flight: Arc<Flight>,
    #[expect(dead_code, reason = "held for the lock, which goes with the handle")]
    lock: Option<Arc<File>>,
}

impl Lease {
    /// The slot of `flight`, or `None` while a checkpoint holds it.
    fn take(flight: &Arc<Flight>, lock: Option<Arc<File>>) -> Option<Self> {
        flight
            .busy
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()?;
        Some(Self {
            flight: Arc::clone(flight),
            lock,
        })
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.flight.busy.store(false, Ordering::Release);
    }
}

/// A key file a checkpoint writes, with the records it holds: copied when
/// the checkpoint froze, since the store goes on adding records to its own.
struct NewKeyFile {
    key_file: KeyFile,
    records: Vec<(Key, u64)>,
}

/// What a checkpoint froze: everything [`Checkpoint::write`] needs, owned,
/// so that the write holds no borrow of the store.
struct Frozen {
    dir: PathBuf,
    /// The catalog as it stood: its parts, which are handles on its
    /// segments, so that a merge since then does not free the postings
    /// being written; its liveness; and what it knows of removals.
    catalog: Catalog,
    /// The generation of the manifest on disk, as the store knew it, and
    /// the one the checkpoint's manifest gets.
    on_disk: Option<u64>,
    generation: u64,
    /// The file id of the first part that has no file: those parts get ids
    /// from here on, in order.
    first_file: u32,
    /// The id the next segment file gets, as the manifest records it.
    next_file: u32,
    /// The key files the manifest names, and the records of the ones among
    /// them that this checkpoint writes.
    key_files: Vec<KeyFile>,
    new_keys: Vec<NewKeyFile>,
    /// The files of the catalog that merges wrote and no save has synced.
    unsynced: Vec<u32>,
    /// The files the manifest on disk names.
    named: Vec<u32>,
    /// The directories made for the store, for its first save.
    made: usize,
    store_id: u128,
    metadata: Vec<u8>,
    kept: Vec<Section>,
    faults: Faults,
}

/// A catalog frozen at a point in time, to be written without holding the
/// store: the first of the three steps of a save.
///
/// [`CatalogStore::checkpoint`] freezes the catalog (a clone, which shares
/// its segments), its liveness, the owner's metadata, the key records not
/// saved yet and the ids of the files to write. [`Checkpoint::write`] writes
/// the segment and key files and the manifest, on any thread, with no borrow
/// of the store, which meanwhile adds, removes, upserts and merges as it did
/// before. [`CatalogStore::finish`] then renames the manifest into place,
/// which makes the checkpoint the catalog on disk.
///
/// The manifest describes the catalog exactly as it was when the checkpoint
/// froze, with the metadata set before then. A change made after the freeze
/// is not in it, and is in the next checkpoint's.
///
/// A store has one checkpoint in flight at a time: from `checkpoint` until
/// the [`Written`] it makes has been finished, or it or the `Written` is
/// dropped. Dropping one leaves the directory's catalog as it was; the files
/// already written stay until the next save removes them.
///
/// The checkpoint keeps the segments it froze alive: a heap segment that a
/// merge since then replaced is freed when the checkpoint is gone. It also
/// keeps the directory locked until then, if the store is dropped first.
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
#[must_use = "a checkpoint holds its store's one slot until it is written and finished, or dropped"]
pub struct Checkpoint {
    lease: Lease,
    frozen: Frozen,
}

impl fmt::Debug for Checkpoint {
    /// Counted rather than listed: a part and a record each.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Checkpoint")
            .field("generation", &self.frozen.generation)
            .field("segments", &self.frozen.catalog.segment_count())
            .field("references", &self.frozen.catalog.reference_count())
            .finish_non_exhaustive()
    }
}

/// A part of the frozen catalog and the part it became when it was written
/// to a segment file.
struct Moved {
    /// The part as it was frozen, which holds the segment on the heap.
    frozen: Part,
    /// The same part, holding the mapping of its file.
    written: Part,
}

/// What a write made, apart from the lease.
struct Done {
    /// The generation of the manifest, which `finish` renames into place.
    generation: u64,
    /// The ids below this one have their key records saved.
    keys_saved: u32,
    /// The key files the manifest names.
    key_files: Vec<KeyFile>,
    /// The files the manifest names.
    named: Vec<u32>,
    /// The parts written to files: the store's catalog may still hold the
    /// part that was written, and then holds the file's mapping from
    /// `finish` on.
    moved: Vec<Moved>,
    files_written: usize,
    bytes_written: u64,
    /// The faults the write did not use, for the steps of `finish`.
    faults: Faults,
}

/// A checkpoint written and not yet the catalog on disk: every file it
/// names is durable, and its manifest waits under a temporary name for
/// [`CatalogStore::finish`].
///
/// Dropping it leaves the directory's catalog as it was, and the next save
/// removes its files.
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
#[must_use = "a checkpoint that is written and not finished is not saved"]
pub struct Written {
    lease: Lease,
    done: Done,
}

impl fmt::Debug for Written {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Written")
            .field("generation", &self.done.generation)
            .field("files_written", &self.done.files_written)
            .field("bytes_written", &self.done.bytes_written)
            .finish_non_exhaustive()
    }
}

/// What a finished checkpoint left to clear: the files that neither the new
/// manifest nor the catalog names, and the heap segments that the checkpoint
/// wrote to files. [`CatalogStore::finish_deferred`] returns it, for a
/// thread other than the store's to clear.
///
/// Clearing it removes files and frees memory, and takes time in proportion
/// to both: unlinking a segment file of gigabytes, or freeing a segment of
/// hundreds of megabytes, costs milliseconds. Dropping it without
/// [`Leftovers::clear`] frees the segments and removes no file; the next
/// save lists the files again.
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
#[must_use = "the files are removed by `clear`, or by the next save"]
pub struct Leftovers {
    files: Vec<PathBuf>,
    /// The parts of the frozen catalog that held their segments on the
    /// heap: the last handles on those segments, unless a reader holds one.
    segments: Vec<Part>,
}

impl Leftovers {
    /// Remove the files and free the segments. A file that cannot be removed
    /// (Windows refuses while a mapping holds it) stays for the next save,
    /// which lists it again. Returns the number of files removed.
    #[must_use]
    pub fn clear(self) -> usize {
        // The segments go at the end of the call, with `self`.
        remove_files(&self.files)
    }
}

impl fmt::Debug for Leftovers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Leftovers")
            .field("files", &self.files.len())
            .field("segments", &self.segments.len())
            .finish()
    }
}

// A checkpoint is written on a thread of its own, what it wrote goes back to
// the store's, and what it left is cleared on another.
#[cfg(target_has_atomic = "ptr")]
const _: () = {
    const fn assert_send<T: Send>() {}
    assert_send::<Checkpoint>();
    assert_send::<Written>();
    assert_send::<Leftovers>();
};

impl CatalogStore {
    /// Freeze the catalog for a save that is written elsewhere: the first
    /// of the three steps [`CatalogStore::save`] takes in a row.
    ///
    /// Costs a clone of the catalog (a handle per segment and a byte per
    /// reference id), a copy of the key records the next manifest adds to
    /// its key files, and the lists of files; it reads and writes no file.
    /// The ids of the files the checkpoint writes are reserved here, so the
    /// merges that run before it is written take later ones.
    ///
    /// See [`Checkpoint`] for what is frozen and what the store may do
    /// meanwhile. A merge that joins segments the checkpoint froze neither
    /// removes their files nor frees their postings while it needs them.
    ///
    /// # Errors
    ///
    /// - [`StorageError::CheckpointInFlight`]: the last checkpoint is
    ///   neither finished nor dropped.
    /// - [`StorageError::SyncFailed`]: a sync failed in an earlier save or
    ///   write of this store, which saves nothing more. Open the directory
    ///   again.
    /// - [`StorageError::Io`]: the segment file ids or the manifest
    ///   generation are used up.
    pub fn checkpoint(&mut self) -> Result<Checkpoint, StorageError> {
        self.refuse_after_failed_sync()?;
        // The write buffer is in memory only: what a save holds of it is a
        // segment.
        self.flush()?;
        let lease =
            Lease::take(&self.flight, self.lock.clone()).ok_or(StorageError::CheckpointInFlight)?;
        let catalog = self.catalog.clone();
        let first_file = self.next_file;
        let without_file = catalog
            .parts()
            .iter()
            .filter(|part| part.file().is_none())
            .count();
        let mut next_file = u32::try_from(without_file)
            .ok()
            .and_then(|n| first_file.checked_add(n))
            .ok_or_else(|| io::Error::other("the segment file ids are used up"))?;
        let (key_files, new_keys) = plan_keys(
            &self.keys,
            &self.key_files,
            self.keys_saved,
            catalog.reference_count() as u32,
            &mut next_file,
        )?;
        let generation = match self.on_disk {
            None => 1,
            Some(g) => g
                .checked_add(1)
                .ok_or_else(|| io::Error::other("the manifest generation is exhausted"))?,
        };
        // Nothing fails from here on, so a failed freeze reserves no id.
        self.next_file = next_file;
        self.pinned = files_of(&catalog);
        Ok(Checkpoint {
            lease,
            frozen: Frozen {
                dir: self.dir.clone(),
                catalog,
                on_disk: self.on_disk,
                generation,
                first_file,
                next_file,
                key_files,
                new_keys,
                unsynced: self.unsynced.clone(),
                named: self.named.clone(),
                made: self.made,
                store_id: self.store_id,
                metadata: self.metadata.clone(),
                kept: self.kept.clone(),
                faults: core::mem::take(&mut self.faults),
            },
        })
    }

    /// Make a written checkpoint the catalog on disk: the last of the three
    /// steps [`CatalogStore::save`] takes in a row.
    ///
    /// Renames the manifest into place, which is where the save takes
    /// effect, syncs the directory, adopts the segment files in the store's
    /// catalog for the heap segments the checkpoint wrote, and removes the
    /// segment files that neither the new manifest nor the catalog as it
    /// stands names (one that cannot be removed, because Windows refuses
    /// while a mapping holds it, is tried again by the next save). It reads
    /// the generation of the manifest on disk before it renames, and writes
    /// no segment. What it costs besides a rename and a directory sync is
    /// in proportion to what the checkpoint made unneeded: unlinking the
    /// files the new manifest replaces, and freeing the heap segments it
    /// wrote to files; [`CatalogStore::finish_deferred`] leaves those to
    /// another thread.
    ///
    /// A heap segment the checkpoint wrote becomes a mapping of its file
    /// in the store's catalog if the catalog still holds it; one that a
    /// merge replaced since the freeze is gone from the catalog, and its
    /// file stays, named by the new manifest, until a later save replaces
    /// that. What the merges since the freeze made stays as it is: a
    /// segment on the heap is written by the next checkpoint, once.
    ///
    /// After a crash at any point of the three steps the directory opens as
    /// the catalog of the last checkpoint whose manifest was renamed.
    ///
    /// Returns what the save did, as [`CatalogStore::save`] does.
    ///
    /// # Errors
    ///
    /// - [`StorageError::Conflict`]: the manifest on disk is not the one this
    ///   store read or wrote last: another writer has the directory. The
    ///   checkpoint is not saved; stop this store.
    /// - [`StorageError::SyncFailed`]: the sync of the directory after the
    ///   rename failed. The checkpoint is the catalog on disk and in this
    ///   store, which saves nothing more; open the directory again.
    /// - [`StorageError::Io`]: the rename or the sync failed, or `written`
    ///   is of another store. In the first two the catalog on disk is as it
    ///   was; the files the checkpoint wrote stay for the next save to
    ///   remove.
    pub fn finish(&mut self, written: Written) -> Result<Saved, StorageError> {
        let (saved, leftovers) = self.finish_deferred(written)?;
        let _ = leftovers.clear();
        Ok(saved)
    }

    /// [`CatalogStore::finish`] without the part of it that grows with the
    /// data: it lists the files to remove and keeps the heap segments to free
    /// in a [`Leftovers`], and leaves both to whoever calls
    /// [`Leftovers::clear`], on any thread. What is left to the store's
    /// thread is the generation check, a rename, a directory sync and a
    /// directory listing.
    ///
    /// # Errors
    ///
    /// As [`CatalogStore::finish`]. A failure after the manifest was
    /// renamed returns no `Leftovers`: the next save clears what it would
    /// have held.
    pub fn finish_deferred(
        &mut self,
        written: Written,
    ) -> Result<(Saved, Leftovers), StorageError> {
        let Written { lease, done } = written;
        if !Arc::ptr_eq(&lease.flight, &self.flight) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the checkpoint is of another store",
            )
            .into());
        }
        self.faults.absorb(done.faults);
        let temp = self.dir.join(MANIFEST_TEMP);
        // The generation is read again right before the rename: writing the
        // segments can take long enough for another writer to save.
        let renamed = unchanged(&self.dir, self.on_disk)
            .and_then(|()| Ok(fs::rename(&temp, self.dir.join(MANIFEST))?));
        if let Err(e) = renamed {
            let _ = fs::remove_file(&temp);
            return Err(e);
        }
        // The rename is where a save takes effect: the catalog on disk is
        // the checkpoint's from here on, whatever fails after it.
        self.on_disk = Some(done.generation);
        self.keys_saved = done.keys_saved;
        self.key_files = done.key_files;
        self.named = done.named;
        self.pinned = Vec::new();
        self.absorb_flight();
        for Moved { frozen, written } in &done.moved {
            let held = self
                .catalog
                .parts_mut()
                .iter_mut()
                .find(|part| part.shares(frozen));
            if let Some(part) = held {
                part.adopt_file(written);
            }
        }
        self.faults.stop_at(Stop::AfterRename)?;
        let synced = self.faults.sync().and_then(|()| sync_dir(&self.dir));
        self.note_sync(synced)?;
        self.faults.stop_at(Stop::BeforeDeletions)?;
        let mut keep = files_of(&self.catalog);
        keep.extend_from_slice(&self.named);
        let leftovers = Leftovers {
            files: unneeded(&self.dir, &keep, &self.merging),
            segments: done.moved.into_iter().map(|moved| moved.frozen).collect(),
        };
        let saved = Saved {
            generation: done.generation,
            files_written: done.files_written,
            bytes_written: done.bytes_written,
        };
        Ok((saved, leftovers))
    }

    /// Learn what writes of this store told it: files they synced, and a
    /// sync that failed.
    pub(super) fn absorb_flight(&mut self) {
        let (failed, synced) = self.flight.ask();
        if let Some(failed) = failed {
            self.sync_failed.get_or_insert(failed);
        }
        self.unsynced.retain(|file| !synced.contains(file));
    }

    /// The error of a save after a sync failed, as every save after it
    /// reports it.
    pub(super) fn refuse_after_failed_sync(&mut self) -> Result<(), StorageError> {
        self.absorb_flight();
        match &self.sync_failed {
            Some((kind, message)) => Err(StorageError::SyncFailed(io::Error::new(
                *kind,
                alloc::format!("a sync failed in an earlier save of this store: {message}"),
            ))),
            None => Ok(()),
        }
    }
}

impl Checkpoint {
    /// Write the checkpoint to its directory and make it durable: the second
    /// of the three steps [`CatalogStore::save`] takes in a row. Runs on any
    /// thread, and takes as long as writing the segments takes.
    ///
    /// The segment files merges wrote since the last save are synced, and
    /// every segment that has no file is written to its temporary name,
    /// synced and renamed into place, and mapped; then the key records not
    /// saved yet are written to key files the same way, the directory is
    /// synced (on Unix), and the manifest is written to `MANIFEST.tmp` and
    /// synced. The manifest is not in place: [`CatalogStore::finish`] renames
    /// it. Until then the directory opens as the catalog of the last
    /// checkpoint that finished, and the store's own state is untouched.
    ///
    /// # Errors
    ///
    /// - [`StorageError::Io`]: writing or renaming a file failed. The files
    ///   this write made are removed, the catalog on disk is as it was, and
    ///   the store is as it was too; a later [`CatalogStore::checkpoint`]
    ///   writes every segment again, whichever this one finished.
    /// - [`StorageError::Conflict`]: the manifest on disk is not the one
    ///   the store read or wrote last, or a file of a name this was to
    ///   write is there: another writer has the directory. Stop the store.
    /// - [`StorageError::SyncFailed`]: a sync of a file a merge wrote or of
    ///   the directory failed. The store refuses every save and checkpoint
    ///   from now on, as for a failed sync in [`CatalogStore::save`]; open
    ///   the directory again.
    pub fn write(self) -> Result<Written, StorageError> {
        let Self { lease, frozen } = self;
        let dir = frozen.dir.clone();
        let mut created = Vec::new();
        match frozen.write(&lease.flight, &mut created) {
            Ok(done) => Ok(Written { lease, done }),
            Err(e) => {
                // The lease is released only after this: the next checkpoint
                // writes a manifest under the name this one is removing.
                for name in created {
                    let _ = fs::remove_file(name);
                }
                let _ = fs::remove_file(dir.join(MANIFEST_TEMP));
                Err(e)
            }
        }
    }
}

impl Frozen {
    /// The steps of [`Checkpoint::write`]; `created` lists the files made
    /// so far, for the caller to remove if this fails.
    fn write(mut self, flight: &Flight, created: &mut Vec<PathBuf>) -> Result<Done, StorageError> {
        // Another writer may have saved since the freeze; that is learned
        // here, before the segments are written, and again before the rename.
        unchanged(&self.dir, self.on_disk)?;
        self.sync_merged(flight)?;
        let (parts, moved) = self.write_segments(created)?;
        self.faults.stop_at(Stop::AfterSegments)?;
        self.write_keys(created)?;
        // The renames of the segment and key files are made durable before
        // a manifest names them.
        let synced = self.faults.sync().and_then(|()| sync_dir(&self.dir));
        flight.note_sync(synced)?;
        if self.on_disk.is_none() {
            // A directory's first save also makes the directory's own entry
            // durable, and those of the directories made above it, or a
            // crash could lose the directory with its catalog.
            flight.note_sync(sync_parents(&self.dir, self.made))?;
        }
        let entries = entries(&self.dir, &parts, self.catalog.removals())?;
        // The files the last manifest did not name: what this save makes
        // part of the catalog on disk.
        let new = entries
            .iter()
            .map(|entry| (entry.file, entry.bytes))
            .chain(
                self.key_files
                    .iter()
                    .map(|key_file| (key_file.file, key_file.bytes)),
            )
            .filter(|(file, _)| !self.named.contains(file));
        let (files_written, bytes_written) =
            new.fold((0, 0), |(files, bytes), (_, len)| (files + 1, bytes + len));
        let named = named_files(&entries, &self.key_files);
        let manifest = Manifest {
            version: manifest::VERSION,
            store_id: self.store_id,
            metadata: self.metadata,
            generation: self.generation,
            reference_count: self.catalog.reference_count() as u64,
            next_file: self.next_file,
            ref_coding: self.catalog.ref_coding(),
            live: live_bitmap(self.catalog.live_table()),
            entries,
            key_files: self.key_files,
            unknown: self.kept,
        };
        let temp = self.dir.join(MANIFEST_TEMP);
        write_file(&mut self.faults, &temp, true, |out| manifest.write(out))?;
        self.faults.stop_at(Stop::AfterTempManifest)?;
        Ok(Done {
            generation: self.generation,
            keys_saved: self.catalog.reference_count() as u32,
            key_files: manifest.key_files,
            named,
            moved,
            files_written,
            bytes_written,
            faults: self.faults,
        })
    }

    /// Sync the segment files that merges wrote since the last save: a
    /// manifest is about to name them. The store hears of each one synced,
    /// so a save that fails later does not sync it again.
    fn sync_merged(&mut self, flight: &Flight) -> Result<(), StorageError> {
        for &file in &self.unsynced {
            let path = self.dir.join(manifest::segment_name(file));
            flight.note_sync(self.faults.sync().and_then(|()| sync_file(&path)))?;
            flight.note_synced(file);
        }
        Ok(())
    }

    /// Give every segment that has none a file of its own, and map the
    /// file. Returns the parts as they now stand, and for each one written
    /// the part it was written from.
    fn write_segments(
        &mut self,
        created: &mut Vec<PathBuf>,
    ) -> Result<(Vec<Part>, Vec<Moved>), StorageError> {
        let mut parts = self.catalog.parts().to_vec();
        let mut moved = Vec::new();
        let mut file = self.first_file;
        for part in &mut parts {
            if part.file().is_some() {
                continue;
            }
            let frozen = part.clone();
            let (mapped, ids) =
                write_segment(&self.dir, &mut self.faults, &part.segment, file, created)?;
            part.move_to_file(mapped, ids, file);
            moved.push(Moved {
                frozen,
                written: part.clone(),
            });
            file += 1;
        }
        Ok((parts, moved))
    }

    /// Write the key files this checkpoint adds.
    fn write_keys(&mut self, created: &mut Vec<PathBuf>) -> Result<(), StorageError> {
        for NewKeyFile { key_file, records } in core::mem::take(&mut self.new_keys) {
            let name = self.dir.join(key_file.file_name());
            let temp = self.dir.join(manifest::temp_name(key_file.file));
            free(&name)?;
            write_file(&mut self.faults, &temp, true, |out| {
                keys::write(out, key_file.first, &records)
            })?;
            publish(&temp, &name)?;
            created.push(name);
        }
        Ok(())
    }
}

/// The key files the next manifest names, and the ones among them to write.
/// The records of the ids `from..to` go to key files, one for each run of
/// ids with records; a run joins the key file before it once it holds half
/// as many records as that file or more, so the files stay few and a record
/// is written again a few times at most. The file ids come from
/// `next_file`.
fn plan_keys(
    keys: &Keys,
    saved: &[KeyFile],
    from: u32,
    to: u32,
    next_file: &mut u32,
) -> Result<(Vec<KeyFile>, Vec<NewKeyFile>), StorageError> {
    let mut files = saved.to_vec();
    let mut added = Vec::new();
    let mut id = from;
    while id < to {
        if keys.record(id).is_none() {
            id += 1;
            continue;
        }
        let mut first = id;
        while id < to && keys.record(id).is_some() {
            id += 1;
        }
        while let Some(last) = files.last()
            && last.end() == u64::from(first)
            && u64::from(id - first) * 2 >= u64::from(last.count)
        {
            first = last.first;
            files.pop();
        }
        let file = *next_file;
        *next_file = file
            .checked_add(1)
            .ok_or_else(|| io::Error::other("the file ids are used up"))?;
        let key_file = KeyFile::new(file, first, id - first);
        files.push(key_file);
        added.push(NewKeyFile {
            key_file,
            records: keys.records(first, id),
        });
    }
    Ok((files, added))
}

/// Write `segment` as segment file `file` of `dir` and map it. The range
/// is the one the file holds, which can be narrower than the part's.
pub(super) fn write_segment(
    dir: &Path,
    faults: &mut Faults,
    segment: &Segment,
    file: u32,
    created: &mut Vec<PathBuf>,
) -> Result<(Segment, Option<(u32, u32)>), StorageError> {
    let name = dir.join(manifest::segment_name(file));
    let temp = dir.join(manifest::temp_name(file));
    free(&name)?;
    write_file(faults, &temp, true, |out| segment.write_to(out))?;
    publish(&temp, &name)?;
    created.push(name.clone());
    // This process wrote the file a moment ago, so it is mapped without a
    // second read of its postings.
    map_segment(&name, true).inspect_err(|_| {
        let _ = fs::remove_file(&name);
    })
}

/// The manifest entries of `parts`, whose removals are `removals`.
fn entries(
    dir: &Path,
    parts: &[Part],
    removals: impl Iterator<Item = Removals>,
) -> Result<Vec<ManifestEntry>, StorageError> {
    let mut entries = Vec::with_capacity(parts.len());
    for (part, removals) in parts.iter().zip(removals) {
        let Some(file) = part.file() else {
            return Err(io::Error::other("a segment of the catalog has no file").into());
        };
        // The length is read here rather than remembered, so a file that
        // someone removed stops the save before the manifest names it.
        let meta = fs::metadata(dir.join(manifest::segment_name(file)))?;
        entries.push(ManifestEntry {
            file,
            bytes: meta.len(),
            keys: part.segment.hash_count() as u64,
            postings: part.segment.len() as u64,
            ids: (!part.segment.is_empty()).then_some(part.ids),
            removals: removals.0,
        });
    }
    Ok(entries)
}
