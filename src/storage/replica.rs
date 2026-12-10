//! Copies of a catalog directory (`mmap`): [`sync`] brings a replica's
//! directory up to a source directory, and [`prune`] removes the segment files
//! its manifest no longer names.
//!
//! A replica serves searches from its own directory, mapped with
//! [`Catalog::map_dir_trusted`](crate::Catalog::map_dir_trusted), and refreshes
//! it from a directory the writer's [`CatalogStore`](crate::CatalogStore) saves
//! to (a shared volume, or a local copy of what an object store holds):
//!
//! ```no_run
//! # fn main() -> Result<(), hashtally::StorageError> {
//! use hashtally::{Catalog, replica};
//!
//! let synced = replica::sync("/mnt/primary/catalog", "/var/lib/replica/catalog")?;
//! if synced.manifest_replaced {
//!     // Every file was checked as it was copied.
//!     let catalog = Catalog::map_dir_trusted("/var/lib/replica/catalog")?;
//!     catalog.warm_references();
//!     // ... swap `catalog` in for searches, drop the old one, then:
//!     replica::prune("/var/lib/replica/catalog")?;
//! }
//! # Ok(())
//! # }
//! ```
//!
//! A replica's directory is an ordinary catalog directory: promoting a
//! replica to writer is [`CatalogStore::open`](crate::CatalogStore::open) on it.

use std::fs;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;

use crate::StorageError;
use crate::storage::keys::{self, KeyFile, Keys};
use crate::storage::manifest::{self, MANIFEST, MANIFEST_TEMP, ManifestEntry};
use crate::storage::snapshot::{FOOTER, SegmentShape, live_of_bitmap, map_segment};
use crate::storage::store::{
    Attempt, attempt, exhausted, levels_to_make, lock_catalog, lock_dir, named_files, sweep,
    sync_dir, sync_file, sync_parents,
};

/// Times a sync starts over because a segment file the source's manifest
/// names was gone: the source's writer saved in between.
const RETRIES: usize = 8;

/// What [`sync`] did.
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Synced {
    /// The generation of the manifest the replica now holds, the source's.
    pub generation: u64,
    /// The store id of that manifest ([`Manifest::store_id`](crate::Manifest::store_id)),
    /// `None` for a source of hashtally 0.1. A different id than at the
    /// last sync means the source's catalog was created again from
    /// nothing, and the generation started over with it.
    pub store_id: Option<u128>,
    /// Segment files copied; the others were in the replica already.
    pub files_copied: usize,
    /// Bytes of the segment files copied.
    pub bytes_copied: u64,
    /// `false` when the replica's manifest was already the source's, byte
    /// for byte: the catalog did not change, and nothing need be reloaded.
    pub manifest_replaced: bool,
}

/// Bring the catalog directory `dst` up to the catalog of `src`, making
/// `dst` if it does not exist.
///
/// The manifest of `src` is read, every segment file it names that `dst`
/// lacks is copied, and the manifest is written last, through a temporary
/// name and a rename. A process that maps `dst` meanwhile sees the
/// catalog before the sync or the one after it, never a mix:
///
/// 1. Each segment file is copied to a temporary name, synced, mapped and
///    checked with every check of
///    [`Segment::map_from`](crate::Segment::map_from) and against its
///    manifest entry, and only then renamed into place. A replica can
///    therefore map `dst` with
///    [`Catalog::map_dir_trusted`](crate::Catalog::map_dir_trusted).
/// 2. A file already in `dst` is kept when its length and its footer (the
///    checksums of its contents) are the source file's, and copied again
///    otherwise. A source directory created again from nothing gives its
///    files the same names as before with other contents; when such a
///    file must be replaced, `dst`'s manifest is removed first, so that no
///    reader pairs the old manifest with a new file. Until the sync
///    finishes, `dst` then holds no catalog.
/// 3. The directory is synced, then the manifest is copied and renamed
///    over `dst`'s, and the directory is synced again (on Unix).
///
/// Nothing is removed: the files the new manifest no longer names stay
/// until [`prune`], since a catalog mapped from the old manifest may still
/// be serving searches.
///
/// The source may be a directory its writer is saving to. A segment file
/// that its manifest named and the writer removed before the copy makes
/// the sync start over from the newer manifest, a few times. The manifest
/// copied is always the source's, so a source restored from an older
/// backup takes `dst` back with it.
///
/// `sync` holds `dst`'s lock while it runs, as a
/// [`CatalogStore`](crate::CatalogStore) does: it fails rather than write
/// a directory that a store or another sync is writing.
///
/// # Errors
///
/// [`StorageError::Io`] for any error reading `src` or writing `dst`,
/// [`StorageError::Locked`] when another store or sync holds `dst`'s lock,
/// and the errors of [`Manifest::from_bytes`](crate::Manifest::from_bytes) and
/// [`Segment::map_from`](crate::Segment::map_from) for a manifest or a
/// segment file of `src` that does not read. A sync that fails leaves the
/// catalog of `dst` as it was, or none if it had begun to replace files of
/// a recreated source; the files it finished stay for the next sync.
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
pub fn sync(src: impl AsRef<Path>, dst: impl AsRef<Path>) -> Result<Synced, StorageError> {
    let (src, dst) = (src.as_ref(), dst.as_ref());
    let made = levels_to_make(dst);
    fs::create_dir_all(dst)?;
    let _lock = lock_dir(dst)?;
    let mut gone = None;
    for _ in 0..RETRIES {
        let bytes = fs::read(src.join(MANIFEST))?;
        // Without the liveness table, a byte per id that a copy never
        // looks at.
        let manifest::Segments {
            generation,
            store_id,
            entries,
            key_files,
        } = manifest::read_segments(&bytes)?;
        let named: alloc::vec::Vec<Named<'_>> = entries
            .iter()
            .map(Named::Segment)
            .chain(key_files.iter().map(Named::Keys))
            .collect();
        let (files_copied, bytes_copied) = match copy_segments(src, dst, &named)? {
            Ok(copied) => copied,
            Err(e) => {
                gone = Some(e);
                continue;
            }
        };
        // The renames of the files are made durable before a manifest
        // names them.
        sync_dir(dst)?;
        // Each key file was checked on its own; a new manifest is also
        // checked against them, as a load does, so that a sync never leaves
        // a replica that does not open.
        if !key_files.is_empty() && !holds_manifest(dst, &bytes)? {
            check_keys(dst, &bytes)?;
        }
        let manifest_replaced = put_manifest(dst, &bytes, made)?;
        return Ok(Synced {
            generation,
            store_id,
            files_copied,
            bytes_copied,
            manifest_replaced,
        });
    }
    Err(exhausted(
        gone,
        "a segment file the source's manifest names is missing",
    ))
}

/// Remove from the catalog directory `dir` every segment file its manifest
/// does not name, and every temporary file a crash left. Returns the
/// number of files removed.
///
/// Call it once no catalog mapped from an older manifest of `dir` is
/// alive. On Unix a removed file stays readable through a mapping that
/// holds it, so a search on such a catalog still finishes; on Windows a
/// mapped file cannot be removed, and stays for the next call. Files of any
/// other name are left alone.
///
/// A [`CatalogStore`](crate::CatalogStore) prunes its own directory at
/// every save; `prune` is for the directories [`sync`] writes. It holds
/// `dir`'s lock while it runs.
///
/// # Errors
///
/// [`StorageError::Io`] when `dir` has no manifest (`NotFound`: nothing
/// is removed from a directory without a catalog) or cannot be read,
/// [`StorageError::Locked`] when a store or a sync holds the lock, and the errors
/// of [`Manifest::from_bytes`](crate::Manifest::from_bytes) for a manifest
/// that does not read.
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
pub fn prune(dir: impl AsRef<Path>) -> Result<usize, StorageError> {
    let dir = dir.as_ref();
    // A directory that is no catalog is not given a lock file either.
    let _lock = lock_catalog(dir)?;
    let segments = manifest::read_segments(&fs::read(dir.join(MANIFEST))?)?;
    let keep = named_files(&segments.entries, &segments.key_files);
    Ok(sweep(dir, &keep))
}

/// Whether `dst`'s manifest is `bytes` already.
fn holds_manifest(dst: &Path, bytes: &[u8]) -> io::Result<bool> {
    match fs::read(dst.join(MANIFEST)) {
        Ok(held) => Ok(held == bytes),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// Check the key files in `dst` against the manifest `bytes` as a load
/// does: one live reference per key, the one of its latest record.
fn check_keys(dst: &Path, bytes: &[u8]) -> Result<(), StorageError> {
    let manifest = manifest::read(bytes)?;
    let live = live_of_bitmap(&manifest.live, manifest.reference_count as usize);
    let mut files = alloc::vec::Vec::with_capacity(manifest.key_files.len());
    for key_file in &manifest.key_files {
        let held = fs::read(dst.join(key_file.file_name()))?;
        files.push((key_file.first, keys::read(&held, key_file)?));
    }
    Keys::from_files(files, &live).map(drop)
}

/// A file a manifest names, which a copy is checked against.
#[derive(Clone, Copy)]
enum Named<'a> {
    Segment(&'a ManifestEntry),
    Keys(&'a KeyFile),
}

impl Named<'_> {
    fn file(self) -> u32 {
        match self {
            Named::Segment(entry) => entry.file,
            Named::Keys(key_file) => key_file.file,
        }
    }

    fn name(self) -> alloc::string::String {
        match self {
            Named::Segment(entry) => entry.file_name(),
            Named::Keys(key_file) => key_file.file_name(),
        }
    }

    /// The length the manifest declares.
    fn bytes(self) -> u64 {
        match self {
            Named::Segment(entry) => entry.bytes,
            Named::Keys(key_file) => key_file.bytes,
        }
    }

    /// Check the copy at `path` fully and against the manifest's entry.
    /// A segment is mapped and dropped again: Windows refuses to rename a
    /// mapped file.
    fn check(self, path: &Path) -> Result<(), StorageError> {
        match self {
            Named::Segment(entry) => {
                let (segment, ids) = map_segment(path, false)?;
                if entry.mismatch(SegmentShape::of(&segment, ids)).is_some() {
                    return Err(StorageError::Corrupt(
                        "a segment does not match its manifest entry",
                    ));
                }
                Ok(())
            }
            Named::Keys(key_file) => keys::read(&fs::read(path)?, key_file).map(drop),
        }
    }
}

/// Copy into `dst` every file of `named`, a manifest's segment and key
/// files, that `dst` lacks, and return how many files and bytes were
/// copied. `Ok(Err(_))` when a source file is gone: the source's writer
/// saved after its manifest was read.
fn copy_segments(
    src: &Path,
    dst: &Path,
    named: &[Named<'_>],
) -> Result<Attempt<(usize, u64)>, StorageError> {
    let (mut files, mut bytes) = (0, 0);
    let mut manifest_removed = false;
    for &entry in named {
        let name = entry.name();
        let from = src.join(&name);
        // The length first: a file that is not the one its entry describes
        // is not copied whole to find that out.
        match attempt(fs::metadata(&from))? {
            Err(gone) => return Ok(Err(gone)),
            Ok(meta) if meta.len() == entry.bytes() => {}
            Ok(_) => {
                return Err(StorageError::Corrupt(
                    "a segment file is not the length its manifest entry declares",
                ));
            }
        }
        let source_tail = match attempt(tail(&from, entry.bytes()))? {
            Ok(tail) => tail,
            Err(gone) => return Ok(Err(gone)),
        };
        let to = dst.join(&name);
        let held = match fs::metadata(&to) {
            Ok(meta) => {
                Some(meta.len() == entry.bytes() && tail(&to, entry.bytes())? == source_tail)
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e.into()),
        };
        match held {
            Some(true) => continue,
            // A file of this name with other contents: the source was
            // created again. The manifest that names the old file goes
            // before the file does.
            Some(false) if !manifest_removed => {
                remove_manifest(dst)?;
                manifest_removed = true;
            }
            _ => {}
        }
        if let Err(gone) = copy_segment(&from, dst, &name, entry)? {
            return Ok(Err(gone));
        }
        files += 1;
        bytes += entry.bytes();
    }
    Ok(Ok((files, bytes)))
}

/// Copy the file `from` to `dst` under a temporary name, check it fully
/// and against `entry`, and rename it to `name`. `Ok(Err(_))` when the
/// source file is gone.
fn copy_segment(
    from: &Path,
    dst: &Path,
    name: &str,
    entry: Named<'_>,
) -> Result<Attempt<()>, StorageError> {
    let temp = dst.join(manifest::temp_name(entry.file()));
    let checked = (|| {
        let copied = match attempt(copy_synced(from, &temp))? {
            Ok(copied) => copied,
            Err(gone) => return Ok(Err(gone)),
        };
        if copied != entry.bytes() {
            return Err(StorageError::Corrupt(
                "a segment file is not the length its manifest entry declares",
            ));
        }
        entry.check(&temp)?;
        Ok(Ok(()))
    })();
    let renamed = match checked {
        Ok(Ok(())) => fs::rename(&temp, dst.join(name))
            .map(Ok)
            .map_err(Into::into),
        other => other,
    };
    if !matches!(renamed, Ok(Ok(()))) {
        let _ = fs::remove_file(&temp);
    }
    renamed
}

/// Copy the file `from` into a new file `to`, sync it, and return the
/// bytes copied.
///
/// Not `fs::copy`, which gives the copy the source's permissions: a source
/// without write permission (a read-only backup or mount) would give a copy
/// that could not be opened again to sync it. The copy is synced through
/// the handle that wrote it instead.
fn copy_synced(from: &Path, to: &Path) -> io::Result<u64> {
    let mut source = fs::File::open(from)?;
    let mut out = fs::File::create(to)?;
    let copied = io::copy(&mut source, &mut out)?;
    out.sync_all()?;
    Ok(copied)
}

/// Write `bytes` as the manifest of `dst` unless it is that already, and
/// say whether it was written.
fn put_manifest(dst: &Path, bytes: &[u8], made: usize) -> io::Result<bool> {
    match fs::read(dst.join(MANIFEST)) {
        Ok(held) if held == bytes => return Ok(false),
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    // The directory's own entry is made durable before a manifest makes it
    // a catalog, and those of the `made` directories above it: `sync` may
    // have just made them.
    sync_parents(dst, made)?;
    let temp = dst.join(MANIFEST_TEMP);
    let written = fs::write(&temp, bytes)
        .and_then(|()| sync_file(&temp))
        .and_then(|()| fs::rename(&temp, dst.join(MANIFEST)));
    if let Err(e) = written {
        let _ = fs::remove_file(&temp);
        return Err(e);
    }
    sync_dir(dst)?;
    Ok(true)
}

/// Remove the manifest of `dst`, if it has one, durably.
fn remove_manifest(dst: &Path) -> io::Result<()> {
    match fs::remove_file(dst.join(MANIFEST)) {
        Ok(()) => sync_dir(dst),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// The last bytes of the file `path` of length `len`: its footer, which
/// holds the checksums of everything before it.
fn tail(path: &Path, len: u64) -> io::Result<alloc::vec::Vec<u8>> {
    let mut file = fs::File::open(path)?;
    let n = len.min(FOOTER as u64);
    file.seek(SeekFrom::Start(len - n))?;
    let mut out = alloc::vec![0u8; n as usize];
    file.read_exact(&mut out)?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::test_util::{Rng, TempDir};
    use crate::{Catalog, CatalogStore, Manifest, Posting};
    use alloc::string::String;
    use alloc::vec::Vec;
    use std::path::PathBuf;

    fn rows(rng: &mut Rng) -> Vec<(u32, u32)> {
        (0..20 + rng.below(80))
            .map(|_| (rng.below(70) as u32, rng.below(400) as u32))
            .collect()
    }

    /// Everything a search can see of a catalog.
    fn state(catalog: &Catalog) -> (Vec<Vec<Posting>>, Vec<bool>) {
        (
            catalog.segments().map(|s| s.postings().collect()).collect(),
            (0..catalog.reference_count() as u32)
                .map(|id| catalog.is_live(id))
                .collect(),
        )
    }

    /// The segment files of `dir`, by name.
    fn segment_files(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(dir)
            .expect("the directory")
            .flatten()
            .filter_map(|e| e.file_name().into_string().ok())
            .filter(|n| manifest::segment_id(n).is_some())
            .collect();
        names.sort();
        names
    }

    fn dirs(name: &str) -> (TempDir, PathBuf, PathBuf) {
        let scratch = TempDir::new(name);
        let (src, dst) = (scratch.0.join("src"), scratch.0.join("dst"));
        (scratch, src, dst)
    }

    /// A first sync copies every file; one with nothing new copies nothing
    /// and leaves the manifest; one after a save copies only the new files,
    /// and `prune` then leaves the source's files exactly.
    #[test]
    fn copies_a_directory_and_then_only_what_changed() {
        let mut rng = Rng(0xC0FF_EE15);
        let (_scratch, src, dst) = dirs("replica-sync");
        let mut store = CatalogStore::create(&src).expect("a store");
        store.set_spill_postings(0);
        for _ in 0..12 {
            store.add(rows(&mut rng)).expect("an addition");
        }
        store.save().expect("a save");
        let first = sync(&src, &dst).expect("a sync");
        let files = segment_files(&src);
        assert_eq!(first.files_copied, files.len());
        assert!(first.manifest_replaced);
        assert_eq!(first.generation, 1);
        assert_eq!(segment_files(&dst), files);
        let mapped = Catalog::map_dir_trusted(&dst).expect("the replica");
        assert_eq!(state(&mapped), state(store.catalog()));

        let again = sync(&src, &dst).expect("a second sync");
        assert_eq!((again.files_copied, again.bytes_copied), (0, 0));
        assert!(!again.manifest_replaced);

        for _ in 0..5 {
            store.add(rows(&mut rng)).expect("an addition");
        }
        store.remove(3);
        store.compact_deltas().expect("a compaction");
        store.save().expect("a save");
        let before = segment_files(&dst);
        let after = sync(&src, &dst).expect("a third sync");
        assert!(after.manifest_replaced);
        assert_eq!(after.generation, 2);
        let new: Vec<_> = segment_files(&src)
            .into_iter()
            .filter(|n| !before.contains(n))
            .collect();
        assert_eq!(after.files_copied, new.len());
        let mapped = Catalog::map_dir(&dst).expect("the replica");
        assert_eq!(state(&mapped), state(store.catalog()));
        // The old files stay until a prune, which removes only those.
        assert!(segment_files(&dst).len() >= segment_files(&src).len());
        let stale = segment_files(&dst).len() - segment_files(&src).len();
        // The verifier names them, and nothing else, until they are pruned.
        let report = crate::verify::dir(&dst);
        assert_eq!(report.faults.len(), stale, "{:?}", report.faults);
        assert!(
            report
                .faults
                .iter()
                .all(|fault| fault.kind == crate::verify::FaultKind::Unnamed),
            "{:?}",
            report.faults
        );
        assert_eq!(prune(&dst).expect("a prune"), stale);
        assert_eq!(segment_files(&dst), segment_files(&src));
        let report = crate::verify::dir(&dst);
        assert!(report.is_clean(), "{:?}", report.faults);
        assert_eq!(
            state(&Catalog::map_dir(&dst).expect("the replica")),
            state(&mapped)
        );
    }

    /// A source created again from nothing names its files as the first one
    /// did; the replica copies them again and holds the new catalog.
    #[test]
    fn copies_a_recreated_source_again() {
        let mut rng = Rng(0x5EED_0001);
        let (_scratch, src, dst) = dirs("replica-recreated");
        let mut store = CatalogStore::create(&src).expect("a store");
        let batch: Vec<_> = (0..6).map(|_| rows(&mut rng)).collect();
        store.add_many(batch).expect("a batch");
        store.save().expect("a save");
        let first_id = store.store_id();
        drop(store);
        let first = sync(&src, &dst).expect("a sync");
        assert_eq!(first.store_id, Some(first_id));
        let old = segment_files(&dst);

        fs::remove_dir_all(&src).expect("the source gone");
        let mut store = CatalogStore::create(&src).expect("a new store");
        let batch: Vec<_> = (0..6).map(|_| rows(&mut rng)).collect();
        store.add_many(batch).expect("a batch");
        store.save().expect("a save");
        assert_eq!(segment_files(&src), old, "the same names");
        let synced = sync(&src, &dst).expect("a sync");
        assert_eq!(synced.files_copied, old.len());
        assert!(synced.manifest_replaced);
        // The generation started over; the store id says why.
        assert_eq!(synced.generation, first.generation);
        assert_eq!(synced.store_id, Some(store.store_id()));
        assert_ne!(synced.store_id, first.store_id);
        let mapped = Catalog::map_dir(&dst).expect("the replica");
        assert_eq!(state(&mapped), state(store.catalog()));
    }

    /// A source manifest whose liveness contradicts its key files (a
    /// replaced reference marked live again) is refused before it is
    /// written, so the replica keeps a catalog that opens.
    #[test]
    fn refuses_keys_that_contradict_the_manifest() {
        let mut rng = Rng(0x4B45_5953_0006);
        let (_scratch, src, dst) = dirs("replica-keys");
        let mut store = CatalogStore::create(&src).expect("a store");
        let key = [7u8; 16];
        store.upsert(key, 1, rows(&mut rng)).expect("an upsert");
        store.save().expect("a save");
        sync(&src, &dst).expect("a sync");
        let before = std::fs::read(dst.join(MANIFEST)).expect("the replica's manifest");
        let crate::Upsert::Replaced { old, .. } =
            store.upsert(key, 2, rows(&mut rng)).expect("an upsert")
        else {
            panic!("the key is replaced");
        };
        store.save().expect("a save");
        drop(store);

        // The replaced reference live again, under a valid checksum.
        let mut manifest = Manifest::read(&src).expect("the manifest");
        manifest.live[old as usize / 8] |= 1 << (old % 8);
        let mut bytes = Vec::new();
        manifest.write(&mut bytes).expect("a manifest");
        std::fs::write(src.join(MANIFEST), bytes).expect("the manifest is replaced");
        let err = sync(&src, &dst).expect_err("the sync refuses");
        assert!(matches!(err, StorageError::Corrupt(m) if m.contains("later record")));
        assert_eq!(
            std::fs::read(dst.join(MANIFEST)).expect("the replica's manifest"),
            before
        );
        crate::MappedDir::map_trusted(&dst).expect("the replica opens");
    }

    /// A damaged segment file of the source is refused before it gets its
    /// name, and the replica keeps the catalog it had.
    #[test]
    fn refuses_a_damaged_source_file() {
        let mut rng = Rng(0xBAD5_EED5);
        let (_scratch, src, dst) = dirs("replica-damaged");
        let mut store = CatalogStore::create(&src).expect("a store");
        store.add(rows(&mut rng)).expect("an addition");
        store.save().expect("a save");
        sync(&src, &dst).expect("a sync");
        let had = state(&Catalog::map_dir(&dst).expect("the replica"));

        store.add(rows(&mut rng)).expect("an addition");
        store.save().expect("a save");
        let held = segment_files(&dst);
        let new = segment_files(&src)
            .into_iter()
            .find(|n| !held.contains(n))
            .expect("a new segment file");
        // Windows refuses to rewrite a file while a mapping of it is open.
        drop(store);
        let path = src.join(&new);
        let mut bytes = fs::read(&path).expect("the file");
        let at = bytes.len() / 2;
        bytes[at] ^= 0x40;
        fs::write(&path, &bytes).expect("a rewrite");

        assert!(sync(&src, &dst).is_err());
        assert_eq!(segment_files(&dst), held, "nothing half-copied");
        assert!(!dst.join(MANIFEST_TEMP).exists());
        assert_eq!(state(&Catalog::map_dir(&dst).expect("the replica")), had);

        // A file longer or shorter than its entry says is refused by its
        // length, which is looked at before the file is copied.
        for len in [bytes.len() + 8, bytes.len() - 8] {
            let mut wrong = bytes.clone();
            wrong.resize(len, 0);
            fs::write(&path, &wrong).expect("a rewrite");
            assert!(matches!(
                sync(&src, &dst),
                Err(StorageError::Corrupt(what)) if what.contains("length")
            ));
            assert_eq!(segment_files(&dst), held, "nothing copied");
            assert_eq!(state(&Catalog::map_dir(&dst).expect("the replica")), had);
        }
    }

    /// A store holding a directory keeps a sync and a prune out of it, and a
    /// prune removes nothing from a directory without a manifest.
    #[test]
    fn keeps_out_of_a_locked_or_empty_directory() {
        let (_scratch, src, dst) = dirs("replica-locked");
        let mut store = CatalogStore::create(&src).expect("a store");
        store.add([(1, 2), (3, 4)]).expect("an addition");
        store.save().expect("a save");
        let held = CatalogStore::create(&dst).expect("a store on the replica");
        let busy = |e: StorageError| matches!(e, StorageError::Locked);
        assert!(busy(sync(&src, &dst).unwrap_err()));
        assert!(busy(prune(&dst).unwrap_err()));
        drop(held);

        let stray = dst.join(manifest::segment_name(0));
        fs::write(&stray, b"not yet named").expect("a stray file");
        assert!(matches!(
            prune(&dst),
            Err(StorageError::Io(e)) if e.kind() == io::ErrorKind::NotFound
        ));
        assert!(stray.exists());
    }

    /// Source files without write permission (a read-only backup or
    /// mount) still sync: the copies are files of the replica's own, which
    /// it can sync, and later replace or remove.
    #[cfg(unix)]
    #[test]
    fn copies_read_only_source_files() {
        use std::os::unix::fs::PermissionsExt;
        let mut rng = Rng(0x0EAD_0717);
        let (_scratch, src, dst) = dirs("replica-read-only");
        let mut store = CatalogStore::create(&src).expect("a store");
        for _ in 0..3 {
            store.add(rows(&mut rng)).expect("an addition");
        }
        store.save().expect("a save");
        let files = segment_files(&src);
        let set_mode = |mode: u32| {
            for name in &files {
                fs::set_permissions(src.join(name), fs::Permissions::from_mode(mode))
                    .expect("the mode");
            }
        };
        set_mode(0o444);
        let synced = sync(&src, &dst);
        set_mode(0o644);
        assert_eq!(synced.expect("a sync").files_copied, files.len());
        for name in &files {
            let mode = fs::metadata(dst.join(name))
                .expect("a copy")
                .permissions()
                .mode();
            assert_ne!(mode & 0o200, 0, "{name} is the replica's to write");
        }
        let mapped = Catalog::map_dir(&dst).expect("the replica");
        assert_eq!(state(&mapped), state(store.catalog()));
    }

    /// A replica's directory is a catalog directory: a store opens it and
    /// takes over as its writer.
    #[test]
    fn a_replica_can_be_promoted() {
        let mut rng = Rng(0x0123_4567);
        let (_scratch, src, dst) = dirs("replica-promote");
        let mut store = CatalogStore::create(&src).expect("a store");
        for _ in 0..4 {
            store.add(rows(&mut rng)).expect("an addition");
        }
        store.save().expect("a save");
        sync(&src, &dst).expect("a sync");
        let mut promoted = CatalogStore::open(&dst).expect("the replica opened");
        assert_eq!(state(promoted.catalog()), state(store.catalog()));
        let id = promoted.add(rows(&mut rng)).expect("an addition");
        assert_eq!(id, 4);
        promoted.save().expect("a save");
        assert_eq!(Manifest::read(&dst).expect("a manifest").generation(), 2);
    }
}
