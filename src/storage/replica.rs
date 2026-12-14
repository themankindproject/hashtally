//! Copies of a catalog directory (`mmap`): [`sync`] brings a replica's
//! directory up to a source directory, [`prune`] removes the segment files
//! its manifest no longer names, and [`link`] pins a catalog by hard-linking
//! its files into another directory.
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
//!
//! A segment or key file never changes once it has its name (see
//! [`CatalogStore`](crate::CatalogStore#files-that-never-change)), so a
//! directory can be kept as it was by linking its files rather than copying
//! them. [`link`] does it, and a finished checkpoint is pinned this way before
//! it is copied out of band or installed:
//!
//! ```no_run
//! # fn main() -> Result<(), hashtally::StorageError> {
//! use hashtally::{replica, verify};
//!
//! // The store's directory and a directory for the pin, which holds the
//! // catalog as it stood whatever the store does to its own afterwards.
//! let linked = replica::link("/var/lib/hashtally/catalog", "/var/lib/hashtally/pins/7")?;
//! assert!(verify::dir("/var/lib/hashtally/pins/7").is_clean());
//! println!("pinned generation {}", linked.generation);
//! # Ok(())
//! # }
//! ```

use std::fs;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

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

/// What [`link`] did.
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Linked {
    /// The generation of the manifest the directory now holds, the
    /// source's.
    pub generation: u64,
    /// The store id of that manifest ([`Manifest::store_id`](crate::Manifest::store_id)),
    /// `None` for a source of hashtally 0.1.
    pub store_id: Option<u128>,
    /// Segment and key files linked: every file the manifest names.
    pub files_linked: usize,
    /// The bytes of those files. A link takes no space of its own; these
    /// are the bytes the directory keeps on disk once the source has
    /// removed its names for them.
    pub bytes_linked: u64,
}

/// Pin the catalog the directory `src` holds: hard-link its files into
/// `dst`, making `dst` if it does not exist, and write its manifest last.
///
/// The manifest of `src` is read, every segment and key file it names is
/// hard-linked into `dst` under its own name, and the manifest is written to
/// `dst` last: the directory entries of the links are synced, then the
/// manifest goes to a temporary name, is synced and renamed, and the
/// directory is synced again. A crash at any point leaves `dst` without a
/// manifest, which is no catalog, or with the whole of this one.
///
/// A segment or key file never changes once it has its name (see
/// [`CatalogStore`](crate::CatalogStore#files-that-never-change)), so a link
/// is a consistent copy of it for the cost of a system call, and `dst` stays
/// the catalog it was whatever becomes of `src`: a store that merges and
/// saves afterwards removes the names of the files it replaces from `src`,
/// and the files stay on disk, held by `dst`, until `dst` is removed. A
/// finished checkpoint ([`CatalogStore::finish`](crate::CatalogStore::finish))
/// is pinned by linking the store's own directory, and the program that
/// pins it never needs to know a file's name. A pinned directory is an
/// ordinary catalog directory: copy it out with [`sync`], whose source may
/// be the pin, open it with
/// [`CatalogStore::open`](crate::CatalogStore::open), or check it with
/// [`verify::dir`](crate::verify::dir). Remove it with
/// [`std::fs::remove_dir_all`] when it is no longer needed.
///
/// The manifest is a copy, not a link: it is small, and a file that a
/// caller may write in place must not share its bytes with the source's.
///
/// `src` may be a directory its writer is saving to. A segment file that its
/// manifest named and the writer removed before the link makes the call
/// start over from the newer manifest, a few times, and remove the links it
/// made; the manifest it ends with is the one it links, so the
/// [`Linked::generation`] may be later than the one that was current when
/// the call began. `src` is not locked, and nothing in it is changed.
/// `dst`'s lock is held while the call runs, as [`sync`] holds it.
///
/// # Cost
///
/// A link for each file (one system call, no byte of the file read or
/// written), a copy of the manifest, and a few syncs (of `dst`, of the
/// manifest and of `dst` again). A catalog of tens of files is linked in
/// milliseconds, whatever its size. `dst` gets a `LOCK` file, as a store's
/// directory has.
///
/// # No hard links
///
/// The call does not copy where it cannot link: a copy of a large catalog
/// costs the time and the space the link was chosen to save, and the caller
/// decides whether to pay it ([`sync`] copies). A link the file system
/// refuses fails the call with the error of [`std::fs::hard_link`], and
/// nothing is left in `dst`: `ErrorKind::CrossesDevices` when `dst` is on
/// another file system than `src`, and `Unsupported` or `PermissionDenied`
/// (some file systems answer so) when the file system has no hard links.
///
/// # Errors
///
/// - [`StorageError::Io`]: any error reading `src` or writing `dst`.
///   `AlreadyExists` when `dst` already holds a manifest, or a file of a
///   name to be linked: nothing in `dst` is replaced. `NotFound` when a
///   file the manifest names is missing, and stays so after a few starts
///   over. The kinds of a link the file system refuses are above.
/// - [`StorageError::Locked`]: a store or a sync holds `dst`'s lock.
/// - The errors of [`Manifest::from_bytes`](crate::Manifest::from_bytes) for
///   a manifest that does not read, and [`StorageError::Corrupt`] for a
///   file that is not the length its entry declares.
///
/// A call that fails leaves no manifest in `dst` and removes the links it
/// made; `dst` and its lock file stay. It reads no byte of the files: run
/// [`verify::dir`](crate::verify::dir) on `dst` to check them.
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
pub fn link(src: impl AsRef<Path>, dst: impl AsRef<Path>) -> Result<Linked, StorageError> {
    link_with(src.as_ref(), dst.as_ref(), |from, to| {
        fs::hard_link(from, to)
    })
}

/// [`link`] with the system call that makes a link given, so that a test can
/// make it fail, or change the source before it runs.
fn link_with(
    src: &Path,
    dst: &Path,
    link: impl Fn(&Path, &Path) -> io::Result<()>,
) -> Result<Linked, StorageError> {
    let made = levels_to_make(dst);
    fs::create_dir_all(dst)?;
    let _lock = lock_dir(dst)?;
    if dst.join(MANIFEST).try_exists()? {
        return Err(StorageError::Io(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "a catalog manifest is already in this directory",
        )));
    }
    let mut gone = None;
    for _ in 0..RETRIES {
        let bytes = fs::read(src.join(MANIFEST))?;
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
        // What this attempt linked: removed again unless the manifest goes
        // in, whether the attempt stopped on an error or starts over.
        let mut links = Links::default();
        let bytes_linked = match link_files(src, dst, &named, &link, &mut links)? {
            Ok(bytes_linked) => bytes_linked,
            Err(e) => {
                gone = Some(e);
                continue;
            }
        };
        // The links are made durable before a manifest names them.
        sync_dir(dst)?;
        if let Err(e) = put_manifest(dst, &bytes, made) {
            // The rename may have gone through before a sync failed, and a
            // manifest must not outlive the links it names.
            let _ = fs::remove_file(dst.join(MANIFEST));
            return Err(e.into());
        }
        links.keep();
        return Ok(Linked {
            generation,
            store_id,
            files_linked: named.len(),
            bytes_linked,
        });
    }
    Err(exhausted(
        gone,
        "a segment file the source's manifest names is missing",
    ))
}

/// The links an attempt has made, removed when it is dropped.
#[derive(Default)]
struct Links(alloc::vec::Vec<PathBuf>);

impl Links {
    /// The attempt went through: the links stay.
    fn keep(mut self) {
        self.0.clear();
    }
}

impl Drop for Links {
    fn drop(&mut self) {
        // Removing a name removes no file the source holds a name for.
        for path in &self.0 {
            let _ = fs::remove_file(path);
        }
    }
}

/// Link every file of `named` from `src` into `dst`, and return the bytes
/// of the files. `Ok(Err(_))` when a source file is gone: its writer saved
/// after the manifest was read.
fn link_files(
    src: &Path,
    dst: &Path,
    named: &[Named<'_>],
    link: &impl Fn(&Path, &Path) -> io::Result<()>,
    links: &mut Links,
) -> Result<Attempt<u64>, StorageError> {
    let mut bytes = 0;
    for &entry in named {
        let name = entry.name();
        let to = dst.join(&name);
        match attempt(link(&src.join(&name), &to))? {
            Ok(()) => links.0.push(to.clone()),
            Err(gone) => return Ok(Err(gone)),
        }
        // The file is the source's, and a source file that is not the
        // length its entry declares is not pinned.
        if fs::metadata(&to)?.len() != entry.bytes() {
            return Err(StorageError::Corrupt(
                "a segment file is not the length its manifest entry declares",
            ));
        }
        bytes += entry.bytes();
    }
    Ok(Ok(bytes))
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

    /// A keyed store of ten references, in several segment files, saved.
    fn keyed_store(src: &Path, rng: &mut Rng) -> CatalogStore {
        let mut store = CatalogStore::create(src).expect("a store");
        store.set_spill_postings(0);
        for n in 0..10u8 {
            store.upsert([n; 16], 1, rows(rng)).expect("an upsert");
        }
        store.set_metadata(b"position 10".to_vec());
        store.save().expect("a save");
        store
    }

    /// The segment and key files the manifest of `dir` names.
    fn named(dir: &Path) -> Vec<String> {
        let manifest = Manifest::read(dir).expect("the manifest");
        let mut names: Vec<String> = manifest
            .entries()
            .iter()
            .map(crate::ManifestEntry::file_name)
            .chain(manifest.key_files.iter().map(keys::KeyFile::file_name))
            .collect();
        names.sort();
        names
    }

    /// The files of `dir` that belong to a catalog: segment and key files,
    /// temporary files and the manifest, not the lock file.
    fn catalog_files(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(dir)
            .expect("the directory")
            .flatten()
            .filter_map(|e| e.file_name().into_string().ok())
            .filter(|n| manifest::named_id(n).is_some() || manifest::is_temp(n) || n == MANIFEST)
            .collect();
        names.sort();
        names
    }

    /// The service's way to pin a checkpoint: a finished one is linked, and
    /// the link outlives what the store does to its directory afterwards.
    #[test]
    fn links_a_finished_checkpoint_and_the_link_outlives_its_source() {
        let mut rng = Rng(0x71B4_ED01);
        let (_scratch, src, dst) = dirs("replica-link");
        let mut store = keyed_store(&src, &mut rng);
        // A checkpoint, with a change between its freeze and its finish
        // that is not in it.
        for n in 0..4u8 {
            store
                .upsert([n; 16], 2, rows(&mut rng))
                .expect("a replacement");
        }
        store.set_metadata(b"position 14".to_vec());
        let checkpoint = store.checkpoint().expect("a checkpoint");
        let (frozen, frozen_keys) = (state(store.catalog()), store.keys().clone());
        store
            .upsert([99u8; 16], 1, rows(&mut rng))
            .expect("a later upsert");
        let written = checkpoint.write().expect("a write");
        let saved = store.finish(written).expect("a finish");

        let linked = link(&src, &dst).expect("a link");
        let files = named(&src);
        assert_eq!(linked.generation, saved.generation);
        assert_eq!(linked.store_id, Some(store.store_id()));
        assert_eq!(linked.files_linked, files.len());
        let bytes: u64 = files
            .iter()
            .map(|name| fs::metadata(src.join(name)).expect("a file").len())
            .sum();
        assert_eq!(linked.bytes_linked, bytes);
        assert_eq!(named(&dst), files);
        assert_eq!(
            catalog_files(&dst).len(),
            files.len() + 1,
            "and the manifest"
        );
        // The manifest is the source's, in a file of its own.
        assert_eq!(
            fs::read(dst.join(MANIFEST)).expect("the pin's manifest"),
            fs::read(src.join(MANIFEST)).expect("the source's manifest")
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            for name in &files {
                let (from, to) = (
                    fs::metadata(src.join(name)).expect("a file"),
                    fs::metadata(dst.join(name)).expect("a link"),
                );
                assert_eq!((from.dev(), from.ino()), (to.dev(), to.ino()), "{name}");
                assert!(to.nlink() >= 2, "{name}");
            }
            let (from, to) = (
                fs::metadata(src.join(MANIFEST)).expect("the manifest"),
                fs::metadata(dst.join(MANIFEST)).expect("the copy"),
            );
            assert_ne!(from.ino(), to.ino(), "the manifest is not a link");
        }
        let report = crate::verify::dir(&dst);
        assert!(report.is_clean(), "{:?}", report.faults);
        let pinned = crate::MappedDir::map(&dst).expect("the pin maps");
        assert_eq!(state(&pinned.catalog), frozen, "the catalog as it froze");
        assert_eq!(pinned.keys, frozen_keys);
        assert_eq!(pinned.manifest.metadata(), b"position 14");

        // The source goes on: everything is merged and saved, which removes
        // the files the pin's manifest names from the source.
        store.compact().expect("a compaction");
        store.save().expect("a save");
        let gone: Vec<&String> = files.iter().filter(|n| !src.join(n).exists()).collect();
        assert!(!gone.is_empty(), "the save removed files");
        for name in &gone {
            assert!(dst.join(name).exists(), "{name} is held by the pin");
        }
        let report = crate::verify::dir(&dst);
        assert!(report.is_clean(), "{:?}", report.faults);
        assert_eq!(
            state(&crate::Catalog::map_dir(&dst).expect("the pin")),
            frozen
        );
        // A catalog mapped from the pin is not disturbed either.
        let mapped = crate::Catalog::map_dir(&dst).expect("the pin");
        drop(store);
        fs::remove_dir_all(&src).expect("the source is gone");
        assert_eq!(state(&mapped), frozen);
        let report = crate::verify::dir(&dst);
        assert!(report.is_clean(), "{:?}", report.faults);
        let reopened = CatalogStore::open(&dst).expect("a store opens the pin");
        assert_eq!(state(reopened.catalog()), frozen);
        assert_eq!(reopened.keys(), &frozen_keys);
        assert_eq!(reopened.metadata(), b"position 14");
    }

    /// Every link is made before the manifest, which is the last thing
    /// written.
    #[test]
    fn writes_the_manifest_last() {
        let mut rng = Rng(0x71B4_ED02);
        let (_scratch, src, dst) = dirs("replica-link-last");
        let store = keyed_store(&src, &mut rng);
        let calls = std::cell::Cell::new(0);
        let linked = link_with(&src, &dst, |from, to| {
            assert!(!dst.join(MANIFEST).exists(), "the manifest before a link");
            assert!(!dst.join(MANIFEST_TEMP).exists());
            calls.set(calls.get() + 1);
            fs::hard_link(from, to)
        })
        .expect("a link");
        assert_eq!(calls.get(), linked.files_linked);
        assert!(linked.files_linked > 2);
        assert!(dst.join(MANIFEST).exists());
        assert!(!dst.join(MANIFEST_TEMP).exists());
        drop(store);
    }

    /// A writer that saves between the read of the manifest and the links
    /// removes files the manifest names: the call starts over from the new
    /// manifest and leaves no link of the old.
    #[test]
    fn starts_over_when_the_source_saves_meanwhile() {
        let mut rng = Rng(0x71B4_ED03);
        let (_scratch, src, dst) = dirs("replica-link-race");
        let store = std::cell::RefCell::new(keyed_store(&src, &mut rng));
        let first = named(&src);
        let more = rows(&mut rng);
        let saving = std::cell::Cell::new(true);
        let linked = link_with(&src, &dst, |from, to| {
            if saving.replace(false) {
                let mut store = store.borrow_mut();
                store.upsert([3u8; 16], 2, more.clone()).expect("an upsert");
                store.compact().expect("a compaction");
                store.save().expect("a save");
            }
            fs::hard_link(from, to)
        })
        .expect("a link");
        let store = store.into_inner();
        assert_eq!(linked.generation, 2, "the manifest the call ended with");
        // Every segment file the first manifest named is gone from the
        // source; its key files stay named by the second.
        let segments = |names: Vec<String>| -> Vec<String> {
            names
                .into_iter()
                .filter(|n| n.starts_with("seg-"))
                .collect()
        };
        assert!(segments(named(&src)).iter().all(|n| !first.contains(n)));
        assert!(segments(first).iter().all(|n| !src.join(n).exists()));
        assert_eq!(named(&dst), named(&src));
        let report = crate::verify::dir(&dst);
        assert!(
            report.is_clean(),
            "no link of the first manifest stays: {:?}",
            report.faults
        );
        assert_eq!(
            state(&crate::Catalog::map_dir(&dst).expect("the pin")),
            state(store.catalog())
        );
    }

    /// A link the file system refuses, or a source that is not a catalog,
    /// leaves no manifest and no link, and the call can be made again.
    #[test]
    fn a_failed_link_leaves_nothing_behind() {
        let mut rng = Rng(0x71B4_ED04);
        let (scratch, src, dst) = dirs("replica-link-fail");
        let store = keyed_store(&src, &mut rng);
        let files = named(&src);
        assert!(files.len() > 3);
        for kind in [
            io::ErrorKind::Unsupported,
            io::ErrorKind::CrossesDevices,
            io::ErrorKind::PermissionDenied,
        ] {
            // Every link from the third on fails. On Windows
            // `PermissionDenied` is also how a file being removed answers,
            // so there the call starts over until its attempts are spent.
            let calls = std::cell::Cell::new(0);
            let err = link_with(&src, &dst, |from, to| {
                calls.set(calls.get() + 1);
                if calls.get() >= 3 {
                    return Err(io::Error::from(kind));
                }
                fs::hard_link(from, to)
            })
            .expect_err("the links from the third on fail");
            assert!(
                matches!(&err, StorageError::Io(e) if e.kind() == kind),
                "{kind}: {err}"
            );
            assert_eq!(catalog_files(&dst), Vec::<String>::new(), "{kind}");
        }
        // The same call, with links that work.
        let linked = link(&src, &dst).expect("a link");
        assert_eq!(linked.files_linked, files.len());
        assert_eq!(catalog_files(&dst).len(), files.len() + 1);

        // A file of a source that is gone: the call looks again, then says
        // which file.
        let (lost_src, lost_dst) = (scratch.0.join("lost-src"), scratch.0.join("lost-dst"));
        sync(&src, &lost_src).expect("a copy of the source");
        fs::remove_file(lost_src.join(&files[1])).expect("a file goes");
        let err = link(&lost_src, &lost_dst).expect_err("a missing file");
        assert!(
            matches!(&err, StorageError::Io(e) if e.kind() == io::ErrorKind::NotFound),
            "{err}"
        );
        assert_eq!(catalog_files(&lost_dst), Vec::<String>::new());

        // A file that is not the length its entry declares.
        let (cut_src, cut_dst) = (scratch.0.join("cut-src"), scratch.0.join("cut-dst"));
        sync(&src, &cut_src).expect("a copy of the source");
        let path = cut_src.join(&files[0]);
        let bytes = fs::read(&path).expect("a file");
        fs::write(&path, &bytes[..bytes.len() - 8]).expect("a cut file");
        let err = link(&cut_src, &cut_dst).expect_err("a cut file");
        assert!(matches!(err, StorageError::Corrupt(what) if what.contains("length")));
        assert_eq!(catalog_files(&cut_dst), Vec::<String>::new());
        // Nothing of the source was changed by any of it.
        assert_eq!(named(&src), files);

        // A source with no catalog.
        let err =
            link(scratch.0.join("nothing"), scratch.0.join("nowhere")).expect_err("no manifest");
        assert!(
            matches!(&err, StorageError::Io(e) if e.kind() == io::ErrorKind::NotFound),
            "{err}"
        );
        drop(store);
    }

    /// A catalog already in the destination, or a file of a name to be
    /// linked, is not replaced.
    #[test]
    fn replaces_nothing_in_the_destination() {
        let mut rng = Rng(0x71B4_ED05);
        let (scratch, src, dst) = dirs("replica-link-exists");
        let store = keyed_store(&src, &mut rng);
        let exists = |err: StorageError| matches!(&err, StorageError::Io(e) if e.kind() == io::ErrorKind::AlreadyExists);
        link(&src, &dst).expect("a link");
        let before = fs::read(dst.join(MANIFEST)).expect("the manifest");
        assert!(exists(link(&src, &dst).expect_err("a second link")));
        assert_eq!(fs::read(dst.join(MANIFEST)).expect("the manifest"), before);
        assert_eq!(named(&dst), named(&src));
        // The source's own directory holds a manifest too, and is held by
        // its store while the store lives.
        assert!(matches!(link(&src, &src), Err(StorageError::Locked)));
        drop(store);
        assert!(exists(link(&src, &src).expect_err("a link into itself")));

        // A file of the name of one to be linked, and no manifest: it stays
        // as it is, and so does nothing else.
        let other = scratch.0.join("other");
        fs::create_dir_all(&other).expect("a directory");
        let files = named(&src);
        let mine = other.join(&files[files.len() - 1]);
        fs::write(&mine, b"not the source's").expect("a file");
        assert!(exists(link(&src, &other).expect_err("a file in the way")));
        assert_eq!(fs::read(&mine).expect("the file"), b"not the source's");
        assert_eq!(catalog_files(&other), [files[files.len() - 1].clone()]);

        // A store holding the destination keeps the link out.
        let held = CatalogStore::create(scratch.0.join("held")).expect("a store");
        assert!(matches!(
            link(&src, scratch.0.join("held")),
            Err(StorageError::Locked)
        ));
        drop(held);
    }
}
