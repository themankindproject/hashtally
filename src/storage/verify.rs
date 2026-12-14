//! Checking a catalog directory without serving it (`mmap`): [`dir`] reads
//! the manifest and every file it names, checks every checksum and that the
//! files agree with each other, and returns a [`Report`] of each fault it
//! found.
//!
//! It is what a process runs on a directory it was handed before it makes
//! the directory its own: a checkpoint copied from a peer, a restore from an
//! archive. [`CatalogStore::open`](crate::CatalogStore::open) would stop at
//! the first fault, take the directory's lock and sweep the files the
//! manifest does not name; this reads, and changes nothing.
//!
//! ```no_run
//! use hashtally::verify;
//!
//! let report = verify::dir("/var/lib/hashtally/incoming");
//! for fault in &report.faults {
//!     eprintln!("{fault}");
//! }
//! if report.is_clean() {
//!     println!("{} bytes verified", report.bytes_verified);
//! }
//! ```

use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;
use std::fs;
use std::io;
use std::path::Path;

use crate::StorageError;
use crate::storage::keys::{self, Keys};
use crate::storage::manifest::{self, MANIFEST, Manifest};
use crate::storage::snapshot::{check_segment_file, live_of_bitmap};

/// What [`dir`] found in a catalog directory: the manifest it read, how
/// much it verified, and every fault.
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Report {
    /// The manifest the directory holds, as read; [`None`] when it did not
    /// read, which the first fault names.
    pub manifest: Option<Manifest>,
    /// How many files passed every check made of them: the manifest, and
    /// the segment and key files it names.
    pub files_verified: usize,
    /// The bytes of those files.
    pub bytes_verified: u64,
    /// Every fault found, in the order of the checks: the manifest's, then
    /// those of the segment files in the manifest's order, of the key files,
    /// of the directory as a whole, and last the files the manifest does
    /// not name, by name. Empty when the directory is clean.
    pub faults: Vec<Fault>,
}

impl Report {
    /// Whether no fault was found.
    #[must_use]
    pub fn is_clean(&self) -> bool {
        self.faults.is_empty()
    }
}

/// One thing wrong with a catalog directory: the file and what is wrong
/// with it.
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Fault {
    /// The file's name in the directory (`MANIFEST`, `seg-00000003.afs`),
    /// or `.` for a fault of the directory as a whole: it cannot be listed,
    /// or its files contradict each other and no one of them is at fault.
    pub file: String,
    /// What is wrong.
    pub kind: FaultKind,
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.file, self.kind)
    }
}

/// What is wrong with a file of a catalog directory, a [`Fault::kind`].
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum FaultKind {
    /// The manifest, or a file it names, is not in the directory.
    Missing,
    /// The file or the directory could not be read, for this reason.
    Unreadable(io::ErrorKind),
    /// A segment or key file is not the length its manifest entry
    /// declares: cut short, or grown.
    WrongLength {
        /// The length the manifest declares.
        declared: u64,
        /// The length of the file.
        found: u64,
    },
    /// The file ends before its contents do.
    Truncated,
    /// The contents do not hash to the checksum stored with them.
    Checksum,
    /// The contents fail a check of the file on its own: another kind of
    /// file, a format version or a manifest section this version does not
    /// read, or an array that is not what it says. The message names the
    /// check.
    Invalid(String),
    /// The file does not agree with the manifest or with the files beside
    /// it: it holds other hashes, postings or references than its entry
    /// declares, or the keys contradict the manifest's liveness.
    Disagrees(String),
    /// A segment or key file that the manifest does not name.
    Unnamed,
    /// A temporary file of a write that did not finish.
    Leftover,
}

impl fmt::Display for FaultKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing => f.write_str("missing"),
            Self::Unreadable(kind) => write!(f, "cannot be read: {kind}"),
            Self::WrongLength { declared, found } => {
                write!(
                    f,
                    "is {found} bytes, its manifest entry declares {declared}"
                )
            }
            Self::Truncated => f.write_str("the file ends early"),
            Self::Checksum => f.write_str("checksum mismatch"),
            Self::Invalid(why) | Self::Disagrees(why) => f.write_str(why),
            Self::Unnamed => f.write_str("not named by the manifest"),
            Self::Leftover => f.write_str("left by a write that did not finish"),
        }
    }
}

/// Check the catalog directory `dir` and report every fault found.
///
/// Nothing is written and no lock is taken: the report is of what the
/// directory holds, whoever else has it open. It never fails: a directory
/// that cannot be read is a directory with faults.
///
/// The checks, in order:
///
/// 1. **The manifest** reads: its magic, format version, id space, file ids
///    and checksum, as [`Manifest::from_bytes`] checks them. A section of a
///    later version that a store of this version could not keep is a fault
///    too: [`CatalogStore::open`](crate::CatalogStore::open) refuses it.
///    When the manifest does not read nothing else can be said of the
///    directory, and the report names the manifest alone.
/// 2. **Each segment file** the manifest names is there, is the length its
///    entry declares, passes every check of
///    [`Segment::map_from`](crate::Segment::map_from) (every checksum, the
///    keys and offsets in order, each run coded as it says and sorted by
///    reference and time, the stored multiplicities and range the runs')
///    and holds the hashes, postings and references its entry declares.
/// 3. **Each key file** is there, is the length its entry declares, passes
///    its checksum and holds the ids its entry declares.
/// 4. **The key files and the manifest** agree: a key has one live
///    reference, the one of its latest record, and no two records of one
///    key have one version. This is a fault of the directory (`.`) unless
///    a key file failed above, which makes the check impossible.
/// 5. **The directory** holds no segment or key file that the manifest does
///    not name ([`FaultKind::Unnamed`]) and no temporary file of a write
///    that did not finish ([`FaultKind::Leftover`]). A store removes both
///    when it opens the directory, so they do no harm, but a directory
///    meant to be a checkpoint holds neither. Files of other names, such as
///    the lock file, are not the catalog's and are not looked at.
///
/// A file has at most one fault: the first check it fails. A directory
/// that this reports clean is one that
/// [`Catalog::map_dir`](crate::Catalog::map_dir),
/// [`MappedDir::map`](crate::MappedDir::map) and
/// [`CatalogStore::open`](crate::CatalogStore::open) read.
///
/// # Cost
///
/// Every byte of every file is read once, through mappings the kernel can
/// drop again, so a directory larger than memory verifies. The files are
/// taken one at a time and a large segment's checks run on every core
/// ([`set_max_threads`](crate::set_max_threads) bounds them). They are the
/// checks of [`Catalog::map_dir`](crate::Catalog::map_dir) without its
/// result: no directory is built and no array is kept, so the heap holds the
/// index of the segment being checked and nothing more of it, about 14 bytes
/// for each distinct hash (22 with references coded as gaps), and besides
/// that the key records (about 32 bytes for each reference), a byte for each
/// reference and the manifest.
///
/// # Concurrent writers
///
/// A store that saves while its directory is verified can remove a segment
/// file after the verifier has read the manifest that names it, and the
/// report then calls the file missing. Verify a directory that no store
/// writes: a checkpoint pinned by hard links, a copy, a restore.
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
#[must_use]
pub fn dir(dir: impl AsRef<Path>) -> Report {
    let mut check = Checker {
        dir: dir.as_ref(),
        report: Report::default(),
    };
    if let Some(manifest) = check.manifest() {
        check.segments(&manifest);
        check.keys(&manifest);
        check.strays(&manifest);
        check.report.manifest = Some(manifest);
    }
    check.report
}

/// A verification in progress.
struct Checker<'a> {
    dir: &'a Path,
    report: Report,
}

impl Checker<'_> {
    fn fault(&mut self, file: impl Into<String>, kind: FaultKind) {
        self.report.faults.push(Fault {
            file: file.into(),
            kind,
        });
    }

    /// A file of `bytes` passed every check made of it.
    fn verified(&mut self, bytes: u64) {
        self.report.files_verified += 1;
        self.report.bytes_verified += bytes;
    }

    /// Read and check the manifest; `None` when it does not read.
    fn manifest(&mut self) -> Option<Manifest> {
        let bytes = match fs::read(self.dir.join(MANIFEST)) {
            Ok(bytes) => bytes,
            Err(e) => {
                self.fault(MANIFEST, of_io(&e));
                return None;
            }
        };
        let manifest = match manifest::read_whole(&bytes) {
            Ok(manifest) => manifest,
            Err(e) => {
                self.fault(MANIFEST, of_storage(e));
                return None;
            }
        };
        // A section a store could not keep right is no fault of a mapping,
        // but the directory could not be opened as a store's.
        if let Some(section) = manifest.unknown.iter().find(|section| !section.kept()) {
            let e = StorageError::UnsupportedFeature(section.tag);
            self.fault(MANIFEST, of_storage(e));
        } else {
            self.verified(bytes.len() as u64);
        }
        Some(manifest)
    }

    /// Check each segment file the manifest names.
    fn segments(&mut self, manifest: &Manifest) {
        for entry in manifest.entries() {
            let name = entry.file_name();
            let path = self.dir.join(&name);
            // The length first: a file that is not the one its entry
            // describes is not read whole to find that out.
            let found = match fs::metadata(&path) {
                Ok(meta) => meta.len(),
                Err(e) => {
                    self.fault(name, of_io(&e));
                    continue;
                }
            };
            if found != entry.bytes {
                let declared = entry.bytes;
                self.fault(name, FaultKind::WrongLength { declared, found });
                continue;
            }
            match check_segment_file(&path) {
                Err(e) => self.fault(name, of_storage(e)),
                Ok(shape) => match entry.mismatch(shape) {
                    Some(why) => self.fault(name, FaultKind::Disagrees(why)),
                    None => self.verified(found),
                },
            }
        }
    }

    /// Check each key file the manifest names, and the keys they hold
    /// against the manifest's liveness.
    fn keys(&mut self, manifest: &Manifest) {
        let mut files = Vec::with_capacity(manifest.key_files.len());
        let mut whole = true;
        for key_file in &manifest.key_files {
            let name = key_file.file_name();
            let bytes = match fs::read(self.dir.join(&name)) {
                Ok(bytes) => bytes,
                Err(e) => {
                    self.fault(name, of_io(&e));
                    whole = false;
                    continue;
                }
            };
            let found = bytes.len() as u64;
            if found != key_file.bytes {
                let declared = key_file.bytes;
                self.fault(name, FaultKind::WrongLength { declared, found });
                whole = false;
                continue;
            }
            match keys::read(&bytes, key_file) {
                Ok(records) => {
                    self.verified(found);
                    files.push((key_file.first, records));
                }
                Err(e) => {
                    self.fault(name, of_storage(e));
                    whole = false;
                }
            }
        }
        if !whole || files.is_empty() {
            return;
        }
        let live = live_of_bitmap(&manifest.live, manifest.reference_count as usize);
        if let Err(e) = Keys::from_files(files, &live) {
            let why = match e {
                StorageError::Corrupt(why) => String::from(why),
                other => other.to_string(),
            };
            self.fault(".", FaultKind::Disagrees(why));
        }
    }

    /// Name the segment and key files the manifest does not, and the
    /// temporary files left by writes.
    fn strays(&mut self, manifest: &Manifest) {
        let named: Vec<String> = manifest
            .entries()
            .iter()
            .map(manifest::ManifestEntry::file_name)
            .chain(manifest.key_files.iter().map(keys::KeyFile::file_name))
            .collect();
        let listing = match fs::read_dir(self.dir) {
            Ok(listing) => listing,
            Err(e) => {
                self.fault(".", of_io(&e));
                return;
            }
        };
        let mut found = Vec::new();
        for entry in listing {
            let entry = match entry {
                Ok(entry) => entry,
                Err(e) => {
                    self.fault(".", of_io(&e));
                    continue;
                }
            };
            // A name that is not UTF-8 is none of the catalog's.
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let kind = if manifest::named_id(name).is_some() {
                (!named.iter().any(|n| n == name)).then_some(FaultKind::Unnamed)
            } else {
                manifest::is_temp(name).then_some(FaultKind::Leftover)
            };
            if let Some(kind) = kind {
                found.push((String::from(name), kind));
            }
        }
        // A directory lists its files in no particular order.
        found.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for (name, kind) in found {
            self.fault(name, kind);
        }
    }
}

/// The fault of a failed read or listing.
fn of_io(e: &io::Error) -> FaultKind {
    if e.kind() == io::ErrorKind::NotFound {
        FaultKind::Missing
    } else {
        FaultKind::Unreadable(e.kind())
    }
}

/// The fault of a file that a load refuses.
fn of_storage(e: StorageError) -> FaultKind {
    match e {
        StorageError::Io(e) => of_io(&e),
        StorageError::Truncated => FaultKind::Truncated,
        StorageError::Checksum => FaultKind::Checksum,
        other => FaultKind::Invalid(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::manifest::{KEEP, REQUIRED, Section};
    use crate::util::test_util::{Rng, TempDir};
    use crate::{Catalog, CatalogStore, Key, MappedDir};
    use std::path::PathBuf;

    fn key(n: u64) -> Key {
        let mut key = [0u8; 16];
        key[..8].copy_from_slice(&n.to_le_bytes());
        key
    }

    fn rows(rng: &mut Rng) -> Vec<(u32, u32)> {
        let n = 20 + rng.below(80) as usize;
        (0..n)
            .map(|_| (rng.below(60) as u32, rng.below(500) as u32))
            .collect()
    }

    /// A saved directory of keyed references in three saves: several
    /// segment files (every merge goes to a file), three key files, a
    /// replaced key, a removed one and metadata. The store is gone, so
    /// nothing holds the directory.
    fn saved_dir(scratch: &TempDir, keys: u64) -> PathBuf {
        let mut rng = Rng(0x7E41_F100 + keys);
        let dir = scratch.0.join("store");
        let mut store = CatalogStore::create(&dir).expect("a fresh directory");
        store.set_spill_postings(0);
        for n in 0..keys {
            store.upsert(key(n), 1, rows(&mut rng)).expect("an upsert");
        }
        store.set_metadata(b"position 1".to_vec());
        store.save().expect("the first save");
        for n in keys..keys + 3 {
            store.upsert(key(n), 1, rows(&mut rng)).expect("an upsert");
        }
        store.save().expect("the second save");
        store
            .upsert(key(2), 2, rows(&mut rng))
            .expect("a replacement");
        assert!(store.remove_key(key(3), 2).expect("a removal"));
        store.save().expect("the third save");
        dir
    }

    fn verify(dir: &Path) -> Report {
        super::dir(dir)
    }

    /// The file and kind of each fault, for comparing.
    fn found(report: &Report) -> Vec<(&str, &FaultKind)> {
        report
            .faults
            .iter()
            .map(|fault| (fault.file.as_str(), &fault.kind))
            .collect()
    }

    /// The names of the files of `dir` that start with `prefix`, sorted.
    fn named(dir: &Path, prefix: &str) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(dir)
            .expect("the directory")
            .flatten()
            .filter_map(|entry| entry.file_name().into_string().ok())
            .filter(|name| name.starts_with(prefix))
            .collect();
        names.sort();
        names
    }

    /// Replace `name` in `dir` with what `damage` makes of its bytes, and
    /// put it back as it was when `check` is done.
    fn damaged<T>(
        dir: &Path,
        name: &str,
        damage: impl FnOnce(&mut Vec<u8>),
        check: impl FnOnce() -> T,
    ) -> T {
        let path = dir.join(name);
        let good = fs::read(&path).expect("the file");
        let mut bad = good.clone();
        damage(&mut bad);
        fs::write(&path, &bad).expect("the damaged file");
        let out = check();
        fs::write(&path, &good).expect("the file again");
        out
    }

    /// The bytes and modification time of every file of `dir`.
    fn contents(dir: &Path) -> Vec<(String, Vec<u8>, std::time::SystemTime)> {
        let mut all: Vec<_> = fs::read_dir(dir)
            .expect("the directory")
            .flatten()
            .map(|entry| {
                let meta = entry.metadata().expect("metadata");
                let name = entry.file_name().to_string_lossy().into_owned();
                // On Windows a lock file cannot be read while a store holds
                // its lock; its name and time are enough.
                let bytes = if name == manifest::LOCK {
                    Vec::new()
                } else {
                    fs::read(entry.path()).expect("a file")
                };
                (name, bytes, meta.modified().expect("a modification time"))
            })
            .collect();
        all.sort();
        all
    }

    #[test]
    fn a_clean_directory_reports_no_faults() {
        let scratch = TempDir::new("verify-clean");
        let dir = saved_dir(&scratch, 12);
        let segments = named(&dir, "seg-");
        let key_files = named(&dir, "keys-");
        assert!(
            segments.len() > 1 && key_files.len() > 1,
            "{segments:?} {key_files:?}"
        );
        let report = verify(&dir);
        assert_eq!(found(&report), [], "a clean directory");
        assert!(report.is_clean());
        let manifest = report.manifest.as_ref().expect("the manifest it read");
        assert_eq!(manifest, &Manifest::read(&dir).expect("the manifest"));
        assert_eq!(manifest.metadata(), b"position 1");
        // The manifest, every segment file and every key file, whole.
        let files: Vec<&String> = segments.iter().chain(&key_files).collect();
        let bytes: u64 = files
            .iter()
            .map(|name| fs::metadata(dir.join(name)).expect("a file").len())
            .sum::<u64>()
            + fs::metadata(dir.join(MANIFEST))
                .expect("the manifest")
                .len();
        assert_eq!(report.files_verified, files.len() + 1);
        assert_eq!(report.bytes_verified, bytes);
        // What it calls clean opens.
        MappedDir::map(&dir).expect("a directory that verifies maps");
        CatalogStore::open(&dir).expect("a directory that verifies opens");
    }

    #[test]
    fn verifying_takes_no_lock_and_changes_nothing() {
        let scratch = TempDir::new("verify-readonly");
        let dir = saved_dir(&scratch, 8);
        // A store that holds the directory, with nothing unsaved.
        let mut store = CatalogStore::open(&dir).expect("the store");
        let before = contents(&dir);
        assert_eq!(found(&verify(&dir)), []);
        assert_eq!(contents(&dir), before, "the files and their times");
        // The store has the directory still: a second one is refused, and
        // the store saves.
        assert!(matches!(
            CatalogStore::open(&dir),
            Err(StorageError::Locked)
        ));
        store
            .upsert(key(99), 1, [(1, 1), (2, 2)])
            .expect("an upsert");
        store.save().expect("a save after the verification");
        drop(store);

        // Without a lock file there is none afterwards either, and read-only
        // files verify.
        fs::remove_file(dir.join(manifest::LOCK)).expect("the lock file");
        let files: Vec<PathBuf> = fs::read_dir(&dir)
            .expect("the directory")
            .flatten()
            .map(|entry| entry.path())
            .collect();
        for path in &files {
            let mut permissions = fs::metadata(path).expect("metadata").permissions();
            permissions.set_readonly(true);
            fs::set_permissions(path, permissions).expect("read-only");
        }
        let report = verify(&dir);
        for path in &files {
            let mut permissions = fs::metadata(path).expect("metadata").permissions();
            #[expect(clippy::permissions_set_readonly_false, reason = "a test directory")]
            permissions.set_readonly(false);
            fs::set_permissions(path, permissions).expect("writable again");
        }
        assert_eq!(found(&report), []);
        assert!(!dir.join(manifest::LOCK).exists(), "no lock file is made");
    }

    #[test]
    fn a_directory_without_a_catalog_has_the_one_fault() {
        let scratch = TempDir::new("verify-none");
        let empty = scratch.0.join("empty");
        fs::create_dir_all(&empty).expect("an empty directory");
        for dir in [&empty, &scratch.0.join("absent")] {
            let report = verify(dir);
            assert_eq!(found(&report), [(MANIFEST, &FaultKind::Missing)]);
            assert_eq!(report.manifest, None);
            assert_eq!((report.files_verified, report.bytes_verified), (0, 0));
        }
        assert!(!empty.join(manifest::LOCK).exists(), "no lock file is made");
        // A file where the directory should be.
        let file = scratch.0.join("file");
        fs::write(&file, b"not a directory").expect("a file");
        let report = verify(&file);
        assert!(
            matches!(
                found(&report)[..],
                [(MANIFEST, FaultKind::Unreadable(_) | FaultKind::Missing)]
            ),
            "{:?}",
            report.faults
        );
        // A manifest that cannot be read: a directory of its name.
        let odd = scratch.0.join("odd");
        fs::create_dir_all(odd.join(MANIFEST)).expect("a directory for a manifest");
        let report = verify(&odd);
        assert!(
            matches!(found(&report)[..], [(MANIFEST, FaultKind::Unreadable(_))]),
            "{:?}",
            report.faults
        );
    }

    #[test]
    fn a_fault_reads_as_the_file_and_what_is_wrong() {
        let fault = |file: &str, kind: FaultKind| Fault {
            file: file.into(),
            kind,
        };
        let later = "a live reference has a key with a later record";
        for (fault, want) in [
            (fault(MANIFEST, FaultKind::Missing), "MANIFEST: missing"),
            (
                fault(
                    "seg-00000001.afs",
                    FaultKind::Unreadable(io::ErrorKind::PermissionDenied),
                ),
                "seg-00000001.afs: cannot be read: permission denied",
            ),
            (
                fault(
                    "seg-00000003.afs",
                    FaultKind::WrongLength {
                        declared: 96,
                        found: 88,
                    },
                ),
                "seg-00000003.afs: is 88 bytes, its manifest entry declares 96",
            ),
            (
                fault(MANIFEST, FaultKind::Truncated),
                "MANIFEST: the file ends early",
            ),
            (
                fault("keys-00000005.afk", FaultKind::Checksum),
                "keys-00000005.afk: checksum mismatch",
            ),
            (
                fault(
                    MANIFEST,
                    FaultKind::Invalid("unsupported format version 9".into()),
                ),
                "MANIFEST: unsupported format version 9",
            ),
            (
                fault(".", FaultKind::Disagrees(later.into())),
                ".: a live reference has a key with a later record",
            ),
            (
                fault("seg-0000ffff.afs", FaultKind::Unnamed),
                "seg-0000ffff.afs: not named by the manifest",
            ),
            (
                fault("MANIFEST.tmp", FaultKind::Leftover),
                "MANIFEST.tmp: left by a write that did not finish",
            ),
        ] {
            assert_eq!(fault.to_string(), want);
        }
    }

    /// Damage, truncate, remove and add a file of each kind: the report
    /// names the file and what is wrong, and nothing else.
    #[test]
    fn each_kind_of_file_is_checked() {
        let scratch = TempDir::new("verify-kinds");
        let dir = saved_dir(&scratch, 12);
        let segment = named(&dir, "seg-").remove(0);
        let key_file = named(&dir, "keys-").remove(0);
        for name in [MANIFEST, segment.as_str(), key_file.as_str()] {
            let len = fs::metadata(dir.join(name)).expect("a file").len();
            // One byte flipped, in the middle of the contents.
            let report = damaged(&dir, name, |b| b[len as usize / 2] ^= 0x10, || verify(&dir));
            let [fault] = &report.faults[..] else {
                panic!("{name} flipped: {:?}", report.faults)
            };
            assert_eq!(fault.file, name);
            assert!(
                matches!(
                    fault.kind,
                    FaultKind::Checksum | FaultKind::Invalid(_) | FaultKind::Disagrees(_)
                ),
                "{name} flipped: {fault}"
            );
            // Cut short.
            let report = damaged(&dir, name, |b| b.truncate(b.len() - 9), || verify(&dir));
            let [fault] = &report.faults[..] else {
                panic!("{name} cut: {:?}", report.faults)
            };
            assert_eq!(fault.file, name);
            if name == MANIFEST {
                assert_ne!(fault.kind, FaultKind::Missing, "{fault}");
            } else {
                let declared = len;
                let found = len - 9;
                assert_eq!(fault.kind, FaultKind::WrongLength { declared, found });
            }
            // Grown.
            let report = damaged(
                &dir,
                name,
                |b| b.extend_from_slice(&[0; 8]),
                || verify(&dir),
            );
            let [fault] = &report.faults[..] else {
                panic!("{name} grown: {:?}", report.faults)
            };
            assert_eq!(fault.file, name);
            if name != MANIFEST {
                let (declared, found) = (len, len + 8);
                assert_eq!(fault.kind, FaultKind::WrongLength { declared, found });
            }
            // Empty.
            let report = damaged(&dir, name, Vec::clear, || verify(&dir));
            let [fault] = &report.faults[..] else {
                panic!("{name} emptied: {:?}", report.faults)
            };
            assert_eq!(fault.file, name);
            // Removed.
            let path = dir.join(name);
            let good = fs::read(&path).expect("the file");
            fs::remove_file(&path).expect("the file goes");
            let report = verify(&dir);
            fs::write(&path, good).expect("the file comes back");
            assert_eq!(
                found(&report),
                [(name, &FaultKind::Missing)],
                "{name} removed"
            );
            // Damage does not outlive the test of it.
            assert_eq!(found(&verify(&dir)), [], "{name} put back");
        }
    }

    #[test]
    fn a_file_that_is_not_the_one_its_entry_describes_is_named() {
        let scratch = TempDir::new("verify-entry");
        let dir = saved_dir(&scratch, 12);
        let mut manifest = Manifest::read(&dir).expect("the manifest");
        let entry = manifest.entries[1];
        let name = entry.file_name();
        let write_manifest = |manifest: &Manifest| {
            let mut bytes = Vec::new();
            manifest.write(&mut bytes).expect("the manifest");
            fs::write(dir.join(MANIFEST), bytes).expect("the manifest is replaced");
        };
        // Each thing the entry declares of the file, declared otherwise.
        let say = |change: &dyn Fn(&mut manifest::ManifestEntry)| {
            let mut other = manifest.clone();
            change(&mut other.entries[1]);
            write_manifest(&other);
            verify(&dir)
        };
        let report = say(&|e| e.keys += 1);
        let [fault] = &report.faults[..] else {
            panic!("{:?}", report.faults)
        };
        assert_eq!(fault.file, name);
        assert!(
            matches!(&fault.kind, FaultKind::Disagrees(why) if why.contains("hashes")),
            "{fault}"
        );
        let report = say(&|e| e.postings += 1);
        let [fault] = &report.faults[..] else {
            panic!("{:?}", report.faults)
        };
        assert!(
            matches!(&fault.kind, FaultKind::Disagrees(why) if why.contains("postings")),
            "{fault}"
        );
        let report = say(&|e| {
            e.ids = e
                .ids
                .map(|(min, max)| (min, max.saturating_sub(1).max(min)));
        });
        if entry.ids.is_some_and(|(min, max)| max > min) {
            let [fault] = &report.faults[..] else {
                panic!("{:?}", report.faults)
            };
            assert!(
                matches!(&fault.kind, FaultKind::Disagrees(why) if why.contains("references")),
                "{fault}"
            );
        }
        // The same entry again, as it was.
        manifest.entries[1] = entry;
        write_manifest(&manifest);
        assert_eq!(found(&verify(&dir)), []);
    }

    /// Every fault is reported, not the first: files of each kind damaged
    /// at once, and files added.
    #[test]
    fn every_fault_is_reported() {
        let scratch = TempDir::new("verify-all");
        let dir = saved_dir(&scratch, 12);
        let segments = named(&dir, "seg-");
        let key_files = named(&dir, "keys-");
        let manifest = Manifest::read(&dir).expect("the manifest");
        let in_order: Vec<String> = manifest
            .entries()
            .iter()
            .map(manifest::ManifestEntry::file_name)
            .collect();
        // Two segments damaged in different ways, a key file removed.
        let (first, last) = (&in_order[0], &in_order[in_order.len() - 1]);
        let flip = |name: &str| {
            let path = dir.join(name);
            let mut bytes = fs::read(&path).expect("a file");
            let at = bytes.len() / 2;
            bytes[at] ^= 0x04;
            fs::write(path, bytes).expect("a damaged file");
        };
        flip(first);
        let path = dir.join(last);
        let bytes = fs::read(&path).expect("a file");
        fs::write(&path, &bytes[..bytes.len() - 8]).expect("a cut file");
        fs::remove_file(dir.join(&key_files[1])).expect("a key file goes");
        // Files that are not the manifest's, and files that are no one's.
        fs::write(dir.join("seg-0000ffff.afs"), b"another store's").expect("a segment");
        fs::write(dir.join("keys-0000fffe.afk"), b"a key file").expect("a key file");
        fs::write(dir.join("seg-0000fffd.tmp"), b"half a segment").expect("a temporary");
        fs::write(dir.join("MANIFEST.tmp"), b"half a manifest").expect("a temporary");
        fs::write(dir.join("notes.txt"), b"the operator's").expect("a note");
        fs::write(dir.join(manifest::LOCK), b"").expect("a lock file");
        let len = fs::metadata(&path).expect("the cut file").len();
        let report = verify(&dir);
        assert!(segments.len() >= 2 && first != last);
        let mut want: Vec<(String, FaultKind)> = vec![
            (first.clone(), FaultKind::Checksum),
            (
                last.clone(),
                FaultKind::WrongLength {
                    declared: len + 8,
                    found: len,
                },
            ),
            (key_files[1].clone(), FaultKind::Missing),
            ("MANIFEST.tmp".into(), FaultKind::Leftover),
            ("keys-0000fffe.afk".into(), FaultKind::Unnamed),
            ("seg-0000fffd.tmp".into(), FaultKind::Leftover),
            ("seg-0000ffff.afs".into(), FaultKind::Unnamed),
        ];
        // The first segment's fault may be any of the checks that the flip
        // trips; the rest are exact.
        let got: Vec<(String, FaultKind)> = report
            .faults
            .iter()
            .map(|fault| (fault.file.clone(), fault.kind.clone()))
            .collect();
        assert_eq!(got.len(), want.len(), "{:?}", report.faults);
        want[0].1 = got[0].1.clone();
        assert_eq!(got, want);
        assert_eq!(got[0].0, *first);
        assert!(!report.is_clean());
        // The files that passed are counted, the others are not: the
        // manifest, the segments but two, and the key files but one.
        assert_eq!(
            report.files_verified,
            1 + (segments.len() - 2) + (key_files.len() - 1)
        );
        // The manifest is still the one read.
        assert_eq!(report.manifest, Some(manifest));
    }

    /// A faulty file is named, and the checks that need it are not made.
    #[test]
    fn the_keys_are_checked_against_the_liveness() {
        let scratch = TempDir::new("verify-keys");
        let dir = scratch.0.join("store");
        let mut store = CatalogStore::create(&dir).expect("a fresh directory");
        store
            .upsert(key(1), 1, [(1, 1), (2, 2)])
            .expect("an upsert");
        store
            .upsert(key(1), 2, [(1, 1), (3, 3)])
            .expect("a replacement");
        store.save().expect("a save");
        drop(store);
        assert_eq!(found(&verify(&dir)), []);
        // Reference 0 is the key's older record, removed. A manifest that
        // calls it live contradicts the key file.
        let mut manifest = Manifest::read(&dir).expect("the manifest");
        assert!(!manifest.is_live(0) && manifest.is_live(1));
        manifest.live[0] |= 1;
        let mut bytes = Vec::new();
        manifest.write(&mut bytes).expect("the manifest");
        fs::write(dir.join(MANIFEST), bytes).expect("the manifest is replaced");
        let report = verify(&dir);
        let [fault] = &report.faults[..] else {
            panic!("{:?}", report.faults)
        };
        assert_eq!(fault.file, ".");
        assert!(
            matches!(&fault.kind, FaultKind::Disagrees(why) if why.contains("later record")),
            "{fault}"
        );
        assert!(MappedDir::map(&dir).is_err());

        // With the key file gone the check is not made: the one fault is
        // the missing file.
        let key_file = named(&dir, "keys-").remove(0);
        fs::remove_file(dir.join(&key_file)).expect("the key file goes");
        assert_eq!(
            found(&verify(&dir)),
            [(key_file.as_str(), &FaultKind::Missing)]
        );
    }

    #[test]
    fn a_section_a_store_could_not_keep_is_a_fault() {
        let scratch = TempDir::new("verify-sections");
        let dir = saved_dir(&scratch, 6);
        let manifest = Manifest::read(&dir).expect("the manifest");
        let with = |flags: u32| {
            let mut manifest = manifest.clone();
            manifest.unknown.push(Section {
                tag: 77,
                flags,
                bytes: b"a later version's".to_vec(),
            });
            let mut bytes = Vec::new();
            manifest.write(&mut bytes).expect("the manifest");
            fs::write(dir.join(MANIFEST), bytes).expect("the manifest is replaced");
            verify(&dir)
        };
        // One to keep is read and kept by every store.
        assert_eq!(found(&with(KEEP)), []);
        // One a store could not keep: a mapping reads it, a store refuses.
        let report = with(0);
        assert!(
            matches!(&found(&report)[..], [(MANIFEST, FaultKind::Invalid(why))] if why.contains("77")),
            "{:?}",
            report.faults
        );
        assert!(MappedDir::map(&dir).is_ok());
        assert!(CatalogStore::open(&dir).is_err());
        // One a reader needs is refused by every reader.
        let report = with(REQUIRED);
        assert!(
            matches!(&found(&report)[..], [(MANIFEST, FaultKind::Invalid(_))]),
            "{:?}",
            report.faults
        );
        assert!(MappedDir::map(&dir).is_err());
        // A later version's format.
        let mut bytes = fs::read(dir.join(MANIFEST)).expect("the manifest");
        bytes[4] = 9;
        fs::write(dir.join(MANIFEST), bytes).expect("a later version's manifest");
        let report = verify(&dir);
        assert!(
            matches!(&found(&report)[..], [(MANIFEST, FaultKind::Invalid(why))] if why.contains("version 9")),
            "{:?}",
            report.faults
        );
    }

    /// What the verifier calls clean is what a full map reads, byte by
    /// byte: every flip and every cut of each kind of file.
    #[test]
    fn a_directory_is_clean_exactly_when_it_maps() {
        let scratch = TempDir::new("verify-agree");
        let dir = saved_dir(&scratch, 4);
        let smallest = |prefix: &str| {
            named(&dir, prefix)
                .into_iter()
                .min_by_key(|name| fs::metadata(dir.join(name)).expect("a file").len())
                .expect("a file")
        };
        let (segment, key_file) = (smallest("seg-"), smallest("keys-"));
        for name in [MANIFEST, segment.as_str(), key_file.as_str()] {
            let good = fs::read(dir.join(name)).expect("the file");
            let agree = |bytes: Vec<u8>, what: String| {
                fs::write(dir.join(name), bytes).expect("the damaged file");
                let clean = verify(&dir).is_clean();
                let mapped = MappedDir::map(&dir).is_ok();
                assert_eq!(clean, mapped, "{name}: {what}");
                clean
            };
            let mut unnoticed = 0;
            for at in 0..good.len() {
                for bit in [0x01u8, 0x80] {
                    let mut bad = good.clone();
                    bad[at] ^= bit;
                    unnoticed +=
                        usize::from(agree(bad, format!("bit {bit:#x} of byte {at} flipped")));
                }
            }
            for len in 0..good.len() {
                assert!(!agree(good[..len].to_vec(), format!("cut to {len} bytes")));
            }
            fs::write(dir.join(name), &good).expect("the file again");
            // Bytes no check reads exist (a manifest's removals words); a
            // flip that nothing notices is the exception.
            assert!(
                unnoticed < good.len() / 4 + 16,
                "{name}: {unnoticed} of {}",
                good.len()
            );
        }
        assert_eq!(found(&verify(&dir)), []);
        Catalog::map_dir(&dir).expect("the directory");
    }
}
