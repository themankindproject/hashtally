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

fn of_io(e: &io::Error) -> FaultKind {
    if e.kind() == io::ErrorKind::NotFound {
        FaultKind::Missing
    } else {
        FaultKind::Unreadable(e.kind())
    }
}

fn of_storage(e: StorageError) -> FaultKind {
    match e {
        StorageError::Io(e) => of_io(&e),
        StorageError::Truncated => FaultKind::Truncated,
        StorageError::Checksum => FaultKind::Checksum,
        other => FaultKind::Invalid(other.to_string()),
    }
}

#[cfg(test)]
mod tests;
