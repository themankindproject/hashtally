//! The manifest of a catalog directory (`mmap`), and its reader.
//!
//! A directory holds one catalog: a `MANIFEST` and one segment snapshot
//! per segment (see [`crate::CatalogStore`] for the names and the order
//! they are written in). The manifest says which segments make the catalog
//! and what the catalog knows of its references; the segments are
//! immutable (see
//! [`CatalogStore`](crate::CatalogStore#files-that-never-change)), so a
//! change writes new segment files and a new manifest and lets the old ones
//! go.
//!
//! ```text
//! 0   "AFCM"            4   version u32 = 2
//! 8   generation u64    16  reference_count u64
//! 24  segment_count u64 32  next_file u32
//! 36  flags u32         (bit 0: the catalog stores references as gaps)
//! 40  store id, 16 bytes (a u128, little-endian)
//! 56  section_count u32 60  zero u32
//! 64  live bitmap, one bit per id, LSB first, ceil(n / 8) bytes
//!     (zero-padded to 8)
//!     segment_count entries of 40 bytes, in catalog order (largest first)
//!     section_count sections, each:
//!       tag u32, flags u32, len u64, then len bytes (zero-padded to 8)
//!     checksum u64
//! ```
//!
//! Format 1, which hashtally 0.1 writes, has neither the store id nor the
//! sections: its bitmap starts at byte 40 and its entries are followed by
//! the checksum. This version reads both formats and writes format 2,
//! which 0.1 refuses as an unsupported version.
//!
//! # Sections
//!
//! What a manifest holds beyond the segments goes into sections, so that
//! a later version can add to the manifest without a new format, and a
//! version that does not know a section can tell what it may do with it.
//! Two flags say so:
//!
//! - bit 0, **required**: a reader that does not know the tag refuses the
//!   manifest ([`StorageError::UnsupportedFeature`]): it cannot read the
//!   catalog without it. A section that names files of the directory must
//!   be required, or a copy made by a version that does not know it would
//!   leave its files behind.
//! - bit 1, **keep**: a store that does not know the tag writes the
//!   section unchanged into every manifest it saves. A store that opens a
//!   directory with an unknown section without this flag refuses to, since
//!   it could not keep the section right.
//!
//! A section with a flag above these is taken as required. A tag appears
//! once at most. This version knows two:
//!
//! - tag 1, the **metadata** (keep): the bytes of
//!   [`CatalogStore::set_metadata`](crate::CatalogStore::set_metadata).
//! - tag 2, the **key files** (required): 24 bytes per key file, in id
//!   order: its file id (`u32`), the first id it holds a record of (`u32`),
//!   its record count (`u32`), a zero word and its length in bytes
//!   (`u64`); see [`crate::storage::keys`] for the file.
//!
//! A section is written only when it has something to hold.
//!
//! The store id is drawn at random when a store is created (or when a
//! store first saves a directory of format 1), so two directories created
//! apart never share one, and a copy of a directory keeps it. The metadata
//! is the store's owner's: saved with the catalog, atomically, and not
//! read by this crate.
//!
//! An entry is the segment's file id (`u32`), its removals (`u32`), its
//! length in bytes (`u64`), its key count (`u64`), its posting count
//! (`u64`) and its reference range (`min u32`, `max u32`, both zero
//! without postings): what a load checks the file against before it trusts
//! a mapping of it.
//!
//! The removals word records what the catalog knew of the segment's
//! removals when it was saved: bit 31 is set in every word this version
//! writes, bit 30 says the segment may hold postings of removed
//! references, and for the first segment bits 0 to 29 count the removals
//! weighed against it (saturating). Earlier versions write the word as
//! zero and ignore it, and so does the checksum, which they compute: a
//! zero word records nothing, and the segment is then taken to hold the
//! postings of every removed reference in its range. What a load takes
//! from the word only narrows that, so a damaged one can delay or hasten
//! a compaction and nothing else.
//!
//! A header flag this version does not know is refused, and so is a key
//! file entry whose zero word is not zero. The checksum folds the header
//! words (the flags with `next_file`), in format 2 the store id's two
//! halves and the section count, the bitmap bytes as little-endian 64-bit
//! words (the last one zero-padded), each segment entry's five words and,
//! in format 2, each section's `tag | flags << 32`, its length and its
//! bytes as words, as [`Checksum`] does elsewhere.
//!
//! The generation rises by one with every manifest written, and a store
//! refuses to replace a manifest whose generation is not the one it last
//! read or wrote: that is what a second writer looks like. File ids are
//! never reused, so a file a crash left behind can never be mistaken for a
//! newer segment that happens to take its name.

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;
use std::io::Write;
use std::path::Path;

use crate::storage::keys::{self, KeyFile};
use crate::storage::snapshot::{
    Checksum, SegmentShape, coding_flags, coding_of_flags, pad_len, sums_match,
};
use crate::{RefCoding, StorageError};

/// The first bytes of a manifest.
const MAGIC: &[u8; 4] = b"AFCM";

/// Bytes before the liveness bitmap.
const HEADER: usize = 64;
/// Bytes before the liveness bitmap in format 1.
const HEADER_1: usize = 40;
/// Bytes of one segment entry.
const ENTRY: usize = 40;
/// Bytes of one key file entry.
const KEY_ENTRY: usize = 24;
/// Bytes before a section's own.
const SECTION_HEAD: usize = 16;
/// A reader that does not know the section's tag refuses the manifest.
pub(super) const REQUIRED: u32 = 1;
/// A store that does not know the section's tag keeps it as it is.
pub(super) const KEEP: u32 = 2;
/// The section of the owner's metadata.
const METADATA: u32 = 1;
/// The section of the key files.
const KEY_FILES: u32 = 2;
/// Version of the manifest format this crate writes; it reads 1 as well.
pub(super) const VERSION: u32 = 2;
/// Name of the file that names the catalog.
pub(super) const MANIFEST: &str = "MANIFEST";
/// Name of a manifest being written.
pub(super) const MANIFEST_TEMP: &str = "MANIFEST.tmp";
/// The file a store holds locked for as long as it writes the directory.
/// It stays when the store goes; only the lock on it is released.
pub(super) const LOCK: &str = "LOCK";
/// Bytes of a manifest up to the end of its generation.
pub(super) const GENERATION_END: usize = 16;
/// A segment count no real catalog reaches; a larger one is a corrupt file
/// rather than a reason to allocate.
const MAX_SEGMENTS: u64 = 1 << 24;

/// One segment a [`Manifest`] names: its file, its shape and its
/// references, which a load checks the file against before it trusts a
/// mapping of it.
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ManifestEntry {
    pub(super) file: u32,
    pub(super) bytes: u64,
    pub(super) keys: u64,
    pub(super) postings: u64,
    /// Smallest and largest reference of the segment, or `None` without
    /// postings.
    pub(super) ids: Option<(u32, u32)>,
    /// What the catalog knew of the segment's removals (see the module
    /// docs).
    pub(super) removals: u32,
}

/// The manifest of a catalog directory: which segment files make the
/// catalog, its id space and its removals, and the generation of the save
/// that wrote it.
///
/// A [`CatalogStore`](crate::CatalogStore) writes it; [`Manifest::read`]
/// reads it without mapping a segment, for a process that copies a
/// directory (see [`crate::storage::replica`]) or watches one change. Every check of
/// a load runs on it: the checksum, the id space, and file ids that a store
/// gave out and that name one segment each.
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
#[derive(Clone, PartialEq, Eq)]
pub struct Manifest {
    /// The format of the file read, or the one to write.
    pub(super) version: u32,
    /// Drawn at random when the store was created; zero in format 1.
    pub(super) store_id: u128,
    /// The bytes the store's owner saved with the catalog.
    pub(super) metadata: Vec<u8>,
    pub(super) generation: u64,
    pub(super) reference_count: u64,
    /// The id the next segment file gets; ids are never reused.
    pub(super) next_file: u32,
    /// How the catalog stores the references of the segments it builds
    /// and merges.
    pub(super) ref_coding: RefCoding,
    /// The liveness bitmap, one bit per id, as the file holds it.
    pub(super) live: Vec<u8>,
    pub(super) entries: Vec<ManifestEntry>,
    /// The key files, in id order; none in format 1.
    pub(super) key_files: Vec<KeyFile>,
    /// Sections of tags this version does not know, as read.
    pub(super) unknown: Vec<Section>,
}

/// A section of the manifest that this version does not know.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Section {
    pub(super) tag: u32,
    pub(super) flags: u32,
    pub(super) bytes: Vec<u8>,
}

impl Section {
    /// Whether a store that does not know the section may keep it as it
    /// is in the manifests it saves.
    pub(super) fn kept(&self) -> bool {
        self.flags & KEEP != 0
    }
}

impl Manifest {
    /// The name of the manifest file in a catalog directory. A copy of a
    /// directory writes it last, once every segment file it names is in
    /// place.
    pub const FILE_NAME: &'static str = MANIFEST;

    /// Read the manifest of the catalog directory `dir`.
    ///
    /// # Errors
    ///
    /// [`StorageError::Io`] when the file cannot be read (`NotFound` when
    /// the directory holds no catalog), and the errors of
    /// [`Manifest::from_bytes`].
    pub fn read(dir: impl AsRef<Path>) -> Result<Manifest, StorageError> {
        read(&std::fs::read(dir.as_ref().join(MANIFEST))?)
    }

    /// Read a manifest from `bytes`, the whole file's contents.
    ///
    /// # Errors
    ///
    /// [`StorageError`] when the bytes are not a manifest this version
    /// reads, are cut short, do not match their checksum, or describe
    /// segments outside the id space or a file id the store did not give.
    pub fn from_bytes(bytes: &[u8]) -> Result<Manifest, StorageError> {
        read(bytes)
    }

    /// The generation of the save that wrote this manifest: 1 for a
    /// directory's first save, one more for each save after it.
    ///
    /// Generations order the saves of one store only. A directory created
    /// again from nothing starts over at 1.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// The id of the store that wrote this manifest, drawn at random when
    /// the store was created; `None` in a manifest of format 1, which
    /// hashtally 0.1 wrote.
    ///
    /// A directory created again from nothing has another id, so
    /// `(store_id, generation)` names one save of one catalog, where the
    /// generation alone starts over at 1. A copy of a directory
    /// ([`replica::sync`](crate::replica::sync)) keeps the id.
    #[must_use]
    pub fn store_id(&self) -> Option<u128> {
        (self.version > 1).then_some(self.store_id)
    }

    /// The bytes the store's owner saved with this catalog
    /// ([`CatalogStore::set_metadata`](crate::CatalogStore::set_metadata)),
    /// typically the position in its source of truth that the catalog has
    /// caught up to. Empty when none were set, and in format 1.
    #[must_use]
    pub fn metadata(&self) -> &[u8] {
        &self.metadata
    }

    /// The version of the file's format: 2 for a manifest this version
    /// wrote, 1 for one of hashtally 0.1.
    #[must_use]
    pub fn format_version(&self) -> u32 {
        self.version
    }

    /// Ids assigned so far, live or not, as
    /// [`Catalog::reference_count`](crate::Catalog::reference_count) of
    /// the catalog saved.
    #[must_use]
    pub fn reference_count(&self) -> usize {
        self.reference_count as usize
    }

    /// References not removed.
    #[must_use]
    pub fn live_count(&self) -> usize {
        let n = self.reference_count as usize;
        let (whole, rest) = (n / 8, n % 8);
        let full: usize = self.live[..whole]
            .iter()
            .map(|b| b.count_ones() as usize)
            .sum();
        // Bits past the last id are not ids, whatever the file holds there.
        let last = self
            .live
            .get(whole)
            .map_or(0, |&b| (b & ((1u8 << rest) - 1)).count_ones() as usize);
        full + last
    }

    /// `true` if `id` was assigned and had not been removed when the
    /// catalog was saved.
    #[must_use]
    pub fn is_live(&self, id: u32) -> bool {
        u64::from(id) < self.reference_count && self.live[id as usize / 8] & (1 << (id % 8)) != 0
    }

    /// How the catalog stores the references of the segments it builds.
    #[must_use]
    pub fn ref_coding(&self) -> RefCoding {
        self.ref_coding
    }

    /// The segments, largest first, as the catalog lists them.
    #[must_use]
    pub fn entries(&self) -> &[ManifestEntry] {
        &self.entries
    }

    /// Postings across all segments, as
    /// [`Catalog::posting_count`](crate::Catalog::posting_count) of the
    /// catalog saved.
    #[must_use]
    pub fn posting_count(&self) -> u64 {
        // Saturating: the counts are only checked against the segment
        // files when a catalog is loaded, and a manifest read on its own
        // may hold any.
        self.entries
            .iter()
            .fold(0u64, |n, e| n.saturating_add(e.postings))
    }

    /// Write the manifest, in format 2 whatever format it was read from.
    pub(super) fn write(&self, w: &mut impl Write) -> std::io::Result<()> {
        let sections = self.sections();
        let mut ck = Checksum::new();
        w.write_all(MAGIC)?;
        w.write_all(&VERSION.to_le_bytes())?;
        ck.word(u64::from(VERSION));
        for word in [
            self.generation,
            self.reference_count,
            self.entries.len() as u64,
        ] {
            ck.word(word);
            w.write_all(&word.to_le_bytes())?;
        }
        let flags = coding_flags(self.ref_coding);
        ck.word(u64::from(self.next_file) | u64::from(flags) << 32);
        w.write_all(&self.next_file.to_le_bytes())?;
        w.write_all(&flags.to_le_bytes())?;
        let id = self.store_id.to_le_bytes();
        let (low, high) = id.split_at(8);
        for half in [low, high] {
            ck.word(u64::from_le_bytes(half.try_into().expect("8 bytes")));
        }
        w.write_all(&id)?;
        let section_count = u32::try_from(sections.len()).expect("a few sections");
        ck.word(u64::from(section_count));
        w.write_all(&section_count.to_le_bytes())?;
        w.write_all(&0u32.to_le_bytes())?;
        let bitmap = &self.live[..(self.reference_count as usize).div_ceil(8)];
        ck.words(bitmap);
        w.write_all(bitmap)?;
        let pad = pad_len((HEADER + bitmap.len()) as u64);
        w.write_all(&[0u8; 8][..pad])?;
        for entry in &self.entries {
            let (min, max) = entry.ids.unwrap_or((0, 0));
            w.write_all(&entry.file.to_le_bytes())?;
            w.write_all(&entry.removals.to_le_bytes())?;
            for word in [entry.bytes, entry.keys, entry.postings] {
                ck.word(word);
                w.write_all(&word.to_le_bytes())?;
            }
            w.write_all(&min.to_le_bytes())?;
            w.write_all(&max.to_le_bytes())?;
            ck.word(u64::from(entry.file));
            ck.word(u64::from(min) | u64::from(max) << 32);
        }
        for (tag, flags, bytes) in sections {
            let len = bytes.len() as u64;
            ck.word(u64::from(tag) | u64::from(flags) << 32);
            ck.word(len);
            ck.words(&bytes);
            w.write_all(&tag.to_le_bytes())?;
            w.write_all(&flags.to_le_bytes())?;
            w.write_all(&len.to_le_bytes())?;
            w.write_all(&bytes)?;
            w.write_all(&[0u8; 8][..pad_len(len)])?;
        }
        w.write_all(&ck.finish().to_le_bytes())?;
        w.flush()
    }

    /// The sections to write: the ones this version knows that have
    /// something to hold, then the unknown ones as they were read.
    fn sections(&self) -> Vec<(u32, u32, alloc::borrow::Cow<'_, [u8]>)> {
        use alloc::borrow::Cow;
        let mut sections = Vec::new();
        if !self.metadata.is_empty() {
            sections.push((METADATA, KEEP, Cow::Borrowed(self.metadata.as_slice())));
        }
        if !self.key_files.is_empty() {
            let mut bytes = Vec::with_capacity(self.key_files.len() * KEY_ENTRY);
            for key_file in &self.key_files {
                for word in [key_file.file, key_file.first, key_file.count, 0] {
                    bytes.extend_from_slice(&word.to_le_bytes());
                }
                bytes.extend_from_slice(&key_file.bytes.to_le_bytes());
            }
            sections.push((KEY_FILES, REQUIRED, Cow::Owned(bytes)));
        }
        for section in &self.unknown {
            sections.push((
                section.tag,
                section.flags,
                Cow::Borrowed(section.bytes.as_slice()),
            ));
        }
        sections
    }
}

impl fmt::Debug for Manifest {
    /// The liveness table is summed rather than listed: it holds one entry
    /// per id.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Manifest")
            .field("format_version", &self.version)
            .field("store_id", &self.store_id().map(|id| format!("{id:032x}")))
            .field("metadata_len", &self.metadata.len())
            .field("generation", &self.generation)
            .field("reference_count", &self.reference_count)
            .field("live_count", &self.live_count())
            .field("next_file", &self.next_file)
            .field("ref_coding", &self.ref_coding)
            .field("entries", &self.entries)
            .field("key_files", &self.key_files.len())
            .field("unknown_sections", &self.unknown.len())
            .finish_non_exhaustive()
    }
}

impl ManifestEntry {
    /// The segment file's name in the directory, `seg-<8 hex digits>.afs`.
    #[must_use]
    pub fn file_name(&self) -> String {
        segment_name(self.file)
    }

    /// The segment file's length in bytes.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Distinct hashes in the segment.
    #[must_use]
    pub fn hash_count(&self) -> u64 {
        self.keys
    }

    /// The name of [`ManifestEntry::hash_count`] before 0.2.
    #[deprecated(since = "0.2.0", note = "renamed to `hash_count`")]
    #[must_use]
    pub fn key_count(&self) -> u64 {
        self.hash_count()
    }

    /// Postings in the segment.
    #[must_use]
    pub fn posting_count(&self) -> u64 {
        self.postings
    }

    /// Smallest and largest reference with a posting in the segment, or
    /// `None` when it has none.
    #[must_use]
    pub fn references(&self) -> Option<(u32, u32)> {
        self.ids
    }

    /// What the segment file of this entry holds that the entry does not
    /// declare, or `None` when it is the segment the entry describes.
    pub(super) fn mismatch(&self, shape: SegmentShape) -> Option<String> {
        let range = |ids: Option<(u32, u32)>| {
            ids.map_or_else(
                || String::from("no references"),
                |(min, max)| format!("references {min} to {max}"),
            )
        };
        let SegmentShape {
            hashes,
            postings,
            ids,
        } = shape;
        if hashes != self.keys {
            Some(format!(
                "holds {hashes} hashes, its manifest entry declares {}",
                self.keys
            ))
        } else if postings != self.postings {
            Some(format!(
                "holds {postings} postings, its manifest entry declares {}",
                self.postings
            ))
        } else if ids != self.ids {
            Some(format!(
                "holds {}, its manifest entry declares {}",
                range(ids),
                range(self.ids)
            ))
        } else {
            None
        }
    }
}

/// The file name of segment `file`.
pub(super) fn segment_name(file: u32) -> String {
    format!("seg-{file:08x}.afs")
}

/// The file name a segment is written to before it is renamed.
pub(super) fn temp_name(file: u32) -> String {
    format!("seg-{file:08x}.tmp")
}

/// The id of the segment file called `name`, if that is a segment's name.
pub(super) fn segment_id(name: &str) -> Option<u32> {
    file_id(name, "seg-", ".afs")
}

/// The id of the segment or key file called `name`, if it is either: a
/// file a manifest names.
pub(super) fn named_id(name: &str) -> Option<u32> {
    segment_id(name).or_else(|| file_id(name, "keys-", ".afk"))
}

/// The id of the segment whose temporary file is called `name`.
pub(super) fn temp_id(name: &str) -> Option<u32> {
    file_id(name, "seg-", ".tmp")
}

/// Whether `name` is the name of a file being written.
pub(super) fn is_temp(name: &str) -> bool {
    name == MANIFEST_TEMP || temp_id(name).is_some()
}

/// The id in `<prefix><8 hex><suffix>`, as [`segment_name`] spells it.
fn file_id(name: &str, prefix: &str, suffix: &str) -> Option<u32> {
    let digits = name.strip_prefix(prefix)?.strip_suffix(suffix)?;
    let spelled = digits.len() == 8
        && digits
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    spelled
        .then(|| u32::from_str_radix(digits, 16).ok())
        .flatten()
}

/// The generation of the manifest that starts with `head`, or `None` when
/// those bytes do not start a manifest.
pub(super) fn generation(head: &[u8; GENERATION_END]) -> Option<u64> {
    let (magic, rest) = head.split_at(4);
    (magic == MAGIC).then(|| u64::from_le_bytes(rest[4..].try_into().expect("8 bytes")))
}

/// Refuse file ids a store did not give: a store gives each file the next
/// id and never reuses one, so an id at or past the next is not one of its
/// own, and one file named twice would be mapped twice and its postings
/// counted twice.
fn check_files(
    entries: &[ManifestEntry],
    key_files: &[KeyFile],
    next_file: u32,
) -> Result<(), StorageError> {
    let mut files: Vec<u32> = entries
        .iter()
        .map(|e| e.file)
        .chain(key_files.iter().map(|k| k.file))
        .collect();
    if files.iter().any(|&file| file >= next_file) {
        return Err(StorageError::Corrupt(
            "a segment file id at or past the next one",
        ));
    }
    files.sort_unstable();
    if files.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(StorageError::Corrupt("a segment file named twice"));
    }
    Ok(())
}

/// A manifest as its file holds it, every check made: the liveness table
/// is still the file's bitmap, a bit per id.
struct Checked<'a> {
    version: u32,
    store_id: u128,
    metadata: &'a [u8],
    generation: u64,
    reference_count: u64,
    next_file: u32,
    ref_coding: RefCoding,
    bitmap: &'a [u8],
    entries: Vec<ManifestEntry>,
    key_files: Vec<KeyFile>,
    unknown: Vec<Section>,
    /// Bytes the manifest takes, up to the end of its checksum.
    len: usize,
}

/// Read a manifest from `bytes`, the whole file's contents.
pub(super) fn read(bytes: &[u8]) -> Result<Manifest, StorageError> {
    Ok(manifest_of(check(bytes)?))
}

/// Read a manifest from `bytes` as [`read`] does, and refuse bytes after
/// its checksum, which a load ignores: a manifest this crate writes has
/// none, and what follows one is a file that was written over without being
/// cut, or appended to.
pub(super) fn read_whole(bytes: &[u8]) -> Result<Manifest, StorageError> {
    let checked = check(bytes)?;
    if checked.len != bytes.len() {
        return Err(StorageError::Corrupt("bytes after the end of the manifest"));
    }
    Ok(manifest_of(checked))
}

/// The manifest that `checked` describes, with its own copy of the bitmap
/// and the metadata.
fn manifest_of(checked: Checked<'_>) -> Manifest {
    let Checked {
        version,
        store_id,
        metadata,
        generation,
        reference_count,
        next_file,
        ref_coding,
        bitmap,
        entries,
        key_files,
        unknown,
        len: _,
    } = checked;
    Manifest {
        version,
        store_id,
        metadata: metadata.to_vec(),
        generation,
        reference_count,
        next_file,
        ref_coding,
        live: bitmap.to_vec(),
        entries,
        key_files,
        unknown,
    }
}

/// What a copy of a directory needs of its manifest: the generation, the
/// store id ([`Manifest::store_id`]) and the files.
pub(super) struct Segments {
    pub(super) generation: u64,
    pub(super) store_id: Option<u128>,
    pub(super) entries: Vec<ManifestEntry>,
    pub(super) key_files: Vec<KeyFile>,
}

/// The segments of the manifest in `bytes`, with every check of [`read`]
/// and without copying its liveness bitmap or its metadata, which a copy
/// of the directory has no use for.
pub(super) fn read_segments(bytes: &[u8]) -> Result<Segments, StorageError> {
    let checked = check(bytes)?;
    Ok(Segments {
        generation: checked.generation,
        store_id: (checked.version > 1).then_some(checked.store_id),
        entries: checked.entries,
        key_files: checked.key_files,
    })
}

/// The store id and the section count of a format 2 header `head`,
/// folded into `ck`.
fn read_extension(head: &[u8], ck: &mut Checksum) -> Result<(u128, u32), StorageError> {
    let id: [u8; 16] = head[40..56].try_into().expect("16 bytes");
    let section_count = u32::from_le_bytes(head[56..60].try_into().expect("4 bytes"));
    if head[60..64] != [0; 4] {
        return Err(StorageError::Corrupt("a reserved word is not zero"));
    }
    let (low, high) = id.split_at(8);
    for half in [low, high] {
        ck.word(u64::from_le_bytes(half.try_into().expect("8 bytes")));
    }
    ck.word(u64::from(section_count));
    Ok((u128::from_le_bytes(id), section_count))
}

/// What the sections of a manifest hold.
#[derive(Default)]
struct Sections<'a> {
    metadata: &'a [u8],
    key_files: Vec<KeyFile>,
    unknown: Vec<Section>,
}

/// Read `count` sections from `start` on, fold them into `ck`, and return
/// what they hold and where they end. An unknown section that is required
/// (or has a flag this version does not know) is refused.
fn read_sections<'a>(
    bytes: &'a [u8],
    start: usize,
    count: u32,
    reference_count: u64,
    ck: &mut Checksum,
) -> Result<(Sections<'a>, usize), StorageError> {
    let mut sections = Sections::default();
    let mut tags = Vec::new();
    let mut at = start;
    for _ in 0..count {
        let (head, body_at) = section(bytes, at, 1, SECTION_HEAD)?;
        let word = |at: usize| u32::from_le_bytes(head[at..at + 4].try_into().expect("4 bytes"));
        let (tag, flags) = (word(0), word(4));
        let len = u64::from_le_bytes(head[8..16].try_into().expect("8 bytes"));
        let len = usize::try_from(len)
            .map_err(|_| StorageError::Corrupt("a count exceeds the address space"))?;
        let (body, end) = section(bytes, body_at, len, 1)?;
        ck.word(u64::from(tag) | u64::from(flags) << 32);
        ck.word(len as u64);
        ck.words(body);
        if tags.contains(&tag) {
            return Err(StorageError::Corrupt("a manifest section appears twice"));
        }
        tags.push(tag);
        match tag {
            METADATA => sections.metadata = body,
            KEY_FILES => sections.key_files = read_key_files(body, reference_count)?,
            _ if flags & REQUIRED != 0 || flags & !(REQUIRED | KEEP) != 0 => {
                return Err(StorageError::UnsupportedFeature(tag));
            }
            _ => sections.unknown.push(Section {
                tag,
                flags,
                bytes: body.to_vec(),
            }),
        }
        at = end + pad_len(len as u64);
    }
    Ok((sections, at))
}

/// Read the key file entries in `body` and check them: in id order, each
/// within the id space, none overlapping another and each of the length
/// its count gives.
fn read_key_files(body: &[u8], reference_count: u64) -> Result<Vec<KeyFile>, StorageError> {
    if !body.len().is_multiple_of(KEY_ENTRY) {
        return Err(StorageError::Corrupt(
            "the key file section is not whole entries",
        ));
    }
    let mut key_files: Vec<KeyFile> = Vec::with_capacity(body.len() / KEY_ENTRY);
    for entry in body.as_chunks::<KEY_ENTRY>().0 {
        let word = |at: usize| u32::from_le_bytes(entry[at..at + 4].try_into().expect("4 bytes"));
        let (file, first, count) = (word(0), word(4), word(8));
        let bytes = u64::from_le_bytes(entry[16..24].try_into().expect("8 bytes"));
        if word(12) != 0 {
            return Err(StorageError::Corrupt(
                "a key file entry's zero word is not zero",
            ));
        }
        let key_file = KeyFile {
            file,
            first,
            count,
            bytes,
        };
        let after = key_files.last().map_or(0, KeyFile::end);
        if count == 0
            || bytes != keys::file_len(count)
            || u64::from(first) < after
            || key_file.end() > reference_count
        {
            return Err(StorageError::Corrupt(
                "a key file entry out of order or outside the id space",
            ));
        }
        key_files.push(key_file);
    }
    Ok(key_files)
}

/// Read one segment entry, fold it into `ck` and check it against the id
/// space.
fn read_entry(
    entry: &[u8; ENTRY],
    reference_count: u64,
    ck: &mut Checksum,
) -> Result<ManifestEntry, StorageError> {
    let word = |at: usize| u64::from_le_bytes(entry[at..at + 8].try_into().expect("8 bytes"));
    let file = u32::from_le_bytes(entry[0..4].try_into().expect("4 bytes"));
    let removals = u32::from_le_bytes(entry[4..8].try_into().expect("4 bytes"));
    let (bytes, keys, postings) = (word(8), word(16), word(24));
    let min = u32::from_le_bytes(entry[32..36].try_into().expect("4 bytes"));
    let max = u32::from_le_bytes(entry[36..40].try_into().expect("4 bytes"));
    ck.word(bytes);
    ck.word(keys);
    ck.word(postings);
    ck.word(u64::from(file));
    ck.word(u64::from(min) | u64::from(max) << 32);
    if postings == 0 && (min != 0 || max != 0) {
        return Err(StorageError::Corrupt("a reference range without postings"));
    }
    if postings > 0 && min > max {
        return Err(StorageError::Corrupt("an inverted reference range"));
    }
    if postings > 0 && u64::from(max) >= reference_count {
        return Err(StorageError::Corrupt(
            "a segment references an id outside the id space",
        ));
    }
    Ok(ManifestEntry {
        file,
        bytes,
        keys,
        postings,
        ids: (postings > 0).then_some((min, max)),
        removals,
    })
}

/// Check a manifest in `bytes`, the whole file's contents, and take it
/// apart.
fn check(bytes: &[u8]) -> Result<Checked<'_>, StorageError> {
    let start = bytes.get(..8).ok_or(StorageError::Truncated)?;
    if start[..4] != *MAGIC {
        return Err(StorageError::BadMagic);
    }
    let version = u32::from_le_bytes(start[4..8].try_into().expect("4 bytes"));
    let header = match version {
        1 => HEADER_1,
        VERSION => HEADER,
        _ => return Err(StorageError::UnsupportedVersion(version)),
    };
    let head = bytes.get(..header).ok_or(StorageError::Truncated)?;
    let mut words = head[8..32].as_chunks::<8>().0.iter();
    let mut next_word = || words.next().map(|&w| u64::from_le_bytes(w));
    let generation = next_word().ok_or(StorageError::Truncated)?;
    let reference_count = next_word().ok_or(StorageError::Truncated)?;
    let n_segments = next_word().ok_or(StorageError::Truncated)?;
    let next_file = u32::from_le_bytes(head[32..36].try_into().expect("4 bytes"));
    let flags = u32::from_le_bytes(head[36..40].try_into().expect("4 bytes"));
    let ref_coding = coding_of_flags(flags)?;
    if n_segments > MAX_SEGMENTS {
        return Err(StorageError::Corrupt("implausible segment count"));
    }
    if reference_count > u64::from(u32::MAX) {
        return Err(StorageError::Corrupt("id space exceeds u32"));
    }
    let mut ck = Checksum::new();
    for word in [
        u64::from(version),
        generation,
        reference_count,
        n_segments,
        u64::from(next_file) | u64::from(flags) << 32,
    ] {
        ck.word(word);
    }
    let (store_id, section_count) = if version == 1 {
        (0, 0)
    } else {
        read_extension(head, &mut ck)?
    };
    let n_refs = reference_count as usize;
    let bitmap_len = n_refs.div_ceil(8);
    let bitmap = bytes
        .get(header..header + bitmap_len)
        .ok_or(StorageError::Truncated)?;
    ck.words(bitmap);
    let after = header + bitmap_len + pad_len((header + bitmap_len) as u64);
    let (body, end) = section(bytes, after, n_segments as usize, ENTRY)?;
    let entries = body
        .as_chunks::<ENTRY>()
        .0
        .iter()
        .map(|entry| read_entry(entry, reference_count, &mut ck))
        .collect::<Result<Vec<_>, _>>()?;
    let (
        Sections {
            metadata,
            key_files,
            unknown,
        },
        end,
    ) = read_sections(bytes, end, section_count, reference_count, &mut ck)?;
    let stored = bytes
        .get(end..end.saturating_add(8))
        .ok_or(StorageError::Truncated)?;
    if !sums_match(
        &u64::from_le_bytes(stored.try_into().expect("8 bytes")),
        &ck.finish(),
    ) {
        return Err(StorageError::Checksum);
    }
    check_files(&entries, &key_files, next_file)?;
    Ok(Checked {
        version,
        store_id,
        metadata,
        generation,
        reference_count,
        next_file,
        ref_coding,
        bitmap,
        entries,
        key_files,
        unknown,
        // The checksum was read from the eight bytes at `end`.
        len: end + 8,
    })
}

/// The `count` items of `size` bytes each from `start` on, and where they
/// end.
fn section(
    bytes: &[u8],
    start: usize,
    count: usize,
    size: usize,
) -> Result<(&[u8], usize), StorageError> {
    let end = count
        .checked_mul(size)
        .and_then(|len| start.checked_add(len))
        .ok_or(StorageError::Corrupt("a count exceeds the address space"))?;
    let body = bytes.get(start..end).ok_or(StorageError::Truncated)?;
    Ok((body, end))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::snapshot::live_bitmap;

    fn sample() -> Manifest {
        let mut live = alloc::vec![true; 5];
        live[2] = false;
        Manifest {
            version: VERSION,
            store_id: 0x0123_4567_89ab_cdef_fedc_ba98_7654_3210,
            metadata: b"lsn 0/16B3748".to_vec(),
            generation: 7,
            reference_count: 5,
            next_file: 9,
            ref_coding: RefCoding::Gaps,
            live: live_bitmap(&live),
            key_files: alloc::vec![KeyFile::new(2, 1, 3)],
            unknown: Vec::new(),
            entries: alloc::vec![
                ManifestEntry {
                    file: 3,
                    bytes: 1_000,
                    keys: 10,
                    postings: 50,
                    ids: Some((0, 4)),
                    removals: 0,
                },
                ManifestEntry {
                    file: 8,
                    bytes: 32,
                    keys: 0,
                    postings: 0,
                    ids: None,
                    removals: 0,
                },
            ],
        }
    }

    /// The public accessors read what the file holds.
    #[test]
    fn reads_through_the_public_accessors() {
        let mut bytes = Vec::new();
        sample().write(&mut bytes).unwrap();
        let m = Manifest::from_bytes(&bytes).unwrap();
        assert_eq!(m.generation(), 7);
        assert_eq!(m.reference_count(), 5);
        assert_eq!(m.live_count(), 4);
        assert!(m.is_live(1) && !m.is_live(2) && !m.is_live(5));
        assert_eq!(m.ref_coding(), RefCoding::Gaps);
        assert_eq!(m.posting_count(), 50);
        let e = m.entries()[0];
        assert_eq!(e.file_name(), "seg-00000003.afs");
        assert_eq!(
            (e.bytes(), e.hash_count(), e.posting_count()),
            (1_000, 10, 50)
        );
        assert_eq!(e.references(), Some((0, 4)));
        assert_eq!(m.entries()[1].references(), None);
        assert_eq!(Manifest::FILE_NAME, "MANIFEST");
        assert_eq!(m.format_version(), 2);
        assert_eq!(
            m.store_id(),
            Some(0x0123_4567_89ab_cdef_fedc_ba98_7654_3210)
        );
        assert_eq!(m.metadata(), b"lsn 0/16B3748");
        let debug = alloc::format!("{m:?}");
        assert!(debug.contains("live_count: 4") && !debug.contains("true"));
        assert!(debug.contains("0123456789abcdeffedcba9876543210"));
    }

    #[test]
    fn round_trips() {
        let mut bytes = Vec::new();
        sample().write(&mut bytes).unwrap();
        assert_eq!(read(&bytes).unwrap(), sample());
        // Two sections: the metadata (13 bytes, padded to 16) and one key
        // file entry.
        assert_eq!(
            bytes.len(),
            HEADER + 1 + 7 + 2 * ENTRY + (SECTION_HEAD + 16) + (SECTION_HEAD + KEY_ENTRY) + 8
        );
        // Metadata of every length up to a word and past it, and none.
        for len in [0, 1, 7, 8, 9, 1_000] {
            let mut m = sample();
            m.metadata = (0..len).map(|i| i as u8 ^ 0x5a).collect();
            let mut bytes = Vec::new();
            m.write(&mut bytes).unwrap();
            assert_eq!(read(&bytes).unwrap(), m, "{len} bytes");
            assert_eq!(bytes.len() % 8, 0, "{len} bytes");
        }
    }

    /// A manifest of hashtally 0.1, format 1: no store id, no metadata.
    #[test]
    fn reads_format_1() {
        let bytes = include_bytes!("../../tests/data/v1/store/MANIFEST");
        let m = Manifest::from_bytes(bytes).unwrap();
        assert_eq!(m.format_version(), 1);
        assert_eq!(m.store_id(), None);
        assert_eq!(m.metadata(), b"");
        assert_eq!(
            (m.generation(), m.reference_count(), m.live_count()),
            (3, 34, 31)
        );
        assert!(!m.is_live(2) && m.is_live(3) && !m.is_live(34));
        // Rewritten, it is format 2 and reads the same apart from the id.
        let mut rewritten = Vec::new();
        m.write(&mut rewritten).unwrap();
        let back = Manifest::from_bytes(&rewritten).unwrap();
        assert_eq!(back.format_version(), 2);
        assert_eq!(back.store_id(), Some(0));
        assert_eq!((back.live, back.entries), (m.live, m.entries));
        assert_eq!(back.key_files.len(), 0);
    }

    #[test]
    fn refuses_damaged_metadata_and_key_files() {
        let mut bytes = Vec::new();
        sample().write(&mut bytes).unwrap();
        // From the end: the checksum, the key file entry and its section
        // head, the metadata (padded) and its section head.
        let key_file_at = bytes.len() - 8 - KEY_ENTRY;
        let metadata_at = key_file_at - SECTION_HEAD - 16;
        // The checks of an entry run as it is read, before the checksum:
        // flipped here, its file id and first id still pass them.
        for at in [41, metadata_at + 3, key_file_at, key_file_at + 4] {
            let mut flipped = bytes.clone();
            flipped[at] ^= 1;
            assert!(
                matches!(read(&flipped), Err(StorageError::Checksum)),
                "byte {at}"
            );
        }
        let mut more_sections = bytes.clone();
        more_sections[56] = 200;
        assert!(matches!(read(&more_sections), Err(StorageError::Truncated)));
        let mut longer = bytes.clone();
        longer[metadata_at - 8] = 200;
        assert!(matches!(read(&longer), Err(StorageError::Truncated)));
        let mut reserved = bytes.clone();
        reserved[61] = 1;
        assert!(matches!(read(&reserved), Err(StorageError::Corrupt(m)) if m.contains("reserved")));
        let mut zero_word = bytes;
        zero_word[key_file_at + 12] = 1;
        assert!(
            matches!(read(&zero_word), Err(StorageError::Corrupt(m)) if m.contains("zero word"))
        );
        // Key files out of order, past the id space, of the wrong length,
        // or sharing an id with a segment.
        for key_files in [
            alloc::vec![KeyFile::new(2, 1, 3), KeyFile::new(4, 3, 1)],
            alloc::vec![KeyFile::new(2, 3, 3)],
            alloc::vec![KeyFile {
                bytes: 7,
                ..KeyFile::new(2, 1, 3)
            }],
            alloc::vec![KeyFile::new(2, 1, 0)],
        ] {
            let mut m = sample();
            m.key_files = key_files;
            let mut bytes = Vec::new();
            m.write(&mut bytes).unwrap();
            assert!(
                matches!(read(&bytes), Err(StorageError::Corrupt(m)) if m.contains("key file")),
                "{:?}",
                read(&bytes)
            );
        }
        let mut m = sample();
        m.key_files = alloc::vec![KeyFile::new(3, 1, 3)];
        let mut bytes = Vec::new();
        m.write(&mut bytes).unwrap();
        assert!(matches!(read(&bytes), Err(StorageError::Corrupt(m)) if m.contains("twice")));
    }

    fn with_unknown(tag: u32, flags: u32) -> Manifest {
        let mut m = sample();
        m.unknown = alloc::vec![Section {
            tag,
            flags,
            bytes: b"from a later version".to_vec(),
        }];
        m
    }

    /// A section of a tag this version does not know is read and kept
    /// unless it is required; one that is required, or has a flag this
    /// version does not know, is refused as a feature it lacks.
    #[test]
    fn unknown_sections_are_kept_or_refused_as_their_flags_say() {
        for flags in [0, KEEP] {
            let m = with_unknown(77, flags);
            let mut bytes = Vec::new();
            m.write(&mut bytes).unwrap();
            let back = read(&bytes).unwrap();
            assert_eq!(back, m, "flags {flags}");
            assert_eq!(back.unknown[0].kept(), flags == KEEP);
            assert_eq!(back.metadata(), b"lsn 0/16B3748");
            assert_eq!(back.key_files, sample().key_files);
            assert!(alloc::format!("{back:?}").contains("unknown_sections: 1"));
        }
        for flags in [REQUIRED, REQUIRED | KEEP, 4, KEEP | 8] {
            let mut bytes = Vec::new();
            with_unknown(77, flags).write(&mut bytes).unwrap();
            assert!(
                matches!(read(&bytes), Err(StorageError::UnsupportedFeature(77))),
                "flags {flags}"
            );
        }
        // Damage to an unknown section is caught like any other.
        let mut bytes = Vec::new();
        with_unknown(77, KEEP).write(&mut bytes).unwrap();
        // Its 20 bytes are padded to 24: flip one of its own.
        let mut flipped = bytes.clone();
        let at = bytes.len() - 8 - 4 - 3;
        flipped[at] ^= 1;
        assert!(matches!(read(&flipped), Err(StorageError::Checksum)));
        // A tag twice is refused, a known one as much as an unknown one.
        let mut twice = with_unknown(77, 0);
        twice.unknown.push(twice.unknown[0].clone());
        let mut bytes = Vec::new();
        twice.write(&mut bytes).unwrap();
        assert!(matches!(read(&bytes), Err(StorageError::Corrupt(m)) if m.contains("twice")));
        let mut bytes = Vec::new();
        with_unknown(METADATA, KEEP).write(&mut bytes).unwrap();
        assert!(matches!(read(&bytes), Err(StorageError::Corrupt(m)) if m.contains("twice")));
        // A key file section that is not whole entries.
        let mut bytes = Vec::new();
        let mut m = sample();
        m.key_files.clear();
        m.unknown = alloc::vec![Section {
            tag: KEY_FILES,
            flags: REQUIRED,
            bytes: alloc::vec![0; KEY_ENTRY + 1],
        }];
        m.write(&mut bytes).unwrap();
        assert!(matches!(read(&bytes), Err(StorageError::Corrupt(m)) if m.contains("whole")));
    }

    #[test]
    fn refuses_a_truncated_or_flipped_file() {
        let mut bytes = Vec::new();
        sample().write(&mut bytes).unwrap();
        for cut in [0, 4, 40, bytes.len() - 1] {
            assert!(
                matches!(read(&bytes[..cut]), Err(StorageError::Truncated)),
                "{cut} bytes"
            );
        }
        let mut flipped = bytes.clone();
        flipped[HEADER] ^= 1;
        assert!(matches!(read(&flipped), Err(StorageError::Checksum)));
        let mut bad_magic = bytes.clone();
        bad_magic[0] = b'X';
        assert!(matches!(read(&bad_magic), Err(StorageError::BadMagic)));
        let mut later = bytes;
        later[4] = 3;
        assert!(matches!(
            read(&later),
            Err(StorageError::UnsupportedVersion(3))
        ));
        // A flag this version does not know.
        let mut flagged = sample();
        flagged.ref_coding = RefCoding::Packed;
        let mut bytes = Vec::new();
        flagged.write(&mut bytes).unwrap();
        assert_eq!(read(&bytes).unwrap().ref_coding, RefCoding::Packed);
        bytes[36] |= 2;
        assert!(matches!(read(&bytes), Err(StorageError::Corrupt(_))));
    }

    #[test]
    fn refuses_entries_that_do_not_fit_the_id_space() {
        let mut m = sample();
        m.entries[0].ids = Some((0, 5));
        let mut bytes = Vec::new();
        m.write(&mut bytes).unwrap();
        assert!(matches!(read(&bytes), Err(StorageError::Corrupt(m)) if m.contains("id space")));
        let mut m = sample();
        m.entries[0].ids = Some((4, 1));
        let mut bytes = Vec::new();
        m.write(&mut bytes).unwrap();
        assert!(matches!(read(&bytes), Err(StorageError::Corrupt(m)) if m.contains("inverted")));
        let mut m = sample();
        m.entries[1].ids = Some((0, 1));
        m.entries[1].postings = 0;
        let mut bytes = Vec::new();
        m.write(&mut bytes).unwrap();
        assert!(
            matches!(read(&bytes), Err(StorageError::Corrupt(m)) if m.contains("without postings"))
        );
    }

    /// Every file id is one the store gave out (below the next one) and
    /// names one segment only.
    #[test]
    fn refuses_file_ids_a_store_did_not_give() {
        let mut m = sample();
        m.entries[1].file = 9;
        let mut bytes = Vec::new();
        m.write(&mut bytes).unwrap();
        assert!(matches!(read(&bytes), Err(StorageError::Corrupt(m)) if m.contains("next one")));
        let mut m = sample();
        m.entries[1].file = 3;
        let mut bytes = Vec::new();
        m.write(&mut bytes).unwrap();
        assert!(matches!(read(&bytes), Err(StorageError::Corrupt(m)) if m.contains("twice")));
    }

    #[test]
    fn names_segments_by_id() {
        assert_eq!(segment_name(0x2a), "seg-0000002a.afs");
        assert_eq!(temp_name(0x2a), "seg-0000002a.tmp");
        for id in [0, 0x2a, u32::MAX] {
            assert_eq!(named_id(&keys::key_file_name(id)), Some(id));
            assert_eq!(segment_id(&keys::key_file_name(id)), None);
            assert_eq!(named_id(&segment_name(id)), Some(id));
            assert_eq!(segment_id(&segment_name(id)), Some(id));
            assert_eq!(segment_id(&temp_name(id)), None);
            assert!(is_temp(&temp_name(id)));
            assert!(!is_temp(&segment_name(id)));
        }
        assert!(is_temp(MANIFEST_TEMP));
        // Names a store never gives are not its files.
        for other in [
            "MANIFEST",
            "MANIFEST.bak",
            "notes.tmp",
            "seg-notes.afs",
            "seg-0000002A.afs",
            "seg-+000002a.afs",
            "seg-2a.afs",
            "seg-000000000000002a.afs",
            "seg-0000002a.afs.bak",
            "xseg-0000002a.afs",
        ] {
            assert_eq!(segment_id(other), None, "{other}");
            assert!(!is_temp(other), "{other}");
        }
    }

    #[test]
    fn reads_the_generation_from_the_head() {
        let mut bytes = Vec::new();
        sample().write(&mut bytes).unwrap();
        let head: [u8; GENERATION_END] = bytes[..GENERATION_END].try_into().unwrap();
        assert_eq!(generation(&head), Some(7));
        let mut other = head;
        other[0] = b'X';
        assert_eq!(generation(&other), None);
    }
}
