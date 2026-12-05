//! The manifest of a catalog directory (`mmap`), and its reader.
//!
//! A directory holds one catalog: a `MANIFEST` and one segment snapshot
//! per segment (see [`crate::CatalogStore`] for the names and the order
//! they are written in). The manifest says which segments make the catalog
//! and what the catalog knows of its references; the segments are
//! immutable, so a change writes new segment files and a new manifest and
//! lets the old ones go.
//!
//! ```text
//! 0   "AFCM"            4   version u32 = 1
//! 8   generation u64    16  reference_count u64
//! 24  segment_count u64 32  next_file u32
//! 36  flags u32         (bit 0: the catalog stores references as gaps)
//! 40  live bitmap, one bit per id, LSB first, ceil(n / 8) bytes
//!     (zero-padded to 8)
//!     segment_count entries of 40 bytes, in catalog order (largest first)
//!     checksum u64
//! ```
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
//! A flag this version does not know is refused. The checksum folds the
//! header words (the flags with `next_file`), the bitmap bytes as little-endian
//! 64-bit words (the last one zero-padded) and then each entry's five
//! words, as [`Checksum`] does elsewhere.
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

use crate::storage::snapshot::{
    Checksum, coding_flags, coding_of_flags, live_bitmap, live_of_bitmap, pad_len, sums_match,
};
use crate::{RefCoding, SnapshotError};

/// The first bytes of a manifest.
const MAGIC: &[u8; 4] = b"AFCM";

/// Bytes before the liveness bitmap.
const HEADER: usize = 40;
/// Bytes of one segment entry.
const ENTRY: usize = 40;
/// Version of the manifest format.
const VERSION: u32 = 1;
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
    pub(super) generation: u64,
    pub(super) reference_count: u64,
    /// The id the next segment file gets; ids are never reused.
    pub(super) next_file: u32,
    /// How the catalog stores the references of the segments it builds
    /// and merges.
    pub(super) ref_coding: RefCoding,
    pub(super) live: Vec<bool>,
    pub(super) entries: Vec<ManifestEntry>,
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
    /// [`SnapshotError::Io`] when the file cannot be read (`NotFound` when
    /// the directory holds no catalog), and the errors of
    /// [`Manifest::from_bytes`].
    pub fn read(dir: impl AsRef<Path>) -> Result<Manifest, SnapshotError> {
        read(&std::fs::read(dir.as_ref().join(MANIFEST))?)
    }

    /// Read a manifest from `bytes`, the whole file's contents.
    ///
    /// # Errors
    ///
    /// [`SnapshotError`] when the bytes are not a manifest this version
    /// reads, are cut short, do not match their checksum, or describe
    /// segments outside the id space or a file id the store did not give.
    pub fn from_bytes(bytes: &[u8]) -> Result<Manifest, SnapshotError> {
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
        self.live.iter().filter(|&&live| live).count()
    }

    /// `true` if `id` was assigned and had not been removed when the
    /// catalog was saved.
    #[must_use]
    pub fn is_live(&self, id: u32) -> bool {
        self.live.get(id as usize).copied().unwrap_or(false)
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

    /// Write the manifest.
    pub(super) fn write(&self, w: &mut impl Write) -> std::io::Result<()> {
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
        let bitmap = live_bitmap(&self.live);
        ck.words(&bitmap);
        w.write_all(&bitmap)?;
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
        w.write_all(&ck.finish().to_le_bytes())?;
        w.flush()
    }
}

impl fmt::Debug for Manifest {
    /// The liveness table is summed rather than listed: it holds one entry
    /// per id.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Manifest")
            .field("generation", &self.generation)
            .field("reference_count", &self.reference_count)
            .field("live_count", &self.live_count())
            .field("next_file", &self.next_file)
            .field("ref_coding", &self.ref_coding)
            .field("entries", &self.entries)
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
    pub fn key_count(&self) -> u64 {
        self.keys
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
    file_id(name, ".afs")
}

/// Whether `name` is the name of a file being written.
pub(super) fn is_temp(name: &str) -> bool {
    name == MANIFEST_TEMP || file_id(name, ".tmp").is_some()
}

/// The id in `seg-<8 hex><suffix>`, as [`segment_name`] spells it.
fn file_id(name: &str, suffix: &str) -> Option<u32> {
    let digits = name.strip_prefix("seg-")?.strip_suffix(suffix)?;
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
fn check_files(entries: &[ManifestEntry], next_file: u32) -> Result<(), SnapshotError> {
    if entries.iter().any(|e| e.file >= next_file) {
        return Err(SnapshotError::Corrupt(
            "a segment file id at or past the next one",
        ));
    }
    let mut files: Vec<u32> = entries.iter().map(|e| e.file).collect();
    files.sort_unstable();
    if files.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(SnapshotError::Corrupt("a segment file named twice"));
    }
    Ok(())
}

/// A manifest as its file holds it, every check made: the liveness table
/// is still the file's bitmap, a bit per id.
struct Checked<'a> {
    generation: u64,
    reference_count: u64,
    next_file: u32,
    ref_coding: RefCoding,
    bitmap: &'a [u8],
    entries: Vec<ManifestEntry>,
}

/// Read a manifest from `bytes`, the whole file's contents.
pub(super) fn read(bytes: &[u8]) -> Result<Manifest, SnapshotError> {
    let Checked {
        generation,
        reference_count,
        next_file,
        ref_coding,
        bitmap,
        entries,
    } = check(bytes)?;
    Ok(Manifest {
        generation,
        reference_count,
        next_file,
        ref_coding,
        live: live_of_bitmap(bitmap, reference_count as usize),
        entries,
    })
}

/// The generation and the segments of the manifest in `bytes`, with every
/// check of [`read`] and without its liveness table: a byte per id, which
/// a copy of the directory has no use for.
pub(super) fn read_segments(bytes: &[u8]) -> Result<(u64, Vec<ManifestEntry>), SnapshotError> {
    let checked = check(bytes)?;
    Ok((checked.generation, checked.entries))
}

/// Check a manifest in `bytes`, the whole file's contents, and take it
/// apart.
fn check(bytes: &[u8]) -> Result<Checked<'_>, SnapshotError> {
    let head = bytes.get(..HEADER).ok_or(SnapshotError::Truncated)?;
    if head[..4] != *MAGIC {
        return Err(SnapshotError::BadMagic);
    }
    let version = u32::from_le_bytes(head[4..8].try_into().expect("4 bytes"));
    if version != VERSION {
        return Err(SnapshotError::UnsupportedVersion(version));
    }
    let mut words = head[8..32].as_chunks::<8>().0.iter();
    let mut next_word = || words.next().map(|&w| u64::from_le_bytes(w));
    let generation = next_word().ok_or(SnapshotError::Truncated)?;
    let reference_count = next_word().ok_or(SnapshotError::Truncated)?;
    let n_segments = next_word().ok_or(SnapshotError::Truncated)?;
    let next_file = u32::from_le_bytes(head[32..36].try_into().expect("4 bytes"));
    let flags = u32::from_le_bytes(head[36..40].try_into().expect("4 bytes"));
    let ref_coding = coding_of_flags(flags)?;
    if n_segments > MAX_SEGMENTS {
        return Err(SnapshotError::Corrupt("implausible segment count"));
    }
    if reference_count > u64::from(u32::MAX) {
        return Err(SnapshotError::Corrupt("id space exceeds u32"));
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
    let n_refs = reference_count as usize;
    let bitmap_len = n_refs.div_ceil(8);
    let bitmap = bytes
        .get(HEADER..HEADER + bitmap_len)
        .ok_or(SnapshotError::Truncated)?;
    ck.words(bitmap);
    let after = HEADER + bitmap_len + pad_len((HEADER + bitmap_len) as u64);
    let entries_len = (n_segments as usize)
        .checked_mul(ENTRY)
        .ok_or(SnapshotError::Corrupt(
            "the segment count exceeds the address space",
        ))?;
    let end = after
        .checked_add(entries_len)
        .ok_or(SnapshotError::Corrupt(
            "the segment count exceeds the address space",
        ))?;
    let body = bytes.get(after..end).ok_or(SnapshotError::Truncated)?;
    let mut entries = Vec::with_capacity(n_segments as usize);
    for entry in body.as_chunks::<ENTRY>().0 {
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
            return Err(SnapshotError::Corrupt("a reference range without postings"));
        }
        if postings > 0 && min > max {
            return Err(SnapshotError::Corrupt("an inverted reference range"));
        }
        if postings > 0 && u64::from(max) >= reference_count {
            return Err(SnapshotError::Corrupt(
                "a segment references an id outside the id space",
            ));
        }
        entries.push(ManifestEntry {
            file,
            bytes,
            keys,
            postings,
            ids: (postings > 0).then_some((min, max)),
            removals,
        });
    }
    let stored = bytes.get(end..end + 8).ok_or(SnapshotError::Truncated)?;
    if !sums_match(
        &u64::from_le_bytes(stored.try_into().expect("8 bytes")),
        &ck.finish(),
    ) {
        return Err(SnapshotError::Checksum);
    }
    check_files(&entries, next_file)?;
    Ok(Checked {
        generation,
        reference_count,
        next_file,
        ref_coding,
        bitmap,
        entries,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Manifest {
        let mut live = alloc::vec![true; 5];
        live[2] = false;
        Manifest {
            generation: 7,
            reference_count: 5,
            next_file: 9,
            ref_coding: RefCoding::Gaps,
            live,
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
            (e.bytes(), e.key_count(), e.posting_count()),
            (1_000, 10, 50)
        );
        assert_eq!(e.references(), Some((0, 4)));
        assert_eq!(m.entries()[1].references(), None);
        assert_eq!(Manifest::FILE_NAME, "MANIFEST");
        let debug = alloc::format!("{m:?}");
        assert!(debug.contains("live_count: 4") && !debug.contains("true"));
    }

    #[test]
    fn round_trips() {
        let mut bytes = Vec::new();
        sample().write(&mut bytes).unwrap();
        assert_eq!(read(&bytes).unwrap(), sample());
        assert_eq!(bytes.len(), HEADER + 1 + 7 + 2 * ENTRY + 8);
    }

    #[test]
    fn refuses_a_truncated_or_flipped_file() {
        let mut bytes = Vec::new();
        sample().write(&mut bytes).unwrap();
        for cut in [0, 4, 40, bytes.len() - 1] {
            assert!(
                matches!(read(&bytes[..cut]), Err(SnapshotError::Truncated)),
                "{cut} bytes"
            );
        }
        let mut flipped = bytes.clone();
        flipped[HEADER] ^= 1;
        assert!(matches!(read(&flipped), Err(SnapshotError::Checksum)));
        let mut bad_magic = bytes.clone();
        bad_magic[0] = b'X';
        assert!(matches!(read(&bad_magic), Err(SnapshotError::BadMagic)));
        let mut later = bytes;
        later[4] = 2;
        assert!(matches!(
            read(&later),
            Err(SnapshotError::UnsupportedVersion(2))
        ));
        // A flag this version does not know.
        let mut flagged = sample();
        flagged.ref_coding = RefCoding::Packed;
        let mut bytes = Vec::new();
        flagged.write(&mut bytes).unwrap();
        assert_eq!(read(&bytes).unwrap().ref_coding, RefCoding::Packed);
        bytes[36] |= 2;
        assert!(matches!(read(&bytes), Err(SnapshotError::Corrupt(_))));
    }

    #[test]
    fn refuses_entries_that_do_not_fit_the_id_space() {
        let mut m = sample();
        m.entries[0].ids = Some((0, 5));
        let mut bytes = Vec::new();
        m.write(&mut bytes).unwrap();
        assert!(matches!(read(&bytes), Err(SnapshotError::Corrupt(m)) if m.contains("id space")));
        let mut m = sample();
        m.entries[0].ids = Some((4, 1));
        let mut bytes = Vec::new();
        m.write(&mut bytes).unwrap();
        assert!(matches!(read(&bytes), Err(SnapshotError::Corrupt(m)) if m.contains("inverted")));
        let mut m = sample();
        m.entries[1].ids = Some((0, 1));
        m.entries[1].postings = 0;
        let mut bytes = Vec::new();
        m.write(&mut bytes).unwrap();
        assert!(
            matches!(read(&bytes), Err(SnapshotError::Corrupt(m)) if m.contains("without postings"))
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
        assert!(matches!(read(&bytes), Err(SnapshotError::Corrupt(m)) if m.contains("next one")));
        let mut m = sample();
        m.entries[1].file = 3;
        let mut bytes = Vec::new();
        m.write(&mut bytes).unwrap();
        assert!(matches!(read(&bytes), Err(SnapshotError::Corrupt(m)) if m.contains("twice")));
    }

    #[test]
    fn names_segments_by_id() {
        assert_eq!(segment_name(0x2a), "seg-0000002a.afs");
        assert_eq!(temp_name(0x2a), "seg-0000002a.tmp");
        for id in [0, 0x2a, u32::MAX] {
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
