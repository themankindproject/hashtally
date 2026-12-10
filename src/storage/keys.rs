//! The caller's own keys for the references of a catalog directory
//! (`mmap`): [`Keys`], the key files that hold them, and their reader.
//!
//! A reference added with [`CatalogStore::upsert`](crate::CatalogStore::upsert)
//! or [`CatalogStore::remove_key`](crate::CatalogStore::remove_key) gets a
//! record: the caller's 16-byte key and the version it was given. A record
//! never changes once its id has it, and ids only grow, so the records are
//! saved append-only: each save writes the records of the ids added since
//! the last one to a key file of their own, and the manifest names the
//! key files of the catalog as it names its segments. A key file never
//! changes once it has its name, as a segment file never does (see
//! [`CatalogStore`](crate::CatalogStore#files-that-never-change)).
//!
//! ```text
//! 0   "AFCK"            4   version u32 = 1
//! 8   first u32         12  count u32       (the ids first..first + count)
//! 16  count records of 24 bytes: key (16 bytes), version u64
//!     checksum u64
//! ```
//!
//! The checksum folds the version, `first | count << 32` and the records
//! as little-endian 64-bit words, as [`Checksum`] does elsewhere. A save
//! writes a key file for each run of ids with records it adds, and joins
//! a new run with the key file before it once the new one holds half as
//! many records or more, so a catalog keeps a handful of key files and a
//! record is written again a few times at most.

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;
use std::collections::HashMap;
use std::io::Write;

use crate::StorageError;
use crate::storage::snapshot::{Checksum, sums_match};

/// A key of the caller's: 16 bytes, which hold a UUID or an integer id.
pub type Key = [u8; 16];

/// The first bytes of a key file.
const MAGIC: &[u8; 4] = b"AFCK";
/// Version of the key file format.
const VERSION: u32 = 1;
/// Bytes before the records.
const HEAD: usize = 16;
/// Bytes of one record.
const RECORD: usize = 24;

/// A key file a manifest names: its file id, the ids its records are of
/// and its length.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct KeyFile {
    pub(crate) file: u32,
    pub(crate) first: u32,
    pub(crate) count: u32,
    pub(crate) bytes: u64,
}

impl KeyFile {
    /// The key file of the `count` records from id `first` on, written
    /// as file `file`.
    pub(crate) fn new(file: u32, first: u32, count: u32) -> Self {
        Self {
            file,
            first,
            count,
            bytes: file_len(count),
        }
    }

    /// One past the last id of the file.
    pub(crate) fn end(&self) -> u64 {
        u64::from(self.first) + u64::from(self.count)
    }

    /// The file's name in the directory, `keys-<8 hex digits>.afk`.
    pub(crate) fn file_name(&self) -> String {
        key_file_name(self.file)
    }
}

/// The length of a key file of `count` records.
pub(crate) fn file_len(count: u32) -> u64 {
    (HEAD + 8) as u64 + RECORD as u64 * u64::from(count)
}

/// The file name of key file `file`.
pub(crate) fn key_file_name(file: u32) -> String {
    format!("keys-{file:08x}.afk")
}

/// Write the key file of `records`, the records of the ids from `first`
/// on.
pub(crate) fn write(w: &mut impl Write, first: u32, records: &[(Key, u64)]) -> std::io::Result<()> {
    let count = u32::try_from(records.len()).expect("the records of u32 ids");
    let mut ck = Checksum::new();
    w.write_all(MAGIC)?;
    w.write_all(&VERSION.to_le_bytes())?;
    w.write_all(&first.to_le_bytes())?;
    w.write_all(&count.to_le_bytes())?;
    ck.word(u64::from(VERSION));
    ck.word(u64::from(first) | u64::from(count) << 32);
    for (key, version) in records {
        let (low, high) = key.split_at(8);
        for half in [low, high] {
            ck.word(u64::from_le_bytes(half.try_into().expect("8 bytes")));
        }
        ck.word(*version);
        w.write_all(key)?;
        w.write_all(&version.to_le_bytes())?;
    }
    w.write_all(&ck.finish().to_le_bytes())?;
    w.flush()
}

/// Read the key file `bytes` that the manifest describes as `entry`, and
/// return its records.
pub(crate) fn read(bytes: &[u8], entry: &KeyFile) -> Result<Vec<(Key, u64)>, StorageError> {
    let head = bytes.get(..HEAD).ok_or(StorageError::Truncated)?;
    if head[..4] != *MAGIC {
        return Err(StorageError::BadMagic);
    }
    let word = |at: usize| u32::from_le_bytes(head[at..at + 4].try_into().expect("4 bytes"));
    let version = word(4);
    if version != VERSION {
        return Err(StorageError::UnsupportedVersion(version));
    }
    let (first, count) = (word(8), word(12));
    if (first, count) != (entry.first, entry.count) || bytes.len() as u64 != entry.bytes {
        return Err(StorageError::Corrupt(
            "a key file does not match its manifest entry",
        ));
    }
    let body_end = HEAD + RECORD * count as usize;
    let body = bytes.get(HEAD..body_end).ok_or(StorageError::Truncated)?;
    let mut ck = Checksum::new();
    ck.word(u64::from(version));
    ck.word(u64::from(first) | u64::from(count) << 32);
    ck.words(body);
    let stored = bytes
        .get(body_end..body_end + 8)
        .ok_or(StorageError::Truncated)?;
    if !sums_match(
        &u64::from_le_bytes(stored.try_into().expect("8 bytes")),
        &ck.finish(),
    ) {
        return Err(StorageError::Checksum);
    }
    Ok(body
        .as_chunks::<RECORD>()
        .0
        .iter()
        .map(|record| {
            let key: Key = record[..16].try_into().expect("16 bytes");
            let version = u64::from_le_bytes(record[16..].try_into().expect("8 bytes"));
            (key, version)
        })
        .collect())
}

/// What [`CatalogStore::upsert`](crate::CatalogStore::upsert) did.
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Upsert {
    /// The key had no live reference: the rows were added as reference
    /// `id`.
    Added {
        /// The id the rows were added as.
        id: u32,
    },
    /// The key's reference `old` had an older version: the rows were
    /// added as reference `id`, and `old` was removed.
    Replaced {
        /// The id the rows were added as.
        id: u32,
        /// The reference removed.
        old: u32,
    },
    /// The key has this version or a later one, or was removed at it:
    /// nothing changed. A retried upsert lands here.
    Ignored,
}

/// The latest record of a key: its version, the id that has it, and
/// whether that id is live.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Latest {
    pub(crate) version: u64,
    pub(crate) id: u32,
    pub(crate) live: bool,
}

/// The caller's keys of a catalog's references, and the version of each.
///
/// [`CatalogStore::upsert`](crate::CatalogStore::upsert) gives each
/// reference it adds a key and a version, and
/// [`CatalogStore::remove_key`](crate::CatalogStore::remove_key) records
/// the version at which a key went. A key has at most one live reference:
/// the one of its latest version, unless that version removed it. A
/// search returns reference ids; [`Keys::key`] turns a candidate's
/// `reference` into the caller's key.
///
/// [`CatalogStore::keys`](crate::CatalogStore::keys) holds the writer's,
/// and [`MappedDir`](crate::MappedDir) the ones saved with the catalog it
/// mapped.
#[cfg_attr(docsrs, doc(cfg(feature = "mmap")))]
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Keys {
    /// The key and version of each id that has them, by id.
    records: Vec<Option<(Key, u64)>>,
    /// The latest record of each key.
    latest: HashMap<Key, Latest>,
    /// Keys whose latest record's id is live.
    live: usize,
}

impl Keys {
    /// The key of reference `id`, live or not, or `None` for a reference
    /// added without one.
    #[must_use]
    pub fn key(&self, id: u32) -> Option<&Key> {
        self.record(id).map(|(key, _)| key)
    }

    /// The version reference `id` was added with, or `None` for a
    /// reference added without a key.
    #[must_use]
    pub fn version_of(&self, id: u32) -> Option<u64> {
        self.record(id).map(|&(_, version)| version)
    }

    /// The live reference that has `key`, or `None` when the key is
    /// unknown or was removed.
    #[must_use]
    pub fn id(&self, key: &Key) -> Option<u32> {
        self.latest
            .get(key)
            .and_then(|latest| latest.live.then_some(latest.id))
    }

    /// The latest version of `key`: of the reference that has it, or of
    /// its removal. An upsert of this version or an older one is ignored.
    #[must_use]
    pub fn version(&self, key: &Key) -> Option<u64> {
        self.latest.get(key).map(|latest| latest.version)
    }

    /// Keys that have a live reference.
    #[must_use]
    pub fn len(&self) -> usize {
        self.live
    }

    /// `true` when no key has a live reference.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.live == 0
    }

    /// Keys ever recorded, removed ones included: what is kept so that a
    /// late upsert of an old version stays ignored.
    #[must_use]
    pub fn known(&self) -> usize {
        self.latest.len()
    }

    pub(crate) fn record(&self, id: u32) -> Option<&(Key, u64)> {
        self.records.get(id as usize).and_then(Option::as_ref)
    }

    pub(crate) fn latest(&self, key: &Key) -> Option<Latest> {
        self.latest.get(key).copied()
    }

    /// Record `key` at `version` for the new id `id`, which becomes the
    /// key's latest record; `live` is whether `id` is live.
    pub(crate) fn push(&mut self, id: u32, key: Key, version: u64, live: bool) {
        let at = id as usize;
        if self.records.len() <= at {
            self.records.resize(at + 1, None);
        }
        self.records[at] = Some((key, version));
        let before = self.latest.insert(key, Latest { version, id, live });
        self.live = self.live + usize::from(live) - usize::from(before.is_some_and(|b| b.live));
    }

    /// Reference `id` was removed: its key, if this was the key's latest
    /// record, no longer has a live reference.
    pub(crate) fn removed(&mut self, id: u32) {
        let Some(&(key, _)) = self.record(id) else {
            return;
        };
        if let Some(latest) = self.latest.get_mut(&key)
            && latest.id == id
            && latest.live
        {
            latest.live = false;
            self.live -= 1;
        }
    }

    /// The records of the ids `from..to`, which all have one.
    pub(crate) fn records(&self, from: u32, to: u32) -> Vec<(Key, u64)> {
        (from..to)
            .map(|id| {
                *self
                    .record(id)
                    .expect("a record for every id of a key file")
            })
            .collect()
    }

    /// The keys of the records `files` held, of a catalog whose liveness
    /// is `live`. Refused: two records of one key and one version, and a
    /// live reference whose key has a later record.
    pub(crate) fn from_files(
        files: impl IntoIterator<Item = (u32, Vec<(Key, u64)>)>,
        live: &[bool],
    ) -> Result<Self, StorageError> {
        let mut keys = Keys::default();
        for (first, records) in files {
            for (id, (key, version)) in (first..).zip(records) {
                let at = id as usize;
                if keys.records.len() <= at {
                    keys.records.resize(at + 1, None);
                }
                keys.records[at] = Some((key, version));
                let newer = match keys.latest.get(&key) {
                    None => true,
                    Some(latest) if latest.version == version => {
                        return Err(StorageError::Corrupt(
                            "two records of one key at one version",
                        ));
                    }
                    Some(latest) => version > latest.version,
                };
                if newer {
                    keys.latest.insert(
                        key,
                        Latest {
                            version,
                            id,
                            live: false,
                        },
                    );
                }
            }
        }
        for latest in keys.latest.values_mut() {
            latest.live = live.get(latest.id as usize).copied().unwrap_or(false);
            keys.live += usize::from(latest.live);
        }
        for (id, record) in keys.records.iter().enumerate() {
            if let Some((key, _)) = record
                && live.get(id).copied().unwrap_or(false)
                && keys.latest[key].id as usize != id
            {
                return Err(StorageError::Corrupt(
                    "a live reference has a key with a later record",
                ));
            }
        }
        Ok(keys)
    }

    /// Heap bytes held, approximately: the records, a little over 32
    /// bytes per id up to the last one with a key, and the table of the
    /// latest record of each key.
    #[must_use]
    pub fn heap_bytes(&self) -> usize {
        self.records.capacity() * size_of::<Option<(Key, u64)>>()
            + self.latest.capacity() * (size_of::<Key>() + size_of::<Latest>() + 8)
    }
}

impl fmt::Debug for Keys {
    /// Counted rather than listed: one record per id.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Keys")
            .field("live", &self.live)
            .field("known", &self.latest.len())
            .field("records", &self.records.iter().flatten().count())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(n: u8) -> Key {
        [n; 16]
    }

    #[test]
    fn a_key_file_round_trips_and_refuses_damage() {
        let records = alloc::vec![(key(1), 3), (key(2), 9), (key(1), 4)];
        let mut bytes = Vec::new();
        write(&mut bytes, 10, &records).unwrap();
        let entry = KeyFile::new(5, 10, 3);
        assert_eq!(bytes.len() as u64, entry.bytes);
        assert_eq!(read(&bytes, &entry).unwrap(), records);
        assert_eq!(entry.file_name(), "keys-00000005.afk");
        assert_eq!(entry.end(), 13);

        let mut flipped = bytes.clone();
        flipped[HEAD + 20] ^= 1;
        assert!(matches!(
            read(&flipped, &entry),
            Err(StorageError::Checksum)
        ));
        let elsewhere = KeyFile::new(5, 11, 3);
        assert!(matches!(
            read(&bytes, &elsewhere),
            Err(StorageError::Corrupt(_))
        ));
        assert!(matches!(
            read(&bytes[..bytes.len() - 1], &entry),
            Err(StorageError::Corrupt(_))
        ));
        assert!(matches!(
            read(&bytes[..3], &entry),
            Err(StorageError::Truncated)
        ));
        let mut magic = bytes.clone();
        magic[0] = b'X';
        assert!(matches!(read(&magic, &entry), Err(StorageError::BadMagic)));
        let mut later = bytes;
        later[4] = 2;
        assert!(matches!(
            read(&later, &entry),
            Err(StorageError::UnsupportedVersion(2))
        ));
    }

    #[test]
    fn the_latest_record_of_a_key_is_the_one_that_counts() {
        let mut keys = Keys::default();
        keys.push(0, key(1), 5, true);
        keys.push(2, key(2), 1, true);
        assert_eq!((keys.len(), keys.known()), (2, 2));
        // A later version on a new id; the old one was removed.
        keys.removed(0);
        keys.push(3, key(1), 6, true);
        assert_eq!(keys.id(&key(1)), Some(3));
        assert_eq!(keys.version(&key(1)), Some(6));
        assert_eq!(keys.key(0), Some(&key(1)));
        assert_eq!(keys.version_of(0), Some(5));
        assert_eq!(keys.key(1), None);
        assert_eq!(keys.len(), 2);
        // Removed: no live reference, the version stays.
        keys.removed(3);
        assert_eq!((keys.id(&key(1)), keys.version(&key(1))), (None, Some(6)));
        assert_eq!((keys.len(), keys.known()), (1, 2));
        // Removing an id that is not the key's latest changes nothing.
        keys.removed(0);
        assert_eq!(keys.len(), 1);

        // The same keys from their files and the catalog's liveness.
        let live = [false, true, true, false];
        let back = Keys::from_files(
            [
                (0, alloc::vec![(key(1), 5)]),
                (2, alloc::vec![(key(2), 1), (key(1), 6)]),
            ],
            &live,
        )
        .unwrap();
        assert_eq!(back, keys);
    }

    #[test]
    fn inconsistent_records_are_refused() {
        let twice = Keys::from_files([(0, alloc::vec![(key(1), 5), (key(1), 5)])], &[false, true]);
        assert!(matches!(twice, Err(StorageError::Corrupt(m)) if m.contains("one version")));
        // The old version's reference is still live.
        let stale = Keys::from_files([(0, alloc::vec![(key(1), 5), (key(1), 6)])], &[true, true]);
        assert!(matches!(stale, Err(StorageError::Corrupt(m)) if m.contains("later record")));
    }
}
