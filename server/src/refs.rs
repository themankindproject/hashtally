//! The keys, versions and row counts of the references a writable node
//! holds, shared between the apply path that writes them and the threads
//! that read them.
//!
//! A search names its candidates by key, and `GET /v1/refs/{key}` asks for a
//! key's version and rows; both have to be answered while the apply path
//! changes the catalog, and neither may wait for it. The library's `Keys`
//! is the writer's own: cloning it for every published catalog would copy
//! 107 bytes a key (about 50 MB at the design size) a batch. [`Refs`] is the
//! readers' copy, kept as operations are applied:
//!
//! - **By reference id**, in chunks of 4,096 slots that never move once
//!   made: the key, the version and the rows of each reference id, written
//!   once by the apply path and read by any thread. A search reads the keys
//!   of the ids its catalog holds, which were all written before the catalog
//!   was published. 40 bytes an id.
//! - **By key**, the latest record of each key: its id and whether that id
//!   is live, in 16 maps behind a read-write lock each, so that a lookup
//!   waits for a writer only if it is of the same sixteenth of the keys, for
//!   the nanoseconds of one insert. About 40 bytes a key.
//!
//! The row counts are kept here as references are applied, so that no
//! lookup ever counts the catalog; a node that opens a directory counts it
//! once, at start ([`count_rows`]).

use std::collections::HashMap;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, OnceLock, RwLock};

use arc_swap::ArcSwap;
use hashtally::{Catalog, CatalogStore, Key, Keys};

/// Slots of a chunk, as a power of two.
const CHUNK_BITS: u32 = 12;

/// Ids per chunk.
const CHUNK: usize = 1 << CHUNK_BITS;

/// Maps of the keys' latest records, as a power of two.
const SHARD_BITS: u32 = 4;

/// What is known of one reference id: written once, when the id is given.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Entry {
    pub(crate) key: Key,
    pub(crate) version: u64,
    /// The rows the catalog holds for it, duplicates counted once; 0 for a
    /// removal record.
    pub(crate) rows: u32,
}

/// The latest record of a key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Latest {
    pub(crate) id: u32,
    /// The id is live: false for a removal record, which has no rows.
    pub(crate) live: bool,
}

type Chunk = Arc<[OnceLock<Entry>]>;

fn new_chunk() -> Chunk {
    (0..CHUNK).map(|_| OnceLock::new()).collect()
}

/// An id written twice: the apply path gave an id the catalog had already
/// given.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Recorded(pub(crate) u32);

/// The readers' copy of a writable node's keys. See the module's notes.
///
/// One thread writes ([`Refs::record`]); any number read.
#[derive(Debug)]
pub(crate) struct Refs {
    chunks: ArcSwap<Vec<Chunk>>,
    latest: Box<[RwLock<HashMap<Key, Latest>>]>,
    /// Keys whose latest record is live.
    live: AtomicUsize,
    /// Keys ever recorded, removed ones included.
    known: AtomicUsize,
}

impl Refs {
    pub(crate) fn new() -> Self {
        Self {
            chunks: ArcSwap::from_pointee(Vec::new()),
            latest: (0..1usize << SHARD_BITS)
                .map(|_| RwLock::new(HashMap::new()))
                .collect(),
            live: AtomicUsize::new(0),
            known: AtomicUsize::new(0),
        }
    }

    /// The table of the references `store` holds, with the rows of each from
    /// `rows` (see [`count_rows`]). Ids with no key are left out.
    pub(crate) fn from_store(store: &CatalogStore, rows: &[u32]) -> Self {
        let refs = Self::new();
        let (catalog, keys) = (store.catalog(), store.keys());
        for id in 0..catalog.reference_count() as u32 {
            let (Some(&key), Some(version)) = (keys.key(id), keys.version_of(id)) else {
                continue;
            };
            let live = catalog.is_live(id);
            let entry = Entry {
                key,
                version,
                rows: if live {
                    rows.get(id as usize).copied().unwrap_or(0)
                } else {
                    0
                },
            };
            // Ids come in ascending order, so a key's last record is its
            // latest; the ids are the catalog's, each once.
            refs.record(id, entry, live)
                .expect("the ids of a catalog are distinct");
        }
        refs
    }

    /// Write what is known of reference `id`, which becomes the latest
    /// record of its key, `live` or not. Only the apply path writes.
    ///
    /// Costs a lock of one sixteenth of the keys and, every 4,096 ids, a
    /// copy of the list of chunks (about 120 pointers at the design size).
    pub(crate) fn record(&self, id: u32, entry: Entry, live: bool) -> Result<(), Recorded> {
        let (chunk, slot) = ((id >> CHUNK_BITS) as usize, id as usize & (CHUNK - 1));
        loop {
            let chunks = self.chunks.load();
            if let Some(chunk) = chunks.get(chunk) {
                chunk[slot].set(entry).map_err(|_| Recorded(id))?;
                break;
            }
            let mut more = Vec::clone(&chunks);
            more.push(new_chunk());
            self.chunks.store(Arc::new(more));
        }
        let before = self.latest[shard(&entry.key)]
            .write()
            .expect("lock poisoned")
            .insert(entry.key, Latest { id, live });
        match before {
            None => {
                self.known.fetch_add(1, Relaxed);
            }
            Some(before) if before.live => {
                self.live.fetch_sub(1, Relaxed);
            }
            Some(_) => {}
        }
        if live {
            self.live.fetch_add(1, Relaxed);
        }
        Ok(())
    }

    /// What is known of reference `id`; `None` for an id that has no key.
    pub(crate) fn entry(&self, id: u32) -> Option<Entry> {
        let chunks = self.chunks.load();
        chunks
            .get((id >> CHUNK_BITS) as usize)?
            .get(id as usize & (CHUNK - 1))?
            .get()
            .copied()
    }

    /// The latest record of `key`.
    pub(crate) fn latest(&self, key: &Key) -> Option<Latest> {
        self.latest[shard(key)]
            .read()
            .expect("lock poisoned")
            .get(key)
            .copied()
    }

    /// The ids recorded so far, to look keys up in without a lookup of the
    /// chunks for each: one pointer, whatever the number of ids.
    pub(crate) fn snapshot(&self) -> Snapshot {
        Snapshot(self.chunks.load_full())
    }

    /// Keys whose latest record is live.
    pub(crate) fn live_keys(&self) -> usize {
        self.live.load(Relaxed)
    }

    /// Keys ever recorded, removed ones included.
    pub(crate) fn known_keys(&self) -> usize {
        self.known.load(Relaxed)
    }
}

/// Which of the maps of latest records `key` is in. A key is 16 opaque
/// bytes, perhaps an integer's, so every byte goes into the choice.
fn shard(key: &Key) -> usize {
    let (low, high) = key.split_at(8);
    let low = u64::from_le_bytes(low.try_into().expect("8 bytes"));
    let high = u64::from_le_bytes(high.try_into().expect("8 bytes"));
    ((low ^ high.rotate_left(32)).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> (64 - SHARD_BITS)) as usize
}

/// The ids written when it was taken. Cheap to take and to hold; a lookup is
/// two indexings.
#[derive(Clone, Debug)]
pub(crate) struct Snapshot(Arc<Vec<Chunk>>);

impl Snapshot {
    /// The key of reference `id`, or `None` for an id with no key.
    pub(crate) fn key(&self, id: u32) -> Option<Key> {
        self.0
            .get((id >> CHUNK_BITS) as usize)?
            .get(id as usize & (CHUNK - 1))?
            .get()
            .map(|entry| entry.key)
    }
}

/// The postings of each reference id of `catalog`: its rows, with duplicates
/// counted once.
///
/// A pass over every posting of the catalog on the calling thread, about
/// 5 ns a posting, and 4 bytes per id.
pub(crate) fn count_rows(catalog: &Catalog) -> Box<[u32]> {
    // Counted when a catalog is opened, before a write is buffered.
    debug_assert_eq!(catalog.buffered_postings(), 0, "a buffer is not counted");
    let mut rows = vec![0u32; catalog.reference_count()];
    for segment in catalog.segments() {
        for posting in segment.postings() {
            if let Some(count) = rows.get_mut(posting.reference as usize) {
                *count = count.saturating_add(1);
            }
        }
    }
    rows.into_boxed_slice()
}

/// What a key is at: its latest version, and the reference that holds it
/// if it is live.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Known {
    pub(crate) version: u64,
    /// The live reference of the key; `None` for a key that was removed.
    pub(crate) live: Option<u32>,
}

/// The keys of the catalog served: as saved with a directory, or kept by
/// the apply path of a node that writes.
#[derive(Debug)]
pub(crate) enum KeyTable {
    /// The keys a catalog directory was saved with, or none for a snapshot.
    Saved(Keys),
    /// The keys of a writable node.
    Live(Arc<Refs>),
}

impl KeyTable {
    /// What `key` is at.
    pub(crate) fn find(&self, key: &Key) -> Option<Known> {
        match self {
            Self::Saved(keys) => keys.version(key).map(|version| Known {
                version,
                live: keys.id(key),
            }),
            Self::Live(refs) => {
                let latest = refs.latest(key)?;
                let entry = refs.entry(latest.id)?;
                Some(Known {
                    version: entry.version,
                    live: latest.live.then_some(latest.id),
                })
            }
        }
    }

    /// Keys that have a live reference.
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Saved(keys) => keys.len(),
            Self::Live(refs) => refs.live_keys(),
        }
    }

    /// Keys ever recorded, removed ones included.
    pub(crate) fn known(&self) -> usize {
        match self {
            Self::Saved(keys) => keys.known(),
            Self::Live(refs) => refs.known_keys(),
        }
    }

    /// A reader of the keys of reference ids, for the candidates of one
    /// search.
    pub(crate) fn reader(&self) -> KeyReader<'_> {
        match self {
            Self::Saved(keys) => KeyReader::Saved(keys),
            Self::Live(refs) => KeyReader::Live(refs.snapshot()),
        }
    }
}

/// Looks up the key of a reference id.
#[derive(Debug)]
pub(crate) enum KeyReader<'a> {
    Saved(&'a Keys),
    Live(Snapshot),
}

impl KeyReader<'_> {
    /// The key of reference `id`, or `None` for one added without a key.
    pub(crate) fn key(&self, id: u32) -> Option<Key> {
        match self {
            Self::Saved(keys) => keys.key(id).copied(),
            Self::Live(snapshot) => snapshot.key(id),
        }
    }
}
