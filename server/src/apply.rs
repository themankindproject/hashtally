//! The apply path: committed operations applied to the `CatalogStore`, one
//! after another in log order, and the catalog published to searches.
//!
//! The [`Applier`] owns the store. It is handed an operation with its log
//! position (a record of the log: a tag, a payload and an index) and applies
//! it, and it is told when a batch is done, when it publishes the catalog.
//! It knows nothing of where the operations came from: a node that is its
//! own leader gives it each once its log has synced them (see
//! [`write`](crate::write)); a restart gives it the log's records
//! ([`recover`](crate::recover)); a node of a group gives it the entries
//! openraft commits, the blank ones and the membership changes too, which only
//! move the position on (see [`machine`](crate::raft)). In all three it must
//! see every position once, in order, and refuses a position that is not the
//! next. A log of the first kind counts its positions from 1, openraft's from 0.
//!
//! What it does for an operation is the library's: `CatalogStore::upsert`
//! and `remove_key` decide by version, and the status they give is the
//! answer. It adds what a reader needs and the library does not keep for
//! readers: the key, version and row count of each reference, in [`Refs`].
//!
//! # Cost
//!
//! The store's own work (a one-reference segment and the merges that follow:
//! about 1.2 ms for 4,150 rows at the size of a laptop test), then the row
//! count, which reads the rows once more when they arrive in order, and sorts
//! them when they do not; and a published catalog, which clones the segment
//! list and the liveness table (a byte an id).

use std::fmt;
use std::sync::Arc;

use arc_swap::ArcSwap;
use hashtally::{
    CatalogStore, Checkpoint, Leftovers, Saved, StorageError, StoreMerge, StoreMerged, Upsert,
    Written,
};
use tokio::sync::watch;

use crate::checkpoint;
use crate::ops::{DecodeError, Kind, Operation, ROW_LEN};
use crate::refs::{Entry, Recorded, Refs};
use crate::source::Loaded;
use crate::wal::LogId;

/// What an operation did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Status {
    /// An upsert of a key that had no live reference.
    Added,
    /// An upsert that replaced the reference of an older version.
    Replaced,
    /// A removal: the key stands removed at the version.
    Removed,
    /// The key has the version or a later one: nothing changed.
    Ignored,
}

impl Status {
    /// The word the answer carries.
    pub(crate) fn word(self) -> &'static str {
        match self {
            Self::Added => "added",
            Self::Replaced => "replaced",
            Self::Removed => "removed",
            Self::Ignored => "ignored",
        }
    }
}

/// Why an operation could not be applied. Each stops the apply path: an
/// operation of the log that is skipped leaves a node that differs from the
/// others.
#[derive(Debug)]
pub(crate) enum ApplyError {
    /// The operation is not the one after the last applied.
    Order { expected: u64, got: u64 },
    /// The record is not an operation.
    Decode(DecodeError),
    /// The store could not apply it.
    Store(StorageError),
    /// The store and the table of keys disagree.
    Diverged(Recorded),
    /// The store reports an outcome of an upsert this build does not know.
    Outcome(String),
    /// A finalize entry names a release this build does not write the formats
    /// of (see [`crate::release`]).
    Release(String),
}

impl fmt::Display for ApplyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Order { expected, got } => {
                write!(f, "operation {got} arrived where {expected} was next")
            }
            Self::Decode(e) => write!(f, "a record of the log is not an operation: {e}"),
            Self::Store(e) => write!(f, "the store could not apply it: {e}"),
            Self::Diverged(Recorded(id)) => {
                write!(f, "reference id {id} was given twice")
            }
            Self::Outcome(what) => write!(
                f,
                "an outcome of an upsert this build does not know: {what}"
            ),
            Self::Release(what) => write!(f, "a finalize entry this build cannot take: {what}"),
        }
    }
}

impl std::error::Error for ApplyError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Decode(e) => Some(e),
            Self::Store(e) => Some(e),
            Self::Order { .. } | Self::Diverged(_) | Self::Outcome(_) | Self::Release(_) => None,
        }
    }
}

impl From<DecodeError> for ApplyError {
    fn from(e: DecodeError) -> Self {
        Self::Decode(e)
    }
}

impl From<StorageError> for ApplyError {
    fn from(e: StorageError) -> Self {
        Self::Store(e)
    }
}

impl From<Recorded> for ApplyError {
    fn from(e: Recorded) -> Self {
        Self::Diverged(e)
    }
}

/// The store, and the position of the log it has reached.
#[derive(Debug)]
pub(crate) struct Applier {
    store: CatalogStore,
    refs: Arc<Refs>,
    current: Arc<ArcSwap<Loaded>>,
    /// The position of the catalog last published, for the searches that wait
    /// for one (`x-min-lsn`): told after the catalog is in `current`, so a
    /// search that sees the position finds the catalog.
    progress: watch::Sender<u64>,
    /// The log position the next entry must have: one past the last applied.
    next: u64,
    /// The position the first entry has, when none was applied: 1 for the log
    /// of a node that leads its own, whose records are counted from 1.
    first: u64,
    /// Its log id; `None` before the first.
    position: Option<LogId>,
    /// The version of the catalog last published.
    version: u64,
    /// Where the rows of an upsert that did not arrive in order are sorted
    /// to be counted.
    scratch: Vec<u64>,
    /// See [`Applier::set_max_segments`]; 0 for no bound.
    max_segments: usize,
    /// Tests only: entries may skip positions. openraft's conformance suite
    /// applies entries from wherever it likes, which no group does.
    #[cfg(test)]
    gaps: std::sync::atomic::AtomicBool,
}

impl Applier {
    /// Take over `store`, which stands at log id `position` (`None` for
    /// the start of the log), and publish it: the catalog served from then
    /// on is `store`'s. `refs` holds what readers need of its references.
    pub(crate) fn new(store: CatalogStore, refs: Refs, position: Option<LogId>) -> Self {
        let applied = position.map_or(0, |p| p.index);
        let refs = Arc::new(refs);
        let first = Loaded::published(
            store.catalog().clone(),
            refs.clone(),
            store.generation(),
            1,
            applied,
        );
        Self {
            store,
            refs,
            current: Arc::new(ArcSwap::from_pointee(first)),
            progress: watch::channel(applied).0,
            next: applied + 1,
            first: 1,
            position,
            version: 1,
            scratch: Vec::new(),
            max_segments: 0,
            #[cfg(test)]
            gaps: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Tests only: let entries skip positions (but not go back).
    #[cfg(test)]
    pub(crate) fn allow_gaps(&self) {
        self.gaps.store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether position `got` may follow when `expected` is next.
    #[cfg(test)]
    fn skips(&self, got: u64, expected: u64) -> bool {
        self.gaps.load(std::sync::atomic::Ordering::Relaxed) && got > expected
    }

    /// Whether position `got` may follow when `expected` is next: never.
    #[cfg(not(test))]
    #[allow(clippy::unused_self)]
    #[inline]
    fn skips(&self, _got: u64, _expected: u64) -> bool {
        false
    }

    /// Count the log's positions from `first` when no entry was applied
    /// yet: openraft's first entry, the membership the group is started
    /// with, is at position 0.
    pub(crate) fn set_first_position(&mut self, first: u64) {
        self.first = first;
        if self.position.is_none() {
            self.next = first;
        }
    }

    /// The catalog searches read, which [`Applier::publish`] replaces.
    pub(crate) fn current(&self) -> &Arc<ArcSwap<Loaded>> {
        &self.current
    }

    /// The position of the catalog searches read, which changes whenever
    /// [`Applier::publish`] has applied more. A search that waits for a
    /// position waits on this (and takes nothing from the apply path when no
    /// search does: a send is one lock and one atomic when nobody waits).
    pub(crate) fn progress(&self) -> watch::Receiver<u64> {
        self.progress.subscribe()
    }

    /// The log position of the last operation applied; 0 before the first.
    pub(crate) fn applied(&self) -> u64 {
        self.next.saturating_sub(1)
    }

    /// The log id of the last entry applied, or `None` before the first.
    pub(crate) fn position(&self) -> Option<LogId> {
        self.position
    }

    /// Take the entry `id`, which is not an operation (the blank entry a new
    /// leader appends, a membership change), as applied: the store is as it
    /// was, and the position moves on. A group's log holds such entries
    /// between the operations, and the applied position must pass them.
    pub(crate) fn advance(&mut self, id: LogId) -> Result<(), ApplyError> {
        if id.index != self.next && !self.skips(id.index, self.next) {
            return Err(ApplyError::Order {
                expected: self.next,
                got: id.index,
            });
        }
        self.next = id.index + 1;
        self.position = Some(id);
        Ok(())
    }

    /// Apply the operation of the log record `id`, whose `tag` and
    /// `payload` are the record's.
    ///
    /// The change is in the store when this returns, and visible to searches
    /// at the next [`Applier::publish`].
    pub(crate) fn apply(
        &mut self,
        id: LogId,
        tag: u8,
        payload: &[u8],
    ) -> Result<Status, ApplyError> {
        let index = id.index;
        if index != self.next && !self.skips(index, self.next) {
            return Err(ApplyError::Order {
                expected: self.next,
                got: index,
            });
        }
        let op = Operation::decode(tag, payload)?;
        let status = match op.kind {
            Kind::Upsert => self.upsert(&op)?,
            Kind::Remove => self.remove(&op)?,
        };
        self.next = index + 1;
        self.position = Some(id);
        Ok(status)
    }

    /// Freeze the store for a checkpoint at the position of the last
    /// operation applied, which its manifest records: the first of the three
    /// steps of a save, then [`Checkpoint::write`] on any thread and
    /// [`Applier::finish`]. `None` before any operation was applied: the
    /// store on disk is then at the start of the log already.
    ///
    /// Moves the write buffer into a segment first (see the `checkpoint`
    /// module), and may leave a merge for [`Applier::take_merge`].
    pub(crate) fn checkpoint(&mut self) -> Result<Option<(Checkpoint, LogId)>, StorageError> {
        self.checkpoint_with(checkpoint::encode)
    }

    /// [`Applier::checkpoint`] with the manifest's metadata made by
    /// `metadata` from the position: a group's checkpoint records the
    /// membership beside it.
    pub(crate) fn checkpoint_with(
        &mut self,
        metadata: impl FnOnce(LogId) -> Vec<u8>,
    ) -> Result<Option<(Checkpoint, LogId)>, StorageError> {
        let Some(position) = self.position else {
            return Ok(None);
        };
        self.store.set_metadata(metadata(position));
        Ok(Some((self.store.checkpoint()?, position)))
    }

    /// Replace the store with another, which stands at log id `position`
    /// (the one a checkpoint received from a peer holds), and publish it:
    /// searches serve the new catalog from the next one on, and a search
    /// that is under way finishes on the old. The old store and its table
    /// of keys go once the last search that holds them does.
    ///
    /// The new store must be set up as the old one was (its merge limit and
    /// write buffer); this does not touch them.
    pub(crate) fn replace(&mut self, store: CatalogStore, refs: Refs, position: Option<LogId>) {
        self.store = store;
        self.refs = Arc::new(refs);
        self.next = position.map_or(self.first, |p| p.index + 1);
        self.position = position;
        self.scratch = Vec::new();
        self.publish();
    }

    /// Make a written checkpoint the store on disk: a rename and a directory
    /// sync. What it left (files no manifest names, segments it wrote to
    /// files) is for another thread to clear.
    pub(crate) fn finish(&mut self, written: Written) -> Result<(Saved, Leftovers), StorageError> {
        self.store.finish_deferred(written)
    }

    /// The postings in the write buffer, which a freeze flushes first.
    pub(crate) fn buffered(&self) -> usize {
        self.store.catalog().buffered_postings()
    }

    fn upsert(&mut self, op: &Operation<'_>) -> Result<Status, ApplyError> {
        let (id, status) = match self.store.upsert(op.key, op.version, op.rows())? {
            Upsert::Ignored => return Ok(Status::Ignored),
            Upsert::Added { id } => (id, Status::Added),
            Upsert::Replaced { id, .. } => (id, Status::Replaced),
            // The library may add outcomes; this build cannot tell what one
            // means for the readers' table.
            other => return Err(ApplyError::Outcome(format!("{other:?}"))),
        };
        let entry = Entry {
            key: op.key,
            version: op.version,
            rows: distinct_rows(op.rows_bytes(), &mut self.scratch),
        };
        self.refs.record(id, entry, true)?;
        Ok(status)
    }

    fn remove(&mut self, op: &Operation<'_>) -> Result<Status, ApplyError> {
        // What `remove_key` tells (whether the key had a live reference)
        // does not say whether it left a record, which is the version rule.
        let fresh = self
            .store
            .keys()
            .version(&op.key)
            .is_none_or(|latest| op.version > latest);
        self.store.remove_key(op.key, op.version)?;
        if !fresh {
            return Ok(Status::Ignored);
        }
        // The removal record took the id after the last one.
        let id = u32::try_from(self.store.catalog().reference_count() - 1)
            .expect("reference ids are u32");
        debug_assert_eq!(self.store.keys().key(id), Some(&op.key));
        let entry = Entry {
            key: op.key,
            version: op.version,
            rows: 0,
        };
        self.refs.record(id, entry, false)?;
        Ok(Status::Removed)
    }

    /// Leave merges of more than `postings` postings to
    /// [`Applier::take_merge`], or run every merge inline (`None`).
    pub(crate) fn set_merge_limit(&mut self, postings: Option<usize>) {
        self.store.set_merge_limit(postings);
    }

    /// Let the catalog have at most `segments` segments while a merge runs
    /// before [`Applier::must_wait`] holds the writes back; 0 for no bound.
    pub(crate) fn set_max_segments(&mut self, segments: usize) {
        self.max_segments = segments;
    }

    /// Whether the next batch must wait for the merge under way: the
    /// catalog has more segments than [`Applier::set_max_segments`] allows,
    /// every search reads each of them, and the merge joins some of them
    /// when it is installed. Without a merge under way nothing waits, so a
    /// batch never waits for nothing.
    pub(crate) fn must_wait(&self) -> bool {
        let catalog = self.store.catalog();
        self.max_segments > 0
            && catalog.merge_pending()
            && catalog.segment_count() > self.max_segments
    }

    /// The merge an operation left pending, to run on another thread.
    pub(crate) fn take_merge(&mut self) -> Option<StoreMerge> {
        self.store.take_merge()
    }

    /// Put a merge's result in place and, when it was, publish: searches
    /// read fewer segments from then on.
    pub(crate) fn install_merge(&mut self, merged: StoreMerged) -> Result<bool, StorageError> {
        let installed = self.store.install_merge(merged)?;
        if installed {
            self.publish();
        }
        Ok(installed)
    }

    /// The store's catalog and keys as they stand: copies that belong
    /// together, for a pass over the references that must not hold up the
    /// apply path. The catalog shares its segments; the keys are copied
    /// whole (about 110 bytes a key).
    pub(crate) fn snapshot(&self) -> (hashtally::Catalog, hashtally::Keys) {
        (self.store.catalog().clone(), self.store.keys().clone())
    }

    /// Publish the catalog as it stands to searches: a new search sees every
    /// operation applied so far, and none sees part of a batch it has not
    /// been told is done.
    ///
    /// Costs a clone of the catalog, which shares its segments and copies
    /// its liveness table (a byte an id), and an allocation.
    pub(crate) fn publish(&mut self) {
        self.version += 1;
        let applied = self.applied();
        let loaded = Loaded::published(
            self.store.catalog().clone(),
            self.refs.clone(),
            self.store.generation(),
            self.version,
            applied,
        );
        self.current.store(Arc::new(loaded));
        // After the catalog is in place. Not at all when the position stayed
        // (a merge's result is published too).
        self.progress.send_if_modified(|seen| {
            let moved = *seen != applied;
            *seen = applied;
            moved
        });
    }
}

/// The distinct `(hash, time)` rows among `rows`, 8 bytes each: what the
/// catalog will hold for the reference, since it drops exact duplicates.
///
/// Rows that arrive in order (by hash, then time) are counted in one pass
/// over them, a few microseconds for 4,150; others are copied to `scratch`
/// and sorted, about 70 µs.
fn distinct_rows(rows: &[u8], scratch: &mut Vec<u64>) -> u32 {
    /// Beyond this many rows the scratch is given back, not kept.
    const KEEP: usize = 1 << 21;

    let (rows, _) = rows.as_chunks::<ROW_LEN>();
    let key = |&[a, b, c, d, e, f, g, h]: &[u8; ROW_LEN]| {
        u64::from(u32::from_le_bytes([a, b, c, d])) << 32
            | u64::from(u32::from_le_bytes([e, f, g, h]))
    };
    let mut repeated = 0usize;
    let mut previous = None;
    let mut in_order = true;
    for row in rows {
        let row = key(row);
        match previous {
            Some(before) if row < before => {
                in_order = false;
                break;
            }
            Some(before) if row == before => repeated += 1,
            _ => {}
        }
        previous = Some(row);
    }
    if in_order {
        return (rows.len() - repeated) as u32;
    }
    scratch.clear();
    scratch.extend(rows.iter().map(key));
    scratch.sort_unstable();
    scratch.dedup();
    let distinct = scratch.len() as u32;
    if scratch.capacity() > KEEP {
        *scratch = Vec::new();
    }
    distinct
}
