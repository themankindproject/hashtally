//! The log store: openraft's log storage on a [`Wal`].

use std::io;
use std::ops::{Bound, Range, RangeBounds};
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering::AcqRel, Ordering::Acquire};
use std::sync::{Arc, RwLock};

use openraft::OptionalSend;
use openraft::entry::RaftEntry;
use openraft::impls::EntryPayload;
use openraft::impls::leader_id_adv::LeaderId;
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use tokio::sync::Notify;

use super::types::{
    BLANK, Entry, FINALIZE, LogId, MEMBERSHIP, Operation, TypeConfig, Vote, finalize_level,
    is_normal_tag, is_operation_tag,
};
use super::vote;
use crate::wal::{self, Error, Options, Record, Wal};

/// What the store and its readers share.
#[derive(Debug)]
struct Shared {
    dir: PathBuf,
    wal: Wal,
    /// The vote last saved, so that reading it is a lock and a copy.
    vote: RwLock<Option<Vote>>,
    /// The appends whose sync is awaited.
    appends: Arc<Appends>,
    /// The most bytes one limited read returns: the WAL's batch cap.
    read_bytes: usize,
}

/// openraft's log storage on a [`Wal`]: see the [module](super) for what is
/// kept where.
///
/// Open one with [`LogStore::open`], and hand it to openraft, which calls it
/// through `RaftLogStorage`.
#[derive(Debug)]
pub struct LogStore {
    shared: Arc<Shared>,
}

/// A reader of the log, for the replication streams and the apply path:
/// openraft's `RaftLogReader`. Cheap to clone; every one sees the same log.
#[derive(Clone, Debug)]
pub struct LogReader {
    shared: Arc<Shared>,
}

impl LogReader {
    /// The write-ahead log underneath, for tests that ship it.
    #[cfg(test)]
    pub(crate) fn wal(&self) -> Wal {
        self.shared.wal.clone()
    }
}

impl LogStore {
    /// Open the log store in `dir`, making it if there is none: open the
    /// [`Wal`] (which reads every record and cuts a torn tail) and read the
    /// vote.
    ///
    /// # Errors
    ///
    /// As [`Wal::open`], and [`Error::Corrupt`] for a vote file that is cut
    /// short or fails its checksum: the node must stop.
    pub fn open(dir: impl AsRef<Path>, options: Options) -> Result<Self, Error> {
        let dir = dir.as_ref().to_path_buf();
        let read_bytes = options.max_batch_bytes;
        let wal = Wal::open(&dir, options)?;
        vote::remove_temporary(&dir)?;
        let vote = vote::read(&dir)?;
        Ok(Self {
            shared: Arc::new(Shared {
                dir,
                wal,
                vote: RwLock::new(vote),
                appends: Arc::new(Appends::default()),
                read_bytes,
            }),
        })
    }

    /// Make the directory of a node that starts after `purged`, the log id a
    /// checkpoint covers: the log is empty and its first entry is
    /// `purged.index + 1`. With a `vote`, which a group restored from the
    /// archive needs, in a term above every earlier one.
    ///
    /// If this fails part-way, remove `dir` and start again.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] if `dir` already holds a log; [`Error::Io`] if a
    /// file cannot be written.
    pub fn seed(dir: impl AsRef<Path>, purged: LogId, vote: Option<Vote>) -> Result<(), Error> {
        let dir = dir.as_ref();
        Wal::seed(dir, to_wal(purged))?;
        if let Some(vote) = vote {
            vote::write(dir, &vote)?;
        }
        Ok(())
    }

    /// The write-ahead log underneath: its committed position, sync report
    /// and recovery statistics. Writing to it directly bypasses this store's
    /// vote and ordering.
    pub fn wal(&self) -> &Wal {
        &self.shared.wal
    }
}

// The traits' methods are `async`: the ones that only read a lock, an atomic or
// the log's own state, or hand the work to a callback, have nothing to await.
#[allow(clippy::unused_async_trait_impl)]
impl RaftLogReader<TypeConfig> for LogReader {
    async fn try_get_log_entries<RB>(&mut self, range: RB) -> io::Result<Vec<Entry>>
    where
        RB: RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend,
    {
        self.shared.read(bounds(&range), usize::MAX).await
    }

    async fn read_vote(&mut self) -> io::Result<Option<Vote>> {
        Ok(*self.shared.vote.read().expect("lock poisoned"))
    }

    async fn limited_get_log_entries(&mut self, start: u64, end: u64) -> io::Result<Vec<Entry>> {
        self.shared.read(start..end, self.shared.read_bytes).await
    }
}

#[allow(clippy::unused_async_trait_impl)]
impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = LogReader;

    async fn get_log_state(&mut self) -> io::Result<LogState<TypeConfig>> {
        let wal = &self.shared.wal;
        let last_purged_log_id = wal.purged().map(from_wal);
        let last_log_id = wal.last_id().map(from_wal).or(last_purged_log_id);
        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> LogReader {
        LogReader {
            shared: self.shared.clone(),
        }
    }

    async fn save_vote(&mut self, vote: &Vote) -> io::Result<()> {
        let vote = *vote;
        let shared = self.shared.clone();
        blocking(move || {
            vote::write(&shared.dir, &vote)?;
            *shared.vote.write().expect("lock poisoned") = Some(vote);
            Ok(())
        })
        .await
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> io::Result<()> {
        self.shared.wal.set_committed(committed.map(to_wal));
        Ok(())
    }

    async fn read_committed(&mut self) -> io::Result<Option<LogId>> {
        Ok(self.shared.wal.committed().map(from_wal))
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<TypeConfig>) -> io::Result<()>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries: Vec<Entry> = entries.into_iter().collect();
        let Some(first) = entries.first().map(|entry| entry.log_id.index) else {
            callback.io_completed(Ok(()));
            return Ok(());
        };
        // A membership entry's payload is encoded here, and the records borrow
        // it; an operation's payload is borrowed from the entry as it is.
        let mut memberships = Vec::new();
        for (at, entry) in entries.iter().enumerate() {
            let index = entry.log_id.index;
            if index != first + at as u64 {
                return Err(invalid_input(format!(
                    "entries are not consecutive: the one at position {at} has index {index}, not {}",
                    first + at as u64
                )));
            }
            match &entry.payload {
                EntryPayload::Blank => {}
                EntryPayload::Normal(operation) => {
                    if !is_normal_tag(operation.tag()) {
                        return Err(invalid_input(format!(
                            "the entry at index {index} has tag {}, which is not an operation's",
                            operation.tag()
                        )));
                    }
                    // A finalize entry is read back by every node: one that
                    // would not be is not written.
                    if operation.tag() == FINALIZE {
                        finalize_level(operation.payload()).map_err(|e| {
                            invalid_input(format!("the finalize entry at index {index}: {e}"))
                        })?;
                    }
                }
                EntryPayload::Membership(membership) => {
                    memberships.push(serde_json::to_vec(membership).map_err(invalid_data)?);
                }
            }
        }
        let mut encoded = memberships.iter();
        let records: Vec<Record<'_>> = entries
            .iter()
            .map(|entry| {
                let (kind, payload): (u8, &[u8]) = match &entry.payload {
                    EntryPayload::Blank => (BLANK, &[]),
                    EntryPayload::Normal(operation) => (operation.tag(), operation.payload()),
                    EntryPayload::Membership(_) => (
                        MEMBERSHIP,
                        encoded.next().expect("one encoding per membership entry"),
                    ),
                };
                Record {
                    term: entry.log_id.leader_id.term,
                    node: entry.log_id.leader_id.node_id,
                    kind,
                    payload,
                }
            })
            .collect();

        // Written before this returns, so that a reader sees the entries; the
        // WAL cuts a long call into batches of at most its cap, and calls back
        // from its sync thread once they are durable.
        let open = self.shared.appends.begin();
        self.shared
            .wal
            .append_at_then(first, &records, move |durable| {
                callback.io_completed(durable.map_err(io_error));
                drop(open);
            })
            .map_err(io_error)?;
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogId>) -> io::Result<()> {
        // The WAL answers the callers of the entries it cuts as if they stayed:
        // so none may be waiting.
        self.shared.appends.idle().await;
        let wal = self.shared.wal.clone();
        let keep = last_log_id.map(|id| id.index);
        blocking(move || wal.truncate_after(keep).map_err(io_error)).await
    }

    async fn purge(&mut self, log_id: LogId) -> io::Result<()> {
        let wal = self.shared.wal.clone();
        blocking(move || wal.purge(to_wal(log_id)).map_err(io_error)).await
    }
}

impl Shared {
    /// The entries of `range`, clipped to what the log holds, up to
    /// `max_bytes` of them (one at least).
    async fn read(self: &Arc<Self>, range: Range<u64>, max_bytes: usize) -> io::Result<Vec<Entry>> {
        let shared = self.clone();
        blocking(move || {
            let entries = shared.wal.read(range, max_bytes).map_err(io_error)?;
            entries.into_iter().map(decode).collect()
        })
        .await
    }
}

/// The appends whose sync is still awaited, so that a truncation can wait for
/// them.
///
/// Kept apart from [`Shared`], which holds the log: an append's callback runs
/// on the log's sync thread, and if it held the log it could be the last to
/// let go of it, which would have the sync thread wait for itself to stop.
#[derive(Debug, Default)]
struct Appends {
    open: AtomicUsize,
    idle: Notify,
}

impl Appends {
    fn begin(self: &Arc<Self>) -> Open {
        self.open.fetch_add(1, AcqRel);
        Open(self.clone())
    }

    /// Wait until no append is waiting for its sync.
    async fn idle(&self) {
        loop {
            let mut idle = pin!(self.idle.notified());
            // Registered before the count is read, so that the last append
            // finishing in between is not missed.
            idle.as_mut().enable();
            if self.open.load(Acquire) == 0 {
                return;
            }
            idle.await;
        }
    }
}

/// An append waiting for its sync; dropped once its callback has been called.
#[derive(Debug)]
struct Open(Arc<Appends>);

impl Drop for Open {
    fn drop(&mut self) {
        if self.0.open.fetch_sub(1, AcqRel) == 1 {
            self.0.idle.notify_waiters();
        }
    }
}

/// Run blocking file work on the blocking pool.
async fn blocking<T, F>(work: F) -> io::Result<T>
where
    F: FnOnce() -> io::Result<T> + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(work)
        .await
        .map_err(io::Error::other)?
}

/// The indexes a range names, as a half-open range.
fn bounds(range: &impl RangeBounds<u64>) -> Range<u64> {
    let start = match range.start_bound() {
        Bound::Included(&n) => n,
        Bound::Excluded(&n) => n.saturating_add(1),
        Bound::Unbounded => 0,
    };
    let end = match range.end_bound() {
        Bound::Included(&n) => n.saturating_add(1),
        Bound::Excluded(&n) => n,
        Bound::Unbounded => u64::MAX,
    };
    start..end
}

pub(super) fn to_wal(id: LogId) -> wal::LogId {
    wal::LogId {
        term: id.leader_id.term,
        node: id.leader_id.node_id,
        index: id.index,
    }
}

pub(super) fn from_wal(id: wal::LogId) -> LogId {
    LogId::new(
        LeaderId {
            term: id.term,
            node_id: id.node,
        },
        id.index,
    )
}

/// An entry as openraft has it, from the record that held it.
fn decode(record: wal::Entry) -> io::Result<Entry> {
    let wal::Entry { id, kind, payload } = record;
    let corrupt = |what: &str| invalid_data(format!("the record at index {} is {what}", id.index));
    let payload = match kind {
        BLANK if payload.is_empty() => EntryPayload::Blank,
        BLANK => return Err(corrupt("a blank entry with a payload")),
        MEMBERSHIP => {
            EntryPayload::Membership(serde_json::from_slice(&payload).map_err(invalid_data)?)
        }
        FINALIZE => {
            finalize_level(&payload).map_err(|e| corrupt(&e))?;
            EntryPayload::Normal(Operation::new(FINALIZE, payload))
        }
        kind if is_operation_tag(kind) => EntryPayload::Normal(Operation::new(kind, payload)),
        kind => return Err(corrupt(&format!("of kind {kind}, which no entry is"))),
    };
    Ok(Entry::new(from_wal(id), payload))
}

fn invalid_data(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

fn invalid_input(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, error)
}

/// The log's error as the `io::Error` openraft takes, keeping the error as its
/// source and, where the log kept one, the kind.
fn io_error(error: Error) -> io::Error {
    match error {
        Error::Io(e) => e,
        Error::Failed { kind, .. } => io::Error::new(kind, error),
        Error::Corrupt { .. } => io::Error::new(io::ErrorKind::InvalidData, error),
        Error::Gap { .. } | Error::TooLarge { .. } | Error::Invalid(_) => {
            io::Error::new(io::ErrorKind::InvalidInput, error)
        }
        Error::Closed => io::Error::new(io::ErrorKind::BrokenPipe, error),
    }
}
