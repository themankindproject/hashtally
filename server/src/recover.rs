//! Opening a node's store and log, and bringing the store up to the log.
//!
//! A store stands at the log position its last checkpoint recorded (see
//! [`checkpoint`]), or at the start of the log when no
//! checkpoint wrote it: a directory the import made, or an empty one.
//! Opening replays the log after that position, which gives the catalog of
//! the last acknowledged write: every acknowledged write was in the log on
//! disk before it was applied, and the log is dropped only up to a
//! checkpoint that has been renamed into place. Replay takes time in
//! proportion to the log after the checkpoint (about 1.2 ms an upsert of
//! 4,150 rows), which the checkpoints keep short.
//!
//! The log must go on from the store's position: it may hold records the
//! checkpoint covers (a crash between a checkpoint and the drop of the log
//! it covers leaves them), which are skipped, but no position after the
//! checkpoint may be missing, and the record at the position, where the log
//! still has it, must be the one the checkpoint names. Otherwise the log and
//! the store are not of one history, and the node does not start.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use hashtally::{CatalogStore, Manifest, StorageError};

use crate::apply::Applier;
use crate::checkpoint;
use crate::config::Config;
use crate::metrics::Metrics;
use crate::refs::{Refs, count_rows};
use crate::wal::{self, LogId, Wal};

/// The most bytes of records one read of the log brings in during replay.
const READ_BYTES: usize = 16 << 20;

/// What opening found, for the log line.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Replayed {
    /// Whether the store was made rather than opened.
    pub(crate) created: bool,
    /// The log position the store's checkpoint recorded: 0 for none.
    pub(crate) checkpoint: u64,
    /// Operations the log held and the store applied.
    pub(crate) operations: u64,
    /// How long counting the rows of the store's references took.
    pub(crate) counting: Duration,
    /// How long applying the log took.
    pub(crate) applying: Duration,
}

/// A store and a log, opened and brought to the same position.
#[derive(Debug)]
pub(crate) struct Opened {
    pub(crate) wal: Wal,
    pub(crate) applier: Applier,
    pub(crate) replayed: Replayed,
}

/// Open the store in `store` (made if the directory holds no catalog) and
/// the log in `log`, count the store's rows, and apply the records of the
/// log after the store's checkpoint.
///
/// Reads and checks the whole log and the whole store, and counts every
/// posting of the store once (about 5 ns each): minutes for a log or a
/// store of the design size.
pub(crate) fn open(
    config: &Config,
    store: &Path,
    log: &Path,
    metrics: &Arc<Metrics>,
) -> Result<Opened, String> {
    let dir = store;
    let (store, created) = open_store(dir, config.verify)?;
    let store = prepare(config, store)?;
    let position =
        checkpoint::decode(store.metadata()).map_err(|e| format!("{}: {e}", dir.display()))?;
    let options = wal::Options {
        observer: Some(metrics.sync_observer()),
        segment_bytes: config.wal_segment_bytes,
        ..wal::Options::default()
    };
    let wal = Wal::open(log, options).map_err(|e| format!("{}: {e}", log.display()))?;
    follows(&wal, position).map_err(|e| format!("{} and {}: {e}", log.display(), dir.display()))?;
    let (mut applier, counting) = take_over(store, position);
    let checkpoint = applier.applied();
    let started = Instant::now();
    // The replay merges inline: nothing waits on it, and nothing would run
    // a merge it left.
    let operations = replay(&wal, &mut applier)?;
    if operations > 0 {
        applier.publish();
    }
    applier.set_merge_limit((config.merge_limit > 0).then_some(config.merge_limit));
    applier.set_max_segments(config.max_segments);
    Ok(Opened {
        wal,
        applier,
        replayed: Replayed {
            created,
            checkpoint,
            operations,
            counting,
            applying: started.elapsed(),
        },
    })
}

/// Set up a store that was opened, as a node that writes it needs: the write
/// buffer (written references wait in memory until they fill a segment, so
/// that the replay and every write after it skip the merges smaller than
/// that), and a check that every live reference has a key, unless the node is
/// to serve keyless ones.
pub(crate) fn prepare(config: &Config, mut store: CatalogStore) -> Result<CatalogStore, String> {
    store
        .set_buffer_limit((config.buffer_postings > 0).then_some(config.buffer_postings))
        .map_err(|e| format!("setting the write buffer: {e}"))?;
    let keyless = store
        .catalog()
        .live_count()
        .saturating_sub(store.keys().len());
    if keyless > 0 && !config.allow_keyless {
        return Err(format!(
            "{keyless} of {} live references have no key, and callers name references by key: \
             add them with CatalogStore::upsert, or serve them as they are with --allow-keyless",
            store.catalog().live_count()
        ));
    }
    Ok(store)
}

/// The table of the references of `store` that readers look keys and row
/// counts up in, and how long counting the rows took: a pass over every
/// posting of the catalog.
pub(crate) fn tabulate(store: &CatalogStore) -> (Refs, Duration) {
    let started = Instant::now();
    let rows = count_rows(store.catalog());
    let refs = Refs::from_store(store, &rows);
    drop(rows);
    (refs, started.elapsed())
}

/// Count the rows of the references of `store`, which stands at log id
/// `position`, and hand it to an apply path, with how long counting took.
pub(crate) fn take_over(store: CatalogStore, position: Option<LogId>) -> (Applier, Duration) {
    let (refs, counting) = tabulate(&store);
    (Applier::new(store, refs, position), counting)
}

/// Open the store of `path`, or make an empty one where there is no catalog.
pub(crate) fn open_store(path: &Path, verify: bool) -> Result<(CatalogStore, bool), String> {
    let fail = |e: StorageError| format!("{}: {e}", path.display());
    if !path
        .join(Manifest::FILE_NAME)
        .try_exists()
        .map_err(|e| format!("{}: {e}", path.display()))?
    {
        return CatalogStore::create(path)
            .map(|store| (store, true))
            .map_err(fail);
    }
    let store = if verify {
        CatalogStore::open(path)
    } else {
        CatalogStore::open_trusted(path)
    };
    store.map(|store| (store, false)).map_err(fail)
}

/// Check that `wal` goes on from `position`, the store's: every record
/// after it is there, and the record at it, where the log still holds it, is
/// the one the store's checkpoint names.
fn follows(wal: &Wal, position: Option<LogId>) -> Result<(), String> {
    let at = position.map_or(0, |p| p.index);
    let next = wal.next_index();
    if next <= at {
        return Err(format!(
            "the log ends at position {}, before the store's checkpoint at {at}: it is not the \
             store's log, or it lost records the store applied",
            next - 1
        ));
    }
    let first = wal.first_index().unwrap_or(next);
    if first > at + 1 {
        return Err(format!(
            "the log starts at position {first}, and the store's checkpoint is at {at}: the \
             operations between are in neither"
        ));
    }
    let Some(position) = position else {
        return Ok(());
    };
    let held = if first <= at {
        let entries = wal
            .read(at..at + 1, 1)
            .map_err(|e| format!("reading the log at {at}: {e}"))?;
        entries.first().map(|entry| entry.id)
    } else {
        wal.purged().filter(|purged| purged.index == at)
    };
    match held {
        Some(id) if id != position => Err(format!(
            "the log's record at position {at} is {id:?}, and the store's checkpoint names \
             {position:?}: they are not of one history"
        )),
        _ => Ok(()),
    }
}

/// Apply every record of the log after the store's position, in order; the
/// number applied.
fn replay(wal: &Wal, applier: &mut Applier) -> Result<u64, String> {
    let Some(last) = wal.last_index() else {
        return Ok(0);
    };
    let from = applier.applied();
    let mut next = from + 1;
    while next <= last {
        let entries = wal
            .read(next..last + 1, READ_BYTES)
            .map_err(|e| format!("reading the log from {next}: {e}"))?;
        if entries.is_empty() {
            return Err(format!(
                "the log has no record at {next}, and ends at {last}"
            ));
        }
        for entry in entries {
            applier
                .apply(entry.id, entry.kind, &entry.payload)
                .map_err(|e| format!("applying the log at {}: {e}", entry.id.index))?;
            next = entry.id.index + 1;
        }
    }
    Ok(next - 1 - from)
}

/// Log what opening found: an `info` event named `store_opened`.
pub(crate) fn log_opened(log: &crate::log::Log, opened: &Opened) {
    let millis = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
    let loaded = opened.applier.current().load();
    let Replayed {
        created,
        checkpoint,
        operations,
        counting,
        applying,
    } = opened.replayed;
    log.info(
        "store_opened",
        &[
            ("created", created.into()),
            ("live_references", loaded.catalog.live_count().into()),
            ("postings", loaded.catalog.posting_count().into()),
            ("checkpoint_lsn", checkpoint.into()),
            ("log_operations", operations.into()),
            ("lsn", opened.applier.applied().into()),
            ("count_ms", millis(counting).into()),
            ("replay_ms", millis(applying).into()),
        ],
    );
}
