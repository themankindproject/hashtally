//! Opening a node's store and log, and bringing the store up to the log.
//!
//! This is the part of a start that checkpoints will change. Until a
//! checkpoint records the log position a store stands at (the next ticket
//! of the build), every store stands at position 0: a directory the import
//! made, or an empty one. Opening replays the whole log over it, which
//! gives the catalog of the last acknowledged write because every operation
//! decides by its version and so applies the same way over a store that
//! already holds part of it. It takes time in proportion to the log
//! (about 1.2 ms an upsert of 4,150 rows), which is why the log is kept
//! short once checkpoints cut it.

use std::path::Path;
use std::time::{Duration, Instant};

use hashtally::{CatalogStore, Manifest, StorageError};

use crate::apply::Applier;
use crate::config::Config;
use crate::refs::{Refs, count_rows};
use crate::wal::{self, Wal};

/// The most bytes of records one read of the log brings in during replay.
const READ_BYTES: usize = 16 << 20;

/// What opening found, for the log line.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Replayed {
    /// Whether the store was made rather than opened.
    pub(crate) created: bool,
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
/// the log in `log`, count the store's rows, and apply every record of the
/// log.
///
/// Reads and checks the whole log and the whole store, and counts every
/// posting of the store once (about 5 ns each): minutes for a log or a
/// store of the design size.
pub(crate) fn open(config: &Config, store: &Path, log: &Path) -> Result<Opened, String> {
    let (mut store, created) = open_store(store, config.verify)?;
    // Written references wait in memory until they fill a segment: the
    // replay below and every write after it skip the merges smaller than
    // that.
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
    let wal =
        Wal::open(log, wal::Options::default()).map_err(|e| format!("{}: {e}", log.display()))?;
    // A log that starts after position 1 was cut by a checkpoint, whose
    // position the store would have to carry.
    if let Some(first) = wal.first_index().filter(|&first| first > wal::FIRST_INDEX) {
        return Err(format!(
            "{}: the log starts at position {first}, and a store opened without a checkpoint \
             stands at position 0",
            log.display()
        ));
    }
    let started = Instant::now();
    let rows = count_rows(store.catalog());
    let refs = Refs::from_store(&store, &rows);
    drop(rows);
    let counting = started.elapsed();
    let mut applier = Applier::new(store, refs, 0);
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
            operations,
            counting,
            applying: started.elapsed(),
        },
    })
}

/// Open the store of `path`, or make an empty one where there is no catalog.
fn open_store(path: &Path, verify: bool) -> Result<(CatalogStore, bool), String> {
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

/// Apply every record of the log, in order; the number applied.
fn replay(wal: &Wal, applier: &mut Applier) -> Result<u64, String> {
    let Some(last) = wal.last_index() else {
        return Ok(0);
    };
    let mut next = applier.applied() + 1;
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
                .apply(entry.id.index, entry.kind, &entry.payload)
                .map_err(|e| format!("applying the log at {}: {e}", entry.id.index))?;
            next = entry.id.index + 1;
        }
    }
    Ok(next - 1)
}

/// Log what opening found: an `info` event named `store_opened`.
pub(crate) fn log_opened(log: &crate::log::Log, opened: &Opened) {
    let millis = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
    let loaded = opened.applier.current().load();
    let Replayed {
        created,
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
            ("log_operations", operations.into()),
            ("lsn", opened.applier.applied().into()),
            ("count_ms", millis(counting).into()),
            ("replay_ms", millis(applying).into()),
        ],
    );
}
