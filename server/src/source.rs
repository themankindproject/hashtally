//! The catalog served, and how a new one takes its place.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use arc_swap::ArcSwap;
use hashtally::{Catalog, Keys, Manifest, MappedDir, replica};

use crate::config::Source;
use crate::log::Log;
use crate::metrics::Metrics;
use crate::refs::{KeyTable, Refs, count_rows};

/// How long a replaced catalog may stay in use by searches that started on
/// it before its files are pruned regardless.
const RETIRE: Duration = Duration::from_secs(60);

/// A catalog as it was loaded, or as the apply path of a node that writes
/// published it.
#[derive(Debug)]
pub(crate) struct Loaded {
    pub(crate) catalog: Catalog,
    /// The keys of the catalog; none for a snapshot, which holds none.
    pub(crate) keys: KeyTable,
    /// The generation of the directory's manifest; `None` for a snapshot,
    /// and for a store that has not been saved.
    pub(crate) generation: Option<u64>,
    /// Loads since the server started, the first being 1. A node that
    /// writes counts each batch it publishes as a load.
    pub(crate) version: u64,
    /// When it was loaded.
    pub(crate) at: SystemTime,
    /// The log position the catalog is as of: the last operation applied.
    /// `None` for a catalog that was loaded, which has no log.
    pub(crate) lsn: Option<u64>,
    /// The watched file as it was when the load started; `None` for a
    /// catalog the apply path published, which nothing reloads.
    stamp: Option<Stamp>,
    /// Rows of each reference, by id, counted when first asked for. Unused
    /// by a node that writes, which keeps them as it applies.
    rows: OnceLock<Box<[u32]>>,
}

impl Loaded {
    /// The catalog the apply path of a node that writes has reached:
    /// `catalog` as of the operation at log position `lsn`, with the keys
    /// and row counts `refs` holds.
    pub(crate) fn published(
        catalog: Catalog,
        refs: Arc<Refs>,
        generation: Option<u64>,
        version: u64,
        lsn: u64,
    ) -> Self {
        Self {
            catalog,
            keys: KeyTable::Live(refs),
            generation,
            version,
            at: SystemTime::now(),
            lsn: Some(lsn),
            stamp: None,
            rows: OnceLock::new(),
        }
    }

    /// The rows the catalog holds for reference `id`: a reference's
    /// `(hash, time)` rows with duplicates counted once.
    ///
    /// A node that writes keeps the count of each reference as it applies
    /// it, and this is a lookup. For a catalog that was loaded, the first
    /// call counts the rows of every reference, a pass over every posting of
    /// the catalog on the calling thread; it keeps 4 bytes per reference id,
    /// and the rest are a lookup. Nothing a search does waits for it.
    pub(crate) fn rows_of(&self, id: u32) -> u32 {
        if let KeyTable::Live(refs) = &self.keys {
            return refs.entry(id).map_or(0, |entry| entry.rows);
        }
        let rows = self.rows.get_or_init(|| count_rows(&self.catalog));
        rows.get(id as usize).copied().unwrap_or(0)
    }

    /// Whether the rows of every reference are counted already.
    pub(crate) fn rows_counted(&self) -> bool {
        matches!(self.keys, KeyTable::Live(_)) || self.rows.get().is_some()
    }
}

/// What tells one version of the watched file from the next: a save or a
/// new snapshot renames a new file into place, which changes its inode
/// (on Unix) and almost always its time and length.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Stamp {
    len: u64,
    modified: Option<SystemTime>,
    inode: u64,
}

fn stamp(path: &Path) -> io::Result<Stamp> {
    let meta = fs::metadata(path)?;
    #[cfg(unix)]
    let inode = std::os::unix::fs::MetadataExt::ino(&meta);
    #[cfg(not(unix))]
    let inode = 0;
    Ok(Stamp {
        len: meta.len(),
        modified: meta.modified().ok(),
        inode,
    })
}

/// The file whose change means a new catalog.
fn watched(source: &Source) -> PathBuf {
    match source {
        Source::Dir { path, .. } | Source::Store { path, .. } => path.join(Manifest::FILE_NAME),
        Source::Snapshot(path) => path.clone(),
    }
}

/// Bring the directory served up to the one it copies, if it copies one.
fn sync(source: &Source) -> Result<(), String> {
    if let Source::Dir {
        path,
        sync_from: Some(from),
    } = source
    {
        replica::sync(from, path).map_err(|e| format!("sync from {}: {e}", from.display()))?;
    }
    Ok(())
}

/// Load the catalog of `source` and read its references in, so that the
/// first searches do not wait for the disk.
///
/// A catalog some of whose live references have no key is refused unless
/// `allow_keyless`: callers name references by key.
pub(crate) fn load(
    source: &Source,
    verify: bool,
    allow_keyless: bool,
    version: u64,
) -> Result<Loaded, String> {
    let file = watched(source);
    // Taken before the load: a catalog saved while this one loads makes the
    // next check load again rather than miss it.
    let stamp = stamp(&file).map_err(|e| format!("{}: {e}", file.display()))?;
    let (catalog, keys, generation) = match source {
        // A store is opened by the write path, not loaded; read as a
        // directory, it is the catalog it last saved.
        Source::Dir { path, .. } | Source::Store { path, .. } => {
            let mapped = if verify {
                MappedDir::map(path)
            } else {
                MappedDir::map_trusted(path)
            };
            let MappedDir {
                catalog,
                manifest,
                keys,
                ..
            } = mapped.map_err(|e| format!("{}: {e}", path.display()))?;
            (catalog, keys, Some(manifest.generation()))
        }
        Source::Snapshot(path) => {
            let catalog = if verify {
                Catalog::map_from(path)
            } else {
                Catalog::map_from_trusted(path)
            };
            let catalog = catalog.map_err(|e| format!("{}: {e}", path.display()))?;
            (catalog, Keys::default(), None)
        }
    };
    // Each key has at most one live reference, so the live references with
    // a key are as many as the keys that have one.
    let keyless = catalog.live_count().saturating_sub(keys.len());
    if keyless > 0 && !allow_keyless {
        return Err(format!(
            "{} of {} live references have no key, and callers name references by key: \
             add them with CatalogStore::upsert, or serve them as they are with --allow-keyless",
            keyless,
            catalog.live_count()
        ));
    }
    catalog.warm_references();
    Ok(Loaded {
        catalog,
        keys: KeyTable::Saved(keys),
        generation,
        version,
        at: SystemTime::now(),
        lsn: None,
        stamp: Some(stamp),
        rows: OnceLock::new(),
    })
}

/// The first catalog of a server: synced first when the directory copies
/// another, and an error rather than a wait when there is none.
pub(crate) fn first(source: &Source, verify: bool, allow_keyless: bool) -> Result<Loaded, String> {
    sync(source)?;
    load(source, verify, allow_keyless, 1)
}

/// Log that `loaded` is the catalog served.
pub(crate) fn log_loaded(log: &Log, loaded: &Loaded) {
    log.info(
        "loaded",
        &[
            ("version", loaded.version.into()),
            ("generation", loaded.generation.into()),
            ("postings", loaded.catalog.posting_count().into()),
            ("references", loaded.catalog.live_count().into()),
            ("keys", loaded.keys.len().into()),
        ],
    );
}

/// Looks at the source for a new catalog and swaps it in.
#[derive(Debug)]
pub(crate) struct Reloader {
    pub(crate) source: Source,
    pub(crate) verify: bool,
    pub(crate) allow_keyless: bool,
    pub(crate) current: Arc<ArcSwap<Loaded>>,
    pub(crate) metrics: Arc<Metrics>,
    pub(crate) log: Log,
    /// The watched file as it was at the last load that failed, so that a
    /// broken catalog is not loaded again at every check.
    pub(crate) failed: Mutex<Option<Stamp>>,
    /// The last sync failed: a source that stays unreachable is logged
    /// once, and again when it is reachable.
    pub(crate) sync_failing: AtomicBool,
}

impl Reloader {
    /// One check: sync, compare, load, swap, and retire the catalog
    /// replaced. Blocks; runs off the async threads.
    pub(crate) fn check(&self) {
        match sync(&self.source) {
            Ok(()) => {
                if self.sync_failing.swap(false, Relaxed) {
                    self.log.info("sync_recovered", &[]);
                }
            }
            Err(e) => {
                self.metrics.sync_errors.fetch_add(1, Relaxed);
                if !self.sync_failing.swap(true, Relaxed) {
                    self.log
                        .error("sync_failed", &[("error", e.as_str().into())]);
                }
            }
        }
        let Ok(now) = stamp(&watched(&self.source)) else {
            return;
        };
        let version = {
            let current = self.current.load();
            if Some(now) == current.stamp {
                return;
            }
            current.version + 1
        };
        let mut failed = self.failed.lock().unwrap_or_else(PoisonError::into_inner);
        if *failed == Some(now) {
            return;
        }
        match load(&self.source, self.verify, self.allow_keyless, version) {
            Ok(loaded) => {
                *failed = None;
                drop(failed);
                // A server that is asked for references' rows keeps the
                // count ready across loads, so that no caller waits for it
                // after one; a server that is not asked never pays for it.
                if self.current.load().rows_counted() {
                    loaded.rows_of(0);
                }
                let loaded = Arc::new(loaded);
                let old = self.current.swap(loaded.clone());
                self.metrics.reloads.fetch_add(1, Relaxed);
                log_loaded(&self.log, &loaded);
                self.retire(old);
            }
            Err(e) => {
                *failed = Some(now);
                self.metrics.reload_errors.fetch_add(1, Relaxed);
                self.log.error(
                    "reload_failed",
                    &[
                        ("kept_version", (version - 1).into()),
                        ("error", e.as_str().into()),
                    ],
                );
            }
        }
    }

    /// Let the searches still on `old` finish, then drop it and, for a
    /// directory that copies another, remove the files no manifest names.
    fn retire(&self, old: Arc<Loaded>) {
        let until = Instant::now() + RETIRE;
        while Arc::strong_count(&old) > 1 && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(5));
        }
        drop(old);
        if let Source::Dir {
            path,
            sync_from: Some(_),
        } = &self.source
        {
            match replica::prune(path) {
                Ok(0) => {}
                Ok(n) => self.log.info("pruned", &[("files", n.into())]),
                Err(e) => self.log.error(
                    "prune_failed",
                    &[
                        ("path", path.to_string_lossy().as_ref().into()),
                        ("error", e.to_string().as_str().into()),
                    ],
                ),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use hashtally::CatalogStore;

    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("hashtally-source-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("a fresh directory");
        dir
    }

    fn rows(r: u32, n: u32) -> Vec<(u32, u32)> {
        (0..n).map(|i| (r * 1_000 + i, 10 * i)).collect()
    }

    #[test]
    fn the_rows_of_each_reference_are_counted_once_and_kept_across_reloads_that_use_them() {
        let dir = temp_dir("rows");
        let mut store = CatalogStore::create(&dir).expect("a store");
        for r in 0..5u32 {
            let mut key = [1; 16];
            key[15] = r as u8;
            store.upsert(key, 1, rows(r, 10 + r)).expect("an upsert");
        }
        // A reference with duplicate rows holds each once.
        store
            .upsert([9; 16], 1, [(5, 5), (5, 5), (6, 5)])
            .expect("an upsert");
        store.save().expect("a save");
        let source = Source::Dir {
            path: dir.clone(),
            sync_from: None,
        };
        let first = load(&source, true, false, 1).expect("a load");
        assert!(!first.rows_counted());
        let counts: Vec<u32> = (0..6).map(|id| first.rows_of(id)).collect();
        assert_eq!(counts, [10, 11, 12, 13, 14, 2]);
        assert!(first.rows_counted());
        assert_eq!(first.rows_of(99), 0, "an id the catalog never had");

        let current = Arc::new(ArcSwap::from_pointee(first));
        let reloader = Reloader {
            source,
            verify: true,
            allow_keyless: false,
            current: current.clone(),
            metrics: Arc::new(Metrics::default()),
            log: Log::off(),
            failed: Mutex::new(None),
            sync_failing: AtomicBool::new(false),
        };
        store.upsert([9; 16], 2, rows(7, 3)).expect("an upsert");
        store.save().expect("a save");
        reloader.check();
        let second = current.load_full();
        assert_eq!(second.version, 2, "reloaded");
        assert!(second.rows_counted(), "counted before it was swapped in");
        assert_eq!(second.rows_of(6), 3);

        // A server nobody asks does not count.
        let untouched = load(&reloader.source, true, false, 3).expect("a load");
        current.store(Arc::new(untouched));
        store.upsert([8; 16], 1, rows(8, 4)).expect("an upsert");
        store.save().expect("a save");
        reloader.check();
        assert!(!current.load().rows_counted());
        let _ = fs::remove_dir_all(&dir);
    }
}
