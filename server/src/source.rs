//! The catalog served, and how a new one takes its place.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use arc_swap::ArcSwap;
use hashtally::{Catalog, Manifest, replica};

use crate::config::Source;
use crate::metrics::Metrics;

/// How long a replaced catalog may stay in use by searches that started on
/// it before its files are pruned regardless.
const RETIRE: Duration = Duration::from_secs(60);

/// A catalog as it was loaded.
#[derive(Debug)]
pub(crate) struct Loaded {
    pub(crate) catalog: Catalog,
    /// The generation of the directory's manifest; `None` for a snapshot.
    pub(crate) generation: Option<u64>,
    /// Loads since the server started, the first being 1.
    pub(crate) version: u64,
    /// When it was loaded.
    pub(crate) at: SystemTime,
    /// The watched file as it was when the load started.
    stamp: Stamp,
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
        Source::Dir { path, .. } => path.join(Manifest::FILE_NAME),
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
pub(crate) fn load(source: &Source, verify: bool, version: u64) -> Result<Loaded, String> {
    let file = watched(source);
    // Taken before the load: a catalog saved while this one loads makes the
    // next check load again rather than miss it.
    let stamp = stamp(&file).map_err(|e| format!("{}: {e}", file.display()))?;
    let (catalog, generation) = match source {
        Source::Dir { path, .. } => {
            let generation = Manifest::read(path)
                .map_err(|e| format!("{}: {e}", file.display()))?
                .generation();
            let catalog = if verify {
                Catalog::map_dir(path)
            } else {
                Catalog::map_dir_trusted(path)
            };
            let catalog = catalog.map_err(|e| format!("{}: {e}", path.display()))?;
            (catalog, Some(generation))
        }
        Source::Snapshot(path) => {
            let catalog = if verify {
                Catalog::map_from(path)
            } else {
                Catalog::map_from_trusted(path)
            };
            (
                catalog.map_err(|e| format!("{}: {e}", path.display()))?,
                None,
            )
        }
    };
    catalog.warm_references();
    Ok(Loaded {
        catalog,
        generation,
        version,
        at: SystemTime::now(),
        stamp,
    })
}

/// The first catalog of a server: synced first when the directory copies
/// another, and an error rather than a wait when there is none.
pub(crate) fn first(source: &Source, verify: bool) -> Result<Loaded, String> {
    sync(source)?;
    load(source, verify, 1)
}

/// Looks at the source for a new catalog and swaps it in.
#[derive(Debug)]
pub(crate) struct Reloader {
    pub(crate) source: Source,
    pub(crate) verify: bool,
    pub(crate) current: Arc<ArcSwap<Loaded>>,
    pub(crate) metrics: Arc<Metrics>,
    /// The watched file as it was at the last load that failed, so that a
    /// broken catalog is not loaded again at every check.
    pub(crate) failed: Mutex<Option<Stamp>>,
}

impl Reloader {
    /// One check: sync, compare, load, swap, and retire the catalog
    /// replaced. Blocks; runs off the async threads.
    pub(crate) fn check(&self) {
        if let Err(e) = sync(&self.source) {
            self.metrics.sync_errors.fetch_add(1, Relaxed);
            eprintln!("hashtally-server: {e}");
        }
        let Ok(now) = stamp(&watched(&self.source)) else {
            return;
        };
        let version = {
            let current = self.current.load();
            if now == current.stamp {
                return;
            }
            current.version + 1
        };
        let mut failed = self.failed.lock().unwrap_or_else(PoisonError::into_inner);
        if *failed == Some(now) {
            return;
        }
        match load(&self.source, self.verify, version) {
            Ok(loaded) => {
                *failed = None;
                drop(failed);
                eprintln!(
                    "hashtally-server: loaded version {version} (generation {}): {} postings, {} references",
                    loaded
                        .generation
                        .map_or_else(|| "-".to_owned(), |g| g.to_string()),
                    loaded.catalog.posting_count(),
                    loaded.catalog.live_count(),
                );
                let old = self.current.swap(Arc::new(loaded));
                self.metrics.reloads.fetch_add(1, Relaxed);
                self.retire(old);
            }
            Err(e) => {
                *failed = Some(now);
                self.metrics.reload_errors.fetch_add(1, Relaxed);
                eprintln!("hashtally-server: keeping version {}: {e}", version - 1);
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
                Ok(n) => eprintln!("hashtally-server: pruned {n} segment files"),
                Err(e) => eprintln!("hashtally-server: prune {}: {e}", path.display()),
            }
        }
    }
}
