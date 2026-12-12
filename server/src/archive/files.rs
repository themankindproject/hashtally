//! The file-system steps the backends share: temporary files, syncs, and
//! the rename that publishes a file whole.

use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{SystemTime, UNIX_EPOCH};

use super::Error;

/// A name no other temporary file has had: the process, a counter, the clock.
pub(super) fn unique_name() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!(
        "{}-{}-{nanos:x}",
        std::process::id(),
        NEXT.fetch_add(1, Relaxed)
    )
}

/// The path of the temporary file a download to `dest` is written to: beside
/// it, so that the rename stays inside one file system.
pub(super) fn part_path(dest: &Path) -> PathBuf {
    let name = dest.file_name().unwrap_or_default().to_string_lossy();
    dest.with_file_name(format!(".{name}.{}.part", unique_name()))
}

/// Flush a directory's entries to disk, so that a file created, renamed or
/// removed in it survives a power cut. A no-op where a directory cannot be
/// opened.
pub(super) fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(dir)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

/// A file that is removed when this is dropped, unless it was renamed away
/// first: a failed or abandoned write leaves nothing behind.
#[derive(Debug)]
pub(super) struct TempFile {
    path: PathBuf,
}

impl TempFile {
    pub(super) fn new(path: PathBuf) -> Self {
        Self { path }
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    /// Rename the file, whose bytes are already synced, to `dest` and sync
    /// `dest`'s directory. A reader sees the old file or the new, never a
    /// part of either.
    pub(super) fn publish(self, dest: &Path) -> Result<(), Error> {
        fs::rename(&self.path, dest).map_err(|e| Error::io("rename", dest, e))?;
        if let Some(dir) = dest.parent() {
            sync_dir(dir).map_err(|e| Error::io("sync", dir, e))?;
        }
        Ok(())
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        // Gone already after a rename; a failure here leaves a stray file
        // that the next `DirArchive::open` sweeps if it is in the archive.
        let _ = fs::remove_file(&self.path);
    }
}

/// Run blocking file work on the runtime's blocking threads. A panic in it
/// is the caller's panic.
pub(super) async fn blocking<T, F>(work: F) -> Result<T, Error>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, Error> + Send + 'static,
{
    match tokio::task::spawn_blocking(work).await {
        Ok(done) => done,
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        Err(_) => Err(Error::io(
            "run",
            Path::new(""),
            io::Error::new(io::ErrorKind::Interrupted, "the runtime is shutting down"),
        )),
    }
}
