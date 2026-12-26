//! The directory backend: a key is a path under a root directory.

use std::fs::{self, File};
use std::io::{self, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::files::{TempFile, blocking, part_path, sync_dir, unique_name};
use super::{Archive, Error, ObjectInfo, Pace, Stored, check_key, check_prefix};

/// Where the archive writes a file before it renames it into place: under
/// the root, so that both are in one file system. No key can name it, since
/// no part of a key begins with a dot.
const TMP: &str = ".tmp";

/// A temporary file untouched for this long is left over from a crash.
const STALE: Duration = Duration::from_hours(24);

/// The bytes of a paced upload read and written at a time.
const CHUNK: usize = 256 * 1024;

/// An archive in a directory. A key is a path under the root, a part for
/// each `/`, so the objects can be read with ordinary tools.
///
/// A write is a temporary file, synced, renamed into place, with the
/// directory synced after: after a crash an object is whole or absent. The
/// copying is the kernel's (`copy_file_range` where there is one), not
/// memory's. One process should own a directory; a second can read it.
#[derive(Clone, Debug)]
pub struct DirArchive {
    root: PathBuf,
    /// The rate uploads are held to, shared by the clones of the handle.
    pace: Option<Arc<Pace>>,
}

/// Whether a write may replace an object.
#[derive(Clone, Copy)]
enum Mode {
    Replace,
    IfAbsent,
}

impl DirArchive {
    /// Open the archive in `root`, creating the directory if it is not
    /// there, and sweep away what a crash left in its temporary directory.
    ///
    /// # Errors
    ///
    /// [`Error::Io`] when the directory cannot be made.
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, Error> {
        let root = root.into();
        let tmp = root.join(TMP);
        fs::create_dir_all(&tmp).map_err(|e| Error::io("create", &tmp, e))?;
        sweep(&tmp);
        Ok(Self { root, pace: None })
    }

    /// The same archive with its uploads held to `bytes_per_second`, all of
    /// the handle's and its clones' together (the files are then copied in
    /// chunks, not by the kernel); zero for no limit. Downloads are not held.
    #[must_use]
    pub fn with_upload_rate(mut self, bytes_per_second: u64) -> Self {
        self.pace = Pace::new(bytes_per_second).map(Arc::new);
        self
    }

    /// The directory the objects are under.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    fn store(&self, key: &str, src: &Path, mode: Mode) -> Result<Stored, Error> {
        let tmp = TempFile::new(self.root.join(TMP).join(unique_name()));
        let mut from = File::open(src).map_err(|e| Error::io("open", src, e))?;
        let mut to = File::create(tmp.path()).map_err(|e| Error::io("create", tmp.path(), e))?;
        copy(&mut from, &mut to, self.pace.as_deref()).map_err(|e| Error::io("copy", src, e))?;
        to.sync_all()
            .map_err(|e| Error::io("sync", tmp.path(), e))?;
        drop(to);

        let dest = self.root.join(key);
        self.make_parents(key, &dest)?;
        let stored = match mode {
            Mode::Replace => {
                fs::rename(tmp.path(), &dest).map_err(|e| publish_error(key, &dest, e))?;
                Stored::New
            }
            // A hard link fails when the name is taken, and takes it
            // otherwise, in one step: a rename would replace.
            Mode::IfAbsent => match fs::hard_link(tmp.path(), &dest) {
                Ok(()) => Stored::New,
                Err(e) if e.kind() == ErrorKind::AlreadyExists && dest.is_file() => {
                    Stored::Existing
                }
                Err(e) => return Err(publish_error(key, &dest, e)),
            },
        };
        if stored == Stored::New
            && let Some(dir) = dest.parent()
        {
            sync_dir(dir).map_err(|e| Error::io("sync", dir, e))?;
        }
        Ok(stored)
    }

    /// Create the directories above `dest` that are missing, syncing each
    /// new entry into its parent.
    fn make_parents(&self, key: &str, dest: &Path) -> Result<(), Error> {
        if dest.parent().is_some_and(Path::is_dir) {
            return Ok(());
        }
        let mut dir = self.root.clone();
        let parts: Vec<&str> = key.split('/').collect();
        for part in &parts[..parts.len() - 1] {
            dir.push(part);
            match fs::create_dir(&dir) {
                Ok(()) => {
                    let parent = dir.parent().unwrap_or(&self.root);
                    sync_dir(parent).map_err(|e| Error::io("sync", parent, e))?;
                }
                // Made by another writer, or an object is in the way.
                Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                    if !dir.is_dir() {
                        return Err(Error::Conflict {
                            key: key.to_owned(),
                        });
                    }
                }
                Err(e) if e.kind() == ErrorKind::NotADirectory => {
                    return Err(Error::Conflict {
                        key: key.to_owned(),
                    });
                }
                Err(e) => return Err(Error::io("create", &dir, e)),
            }
        }
        Ok(())
    }

    fn fetch(&self, key: &str, dest: &Path) -> Result<u64, Error> {
        let src = self.root.join(key);
        let mut from = match File::open(&src) {
            Ok(file) => file,
            Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
                return Err(Error::NotFound {
                    key: key.to_owned(),
                });
            }
            Err(e) => return Err(Error::io("open", &src, e)),
        };
        let is_file = from
            .metadata()
            .map_err(|e| Error::io("stat", &src, e))?
            .is_file();
        if !is_file {
            // A directory is a prefix of other keys, not an object.
            return Err(Error::NotFound {
                key: key.to_owned(),
            });
        }
        let tmp = TempFile::new(part_path(dest));
        let mut to = File::create(tmp.path()).map_err(|e| Error::io("create", tmp.path(), e))?;
        let size = io::copy(&mut from, &mut to).map_err(|e| Error::io("copy", &src, e))?;
        to.sync_all()
            .map_err(|e| Error::io("sync", tmp.path(), e))?;
        drop(to);
        tmp.publish(dest)?;
        Ok(size)
    }

    fn stat(&self, key: &str) -> Result<Option<ObjectInfo>, Error> {
        let path = self.root.join(key);
        match fs::metadata(&path) {
            Ok(meta) if meta.is_file() => Ok(Some(info(key.to_owned(), &meta))),
            Ok(_) => Ok(None),
            Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
                Ok(None)
            }
            Err(e) => Err(Error::io("stat", &path, e)),
        }
    }

    fn remove(&self, key: &str) -> Result<(), Error> {
        let path = self.root.join(key);
        match fs::remove_file(&path) {
            Ok(()) => {}
            // Not an object: absent, or a directory of other keys. Removing
            // a directory as a file fails with `IsADirectory` on Linux, and
            // with `PermissionDenied` on macOS and Windows.
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::NotFound | ErrorKind::NotADirectory | ErrorKind::IsADirectory
                ) || (e.kind() == ErrorKind::PermissionDenied && is_dir(&path)) =>
            {
                return Ok(());
            }
            Err(e) => return Err(Error::io("remove", &path, e)),
        }
        // A directory emptied by this is left in place: a writer that has
        // just made it would otherwise find it gone.
        if let Some(dir) = path.parent() {
            sync_dir(dir).map_err(|e| Error::io("sync", dir, e))?;
        }
        Ok(())
    }

    fn scan(&self, prefix: &str, after: Option<&str>) -> Result<Vec<ObjectInfo>, Error> {
        // Start in the deepest directory the prefix names: `a/b/c` lists
        // inside `a/b`, `a/b/` inside `a/b` as well.
        let dir_key = prefix.rfind('/').map_or("", |i| &prefix[..=i]);
        let start = if dir_key.is_empty() {
            self.root.clone()
        } else {
            self.root.join(&dir_key[..dir_key.len() - 1])
        };
        let mut found = Vec::new();
        walk(&start, dir_key, prefix, after, &mut found)?;
        found.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        Ok(found)
    }
}

/// Copy `from` to `to`: by the kernel, or in chunks that wait their turn at
/// `pace`.
fn copy(from: &mut File, to: &mut File, pace: Option<&Pace>) -> io::Result<u64> {
    let Some(pace) = pace else {
        return io::copy(from, to);
    };
    let mut buffer = vec![0; CHUNK];
    let mut copied = 0;
    loop {
        let n = match from.read(&mut buffer) {
            Ok(0) => return Ok(copied),
            Ok(n) => n,
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        std::thread::sleep(pace.take(n as u64));
        to.write_all(&buffer[..n])?;
        copied += n as u64;
    }
}

/// Collect the objects under `dir` (whose key is `dir_key`, with its
/// slash) that match `prefix` and sort after `after`.
fn walk(
    dir: &Path,
    dir_key: &str,
    prefix: &str,
    after: Option<&str>,
    found: &mut Vec<ObjectInfo>,
) -> Result<(), Error> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            return Ok(());
        }
        Err(e) => return Err(Error::io("list", dir, e)),
    };
    for entry in entries {
        let entry = entry.map_err(|e| Error::io("list", dir, e))?;
        // Not an object of ours: the temporary directory, a stray file
        // with a name no key has.
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if check_key(&name).is_err() {
            continue;
        }
        let key = format!("{dir_key}{name}");
        let Ok(kind) = entry.file_type() else {
            continue; // removed since it was listed
        };
        if kind.is_dir() {
            let below = format!("{key}/");
            // Every key below starts with `below`: skip the directory when
            // none can match the prefix, or all sort at or before `after`.
            let reaches = below.starts_with(prefix) || prefix.starts_with(&below);
            let past = after.is_some_and(|a| a >= below.as_str() && !a.starts_with(&below));
            if reaches && !past {
                walk(&entry.path(), &below, prefix, after, found)?;
            }
        } else if kind.is_file()
            && key.starts_with(prefix)
            && after.is_none_or(|a| key.as_str() > a)
            && let Ok(meta) = entry.metadata()
        {
            found.push(info(key, &meta));
        }
    }
    Ok(())
}

/// Whether `path` is a directory itself, not a link to one.
fn is_dir(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|meta| meta.is_dir())
}

fn info(key: String, meta: &fs::Metadata) -> ObjectInfo {
    ObjectInfo {
        key,
        size: meta.len(),
        modified: meta.modified().unwrap_or(UNIX_EPOCH),
    }
}

/// What a rename or link onto `dest` failing says about the key.
fn publish_error(key: &str, dest: &Path, e: io::Error) -> Error {
    match e.kind() {
        ErrorKind::IsADirectory
        | ErrorKind::DirectoryNotEmpty
        | ErrorKind::NotADirectory
        | ErrorKind::AlreadyExists => Error::Conflict {
            key: key.to_owned(),
        },
        _ => Error::io("rename", dest, e),
    }
}

/// Remove the temporary files a crash left: those not written to for a day.
fn sweep(tmp: &Path) {
    let Ok(entries) = fs::read_dir(tmp) else {
        return;
    };
    let now = SystemTime::now();
    for entry in entries.flatten() {
        let old = entry
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| now.duration_since(t).ok())
            .is_some_and(|age| age >= STALE);
        if old {
            let _ = fs::remove_file(entry.path());
        }
    }
}

impl Archive for DirArchive {
    async fn put(&self, key: &str, path: &Path) -> Result<(), Error> {
        check_key(key)?;
        let (this, key, path) = (self.clone(), key.to_owned(), path.to_owned());
        blocking(move || this.store(&key, &path, Mode::Replace).map(|_| ())).await
    }

    async fn put_if_absent(&self, key: &str, path: &Path) -> Result<Stored, Error> {
        check_key(key)?;
        let (this, key, path) = (self.clone(), key.to_owned(), path.to_owned());
        blocking(move || this.store(&key, &path, Mode::IfAbsent)).await
    }

    async fn get(&self, key: &str, path: &Path) -> Result<u64, Error> {
        check_key(key)?;
        let (this, key, path) = (self.clone(), key.to_owned(), path.to_owned());
        blocking(move || this.fetch(&key, &path)).await
    }

    async fn head(&self, key: &str) -> Result<Option<ObjectInfo>, Error> {
        check_key(key)?;
        let (this, key) = (self.clone(), key.to_owned());
        blocking(move || this.stat(&key)).await
    }

    async fn list(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ObjectInfo>, Error> {
        check_prefix(prefix)?;
        if let Some(after) = start_after {
            check_prefix(after)?;
        }
        let (this, prefix, after) = (
            self.clone(),
            prefix.to_owned(),
            start_after.map(str::to_owned),
        );
        blocking(move || this.scan(&prefix, after.as_deref())).await
    }

    async fn delete(&self, key: &str) -> Result<(), Error> {
        check_key(key)?;
        let (this, key) = (self.clone(), key.to_owned());
        blocking(move || this.remove(&key)).await
    }
}
