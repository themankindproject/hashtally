//! The archive: where the service keeps what must outlive its disks.
//!
//! An [archive](Archive) holds *objects*: whole files under string keys. The
//! log archiver, the archived checkpoints, the collector and restore all go
//! through it, and nothing else. There are two backends, behind the same
//! trait and the same tests:
//!
//! - [`S3Archive`]: a bucket in S3 or in an S3-compatible server;
//! - [`DirArchive`]: a directory, for tests and for adopters
//!   without S3.
//!
//! [`AnyArchive`] is either, chosen when the process starts.
//!
//! # What every backend promises
//!
//! - **Whole or absent.** A reader sees an object entirely as it was put, or
//!   no object. S3 gives that for a PUT and for a completed multipart
//!   upload; the directory writes a temporary file, syncs it, renames it
//!   into place and syncs the directory. A [`put`](Archive::put) that fails or is
//!   dropped half way leaves no object (an unfinished multipart upload stays
//!   in the bucket until a lifecycle rule aborts it, as the spec's does).
//!   [`get`](Archive::get) is the same for the local file it writes.
//! - **Streams.** An object travels between the archive and a file on disk,
//!   never through memory: an upload reads the file in chunks (S3 sends one
//!   larger than a part as a multipart upload), a download writes chunks as
//!   they arrive. Memory use does not depend on the size of an object.
//! - **Listing is by prefix**, as a plain string prefix (`log/00` matches
//!   `log/0042`), in the byte order of the keys, which is S3's order.
//! - **Deleting what is not there succeeds.**
//!
//! # Keys
//!
//! A key is 1 to 512 bytes of ASCII letters, digits and `- _ . = :`, in
//! parts separated by `/`. No part is empty, longer than 255 bytes or begins
//! with a dot (which rules out `.` and `..`, and keeps the directory's own
//! files out of the way). These are the rules of the narrower backend, the
//! directory, applied to both, so that a key that works on one works on the
//! other.
//!
//! The directory maps a key to a file path, so a key cannot also be the
//! start of another key's path: `a` and `a/b` cannot both be objects there.
//! It reports [`Error::Conflict`]; S3 does not check. Lay keys out so
//! that no key is another's parent.
//!
//! # What lives under which prefix
//!
//! - `checkpoints/`: the archived checkpoints, in [`checkpoints`], which also
//!   holds their layout and the code that writes and reads it.
//! - `log/`: the shipped log, in [`log`].
//! - `collector/`: what the collector leaves for itself: one small object that
//!   it writes to read the archive's clock (see [`collect`]). What the collector
//!   keeps and deletes is [`retention`].
//!
//! # Pacing
//!
//! An archive that sends the files of a running node's checkpoints must not
//! take the node's network and disk away from its searches: both backends take
//! a rate in bytes a second for their uploads ([`DirArchive::with_upload_rate`],
//! [`S3Config::upload_rate`]) that holds for every upload of the archive
//! handle together. The log's archiver, which must keep up with the writes,
//! uses a handle without one.

#[cfg(unix)]
pub mod checkpoints;
#[cfg(unix)]
pub mod collect;
mod dir;
mod files;
#[cfg(unix)]
pub mod log;
#[cfg(test)]
pub(crate) mod mem;
mod pace;
pub mod retention;
mod s3;

use std::fmt;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

pub use dir::DirArchive;
pub(crate) use pace::Pace;
pub use s3::{Credentials, S3Archive, S3Config};
// The HTTPS client of the S3 backend, for the other thing the node sends over
// HTTPS (see `crate::sentry`).
pub(crate) use s3::http::{Client as HttpClient, ReqBody, client as https_client};

/// The longest key, in bytes. S3 allows 1,024; the rest is for the
/// configured key prefix.
const MAX_KEY: usize = 512;
/// The longest part of a key: a file name's limit on most file systems.
const MAX_PART: usize = 255;

/// What an archive knows about an object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectInfo {
    /// The key, as it was put.
    pub key: String,
    /// The object's size in bytes.
    pub size: u64,
    /// When the object was last written: S3's last-modified time (to the
    /// second) or the file's. A collector that must not delete an upload in
    /// flight uses it as the object's age.
    pub modified: SystemTime,
}

/// What [`Archive::put_if_absent`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stored {
    /// There was no object under the key and now there is: the caller's.
    New,
    /// An object was already there and was left as it was.
    Existing,
}

/// A failed archive operation.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The key, or a prefix, breaks the rules in the [module docs](self).
    InvalidKey {
        /// What the caller passed.
        key: String,
        /// The rule it breaks.
        reason: &'static str,
    },
    /// No object has the key.
    NotFound {
        /// The key asked for.
        key: String,
    },
    /// The directory archive cannot store the key beside the objects it
    /// has: one is already a part of its path, or it is a part of theirs.
    Conflict {
        /// The key put.
        key: String,
    },
    /// A local file or directory failed: the file put or fetched, or the
    /// directory archive's own.
    Io {
        /// What was being done.
        op: &'static str,
        /// The path it was done to.
        path: PathBuf,
        /// The system's error.
        source: io::Error,
    },
    /// S3 refused a request, or could not be reached, after its retries.
    Remote {
        /// The operation: `put`, `get`, `list`, and so on.
        op: &'static str,
        /// The HTTP status, when there was an answer.
        status: Option<u16>,
        /// S3's error code (`AccessDenied`, `SlowDown`), or a word of ours.
        code: String,
        /// S3's message, or what went wrong on the way.
        message: String,
    },
    /// No credentials could be found: none given, and the chain (the
    /// environment, the shared credentials file, instance metadata) had none.
    Credentials(String),
    /// A backend was set up with something it cannot use.
    Config(String),
}

impl Error {
    /// Whether the error says that the object is not there.
    #[must_use]
    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::NotFound { .. })
    }

    /// Whether S3 refused a request because this machine's clock is more than
    /// 15 minutes from its own (`RequestTimeTooSkewed`): requests are signed
    /// with the time, and nothing but the clock will fix this.
    #[must_use]
    pub fn is_clock_skew(&self) -> bool {
        matches!(self, Self::Remote { code, .. } if code == "RequestTimeTooSkewed")
    }

    pub(crate) fn invalid(key: &str, reason: &'static str) -> Self {
        Self::InvalidKey {
            key: key.to_owned(),
            reason,
        }
    }

    pub(crate) fn io(op: &'static str, path: &Path, source: io::Error) -> Self {
        Self::Io {
            op,
            path: path.to_owned(),
            source,
        }
    }

    pub(crate) fn remote(
        op: &'static str,
        status: Option<u16>,
        code: &str,
        message: impl Into<String>,
    ) -> Self {
        Self::Remote {
            op,
            status,
            code: code.to_owned(),
            message: message.into(),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidKey { key, reason } => write!(f, "invalid archive key {key:?}: {reason}"),
            Self::NotFound { key } => write!(f, "no object {key:?} in the archive"),
            Self::Conflict { key } => {
                write!(f, "key {key:?} conflicts with the path of another object")
            }
            Self::Io { op, path, source } => write!(f, "{op} {}: {source}", path.display()),
            Self::Remote {
                op,
                status,
                code,
                message,
            } => {
                write!(f, "s3 {op}")?;
                if let Some(status) = status {
                    write!(f, " {status}")?;
                }
                write!(f, " {code}")?;
                if !message.is_empty() {
                    write!(f, ": {message}")?;
                }
                Ok(())
            }
            Self::Credentials(why) => write!(f, "no s3 credentials: {why}"),
            Self::Config(why) => write!(f, "invalid archive configuration: {why}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            _ => None,
        }
    }
}

/// A store of objects: whole files under string keys.
///
/// The methods take a key and a local path rather than bytes, because the
/// objects are segment files of up to several GB: see the [module
/// docs](self) for what every implementation promises, and the rules for keys.
/// The futures are `Send`, so that a task can own them.
pub trait Archive: Send + Sync {
    /// Store the file at `path` under `key`, replacing any object there.
    ///
    /// The file must not change while this runs; it is read once and its
    /// length is taken at the start. Putting the same key again is how a
    /// caller retries or repeats an upload: an object that is written twice
    /// is whole either way.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidKey`], [`Error::Io`] when the file cannot be read, and the
    /// backend's own: [`Error::Remote`] or [`Error::Credentials`] for S3,
    /// [`Error::Conflict`] for the directory.
    fn put(&self, key: &str, path: &Path) -> impl Future<Output = Result<(), Error>> + Send;

    /// Store the file under `key` only if no object has it; otherwise leave
    /// the object alone.
    ///
    /// The check and the write are one atomic step in the archive, so of two
    /// callers racing for a key exactly one gets [`Stored::New`]. That is what
    /// a position, a manifest or anything else that must have one writer
    /// needs, and a list followed by a put cannot give it. S3 gets it from a
    /// conditional write (`If-None-Match: *`, which AWS enforces and a
    /// server that predates it ignores); the directory from a hard link.
    ///
    /// For a large object the bytes are sent before S3 can say that the
    /// object exists, so check with [`head`](Archive::head) first when the object
    /// is probably there.
    ///
    /// # Errors
    ///
    /// As [`put`](Archive::put).
    fn put_if_absent(
        &self,
        key: &str,
        path: &Path,
    ) -> impl Future<Output = Result<Stored, Error>> + Send;

    /// Write the object under `key` to the file at `path`, replacing the file
    /// whole or not at all, and return the object's size in bytes.
    ///
    /// The bytes go to a temporary file beside `path`, are synced, and renamed
    /// into place; the directory of `path` must exist.
    ///
    /// # Errors
    ///
    /// [`Error::NotFound`] when there is no such object; otherwise as
    /// [`put`](Archive::put), with [`Error::Io`] for the local file.
    fn get(&self, key: &str, path: &Path) -> impl Future<Output = Result<u64, Error>> + Send;

    /// What the archive knows about the object under `key`, or `None` when
    /// there is none. This is the existence check, and the cheap way to tell
    /// whether an upload is needed: one small request, whatever the size.
    ///
    /// On S3 a missing key reads as forbidden to a caller without the
    /// `s3:ListBucket` permission, and that is an error here, not `None`.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidKey`] or the backend's own.
    fn head(&self, key: &str) -> impl Future<Output = Result<Option<ObjectInfo>, Error>> + Send;

    /// Every object whose key starts with `prefix` (the empty prefix lists
    /// all), in key order, and with `start_after` given, only those whose key
    /// sorts after it.
    ///
    /// `start_after` is how a caller resumes: the log after the position a
    /// checkpoint holds, without reading what lies before. The result is
    /// collected in memory, about a hundred bytes an object.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidKey`] for a prefix or `start_after` that no key could
    /// contain, or the backend's own.
    fn list(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> impl Future<Output = Result<Vec<ObjectInfo>, Error>> + Send;

    /// Remove the object under `key`. Removing one that is not there is not
    /// an error.
    ///
    /// On a bucket with versioning (the spec's has it) the object is replaced
    /// by a delete marker: it is gone to every operation here, and the
    /// bucket's lifecycle rules decide when its versions are freed.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidKey`] or the backend's own.
    fn delete(&self, key: &str) -> impl Future<Output = Result<(), Error>> + Send;
}

/// Either backend, chosen when the process starts.
#[derive(Clone, Debug)]
pub enum AnyArchive {
    /// A directory.
    Dir(DirArchive),
    /// An S3 bucket.
    S3(S3Archive),
}

impl From<DirArchive> for AnyArchive {
    fn from(archive: DirArchive) -> Self {
        Self::Dir(archive)
    }
}

impl From<S3Archive> for AnyArchive {
    fn from(archive: S3Archive) -> Self {
        Self::S3(archive)
    }
}

impl Archive for AnyArchive {
    async fn put(&self, key: &str, path: &Path) -> Result<(), Error> {
        match self {
            Self::Dir(a) => a.put(key, path).await,
            Self::S3(a) => a.put(key, path).await,
        }
    }

    async fn put_if_absent(&self, key: &str, path: &Path) -> Result<Stored, Error> {
        match self {
            Self::Dir(a) => a.put_if_absent(key, path).await,
            Self::S3(a) => a.put_if_absent(key, path).await,
        }
    }

    async fn get(&self, key: &str, path: &Path) -> Result<u64, Error> {
        match self {
            Self::Dir(a) => a.get(key, path).await,
            Self::S3(a) => a.get(key, path).await,
        }
    }

    async fn head(&self, key: &str) -> Result<Option<ObjectInfo>, Error> {
        match self {
            Self::Dir(a) => a.head(key).await,
            Self::S3(a) => a.head(key).await,
        }
    }

    async fn list(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ObjectInfo>, Error> {
        match self {
            Self::Dir(a) => a.list(prefix, start_after).await,
            Self::S3(a) => a.list(prefix, start_after).await,
        }
    }

    async fn delete(&self, key: &str) -> Result<(), Error> {
        match self {
            Self::Dir(a) => a.delete(key).await,
            Self::S3(a) => a.delete(key).await,
        }
    }
}

/// The bytes a key or prefix may hold.
fn key_byte_ok(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'=' | b':' | b'/')
}

/// Check the length, the bytes and the parts of a key or prefix. A prefix
/// may end in a part that is empty (after a slash) or cut short.
fn check_name(name: &str, prefix: bool) -> Result<(), Error> {
    if name.len() > MAX_KEY {
        return Err(Error::invalid(name, "longer than 512 bytes"));
    }
    if !name.bytes().all(key_byte_ok) {
        return Err(Error::invalid(
            name,
            "holds a byte outside ASCII letters, digits and - _ . = : /",
        ));
    }
    let mut parts = name.split('/').peekable();
    while let Some(part) = parts.next() {
        let last = parts.peek().is_none();
        if part.is_empty() && !(prefix && last) {
            return Err(Error::invalid(name, "has an empty part"));
        }
        if part.starts_with('.') {
            return Err(Error::invalid(name, "has a part that starts with a dot"));
        }
        if part.len() > MAX_PART {
            return Err(Error::invalid(name, "has a part longer than 255 bytes"));
        }
    }
    Ok(())
}

/// Check a key.
pub(crate) fn check_key(key: &str) -> Result<(), Error> {
    check_name(key, false)
}

/// Check a prefix, or a `start_after`: a string that some key may start with.
pub(crate) fn check_prefix(prefix: &str) -> Result<(), Error> {
    check_name(prefix, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_follow_the_rules() {
        for key in [
            "a",
            "log/0000000000000042.seg",
            "checkpoints/2026-12-12T16:15:00Z/MANIFEST",
            "a-b_c.d=e:f/g",
            &"k".repeat(255),
            &format!("{}/{}", "a".repeat(255), "b".repeat(255)),
        ] {
            assert!(check_key(key).is_ok(), "{key:?} should be a key");
        }
        for key in [
            "",
            "/a",
            "a/",
            "a//b",
            ".",
            "..",
            "a/../b",
            ".hidden",
            "a/.hidden",
            "a b",
            "a\\b",
            "caf\u{e9}",
            "a\0b",
            "a?b",
            &"k".repeat(256),
            &format!("{}/{}/c", "a".repeat(255), "b".repeat(255)),
        ] {
            assert!(check_key(key).is_err(), "{key:?} should not be a key");
        }
    }

    #[test]
    fn prefixes_may_stop_anywhere() {
        for prefix in ["", "log/", "log/00", "a/b/", "a"] {
            assert!(check_prefix(prefix).is_ok(), "{prefix:?}");
        }
        for prefix in ["/", "/a", "a//", "a//b", "../", "a/.", "a b"] {
            assert!(check_prefix(prefix).is_err(), "{prefix:?}");
        }
    }

    #[test]
    fn errors_read_as_one_line() {
        let e = Error::invalid("a b", "holds a byte outside the set");
        assert_eq!(
            e.to_string(),
            "invalid archive key \"a b\": holds a byte outside the set"
        );
        let e = Error::remote("put", Some(503), "SlowDown", "reduce your request rate");
        assert_eq!(
            e.to_string(),
            "s3 put 503 SlowDown: reduce your request rate"
        );
        let e = Error::remote("get", None, "Connection", "");
        assert_eq!(e.to_string(), "s3 get Connection");
        assert!(Error::NotFound { key: "k".into() }.is_not_found());
        assert!(!e.is_not_found());
    }
}
