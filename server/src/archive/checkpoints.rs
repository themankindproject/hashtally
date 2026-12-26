//! Archived checkpoints: where they are in the archive, how a node uploads
//! one, and how one is read back.
//!
//! A checkpoint is a catalog directory (see [`hashtally::CatalogStore`]): segment
//! and key files that never change once written, and a `MANIFEST` that names
//! them and records the log position the catalog is as of. Archiving one is
//! uploading the files the archive lacks, then the manifest, then a small
//! description that makes the checkpoint exist. The log is the archive's other
//! part, under `log/`; everything here is under `checkpoints/`.
//!
//! # Layout
//!
//! ```text
//! checkpoints/files/<name>.<bytes>.<tail>
//!     a segment or key file, as the node's directory has it. <name> is the
//!     file's name there (`seg-0000002a.afs`, `keys-00000005.afk`), <bytes> its
//!     length in decimal and <tail> the last 32 bytes of it (all of it, for a
//!     shorter file) in hex: the checksums that close the file. Never replaced.
//! checkpoints/manifests/<sha256>
//!     a `MANIFEST`, byte for byte, named by the SHA-256 of its bytes (hex).
//!     Never replaced.
//! checkpoints/points/<index>-<term>.json
//!     the description of a checkpoint: the object that makes it exist. <index>
//!     and <term> are the log position the checkpoint is as of, each as 20
//!     decimal digits, so that listing the prefix gives the checkpoints in log
//!     order. Written once, last.
//! ```
//!
//! A restore lists `checkpoints/points/`, takes the newest description at or
//! before its target, and reads everything else from the keys the description
//! gives ([`Description`]): it never has to know how a file's key is made.
//!
//! # Why files are named by what they hold
//!
//! The nodes of a group hold the same catalog in different files: each merges
//! and flushes on its own, so file number 42 of one node is not file number 42
//! of another, and a node that is replaced starts counting again from the
//! files it was seeded with. A name that held the node and the file number
//! would still be taken twice by two different files in the cases that
//! matter (a node seeded from a peer, a group restored from this archive), and
//! an upload that finds the name taken could not tell whether the object is
//! its file. So the key says what the file is: its name, its length and its
//! closing checksums, the identity the library's own copy ([`hashtally::replica::sync`])
//! uses. An object that is there is the file, and an upload that stops half way
//! and starts again sends what the archive does not have. Nodes that hold a
//! file in common (they were seeded from one checkpoint, and none has merged it
//! away) share its object. Naming costs the last 32 bytes of each file, not a
//! pass over it.
//!
//! # An upload, in order
//!
//! 1. the archive is asked whether the checkpoint is there (its description);
//! 2. every file the manifest names, by a request that asks for the object's
//!    size: the ones that are there are kept, the others are created (with
//!    `put_if_absent`: nothing here is ever replaced), and an object that is
//!    there with another length than its name says is an error;
//! 3. the manifest, created;
//! 4. the files that were kept are asked for again, when the upload took long:
//!    a collector that has just deleted one must not leave a description
//!    naming it;
//! 5. the description, created: a checkpoint is archived once.
//!
//! Every object is whole or absent (see [the archive](super)), so a crash at
//! any point leaves objects that are what they were named for and no
//! description for them, and the next upload sends what is missing. What a
//! crash leaves are objects no description names: the collector's to delete,
//! once they are old enough that no upload in flight can still be about to
//! name them.
//!
//! # Two uploaders at once
//!
//! No lock keeps two nodes from uploading at the same time (a leader change, a
//! node added, a partition: see `checkpoint_archive`), and none is needed.
//! Every object is created and never replaced, and what two uploads share is
//! the same bytes:
//!
//! - a file both nodes have has one key and one content: the second create is
//!   refused (S3 answers 412; `put_if_absent` reports [`Stored::Existing`]) or,
//!   on a server that does not enforce `If-None-Match`, writes the bytes that
//!   are there;
//! - files they do not share have different keys, and manifests are named by
//!   their hash, so two nodes' manifests are two objects;
//! - the description of one position is first writer wins: the second create
//!   is refused, its upload reports [`Outcome::committed`] as false, and what
//!   it sent is unnamed, for the collector. Two uploaders at two positions both
//!   make their checkpoints.
//!
//! A reader that finds a description finds every object it names, as the
//! uploader that wrote it had them all before it wrote it; and the checkpoint
//! it reads is one node's whole, never a mix of two.
//!
//! # Rules for what reads this layout
//!
//! - A checkpoint exists when its description does. Never read a file or a
//!   manifest by guessing its key.
//! - Objects under `files/` and `manifests/` are replaced by nobody, and may be
//!   named by several descriptions.
//! - A `HEAD` that fails carries no body, so only a request that has one (a
//!   listing, a put, a get) names S3's refusal of a clock more than 15
//!   minutes off ([`Error::is_clock_skew`]); the node's loop lists first.
//! - A collector deletes an object only when no description names it and it
//!   has been unnamed for long (hours, not minutes): an upload that finds an
//!   object there keeps it and names it in a description it writes later, and
//!   the object's own age says nothing about how long no description has
//!   named it.

use std::fmt;
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use futures_util::StreamExt;
use hashtally::Manifest;
use ring::digest::{SHA256, digest};
use serde::{Deserialize, Serialize};

use super::files::{TempFile, sync_dir, unique_name};
use super::{Archive, ObjectInfo, Stored};
use crate::checkpoint;

/// Where everything of this module is.
pub const PREFIX: &str = "checkpoints/";
/// Where the files are.
pub const FILES: &str = "checkpoints/files/";
/// Where the manifests are.
pub const MANIFESTS: &str = "checkpoints/manifests/";
/// Where the descriptions are.
pub const POINTS: &str = "checkpoints/points/";

/// The format of a description.
const FORMAT: u32 = 1;

/// The bytes of a file's end that name it: the library's footer is 32.
const TAIL: usize = 32;

/// After an upload that took this long, the files that were kept are asked for
/// again before the description is written.
const RECHECK_AFTER: std::time::Duration = std::time::Duration::from_secs(10);

/// The most files of a checkpoint downloaded at once by default.
pub const FETCH_PARALLEL: usize = 4;

/// A log position: the log id of the last operation a checkpoint holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Position {
    /// The term the operation was appended in.
    pub term: u64,
    /// The node that led that term.
    pub node: u64,
    /// The log position.
    pub index: u64,
}

impl From<crate::wal::LogId> for Position {
    fn from(id: crate::wal::LogId) -> Self {
        Self {
            term: id.term,
            node: id.node,
            index: id.index,
        }
    }
}

/// The key of the description of the checkpoint at `position`.
#[must_use]
pub fn point_key(position: Position) -> String {
    format!("{POINTS}{:020}-{:020}.json", position.index, position.term)
}

/// The log position a description's key names, as `(index, term)`.
fn parse_point_key(key: &str) -> Option<(u64, u64)> {
    let name = key.strip_prefix(POINTS)?.strip_suffix(".json")?;
    let (index, term) = name.split_once('-')?;
    let digits = |s: &str| s.len() == 20 && s.bytes().all(|b| b.is_ascii_digit());
    (digits(index) && digits(term)).then_some(())?;
    Some((index.parse().ok()?, term.parse().ok()?))
}

/// A failed step of archiving or fetching a checkpoint.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The archive failed.
    Archive(super::Error),
    /// A local file or directory failed.
    Io {
        /// What was being done.
        op: &'static str,
        /// The path it was done to.
        path: PathBuf,
        /// The system's error.
        source: io::Error,
    },
    /// The directory is not a checkpoint that can be archived: its manifest does
    /// not read, records no log position, or the files do not agree with it.
    Checkpoint(String),
    /// What the archive holds does not describe a checkpoint that restores: a
    /// description that does not read or is of a format this build does not
    /// know, and objects that are not the sizes or hashes it names.
    Corrupt {
        /// The key of the object at fault.
        key: String,
        /// What is wrong with it.
        why: String,
    },
}

impl Error {
    fn io(op: &'static str, path: &Path, source: io::Error) -> Self {
        Self::Io {
            op,
            path: path.to_owned(),
            source,
        }
    }

    fn corrupt(key: &str, why: impl Into<String>) -> Self {
        Self::Corrupt {
            key: key.to_owned(),
            why: why.into(),
        }
    }

    /// Whether the archive reported an object that is not there.
    #[must_use]
    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::Archive(e) if e.is_not_found())
    }

    /// Whether the archive refused because this machine's clock is too far
    /// from its own (see [`super::Error::is_clock_skew`]).
    #[must_use]
    pub fn is_clock_skew(&self) -> bool {
        matches!(self, Self::Archive(e) if e.is_clock_skew())
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Archive(e) => write!(f, "{e}"),
            Self::Io { op, path, source } => write!(f, "{op} {}: {source}", path.display()),
            Self::Checkpoint(why) => write!(f, "the checkpoint cannot be archived: {why}"),
            Self::Corrupt { key, why } => write!(f, "archived checkpoint object {key:?}: {why}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Archive(e) => Some(e),
            Self::Io { source, .. } => Some(source),
            _ => None,
        }
    }
}

impl From<super::Error> for Error {
    fn from(e: super::Error) -> Self {
        Self::Archive(e)
    }
}

/// A file of the checkpoint: the object, and the name the file has in the
/// catalog directory.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileRef {
    /// The file's name in the directory: what a restore writes it as.
    pub name: String,
    /// The object that holds it.
    pub key: String,
    /// Its length in bytes.
    pub bytes: u64,
}

/// The manifest of the checkpoint: the object, and a hash a download is
/// checked against.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestRef {
    /// The object's key.
    pub key: String,
    /// Its length in bytes.
    pub bytes: u64,
    /// The SHA-256 of its bytes, in hex.
    pub sha256: String,
}

/// What an archived checkpoint is, as the object at [`point_key`] says: enough
/// to choose it, to fetch it, and to check that what was fetched is it.
///
/// `group`, `position` and `membership` are what restore needs to start a node
/// or a group from it (see `hashtally-server seed`); the counts are what
/// [`Description::check`] holds the manifest to; `taken_ms`, `archived_ms` and
/// `node` are for people.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Description {
    /// The format of this description; 1.
    pub format: u32,
    /// The log position the checkpoint is as of.
    pub position: Position,
    /// Whether a node of a group wrote it: it records the group's membership,
    /// which a node that leads its own log does not.
    pub group: bool,
    /// The group's membership as of the position, as the manifest records it
    /// (openraft's stored membership, as JSON); none for a node that leads its
    /// own log.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub membership: Option<serde_json::Value>,
    /// When the node finished the checkpoint, in Unix milliseconds, as far as
    /// it could tell (the time of the directory it uploaded from); 0 when it
    /// could not.
    pub taken_ms: u64,
    /// When this description was written, in Unix milliseconds.
    pub archived_ms: u64,
    /// The node that uploaded it; none for a node that is not in a group.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<u64>,
    /// The manifest's store id, 32 hex digits; none in a manifest of format 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_id: Option<String>,
    /// The manifest's generation.
    pub generation: u64,
    /// Reference ids the catalog has assigned, live or not.
    pub references: u64,
    /// References not removed.
    pub live_references: u64,
    /// Segments of the catalog.
    pub segments: u64,
    /// Postings across all segments.
    pub postings: u64,
    /// The manifest.
    pub manifest: ManifestRef,
    /// The segment and key files, by name.
    pub files: Vec<FileRef>,
}

impl Description {
    /// The bytes of the objects the checkpoint is made of: its files and its
    /// manifest. A description read from an archive says what it likes, so the
    /// sum stops at the largest number rather than wrapping or panicking.
    #[must_use]
    pub fn total_bytes(&self) -> u64 {
        self.files
            .iter()
            .fold(self.manifest.bytes, |all, f| all.saturating_add(f.bytes))
    }

    /// Every key the description names: its files, then its manifest. What a
    /// collector reads from a description.
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.files
            .iter()
            .map(|f| f.key.as_str())
            .chain([self.manifest.key.as_str()])
    }

    /// Read a description from the object `key`'s `bytes`.
    ///
    /// # Errors
    ///
    /// [`Error::Corrupt`] when the bytes are not a description of a format this
    /// build reads, or name something no archive of this layout holds.
    pub fn from_bytes(key: &str, bytes: &[u8]) -> Result<Self, Error> {
        let read: Self = serde_json::from_slice(bytes)
            .map_err(|e| Error::corrupt(key, format!("not a checkpoint description: {e}")))?;
        if read.format != FORMAT {
            return Err(Error::corrupt(
                key,
                format!(
                    "a description of format {}, which this build does not read (it reads {FORMAT})",
                    read.format
                ),
            ));
        }
        if key != point_key(read.position) {
            return Err(Error::corrupt(
                key,
                "describes a position other than the one its key names",
            ));
        }
        let safe = |name: &str| file_kind(name).is_some();
        if let Some(bad) = read.files.iter().find(|f| !safe(&f.name)) {
            return Err(Error::corrupt(
                key,
                format!("names a file {:?} that no catalog directory has", bad.name),
            ));
        }
        Ok(read)
    }

    /// Check that `manifest` is the one this description is of: the position it
    /// records, its store id and generation, its counts, and the files it names.
    ///
    /// # Errors
    ///
    /// [`Error::Corrupt`] naming the first thing that differs.
    pub fn check(&self, manifest: &Manifest) -> Result<(), Error> {
        let key = self.manifest.key.as_str();
        let wrong = |what: &str| -> Result<(), Error> {
            Err(Error::corrupt(
                key,
                format!("the manifest's {what} is not the description's"),
            ))
        };
        let recorded = checkpoint::read(manifest.metadata())
            .map_err(|e| Error::corrupt(key, e))?
            .map(|r| (Position::from(r.position), r.membership.is_some()));
        if recorded != Some((self.position, self.group)) {
            return wrong("log position");
        }
        if manifest.store_id().map(|id| format!("{id:032x}")) != self.store_id {
            return wrong("store id");
        }
        if manifest.generation() != self.generation {
            return wrong("generation");
        }
        if manifest.reference_count() as u64 != self.references {
            return wrong("reference count");
        }
        if manifest.live_count() as u64 != self.live_references {
            return wrong("live reference count");
        }
        if manifest.entries().len() as u64 != self.segments {
            return wrong("segment count");
        }
        if manifest.posting_count() != self.postings {
            return wrong("posting count");
        }
        for entry in manifest.entries() {
            let name = entry.file_name();
            match self.files.iter().find(|f| f.name == name) {
                Some(f) if f.bytes == entry.bytes() => {}
                Some(_) => return wrong(&format!("length of {name}")),
                None => {
                    return wrong(&format!(
                        "segment files: {name} is not among the description's"
                    ));
                }
            }
        }
        Ok(())
    }
}

/// What kind of file of a catalog directory a name is, if it is one.
fn file_kind(name: &str) -> Option<&'static str> {
    let id = |prefix: &str, suffix: &str| {
        let digits = name.strip_prefix(prefix)?.strip_suffix(suffix)?;
        (digits.len() == 8
            && digits
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
        .then_some(())
    };
    if id("seg-", ".afs").is_some() {
        Some("segment")
    } else if id("keys-", ".afk").is_some() {
        Some("keys")
    } else {
        None
    }
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

fn millis(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// What an upload did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outcome {
    /// The log position of the checkpoint.
    pub position: Position,
    /// The key of its description.
    pub key: String,
    /// Whether this upload made the checkpoint exist. `false`: the archive had
    /// it already (it was uploaded before, or another node got there first)
    /// and nothing was sent but, at most, files no description names.
    pub committed: bool,
    /// Files in the checkpoint, and their bytes.
    pub files: usize,
    /// The bytes of those files.
    pub bytes: u64,
    /// Files sent now.
    pub uploaded_files: usize,
    /// The bytes sent now, the manifest's included.
    pub uploaded_bytes: u64,
    /// Files the archive had.
    pub kept_files: usize,
    /// The bytes of those files, which the upload did not send.
    pub kept_bytes: u64,
}

/// A file of the directory being archived.
#[derive(Debug)]
struct Local {
    name: String,
    path: PathBuf,
    bytes: u64,
    key: String,
}

/// The last bytes of `path`, a file of `len` bytes: up to [`TAIL`].
fn tail(path: &Path, len: u64) -> io::Result<Vec<u8>> {
    let mut file = File::open(path)?;
    let n = len.min(TAIL as u64);
    file.seek(SeekFrom::Start(len - n))?;
    let mut out = vec![0; usize::try_from(n).unwrap_or(TAIL)];
    file.read_exact(&mut out)?;
    Ok(out)
}

/// What `dir`, a checkpoint directory, holds: its manifest, the position it
/// records and its files.
struct Scanned {
    manifest: Manifest,
    manifest_bytes: Vec<u8>,
    position: Position,
    membership: Option<serde_json::Value>,
    group: bool,
    files: Vec<Local>,
}

fn scan(dir: &Path) -> Result<Scanned, Error> {
    let manifest_path = dir.join(Manifest::FILE_NAME);
    let manifest_bytes =
        fs::read(&manifest_path).map_err(|e| Error::io("read", &manifest_path, e))?;
    let manifest = Manifest::from_bytes(&manifest_bytes)
        .map_err(|e| Error::Checkpoint(format!("{}: {e}", manifest_path.display())))?;
    let recorded = checkpoint::read(manifest.metadata())
        .map_err(|e| Error::Checkpoint(format!("{}: {e}", manifest_path.display())))?
        .ok_or_else(|| {
            Error::Checkpoint(format!(
                "{} records no log position: no checkpoint wrote it",
                manifest_path.display()
            ))
        })?;
    let (position, group) = (
        Position::from(recorded.position),
        recorded.membership.is_some(),
    );
    let membership = match recorded.membership {
        Some(json) if !json.is_empty() => Some(serde_json::from_slice(json).map_err(|e| {
            Error::Checkpoint(format!("{}: the membership: {e}", manifest_path.display()))
        })?),
        _ => None,
    };
    let mut files = Vec::new();
    for entry in fs::read_dir(dir).map_err(|e| Error::io("list", dir, e))? {
        let entry = entry.map_err(|e| Error::io("list", dir, e))?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            return Err(Error::Checkpoint(format!(
                "{} holds a file whose name is not text",
                dir.display()
            )));
        };
        if name == Manifest::FILE_NAME || name == "LOCK" {
            continue;
        }
        if file_kind(name).is_none() {
            return Err(Error::Checkpoint(format!(
                "{} holds {name:?}, which is no file of a catalog",
                dir.display()
            )));
        }
        let path = entry.path();
        let bytes = entry
            .metadata()
            .map_err(|e| Error::io("stat", &path, e))?
            .len();
        let end = tail(&path, bytes).map_err(|e| Error::io("read", &path, e))?;
        files.push(Local {
            key: format!("{FILES}{name}.{bytes}.{}", hex(&end)),
            name: name.to_owned(),
            path,
            bytes,
        });
    }
    files.sort_by(|a, b| a.name.cmp(&b.name));
    // The segment files are the ones the manifest names, in the lengths it
    // gives: a directory that is not the checkpoint its manifest says is not
    // archived.
    let segments: Vec<&Local> = files
        .iter()
        .filter(|f| file_kind(&f.name) == Some("segment"))
        .collect();
    let named = manifest.entries();
    let agree = segments.len() == named.len()
        && named.iter().all(|e| {
            segments
                .iter()
                .any(|f| f.name == e.file_name() && f.bytes == e.bytes())
        });
    if !agree {
        return Err(Error::Checkpoint(format!(
            "the segment files of {} are not the {} its manifest names, in the lengths it gives",
            dir.display(),
            named.len()
        )));
    }
    Ok(Scanned {
        manifest,
        manifest_bytes,
        position,
        membership,
        group,
        files,
    })
}

/// Uploads checkpoints to an archive. Cheap to hold; it keeps nothing between
/// uploads (the archive is asked what it has every time).
#[derive(Debug)]
pub struct Uploader<A> {
    archive: A,
    node: Option<u64>,
    scratch: PathBuf,
}

impl<A: Archive> Uploader<A> {
    /// An uploader to `archive` for `node` (none for a node that leads its
    /// own log), which writes the description it uploads into `scratch`, a
    /// directory that exists.
    pub fn new(archive: A, node: Option<u64>, scratch: impl Into<PathBuf>) -> Self {
        Self {
            archive,
            node,
            scratch: scratch.into(),
        }
    }

    /// The archive uploaded to.
    pub fn archive(&self) -> &A {
        &self.archive
    }

    /// Archive the checkpoint in `dir`, a catalog directory whose files do not
    /// change while this runs (a pin: see `replica::link`), taken at `taken`
    /// if that is known.
    ///
    /// # Errors
    ///
    /// [`Error::Checkpoint`] for a directory that is not a checkpoint of a node
    /// (no manifest, no recorded position, files that do not agree), and the
    /// archive's and the files' errors. An upload that fails may have sent
    /// some of its objects; the next one sends the rest.
    pub async fn archive_dir(
        &self,
        dir: &Path,
        taken: Option<SystemTime>,
    ) -> Result<Outcome, Error> {
        let owned = dir.to_owned();
        let scanned = blocking_io(move || scan(&owned)).await?;
        let key = point_key(scanned.position);
        let mut outcome = Outcome {
            position: scanned.position,
            key: key.clone(),
            committed: false,
            files: scanned.files.len(),
            bytes: scanned.files.iter().map(|f| f.bytes).sum(),
            uploaded_files: 0,
            uploaded_bytes: 0,
            kept_files: 0,
            kept_bytes: 0,
        };
        if self.archive.head(&key).await?.is_some() {
            return Ok(outcome);
        }

        let started = Instant::now();
        let mut kept = Vec::new();
        for file in &scanned.files {
            if self.ensure(file).await? {
                outcome.uploaded_files += 1;
                outcome.uploaded_bytes += file.bytes;
            } else {
                outcome.kept_files += 1;
                outcome.kept_bytes += file.bytes;
                kept.push(file);
            }
        }
        let manifest_sha = hex(digest(&SHA256, &scanned.manifest_bytes).as_ref());
        let manifest_key = format!("{MANIFESTS}{manifest_sha}");
        let manifest_len = scanned.manifest_bytes.len() as u64;
        let manifest_file = Local {
            name: Manifest::FILE_NAME.to_owned(),
            path: dir.join(Manifest::FILE_NAME),
            bytes: manifest_len,
            key: manifest_key.clone(),
        };
        if self.ensure(&manifest_file).await? {
            outcome.uploaded_bytes += manifest_len;
        }
        if started.elapsed() >= RECHECK_AFTER {
            for file in kept {
                if self.ensure(file).await? {
                    outcome.uploaded_files += 1;
                    outcome.uploaded_bytes += file.bytes;
                    outcome.kept_files -= 1;
                    outcome.kept_bytes -= file.bytes;
                }
            }
        }

        let manifest = &scanned.manifest;
        let description = Description {
            format: FORMAT,
            position: scanned.position,
            group: scanned.group,
            membership: scanned.membership,
            taken_ms: taken.map_or(0, millis),
            archived_ms: millis(SystemTime::now()),
            node: self.node,
            store_id: manifest.store_id().map(|id| format!("{id:032x}")),
            generation: manifest.generation(),
            references: manifest.reference_count() as u64,
            live_references: manifest.live_count() as u64,
            segments: manifest.entries().len() as u64,
            postings: manifest.posting_count(),
            manifest: ManifestRef {
                key: manifest_key,
                bytes: manifest_len,
                sha256: manifest_sha,
            },
            files: scanned
                .files
                .iter()
                .map(|f| FileRef {
                    name: f.name.clone(),
                    key: f.key.clone(),
                    bytes: f.bytes,
                })
                .collect(),
        };
        let json = serde_json::to_vec_pretty(&description)
            .map_err(|e| Error::corrupt(&key, e.to_string()))?;
        // The description is a file for the put to read: removed when this is
        // dropped, whatever the put came to.
        let temp = TempFile::new(
            self.scratch
                .join(format!("description-{}.json", unique_name())),
        );
        let path = temp.path().to_owned();
        let len = json.len() as u64;
        blocking_io(move || fs::write(&path, &json).map_err(|e| Error::io("write", &path, e)))
            .await?;
        outcome.committed = self.archive.put_if_absent(&key, temp.path()).await? == Stored::New;
        if outcome.committed {
            outcome.uploaded_bytes += len;
        }
        Ok(outcome)
    }

    /// Make sure the archive has `file`: ask for the object, and upload it if
    /// there is none. Whether this upload put it there.
    ///
    /// An object is only ever created: the name says what the file is, so an
    /// object that is there is the file, whoever put it, and two nodes that
    /// upload the same file at once leave one object. One of another size
    /// than the file is not a thing that happens to a name made of the file's
    /// length: it is an error, and nothing is written over it.
    async fn ensure(&self, file: &Local) -> Result<bool, Error> {
        match self.archive.head(&file.key).await? {
            Some(ObjectInfo { size, .. }) if size == file.bytes => Ok(false),
            Some(ObjectInfo { size, .. }) => Err(Error::corrupt(
                &file.key,
                format!(
                    "is {size} bytes, where the file it is named for is {}",
                    file.bytes
                ),
            )),
            None => Ok(self.archive.put_if_absent(&file.key, &file.path).await? == Stored::New),
        }
    }
}

/// Run blocking work on the blocking threads, with this module's errors.
async fn blocking_io<T, F>(work: F) -> Result<T, Error>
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

/// A description in the archive: what [`list`] gives.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Point {
    /// The key of the description.
    pub key: String,
    /// The log position it is as of: the index...
    pub index: u64,
    /// ...and the term.
    pub term: u64,
    /// When the description was written, to the archive's clock (S3: to the
    /// second).
    pub modified: SystemTime,
}

/// The descriptions in the archive, in log order (oldest first); with
/// `after` given a key of one, only those after it.
///
/// A key under the prefix that is not a description's of this layout is
/// skipped.
///
/// # Errors
///
/// The archive's.
pub async fn list<A: Archive>(archive: &A, after: Option<&str>) -> Result<Vec<Point>, Error> {
    let objects = archive.list(POINTS, after).await?;
    Ok(objects
        .into_iter()
        .filter_map(|o| {
            let (index, term) = parse_point_key(&o.key)?;
            Some(Point {
                key: o.key,
                index,
                term,
                modified: o.modified,
            })
        })
        .collect())
}

/// Read the description at `key`, using `scratch` (a directory that exists)
/// for the file it is downloaded to.
///
/// # Errors
///
/// The archive's (`is_not_found` when no such description), and
/// [`Error::Corrupt`] for one that does not read.
pub async fn describe<A: Archive>(
    archive: &A,
    key: &str,
    scratch: &Path,
) -> Result<Description, Error> {
    let path = scratch.join(format!(".description-{}.json", unique_name()));
    let temp = TempFile::new(path.clone());
    archive.get(key, temp.path()).await?;
    let (read, name) = (path, key.to_owned());
    blocking_io(move || {
        let bytes = fs::read(&read).map_err(|e| Error::io("read", &read, e))?;
        drop(temp);
        Description::from_bytes(&name, &bytes)
    })
    .await
}

/// What a fetch did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fetched {
    /// Files written, the manifest not counted.
    pub files: usize,
    /// Bytes written, the manifest counted.
    pub bytes: u64,
}

/// Download the checkpoint `description` is of into `dest`, a directory that
/// exists and holds no catalog: its files, `parallel` at a time, then its
/// manifest, last, so that the directory is a catalog only when it holds all
/// of it. Every object is checked against the length the description gives,
/// and the manifest against its hash and against the description (see
/// [`Description::check`]).
///
/// The directory is *not* verified: that is [`hashtally::verify::dir`], which
/// reads every byte, and what restore does next.
///
/// # Errors
///
/// The archive's, the files', and [`Error::Corrupt`] for an object that is not
/// what the description says. A fetch that fails leaves the files it
/// finished and no manifest.
pub async fn fetch<A: Archive>(
    archive: &A,
    description: &Description,
    dest: &Path,
    parallel: usize,
) -> Result<Fetched, Error> {
    let manifest_path = dest.join(Manifest::FILE_NAME);
    if manifest_path.exists() {
        return Err(Error::Checkpoint(format!(
            "{} holds a catalog already",
            dest.display()
        )));
    }
    let results: Vec<Result<u64, Error>> = futures_util::stream::iter(&description.files)
        .map(|file| async move {
            let to = dest.join(&file.name);
            let size = archive.get(&file.key, &to).await?;
            if size == file.bytes {
                Ok(size)
            } else {
                let _ = fs::remove_file(&to);
                Err(Error::corrupt(
                    &file.key,
                    format!("is {size} bytes, the description says {}", file.bytes),
                ))
            }
        })
        .buffer_unordered(parallel.max(1))
        .collect()
        .await;
    let mut bytes = 0;
    for size in results {
        bytes += size?;
    }

    let fetching = dest.join(format!(".MANIFEST-{}.fetch", unique_name()));
    let temp = TempFile::new(fetching.clone());
    let wanted = description.manifest.clone();
    archive.get(&wanted.key, temp.path()).await?;
    let (dir, check, whole) = (dest.to_owned(), description.clone(), temp);
    let manifest_len = blocking_io(move || {
        let held = fs::read(whole.path()).map_err(|e| Error::io("read", whole.path(), e))?;
        if held.len() as u64 != wanted.bytes {
            return Err(Error::corrupt(
                &wanted.key,
                format!(
                    "is {} bytes, the description says {}",
                    held.len(),
                    wanted.bytes
                ),
            ));
        }
        if hex(digest(&SHA256, &held).as_ref()) != wanted.sha256 {
            return Err(Error::corrupt(
                &wanted.key,
                "does not hash to what the description says",
            ));
        }
        let manifest = Manifest::from_bytes(&held)
            .map_err(|e| Error::corrupt(&wanted.key, format!("is not a manifest: {e}")))?;
        check.check(&manifest)?;
        // The files are in place and synced by the archive; the manifest makes
        // them a catalog, so it goes in last and the directory is synced after.
        sync_dir(&dir).map_err(|e| Error::io("sync", &dir, e))?;
        whole
            .publish(&dir.join(Manifest::FILE_NAME))
            .map_err(Error::from)?;
        Ok(held.len() as u64)
    })
    .await?;
    Ok(Fetched {
        files: description.files.len(),
        bytes: bytes + manifest_len,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A description as the archive holds it, with the lengths `file` and
    /// `manifest`.
    fn text(file: &str, manifest: &str) -> String {
        format!(
            r#"{{"format":1,"position":{{"term":3,"node":1,"index":40}},"group":false,
"taken_ms":1765350000000,"archived_ms":1765350060000,"node":1,
"store_id":"e41a3d9069bef36a9affcf49c22d8d36","generation":1,"references":3,
"live_references":3,"segments":1,"postings":60,
"manifest":{{"key":"checkpoints/manifests/abc","bytes":{manifest},"sha256":"{}"}},
"files":[{{"name":"seg-00000000.afs","key":"checkpoints/files/seg-00000000.afs","bytes":{file}}},
{{"name":"seg-00000001.afs","key":"checkpoints/files/seg-00000001.afs","bytes":{file}}}]}}"#,
            "0".repeat(64)
        )
    }

    fn read(file: &str, manifest: &str) -> Description {
        let key = point_key(Position {
            term: 3,
            node: 1,
            index: 40,
        });
        Description::from_bytes(&key, text(file, manifest).as_bytes()).expect("a description")
    }

    #[test]
    fn the_total_of_lengths_that_the_archive_gives_is_the_sum_or_the_largest_number() {
        assert_eq!(read("1000", "24").total_bytes(), 2024);
        // Found by the checkpoint fuzz target: lengths that do not fit
        // together in a `u64` were an overflow, a panic where overflow checks are
        // on and a wrong total where they are not.
        let huge = u64::MAX.to_string();
        assert_eq!(read(&huge, "1").total_bytes(), u64::MAX);
        assert_eq!(read("1", &huge).total_bytes(), u64::MAX);
        assert_eq!(read(&huge, &huge).total_bytes(), u64::MAX);
        let half = (u64::MAX / 2 + 1).to_string();
        assert_eq!(read(&half, "0").total_bytes(), u64::MAX);
    }
}
