//! The compact command: the segments of a single node's store merged into one,
//! offline.
//!
//! A catalog holds, on the heap, the keys and the directory of every segment:
//! about 24 bytes per distinct hash of each. A catalog loaded in bulk has
//! several segments that hold largely the same hashes, and pays for them once
//! each, in the node and again in a restore of its checkpoint. One segment
//! pays once. The node never asks for this merge itself: it rewrites the whole
//! catalog.
//!
//! The store is locked while it is open, so a node that runs over it is
//! refused, and this refuses to make a store where there is none. Every
//! checksum is checked on the way in (a merge of a damaged segment would write
//! the damage into a file that checks out), and the directory is verified once
//! more when it has been saved. A save replaces the manifest last: a run that
//! fails or is killed leaves the catalog as it was.
//!
//! What the manifest records beside the segments, the log position among it, is
//! kept, so the node starts where it stopped. Reference ids and keys do not
//! change; the postings of removed references are dropped.

use std::fmt;
use std::path::PathBuf;
use std::time::Instant;

use hashtally::{CatalogStore, Manifest, StorageError, verify};

use crate::log::{Log, Value};

/// What `compact --help` prints.
pub const USAGE: &str = "\
hashtally-server compact: merge the segments of a single node's store into one

usage: hashtally-server compact --dir DIR

  --dir DIR    the node's store (its --dir, or 'store' in its configuration file)

Stop the node first: the store is locked while it runs, and this refuses it. The new segment
is written beside the old ones, so the volume needs free space for about one more catalog.
Run it once after a bulk load. A node of a group is not supported.

It prints lines of JSON: compact_started and compacted, with the segments, the postings and
the heap the segments hold, before and after. Exit code 2 for a command line it cannot read,
1 for a store it did not compact.
";

/// What to compact.
#[derive(Debug)]
pub struct Config {
    /// The store's directory.
    pub dir: PathBuf,
    /// Where the two lines go.
    pub log: Log,
}

impl Config {
    /// Read the command line, without the program name and `compact`.
    /// `Ok(None)` asks for the usage text.
    ///
    /// # Errors
    ///
    /// A message for a flag not understood, or no directory.
    pub fn from_args(args: impl IntoIterator<Item = String>) -> Result<Option<Self>, String> {
        let mut dir = None;
        let mut args = args.into_iter();
        while let Some(flag) = args.next() {
            match flag.as_str() {
                "-h" | "--help" => return Ok(None),
                "--dir" => {
                    dir = Some(args.next().ok_or("--dir needs a value")?);
                }
                other => return Err(format!("unknown option {other:?}")),
            }
        }
        let dir = dir.ok_or("compact needs --dir DIR")?;
        Ok(Some(Self {
            dir: dir.into(),
            log: Log::stdout(),
        }))
    }
}

/// Why a store was not compacted.
#[derive(Debug)]
pub enum Error {
    /// The directory holds no single node's catalog.
    NoStore(String),
    /// The store could not be opened, merged or saved.
    Store(StorageError),
    /// What was saved does not verify.
    Damaged(Vec<String>),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoStore(why) => f.write_str(why),
            Self::Store(e) => write!(f, "{e}"),
            Self::Damaged(faults) => write!(f, "the saved catalog does not verify: {faults:?}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Store(e) => Some(e),
            Self::NoStore(_) | Self::Damaged(_) => None,
        }
    }
}

impl From<StorageError> for Error {
    fn from(e: StorageError) -> Self {
        Self::Store(e)
    }
}

/// The segments, postings and segment heap of a store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Shape {
    /// Segments of the catalog.
    pub segments: usize,
    /// Postings, those of removed references among them.
    pub postings: usize,
    /// Heap the segments, the write buffer and the liveness table hold.
    pub heap_bytes: usize,
}

fn shape(store: &CatalogStore) -> Shape {
    let catalog = store.catalog();
    Shape {
        segments: catalog.segment_count(),
        postings: catalog.posting_count(),
        heap_bytes: catalog.heap_bytes(),
    }
}

/// Merge the segments of the store in `config.dir` into one and save it.
/// Returns its shape before and after.
///
/// # Errors
///
/// See [`Error`].
pub fn run(config: &Config) -> Result<(Shape, Shape), Error> {
    let dir = &config.dir;
    let shown = dir.display();
    if dir.join("LIVE").exists() {
        return Err(Error::NoStore(format!(
            "{shown} is the store of a node of a group, which compact does not support"
        )));
    }
    // Opening would make an empty store of a wrong path.
    Manifest::read(dir).map_err(|e| Error::NoStore(format!("{shown}: no catalog to read: {e}")))?;
    let started = Instant::now();
    let mut store = CatalogStore::open(dir)?;
    let before = shape(&store);
    report(&config.log, "compact_started", before, None);
    store.compact()?;
    store.save()?;
    let after = shape(&store);
    drop(store);
    let verified = verify::dir(dir);
    if !verified.is_clean() {
        let faults = verified.faults.iter().map(ToString::to_string).collect();
        return Err(Error::Damaged(faults));
    }
    let ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    report(&config.log, "compacted", after, Some(ms));
    Ok((before, after))
}

fn report(log: &Log, event: &'static str, shape: Shape, ms: Option<u64>) {
    let mut fields: Vec<(&str, Value<'_>)> = vec![
        ("segments", (shape.segments as u64).into()),
        ("postings", (shape.postings as u64).into()),
        ("heap_bytes", (shape.heap_bytes as u64).into()),
    ];
    if let Some(ms) = ms {
        fields.push(("ms", ms.into()));
    }
    log.info(event, &fields);
}
