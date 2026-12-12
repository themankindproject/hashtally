//! The import command: a catalog directory built offline from an export of
//! bvrm's ClickHouse table, which a group can start from.
//!
//! # The export
//!
//! The export is ClickHouse's `RowBinaryWithNamesAndTypes` of the table's four
//! columns, in this order and ordered by `audio_id, index_version`:
//!
//! ```sql
//! SELECT audio_id, hash, t_anchor, index_version
//! FROM <table>
//! ORDER BY audio_id, index_version
//! FORMAT RowBinaryWithNamesAndTypes
//! ```
//!
//! The header names and types the columns, so an export of another column
//! order or type (a `hash` that is not a `UInt32`, say) is refused where a
//! headerless one would read as noise. A row is 32 bytes: the UUID, `hash`
//! and `t_anchor` as little-endian `u32`s, and `index_version` as a
//! little-endian `u64`, which ClickHouse documents for integers
//! (<https://clickhouse.com/docs/interfaces/formats/RowBinary>, "All integer
//! types are encoded with an appropriate number of bytes as little-endian";
//! the header is described at
//! <https://clickhouse.com/docs/interfaces/formats/RowBinaryWithNamesAndTypes>).
//!
//! A UUID is written as 16 bytes that are not the text's order. The same
//! page gives the example `61f0c404-5cb3-11e7-907b-a6006ad3dba0`, which is
//! `E7 11 B3 5C 04 C4 F0 61 A0 DB D3 6A 00 A6 7B 90`: the UUID's two
//! halves of 8 bytes, each written backwards (two little-endian `UInt64`s).
//! [`key_of`] undoes it, and a test holds it to that example.
//!
//! # What the import relies on
//!
//! The rows of one `audio_id` come together, and within it the versions
//! come in ascending order, so that the rows of the highest version are the
//! last of the key and one reference's rows are all the import holds. How
//! ClickHouse orders UUIDs among themselves does not matter, and is not
//! assumed: an `audio_id` that comes again after another has begun is
//! refused, and so is a version that goes down within one. Both are what an
//! export ordered some other way looks like.
//!
//! Only the rows of the highest `index_version` of each `audio_id` are
//! imported (a `ReplacingMergeTree` can still hold several). Each becomes a
//! reference under its UUID as key and that version, added with
//! [`CatalogStoreBuilder::upsert`], so the directory is the one
//! `CatalogStore::upsert` makes of those references written one by one.
//!
//! # What it records
//!
//! The manifest's metadata holds a JSON object whose `import` member is the
//! [`Summary`]: the rows read, the references and versions imported and
//! dropped, and the highest version of the export, which is what a
//! reconciliation against ClickHouse needs. It has no log position (the
//! checkpoint stands before the first log entry).

use std::fmt;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use hashtally::{CatalogStore, CatalogStoreBuilder, Key, StorageError, Upsert, verify};
use serde::{Deserialize, Serialize};

use crate::config::parse;
use crate::log::{Log, Value};
use crate::uuid::Uuid;

/// The columns of the export, in order, as the header of
/// `RowBinaryWithNamesAndTypes` names and types them.
const COLUMNS: [(&str, &str); 4] = [
    ("audio_id", "UUID"),
    ("hash", "UInt32"),
    ("t_anchor", "UInt32"),
    ("index_version", "UInt64"),
];

/// Bytes of a row: the UUID (16), `hash` and `t_anchor` (4 each) and
/// `index_version` (8).
const ROW: usize = 16 + 4 + 4 + 8;

/// The longest name or type the header may hold. A header is a few dozen
/// bytes; a count this large is a file that is not an export, and must not
/// be allocated.
const HEADER_STRING: usize = 256;

/// Bytes asked of the export at a time.
const READ: usize = 4 << 20;

/// The most rows of one reference that are imported unless told otherwise:
/// the limit of a write through the API (1,000,000 rows, 8 MB), so that no
/// reference of the catalog is one the API would refuse to write.
pub const MAX_ROWS: usize = 1_000_000;

/// Seconds between progress lines unless told otherwise.
const PROGRESS: Duration = Duration::from_secs(5);

/// Where the export is read from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Input {
    /// A file.
    File(PathBuf),
    /// The standard input, for `clickhouse-client ... | hashtally-server
    /// import --from -`: the export never lands on a disk.
    Stdin,
}

impl fmt::Display for Input {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::File(path) => path.display().fmt(f),
            Self::Stdin => f.write_str("-"),
        }
    }
}

/// What an import is told.
#[derive(Clone, Debug)]
pub struct Config {
    /// The export.
    pub from: Input,
    /// The catalog directory to make. It must not hold a catalog yet.
    pub dir: PathBuf,
    /// The most rows one reference may have in the export; more is refused
    /// rather than held. [`MAX_ROWS`] unless set.
    pub max_rows: usize,
    /// Rows held before they are sorted into a chunk file, which is the
    /// build's memory (12 bytes a row, and the sorted chunk beside it):
    /// the library's default unless set.
    pub chunk_rows: Option<usize>,
    /// How often a progress line is logged while rows are read; zero logs
    /// none.
    pub progress: Duration,
    /// Run the directory verifier on the finished catalog, which reads
    /// every byte of it once, and fail if it finds a fault.
    pub verify: bool,
    /// Where progress and the end of the import are logged.
    pub log: Log,
}

impl Config {
    /// The defaults, for an import of `from` into `dir`: logged to the
    /// standard output, verified at the end.
    pub fn new(from: Input, dir: PathBuf) -> Self {
        Self {
            from,
            dir,
            max_rows: MAX_ROWS,
            chunk_rows: None,
            progress: PROGRESS,
            verify: true,
            log: Log::stdout(),
        }
    }

    /// Read the command line after `import`. `Ok(None)` asks for the usage
    /// text.
    ///
    /// # Errors
    ///
    /// A message for a flag or a value not understood, and for a missing
    /// `--from` or `--dir`.
    pub fn from_args(args: impl IntoIterator<Item = String>) -> Result<Option<Self>, String> {
        let args: Vec<String> = args.into_iter().collect();
        if args.iter().any(|a| a == "-h" || a == "--help") {
            return Ok(None);
        }
        let mut config = Self::new(Input::Stdin, PathBuf::new());
        let (mut from, mut dir) = (None, None);
        let mut args = args.into_iter();
        while let Some(flag) = args.next() {
            let mut value = || args.next().ok_or_else(|| format!("{flag} needs a value"));
            match flag.as_str() {
                "--from" => from = Some(value()?),
                "--dir" => dir = Some(PathBuf::from(value()?)),
                "--max-rows" => config.max_rows = parse(&flag, &value()?)?,
                "--chunk-rows" => config.chunk_rows = Some(parse(&flag, &value()?)?),
                "--progress-s" => config.progress = Duration::from_secs(parse(&flag, &value()?)?),
                "--no-verify" => config.verify = false,
                other => return Err(format!("unknown argument {other}")),
            }
        }
        config.from = match from.ok_or("--from is needed")? {
            dash if dash == "-" => Input::Stdin,
            path => Input::File(PathBuf::from(path)),
        };
        config.dir = dir.ok_or("--dir is needed")?;
        if config.max_rows == 0 || config.chunk_rows == Some(0) {
            return Err("--max-rows and --chunk-rows must be at least 1".into());
        }
        Ok(Some(config))
    }
}

/// The usage text of `hashtally-server import`.
pub const USAGE: &str = "\
usage: hashtally-server import --from FILE --dir DIR [options]

Build a catalog directory offline from an export of bvrm's ClickHouse table:
RowBinaryWithNamesAndTypes of audio_id UUID, hash UInt32, t_anchor UInt32 and
index_version UInt64, ordered by audio_id, index_version (see the README for
the query). Only the rows of the highest index_version of each audio_id are
kept. Progress and the end are logged as JSON lines on the standard output. It
does not need a server, and a group can start from the directory it makes.

  --from FILE        the export; - reads the standard input
  --dir DIR          the catalog directory to make, which must not hold a catalog
  --max-rows N       most rows one audio_id may have, else the import stops (1000000)
  --chunk-rows N     rows sorted at a time, which is the memory of the build:
                     12 bytes a row and the sorted chunk beside it (16777216)
  --progress-s N     log progress every N seconds, 0 for none (5)
  --no-verify        do not run the directory verifier on the finished catalog
";

/// What an import read, and what it records in the catalog's metadata.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Summary {
    /// Rows in the export.
    pub rows_read: u64,
    /// Rows of versions that a later version of the same `audio_id`
    /// replaced: read, and not imported.
    pub rows_superseded: u64,
    /// References in the catalog: the distinct `audio_id`s.
    pub references: u64,
    /// The `(audio_id, index_version)` groups that a later version of the
    /// same `audio_id` replaced.
    pub versions_superseded: u64,
    /// The highest `index_version` in the export.
    pub max_version: u64,
}

impl Summary {
    /// Rows imported: those of each reference's highest version, duplicate
    /// rows included.
    pub fn rows_imported(&self) -> u64 {
        self.rows_read - self.rows_superseded
    }

    /// The metadata the catalog is saved with: `{"import": {...}}`, a JSON
    /// object that other members may be added to beside `import`.
    pub fn metadata(&self) -> Vec<u8> {
        #[derive(Serialize)]
        struct Metadata<'a> {
            import: Recorded<'a>,
        }
        #[derive(Serialize)]
        struct Recorded<'a> {
            source: &'static str,
            #[serde(flatten)]
            summary: &'a Summary,
        }
        let metadata = Metadata {
            import: Recorded {
                source: "clickhouse-rowbinary-with-names-and-types",
                summary: self,
            },
        };
        serde_json::to_vec(&metadata).expect("a struct of numbers and a word is JSON")
    }

    /// The summary a catalog's metadata records, or `None` for a catalog
    /// that no import made (empty metadata, or without the `import` member).
    pub fn from_metadata(metadata: &[u8]) -> Option<Self> {
        #[derive(Deserialize)]
        struct Metadata {
            import: Summary,
        }
        serde_json::from_slice::<Metadata>(metadata)
            .ok()
            .map(|m| m.import)
    }
}

/// Why an import stopped. A failed import leaves no manifest in the
/// directory; remove the directory and start again.
#[derive(Debug)]
pub enum Error {
    /// Reading the export, or a file, failed.
    Io {
        /// What was being done.
        what: String,
        /// The cause.
        source: io::Error,
    },
    /// The header is not that of the export the import reads.
    Header(String),
    /// The export ends in the middle of a row.
    Truncated {
        /// The row, counting from 1.
        row: u64,
    },
    /// An `audio_id`'s version went down.
    Order {
        /// The row, counting from 1.
        row: u64,
        /// The `audio_id`.
        key: String,
        /// The version of the row.
        version: u64,
        /// The version of the rows before it.
        previous: u64,
    },
    /// An `audio_id` came again after another one began.
    Grouping {
        /// The first row of the group that came again, counting from 1.
        row: u64,
        /// The `audio_id`.
        key: String,
    },
    /// A reference has more rows than the limit.
    TooManyRows {
        /// The row that went over, counting from 1.
        row: u64,
        /// The `audio_id`.
        key: String,
        /// The limit.
        limit: usize,
    },
    /// The export holds no rows: a failed export, not a catalog.
    Empty,
    /// The catalog could not be built or saved.
    Store {
        /// What was being done.
        what: &'static str,
        /// The cause.
        source: StorageError,
    },
    /// The directory verifier found faults in the finished catalog.
    Unclean(Vec<String>),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io { what, source } => write!(f, "{what}: {source}"),
            Self::Header(why) => write!(
                f,
                "the export is not RowBinaryWithNamesAndTypes of audio_id UUID, hash UInt32, \
                 t_anchor UInt32, index_version UInt64: {why}"
            ),
            Self::Truncated { row } => write!(f, "the export ends in the middle of row {row}"),
            Self::Order {
                row,
                key,
                version,
                previous,
            } => write!(
                f,
                "row {row}: audio_id {key} has index_version {version} after {previous}: \
                 the export must be ordered by audio_id, index_version"
            ),
            Self::Grouping { row, key } => write!(
                f,
                "row {row}: audio_id {key} comes again after another audio_id: \
                 the export must be ordered by audio_id, index_version"
            ),
            Self::TooManyRows { row, key, limit } => write!(
                f,
                "row {row}: audio_id {key} has more than {limit} rows at one index_version: \
                 raise --max-rows to import it"
            ),
            Self::Empty => f.write_str("the export holds no rows"),
            Self::Store { what, source } => write!(f, "{what}: {source}"),
            Self::Unclean(faults) => write!(
                f,
                "the finished catalog does not verify, so it must not be used: {}",
                faults.join("; ")
            ),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            Self::Store { source, .. } => Some(source),
            _ => None,
        }
    }
}

/// An error of reading or opening, with what was being done.
fn io_error(what: impl Into<String>) -> impl FnOnce(io::Error) -> Error {
    let what = what.into();
    move |source| Error::Io { what, source }
}

/// The key of the UUID that ClickHouse wrote as `wire`: its text's bytes in
/// the order of the text, which is how [`Uuid`] writes a key.
///
/// ClickHouse writes a UUID as two little-endian `UInt64`s, the first
/// holding the first 16 hex digits of the text: each half of 8 bytes is
/// written backwards. For `61f0c404-5cb3-11e7-907b-a6006ad3dba0` the 16 bytes
/// are `E7 11 B3 5C 04 C4 F0 61 A0 DB D3 6A 00 A6 7B 90`
/// (<https://clickhouse.com/docs/interfaces/formats/RowBinary>, UUID).
pub fn key_of(wire: &[u8; 16]) -> Key {
    let (first, second) = wire.split_at(8);
    let first = u64::from_le_bytes(first.try_into().expect("8 bytes"));
    let second = u64::from_le_bytes(second.try_into().expect("8 bytes"));
    let mut key = [0; 16];
    key[..8].copy_from_slice(&first.to_be_bytes());
    key[8..].copy_from_slice(&second.to_be_bytes());
    key
}

/// Import `config.from` into `config.dir`, and log how it went.
///
/// A failure is logged as an `error` event named `failed` as well as
/// returned.
///
/// # Errors
///
/// An export that is not the format described in the module, one that
/// breaks the order it relies on, one with no rows, a reference over
/// `config.max_rows`, a directory that cannot be made or already holds a
/// catalog, and any I/O error. See [`Error`].
pub fn run(config: &Config) -> Result<Summary, Error> {
    let imported = import(config);
    if let Err(e) = &imported {
        config
            .log
            .error("failed", &[("error", e.to_string().as_str().into())]);
    }
    imported
}

fn import(config: &Config) -> Result<Summary, Error> {
    let (input, total): (Box<dyn Read>, Option<u64>) = match &config.from {
        Input::File(path) => {
            let file =
                File::open(path).map_err(io_error(format!("cannot open {}", path.display())))?;
            let total = file.metadata().ok().map(|meta| meta.len());
            (Box::new(file), total)
        }
        Input::Stdin => (Box::new(io::stdin().lock()), None),
    };
    import_from(input, total, config)
}

/// Import the export `input`, of `total` bytes if that is known.
fn import_from(input: impl Read, total: Option<u64>, config: &Config) -> Result<Summary, Error> {
    let started = Instant::now();
    let log = &config.log;
    let mut input = BufReader::with_capacity(READ, input);
    let header = read_header(&mut input)?;
    let dir = config.dir.to_string_lossy();
    log.info(
        "import_started",
        &[
            ("from", config.from.to_string().as_str().into()),
            ("dir", dir.as_ref().into()),
            ("total_bytes", total.into()),
        ],
    );
    let mut builder = CatalogStore::builder(&config.dir).map_err(|source| Error::Store {
        what: "cannot make the catalog directory",
        source,
    })?;
    if let Some(rows) = config.chunk_rows {
        builder.chunk_postings(rows);
    }
    let mut importer = Importer::new(builder, config.max_rows);
    let mut progress = Progress::new(config.progress, started, header, total);
    read_rows(&mut input, &mut importer, &mut progress, log)?;
    let (summary, mut builder) = importer.finish()?;
    log.info(
        "import_read",
        &[
            ("rows_read", summary.rows_read.into()),
            ("rows_superseded", summary.rows_superseded.into()),
            ("references", summary.references.into()),
            ("versions_superseded", summary.versions_superseded.into()),
            ("max_version", summary.max_version.into()),
            ("bytes", progress.bytes.into()),
            ("elapsed_ms", millis(started.elapsed()).into()),
        ],
    );

    // The chunks are merged into the one segment of the catalog, and the
    // manifest is written, with what the import read as its metadata.
    builder.metadata(summary.metadata());
    let build_began = Instant::now();
    let store = builder.finish().map_err(|source| Error::Store {
        what: "cannot build the catalog",
        source,
    })?;
    let postings = store.catalog().posting_count();
    drop(store);
    let build_took = build_began.elapsed();

    let verify_began = Instant::now();
    let (files, bytes) = if config.verify {
        let report = verify::dir(&config.dir);
        if !report.is_clean() {
            let faults = report.faults.iter().map(ToString::to_string).collect();
            return Err(Error::Unclean(faults));
        }
        (report.files_verified, report.bytes_verified)
    } else {
        (0, 0)
    };
    let elapsed = started.elapsed();
    log.info(
        "import_finished",
        &[
            ("rows_read", summary.rows_read.into()),
            ("rows_imported", summary.rows_imported().into()),
            ("references", summary.references.into()),
            ("postings", postings.into()),
            ("max_version", summary.max_version.into()),
            ("files_verified", files.into()),
            ("bytes_verified", bytes.into()),
            ("build_ms", millis(build_took).into()),
            ("verify_ms", millis(verify_began.elapsed()).into()),
            ("elapsed_ms", millis(elapsed).into()),
            (
                "rows_per_s",
                (summary.rows_read as f64 / elapsed.as_secs_f64().max(1e-9)).into(),
            ),
        ],
    );
    Ok(summary)
}

/// Take every row of `input` into `importer`, a buffer at a time, in whole
/// rows; a row cut by the end of the buffer is completed from the next
/// read.
fn read_rows(
    input: &mut impl BufRead,
    importer: &mut Importer,
    progress: &mut Progress,
    log: &Log,
) -> Result<(), Error> {
    loop {
        let buffer = match input.fill_buf() {
            Ok(buffer) => buffer,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(io_error("cannot read the export")(e)),
        };
        if buffer.is_empty() {
            return Ok(());
        }
        let (rows, rest) = buffer.as_chunks::<ROW>();
        let taken = if rows.is_empty() {
            let mut row = [0; ROW];
            let have = rest.len();
            row[..have].copy_from_slice(rest);
            input.consume(have);
            input
                .read_exact(&mut row[have..])
                .map_err(|e| match e.kind() {
                    io::ErrorKind::UnexpectedEof => Error::Truncated {
                        row: importer.rows_read + 1,
                    },
                    _ => io_error("cannot read the export")(e),
                })?;
            importer.take(&[row])?;
            ROW
        } else {
            importer.take(rows)?;
            let taken = rows.len() * ROW;
            input.consume(taken);
            taken
        };
        progress.bytes += taken as u64;
        progress.tick(log, importer);
    }
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// Read the header of `RowBinaryWithNamesAndTypes`: the number of columns
/// as a LEB128 integer, then that many names and that many types, each a
/// `String` (a LEB128 length and the bytes), and check them against
/// [`COLUMNS`]. Returns the bytes it took.
fn read_header(input: &mut impl Read) -> Result<u64, Error> {
    let mut taken = 0;
    let columns = varint(input, &mut taken)?;
    if columns != COLUMNS.len() as u64 {
        return Err(Error::Header(format!(
            "it starts with {columns} columns, not {}; an export without the header, \
             FORMAT RowBinary, reads like this",
            COLUMNS.len()
        )));
    }
    let mut names = Vec::with_capacity(COLUMNS.len());
    for _ in COLUMNS {
        names.push(string(input, &mut taken)?);
    }
    let mut types = Vec::with_capacity(COLUMNS.len());
    for _ in COLUMNS {
        types.push(string(input, &mut taken)?);
    }
    for ((name, kind), (found_name, found_kind)) in COLUMNS.iter().zip(names.iter().zip(&types)) {
        if name != found_name {
            return Err(Error::Header(format!(
                "column {name} is named {found_name:?}"
            )));
        }
        if kind != found_kind {
            return Err(Error::Header(format!(
                "column {name} is of type {found_kind:?}, not {kind}"
            )));
        }
    }
    Ok(taken)
}

/// An unsigned LEB128 integer of the header, counting the bytes taken.
fn varint(input: &mut impl Read, taken: &mut u64) -> Result<u64, Error> {
    let mut value = 0u64;
    for shift in (0..70).step_by(7) {
        let mut byte = [0];
        input.read_exact(&mut byte).map_err(header_io)?;
        *taken += 1;
        if shift == 63 && byte[0] > 1 {
            break;
        }
        value |= u64::from(byte[0] & 0x7F) << shift;
        if byte[0] & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(Error::Header("a length is not a LEB128 integer".into()))
}

/// A `String` of the header.
fn string(input: &mut impl Read, taken: &mut u64) -> Result<String, Error> {
    let len = varint(input, taken)?;
    let len = usize::try_from(len)
        .ok()
        .filter(|&len| len <= HEADER_STRING)
        .ok_or_else(|| Error::Header(format!("a name or type is {len} bytes long")))?;
    let mut bytes = vec![0; len];
    input.read_exact(&mut bytes).map_err(header_io)?;
    *taken += len as u64;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

/// The error of reading the header: an export that ends in it is one that is
/// not whole, and any other is the read's.
fn header_io(e: io::Error) -> Error {
    match e.kind() {
        io::ErrorKind::UnexpectedEof => Error::Header("it ends inside the header".into()),
        _ => io_error("cannot read the export")(e),
    }
}

/// The groups of an export: the rows of one `audio_id` and
/// `index_version`, held until the group is known to be the last of its
/// `audio_id`, and then added to the builder.
struct Importer {
    builder: CatalogStoreBuilder,
    max_rows: usize,
    /// The UUID of the group held, as ClickHouse wrote it, and its version.
    wire: [u8; 16],
    version: u64,
    /// The rows of the group held; empty before the first row.
    rows: Vec<(u32, u32)>,
    /// The row the group held began at, counting from 1.
    began: u64,
    rows_read: u64,
    rows_superseded: u64,
    references: u64,
    versions_superseded: u64,
    max_version: u64,
}

impl Importer {
    fn new(builder: CatalogStoreBuilder, max_rows: usize) -> Self {
        Self {
            builder,
            max_rows,
            wire: [0; 16],
            version: 0,
            rows: Vec::with_capacity(1 << 12),
            began: 0,
            rows_read: 0,
            rows_superseded: 0,
            references: 0,
            versions_superseded: 0,
            max_version: 0,
        }
    }

    /// Take `records`, the next rows of the export, whole.
    ///
    /// The hot loop of the import: a row costs a comparison of 16 bytes
    /// with the group's, and a push.
    fn take(&mut self, records: &[[u8; ROW]]) -> Result<(), Error> {
        for record in records {
            self.rows_read += 1;
            let wire: [u8; 16] = record[..16].try_into().expect("16 bytes");
            let hash = u32::from_le_bytes(record[16..20].try_into().expect("4 bytes"));
            let time = u32::from_le_bytes(record[20..24].try_into().expect("4 bytes"));
            let version = u64::from_le_bytes(record[24..].try_into().expect("8 bytes"));
            if self.rows.is_empty() || wire != self.wire {
                self.flush()?;
                self.wire = wire;
                self.version = version;
                self.began = self.rows_read;
            } else if version != self.version {
                if version < self.version {
                    return Err(Error::Order {
                        row: self.rows_read,
                        key: Uuid(key_of(&wire)).to_string(),
                        version,
                        previous: self.version,
                    });
                }
                // A later version of the same audio_id: what was held is
                // not imported.
                self.rows_superseded += self.rows.len() as u64;
                self.versions_superseded += 1;
                self.rows.clear();
                self.version = version;
            }
            if self.rows.len() >= self.max_rows {
                return Err(Error::TooManyRows {
                    row: self.rows_read,
                    key: Uuid(key_of(&wire)).to_string(),
                    limit: self.max_rows,
                });
            }
            self.rows.push((hash, time));
        }
        Ok(())
    }

    /// Add the group held as a reference. Its key is new: one the builder
    /// has already seen is an `audio_id` that came again.
    fn flush(&mut self) -> Result<(), Error> {
        if self.rows.is_empty() {
            return Ok(());
        }
        let key = key_of(&self.wire);
        let added = self
            .builder
            .upsert(key, self.version, self.rows.drain(..))
            .map_err(|source| Error::Store {
                what: "cannot add a reference",
                source,
            })?;
        if !matches!(added, Upsert::Added { .. }) {
            return Err(Error::Grouping {
                row: self.began,
                key: Uuid(key).to_string(),
            });
        }
        self.references += 1;
        self.max_version = self.max_version.max(self.version);
        Ok(())
    }

    /// Add the last group, and give back what was read and the builder.
    fn finish(mut self) -> Result<(Summary, CatalogStoreBuilder), Error> {
        self.flush()?;
        if self.rows_read == 0 {
            return Err(Error::Empty);
        }
        let summary = Summary {
            rows_read: self.rows_read,
            rows_superseded: self.rows_superseded,
            references: self.references,
            versions_superseded: self.versions_superseded,
            max_version: self.max_version,
        };
        Ok((summary, self.builder))
    }
}

/// How far the import has read, and when the next progress line is due.
struct Progress {
    every: Duration,
    started: Instant,
    next: Instant,
    /// Bytes of the export taken, the header included.
    bytes: u64,
    /// Bytes the export has, if that is known.
    total: Option<u64>,
}

impl Progress {
    fn new(every: Duration, started: Instant, header: u64, total: Option<u64>) -> Self {
        Self {
            every,
            started,
            next: started + every,
            bytes: header,
            total,
        }
    }

    /// Log a line if one is due.
    fn tick(&mut self, log: &Log, importer: &Importer) {
        if self.every.is_zero() {
            return;
        }
        let now = Instant::now();
        if now < self.next {
            return;
        }
        self.next = now + self.every;
        let elapsed = now.duration_since(self.started);
        let (bytes, total) = (self.bytes, self.total);
        let percent = total
            .filter(|&total| total > 0)
            .map(|total| bytes as f64 * 100.0 / total as f64);
        log.info(
            "import_progress",
            &[
                ("rows", importer.rows_read.into()),
                ("references", importer.references.into()),
                ("bytes", bytes.into()),
                ("total_bytes", total.into()),
                ("percent", percent.map_or(Value::Null, Value::from)),
                (
                    "rows_per_s",
                    (importer.rows_read as f64 / elapsed.as_secs_f64().max(1e-9)).into(),
                ),
                ("elapsed_ms", millis(elapsed).into()),
            ],
        );
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::{Arc, Mutex};

    use hashtally::{Candidate, Catalog, Query, Scratch, SearchOptions};
    use serde_json::Value as Json;

    use super::*;

    const MANIFEST: &str = "MANIFEST";

    /// The text and ClickHouse's bytes of the UUID in its documentation.
    const DOCS_TEXT: &str = "61f0c404-5cb3-11e7-907b-a6006ad3dba0";
    const DOCS_WIRE: [u8; 16] = [
        0xE7, 0x11, 0xB3, 0x5C, 0x04, 0xC4, 0xF0, 0x61, 0xA0, 0xDB, 0xD3, 0x6A, 0x00, 0xA6, 0x7B,
        0x90,
    ];

    /// A directory removed at the end of the test.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let dir = std::env::temp_dir().join(format!(
                "hashtally-import-{name}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Relaxed)
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).expect("a fresh directory");
            Self(dir)
        }

        fn join(&self, name: &str) -> PathBuf {
            self.0.join(name)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// The bytes ClickHouse writes for `key`: the inverse of [`key_of`],
    /// from the same page of its documentation.
    fn wire_of(key: &Key) -> [u8; 16] {
        let mut wire = *key;
        wire[..8].reverse();
        wire[8..].reverse();
        wire
    }

    fn string(out: &mut Vec<u8>, text: &str) {
        assert!(text.len() < 128, "a one-byte length");
        out.push(text.len() as u8);
        out.extend_from_slice(text.as_bytes());
    }

    /// The header of `RowBinaryWithNamesAndTypes` of `columns`.
    fn header_of(columns: &[(&str, &str)]) -> Vec<u8> {
        let mut out = vec![columns.len() as u8];
        for (name, _) in columns {
            string(&mut out, name);
        }
        for (_, kind) in columns {
            string(&mut out, kind);
        }
        out
    }

    /// The rows of one `audio_id` at one `index_version`.
    #[derive(Clone, Debug)]
    struct Group {
        key: Key,
        version: u64,
        rows: Vec<(u32, u32)>,
    }

    fn push_group(out: &mut Vec<u8>, group: &Group) {
        for &(hash, time) in &group.rows {
            out.extend_from_slice(&wire_of(&group.key));
            out.extend_from_slice(&hash.to_le_bytes());
            out.extend_from_slice(&time.to_le_bytes());
            out.extend_from_slice(&group.version.to_le_bytes());
        }
    }

    /// An export of `groups` in the order given.
    fn export(groups: &[Group]) -> Vec<u8> {
        let mut out = header_of(&COLUMNS);
        for group in groups {
            push_group(&mut out, group);
        }
        out
    }

    /// A small deterministic generator (xorshift64).
    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % n
        }
    }

    /// The groups of `n` references, each with one to three versions of
    /// rows (some of them repeated), the versions of a key ascending and
    /// the keys in no order that a sort would give.
    fn references(seed: u64, n: usize) -> Vec<Group> {
        let mut rng = Rng(seed);
        let mut groups = Vec::new();
        for _ in 0..n {
            let mut key = [0; 16];
            for byte in &mut key {
                *byte = rng.below(256) as u8;
            }
            let mut version = 1 + rng.below(1_000);
            for _ in 0..=rng.below(3) {
                let mut rows: Vec<(u32, u32)> = (0..=rng.below(60))
                    .map(|_| (rng.below(400) as u32, rng.below(300) as u32))
                    .collect();
                rows.push(rows[0]);
                groups.push(Group { key, version, rows });
                version += 1 + rng.below(1_000);
            }
        }
        groups
    }

    /// The group of the highest version of each key, in the order the keys
    /// first appear.
    fn highest(groups: &[Group]) -> Vec<&Group> {
        let mut best: Vec<&Group> = Vec::new();
        for group in groups {
            match best.last_mut() {
                Some(last) if last.key == group.key => *last = group,
                _ => best.push(group),
            }
        }
        best
    }

    fn config(dir: &Path) -> Config {
        let mut config = Config::new(Input::Stdin, dir.to_path_buf());
        config.log = Log::off();
        config
    }

    fn import_bytes(bytes: &[u8], config: &Config) -> Result<Summary, Error> {
        import_from(bytes, None, config)
    }

    /// Queries made of the rows of `groups`, which find them.
    fn queries(groups: &[&Group]) -> Vec<Query> {
        groups
            .iter()
            .step_by((groups.len() / 5).max(1))
            .map(|group| Query::from_pairs(group.rows.iter().copied(), Some(64)))
            .collect()
    }

    fn search(catalog: &Catalog, query: &Query) -> Vec<Candidate> {
        let mut options = SearchOptions::default();
        options.min_total_votes = 3;
        catalog
            .search(query, &options, &mut Scratch::new())
            .expect("a search")
    }

    #[test]
    fn a_uuid_is_read_as_clickhouse_writes_it() {
        // The example of ClickHouse's documentation, whose text is known.
        assert_eq!(Uuid(key_of(&DOCS_WIRE)).to_string(), DOCS_TEXT);
        // The one of the server's own UUID test, written out by hand: each
        // half of the text's 8 bytes, backwards.
        let wire = [
            0x9F, 0x46, 0xCB, 0xD9, 0x5B, 0xAD, 0x8F, 0x0F, 0x0E, 0x95, 0x28, 0x77, 0x86, 0x70,
            0x65, 0xA1,
        ];
        assert_eq!(
            Uuid(key_of(&wire)).to_string(),
            "0f8fad5b-d9cb-469f-a165-70867728950e"
        );
        assert_eq!(
            Uuid(key_of(&[0; 16])).to_string(),
            Uuid([0; 16]).to_string()
        );
        assert_eq!(key_of(&[0xFF; 16]), [0xFF; 16]);
        // Not the whole 16 bytes reversed, and not as they stand.
        assert_ne!(key_of(&DOCS_WIRE), DOCS_WIRE);
        assert_eq!(wire_of(&key_of(&DOCS_WIRE)), DOCS_WIRE);
    }

    /// The done-when of the ticket: an import of an export equals the same
    /// rows written one by one with `CatalogStore::upsert`, which is what the
    /// write API does with them: the same keys, versions, ids and rows, and
    /// the same answers to searches. The build runs in chunks of 70 rows, so
    /// that its merges go three levels deep.
    #[test]
    fn an_import_equals_the_same_rows_written_one_by_one() {
        let groups = references(0x1357_9BDF, 80);
        assert!(
            groups.len() > 120,
            "{} groups: references with several versions",
            groups.len()
        );
        let kept = highest(&groups);
        let bytes = export(&groups);
        let scratch = TempDir::new("equal");

        let mut want = CatalogStore::create(scratch.join("api")).unwrap();
        for group in &kept {
            want.upsert(group.key, group.version, group.rows.iter().copied())
                .unwrap();
        }
        want.compact().unwrap();

        let mut config = config(&scratch.join("import"));
        config.chunk_rows = Some(70);
        let summary = import_bytes(&bytes, &config).unwrap();
        let got = CatalogStore::open(scratch.join("import")).unwrap();

        assert_eq!(got.keys(), want.keys());
        let (got_catalog, want_catalog) = (got.catalog(), want.catalog());
        assert_eq!(
            got_catalog.reference_count(),
            want_catalog.reference_count()
        );
        assert_eq!(got_catalog.live_count(), want_catalog.live_count());
        assert_eq!(got_catalog.live_count(), kept.len());
        assert_eq!(got_catalog.posting_count(), want_catalog.posting_count());
        assert_eq!(got_catalog.segment_count(), 1);
        for (a, b) in got_catalog.segments().zip(want_catalog.segments()) {
            assert_eq!(a, b, "the postings");
        }
        for query in queries(&kept) {
            let found = search(want_catalog, &query);
            assert_ne!(found.len(), 0);
            assert_eq!(search(got_catalog, &query), found);
        }
        for group in &kept {
            assert_eq!(got.keys().version(&group.key), Some(group.version));
        }

        assert_eq!(summary.references, kept.len() as u64);
        assert_eq!(
            summary.rows_read,
            groups.iter().map(|g| g.rows.len() as u64).sum::<u64>()
        );
        assert_eq!(
            summary.rows_imported(),
            kept.iter().map(|g| g.rows.len() as u64).sum::<u64>()
        );
        assert_eq!(
            summary.versions_superseded,
            (groups.len() - kept.len()) as u64
        );
        assert_eq!(
            summary.max_version,
            groups.iter().map(|g| g.version).max().unwrap()
        );
        assert_eq!(Summary::from_metadata(got.metadata()), Some(summary));
    }

    /// Every version of every reference written one by one gives the same
    /// answers by key: the import keeps the highest version, as upserts do.
    #[test]
    fn the_highest_version_of_each_key_is_what_upserts_leave() {
        let groups = references(0x2468_ACE0, 60);
        let scratch = TempDir::new("versions");
        let mut api = CatalogStore::create(scratch.join("api")).unwrap();
        for group in &groups {
            api.upsert(group.key, group.version, group.rows.iter().copied())
                .unwrap();
        }
        import_bytes(&export(&groups), &config(&scratch.join("import"))).unwrap();
        let imported = CatalogStore::open(scratch.join("import")).unwrap();
        assert_eq!(imported.keys().len(), api.keys().len());

        // A candidate as the key that names it, whatever its id.
        let by_key = |store: &CatalogStore, query: &Query| {
            let mut found: Vec<(Key, Candidate)> = search(store.catalog(), query)
                .into_iter()
                .map(|mut c| {
                    let key = *store.keys().key(c.reference).expect("a key");
                    c.reference = 0;
                    (key, c)
                })
                .collect();
            found.sort_by_key(|(key, _)| *key);
            found
        };
        let kept = highest(&groups);
        for query in queries(&kept) {
            let found = by_key(&api, &query);
            assert_ne!(found.len(), 0);
            assert_eq!(by_key(&imported, &query), found);
        }
        for group in &kept {
            assert_eq!(
                imported.keys().version(&group.key),
                api.keys().version(&group.key)
            );
        }
    }

    /// An export read in pieces of any size, cut inside rows, is the export.
    #[test]
    fn an_export_read_in_odd_pieces_is_the_same_export() {
        struct Pieces<'a>(&'a [u8], usize);
        impl Read for Pieces<'_> {
            fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
                let n = self.0.len().min(out.len()).min(self.1);
                out[..n].copy_from_slice(&self.0[..n]);
                self.0 = &self.0[n..];
                Ok(n)
            }
        }
        let groups = references(0x0BAD_CAFE, 12);
        let bytes = export(&groups);
        let scratch = TempDir::new("pieces");
        let want = import_bytes(&bytes, &config(&scratch.join("whole"))).unwrap();
        let whole = CatalogStore::open(scratch.join("whole")).unwrap();
        for (i, size) in [1, 7, 31, 32, 33, 1000].into_iter().enumerate() {
            let dir = scratch.join(&format!("pieces-{i}"));
            let got = import_from(Pieces(&bytes, size), None, &config(&dir)).unwrap();
            assert_eq!(got, want, "pieces of {size}");
            let store = CatalogStore::open(&dir).unwrap();
            assert_eq!(store.keys(), whole.keys(), "pieces of {size}");
            for (a, b) in store.catalog().segments().zip(whole.catalog().segments()) {
                assert_eq!(a, b, "pieces of {size}");
            }
        }
    }

    #[test]
    fn a_header_that_is_not_the_exports_is_refused_and_nothing_is_made() {
        let scratch = TempDir::new("header");
        let row = {
            let mut out = Vec::new();
            push_group(
                &mut out,
                &Group {
                    key: [1; 16],
                    version: 1,
                    rows: vec![(1, 2)],
                },
            );
            out
        };
        let cases: Vec<(&str, Vec<u8>)> = vec![
            ("empty", Vec::new()),
            ("columns swapped", {
                let mut c = COLUMNS;
                c.swap(1, 2);
                header_of(&c)
            }),
            ("a name that differs", {
                let mut c = COLUMNS;
                c[0].0 = "audio";
                header_of(&c)
            }),
            ("hash is a UInt64", {
                let mut c = COLUMNS;
                c[1].1 = "UInt64";
                header_of(&c)
            }),
            ("a nullable UUID", {
                let mut c = COLUMNS;
                c[0].1 = "Nullable(UUID)";
                header_of(&c)
            }),
            ("three columns", header_of(&COLUMNS[..3])),
            ("five columns", {
                let mut c = COLUMNS.to_vec();
                c.push(("extra", "UInt8"));
                header_of(&c)
            }),
            ("a header cut off", header_of(&COLUMNS)[..20].to_vec()),
            ("plain RowBinary", row.clone()),
            ("a name that is huge", vec![4, 0xFF, 0xFF, 0xFF, 0x7F]),
            ("a length that never ends", vec![0x80; 12]),
        ];
        for (what, bytes) in cases {
            let dir = scratch.join("store");
            let e = import_bytes(&bytes, &config(&dir)).unwrap_err();
            assert!(matches!(e, Error::Header(_)), "{what}: {e}");
            assert!(!dir.exists(), "{what}: no directory is made");
        }
    }

    /// After each refusal the directory has no manifest, and an import of a
    /// good export goes into it.
    #[test]
    fn an_export_that_breaks_the_order_is_refused() {
        let at = |key: u8, version: u64, rows: usize| Group {
            key: [key; 16],
            version,
            rows: (0..rows as u32).map(|i| (i, i)).collect(),
        };
        let scratch = TempDir::new("order");
        let dir = scratch.join("store");
        let good = export(&[at(1, 5, 2), at(2, 1, 2), at(2, 9, 3)]);

        // A version that goes down, at its first row (row 5, counting from 1).
        let e = import_bytes(
            &export(&[at(1, 5, 2), at(2, 9, 2), at(2, 3, 1)]),
            &config(&dir),
        );
        assert!(
            matches!(
                e,
                Err(Error::Order {
                    row: 5,
                    version: 3,
                    previous: 9,
                    ..
                })
            ),
            "{e:?}"
        );
        assert!(!dir.join(MANIFEST).exists());

        // An audio_id that comes again, whatever versions.
        for again in [2, 5, 9] {
            let e = import_bytes(
                &export(&[at(1, 5, 2), at(2, 9, 2), at(1, again, 1)]),
                &config(&dir),
            );
            assert!(
                matches!(e, Err(Error::Grouping { row: 5, .. })),
                "version {again}: {e:?}"
            );
            assert!(!dir.join(MANIFEST).exists());
        }
        let text = import_bytes(
            &export(&[at(1, 5, 1), at(2, 9, 1), at(1, 6, 1)]),
            &config(&dir),
        )
        .unwrap_err()
        .to_string();
        assert!(
            text.contains("01010101-0101-0101-0101-010101010101"),
            "{text}"
        );
        assert!(
            text.contains("ordered by audio_id, index_version"),
            "{text}"
        );

        // A reference over the limit, at the row that goes over it.
        let mut limited = config(&dir);
        limited.max_rows = 3;
        let e = import_bytes(&export(&[at(1, 5, 3), at(2, 1, 4)]), &limited);
        assert!(
            matches!(
                e,
                Err(Error::TooManyRows {
                    row: 7,
                    limit: 3,
                    ..
                })
            ),
            "{e:?}"
        );
        // Rows of versions that are replaced count against the limit too:
        // they are held.
        assert!(import_bytes(&export(&[at(1, 5, 3), at(1, 6, 3)]), &limited).is_ok());
        let _ = std::fs::remove_dir_all(&dir);

        // No rows at all.
        let e = import_bytes(&export(&[]), &config(&dir));
        assert!(matches!(e, Err(Error::Empty)), "{e:?}");
        assert!(!dir.join(MANIFEST).exists());

        // And the directory is free for an export that is in order.
        let summary = import_bytes(&good, &config(&dir)).unwrap();
        assert_eq!((summary.references, summary.rows_read), (2, 7));
        assert_eq!(
            (summary.rows_superseded, summary.versions_superseded),
            (2, 1)
        );
    }

    /// An export cut inside a row names the row, wherever in the row; one
    /// cut between rows is a shorter export.
    #[test]
    fn an_export_that_ends_inside_a_row_is_refused() {
        let group = Group {
            key: [7; 16],
            version: 3,
            rows: (0..4).map(|i| (i, i)).collect(),
        };
        let bytes = export(&[group]);
        let scratch = TempDir::new("cut");
        let dir = scratch.join("store");
        let header = bytes.len() - 4 * ROW;
        for cut in 1..ROW {
            let e = import_bytes(&bytes[..bytes.len() - cut], &config(&dir));
            assert!(
                matches!(e, Err(Error::Truncated { row: 4 })),
                "cut {cut}: {e:?}"
            );
            assert!(!dir.join(MANIFEST).exists(), "cut {cut}");
        }
        let summary = import_bytes(&bytes[..header + 3 * ROW], &config(&dir)).unwrap();
        assert_eq!(summary.rows_read, 3);
    }

    #[test]
    fn a_directory_with_a_catalog_is_refused_and_left_alone() {
        let scratch = TempDir::new("taken");
        let dir = scratch.join("store");
        let bytes = export(&references(0xFEED, 3));
        import_bytes(&bytes, &config(&dir)).unwrap();
        let before = std::fs::read(dir.join(MANIFEST)).unwrap();
        let e = import_bytes(&bytes, &config(&dir)).unwrap_err();
        assert!(
            matches!(&e, Error::Store { source: StorageError::Io(io), .. }
                if io.kind() == io::ErrorKind::AlreadyExists),
            "{e:?}"
        );
        assert_eq!(std::fs::read(dir.join(MANIFEST)).unwrap(), before);
        assert!(verify::dir(&dir).is_clean());
    }

    /// What a reconciliation reads back from the saved catalog.
    #[test]
    fn the_summary_is_saved_in_the_metadata_and_read_back() {
        let summary = Summary {
            rows_read: 488_000_000,
            rows_superseded: 1_234,
            references: 119_600,
            versions_superseded: 77,
            max_version: u64::MAX - 1,
        };
        let json: Json = serde_json::from_slice(&summary.metadata()).unwrap();
        assert_eq!(json["import"]["rows_read"], 488_000_000);
        assert_eq!(json["import"]["max_version"], u64::MAX - 1);
        assert_eq!(Summary::from_metadata(&summary.metadata()), Some(summary));
        // A member beside `import`, such as a later ticket's log position.
        let more = br#"{"lsn": 17, "import": {"rows_read": 1, "rows_superseded": 0,
            "references": 1, "versions_superseded": 0, "max_version": 9, "source": "x"}}"#;
        assert_eq!(Summary::from_metadata(more).map(|s| s.max_version), Some(9));
        assert_eq!(Summary::from_metadata(b""), None);
        assert_eq!(Summary::from_metadata(br#"{"lsn": 17}"#), None);
    }

    /// A sink the test reads back.
    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Capture {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl Capture {
        fn lines(&self) -> Vec<Json> {
            let bytes = self.0.lock().unwrap().clone();
            String::from_utf8(bytes)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str(line).expect("a line of JSON"))
                .collect()
        }
    }

    #[test]
    fn progress_and_the_end_are_logged_as_json_lines() {
        let groups = references(0xAB, 30);
        let bytes = export(&groups);
        let scratch = TempDir::new("log");
        let capture = Capture::default();
        let mut config = config(&scratch.join("store"));
        config.log = Log::to(capture.clone());
        // Due at every buffer.
        config.progress = Duration::from_nanos(1);
        let summary = import_from(&bytes[..], Some(bytes.len() as u64), &config).unwrap();
        let lines = capture.lines();
        let events: Vec<&str> = lines.iter().map(|l| l["event"].as_str().unwrap()).collect();
        assert_eq!(events.first(), Some(&"import_started"));
        assert!(events.contains(&"import_progress"), "{events:?}");
        assert_eq!(
            events[events.len() - 2..],
            ["import_read", "import_finished"],
            "{events:?}"
        );
        let progress = lines
            .iter()
            .find(|l| l["event"] == "import_progress")
            .unwrap();
        assert_eq!(progress["total_bytes"], bytes.len());
        assert!(progress["percent"].as_f64().unwrap() > 0.0);
        let end = lines.last().unwrap();
        assert_eq!(end["level"], "info");
        assert_eq!(end["rows_read"], summary.rows_read);
        assert_eq!(end["references"], summary.references);
        assert_eq!(end["rows_imported"], summary.rows_imported());
        assert!(end["postings"].as_u64().unwrap() > 0);
        assert!(end["files_verified"].as_u64().unwrap() >= 3);

        // Without a total there is no percentage; progress 0 logs none.
        let mut quiet = config.clone();
        quiet.progress = Duration::ZERO;
        let again = Capture::default();
        quiet.log = Log::to(again.clone());
        quiet.dir = scratch.join("again");
        import_from(&bytes[..], None, &quiet).unwrap();
        assert!(
            again
                .lines()
                .iter()
                .all(|l| l["event"] != "import_progress")
        );

        // A refusal is logged as an error, with the reason.
        let failed = Capture::default();
        let mut bad = config.clone();
        bad.log = Log::to(failed.clone());
        bad.dir = scratch.join("bad");
        bad.from = Input::File(scratch.join("not-there"));
        run(&bad).unwrap_err();
        let lines = failed.lines();
        assert_eq!(
            (lines[0]["level"].as_str(), lines[0]["event"].as_str()),
            (Some("error"), Some("failed"))
        );
        assert!(lines[0]["error"].as_str().unwrap().contains("cannot open"));
    }

    #[test]
    fn the_command_line_reads_into_a_config() {
        let args = |line: &str| Config::from_args(line.split_whitespace().map(String::from));
        let config = args(
            "--from /x/export.bin --dir /c --max-rows 5 --chunk-rows 9 --progress-s 0 --no-verify",
        )
        .unwrap()
        .unwrap();
        assert_eq!(config.from, Input::File("/x/export.bin".into()));
        assert_eq!(config.dir, PathBuf::from("/c"));
        assert_eq!((config.max_rows, config.chunk_rows), (5, Some(9)));
        assert!(config.progress.is_zero() && !config.verify);
        let config = args("--from - --dir /c").unwrap().unwrap();
        assert_eq!(config.from, Input::Stdin);
        assert_eq!((config.max_rows, config.chunk_rows), (MAX_ROWS, None));
        assert!(config.verify);
        assert!(args("--help").unwrap().is_none());
        for bad in [
            "--dir /c",
            "--from /x",
            "--from /x --dir /c --max-rows 0",
            "--from /x --dir /c --chunk-rows 0",
            "--from /x --dir /c --max-rows many",
            "--from /x --dir",
            "--from /x --dir /c --frobnicate",
        ] {
            assert!(args(bad).is_err(), "{bad}");
        }
    }
}
