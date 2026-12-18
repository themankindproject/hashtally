//! What the server's fuzz targets share, and how to run them.
//!
//! One target for each parser of bytes that a caller, a peer or the archive
//! sends the server, each through the entry points of `hashtally_server::fuzzing`
//! (the server's parsers are private; that module is what a crate of its own
//! may call). A target is run for a time box in CI every night (`nightly.yml`,
//! job `server-fuzz`); a finding is a panic, an overflow (the targets are built
//! with overflow checks on, which the release build does not have: a wrap that
//! the server would not notice is a finding), or an assertion of an entry
//! point failing, which says what must hold of what the parser accepts.
//!
//! ```bash
//! cd server/fuzz
//! cp ../Cargo.lock .              # the versions the server ships with
//! # The first directory is where what a run finds is kept (so that the seeds
//! # of the second stay the small ones that are committed):
//! cargo +nightly fuzz run batch "$(mktemp -d)" corpus/batch   # the body of POST /v1/refs:batch
//! cargo +nightly fuzz run write     # PUT and DELETE /v1/refs/{key}: path, headers, query, body
//! cargo +nightly fuzz run search    # POST /v1/search: query string, headers, body, and the search
//! cargo +nightly fuzz run peer_frames  # the peer port's frames of every kind
//! cargo +nightly fuzz run peer_hello   # the first frame of a peer connection
//! cargo +nightly fuzz run s3_xml    # what S3 answers: listings, errors, dates
//! cargo +nightly fuzz run checkpoint   # an archived checkpoint's description, manifest and metadata
//! cargo +nightly fuzz run tokens    # a tokens file and an authorization header
//! ```
//!
//! Each target starts from the files in `corpus/<target>`, which are small and
//! made by `cargo run --bin seeds -- corpus` from the formats themselves, so that
//! they are valid and stay so when a format changes. What a run finds beyond
//! them is not committed; a crash it saves is made a test in `server/tests` or
//! in the module it is found in, with the fix. The dictionaries in `dict/` are
//! for the targets whose bytes are text (`-dict=dict/search.dict`).
//!
//! The text targets split their input on separators so that a dictionary and
//! the corpus keep working: `search` is `query\nx-deadline-ms\nx-min-lsn\nbody`,
//! `write` is `key\nx-version\nbody`, `tokens` is `role byte, file NUL header NUL
//! header...`, `checkpoint` is `description NUL manifest`.

use std::path::PathBuf;
use std::sync::OnceLock;

use hashtally::{Catalog, Scratch};
use hashtally_server::{Config, Source};

/// A small catalog that searches hit: eight references of 64 rows over a
/// small range of hashes, so that a query of a few rows votes.
pub fn catalog() -> &'static Catalog {
    static CATALOG: OnceLock<Catalog> = OnceLock::new();
    CATALOG.get_or_init(|| {
        let mut catalog = Catalog::new();
        let refs: Vec<Vec<(u32, u32)>> = (0..8u32)
            .map(|r| {
                (0..64u32)
                    .map(|i| ((i * 7 + r * 13) % 97, 100 + i * 5))
                    .collect()
            })
            .collect();
        catalog.add_many(refs);
        catalog
    })
}

thread_local! {
    static SCRATCH: std::cell::RefCell<Scratch> = std::cell::RefCell::new(Scratch::new());
}

/// Run `f` with this thread's search scratch.
pub fn with_scratch<T>(f: impl FnOnce(&mut Scratch) -> T) -> T {
    SCRATCH.with(|s| f(&mut s.borrow_mut()))
}

/// The configuration a node of the targets has: the presets of the README's
/// example (`strict` and `loose`, the first the default), and the limits of
/// the defaults.
pub fn config() -> &'static Config {
    static CONFIG: OnceLock<Config> = OnceLock::new();
    CONFIG.get_or_init(|| {
        let file: PathBuf =
            std::env::temp_dir().join(format!("hashtally-server-fuzz-{}.toml", std::process::id()));
        std::fs::write(
            &file,
            "default_preset = \"strict\"\n\
             [presets.strict]\nmin_total_votes = 24\nmin_best_votes = 16\n\
             [presets.loose]\nfloor_base = 16\nfloor_density = 0.02\nfanout = 0\nmax_times = 0\n",
        )
        .expect("a file in the temporary directory");
        let args = ["--dir", "/nowhere", "--config"].map(String::from);
        let config = Config::from_args(args.into_iter().chain([file.display().to_string()]))
            .expect("a configuration")
            .expect("not a request for the usage text");
        let _ = std::fs::remove_file(&file);
        config
    })
}

/// A configuration with no presets of its own, for the targets that need none.
pub fn bare() -> Config {
    Config::new(Source::Snapshot(PathBuf::new()))
}

/// The lines of `input` split on `\n` into at most `N` parts, the last of which
/// is what remains, bytes and all.
pub fn parts<const N: usize>(input: &[u8]) -> [&[u8]; N] {
    let mut out = [&input[input.len()..]; N];
    let mut rest = input;
    for (at, slot) in out.iter_mut().enumerate() {
        if at + 1 == N {
            *slot = rest;
            break;
        }
        match rest.iter().position(|&b| b == b'\n') {
            Some(i) => {
                *slot = &rest[..i];
                rest = &rest[i + 1..];
            }
            None => {
                *slot = rest;
                rest = &rest[rest.len()..];
            }
        }
    }
    out
}

/// Bytes as text, or `None` if they are not.
pub fn text(bytes: &[u8]) -> Option<&str> {
    std::str::from_utf8(bytes).ok()
}

/// A header's bytes, or `None` if empty, which stands for no header.
pub fn header(bytes: &[u8]) -> Option<&[u8]> {
    (!bytes.is_empty()).then_some(bytes)
}
