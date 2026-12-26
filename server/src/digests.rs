//! The reference digests of the catalog served, streamed.
//!
//! One pass over the catalog's postings makes every digest, which takes
//! seconds to minutes at the design size and is the work of a blocking
//! thread, not an async one, and of at most one at a time. The digests are
//! then written as lines into chunks that a bounded channel hands to the
//! response, so the answer never exists as text in one piece: at most
//! [`CHUNKS_QUEUED`] chunks of [`CHUNK`] bytes are in memory, however many
//! references there are and however slowly the caller reads.
//!
//! A caller that goes while the pass over the postings runs does not cancel
//! it: the pass ends when its sums are made, and the next pass waits until
//! then.

use std::io::{self, Write as _};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes};
use futures_core::Stream;
use hashtally::{Catalog, Keys, ReferenceDigest, ReferenceDigests};
use tokio::sync::mpsc::{self, error::TrySendError};

use crate::App;
use crate::auth::Role;
use crate::refs::KeyTable;
use crate::source::Loaded;
use crate::uuid::Uuid;

/// The most threads a request may ask the pass to take.
pub(crate) const MAX_THREADS: usize = 64;

/// Bytes of lines a chunk of the answer holds before it is handed on: a
/// few hundred lines, big enough that the hand-off is rare and small
/// enough that a slow caller holds little.
const CHUNK: usize = 64 << 10;

/// Chunks waiting for the caller to read them.
const CHUNKS_QUEUED: usize = 4;

/// The longest the pass waits for the caller to take a chunk before it
/// gives up, so that a caller that stops reading cannot keep every later
/// pass out.
const STALL: Duration = Duration::from_secs(60);

/// More than a line is: a UUID, two 20-digit numbers and a 20-digit
/// string, with their names.
const LINE_MAX: usize = 192;

/// The catalog a pass reads and the keys that name its references.
pub(crate) enum Subject {
    /// A catalog that was loaded, with the keys it was saved with.
    Loaded(Arc<Loaded>),
    /// The catalog and keys of a node's own store, taken between two
    /// batches.
    Store(Box<(Catalog, Keys)>),
}

impl Subject {
    fn parts(&self) -> Option<(&Catalog, &Keys)> {
        match self {
            Self::Loaded(loaded) => match &loaded.keys {
                KeyTable::Saved(keys) => Some((&loaded.catalog, keys)),
                KeyTable::Live(_) => None,
            },
            Self::Store(store) => Some((&store.0, &store.1)),
        }
    }
}

/// What the pass holds on the node while it runs: there is one at a time,
/// since each takes threads from the searches and 16 bytes of sums for
/// every reference id.
#[derive(Debug)]
pub(crate) struct Running(Arc<App>);

impl Running {
    /// Take the place of the pass, or `None` if there is one running.
    pub(crate) fn start(app: &Arc<App>) -> Option<Self> {
        app.digesting
            .compare_exchange(false, true, Acquire, Relaxed)
            .ok()
            .map(|_| Self(app.clone()))
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.0.digesting.store(false, Release);
    }
}

/// The chunks of the answer as the response reads them. An error ends the
/// body as a failure, which a body that stopped early must not look like
/// an answer that is complete.
struct Chunks(mpsc::Receiver<io::Result<Bytes>>);

impl Stream for Chunks {
    type Item = Result<Bytes, io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

/// Start the pass over `subject` on a blocking thread, on up to `threads`
/// threads, and return the body its lines stream into. `running` is released
/// when the pass ends or, once its sums are made, the caller is found gone.
pub(crate) fn stream(app: &Arc<App>, subject: Subject, threads: usize, running: Running) -> Body {
    let (tx, rx) = mpsc::channel(CHUNKS_QUEUED);
    let app = app.clone();
    tokio::task::spawn_blocking(move || {
        let _running = running;
        let started = Instant::now();
        let mut passed = Pass::default();
        let outcome = match catch_unwind(AssertUnwindSafe(|| {
            write_all(&subject, threads, &tx, &mut passed)
        })) {
            Ok(Ok(())) => "complete",
            Ok(Err(Gone(why))) => why,
            Err(_) => {
                // Fails the body; a full queue may not take it, and then
                // the caller is not reading.
                let _ = tx.try_send(Err(io::Error::other("the digest pass failed")));
                "panicked"
            }
        };
        log(&app, &passed, threads, started.elapsed(), outcome);
    });
    Body::from_stream(Chunks(rx))
}

/// What a pass did, for its log line.
#[derive(Default)]
struct Pass {
    references: usize,
    /// How long the pass over the postings took.
    summed: Duration,
}

/// Why the caller is no longer being written to.
struct Gone(&'static str);

fn log(app: &App, passed: &Pass, threads: usize, took: Duration, outcome: &str) {
    let millis = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
    let fields = [
        ("role", Role::Admin.name().into()),
        ("references", passed.references.into()),
        ("threads", threads.into()),
        ("sum_ms", millis(passed.summed).into()),
        ("total_ms", millis(took).into()),
        ("outcome", outcome.into()),
    ];
    match outcome {
        "complete" => app.config.log.info("digests", &fields),
        "panicked" => app.config.log.error("digests", &fields),
        _ => app.config.log.warn("digests", &fields),
    }
}

/// Compute the digests and write them, in chunks, to `tx`.
fn write_all(
    subject: &Subject,
    threads: usize,
    tx: &mpsc::Sender<io::Result<Bytes>>,
    passed: &mut Pass,
) -> Result<(), Gone> {
    let Some((catalog, keys)) = subject.parts() else {
        return Ok(());
    };
    let started = Instant::now();
    let digests = ReferenceDigests::compute(catalog, keys, threads);
    passed.summed = started.elapsed();
    passed.references = digests.len();
    let mut chunk = Vec::with_capacity(CHUNK + LINE_MAX);
    for digest in digests.iter() {
        write_line(&mut chunk, &digest);
        if chunk.len() >= CHUNK {
            let full = std::mem::replace(&mut chunk, Vec::with_capacity(CHUNK + LINE_MAX));
            send(tx, &Bytes::from(full))?;
        }
    }
    if !chunk.is_empty() {
        send(tx, &Bytes::from(chunk))?;
    }
    Ok(())
}

/// One line: the key as a UUID, the version, the rows, and the checksum as
/// a string of decimal digits, since a JSON number loses digits above 2^53
/// in many readers and a checksum that is read wrong can read as equal.
fn write_line(out: &mut Vec<u8>, digest: &ReferenceDigest) {
    let ReferenceDigest {
        key,
        version,
        rows,
        checksum,
    } = digest;
    // Writing to a vector cannot fail.
    let _ = writeln!(
        out,
        r#"{{"key":"{}","version":{version},"rows":{rows},"checksum":"{checksum}"}}"#,
        Uuid(*key)
    );
}

/// Hand a chunk to the response, waiting for room, until the caller has
/// gone or has not read for [`STALL`].
fn send(tx: &mpsc::Sender<io::Result<Bytes>>, chunk: &Bytes) -> Result<(), Gone> {
    let give_up = Instant::now() + STALL;
    loop {
        // A clone of bytes is a count, not a copy.
        match tx.try_send(Ok(chunk.clone())) {
            Ok(()) => return Ok(()),
            Err(TrySendError::Closed(_)) => return Err(Gone("client_gone")),
            Err(TrySendError::Full(_)) => {
                if Instant::now() >= give_up {
                    return Err(Gone("stalled"));
                }
                std::thread::sleep(Duration::from_millis(2));
            }
        }
    }
}
