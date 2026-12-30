//! Restoring a single node's archive: to the latest point, to log positions and
//! to times, each compared with a model of the writes; what a restore refuses;
//! and the command itself.
//!
//! The node is a real one (in this process), the archive a directory, and the
//! writes are known: a model kept by the writer says what the catalog holds
//! after each log position, by the rules of the specification and nothing the
//! node says. Every restore is compared with it through the reference digests
//! (key, version, distinct rows, checksum of the rows), and the restored
//! directory is verified.

#![cfg(unix)]
#![allow(clippy::float_cmp, reason = "gauges that hold whole numbers")]
#![allow(
    clippy::too_many_lines,
    reason = "each test walks one story start to end"
)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use hashtally::{CatalogStore, ReferenceDigests, verify};
use hashtally_server::archive::checkpoints;
use hashtally_server::archive::log::Chunk;
use hashtally_server::archive::{Archive, DirArchive};
use hashtally_server::drill::{self, FollowerConfig, Secret};
use hashtally_server::restore::{self, Config as Restore, Error, GRAIN, NodeDirs, Target};
use hashtally_server::{ArchiveBackend, ArchiveConfig, Config, Log, Node, Role, Source};
use http_body_util::BodyExt;
use tower::ServiceExt;

#[path = "group/certs.rs"]
mod certs;
#[allow(dead_code, reason = "the harness's client, of which this uses a part")]
#[path = "crash/client.rs"]
mod client;
#[path = "group/credentials.rs"]
mod credentials;
#[allow(dead_code, reason = "the harness's model, of which this uses a part")]
#[path = "crash/model.rs"]
mod model;
#[allow(
    dead_code,
    reason = "the harness's generator, of which this uses a part"
)]
#[path = "crash/rng.rs"]
mod rng;

use model::{Model, Op, Status, distinct, key_of, row_bytes, rows_of, uuid};
use rng::Rng;

const BINARY: &str = env!("CARGO_BIN_EXE_hashtally-server");

/// Writers that send at once, so that writes share a sync, and the keys each
/// owns: a key has one writer, so what a key holds follows from that writer's
/// answers whatever order the writers' requests reach the log in.
const WRITERS: usize = 6;
const OWN: usize = 5;
const KEYS: usize = WRITERS * OWN;

/// The keys at the front of a writer's that most of its writes go to, so that
/// they are written again and again, replaced and removed.
const HOT: usize = 2;

/// How often the archive ships the log, and how often it takes a checkpoint.
const SHIP: Duration = Duration::from_millis(60);
const CHECKPOINT: Duration = Duration::from_millis(250);
/// The least a round of writes of the fixture takes.
const ROUND: Duration = Duration::from_millis(450);

/// A directory removed at the end of the test.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "hashtally-restore-{name}-{}-{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("a fresh directory");
        Self(dir)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A node over `dir`'s `store` and `wal`, archiving into `archive`.
fn node_config(dir: &TempDir, archive: &Path) -> Config {
    let mut config = Config::new(Source::Store {
        path: dir.path("store"),
        wal: dir.path("wal"),
    });
    config.search_threads = 2;
    config.log = Log::off();
    config.tokens = Some(credentials::credentials().token_source());
    // A checkpoint every 20 writes, and the archive takes them as they come.
    config.checkpoint_entries = 20;
    config.checkpoint_every = Duration::ZERO;
    config.archive = Some(ArchiveConfig {
        checkpoint_every: CHECKPOINT,
        checkpoint_rate: 0,
        log_every: SHIP,
        // Chunks of a few writes, however fast the disk is, so that a chunk lies
        // between two checkpoints (a checkpoint is every 20 writes).
        log_bytes: 2_048,
        ..ArchiveConfig::new(ArchiveBackend::Dir(archive.to_owned()))
    });
    config
}

/// One write, as the model knows it.
#[derive(Clone, Copy, Debug)]
struct Written {
    op: Op,
    /// The log position the node answered.
    lsn: u64,
    /// Just before the request was sent, and when its answer came.
    sent: SystemTime,
    acked: SystemTime,
}

/// One writer: it chooses mostly upserts at new versions, and the rest are writes
/// that the version rule turns away, and removals.
struct Writer {
    model: Model,
    rng: Rng,
    variant: u32,
}

impl Writer {
    fn new(id: usize, seed: u64) -> Self {
        Self {
            model: Model::new(id * OWN, OWN),
            rng: Rng::stream(seed, id as u64),
            variant: 1,
        }
    }

    fn next(&mut self) -> Op {
        let base = self.model.base;
        let key = base
            + if self.rng.chance(60) {
                self.rng.below(HOT as u64) as usize
            } else {
                self.rng.below(OWN as u64) as usize
            };
        let known = self.model.get(key);
        let top = known.map_or(0, |k| k.version);
        self.variant += 1;
        let variant = self.variant;
        let behind =
            |rng: &mut Rng, version: u64| rng.between(version.saturating_sub(3).max(1), version);
        match (self.rng.below(100), known) {
            (60..=69, Some(k)) => Op::Upsert {
                key,
                version: behind(&mut self.rng, k.version),
                variant,
            },
            (70..=84, _) => Op::Remove {
                key,
                version: top + self.rng.between(1, 3),
            },
            (85..=89, Some(k)) => Op::Remove {
                key,
                version: behind(&mut self.rng, k.version),
            },
            (90..=99, Some(k)) => Op::Upsert {
                key,
                version: k.version,
                variant,
            },
            _ => Op::Upsert {
                key,
                version: top + self.rng.between(1, 3),
                variant,
            },
        }
    }
}

async fn send(router: &Router, op: Op) -> (Status, u64) {
    let key = uuid(&key_of(op.key()));
    let request = match op {
        Op::Upsert { version, .. } => Request::put(format!("/v1/refs/{key}"))
            .header("x-version", version.to_string())
            .body(Body::from(row_bytes(&op.rows())))
            .unwrap(),
        Op::Remove { version, .. } => Request::delete(format!("/v1/refs/{key}?version={version}"))
            .body(Body::empty())
            .unwrap(),
    };
    let response = router
        .clone()
        .oneshot(credentials::authorized(request))
        .await
        .expect("an answer");
    assert_eq!(response.status(), StatusCode::OK, "{op:?}");
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let answer: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    (
        Status::parse(answer["status"].as_str().expect("a status")).expect("a known status"),
        answer["lsn"].as_u64().expect("a position"),
    )
}

async fn metric(router: &Router, name: &str) -> f64 {
    let response = router
        .clone()
        .oneshot(credentials::authorized(
            Request::get("/metrics").body(Body::empty()).unwrap(),
        ))
        .await
        .expect("an answer");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(bytes.to_vec())
        .unwrap()
        .lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or_else(|| panic!("no metric {name}"))
}

macro_rules! until {
    ($what:expr, $cond:expr) => {{
        let started = Instant::now();
        loop {
            if $cond {
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(300),
                "timed out waiting for {}",
                $what
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }};
}

/// Write `count` operations from each of `writers` at once through `router`, a
/// few milliseconds apart, each as the writer's model says the node must answer
/// it. The writers, and what was written in the order of the log, which goes on
/// from position `after` with one position a write.
async fn write(
    router: &Router,
    writers: Vec<Writer>,
    count: usize,
    after: u64,
) -> (Vec<Writer>, Vec<Written>) {
    let tasks: Vec<_> = writers
        .into_iter()
        .map(|mut writer| {
            let router = router.clone();
            tokio::spawn(async move {
                let mut written = Vec::with_capacity(count);
                for _ in 0..count {
                    let op = writer.next();
                    let expected = writer.model.apply(op);
                    let sent = SystemTime::now();
                    let (status, lsn) = send(&router, op).await;
                    let acked = SystemTime::now();
                    assert_eq!(status, expected, "{op:?}");
                    written.push(Written {
                        op,
                        lsn,
                        sent,
                        acked,
                    });
                    tokio::time::sleep(Duration::from_millis(writer.rng.between(2, 12))).await;
                }
                (writer, written)
            })
        })
        .collect();
    let (mut writers, mut all) = (Vec::new(), Vec::new());
    for task in tasks {
        let (writer, written) = task.await.expect("a writer");
        writers.push(writer);
        all.extend(written);
    }
    all.sort_by_key(|w| w.lsn);
    for (at, w) in all.iter().enumerate() {
        assert_eq!(
            w.lsn,
            after + 1 + at as u64,
            "one position a write, none twice: {w:?}"
        );
    }
    (writers, all)
}

/// An archive made by a node that took `rounds` rounds of `per_writer` writes
/// from each of the writers, with the archive given the time to take a checkpoint
/// after each round, so that the checkpoints it holds lie along the workload
/// however slow the disk is. The node is stopped at the end, so that what the
/// clock had not shipped is shipped.
struct Fixture {
    dir: TempDir,
    archive: PathBuf,
    written: Vec<Written>,
    writers: Vec<Writer>,
}

async fn fixture(name: &str, rounds: usize, per_writer: usize, seed: u64) -> Fixture {
    let dir = TempDir::new(name);
    let archive = dir.path("archive");
    let node = Node::start(node_config(&dir, &archive))
        .await
        .expect("a node");
    let router = node.router();
    until!(
        "it leads",
        metric(&router, "hashtally_archive_log_active").await == 1.0
    );
    let mut writers: Vec<Writer> = (0..WRITERS).map(|id| Writer::new(id, seed)).collect();
    let mut written: Vec<Written> = Vec::new();
    let mut archived = 0.0;
    for _ in 1..=rounds {
        let round = Instant::now();
        let after = written.last().map_or(0, |w| w.lsn);
        let (taken, more) = write(&router, writers, per_writer, after).await;
        writers = taken;
        written.extend(more);
        // A checkpoint of this round: one that is past the last round's.
        until!(
            "the archive to take a checkpoint",
            metric(&router, "hashtally_archive_checkpoint_last_lsn").await > archived
        );
        archived = metric(&router, "hashtally_archive_checkpoint_last_lsn").await;
        // The rounds lie along the archive's own clock, which is what a time is
        // looked up in: a fast disk would put them all in one second, and a time
        // between two of them would not exist.
        if let Some(rest) = ROUND.checked_sub(round.elapsed()) {
            tokio::time::sleep(rest).await;
        }
    }
    let last = written.last().expect("writes").lsn;
    until!(
        "the archive holds the log",
        metric(&router, "hashtally_archive_log_lsn").await >= last as f64
    );
    node.stop().await;
    Fixture {
        dir,
        archive,
        written,
        writers,
    }
}

/// What the catalog holds after position `position`, by the model alone: the
/// digest of each live reference, as (key, version, rows, checksum), by key.
fn model_at(written: &[Written], position: u64) -> Vec<([u8; 16], u64, u64, u64)> {
    let mut model = Model::new(0, KEYS);
    for w in written.iter().take_while(|w| w.lsn <= position) {
        model.apply(w.op);
    }
    (0..KEYS)
        .filter_map(|key| {
            let known = model.get(key).filter(|k| k.live)?;
            let (rows, checksum) = distinct(&rows_of(key, known.version, known.variant));
            Some((key_of(key), known.version, rows, checksum))
        })
        .collect()
}

/// What the catalog in `dir` holds, as `model_at` gives it.
fn held(dir: &Path) -> Vec<([u8; 16], u64, u64, u64)> {
    let store = CatalogStore::open(dir).expect("the catalog opens");
    let mut digests: Vec<_> = ReferenceDigests::compute(store.catalog(), store.keys(), 1)
        .iter()
        .map(|d| (d.key, d.version, d.rows, d.checksum))
        .collect();
    digests.sort_unstable();
    digests
}

fn is_clean(dir: &Path) {
    let report = verify::dir(dir);
    assert!(report.is_clean(), "{}: {:?}", dir.display(), report.faults);
}

/// Restore `target` from the archive at `archive` into a node's directories
/// `out/store` and `out/wal`.
async fn restore_into(
    archive: &Path,
    target: Target,
    out: &Path,
) -> Result<restore::Summary, Error> {
    let mut config = Restore::new(ArchiveBackend::Dir(archive.to_owned()), target);
    config.node = Some(NodeDirs {
        store: out.join("store"),
        wal: out.join("wal"),
        node_id: None,
        vote_term: None,
    });
    restore::run(&config).await
}

/// As `restore_into`, with retention read at `now`.
async fn restore_into_at(
    archive: &Path,
    target: Target,
    out: &Path,
    now: SystemTime,
) -> Result<restore::Summary, Error> {
    let mut config = Restore::new(ArchiveBackend::Dir(archive.to_owned()), target);
    config.node = Some(NodeDirs {
        store: out.join("store"),
        wal: out.join("wal"),
        node_id: None,
        vote_term: None,
    });
    config.now = Some(now);
    restore::run(&config).await
}

/// Every object of the archive, with its size, to see that a restore changed
/// nothing.
async fn listing(archive: &Path) -> Vec<(String, u64)> {
    let archive = DirArchive::open(archive).expect("the archive opens");
    let mut all = Vec::new();
    for prefix in ["log/", "checkpoints/"] {
        all.extend(
            archive
                .list(prefix, None)
                .await
                .expect("a listing")
                .into_iter()
                .map(|o| (o.key, o.size)),
        );
    }
    all
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fifty_restores_to_random_positions_and_fifty_to_random_times_equal_the_model_and_verify_clean()
 {
    let began = Instant::now();
    let rounds = 6;
    let fixture = fixture("model", rounds, 7, 7).await;
    eprintln!("the archive was made in {:?}", began.elapsed());
    let written = &fixture.written;
    let last = written.last().unwrap().lsn;
    assert_eq!(last, 252);
    let archive = DirArchive::open(&fixture.archive).expect("the archive opens");
    let points = checkpoints::list(&archive, None).await.expect("a listing");
    assert!(
        points.len() >= 4,
        "the node archived its checkpoints: {points:?}"
    );
    let (oldest, newest) = (points[0].index, points.last().unwrap().index);
    assert!(oldest > 1 && oldest < last, "{points:?}");
    let before = listing(&fixture.archive).await;
    let out = fixture.dir.path("out");
    let mut rng = Rng::new(99);

    // The latest point: all that was written.
    let summary = restore_into(&fixture.archive, Target::Latest, &out)
        .await
        .expect("a restore");
    let restored = summary.restored.expect("restored");
    assert_eq!(restored.position.index, last);
    assert_eq!((restored.position.term, restored.position.node), (1, 1));
    assert_eq!(held(&out.join("store")), model_at(written, last));
    is_clean(&out.join("store"));
    std::fs::remove_dir_all(&out).unwrap();

    // Fifty positions: the first and last the archive can restore to, every
    // checkpoint's and its neighbours', and the rest drawn at random.
    let mut positions = vec![oldest, last, oldest + 1, newest - 1, (newest + 1).min(last)];
    positions.extend(points.iter().map(|p| p.index));
    while positions.len() < 50 {
        positions.push(rng.between(oldest, last));
    }
    let mut cheaper = 0;
    let began = Instant::now();
    for &position in &positions {
        let summary = restore_into(&fixture.archive, Target::Position(position), &out)
            .await
            .unwrap_or_else(|e| panic!("position {position}: {e}"));
        let restored = summary.restored.expect("restored");
        assert_eq!(restored.position.index, position);
        assert_eq!(summary.plan.position, position);
        assert!(
            summary.plan.point.index <= position,
            "it starts at or before the target"
        );
        assert_eq!(
            restored.entries,
            position - summary.plan.point.index,
            "each record once"
        );
        cheaper += u64::from(summary.plan.point.index > oldest);
        assert_eq!(
            held(&out.join("store")),
            model_at(written, position),
            "restored to position {position} (from the checkpoint at {})",
            summary.plan.point.index
        );
        is_clean(&out.join("store"));
        std::fs::remove_dir_all(&out).unwrap();
    }
    assert!(
        cheaper > 10,
        "restores start from the newest checkpoint before the target"
    );
    eprintln!(
        "{} restores to positions took {:?}",
        positions.len(),
        began.elapsed()
    );

    // Fifty times, on the archive's clock, from the oldest checkpoint's to the
    // newest object's, a grain past each: the first moment of each position the
    // archive came to hold, and the rest drawn at random. A time maps to the
    // furthest position the archive held a grain before it: nothing after it is
    // in, everything that was answered a shipping interval and a grain before it
    // is, and a later time never maps to an earlier position.
    let objects = archive.list("log/", None).await.expect("a listing");
    let newest_at = objects
        .iter()
        .map(|o| o.modified)
        .chain(points.iter().map(|p| p.modified))
        .max()
        .unwrap();
    let from = points[0].modified + GRAIN + ms(1);
    let span = newest_at
        .duration_since(from)
        .expect("time passes")
        .as_millis() as u64;
    assert!(span > 500, "the archive spans some time: {span} ms");
    // How long after it was answered the archive first held each write, at most:
    // the shipping interval and the upload, as this disk had them.
    let shipped: Vec<(Chunk, SystemTime)> = objects
        .iter()
        .filter_map(|o| Some((Chunk::parse(&o.key)?, o.modified)))
        .collect();
    // The positions the archive came to hold, each with when it first did. How
    // many there are is up to the disk and the clock: a round of writes that is
    // shipped at once adds one.
    let mut arrived: Vec<(SystemTime, u64)> = shipped
        .iter()
        .map(|(chunk, modified)| (*modified, chunk.last))
        .chain(points.iter().map(|p| (p.modified, p.index)))
        .collect();
    arrived.sort_unstable();
    let mut reached: BTreeMap<SystemTime, u64> = BTreeMap::new();
    let mut furthest = 0;
    for (modified, position) in arrived {
        if position > furthest {
            furthest = position;
            reached.insert(modified, position);
        }
    }
    reached.retain(|&modified, _| modified >= points[0].modified);
    assert!(
        reached.len() >= rounds,
        "each round of writes was archived by itself: {reached:?}"
    );
    let mut times: Vec<SystemTime> = reached.keys().map(|&at| at + GRAIN).collect();
    while times.len() < 49 {
        times.push(from + ms(rng.below(span)));
    }
    times.push(newest_at + GRAIN);
    times.sort();
    let archived_at = |lsn: u64| {
        shipped
            .iter()
            .filter(|(chunk, _)| chunk.last >= lsn)
            .map(|&(_, modified)| modified)
            .chain(points.iter().filter(|p| p.index >= lsn).map(|p| p.modified))
            .min()
            .expect("the archive holds every write")
    };
    let delay = written
        .iter()
        .map(|w| {
            archived_at(w.lsn)
                .duration_since(w.acked)
                .unwrap_or_default()
        })
        .max()
        .unwrap();
    eprintln!(
        "the archive held every write within {delay:?} of its answer (shipping every {SHIP:?})"
    );
    assert!(delay < Duration::from_secs(60), "{delay:?}");
    let tolerance = ms(100);
    let slack = delay + GRAIN + tolerance;
    let mut previous = 0;
    let mut spread = BTreeSet::new();
    let began = Instant::now();
    for &at in &times {
        let summary = restore_into(&fixture.archive, Target::Time(at), &out)
            .await
            .unwrap_or_else(|e| panic!("time {}: {e}", restore::time::format(at)));
        let position = summary.restored.expect("restored").position.index;
        assert!(
            position >= previous,
            "a later time is not an earlier position: {position} after {previous}"
        );
        previous = position;
        spread.insert(position);
        let newest_sent = written
            .iter()
            .take(position as usize)
            .map(|w| w.sent)
            .max()
            .unwrap();
        assert!(
            newest_sent <= at + tolerance,
            "a write sent after {} is in the restore to it (position {position})",
            restore::time::format(at)
        );
        if let Some(held_at) = summary.plan.held_at {
            assert!(
                held_at + GRAIN <= at + tolerance,
                "the object that gave the position is older than the time"
            );
        }
        let expected = written
            .iter()
            .filter(|w| w.acked + slack <= at)
            .map(|w| w.lsn)
            .max()
            .unwrap_or(0);
        assert!(
            position >= expected,
            "a write answered over {slack:?} before {} is missing (restored {position}, wanted {expected})",
            restore::time::format(at)
        );
        assert_eq!(
            held(&out.join("store")),
            model_at(written, position),
            "restored to {} (position {position})",
            restore::time::format(at)
        );
        is_clean(&out.join("store"));
        std::fs::remove_dir_all(&out).unwrap();
    }
    assert!(
        reached.values().all(|position| spread.contains(position)),
        "a restore to the moment a position arrived ends at it: {reached:?}, {spread:?}"
    );
    eprintln!(
        "{} restores to times took {:?}",
        times.len(),
        began.elapsed()
    );

    // Restoring reads the archive and changes nothing in it.
    assert_eq!(listing(&fixture.archive).await, before);
    // A plan makes nothing and costs a listing.
    let mut config = Restore::new(
        ArchiveBackend::Dir(fixture.archive.clone()),
        Target::Position(last - 3),
    );
    config.plan_only = true;
    let summary = restore::run(&config).await.expect("a plan");
    assert!(summary.restored.is_none() && !out.exists());
    assert_eq!(summary.plan.position, last - 3);
    assert_eq!(summary.plan.archive_end, last);
}

/// A copy of the archive of `from`, to break.
fn copy_archive(from: &Path, to: &Path) {
    fn copy(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap().flatten() {
            let target = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), target).unwrap();
            }
        }
    }
    copy(from, to);
}

/// Nothing a failed restore made is left.
fn nothing_left(out: &Path) {
    let left: Vec<_> = std::fs::read_dir(out)
        .map(|d| d.flatten().map(|e| e.file_name()).collect())
        .unwrap_or_default();
    assert!(
        left.is_empty(),
        "a refused restore left {left:?} in {}",
        out.display()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_refuses_each_thing_it_cannot_do_by_name_and_leaves_nothing() {
    let fixture = fixture("refusals", 5, 5, 21).await;
    let written = &fixture.written;
    let last = written.last().unwrap().lsn;
    let archive = DirArchive::open(&fixture.archive).expect("the archive opens");
    let points = checkpoints::list(&archive, None).await.expect("a listing");
    assert!(points.len() >= 3, "{points:?}");
    let out = fixture.dir.path("out");
    std::fs::create_dir_all(&out).unwrap();
    let refused =
        |result: Result<restore::Summary, Error>| result.expect_err("a refusal").to_string();

    // A target before the oldest checkpoint, by position and by time: the
    // archive's window begins there, and both positions are named.
    let oldest = points[0].index;
    let message = refused(restore_into(&fixture.archive, Target::Position(oldest - 1), &out).await);
    assert!(
        message.contains("oldest")
            && message.contains(&oldest.to_string())
            && message.contains(&(oldest - 1).to_string()),
        "{message}"
    );
    // The first time the archive held a position the oldest checkpoint is as of
    // or past: a grain after the object that gave it. A millisecond before, there
    // is nothing to restore to; at it, the position is the oldest checkpoint's or
    // past it.
    let listed = archive.list("log/", None).await.unwrap();
    let earliest = listed
        .iter()
        .filter(|o| Chunk::parse(&o.key).is_some_and(|c| c.last >= oldest))
        .map(|o| o.modified)
        .chain(points.iter().map(|p| p.modified))
        .min()
        .unwrap();
    let error = restore_into(
        &fixture.archive,
        Target::Time(earliest + GRAIN - ms(1)),
        &out,
    )
    .await
    .expect_err("early");
    assert!(matches!(error, Error::BeforeOldest { .. }), "{error}");
    assert!(error.to_string().contains("oldest"), "{error}");
    let summary = restore_into(&fixture.archive, Target::Time(earliest + GRAIN), &out)
        .await
        .expect("the first time there is something");
    assert!(summary.restored.unwrap().position.index >= oldest);
    std::fs::remove_dir_all(&out).unwrap();
    std::fs::create_dir_all(&out).unwrap();
    let error = restore_into(&fixture.archive, Target::Position(0), &out)
        .await
        .expect_err("zero");
    assert!(matches!(error, Error::BeforeOldest { .. }), "{error}");
    nothing_left(&out);

    // The archive's retention. Read twenty days on, with the defaults, every
    // checkpoint is older than the window: the newest is the anchor, the log is
    // kept from it, and what is below it is not restorable (the collector would
    // have deleted it; a restore does not start from what it would delete, and
    // does not read a log that may be gone), a time before the window least of
    // all.
    let newest = points.last().unwrap().index;
    let later = SystemTime::now() + Duration::from_hours(20 * 24);
    let error = restore_into_at(&fixture.archive, Target::Position(newest - 1), &out, later)
        .await
        .expect_err("below the only kept checkpoint");
    assert!(
        matches!(error, Error::BeforeOldest { oldest, .. } if oldest == newest),
        "{error}"
    );
    let error = restore_into_at(
        &fixture.archive,
        Target::Time(earliest + GRAIN),
        &out,
        later,
    )
    .await
    .expect_err("before the window");
    assert!(matches!(error, Error::Outside(_)), "{error}");
    assert!(error.to_string().contains("window opens"), "{error}");
    for target in [
        Target::Position(newest),
        Target::Position((newest + 1).min(last)),
        Target::Latest,
    ] {
        let summary = restore_into_at(&fixture.archive, target, &out, later)
            .await
            .expect("from the kept checkpoint on");
        let position = summary.restored.unwrap().position.index;
        assert_eq!(held(&out.join("store")), model_at(written, position));
        std::fs::remove_dir_all(&out).unwrap();
        std::fs::create_dir_all(&out).unwrap();
    }
    nothing_left(&out);

    // A target past the end: a position, and a time after the newest object.
    let error = restore_into(&fixture.archive, Target::Position(last + 1), &out)
        .await
        .expect_err("past the end");
    assert!(matches!(error, Error::PastEnd { .. }), "{error}");
    assert!(
        error.to_string().contains(&last.to_string()) && error.to_string().contains("--latest"),
        "{error}"
    );
    let late = SystemTime::now() + Duration::from_secs(3600);
    let error = restore_into(&fixture.archive, Target::Time(late), &out)
        .await
        .expect_err("late");
    assert!(matches!(error, Error::PastEnd { .. }), "{error}");
    nothing_left(&out);

    // An archive with nothing in it, and an output that is not empty.
    let empty = fixture.dir.path("empty");
    std::fs::create_dir_all(&empty).unwrap();
    let error = restore_into(&empty, Target::Latest, &out)
        .await
        .expect_err("an empty archive");
    assert!(matches!(error, Error::NoCheckpoint), "{error}");
    std::fs::create_dir_all(out.join("store")).unwrap();
    std::fs::write(out.join("store").join("file"), b"mine").unwrap();
    let error = restore_into(&fixture.archive, Target::Latest, &out)
        .await
        .expect_err("not empty");
    assert!(matches!(error, Error::Usage(_)), "{error}");
    assert_eq!(
        std::fs::read(out.join("store").join("file")).unwrap(),
        b"mine",
        "what was there stays"
    );
    std::fs::remove_dir_all(out.join("store")).unwrap();
    nothing_left(&out);

    // A gap: a chunk between two checkpoints is gone, and a restore that needs
    // it says where the log stops.
    let gap = fixture.dir.path("gap");
    copy_archive(&fixture.archive, &gap);
    let (hole, target) = points
        .windows(2)
        .find_map(|pair| {
            let (from, to) = (pair[0].index, pair[1].index);
            listed.iter().find_map(|o| {
                let chunk = Chunk::parse(&o.key)?;
                (chunk.first > from + 1 && chunk.last + 1 < to).then_some((o.key.clone(), chunk))
            })
        })
        .expect("a chunk lies inside two checkpoints");
    std::fs::remove_file(gap.join(&hole)).unwrap();
    let error = restore_into(&gap, Target::Position(target.last + 1), &out)
        .await
        .expect_err("a gap");
    match &error {
        Error::Gap { at, .. } => assert_eq!(*at, target.first, "{error}"),
        other => panic!("not a gap: {other}"),
    }
    let message = error.to_string();
    assert!(
        message.contains(&target.first.to_string())
            && message.contains(&format!("--at-position {}", target.first - 1)),
        "{message}"
    );
    nothing_left(&out);
    // What lies before the gap, and after the checkpoint past it, still restores.
    let before = target.first - 1;
    let summary = restore_into(&gap, Target::Position(before), &out)
        .await
        .expect("up to the gap");
    assert_eq!(held(&out.join("store")), model_at(written, before));
    drop(summary);
    std::fs::remove_dir_all(&out).unwrap();
    std::fs::create_dir_all(&out).unwrap();
    let past = points
        .iter()
        .find(|p| p.index > target.last)
        .expect("a checkpoint after the gap");
    let past = (past.index + 2).min(last);
    restore_into(&gap, Target::Position(past), &out)
        .await
        .expect("from the checkpoint past the gap");
    assert_eq!(held(&out.join("store")), model_at(written, past));
    std::fs::remove_dir_all(&out).unwrap();
    std::fs::create_dir_all(&out).unwrap();

    // A chunk that a restore to its last position has to read. Where a checkpoint
    // is at that position the restore is the checkpoint, and reads no log.
    let is_read = |chunk: &Chunk| points.iter().all(|p| p.index != chunk.last);

    // A diverged history: a second chunk ends where one does, with another last
    // record (the checksum in the key).
    let diverged = fixture.dir.path("diverged");
    copy_archive(&fixture.archive, &diverged);
    let victim = listed
        .iter()
        .find_map(|o| {
            Chunk::parse(&o.key)
                .filter(|c| c.first > oldest + 2 && c.last < last - 2 && is_read(c))
                .map(|c| (o.key.clone(), c))
        })
        .expect("a chunk");
    let (key, chunk) = victim;
    let twin = key
        .rsplit_once('-')
        .map(|(head, tail)| format!("{head}-{:08x}", u32::from_str_radix(tail, 16).unwrap() ^ 1))
        .unwrap();
    std::fs::copy(diverged.join(&key), diverged.join(&twin)).unwrap();
    let error = restore_into(&diverged, Target::Position(chunk.last), &out)
        .await
        .expect_err("diverged");
    assert!(matches!(error, Error::Diverged(_)), "{error}");
    assert!(
        error.to_string().contains(&chunk.last.to_string()),
        "{error}"
    );
    nothing_left(&out);

    // Two checkpoints at one position with different terms are two histories.
    let two = fixture.dir.path("two");
    copy_archive(&fixture.archive, &two);
    let point = &points[1];
    let other = checkpoints::point_key(checkpoints::Position {
        term: point.term + 1,
        node: 1,
        index: point.index,
    });
    std::fs::copy(two.join(&point.key), two.join(other)).unwrap();
    let error = restore_into(&two, Target::Position(point.index), &out)
        .await
        .expect_err("two terms");
    assert!(matches!(error, Error::Diverged(_)), "{error}");
    nothing_left(&out);

    // A damaged chunk, and a damaged file of the checkpoint: one byte changed
    // is found, and nothing is restored from it.
    let damaged = fixture.dir.path("damaged");
    copy_archive(&fixture.archive, &damaged);
    // The first chunk past the oldest checkpoint that is read, however many records
    // the archive's chunks came to hold.
    let (chunk_key, chunk_last) = listed
        .iter()
        .filter_map(|o| Some((o.key.clone(), Chunk::parse(&o.key)?)))
        .filter(|(_, chunk)| chunk.last > oldest && is_read(chunk))
        .map(|(key, chunk)| (key, chunk.last))
        .min_by_key(|(_, last)| *last)
        .expect("a chunk just after the oldest checkpoint");
    let mut bytes = std::fs::read(damaged.join(&chunk_key)).unwrap();
    let at = bytes.len() / 2;
    bytes[at] ^= 0x40;
    std::fs::write(damaged.join(&chunk_key), bytes).unwrap();
    let error = restore_into(&damaged, Target::Position(chunk_last), &out)
        .await
        .expect_err("a damaged chunk");
    assert!(
        matches!(error, Error::Log(_) | Error::Replay(_) | Error::Diverged(_)),
        "{error}"
    );
    nothing_left(&out);

    let corrupt = fixture.dir.path("corrupt");
    copy_archive(&fixture.archive, &corrupt);
    std::fs::create_dir_all(fixture.dir.path("scratch")).unwrap();
    let described = checkpoints::describe(&archive, &points[0].key, &fixture.dir.path("scratch"))
        .await
        .unwrap();
    let file = described
        .files
        .iter()
        .max_by_key(|f| f.bytes)
        .expect("files");
    let path = corrupt.join(&file.key);
    let mut bytes = std::fs::read(&path).unwrap();
    let at = bytes.len() / 3;
    bytes[at] ^= 0x01;
    std::fs::write(&path, bytes).unwrap();
    let error = restore_into(&corrupt, Target::Position(oldest + 3), &out)
        .await
        .expect_err("a damaged file");
    assert!(
        matches!(error, Error::Damaged { .. } | Error::Checkpoint(_)),
        "{error}"
    );
    nothing_left(&out);
}

/// Run the restore command with `args`: its exit code, stdout and stderr.
fn command(args: &[&str]) -> (Option<i32>, Vec<serde_json::Value>, String) {
    let output = Command::new(BINARY)
        .arg("restore")
        .args(args)
        .output()
        .expect("the command runs");
    let lines = String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter(|l| l.starts_with('{'))
        .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("a line of JSON: {l}: {e}")))
        .collect();
    (
        output.status.code(),
        lines,
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

fn event<'a>(lines: &'a [serde_json::Value], name: &str) -> &'a serde_json::Value {
    lines
        .iter()
        .find(|l| l["event"] == name)
        .unwrap_or_else(|| panic!("no {name} in {lines:?}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_is_lost_is_restored_by_the_command_and_continues_its_archive() {
    let fixture = fixture("lost", 4, 5, 5).await;
    let written = fixture.written.clone();
    let last = written.last().unwrap().lsn;
    let archive = fixture.archive.display().to_string();
    let dir = &fixture.dir;
    let (store, wal) = (dir.path("store"), dir.path("wal"));

    // The node is lost: its disk is gone, the archive is what is left.
    std::fs::remove_dir_all(&store).unwrap();
    std::fs::remove_dir_all(&wal).unwrap();

    // The usage a command line cannot be read as is exit code 2, with the usage.
    let (code, _, stderr) = command(&["--archive-dir", &archive, "--latest"]);
    assert_eq!(code, Some(2));
    assert!(
        stderr.contains("an output") && stderr.contains("usage:"),
        "{stderr}"
    );
    let (code, lines, _) = command(&["--help"]);
    assert_eq!(code, Some(0));
    assert_eq!(lines, Vec::<serde_json::Value>::new());
    // A restore to a position the archive cannot give is exit code 1, and says why.
    let (code, _, stderr) = command(&[
        "--archive-dir",
        &archive,
        "--at-position",
        "1",
        "--store",
        store.to_str().unwrap(),
        "--wal",
        wal.to_str().unwrap(),
    ]);
    assert_eq!(code, Some(1));
    assert!(stderr.contains("oldest"), "{stderr}");
    assert!(!store.exists() && !wal.exists(), "nothing was made");
    // A plan names the checkpoint and the chunks, and makes nothing.
    let (code, lines, stderr) = command(&["--archive-dir", &archive, "--latest", "--plan"]);
    assert_eq!(code, Some(0), "{stderr}");
    let planned = event(&lines, "restore_planned");
    assert_eq!(planned["position"], last);
    assert!(planned["checkpoint"].as_u64().unwrap() <= last);
    assert!(!store.exists() && !wal.exists());

    // The latest point.
    let (code, lines, stderr) = command(&[
        "--archive-dir",
        &archive,
        "--latest",
        "--store",
        store.to_str().unwrap(),
        "--wal",
        wal.to_str().unwrap(),
    ]);
    assert_eq!(code, Some(0), "{stderr}");
    let restored = event(&lines, "restored");
    assert_eq!(restored["index"], last);
    assert_eq!(restored["group"], false);
    for step in [
        "restore_planned",
        "restore_downloaded",
        "restore_replayed",
        "restore_saved",
    ] {
        event(&lines, step);
    }
    assert_eq!(held(&store), model_at(&written, last));
    is_clean(&store);

    // The node starts over what was restored, holds what it held, and its next
    // write is the next position: the archive continues where it ended.
    let node = Node::start(node_config(dir, &fixture.archive))
        .await
        .expect("a node");
    let router = node.router();
    until!(
        "the archiver has read the archive's end",
        metric(&router, "hashtally_archive_log_lsn").await >= last as f64
    );
    assert_eq!(metric(&router, "hashtally_archive_log_blocked").await, 0.0);
    let writers = fixture.writers;
    let (_, more) = write(&router, writers, 8, last).await;
    let end = more.last().unwrap().lsn;
    assert_eq!(more[0].lsn, last + 1);
    until!(
        "the archive holds what the restored node wrote",
        metric(&router, "hashtally_archive_log_lsn").await >= end as f64
    );
    node.stop().await;
    let all: Vec<Written> = written.iter().chain(&more).copied().collect();

    // And the archive restores to all of it: the history is one.
    std::fs::remove_dir_all(&store).unwrap();
    std::fs::remove_dir_all(&wal).unwrap();
    restore_into(&fixture.archive, Target::Latest, &dir.path("again"))
        .await
        .expect("a restore");
    assert_eq!(held(&dir.path("again").join("store")), model_at(&all, end));
    let middle = last + 20;
    restore_into(
        &fixture.archive,
        Target::Position(middle),
        &dir.path("middle"),
    )
    .await
    .expect("a restore");
    assert_eq!(
        held(&dir.path("middle").join("store")),
        model_at(&all, middle)
    );
}

// ------------------------------------------------------------------- the drill

/// A node of this test's own, in a process: it serves a copy of a fixture's
/// store and log, over TLS, with this process's credentials, and has no archive,
/// so what it holds is what the fixture's node held when it stopped. It is what
/// the drill holds a restore to.
struct Live {
    child: std::process::Child,
    addr: std::net::SocketAddr,
    ca: PathBuf,
}

impl Live {
    fn start(fixture: &Fixture, name: &str) -> Self {
        Self::start_with(fixture, name, &[])
    }

    fn start_with(fixture: &Fixture, name: &str, extra: &[&str]) -> Self {
        let (store, wal) = (
            fixture.dir.path(&format!("{name}-store")),
            fixture.dir.path(&format!("{name}-wal")),
        );
        copy_archive(&fixture.dir.path("store"), &store);
        copy_archive(&fixture.dir.path("wal"), &wal);
        let creds = fixture.dir.path(&format!("{name}-creds"));
        let mut child = Command::new(BINARY)
            .args([
                "--store",
                store.to_str().unwrap(),
                "--wal",
                wal.to_str().unwrap(),
            ])
            .args(["--listen", "127.0.0.1:0", "--search-threads", "2"])
            .args(credentials::credentials().flags(&creds))
            .args(extra)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::inherit())
            .spawn()
            .expect("the node");
        let stdout = child.stdout.take().unwrap();
        let (send, listening) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            use std::io::BufRead as _;
            for line in std::io::BufReader::new(stdout)
                .lines()
                .map_while(Result::ok)
            {
                if let Ok(event) = serde_json::from_str::<serde_json::Value>(&line)
                    && event["event"] == "listening"
                    && let Some(addr) = event["addr"].as_str().and_then(|a| a.parse().ok())
                {
                    let _ = send.send(addr);
                }
            }
        });
        let addr = listening
            .recv_timeout(Duration::from_secs(60))
            .expect("the node listens");
        let ca = creds.join("ca.pem");
        std::fs::write(&ca, credentials::credentials().ca_pem()).unwrap();
        Self { child, addr, ca }
    }

    fn url(&self) -> String {
        format!("https://{}", self.addr)
    }

    /// Write one more reference through the node: its position moves on.
    fn write_one(&self, n: usize) {
        let mut client =
            client::Client::connect(self.addr, Duration::from_secs(30)).expect("a connection");
        let key = uuid(&key_of(n));
        let path = format!("/v1/refs/{key}");
        let bearer = credentials::bearer_for("PUT", &path).unwrap();
        let rows: Vec<(u32, u32)> = (0..40u32).map(|i| (i * 977 + 5, i * 3)).collect();
        let answer = client
            .send(
                "PUT",
                &path,
                &[("authorization", bearer), ("x-version", "9999".to_owned())],
                &row_bytes(&rows),
            )
            .expect("an answer");
        assert_eq!(
            answer.status,
            200,
            "{}",
            String::from_utf8_lossy(&answer.body)
        );
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn token_file(dir: &TempDir, name: &str, role: Role) -> PathBuf {
    let path = dir.path(name);
    std::fs::write(&path, credentials::credentials().token(role, 0)).unwrap();
    path
}

/// A drill of `archive` against `live`, restoring inside the fixture's scratch.
fn drill_config(fixture: &Fixture, archive: &Path, live: &Live) -> drill::Config {
    let scratch = fixture.dir.path("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    let mut config = drill::Config::new(
        ArchiveBackend::Dir(archive.to_owned()),
        FollowerConfig {
            url: live.url(),
            ca: Some(live.ca.clone()),
            admin_token: Secret(credentials::credentials().token(Role::Admin, 0).to_owned()),
            search_token: Secret(credentials::credentials().token(Role::Search, 0).to_owned()),
        },
        scratch,
    );
    config.seed = 3;
    config.threads = 2;
    config.patience = Duration::from_secs(10);
    config.attempts = 2;
    config
}

/// The digest lines of a model's catalog, hashed as the drill hashes them.
fn model_sha256(digests: &[([u8; 16], u64, u64, u64)]) -> String {
    let mut sorted = digests.to_vec();
    sorted.sort_unstable();
    let mut text = String::new();
    for (key, version, rows, checksum) in sorted {
        writeln!(
            text,
            r#"{{"key":"{}","version":{version},"rows":{rows},"checksum":"{checksum}"}}"#,
            uuid(&key)
        )
        .unwrap();
    }
    ring::digest::digest(&ring::digest::SHA256, text.as_bytes())
        .as_ref()
        .iter()
        .fold(String::new(), |mut out, b| {
            write!(out, "{b:02x}").unwrap();
            out
        })
}

/// A copy of the fixture's archive without its newest checkpoint, so that the latest
/// point is a checkpoint and a tail of the log (a real archive always has one: the
/// log is shipped every ten seconds and a checkpoint every fifteen minutes).
async fn tailed(fixture: &Fixture, name: &str) -> PathBuf {
    let copy = fixture.dir.path(name);
    copy_archive(&fixture.archive, &copy);
    let archive = DirArchive::open(&copy).unwrap();
    let points = checkpoints::list(&archive, None).await.unwrap();
    std::fs::remove_file(copy.join(&points.last().unwrap().key)).unwrap();
    copy
}

fn drilled(verdict: &drill::Verdict) -> String {
    serde_json::to_string_pretty(verdict).unwrap()
}

fn restore_named<'a>(verdict: &'a drill::Verdict, name: &str) -> &'a drill::Restore {
    verdict
        .restores
        .iter()
        .find(|r| r.name == name)
        .unwrap_or_else(|| panic!("no restore {name}: {}", drilled(verdict)))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_drill_holds_the_latest_point_to_a_live_node_and_a_random_point_to_itself_and_both_to_the_model()
 {
    let fixture = fixture("drill", 5, 6, 11).await;
    let written = &fixture.written;
    let last = written.last().unwrap().lsn;
    let live = Live::start(&fixture, "live");
    let archived = tailed(&fixture, "archive-tail").await;
    let before = listing(&archived).await;
    let mut config = drill_config(&fixture, &archived, &live);
    config.edges = true;
    let verdict = drill::run(&config).await;
    assert!(verdict.pass, "{}", drilled(&verdict));
    assert!(verdict.failures.is_empty(), "{}", drilled(&verdict));
    assert_eq!(verdict.seed, 3);

    // The latest point: the end of the archive, the live node's own digests and
    // searches, and the model's.
    let latest = restore_named(&verdict, "latest");
    assert_eq!(latest.position, Some(last), "{}", drilled(&verdict));
    assert_eq!(latest.compared_with, Some("follower"));
    assert!(
        latest.chunks > 0 && latest.operations > Some(0),
        "a tail of the log was replayed: {latest:?}"
    );
    let digests = latest.digests.as_ref().expect("digests");
    assert!(digests.equal() && digests.lines > 0, "{digests:?}");
    assert_eq!(digests.sha256, model_sha256(&model_at(written, last)));
    let searches = latest.searches.as_ref().expect("searches");
    assert_eq!((searches.run, searches.equal), (50, 50), "{searches:?}");
    assert!(
        searches.with_candidates > 0 && searches.found_source > 0,
        "{searches:?}"
    );
    assert!(latest.restore_ms.is_some() && latest.serve_ms.is_some() && latest.phases.is_some());
    assert!(latest.peak_rss_mib.is_none_or(|mib| mib > 0));
    for restore in &verdict.restores {
        assert_eq!(
            restore.checks.verifier.status,
            drill::Status::Pass,
            "{}",
            drilled(&verdict)
        );
        assert_eq!(restore.checks.position.status, drill::Status::Pass);
        assert_eq!(restore.checks.time.status, drill::Status::Pass);
        assert_eq!(restore.checks.restore.status, drill::Status::Pass);
    }

    // The random point: restored from two checkpoints, which agree, and agree
    // with the model; the second starts from an older checkpoint.
    let random = restore_named(&verdict, "random");
    let older = restore_named(&verdict, "random_older_base");
    let position = random.position.expect("a position");
    assert_eq!(older.position, Some(position));
    assert!(older.checkpoint < random.checkpoint, "{random:?} {older:?}");
    assert!(older.chunks >= random.chunks);
    assert_eq!(random.compared_with, Some("older_checkpoint"));
    assert_eq!(random.checks.digests.status, drill::Status::Pass);
    assert_eq!(random.checks.searches.status, drill::Status::Pass);
    assert_eq!(
        random.digests.as_ref().unwrap().sha256,
        model_sha256(&model_at(written, position))
    );

    // What the collector must keep: the oldest position of the window, equal to
    // the model. (Every checkpoint of this archive is in the window, so none is
    // kept by the daily or the monthly rule alone.)
    let archive = DirArchive::open(&archived).unwrap();
    let points = checkpoints::list(&archive, None).await.unwrap();
    let oldest = restore_named(&verdict, "oldest_of_window");
    assert_eq!(oldest.position, Some(points[0].index));
    assert_eq!(
        oldest.digests.as_ref().unwrap().sha256,
        model_sha256(&model_at(written, points[0].index))
    );
    assert!(!verdict.restores.iter().any(|r| r.name == "newest_daily"));

    // The archive is as it was, and what the drill made is gone.
    assert_eq!(listing(&archived).await, before);
    nothing_left(&fixture.dir.path("scratch"));

    // The command: one line of JSON on standard output, progress on standard
    // error, exit code 0; the position can be named.
    let scratch = fixture.dir.path("scratch");
    let (admin, search) = (
        token_file(&fixture.dir, "admin", Role::Admin),
        token_file(&fixture.dir, "search", Role::Search),
    );
    let output = Command::new(BINARY)
        .arg("drill")
        .arg("--no-record")
        .args(["--archive-dir", archived.to_str().unwrap()])
        .args(["--follower", &live.url(), "--ca", live.ca.to_str().unwrap()])
        .args(["--admin-token-file", admin.to_str().unwrap()])
        .args(["--search-token-file", search.to_str().unwrap()])
        .args(["--scratch", scratch.to_str().unwrap()])
        .args([
            "--position",
            &(points[1].index + 2).to_string(),
            "--searches",
            "12",
            "--threads",
            "2",
        ])
        .output()
        .expect("the command runs");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stdout}\n{stderr}");
    assert_eq!(stdout.lines().count(), 1, "{stdout}");
    let json: serde_json::Value = serde_json::from_str(stdout.trim()).expect("one JSON object");
    assert_eq!(json["pass"], true, "{json}");
    assert_eq!(json["event"], "drill");
    assert_eq!(json["restores"][1]["position"], points[1].index + 2);
    assert_eq!(json["restores"][0]["searches"]["run"], 12);
    assert!(
        stderr.contains("drill_started") && stderr.contains("restore_planned"),
        "{stderr}"
    );
    nothing_left(&scratch);

    // The restore command takes the checkpoint to start from, and says what it
    // would do; a position no kept checkpoint is at is refused by name.
    let (code, lines, stderr) = command(&[
        "--archive-dir",
        archived.to_str().unwrap(),
        "--at-position",
        &(points[2].index + 1).to_string(),
        "--from-checkpoint",
        &points[0].index.to_string(),
        "--plan",
    ]);
    assert_eq!(code, Some(0), "{stderr}");
    assert_eq!(
        event(&lines, "restore_planned")["checkpoint"],
        points[0].index
    );
    let (code, _, stderr) = command(&[
        "--archive-dir",
        archived.to_str().unwrap(),
        "--latest",
        "--from-checkpoint",
        &(points[0].index + 1).to_string(),
        "--plan",
    ]);
    assert_eq!(code, Some(1), "{stderr}");
    assert!(
        stderr.contains("keeps no checkpoint at that position"),
        "{stderr}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_drill_searches_with_the_live_nodes_presets_when_it_is_given_its_file() {
    let fixture = fixture("drill-presets", 4, 6, 15).await;
    // A node with presets of its own: a floor of two votes and what a candidate
    // reports, none of which a node without the file has. Its file also says
    // what the drill must leave out: a source, a group and an archive.
    let file = fixture.dir.path("node.toml");
    std::fs::write(
        &file,
        "default_preset = \"strict\"\nmin_floor = 2\n\n[presets.strict]\nmin_total_votes = 2\nsecond_peak = true\nnear_bins = 3\n\n\
         [presets.loose]\nmin_total_votes = 2\n",
    )
    .unwrap();
    let live = Live::start_with(&fixture, "live", &["--config", file.to_str().unwrap()]);
    let archived = tailed(&fixture, "archive-tail").await;

    let mut config = drill_config(&fixture, &archived, &live);
    config.node_config = Some(file.clone());
    config.preset = Some("strict".into());
    let verdict = drill::run(&config).await;
    assert!(verdict.pass, "{}", drilled(&verdict));
    let searches = restore_named(&verdict, "latest").searches.as_ref().unwrap();
    assert_eq!((searches.run, searches.equal), (50, 50), "{searches:?}");
    assert!(searches.with_candidates > 0);

    // Without the file the restored side does not know the preset, and the two
    // sides do not answer alike: the drill says so rather than passing.
    let mut config = drill_config(&fixture, &archived, &live);
    config.preset = Some("strict".into());
    let verdict = drill::run(&config).await;
    assert!(!verdict.pass, "{}", drilled(&verdict));
    let latest = restore_named(&verdict, "latest");
    assert_eq!(
        latest.checks.searches.status,
        drill::Status::Fail,
        "{}",
        drilled(&verdict)
    );
    assert_eq!(latest.checks.digests.status, drill::Status::Pass);
    nothing_left(&fixture.dir.path("scratch"));
}

/// The last chunk of the log of the archive at `archive`.
async fn last_chunk(archive: &Path) -> PathBuf {
    let listed = DirArchive::open(archive)
        .unwrap()
        .list("log/", None)
        .await
        .unwrap();
    let newest = listed
        .into_iter()
        .filter_map(|o| Some((Chunk::parse(&o.key)?.last, o.key)))
        .max()
        .unwrap();
    archive.join(newest.1)
}

fn failure_named<'a>(verdict: &'a drill::Verdict, prefix: &str) -> &'a str {
    verdict
        .failures
        .iter()
        .find(|f| f.starts_with(prefix))
        .unwrap_or_else(|| panic!("no failure {prefix}: {}", drilled(verdict)))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_drill_fails_on_a_damaged_chunk_a_missing_checkpoint_a_digest_that_differs_a_node_that_moved_and_a_slow_restore()
 {
    let fixture = fixture("drill-fails", 5, 6, 11).await;
    let live = Live::start(&fixture, "live");
    let scratch = fixture.dir.path("scratch");

    // A damaged chunk: one flipped byte in the last chunk of the log, which the
    // latest point reads. The restore names it, and the drill fails, by exit code
    // too.
    let damaged = tailed(&fixture, "damaged").await;
    let chunk = last_chunk(&damaged).await;
    let mut bytes = std::fs::read(&chunk).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0x40;
    std::fs::write(&chunk, bytes).unwrap();
    let verdict = drill::run(&drill_config(&fixture, &damaged, &live)).await;
    assert!(!verdict.pass, "{}", drilled(&verdict));
    let failure = failure_named(&verdict, "latest.restore: ");
    eprintln!("{failure}");
    assert!(
        failure.contains("chunk") || failure.contains("checksum") || failure.contains("damaged"),
        "{failure}"
    );
    nothing_left(&scratch);
    let (admin, search) = (
        token_file(&fixture.dir, "admin", Role::Admin),
        token_file(&fixture.dir, "search", Role::Search),
    );
    let output = Command::new(BINARY)
        .arg("drill")
        .arg("--no-record")
        .args(["--archive-dir", damaged.to_str().unwrap()])
        .args(["--follower", &live.url(), "--ca", live.ca.to_str().unwrap()])
        .args(["--admin-token-file", admin.to_str().unwrap()])
        .args(["--search-token-file", search.to_str().unwrap()])
        .args(["--scratch", scratch.to_str().unwrap(), "--threads", "2"])
        .output()
        .expect("the command runs");
    assert_eq!(
        output.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let json: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("a verdict even when it failed");
    assert_eq!(json["pass"], false);
    assert!(
        json["failures"][0]
            .as_str()
            .unwrap()
            .starts_with("latest.restore: "),
        "{json}"
    );

    // A missing checkpoint, twice over: every description gone (nothing to start
    // from), and one object that the newest checkpoint names gone.
    let bare = fixture.dir.path("bare");
    copy_archive(&fixture.archive, &bare);
    std::fs::remove_dir_all(bare.join("checkpoints").join("points")).unwrap();
    let verdict = drill::run(&drill_config(&fixture, &bare, &live)).await;
    assert!(
        !verdict.pass && verdict.restores.is_empty(),
        "{}",
        drilled(&verdict)
    );
    assert!(
        failure_named(&verdict, "archive: ").contains("no archived checkpoint"),
        "{}",
        drilled(&verdict)
    );

    let holed = tailed(&fixture, "holed").await;
    let archive = DirArchive::open(&holed).unwrap();
    let points = checkpoints::list(&archive, None).await.unwrap();
    let described = std::fs::read(holed.join(&points.last().unwrap().key)).unwrap();
    let description: serde_json::Value = serde_json::from_slice(&described).unwrap();
    let object = description["files"][0]["key"]
        .as_str()
        .expect("a file of the checkpoint")
        .to_owned();
    std::fs::remove_file(holed.join(&object)).unwrap();
    let verdict = drill::run(&drill_config(&fixture, &holed, &live)).await;
    assert!(!verdict.pass, "{}", drilled(&verdict));
    let failure = failure_named(&verdict, "latest.restore: ");
    eprintln!("{failure}");
    assert_eq!(
        restore_named(&verdict, "latest").checks.digests.status,
        drill::Status::Skipped
    );

    // A digest that differs: the live node holds another catalog at the same
    // position. The comparison counts the lines that differ, and the searches.
    let other = self::fixture("drill-other", 5, 6, 12).await;
    let different = Live::start(&other, "live");
    let verdict = drill::run(&drill_config(&fixture, &fixture.archive, &different)).await;
    assert!(!verdict.pass, "{}", drilled(&verdict));
    let latest = restore_named(&verdict, "latest");
    assert_eq!(
        latest.checks.digests.status,
        drill::Status::Fail,
        "{}",
        drilled(&verdict)
    );
    assert!(latest.digests.as_ref().unwrap().differing > 0);
    assert_eq!(
        latest.checks.searches.status,
        drill::Status::Fail,
        "{}",
        drilled(&verdict)
    );
    assert!(failure_named(&verdict, "latest.digests: ").contains("keys differ"));
    // The restore itself, and the random point, are fine.
    assert_eq!(latest.checks.verifier.status, drill::Status::Pass);
    assert_eq!(
        restore_named(&verdict, "random").failures(),
        Vec::<String>::new()
    );

    // A live node that took a write since: the restore is of an older position,
    // and cannot be compared; it is made again, and the verdict says why.
    live.write_one(3);
    let verdict = drill::run(&drill_config(&fixture, &fixture.archive, &live)).await;
    assert!(!verdict.pass, "{}", drilled(&verdict));
    let failure = failure_named(&verdict, "latest.digests: ");
    assert!(
        failure.contains("takes writes") && failure.contains("beyond"),
        "{failure}"
    );
    assert_eq!(
        verdict
            .restores
            .iter()
            .filter(|r| r.name == "latest")
            .count(),
        1,
        "the restores that were beaten by a write are not verdicts"
    );

    // A restore that takes longer than the limit.
    let quick = Live::start(&fixture, "quick");
    let mut config = drill_config(&fixture, &fixture.archive, &quick);
    config.max_restore = Duration::ZERO;
    let verdict = drill::run(&config).await;
    assert!(!verdict.pass, "{}", drilled(&verdict));
    for name in ["latest", "random", "random_older_base"] {
        assert_eq!(
            restore_named(&verdict, name).checks.time.status,
            drill::Status::Fail,
            "{name}"
        );
        failure_named(&verdict, &format!("{name}.time: "));
    }
    nothing_left(&scratch);
}

// ------------------------------------------------------------- measurement

/// What a process holds, in KiB, from its `/proc/<pid>/status`.
struct Memory {
    /// The most it has held in all (`VmHWM`).
    hwm: u64,
    /// Anonymous memory now: what it has allocated.
    anon: u64,
    /// File-backed pages now: mapped files, which the kernel can drop.
    file: u64,
}

fn memory_of(status: &str) -> Option<Memory> {
    let text = std::fs::read_to_string(status).ok()?;
    let field = |name: &str| -> Option<u64> {
        text.lines()
            .find_map(|l| l.strip_prefix(name)?.strip_prefix(':'))?
            .trim()
            .strip_suffix("kB")?
            .trim()
            .parse()
            .ok()
    };
    Some(Memory {
        hwm: field("VmHWM")?,
        anon: field("RssAnon")?,
        file: field("RssFile")?,
    })
}

/// What a restore costs on a store of size, and where the time goes. Run it by
/// hand on a release build, and see the README's "Restore":
///
/// `cargo test --release --test restore -- --ignored --nocapture restore_cost`
///
/// `RESTORE_REFS` references of 4,150 rows are checkpointed and archived,
/// `RESTORE_TAIL` more are written after that checkpoint (the log a restore
/// replays), `RESTORE_RUNS` restores are timed, and the rows' hashes are drawn from
/// `RESTORE_HASHES` values (4 M: a real catalog's postings share its hashes). `RESTORE_KEEP`
/// names a directory the archive is copied to, to restore from by hand.
///
/// The node that makes the archive lives in this process and is the larger part of its memory:
/// it peaks at 0.86 GiB for 5,000 references, 1.5 GiB for 18,000 and 1.9 GiB for 31,000 (the
/// restore is a process of its own, measured by its `/proc` file), so the sizes the README
/// reports fit a 4 GiB limit; `RESTORE_HASHES=4294967296` (every hash distinct) takes 1.7 times
/// the memory for the same postings. The archive is a directory on the
/// same disk, its files warm in the page cache: the download is a local copy, so
/// what it says is the cost of the restore's own work, not of a network.
#[test]
#[ignore = "a measurement"]
fn restore_cost() {
    let env = |name: &str, default: usize| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    };
    let (refs, tail, runs) = (
        env("RESTORE_REFS", 4_000),
        env("RESTORE_TAIL", 1_000),
        env("RESTORE_RUNS", 3),
    );
    // The values the rows' hashes are drawn from: the library keeps about 24 bytes of
    // heap for each distinct hash of each segment, so the memory of the node that makes
    // the archive, and of a restore, follows this and not the postings alone.
    let hashes = env("RESTORE_HASHES", 1 << 22) as u64;
    // `RESTORE_DRILL=1`: the drill is run on the archive too, against a node that
    // holds the same catalog, and its times are reported.
    let drilling = std::env::var("RESTORE_DRILL").is_ok();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let dir = TempDir::new("cost");
    let archive = dir.path("archive");

    // The archive, made by a node that takes the writes in batches of 50.
    let rows = |n: usize| -> Vec<u8> {
        let mut state = (n as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut body = Vec::with_capacity(4_150 * 8);
        for i in 0..4_150u32 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            // 4M distinct hashes, shared by the references as a real catalog's are:
            // 4 to 6 bytes a row, as the 2-billion-row catalog's 8.65 GB is.
            body.extend_from_slice(
                &((u64::from((state >> 16) as u32) % hashes) as u32).to_le_bytes(),
            );
            body.extend_from_slice(&(i * 30).to_le_bytes());
        }
        body
    };
    let made = runtime.block_on(async {
        let mut config = node_config(&dir, &archive);
        // The drill needs a second checkpoint to start a random point from.
        config.checkpoint_entries = if drilling {
            (refs / 2).max(1) as u64
        } else {
            refs as u64
        };
        config.checkpoint_every = Duration::ZERO;
        config.max_write_body = 16 << 20;
        config.archive = Some(ArchiveConfig {
            checkpoint_every: Duration::from_millis(200),
            checkpoint_rate: 0,
            log_every: Duration::from_secs(1),
            ..ArchiveConfig::new(ArchiveBackend::Dir(archive.clone()))
        });
        let node = Node::start(config).await.expect("a node");
        let router = node.router();
        until!(
            "it leads",
            metric(&router, "hashtally_archive_log_active").await == 1.0
        );
        let started = Instant::now();
        let mut written = 0usize;
        let mut halfway = !drilling;
        while written < refs + tail {
            // A drill starts a random point from the checkpoint before the newest,
            // so the archive holds one of the first half.
            if !halfway && written >= refs / 2 {
                until!(
                    "the archive holds the first half's checkpoint",
                    metric(&router, "hashtally_archive_checkpoint_last_lsn").await
                        >= (refs / 2) as f64
                );
                halfway = true;
            }
            // The checkpoint is of the first `refs` writes: the archive takes it
            // before any of the tail is written, so that the restore has a tail to
            // replay however fast the node writes.
            if written == refs && tail > 0 {
                until!(
                    "the archive holds the checkpoint",
                    metric(&router, "hashtally_archive_checkpoint_last_lsn").await >= refs as f64
                );
            }
            let end = if written < refs { refs } else { refs + tail };
            let upto = (written + 50).min(end);
            let mut body = Vec::new();
            for n in written..upto {
                let mut key = [0x5Au8; 16];
                key[12..].copy_from_slice(&(n as u32).to_be_bytes());
                body.push(1);
                body.extend_from_slice(&key);
                body.extend_from_slice(&1u64.to_le_bytes());
                body.extend_from_slice(&4_150u32.to_le_bytes());
                body.extend_from_slice(&rows(n));
            }
            let response = router
                .clone()
                .oneshot(credentials::authorized(
                    Request::post("/v1/refs:batch")
                        .body(Body::from(body))
                        .unwrap(),
                ))
                .await
                .expect("an answer");
            assert_eq!(response.status(), StatusCode::OK);
            let _ = response.into_body().collect().await.unwrap();
            written = upto;
        }
        let wrote = started.elapsed();
        until!(
            "the archive holds the checkpoint",
            metric(&router, "hashtally_archive_checkpoint_last_lsn").await >= refs as f64
        );
        until!(
            "the archive holds the log",
            metric(&router, "hashtally_archive_log_lsn").await >= (refs + tail) as f64
        );
        node.stop().await;
        wrote
    });
    eprintln!("archive made: {refs} references + {tail} more, written in {made:?}");
    if let Some(m) = memory_of("/proc/self/status") {
        eprintln!(
            "the node's process peaked at {:.0} MiB (anonymous now {:.0})",
            m.hwm as f64 / 1024.0,
            m.anon as f64 / 1024.0
        );
    }
    if let Ok(keep) = std::env::var("RESTORE_KEEP") {
        // The archive is left where it can be restored from again by hand.
        let _ = std::fs::remove_dir_all(&keep);
        assert!(
            Command::new("cp")
                .args(["-a", &archive.display().to_string(), &keep])
                .status()
                .expect("cp")
                .success()
        );
    }
    // The node's store and log are not needed again, unless a drill is to be run
    // against a node that starts from them.
    if !drilling {
        let _ = std::fs::remove_dir_all(dir.path("store"));
        let _ = std::fs::remove_dir_all(dir.path("wal"));
    }

    let args = |out: &Path| -> Vec<String> {
        vec![
            "--archive-dir".into(),
            archive.display().to_string(),
            // The node's stop took a last checkpoint at the end, which would leave
            // nothing to replay: the target is just before it, so that a restore
            // starts from the checkpoint at `refs` and replays the tail.
            "--at-position".into(),
            (refs + tail - 1).to_string(),
            "--store".into(),
            out.join("store").display().to_string(),
            "--wal".into(),
            out.join("wal").display().to_string(),
        ]
    };
    let plan_args = {
        let mut a = args(&dir.path("plan"));
        a.push("--plan".into());
        a
    };
    let (code, lines, stderr) = command(&plan_args.iter().map(String::as_str).collect::<Vec<_>>());
    assert_eq!(code, Some(0), "{stderr}");
    let planned = event(&lines, "restore_planned");
    eprintln!(
        "plan: position {} from the checkpoint at {}: {} files, {:.1} MiB; {} chunks, {:.1} MiB of log",
        planned["position"],
        planned["checkpoint"],
        planned["checkpoint_files"],
        planned["checkpoint_bytes"].as_f64().unwrap() / 1_048_576.0,
        planned["chunks"],
        planned["log_bytes"].as_f64().unwrap() / 1_048_576.0,
    );

    let mut totals = Vec::new();
    for run in 0..runs {
        let out = dir.path(&format!("run{run}"));
        let started = Instant::now();
        let mut child = Command::new(BINARY)
            .arg("restore")
            .args(args(&out))
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("the command runs");
        let pid = child.id();
        let (mut peak, mut anon, mut mapped) = (0u64, 0u64, 0u64);
        let mut timeline = String::new();
        let mut next_mark = Duration::ZERO;
        let status = loop {
            if let Some(m) = memory_of(&format!("/proc/{pid}/status")) {
                peak = peak.max(m.hwm);
                anon = anon.max(m.anon);
                mapped = mapped.max(m.file);
                if started.elapsed() >= next_mark {
                    next_mark += Duration::from_secs(2);
                    let _ = write!(
                        timeline,
                        " {}s:{}/{}",
                        started.elapsed().as_secs(),
                        m.anon / 1024,
                        m.file / 1024
                    );
                }
            }
            if let Some(status) = child.try_wait().expect("a wait") {
                break status;
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        let wall = started.elapsed();
        assert!(status.success());
        let mut text = String::new();
        std::io::Read::read_to_string(child.stdout.as_mut().unwrap(), &mut text).unwrap();
        let lines: Vec<serde_json::Value> = text
            .lines()
            .filter_map(|l| serde_json::from_str(l).ok())
            .collect();
        let downloaded = event(&lines, "restore_downloaded");
        let replayed = event(&lines, "restore_replayed");
        let saved = event(&lines, "restore_saved");
        let restored = event(&lines, "restored");
        eprintln!(
            "run {run}: wall {wall:?}, total {} ms | plan {} | download {} ({} files, {:.1} MiB) | verify {} | open {} | replay {} (log download {} / apply {}; {} operations) | save {} ({:.1} MiB written) | verify {} ({:.1} MiB) | peak RSS {:.0} MiB (anonymous {:.0}, file-backed {:.0}; catalog {:.0} MiB)",
            restored["total_ms"],
            planned["ms"],
            downloaded["ms"],
            downloaded["files"],
            downloaded["bytes"].as_f64().unwrap() / 1_048_576.0,
            replayed["verify_ms"],
            replayed["open_ms"],
            replayed["replay_ms"],
            replayed["log_download_ms"],
            replayed["apply_ms"],
            replayed["operations"],
            saved["save_ms"],
            saved["bytes_written"].as_f64().unwrap() / 1_048_576.0,
            saved["verify_ms"],
            saved["verified_bytes"].as_f64().unwrap() / 1_048_576.0,
            peak as f64 / 1024.0,
            anon as f64 / 1024.0,
            mapped as f64 / 1024.0,
            saved["verified_bytes"].as_f64().unwrap() / 1_048_576.0,
        );
        eprintln!("  anonymous/file-backed MiB every 2 s:{timeline}");
        let phase =
            |lines: &serde_json::Value| format!("{}/{}", lines["anon_mib"], lines["rss_mib"]);
        eprintln!(
            "  allocated/resident MiB after download {}, replay {}, save {}; peak {}",
            phase(downloaded),
            phase(replayed),
            phase(saved),
            restored["peak_rss_mib"]
        );
        totals.push(wall.as_secs_f64());
        let _ = std::fs::remove_dir_all(&out);
    }
    let mean = totals.iter().sum::<f64>() / totals.len() as f64;
    let spread = totals.iter().copied().fold(f64::MIN, f64::max)
        - totals.iter().copied().fold(f64::MAX, f64::min);
    eprintln!("wall time over {runs} runs: mean {mean:.2} s, spread {spread:.2} s");
    // What a restore may take (the specification's promise is 30 minutes, for a
    // catalog of 2 billion rows; a job that measures a smaller one sets less).
    let limit = env("RESTORE_LIMIT_SECONDS", 1_800) as f64;
    for (run, total) in totals.iter().enumerate() {
        assert!(
            *total < limit,
            "run {run} took {total:.1} s against a limit of {limit} s"
        );
    }
    eprintln!("every run took less than the limit of {limit} s");
    if drilling {
        drill_cost(&runtime, dir, archive);
    }
}

/// The drill, run once on the archive the benchmark made, against a node that
/// starts from the store and the log of the node that made it: what it costs,
/// restore by restore and beyond the restores.
fn drill_cost(runtime: &tokio::runtime::Runtime, dir: TempDir, archive: PathBuf) {
    let fixture = Fixture {
        dir,
        archive,
        written: Vec::new(),
        writers: Vec::new(),
    };
    let archive = fixture.archive.clone();
    let live = Live::start(&fixture, "live");
    let mut config = drill_config(&fixture, &archive, &live);
    config.threads = 4;
    config.edges = true;
    config.patience = Duration::from_secs(120);
    let verdict = runtime.block_on(drill::run(&config));
    for restore in &verdict.restores {
        let digests = restore.digests.as_ref();
        eprintln!(
            "drill {}: position {:?} from {:?} ({} chunks), restore {:?} ms {:?}, serve {:?} ms, compare {:?} ms, peak RSS {:?} MiB, {:?} references, {:?} postings, {} digest lines, checks: {}",
            restore.name,
            restore.position,
            restore.checkpoint,
            restore.chunks,
            restore.restore_ms,
            restore.phases,
            restore.serve_ms,
            restore.compare_ms,
            restore.peak_rss_mib,
            restore.live_references,
            restore.postings,
            digests.map_or(0, |d| d.lines),
            serde_json::to_string(&restore.checks).unwrap(),
        );
    }
    eprintln!(
        "drill: pass {}, total {} ms against a limit of {} s; failures {:?}",
        verdict.pass, verdict.total_ms, verdict.limit_seconds, verdict.failures
    );
}
