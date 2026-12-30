//! The log archiver on a node that leads its own log (no group): what it ships,
//! that a restart continues the archive, and that the node keeps its log while
//! the archive cannot take it.

#![cfg(unix)]
#![allow(clippy::float_cmp, reason = "gauges that hold whole numbers")]

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use hashtally_server::archive::DirArchive;
use hashtally_server::archive::log::{self, Chunk};
use hashtally_server::wal::Entry;
use hashtally_server::{ArchiveBackend, ArchiveConfig, Config, Log, Node, Source};
use http_body_util::BodyExt;
use tower::ServiceExt;

#[path = "group/certs.rs"]
mod certs;
#[path = "group/credentials.rs"]
mod credentials;

/// A directory removed at the end of the test.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "hashtally-archive-log-{name}-{}-{n}",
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

/// The rows of reference `r`: 300 hashes over 20,000, times from 100.
fn rows(r: u32) -> Vec<(u32, u32)> {
    let mut state = u64::from(r).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..300)
        .map(|i| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            ((state % 20_000) as u32, 100 + i * 30)
        })
        .collect()
}

fn key_of(r: u32) -> [u8; 16] {
    let mut key = [0xA5; 16];
    key[12..].copy_from_slice(&r.to_be_bytes());
    key
}

fn uuid(key: &[u8; 16]) -> String {
    let hex = key.iter().fold(String::new(), |mut hex, b| {
        let _ = write!(hex, "{b:02x}");
        hex
    });
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

fn body(pairs: &[(u32, u32)]) -> Vec<u8> {
    pairs
        .iter()
        .flat_map(|&(h, t)| h.to_le_bytes().into_iter().chain(t.to_le_bytes()))
        .collect()
}

/// The archive `dir` as a node's configuration names it.
fn archived(scratch: &TempDir, every: Duration) -> Config {
    let mut config = Config::new(Source::Store {
        path: scratch.path("store"),
        wal: scratch.path("wal"),
    });
    config.search_threads = 2;
    config.log = Log::off();
    config.tokens = Some(credentials::credentials().token_source());
    let mut archive = ArchiveConfig::new(ArchiveBackend::Dir(scratch.path("archive")));
    archive.log_every = every;
    config.archive = Some(archive);
    config
}

async fn get(router: &Router, path: &str) -> (StatusCode, Vec<u8>) {
    let response = router
        .clone()
        .oneshot(credentials::authorized(
            Request::get(path).body(Body::empty()).unwrap(),
        ))
        .await
        .expect("an answer");
    let status = response.status();
    (
        status,
        response
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
}

/// `PUT` reference `r`; its position in the log.
async fn put(router: &Router, r: u32) -> u64 {
    let request = Request::put(format!("/v1/refs/{}", uuid(&key_of(r))))
        .header("x-version", "1")
        .body(Body::from(body(&rows(r))))
        .unwrap();
    let response = router
        .clone()
        .oneshot(credentials::authorized(request))
        .await
        .expect("an answer");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let answer: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    answer["lsn"].as_u64().expect("a position")
}

async fn metric(router: &Router, name: &str) -> f64 {
    let (status, text) = get(router, "/metrics").await;
    assert_eq!(status, StatusCode::OK);
    String::from_utf8(text)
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
                started.elapsed() < Duration::from_secs(30),
                "timed out waiting for {}",
                $what
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }};
}

/// Every record of the archive from `from` to `to`, in order, once each.
async fn read_archive(dir: &Path, from: u64, to: u64) -> (Vec<Entry>, Vec<Chunk>) {
    let archive = DirArchive::open(dir).expect("the archive opens");
    let chunks = log::list(&archive, None).await.expect("a listing");
    let wanted = log::cover(&chunks, from, to).expect("no gap");
    let scratch = dir.join("../restore");
    std::fs::create_dir_all(&scratch).unwrap();
    let mut reader = log::Reader::new(&archive, wanted, from, to, &scratch);
    let mut entries = Vec::new();
    while let Some(batch) = reader.next_batch().await.expect("a chunk reads") {
        entries.extend(batch);
    }
    (entries, chunks)
}

/// The record of the write of reference `r`: an upsert at version 1.
fn assert_is_the_write_of(entry: &Entry, r: u32, lsn: u64) {
    assert_eq!(entry.id.index, lsn);
    assert_eq!(
        (entry.id.term, entry.id.node),
        (1, 1),
        "a node that leads its own log"
    );
    assert_eq!(entry.kind, 1, "an upsert");
    let p = &entry.payload;
    assert_eq!(p[..16], key_of(r), "its key");
    assert_eq!(
        u64::from_le_bytes(p[16..24].try_into().unwrap()),
        1,
        "its version"
    );
    assert_eq!(
        u32::from_le_bytes(p[24..28].try_into().unwrap()),
        300,
        "its rows"
    );
    assert_eq!(p[28..], body(&rows(r)), "the rows it was given");
}

#[tokio::test]
async fn a_node_ships_its_log_and_a_restart_continues_the_archive_where_it_ended() {
    let scratch = TempDir::new("restart");
    let node = Node::start(archived(&scratch, Duration::from_millis(100)))
        .await
        .expect("a node");
    let router = node.router();
    until!(
        "it leads",
        metric(&router, "hashtally_archive_log_active").await == 1.0
    );
    for r in 0..10 {
        assert_eq!(put(&router, r).await, u64::from(r) + 1);
    }
    until!(
        "the archive holds the log",
        metric(&router, "hashtally_archive_log_lsn").await == 10.0
    );
    until!(
        "nothing waits",
        metric(&router, "hashtally_archive_log_lag_entries").await == 0.0
            && metric(&router, "hashtally_archive_log_lag_seconds").await == 0.0
    );
    assert!(metric(&router, "hashtally_archive_log_uploads_total").await >= 1.0);
    assert_eq!(
        metric(&router, "hashtally_archive_log_errors_total").await,
        0.0
    );
    let (entries, _) = read_archive(&scratch.path("archive"), 1, 10).await;
    assert_eq!(entries.len(), 10);
    for (at, entry) in entries.iter().enumerate() {
        assert_is_the_write_of(entry, at as u32, at as u64 + 1);
    }
    // The stop ships what the clock had not: a write that is answered is in the archive.
    for r in 10..13 {
        put(&router, r).await;
    }
    node.stop().await;
    let (entries, chunks) = read_archive(&scratch.path("archive"), 1, 13).await;
    assert_eq!(entries.len(), 13);

    // Another run over the same files continues the archive and writes nothing twice.
    let node = Node::start(archived(&scratch, Duration::from_millis(100)))
        .await
        .expect("a node again");
    let router = node.router();
    until!(
        "it has read the archive's end",
        metric(&router, "hashtally_archive_log_lsn").await == 13.0
    );
    for r in 13..18 {
        assert_eq!(put(&router, r).await, u64::from(r) + 1);
    }
    until!(
        "the archive holds the rest",
        metric(&router, "hashtally_archive_log_lsn").await == 18.0
    );
    node.stop().await;
    let (entries, after) = read_archive(&scratch.path("archive"), 1, 18).await;
    assert_eq!(entries.len(), 18);
    for (at, entry) in entries.iter().enumerate() {
        assert_is_the_write_of(entry, at as u32, at as u64 + 1);
    }
    let mut sorted = after.clone();
    sorted.sort_by_key(|c| (c.last, c.first));
    for pair in sorted.windows(2) {
        assert_eq!(
            pair[1].first,
            pair[0].last + 1,
            "no gap and no overlap: {after:?}"
        );
    }
    assert!(after.len() > chunks.len());
}

#[tokio::test]
async fn the_log_stays_on_the_node_while_the_archive_cannot_take_it_and_goes_when_it_can() {
    let scratch = TempDir::new("retention");
    let mut config = archived(&scratch, Duration::from_millis(100));
    // A checkpoint when the node is quiet after a burst, and a log that rolls
    // every few records: without an archive the log would be purged behind it.
    config.checkpoint_entries = 5;
    config.checkpoint_every = Duration::ZERO;
    config.wal_segment_bytes = 8 << 10;
    let node = Node::start(config).await.expect("a node");
    let router = node.router();
    for r in 0..3 {
        put(&router, r).await;
    }
    until!(
        "the archive holds 3",
        metric(&router, "hashtally_archive_log_lsn").await == 3.0
    );

    // The archive goes away: its directory is a file, as a bucket that does not answer.
    let away = scratch.path("archive.away");
    std::fs::rename(scratch.path("archive"), &away).unwrap();
    std::fs::write(scratch.path("archive"), b"not a directory").unwrap();
    for r in 3..40 {
        put(&router, r).await;
    }
    until!(
        "a checkpoint covers the writes",
        metric(&router, "hashtally_checkpoint_lsn").await >= 30.0
    );
    until!(
        "the archiver sees it",
        metric(&router, "hashtally_archive_log_errors_total").await >= 1.0
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    // The log is where it was: not purged past what the archive holds.
    assert!(
        metric(&router, "hashtally_wal_first_lsn").await <= 3.0,
        "the log was purged past the archive"
    );
    assert_eq!(
        metric(&router, "hashtally_archive_log_lag_entries").await,
        37.0
    );
    assert!(metric(&router, "hashtally_archive_log_lag_seconds").await > 0.3);
    assert_eq!(metric(&router, "hashtally_archive_log_lsn").await, 3.0);

    // The archive comes back: it is shipped, and the log goes up to the checkpoint.
    std::fs::remove_file(scratch.path("archive")).unwrap();
    std::fs::rename(&away, scratch.path("archive")).unwrap();
    until!(
        "the archive holds all",
        metric(&router, "hashtally_archive_log_lsn").await == 40.0
    );
    until!(
        "the log is purged behind the checkpoint",
        metric(&router, "hashtally_wal_first_lsn").await >= 30.0
    );
    // The archiver says so once the purge it asked for is done.
    until!(
        "nothing waits",
        metric(&router, "hashtally_archive_log_lag_seconds").await == 0.0
    );
    // What was kept is what was archived: the archive reads as the writes.
    node.stop().await;
    let (entries, _) = read_archive(&scratch.path("archive"), 1, 40).await;
    assert_eq!(entries.len(), 40);
    for (at, entry) in entries.iter().enumerate() {
        assert_is_the_write_of(entry, at as u32, at as u64 + 1);
    }
}

#[tokio::test]
async fn a_node_without_an_archive_purges_as_it_always_did_and_reports_no_archive_metrics() {
    let scratch = TempDir::new("none");
    let mut config = archived(&scratch, Duration::from_millis(100));
    config.archive = None;
    config.checkpoint_entries = 5;
    config.checkpoint_every = Duration::ZERO;
    config.wal_segment_bytes = 8 << 10;
    let node = Node::start(config).await.expect("a node");
    let router = node.router();
    for r in 0..40 {
        put(&router, r).await;
    }
    until!(
        "the log is purged behind the checkpoint",
        metric(&router, "hashtally_wal_first_lsn").await >= 30.0
    );
    let (_, text) = get(&router, "/metrics").await;
    assert!(
        !String::from_utf8(text)
            .unwrap()
            .contains("hashtally_archive")
    );
    node.stop().await;
}
