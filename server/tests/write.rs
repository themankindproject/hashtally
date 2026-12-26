//! The write routes driven directly, against a node that writes its store:
//! what each write answers, what lookups, searches and digests see after
//! it, and what a node that restarts finds in its log.

#![cfg(unix)]

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use hashtally::{CatalogStore, Key, ReferenceDigest};
use hashtally_server::wal::{self, LogId, Wal};
use hashtally_server::{Config, Log, Node, Source};
use http_body_util::BodyExt;
use serde_json::{Value, json};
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
        let dir =
            std::env::temp_dir().join(format!("hashtally-write-{name}-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("a fresh directory");
        Self(dir)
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

/// A clip of reference `r` heard 40 frames into it, with noise.
fn clip(r: u32) -> Vec<(u32, u32)> {
    let mut out: Vec<(u32, u32)> = rows(r).into_iter().map(|(h, t)| (h, t - 40)).collect();
    out.extend((0..100u32).map(|i| (20_000 + i, i)));
    out
}

/// The key of reference `r`.
fn key_of(r: u32) -> Key {
    let mut key = [0xA5; 16];
    key[12..].copy_from_slice(&r.to_be_bytes());
    key
}

/// A key as a UUID string, written independently of the server.
fn uuid(key: &Key) -> String {
    let mut hex = String::new();
    for byte in key {
        write!(hex, "{byte:02x}").expect("a string takes text");
    }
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

/// A node that writes the store `scratch/store`, logging to `scratch/wal`.
fn writer(scratch: &Path) -> Config {
    let mut config = Config::new(Source::Store {
        path: scratch.join("store"),
        wal: scratch.join("wal"),
    });
    config.search_threads = 2;
    config.log = Log::off();
    config.tokens = Some(credentials::credentials().token_source());
    config
}

async fn send(router: &Router, request: Request<Body>) -> (StatusCode, Value) {
    let request = credentials::authorized(request);
    let response = router.clone().oneshot(request).await.expect("an answer");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("the body")
        .to_bytes();
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
    };
    (status, value)
}

/// `PUT` the rows at `version`; the status word and the log position.
async fn put(router: &Router, r: u32, version: u64, pairs: &[(u32, u32)]) -> (String, u64) {
    let request = Request::put(format!("/v1/refs/{}", uuid(&key_of(r))))
        .header("x-version", version.to_string())
        .body(Body::from(body(pairs)))
        .unwrap();
    written(send(router, request).await)
}

/// `DELETE` at `version`; the status word and the log position.
async fn remove(router: &Router, r: u32, version: u64) -> (String, u64) {
    let request = Request::delete(format!("/v1/refs/{}?version={version}", uuid(&key_of(r))))
        .body(Body::empty())
        .unwrap();
    written(send(router, request).await)
}

fn written((status, answer): (StatusCode, Value)) -> (String, u64) {
    assert_eq!(status, StatusCode::OK, "{answer}");
    let object = answer.as_object().expect("an object");
    assert_eq!(object.len(), 2, "status and lsn only: {answer}");
    (
        answer["status"].as_str().expect("a status").to_owned(),
        answer["lsn"].as_u64().expect("a position"),
    )
}

/// A batch body, written as the API describes it.
#[derive(Default)]
struct BatchBody(Vec<u8>);

impl BatchBody {
    fn op(mut self, tag: u8, r: u32, version: u64, pairs: &[(u32, u32)]) -> Self {
        self.0.push(tag);
        self.0.extend_from_slice(&key_of(r));
        self.0.extend_from_slice(&version.to_le_bytes());
        self.0
            .extend_from_slice(&u32::try_from(pairs.len()).unwrap().to_le_bytes());
        self.0.extend(body(pairs));
        self
    }

    fn upsert(self, r: u32, version: u64, pairs: &[(u32, u32)]) -> Self {
        self.op(1, r, version, pairs)
    }

    fn remove(self, r: u32, version: u64) -> Self {
        self.op(2, r, version, &[])
    }
}

async fn batch(router: &Router, batch: BatchBody) -> (StatusCode, Value) {
    let request = Request::post("/v1/refs:batch")
        .body(Body::from(batch.0))
        .unwrap();
    send(router, request).await
}

async fn lookup(router: &Router, r: u32) -> (StatusCode, Value) {
    let request = Request::get(format!("/v1/refs/{}", uuid(&key_of(r))))
        .body(Body::empty())
        .unwrap();
    send(router, request).await
}

/// What a search finds when the clip is of no reference the node has.
const NONE: [&str; 0] = [];

/// The keys of the candidates of a search for `pairs` that have at least
/// 100 votes: the references the clip is truly from.
async fn found(router: &Router, pairs: &[(u32, u32)]) -> (Vec<String>, Value) {
    let request = Request::post("/v1/search")
        .body(Body::from(body(pairs)))
        .unwrap();
    let (status, answer) = send(router, request).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    let keys = answer["candidates"]
        .as_array()
        .expect("candidates")
        .iter()
        .filter(|c| c["votes"].as_u64() >= Some(100))
        .map(|c| c["key"].as_str().expect("a key").to_owned())
        .collect();
    (keys, answer["lsn"].clone())
}

/// Every write is answered by its version: an upsert adds a key, replaces
/// an older version and ignores the same or an older one; a removal leaves
/// the key known at its version, so that a late write is ignored. Lookups
/// and searches see each change once it is answered.
#[tokio::test(flavor = "multi_thread")]
async fn each_write_is_answered_by_its_version() {
    let scratch = TempDir::new("versions");
    let node = Node::start(writer(&scratch.0)).await.expect("a node");
    let router = node.router();
    let key = uuid(&key_of(0));

    assert_eq!(put(&router, 0, 10, &rows(0)).await, ("added".into(), 1));
    assert_eq!(put(&router, 0, 10, &rows(0)).await, ("ignored".into(), 2));
    assert_eq!(put(&router, 0, 9, &rows(0)).await, ("ignored".into(), 3));
    let (keys, lsn) = found(&router, &clip(0)).await;
    assert_eq!((keys, lsn), (vec![key.clone()], json!(3)));

    // A later version replaces the rows: the clip of the old ones is gone.
    assert_eq!(put(&router, 0, 11, &rows(1)).await, ("replaced".into(), 4));
    let (status, reference) = lookup(&router, 0).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        reference,
        json!({"key": key, "live": true, "version": 11, "rows": 300, "lsn": 4})
    );
    assert_eq!(found(&router, &clip(1)).await.0, std::slice::from_ref(&key));
    assert_eq!(found(&router, &clip(0)).await.0, NONE);

    // A removal of the version the key has is ignored; a later one removes.
    assert_eq!(remove(&router, 0, 11).await, ("ignored".into(), 5));
    assert_eq!(remove(&router, 0, 12).await, ("removed".into(), 6));
    let (_, reference) = lookup(&router, 0).await;
    assert_eq!(
        reference,
        json!({"key": key, "live": false, "version": 12, "rows": null, "lsn": 6})
    );
    assert_eq!(found(&router, &clip(1)).await.0, NONE);

    // A write that arrives late, at the removal's version, stays out.
    assert_eq!(put(&router, 0, 12, &rows(0)).await, ("ignored".into(), 7));
    assert_eq!(put(&router, 0, 13, &rows(0)).await, ("added".into(), 8));
    assert_eq!(found(&router, &clip(0)).await.0, [key]);

    // A key the node never had is recorded as removed.
    assert_eq!(remove(&router, 1, 5).await, ("removed".into(), 9));
    assert_eq!(lookup(&router, 1).await.1["version"], 5);
    assert_eq!(put(&router, 1, 5, &rows(1)).await, ("ignored".into(), 10));
    assert_eq!(put(&router, 1, 6, &rows(1)).await, ("added".into(), 11));
    node.stop().await;
}

/// A row sent twice is held once, and the count of rows says so.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_sent_twice_is_held_once() {
    let scratch = TempDir::new("twice");
    let node = Node::start(writer(&scratch.0)).await.expect("a node");
    let router = node.router();
    let mut pairs = rows(0);
    pairs.extend(rows(0).into_iter().take(50));
    pairs.reverse();
    assert_eq!(put(&router, 0, 1, &pairs).await.0, "added");
    assert_eq!(lookup(&router, 0).await.1["rows"], 300);
    node.stop().await;
}

/// A batch is applied in order, each operation answered as its own write
/// would be, at consecutive positions of the log.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_answers_each_operation_in_order() {
    let scratch = TempDir::new("batch");
    let node = Node::start(writer(&scratch.0)).await.expect("a node");
    let router = node.router();
    let body = BatchBody::default()
        .upsert(1, 1, &rows(1))
        .upsert(2, 1, &rows(2))
        .upsert(1, 1, &rows(3))
        .remove(2, 2)
        .remove(3, 1)
        .upsert(2, 3, &rows(2));
    let (status, answer) = batch(&router, body).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    let results: Vec<(String, u64)> = answer["results"]
        .as_array()
        .expect("results")
        .iter()
        .map(|r| {
            (
                r["status"].as_str().unwrap().to_owned(),
                r["lsn"].as_u64().unwrap(),
            )
        })
        .collect();
    let words = ["added", "added", "ignored", "removed", "removed", "added"];
    let want: Vec<(String, u64)> = words
        .iter()
        .zip(1..)
        .map(|(w, l)| ((*w).to_owned(), l))
        .collect();
    assert_eq!(results, want);
    assert_eq!(found(&router, &clip(1)).await.0, [uuid(&key_of(1))]);
    assert_eq!(found(&router, &clip(2)).await.0, [uuid(&key_of(2))]);
    assert_eq!(found(&router, &clip(3)).await.0, NONE);
    node.stop().await;
}

/// A batch with one operation wrong applies none of them, and takes no
/// place in the log.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_that_is_wrong_applies_nothing() {
    let scratch = TempDir::new("wrong");
    let node = Node::start(writer(&scratch.0)).await.expect("a node");
    let router = node.router();
    assert_eq!(put(&router, 0, 1, &rows(0)).await, ("added".into(), 1));
    let mut cut = BatchBody::default()
        .upsert(1, 1, &rows(1))
        .upsert(2, 1, &rows(2));
    cut.0.truncate(cut.0.len() - 3);
    let empty_upsert = BatchBody::default()
        .upsert(1, 1, &rows(1))
        .upsert(2, 1, &[]);
    let rows_on_removal = BatchBody::default().remove(1, 1).op(2, 2, 1, &rows(2)[..1]);
    let unknown = BatchBody::default().remove(1, 1).op(9, 2, 1, &[]);
    for (wrong, what) in [
        (cut, "operation 1 (at byte 2429) is cut short"),
        (
            empty_upsert,
            "operation 1 (at byte 2429) is an upsert without rows",
        ),
        (
            rows_on_removal,
            "operation 1 (at byte 29) is a removal with 1 rows",
        ),
        (unknown, "operation 1 (at byte 29) has tag 9"),
    ] {
        let (status, answer) = batch(&router, wrong).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{answer}");
        let error = answer["error"].as_str().expect("an error");
        assert!(error.starts_with(what), "{error}");
    }
    assert_eq!(lookup(&router, 1).await.0, StatusCode::NOT_FOUND);
    assert_eq!(put(&router, 3, 1, &rows(3)).await, ("added".into(), 2));
    node.stop().await;
}

/// A store that holds a catalog already, as the import leaves one, is
/// served and written from where it stands.
#[tokio::test(flavor = "multi_thread")]
async fn a_store_with_a_catalog_is_served_and_written() {
    let scratch = TempDir::new("existing");
    let mut store = CatalogStore::create(scratch.0.join("store")).expect("a store");
    for r in 0..4 {
        store.upsert(key_of(r), 100, rows(r)).expect("an upsert");
    }
    assert!(store.remove_key(key_of(3), 200).expect("a removal"));
    store.save().expect("a save");
    drop(store);
    let node = Node::start(writer(&scratch.0)).await.expect("a node");
    let router = node.router();
    assert_eq!(
        lookup(&router, 1).await.1,
        json!({"key": uuid(&key_of(1)), "live": true, "version": 100, "rows": 300, "lsn": 0})
    );
    assert_eq!(lookup(&router, 3).await.1["live"], false);
    assert_eq!(found(&router, &clip(2)).await.0, [uuid(&key_of(2))]);
    assert_eq!(put(&router, 1, 100, &rows(9)).await, ("ignored".into(), 1));
    assert_eq!(put(&router, 3, 200, &rows(3)).await, ("ignored".into(), 2));
    assert_eq!(put(&router, 1, 101, &rows(9)).await, ("replaced".into(), 3));
    assert_eq!(found(&router, &clip(9)).await.0, [uuid(&key_of(1))]);
    node.stop().await;
}

/// A node that stops and starts again serves what it was written: the same
/// lookups, searches and digests, and the next write takes the next
/// position. (It checkpoints as it stops; a start after a crash replays the
/// log, see `checkpoints_drop_the_log_and_a_crash_replays_only_what_follows`.)
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_node_serves_what_it_was_written() {
    let scratch = TempDir::new("restart");
    let node = Node::start(writer(&scratch.0)).await.expect("a node");
    let router = node.router();
    for r in 0..6 {
        put(&router, r, 1, &rows(r)).await;
    }
    put(&router, 2, 2, &rows(7)).await;
    remove(&router, 4, 2).await;
    let (status, _) = batch(
        &router,
        BatchBody::default().upsert(8, 1, &rows(8)).remove(0, 5),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let before = state(&router).await;
    node.stop().await;

    let node = Node::start(writer(&scratch.0)).await.expect("a node again");
    let router = node.router();
    assert_eq!(state(&router).await, before);
    assert_eq!(put(&router, 9, 1, &rows(9)).await, ("added".into(), 11));
    node.stop().await;
}

/// What a node shows of references 0 to 9: each lookup, the keys each clip
/// finds, and the digests.
async fn state(router: &Router) -> Vec<Value> {
    let mut seen = Vec::new();
    for r in 0..10 {
        seen.push(lookup(router, r).await.1);
        seen.push(json!(found(router, &clip(r)).await));
    }
    let request = Request::get("/v1/admin/digests")
        .body(Body::empty())
        .unwrap();
    seen.push(send(router, request).await.1);
    seen
}

/// The digests of a node that writes are those of its live references as
/// written: the distinct rows, their checksum and the version.
#[tokio::test(flavor = "multi_thread")]
async fn the_digests_follow_the_writes() {
    let scratch = TempDir::new("digests");
    let node = Node::start(writer(&scratch.0)).await.expect("a node");
    let router = node.router();
    put(&router, 0, 1, &rows(0)).await;
    put(&router, 1, 1, &rows(1)).await;
    put(&router, 1, 2, &rows(2)).await;
    put(&router, 2, 1, &rows(2)).await;
    remove(&router, 2, 2).await;
    let request = Request::get("/v1/admin/digests")
        .body(Body::empty())
        .unwrap();
    let request = credentials::authorized(request);
    let response = router.clone().oneshot(request).await.expect("an answer");
    assert_eq!(response.status(), StatusCode::OK);
    let text = response.into_body().collect().await.unwrap().to_bytes();
    let lines: Vec<Value> = std::str::from_utf8(&text)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let digest = |r: u32, version: u64, from: u32| {
        let distinct: BTreeSet<(u32, u32)> = rows(from).into_iter().collect();
        let checksum = distinct.iter().fold(0u64, |sum, &(h, t)| {
            sum.wrapping_add(ReferenceDigest::row_checksum(h, t))
        });
        json!({"key": uuid(&key_of(r)), "version": version, "rows": distinct.len(), "checksum": checksum.to_string()})
    };
    assert_eq!(lines, [digest(0, 1, 0), digest(1, 2, 2)]);
    node.stop().await;
}

/// Writes sent at once from many tasks are each answered once, at
/// positions that are all different, and every one is applied.
#[tokio::test(flavor = "multi_thread")]
async fn writes_at_once_are_each_answered_and_applied() {
    let scratch = TempDir::new("concurrent");
    let node = Node::start(writer(&scratch.0)).await.expect("a node");
    let router = node.router();
    let tasks: Vec<_> = (0..8u32)
        .map(|t| {
            let router = router.clone();
            tokio::spawn(async move {
                let mut answers = Vec::new();
                for i in 0..25 {
                    let r = t * 25 + i;
                    answers.push(put(&router, r, 1, &rows(r)[..20]).await);
                }
                answers
            })
        })
        .collect();
    let mut positions = BTreeSet::new();
    for task in tasks {
        for (status, lsn) in task.await.expect("a task") {
            assert_eq!(status, "added");
            assert!(positions.insert(lsn), "position {lsn} twice");
        }
    }
    assert_eq!(positions, (1..=200).collect());
    for r in 0..200 {
        let (status, reference) = lookup(&router, r).await;
        assert_eq!((status, &reference["rows"]), (StatusCode::OK, &json!(20)));
    }
    node.stop().await;
}

/// A node that serves a catalog another process writes refuses writes,
/// and says where they go.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_reads_refuses_writes() {
    let scratch = TempDir::new("reader");
    let mut store = CatalogStore::create(scratch.0.join("catalog")).expect("a store");
    store.upsert(key_of(0), 1, rows(0)).expect("an upsert");
    store.save().expect("a save");
    let mut config = Config::new(Source::Dir {
        path: scratch.0.join("catalog"),
        sync_from: None,
    });
    config.log = Log::off();
    config.tokens = Some(credentials::credentials().token_source());
    let node = Node::start(config).await.expect("a node");
    let request = Request::put(format!("/v1/refs/{}", uuid(&key_of(0))))
        .header("x-version", "2")
        .body(Body::from(body(&rows(0))))
        .unwrap();
    let (status, answer) = send(&node.router(), request).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(
        answer["error"].as_str().unwrap().contains("--store"),
        "{answer}"
    );
    node.stop().await;
}

/// Merges left to the merge thread, writes held back while one runs, and
/// the write buffer change nothing a lookup, a search or the digests show:
/// a node that builds a segment for each reference and merges on its apply
/// thread, one whose limit sends nearly every merge elsewhere, one that
/// also holds writes back past two segments, and one that buffers, given
/// the same writes, agree; and every write is answered.
#[tokio::test(flavor = "multi_thread")]
async fn merges_on_their_own_thread_change_nothing_a_reader_sees() {
    let scratch = TempDir::new("merges");
    let mut nodes = Vec::new();
    for (name, limit, segments, buffer) in [
        ("inline", 0, 0, 0),
        ("deferred", 300, 0, 0),
        ("held", 300, 2, 0),
        ("buffered", 300, 2, 100),
    ] {
        let dir = scratch.0.join(name);
        std::fs::create_dir_all(&dir).expect("a directory");
        let mut config = writer(&dir);
        config.merge_limit = limit;
        config.max_segments = segments;
        config.buffer_postings = buffer;
        nodes.push(Node::start(config).await.expect("a node"));
    }
    for node in &nodes {
        let router = node.router();
        for r in 0..120u32 {
            put(&router, r, 1, &rows(r)[..40]).await;
            if r % 7 == 6 {
                remove(&router, r - 3, 2).await;
            }
            if r % 11 == 10 {
                put(&router, r - 5, 3, &rows(r + 500)[..40]).await;
            }
        }
    }
    let digests = |router: Router| async move {
        let request = Request::get("/v1/admin/digests")
            .body(Body::empty())
            .unwrap();
        send(&router, request).await
    };
    let inline = nodes[0].router();
    for (node, name) in nodes[1..].iter().zip(["deferred", "held", "buffered"]) {
        let other = node.router();
        for r in 0..120 {
            assert_eq!(
                lookup(&inline, r).await,
                lookup(&other, r).await,
                "{name}: reference {r}"
            );
        }
        for r in (0..120).chain(500..620) {
            let pairs = &rows(r)[..40];
            assert_eq!(
                found(&inline, pairs).await.0,
                found(&other, pairs).await.0,
                "{name}: clip {r}"
            );
        }
        assert_eq!(
            digests(inline.clone()).await,
            digests(other).await,
            "{name}"
        );
    }
    for node in nodes {
        node.stop().await;
    }
}

/// Log lines kept in memory, to read back.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Captured {
    /// The fields of the first event named `name`.
    fn event(&self, name: &str) -> Value {
        let text = String::from_utf8(self.0.lock().unwrap().clone()).unwrap();
        text.lines()
            .map(|line| serde_json::from_str::<Value>(line).expect("a JSON line"))
            .find(|line| line["event"] == name)
            .unwrap_or_else(|| panic!("no {name} event in:\n{text}"))
    }
}

/// The value of the metric `name` (without labels) the node reports: a
/// count or a log position.
async fn metric(router: &Router, name: &str) -> u64 {
    let request = credentials::authorized(Request::get("/metrics").body(Body::empty()).unwrap());
    let response = router.clone().oneshot(request).await.unwrap();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let text = String::from_utf8(body.to_vec()).unwrap();
    text.lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' '))
        .unwrap_or_else(|| panic!("no metric {name}"))
        .parse()
        .expect("a number")
}

/// After some writes the node reports the batches it took and the syncs that
/// made them durable, and where its log stands: every figure here follows from
/// the writes made, so that a count that drifted would show.
#[tokio::test(flavor = "multi_thread")]
async fn the_metrics_report_the_batches_the_syncs_and_the_log() {
    use hashtally_server::ops::{HEAD_LEN, ROW_LEN};

    /// What a record adds to the log besides its payload: its head, in bytes.
    const RECORD_HEAD: u64 = 33;
    /// A segment file's header.
    const SEGMENT_HEADER: u64 = 20;

    let scratch = TempDir::new("write-metrics");
    let node = Node::start(writer(&scratch.0)).await.expect("a node");
    let router = node.router();
    for name in [
        "hashtally_applied_lsn",
        "hashtally_wal_appended_lsn",
        "hashtally_wal_durable_lsn",
        "hashtally_wal_bytes",
        "hashtally_write_batch_operations_count",
        "hashtally_write_batch_bytes_count",
        "hashtally_wal_sync_batches_count",
        "hashtally_wal_sync_bytes_count",
        "hashtally_wal_fdatasync_seconds_count",
    ] {
        assert_eq!(metric(&router, name).await, 0, "{name} before any write");
    }
    // The log holds nothing and starts at 1.
    assert_eq!(metric(&router, "hashtally_wal_first_lsn").await, 1);

    // Six batches of eight operations: four upserts of one reference each,
    // a batch of two upserts and a removal, and a removal.
    for r in 0..4 {
        put(&router, r, 1, &rows(r)).await;
    }
    let (status, answer) = batch(
        &router,
        BatchBody::default()
            .upsert(4, 1, &rows(4))
            .upsert(5, 1, &rows(5))
            .remove(0, 2),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    let (_, last) = remove(&router, 1, 2).await;
    assert_eq!(last, 8);
    let (batches, operations, upserts) = (6u64, 8u64, 6u64);

    // What each batch is as sent: a tag, a head and the rows; and as logged:
    // the tag moves into the record's head.
    let upsert = (1 + HEAD_LEN + rows(0).len() * ROW_LEN) as u64;
    let removal = (1 + HEAD_LEN) as u64;
    let sent = upserts * upsert + (operations - upserts) * removal;
    let logged = sent + operations * (RECORD_HEAD - 1);
    assert_eq!(
        metric(&router, "hashtally_write_batch_bytes_sum").await,
        sent
    );
    assert_eq!(
        metric(&router, "hashtally_write_batch_bytes_count").await,
        batches
    );
    assert_eq!(
        metric(&router, "hashtally_write_batch_operations_sum").await,
        operations
    );
    assert_eq!(
        metric(&router, "hashtally_write_batch_operations_count").await,
        batches
    );
    // Five batches of one operation, one of three; the buckets are cumulative.
    let operations_le =
        |le: &str| format!("hashtally_write_batch_operations_bucket{{le=\"{le}\"}}");
    assert_eq!(metric(&router, &operations_le("1")).await, 5);
    assert_eq!(metric(&router, &operations_le("4")).await, 6);
    assert_eq!(metric(&router, &operations_le("+Inf")).await, 6);
    // Every record of the six batches went through a sync, however they
    // were grouped: the sums are what was written, the counts are the syncs.
    assert_eq!(
        metric(&router, "hashtally_wal_sync_batches_sum").await,
        batches
    );
    assert_eq!(
        metric(&router, "hashtally_wal_sync_bytes_sum").await,
        logged
    );
    let syncs = metric(&router, "hashtally_wal_sync_batches_count").await;
    assert!((1..=batches).contains(&syncs), "{syncs} syncs");
    assert_eq!(
        metric(&router, "hashtally_wal_sync_bytes_count").await,
        syncs
    );
    assert_eq!(
        metric(&router, "hashtally_wal_fdatasync_seconds_count").await,
        syncs
    );
    // The batches as the apply thread waited for them: one each.
    assert_eq!(
        metric(&router, "hashtally_wal_sync_seconds_count").await,
        batches
    );

    // Everything is appended, durable and applied at the last position the
    // writes were answered with, and the log is one segment.
    for name in [
        "hashtally_applied_lsn",
        "hashtally_wal_appended_lsn",
        "hashtally_wal_durable_lsn",
    ] {
        assert_eq!(metric(&router, name).await, last, "{name}");
    }
    assert_eq!(metric(&router, "hashtally_wal_first_lsn").await, 1);
    assert_eq!(
        metric(&router, "hashtally_wal_bytes").await,
        SEGMENT_HEADER + logged
    );
    node.stop().await;
}

/// A node that only reads has no log and no position to report.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_without_a_log_reports_none() {
    let scratch = TempDir::new("read-only-metrics");
    let dir = scratch.0.join("catalog");
    let mut store = CatalogStore::create(&dir).expect("a store");
    store.set_spill_postings(0);
    store.upsert(key_of(0), 1, rows(0)).expect("an upsert");
    store.save().expect("a save");
    let mut config = Config::new(Source::Dir {
        path: dir,
        sync_from: None,
    });
    config.search_threads = 1;
    config.log = Log::off();
    config.tokens = Some(credentials::credentials().token_source());
    let node = Node::start(config).await.expect("a node");
    let router = node.router();
    let request = credentials::authorized(Request::get("/metrics").body(Body::empty()).unwrap());
    let response = router.clone().oneshot(request).await.unwrap();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let text = String::from_utf8(body.to_vec()).unwrap();
    for name in [
        "hashtally_applied_lsn",
        "hashtally_wal_appended_lsn",
        "hashtally_wal_durable_lsn",
        "hashtally_wal_first_lsn",
        "hashtally_wal_bytes",
    ] {
        assert!(!text.contains(name), "{name} on a node without a log");
    }
    assert!(text.contains("hashtally_wal_fdatasync_seconds_count 0"));
    node.stop().await;
}

/// Copy directory `from` to `to`, as a crash would leave it: only files.
fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &to.join(entry.file_name()));
        } else {
            std::fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
        }
    }
}

/// A node that stops checkpoints what it applied and drops the log the
/// checkpoint covers, so that it starts again without a replay, where the
/// next write takes the next position.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_stops_checkpoints_and_starts_again_without_a_replay() {
    let scratch = TempDir::new("stop-checkpoint");
    let node = Node::start(writer(&scratch.0)).await.expect("a node");
    let router = node.router();
    for r in 0..6 {
        put(&router, r, 1, &rows(r)).await;
    }
    remove(&router, 3, 2).await;
    put(&router, 1, 2, &rows(8)).await;
    let before = state(&router).await;
    assert_eq!(metric(&router, "hashtally_checkpoints_total").await, 0);
    node.stop().await;

    let log = Wal::open(scratch.0.join("wal"), wal::Options::default()).expect("the log");
    assert_eq!(log.last_index(), None, "every record is dropped");
    assert_eq!(log.purged().map(|id| id.index), Some(8));
    drop(log);

    let captured = Captured::default();
    let mut config = writer(&scratch.0);
    config.log = Log::to(captured.clone());
    let node = Node::start(config).await.expect("a node again");
    let opened = captured.event("store_opened");
    assert_eq!(opened["checkpoint_lsn"], 8);
    assert_eq!(opened["log_operations"], 0);
    let router = node.router();
    assert_eq!(state(&router).await, before);
    assert_eq!(put(&router, 9, 1, &rows(9)).await, ("added".into(), 9));
    node.stop().await;
}

/// A node checkpoints as it is written, every five operations here, and
/// drops the log each checkpoint covers; a copy of its directories taken
/// while it runs, as a crash leaves them, opens at the last checkpoint and
/// replays only the log after it, to what the node serves.
#[tokio::test(flavor = "multi_thread")]
async fn checkpoints_drop_the_log_and_a_crash_replays_only_what_follows() {
    const EVERY: u64 = 5;
    let scratch = TempDir::new("crash-checkpoint");
    let mut config = writer(&scratch.0);
    config.checkpoint_entries = EVERY;
    config.checkpoint_every = Duration::ZERO;
    let node = Node::start(config).await.expect("a node");
    let router = node.router();
    let mut last = 0;
    for r in 0..23u32 {
        last = if r % 6 == 5 {
            remove(&router, r - 2, 2).await.1
        } else {
            put(&router, r % 17, u64::from(r) + 1, &rows(r)).await.1
        };
    }
    // Nothing is due once the last checkpoint is fewer than EVERY behind,
    // and none is in flight then, since each began EVERY after the last.
    let started = Instant::now();
    let checkpointed = loop {
        let lsn = metric(&router, "hashtally_checkpoint_lsn").await;
        let finished = metric(&router, "hashtally_checkpoints_total").await;
        let purged = metric(&router, "hashtally_wal_purge_seconds_count").await;
        if last - lsn < EVERY && finished == purged {
            break lsn;
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "checkpoints are slow"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert!(checkpointed >= EVERY);
    // The log's first position follows the purge, and what is left of it is
    // the log after the checkpoint.
    assert_eq!(
        metric(&router, "hashtally_wal_first_lsn").await,
        checkpointed + 1
    );
    assert_eq!(metric(&router, "hashtally_wal_appended_lsn").await, last);
    if checkpointed == last {
        // So that the copy has log after its checkpoint to replay.
        last = put(&router, 30, 1, &rows(30)).await.1;
    }
    let crashed = scratch.0.join("crashed");
    copy_dir(&scratch.0.join("store"), &crashed.join("store"));
    copy_dir(&scratch.0.join("wal"), &crashed.join("wal"));
    let before = state(&router).await;
    node.stop().await;

    let log = Wal::open(crashed.join("wal"), wal::Options::default()).expect("the log");
    assert_eq!(
        log.first_index(),
        Some(checkpointed + 1),
        "the covered log is dropped"
    );
    assert_eq!(log.last_index(), Some(last));
    drop(log);
    let captured = Captured::default();
    let mut config = writer(&crashed);
    config.log = Log::to(captured.clone());
    let node = Node::start(config).await.expect("a node from the copy");
    let opened = captured.event("store_opened");
    assert_eq!(opened["checkpoint_lsn"], checkpointed);
    assert_eq!(opened["log_operations"], last - checkpointed);
    let router = node.router();
    assert_eq!(state(&router).await, before);
    assert_eq!(put(&router, 31, 1, &rows(31)).await.1, last + 1);
    node.stop().await;
}

/// References too large for a cheap flush of what one leaves in the write
/// buffer, written with no pause between them, do not put a checkpoint off: it
/// begins when one of them fills the buffer.
#[tokio::test(flavor = "multi_thread")]
async fn large_references_written_without_a_pause_are_checkpointed() {
    let scratch = TempDir::new("large-checkpoint");
    let mut config = writer(&scratch.0);
    config.checkpoint_entries = 3;
    config.checkpoint_every = Duration::ZERO;
    config.buffer_postings = 30_000;
    let node = Node::start(config).await.expect("a node");
    let router = node.router();
    let mut written = 0;
    while metric(&router, "hashtally_checkpoints_total").await == 0 {
        assert!(written < 1_000, "no checkpoint after {written} writes");
        let large: Vec<(u32, u32)> = (0..8_000).map(|i| (written * 97 + i, i)).collect();
        put(&router, written, 1, &large).await;
        written += 1;
    }
    node.stop().await;
}

/// A store whose log does not go on from its checkpoint is not started: a
/// log that was lost, and one that starts past the checkpoint.
#[tokio::test(flavor = "multi_thread")]
async fn a_log_that_does_not_go_on_from_the_checkpoint_is_refused() {
    let scratch = TempDir::new("log-gap");
    let node = Node::start(writer(&scratch.0)).await.expect("a node");
    let router = node.router();
    for r in 0..6 {
        put(&router, r, 1, &rows(r)).await;
    }
    node.stop().await;
    let wal_dir = scratch.0.join("wal");

    std::fs::remove_dir_all(&wal_dir).unwrap();
    let refused = Node::start(writer(&scratch.0))
        .await
        .expect_err("a lost log");
    assert!(
        refused.contains("before the store's checkpoint at 6"),
        "{refused}"
    );

    std::fs::remove_dir_all(&wal_dir).unwrap();
    let purged = LogId {
        term: 1,
        node: 1,
        index: 9,
    };
    Wal::seed(&wal_dir, purged).expect("a log that starts at 10");
    let refused = Node::start(writer(&scratch.0)).await.expect_err("a gap");
    assert!(
        refused.contains("starts at position 10, and the store's checkpoint is at 6"),
        "{refused}"
    );
}

/// A search of `pairs` that carries `headers`: the status and the answer.
async fn search_with(
    router: &Router,
    pairs: &[(u32, u32)],
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    let mut request = Request::post("/v1/search");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    send(router, request.body(Body::from(body(pairs))).unwrap()).await
}

/// The keys of the candidates of an answer with at least 100 votes.
fn keys_of(answer: &Value) -> Vec<String> {
    answer["candidates"]
        .as_array()
        .expect("candidates")
        .iter()
        .filter(|c| c["votes"].as_u64() >= Some(100))
        .map(|c| c["key"].as_str().expect("a key").to_owned())
        .collect()
}

/// A node that writes, whose deadline is long: a search can only shorten it
/// (`x-deadline-ms`), and these wait on a machine that may be busy.
fn patient(scratch: &Path) -> Config {
    let mut config = writer(scratch);
    config.deadline = Duration::from_secs(30);
    config
}

/// A search that names a log position (`x-min-lsn`) is answered at once by a
/// node that has applied it, waits for one that has not and is woken by the
/// write that reaches it, and is answered 504 when its deadline passes first.
/// A search that does not name one is not counted.
#[tokio::test(flavor = "multi_thread")]
async fn a_search_that_names_a_position_waits_for_the_node_to_reach_it() {
    let scratch = TempDir::new("min-lsn");
    let node = Node::start(patient(&scratch.0)).await.expect("a node");
    let router = node.router();
    let (key0, key1) = (uuid(&key_of(0)), uuid(&key_of(1)));
    assert_eq!(put(&router, 0, 1, &rows(0)).await, ("added".into(), 1));

    // Applied already, the position and any before it: answered at once, and
    // not counted as a wait.
    for min in ["0", "1"] {
        let (status, answer) = search_with(&router, &clip(0), &[("x-min-lsn", min)]).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer["lsn"], 1);
        assert_eq!(keys_of(&answer), std::slice::from_ref(&key0));
    }
    assert_eq!(metric(&router, "hashtally_min_lsn_waits_total").await, 0);

    // Not a position: a 400, and nothing waits.
    for value in ["soon", "-1", "1.5", "", "18446744073709551616"] {
        let started = Instant::now();
        let (status, answer) = search_with(&router, &clip(0), &[("x-min-lsn", value)]).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{value:?}: {answer}");
        assert!(started.elapsed() < Duration::from_millis(500));
    }

    // A position the node does not reach: 504 at the deadline, not before and
    // not long after, and the answer says where the node was.
    let started = Instant::now();
    let (status, answer) = search_with(
        &router,
        &clip(0),
        &[("x-min-lsn", "2"), ("x-deadline-ms", "200")],
    )
    .await;
    let took = started.elapsed();
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{answer}");
    assert!(took >= Duration::from_millis(190), "{took:?}");
    assert!(took < Duration::from_millis(900), "{took:?}");
    let message = answer["error"].as_str().expect("a message");
    assert!(message.contains("log position 2"), "{message}");
    assert!(message.contains("applied 1"), "{message}");
    assert_eq!(metric(&router, "hashtally_min_lsn_waits_total").await, 1);
    assert_eq!(metric(&router, "hashtally_min_lsn_timeouts_total").await, 1);
    assert_eq!(
        metric(&router, "hashtally_min_lsn_wait_seconds_count").await,
        1
    );

    // A search that waits is woken by the write that gets the node there, and
    // finds it.
    let waiting = {
        let router = router.clone();
        tokio::spawn(async move {
            let started = Instant::now();
            let answer = search_with(
                &router,
                &clip(1),
                &[("x-min-lsn", "2"), ("x-deadline-ms", "5000")],
            )
            .await;
            (answer, started.elapsed())
        })
    };
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(!waiting.is_finished(), "it waits for position 2");
    assert_eq!(put(&router, 1, 1, &rows(1)).await, ("added".into(), 2));
    let ((status, answer), took) = waiting.await.expect("the search ends");
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["lsn"], 2);
    assert_eq!(keys_of(&answer), [key1]);
    assert!(took >= Duration::from_millis(140), "{took:?}");
    assert!(took < Duration::from_secs(3), "{took:?}");
    assert_eq!(metric(&router, "hashtally_min_lsn_waits_total").await, 2);
    assert_eq!(metric(&router, "hashtally_min_lsn_timeouts_total").await, 1);

    // After a restart the node has applied what its log holds, and is where
    // it was.
    node.stop().await;
    let node = Node::start(patient(&scratch.0))
        .await
        .expect("a node again");
    let router = node.router();
    let (status, answer) = search_with(&router, &clip(1), &[("x-min-lsn", "2")]).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    let (status, _) = search_with(
        &router,
        &clip(1),
        &[("x-min-lsn", "3"), ("x-deadline-ms", "100")],
    )
    .await;
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
    node.stop().await;
}

/// Many searches wait at once, each for a position of its own: each is
/// answered once the write at its position is applied, with that write in
/// what it finds, and none before the write was made.
#[tokio::test(flavor = "multi_thread")]
async fn many_searches_wait_each_for_its_own_position() {
    const WAITING: u32 = 60;
    let scratch = TempDir::new("min-lsn-many");
    let node = Node::start(patient(&scratch.0)).await.expect("a node");
    let router = node.router();
    assert_eq!(put(&router, 0, 1, &rows(0)).await, ("added".into(), 1));

    // Searches for the writes to come: write i is at position 2 + i.
    let started = Arc::new(AtomicUsize::new(0));
    let mut waiting = Vec::new();
    for i in 0..WAITING {
        let (router, started) = (router.clone(), started.clone());
        waiting.push(tokio::spawn(async move {
            let min = (2 + i).to_string();
            let (status, answer) = search_with(
                &router,
                &clip(100 + i),
                &[("x-min-lsn", min.as_str()), ("x-deadline-ms", "30000")],
            )
            .await;
            // The write that was waited for had begun when this was answered.
            let begun = started.load(Ordering::SeqCst);
            (status, answer, begun)
        }));
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(waiting.iter().all(|w| !w.is_finished()));

    for i in 0..WAITING {
        started.fetch_add(1, Ordering::SeqCst);
        let lsn = put(&router, 100 + i, 1, &rows(100 + i)).await.1;
        assert_eq!(lsn, u64::from(2 + i));
    }
    for (i, waiter) in waiting.into_iter().enumerate() {
        let (status, answer, begun) = waiter.await.expect("the search ends");
        assert_eq!(status, StatusCode::OK, "search {i}: {answer}");
        assert!(begun > i, "search {i} was answered before its write began");
        assert!(answer["lsn"].as_u64() >= Some(2 + i as u64), "{answer}");
        assert_eq!(
            keys_of(&answer),
            [uuid(&key_of(100 + i as u32))],
            "search {i} finds its write"
        );
    }
    assert_eq!(
        metric(&router, "hashtally_min_lsn_waits_total").await,
        u64::from(WAITING)
    );
    assert_eq!(metric(&router, "hashtally_min_lsn_timeouts_total").await, 0);
    node.stop().await;
}

/// A node that has no log has no position to wait for but 0, which every
/// node has applied.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_without_a_log_answers_a_position_it_cannot_reach_with_400() {
    let scratch = TempDir::new("min-lsn-read-only");
    let dir = scratch.0.join("catalog");
    let mut store = CatalogStore::create(&dir).expect("a store");
    store.set_spill_postings(0);
    store.upsert(key_of(0), 1, rows(0)).expect("an upsert");
    store.save().expect("a save");
    let mut config = Config::new(Source::Dir {
        path: dir,
        sync_from: None,
    });
    config.search_threads = 1;
    config.log = Log::off();
    config.tokens = Some(credentials::credentials().token_source());
    let node = Node::start(config).await.expect("a node");
    let router = node.router();
    let (status, answer) = search_with(&router, &clip(0), &[("x-min-lsn", "0")]).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["lsn"], Value::Null);
    let started = Instant::now();
    let (status, answer) = search_with(&router, &clip(0), &[("x-min-lsn", "1")]).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{answer}");
    assert!(started.elapsed() < Duration::from_millis(500), "no wait");
    assert!(
        answer["error"]
            .as_str()
            .expect("a message")
            .contains("no log position"),
        "{answer}"
    );
    node.stop().await;
}
