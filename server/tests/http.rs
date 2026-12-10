//! The routes driven directly, against catalogs on disk.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use hashtally::{Catalog, CatalogStore, Manifest, Query, Scratch, SearchOptions, vote_floor};
use hashtally_server::{Config, Node, Source};
use http_body_util::BodyExt;
use serde_json::Value;
use tower::ServiceExt;

/// A directory removed at the end of the test.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "hashtally-server-{name}-{}-{n}",
            std::process::id()
        ));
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

fn body(pairs: &[(u32, u32)]) -> Vec<u8> {
    pairs
        .iter()
        .flat_map(|&(h, t)| h.to_le_bytes().into_iter().chain(t.to_le_bytes()))
        .collect()
}

fn store(dir: &Path, refs: u32) -> CatalogStore {
    let mut store = CatalogStore::create(dir).expect("a store");
    store.set_spill_postings(0);
    for r in 0..refs {
        store.add(rows(r)).expect("an addition");
    }
    store.save().expect("a save");
    store
}

fn config(source: Source) -> Config {
    let mut config = Config::new(source);
    config.poll = Duration::from_millis(20);
    config.search_threads = 2;
    config
}

async fn call(router: &Router, request: Request<Body>) -> (StatusCode, Vec<u8>) {
    let response = router.clone().oneshot(request).await.expect("an answer");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("the body")
        .to_bytes();
    (status, bytes.to_vec())
}

async fn search(router: &Router, uri: &str, pairs: &[(u32, u32)]) -> (StatusCode, Value) {
    let request = Request::post(uri).body(Body::from(body(pairs))).unwrap();
    let (status, bytes) = call(router, request).await;
    (status, serde_json::from_slice(&bytes).expect("JSON"))
}

async fn get_json(router: &Router, uri: &str) -> Value {
    let (status, bytes) = call(router, Request::get(uri).body(Body::empty()).unwrap()).await;
    assert_eq!(status, StatusCode::OK, "{uri}");
    serde_json::from_slice(&bytes).expect("JSON")
}

/// Wait until `/status` shows `field` at `want`.
async fn wait_for(router: &Router, field: &str, want: u64) {
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        let status = get_json(router, "/status").await;
        if status[field].as_u64() == Some(want) {
            return;
        }
        assert!(
            Instant::now() < until,
            "{field} stayed at {}",
            status[field]
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn best(found: &Value) -> (u64, i64) {
    let best = found["candidates"]
        .as_array()
        .expect("candidates")
        .iter()
        .max_by_key(|c| c["votes"].as_u64())
        .expect("a candidate");
    (
        best["reference"].as_u64().unwrap(),
        best["delta"].as_i64().unwrap(),
    )
}

/// The candidates over HTTP are the ones the catalog gives in process,
/// with the server's defaults for the floor and the times per hash.
#[tokio::test(flavor = "multi_thread")]
async fn a_search_answers_as_the_catalog_does() {
    let scratch = TempDir::new("same");
    let dir = scratch.0.join("catalog");
    drop(store(&dir, 30));
    let node = Node::start(config(Source::Dir {
        path: dir.clone(),
        sync_from: None,
    }))
    .await
    .expect("a node");
    let router = node.router();
    let catalog = Catalog::map_dir(&dir).expect("the catalog");
    let mut scratch_space = Scratch::new();
    for r in [0, 7, 29] {
        let pairs = clip(r);
        let (status, found) = search(&router, "/search", &pairs).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(best(&found), (u64::from(r), 40));
        assert_eq!(found["generation"], 1);
        let mut options = SearchOptions::default();
        options.min_total_votes = vote_floor(pairs.len(), 16, 0.02).max(2);
        let want = catalog
            .search(
                &Query::from_pairs(pairs, Some(64)),
                &options,
                &mut scratch_space,
            )
            .expect("a search");
        let got: Vec<(u64, u64, i64, u64)> = found["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| {
                (
                    c["reference"].as_u64().unwrap(),
                    c["total_votes"].as_u64().unwrap(),
                    c["delta"].as_i64().unwrap(),
                    c["votes"].as_u64().unwrap(),
                )
            })
            .collect();
        let want: Vec<(u64, u64, i64, u64)> = want
            .iter()
            .map(|c| {
                (
                    u64::from(c.reference),
                    u64::from(c.total_votes),
                    c.delta,
                    u64::from(c.votes),
                )
            })
            .collect();
        assert_eq!(got, want, "reference {r}");
    }
    let (status, found) = search(&router, "/search", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(found["candidates"], Value::Array(Vec::new()));
    node.stop().await;
}

/// Requests that cannot be searched are refused before they reach a
/// search thread, and each refusal is counted.
#[tokio::test(flavor = "multi_thread")]
async fn bad_requests_are_refused() {
    let scratch = TempDir::new("bad");
    let dir = scratch.0.join("catalog");
    drop(store(&dir, 3));
    let mut config = config(Source::Dir {
        path: dir,
        sync_from: None,
    });
    config.max_votes = 1;
    let node = Node::start(config).await.expect("a node");
    let router = node.router();
    let post = |uri: &str, bytes: Vec<u8>| Request::post(uri).body(Body::from(bytes)).unwrap();

    let (status, _) = call(&router, post("/search", vec![0; 7])).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "half a pair");
    let (status, _) = call(&router, post("/search?nope=1", body(&clip(0)))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "an unknown parameter");
    let request = Request::post("/search")
        .header("x-deadline-ms", "soon")
        .body(Body::from(body(&clip(0))))
        .unwrap();
    assert_eq!(call(&router, request).await.0, StatusCode::BAD_REQUEST);
    // A deadline that has passed before a thread takes the search.
    let request = Request::post("/search")
        .header("x-deadline-ms", "0")
        .body(Body::from(body(&clip(0))))
        .unwrap();
    assert_eq!(call(&router, request).await.0, StatusCode::GATEWAY_TIMEOUT);
    // A vote limit of one vote: the search runs and refuses the histogram.
    let (status, found) = search(&router, "/search", &clip(0)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(found["error"].as_str().unwrap().contains("votes"));

    node.set_ready(false);
    let (status, _) = call(
        &router,
        Request::get("/readyz").body(Body::empty()).unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let (status, _) = search(&router, "/search", &clip(0)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let (status, _) = call(
        &router,
        Request::get("/healthz").body(Body::empty()).unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "alive while not ready");

    let (_, text) = call(
        &router,
        Request::get("/metrics").body(Body::empty()).unwrap(),
    )
    .await;
    let text = String::from_utf8(text).unwrap();
    for line in [
        "hashtally_searches_total{outcome=\"bad_request\"} 3",
        "hashtally_searches_total{outcome=\"expired\"} 1",
        "hashtally_searches_total{outcome=\"failed\"} 1",
        "hashtally_searches_total{outcome=\"rejected\"} 1",
        "hashtally_ready 0",
        "hashtally_catalog_generation 1",
    ] {
        assert!(text.lines().any(|l| l == line), "{line} in\n{text}");
    }
    node.stop().await;
}

/// A save to the directory served is picked up by the next check, and the
/// searches after it see the new references.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_generation_is_swapped_in() {
    let scratch = TempDir::new("reload");
    let dir = scratch.0.join("catalog");
    let mut writer = store(&dir, 10);
    let node = Node::start(config(Source::Dir {
        path: dir.clone(),
        sync_from: None,
    }))
    .await
    .expect("a node");
    let router = node.router();
    assert_eq!(best(&search(&router, "/search", &clip(3)).await.1), (3, 40));
    let (_, found) = search(&router, "/search", &clip(10)).await;
    assert!(
        found["candidates"].as_array().unwrap().is_empty(),
        "not yet added"
    );

    assert_eq!(writer.add(rows(10)).expect("an addition"), 10);
    writer.save().expect("a save");
    wait_for(&router, "generation", 2).await;
    let (_, found) = search(&router, "/search", &clip(10)).await;
    assert_eq!(best(&found), (10, 40));
    assert_eq!(found["version"], 2);
    let status = get_json(&router, "/status").await;
    assert_eq!(status["references"], 11);
    node.stop().await;
}

/// A node with its own copy of a writer's directory syncs it at start and
/// at every check, and prunes the files a compaction replaced.
#[tokio::test(flavor = "multi_thread")]
async fn a_replica_syncs_and_prunes() {
    let scratch = TempDir::new("replica");
    let (src, dst) = (scratch.0.join("writer"), scratch.0.join("replica"));
    let mut writer = store(&src, 12);
    let node = Node::start(config(Source::Dir {
        path: dst.clone(),
        sync_from: Some(src.clone()),
    }))
    .await
    .expect("a node");
    let router = node.router();
    assert_eq!(best(&search(&router, "/search", &clip(5)).await.1), (5, 40));

    writer.add(rows(12)).expect("an addition");
    assert!(writer.remove(5));
    writer.compact().expect("a compaction");
    writer.save().expect("a save");
    wait_for(&router, "generation", 2).await;
    assert_eq!(
        best(&search(&router, "/search", &clip(12)).await.1),
        (12, 40)
    );
    let (_, found) = search(&router, "/search", &clip(5)).await;
    assert!(
        found["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .all(|c| c["reference"] != 5),
        "a removed reference"
    );
    // The replica holds the files its manifest names and no others.
    let named: Vec<String> = Manifest::read(&dst)
        .expect("the manifest")
        .entries()
        .iter()
        .map(hashtally::ManifestEntry::file_name)
        .collect();
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        let mut held: Vec<String> = std::fs::read_dir(&dst)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| Path::new(n).extension().is_some_and(|e| e == "afs"))
            .collect();
        held.sort();
        let mut want = named.clone();
        want.sort();
        if held == want {
            break;
        }
        assert!(Instant::now() < until, "held {held:?}, named {want:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    node.stop().await;
}

/// A snapshot renamed over the one served replaces it.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_snapshot_is_swapped_in() {
    let scratch = TempDir::new("snapshot");
    let path = scratch.0.join("catalog.afc");
    let write = |refs: u32| {
        let mut catalog = Catalog::new();
        for r in 0..refs {
            catalog.add(rows(r));
        }
        let temp = path.with_extension("tmp");
        let mut out = std::io::BufWriter::new(std::fs::File::create(&temp).unwrap());
        catalog.write_to(&mut out).unwrap();
        drop(out);
        std::fs::rename(&temp, &path).unwrap();
    };
    write(4);
    let node = Node::start(config(Source::Snapshot(path.clone())))
        .await
        .expect("a node");
    let router = node.router();
    let (_, found) = search(&router, "/search", &clip(2)).await;
    assert_eq!(best(&found), (2, 40));
    assert_eq!(found["generation"], Value::Null);
    write(6);
    wait_for(&router, "version", 2).await;
    assert_eq!(best(&search(&router, "/search", &clip(5)).await.1), (5, 40));
    node.stop().await;
}

/// A source that holds no catalog stops the start, rather than serving
/// nothing.
#[tokio::test(flavor = "multi_thread")]
async fn no_catalog_no_node() {
    let scratch = TempDir::new("empty");
    let err = Node::start(config(Source::Dir {
        path: scratch.0.clone(),
        sync_from: None,
    }))
    .await
    .expect_err("no manifest");
    assert!(err.contains("MANIFEST"), "{err}");
}
