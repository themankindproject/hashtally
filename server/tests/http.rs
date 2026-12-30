//! The routes driven directly, against catalogs on disk.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode, header};
use hashtally::{
    Catalog, CatalogStore, Key, Manifest, Query, ReferenceDigest, Scratch, SearchOptions,
    vote_floor,
};
use hashtally_server::{Config, Log, Node, Source};
use http_body_util::BodyExt;
use serde_json::Value;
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

/// The version reference 0 is added at; reference `r` is added at this
/// plus `r`.
const VERSION: u64 = 1_000;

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
    let mut key = [0x5A; 16];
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

/// A catalog directory of references `0..refs`, each added with its key.
fn store(dir: &Path, refs: u32) -> CatalogStore {
    let mut store = CatalogStore::create(dir).expect("a store");
    store.set_spill_postings(0);
    for r in 0..refs {
        store
            .upsert(key_of(r), VERSION + u64::from(r), rows(r))
            .expect("an upsert");
    }
    store.save().expect("a save");
    store
}

/// A catalog directory of references added without keys.
fn keyless_store(dir: &Path, refs: u32) -> CatalogStore {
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
    config.log = Log::off();
    config.tokens = Some(credentials::credentials().token_source());
    config
}

fn dir_source(path: &Path) -> Source {
    Source::Dir {
        path: path.to_owned(),
        sync_from: None,
    }
}

/// The configuration `file` names, for the directory `dir`, as the command
/// line would read it, with the polling and threads of a test.
fn configured(scratch: &Path, dir: &Path, file: &str) -> Config {
    let path = scratch.join("hashtally.toml");
    std::fs::write(&path, file).expect("a file");
    let args = [
        "--config".to_owned(),
        path.display().to_string(),
        "--dir".to_owned(),
        dir.display().to_string(),
    ];
    let mut config = Config::from_args(args)
        .expect("a configuration")
        .expect("no help");
    config.poll = Duration::from_millis(20);
    config.search_threads = 2;
    config.log = Log::off();
    config.tokens = Some(credentials::credentials().token_source());
    config
}

async fn call_full(router: &Router, request: Request<Body>) -> (StatusCode, HeaderMap, Vec<u8>) {
    let request = credentials::authorized(request);
    let response = router.clone().oneshot(request).await.expect("an answer");
    let (status, headers) = (response.status(), response.headers().clone());
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("the body")
        .to_bytes();
    (status, headers, bytes.to_vec())
}

async fn call(router: &Router, request: Request<Body>) -> (StatusCode, Vec<u8>) {
    let (status, _, bytes) = call_full(router, request).await;
    (status, bytes)
}

async fn search(router: &Router, uri: &str, pairs: &[(u32, u32)]) -> (StatusCode, Value) {
    let request = Request::post(uri).body(Body::from(body(pairs))).unwrap();
    let (status, bytes) = call(router, request).await;
    (status, serde_json::from_slice(&bytes).expect("JSON"))
}

async fn get(router: &Router, uri: &str) -> (StatusCode, Value) {
    let (status, bytes) = call(router, Request::get(uri).body(Body::empty()).unwrap()).await;
    (status, serde_json::from_slice(&bytes).expect("JSON"))
}

async fn get_json(router: &Router, uri: &str) -> Value {
    let (status, found) = get(router, uri).await;
    assert_eq!(status, StatusCode::OK, "{uri}");
    found
}

/// The lines of `/metrics`.
async fn metrics(router: &Router) -> String {
    let (status, text) = call(
        router,
        Request::get("/metrics").body(Body::empty()).unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    String::from_utf8(text).unwrap()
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

/// The key and the Δ of the candidate with the most votes in the best bin.
fn best(found: &Value) -> (String, i64) {
    let best = found["candidates"]
        .as_array()
        .expect("candidates")
        .iter()
        .max_by_key(|c| c["votes"].as_u64())
        .expect("a candidate");
    (
        best["key"].as_str().expect("a key").to_owned(),
        best["delta"].as_i64().unwrap(),
    )
}

/// The key of reference `r` and the Δ of a clip of it.
fn expect_best(r: u32) -> (String, i64) {
    (uuid(&key_of(r)), 40)
}

/// What a candidate says, as far as the catalog decides it: its key,
/// reference, votes in all and in the best bin, and Δ.
type Seen = (Option<String>, u64, u64, i64, u64);

fn seen(found: &Value) -> Vec<Seen> {
    found["candidates"]
        .as_array()
        .expect("candidates")
        .iter()
        .map(|c| {
            (
                c["key"].as_str().map(str::to_owned),
                c["reference"].as_u64().unwrap(),
                c["total_votes"].as_u64().unwrap(),
                c["delta"].as_i64().unwrap(),
                c["votes"].as_u64().unwrap(),
            )
        })
        .collect()
}

/// The candidates the catalog gives in process, as the server should
/// answer them, with the keys of references `0..refs`.
fn in_process(
    catalog: &Catalog,
    pairs: &[(u32, u32)],
    max_times: Option<usize>,
    options: &SearchOptions,
    key_of_reference: impl Fn(u32) -> Option<String>,
) -> Vec<Seen> {
    catalog
        .search(
            &Query::from_pairs(pairs.iter().copied(), max_times),
            options,
            &mut Scratch::new(),
        )
        .expect("a search")
        .iter()
        .map(|c| {
            (
                key_of_reference(c.reference),
                u64::from(c.reference),
                u64::from(c.total_votes),
                c.delta,
                u64::from(c.votes),
            )
        })
        .collect()
}

/// An answer that is an error: JSON with one field, `error`, a message.
fn assert_error(status: StatusCode, headers: &HeaderMap, bytes: &[u8], want: StatusCode) {
    assert_eq!(status, want, "{}", String::from_utf8_lossy(bytes));
    let content_type = headers[header::CONTENT_TYPE].to_str().unwrap();
    assert!(
        content_type.starts_with("application/json"),
        "{content_type}"
    );
    let error: Value = serde_json::from_slice(bytes).expect("an error body in JSON");
    assert_eq!(error.as_object().unwrap().len(), 1, "{error}");
    assert!(
        error["error"].as_str().is_some_and(|m| !m.is_empty()),
        "{error}"
    );
}

/// The candidates over HTTP are the ones the catalog gives in process,
/// with the default preset's options, named by key.
#[tokio::test(flavor = "multi_thread")]
async fn a_search_answers_as_the_catalog_does() {
    let scratch = TempDir::new("same");
    let dir = scratch.0.join("catalog");
    drop(store(&dir, 30));
    let node = Node::start(config(dir_source(&dir))).await.expect("a node");
    let router = node.router();
    let catalog = Catalog::map_dir(&dir).expect("the catalog");
    for r in [0, 7, 29] {
        let pairs = clip(r);
        let (status, found) = search(&router, "/v1/search", &pairs).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(best(&found), expect_best(r));
        assert_eq!(found["generation"], 1);
        assert_eq!(found["lsn"], Value::Null, "there is no log yet");
        let mut options = SearchOptions::default();
        options.min_total_votes = vote_floor(pairs.len(), 16, 0.02).max(2);
        let want = in_process(&catalog, &pairs, Some(64), &options, |id| {
            Some(uuid(&key_of(id)))
        });
        assert_eq!(seen(&found), want, "reference {r}");
    }
    let (status, found) = search(&router, "/v1/search", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(found["candidates"], Value::Array(Vec::new()));
    node.stop().await;
}

/// Every candidate carries the key its reference was added with, as a
/// UUID string, and the fields of its best bin and noise.
#[tokio::test(flavor = "multi_thread")]
async fn candidates_are_named_by_key() {
    let scratch = TempDir::new("keys");
    let dir = scratch.0.join("catalog");
    drop(store(&dir, 12));
    let node = Node::start(config(dir_source(&dir))).await.expect("a node");
    let router = node.router();
    let (_, found) = search(&router, "/v1/search?min_total_votes=2", &clip(4)).await;
    let candidates = found["candidates"].as_array().unwrap();
    assert!(candidates.len() > 1, "a low floor brings other references");
    for c in candidates {
        let reference = u32::try_from(c["reference"].as_u64().unwrap()).unwrap();
        assert_eq!(c["key"], uuid(&key_of(reference)), "{c}");
        for field in [
            "total_votes",
            "delta",
            "votes",
            "first_time",
            "last_time",
            "noise_bins",
            "noise_mean",
            "noise_std_dev",
            "noise_max",
        ] {
            assert!(c[field].is_number(), "{field} in {c}");
        }
    }
    node.stop().await;
}

/// Bad input is a 400 with an error body: every way a request can be
/// malformed, before it reaches a search thread.
#[tokio::test(flavor = "multi_thread")]
async fn bad_input_is_a_400() {
    let scratch = TempDir::new("bad");
    let dir = scratch.0.join("catalog");
    drop(store(&dir, 3));
    let node = Node::start(config(dir_source(&dir))).await.expect("a node");
    let router = node.router();
    let rows_ok = body(&clip(0));
    let mut refused = 0;
    for (uri, bytes, header) in [
        ("/v1/search", vec![0; 7], None),
        ("/v1/search?nope=1", rows_ok.clone(), None),
        ("/v1/search?floor=4", rows_ok.clone(), None),
        ("/v1/search?preset=nope", rows_ok.clone(), None),
        ("/v1/search?fanout=many", rows_ok.clone(), None),
        ("/v1/search?min_best_votes=-1", rows_ok.clone(), None),
        (
            "/v1/search?preset=default&preset=default",
            rows_ok.clone(),
            None,
        ),
        ("/v1/search", rows_ok.clone(), Some("soon")),
        ("/v1/search", rows_ok.clone(), Some("-5")),
        ("/v1/search", rows_ok.clone(), Some("")),
    ] {
        let mut request = Request::post(uri);
        if let Some(value) = header {
            request = request.header("x-deadline-ms", value);
        }
        let (status, headers, bytes) =
            call_full(&router, request.body(Body::from(bytes)).unwrap()).await;
        assert_error(status, &headers, &bytes, StatusCode::BAD_REQUEST);
        refused += 1;
    }
    // The answer to an unknown preset says which there are.
    let (_, found) = search(&router, "/v1/search?preset=nope", &clip(0)).await;
    assert!(
        found["error"].as_str().unwrap().contains("default"),
        "{found}"
    );
    refused += 1;
    // A malformed key.
    for uri in ["/v1/refs/nope", "/v1/refs/5a5a5a5a5a5a5a5a5a5a5a5a00000000"] {
        let (status, headers, bytes) =
            call_full(&router, Request::get(uri).body(Body::empty()).unwrap()).await;
        assert_error(status, &headers, &bytes, StatusCode::BAD_REQUEST);
    }
    // Each refused search is counted, and none ran.
    let text = metrics(&router).await;
    let line = format!("hashtally_searches_total{{outcome=\"bad_request\"}} {refused}");
    assert!(text.lines().any(|l| l == line), "{line} in\n{text}");
    assert!(
        text.lines()
            .any(|l| l == "hashtally_search_seconds_count{preset=\"default\"} 0"),
        "{text}"
    );
    node.stop().await;
}

/// A body over `--max-body` is a 413, whatever else is wrong with it.
#[tokio::test(flavor = "multi_thread")]
async fn a_body_over_the_limit_is_a_413() {
    let scratch = TempDir::new("large");
    let dir = scratch.0.join("catalog");
    drop(store(&dir, 3));
    let mut config = config(dir_source(&dir));
    config.max_body = 800;
    let node = Node::start(config).await.expect("a node");
    let router = node.router();
    for len in [801, 8_000, 8_001] {
        let request = Request::post("/v1/search")
            .body(Body::from(vec![0; len]))
            .unwrap();
        let (status, headers, bytes) = call_full(&router, request).await;
        assert_error(status, &headers, &bytes, StatusCode::PAYLOAD_TOO_LARGE);
    }
    // The limit itself passes.
    let (status, _) = search(&router, "/v1/search", &clip(0)[..100]).await;
    assert_eq!(status, StatusCode::OK);
    node.stop().await;
}

/// A search the catalog refuses is a 422, and one that cannot start before
/// its deadline a 504; neither can be given more time by a header.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_search_is_a_422_and_a_late_one_a_504() {
    let scratch = TempDir::new("refused");
    let dir = scratch.0.join("catalog");
    drop(store(&dir, 3));
    let mut served = config(dir_source(&dir));
    served.max_votes = 1;
    let node = Node::start(served).await.expect("a node");
    let router = node.router();
    // A vote limit of one vote: the search runs and refuses the histogram.
    let request = Request::post("/v1/search")
        .body(Body::from(body(&clip(0))))
        .unwrap();
    let (status, headers, bytes) = call_full(&router, request).await;
    assert_error(status, &headers, &bytes, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(String::from_utf8_lossy(&bytes).contains("votes"));
    // A deadline that has passed before a thread takes the search.
    let request = Request::post("/v1/search")
        .header("x-deadline-ms", "0")
        .body(Body::from(body(&clip(0))))
        .unwrap();
    let (status, headers, bytes) = call_full(&router, request).await;
    assert_error(status, &headers, &bytes, StatusCode::GATEWAY_TIMEOUT);
    let text = metrics(&router).await;
    for line in [
        "hashtally_searches_total{outcome=\"expired\"} 1",
        "hashtally_searches_total{outcome=\"failed\"} 1",
    ] {
        assert!(text.lines().any(|l| l == line), "{line} in\n{text}");
    }
    node.stop().await;

    // A header only shortens the deadline: a server that allows none
    // answers 504 whatever the request asks for.
    let mut no_time = config(dir_source(&dir));
    no_time.deadline = Duration::ZERO;
    let node = Node::start(no_time).await.expect("a node");
    let router = node.router();
    let request = Request::post("/v1/search")
        .header("x-deadline-ms", "600000")
        .body(Body::from(body(&clip(0))))
        .unwrap();
    assert_eq!(call(&router, request).await.0, StatusCode::GATEWAY_TIMEOUT);
    node.stop().await;
}

/// A node that is not ready, or whose threads are all busy, answers 503
/// with a `retry-after`, for lookups as for searches; health and metrics are
/// still there.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_cannot_take_a_search_is_a_503() {
    let scratch = TempDir::new("unavailable");
    let dir = scratch.0.join("catalog");
    drop(store(&dir, 30));
    let mut config = config(dir_source(&dir));
    config.search_threads = 1;
    config.queue = 1;
    let node = Node::start(config).await.expect("a node");
    let router = node.router();

    // A queue of one behind one thread, and many searches at once.
    let heavy: Vec<(u32, u32)> = (0..30).flat_map(clip).collect();
    let tasks: Vec<_> = (0..48)
        .map(|_| {
            let (router, pairs) = (router.clone(), heavy.clone());
            tokio::spawn(async move {
                let request = Request::post("/v1/search")
                    .body(Body::from(body(&pairs)))
                    .unwrap();
                call_full(&router, request).await
            })
        })
        .collect();
    let (mut answered, mut busy) = (0, 0);
    for task in tasks {
        let (status, headers, bytes) = task.await.expect("a task");
        match status {
            StatusCode::OK => answered += 1,
            StatusCode::SERVICE_UNAVAILABLE => {
                assert_error(status, &headers, &bytes, StatusCode::SERVICE_UNAVAILABLE);
                assert_eq!(headers[header::RETRY_AFTER], "1");
                busy += 1;
            }
            other => panic!("{other}"),
        }
    }
    assert!(
        answered >= 1 && busy >= 1,
        "{answered} answered, {busy} refused"
    );
    let line = format!("hashtally_searches_total{{outcome=\"rejected\"}} {busy}");
    let text = metrics(&router).await;
    assert!(text.lines().any(|l| l == line), "{line} in\n{text}");

    // Not ready: a drain, or a start that is not over.
    node.set_ready(false);
    let request = Request::post("/v1/search")
        .body(Body::from(body(&clip(0))))
        .unwrap();
    let (status, headers, bytes) = call_full(&router, request).await;
    assert_error(status, &headers, &bytes, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(headers[header::RETRY_AFTER], "1");
    let lookup = Request::get(format!("/v1/refs/{}", uuid(&key_of(1))));
    let (status, headers, bytes) = call_full(&router, lookup.body(Body::empty()).unwrap()).await;
    assert_error(status, &headers, &bytes, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(headers[header::RETRY_AFTER], "1");
    let (status, _) = call(
        &router,
        Request::get("/readyz").body(Body::empty()).unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let (status, _) = call(
        &router,
        Request::get("/healthz").body(Body::empty()).unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "alive while not ready");
    let text = metrics(&router).await;
    assert!(text.lines().any(|l| l == "hashtally_ready 0"), "{text}");
    assert!(
        text.lines().any(|l| l == "hashtally_catalog_generation 1"),
        "{text}"
    );
    node.stop().await;
}

/// The unversioned paths of earlier releases are gone, and what is not a
/// route answers in JSON as everything else does.
#[tokio::test(flavor = "multi_thread")]
async fn the_old_paths_are_gone() {
    let scratch = TempDir::new("paths");
    let dir = scratch.0.join("catalog");
    drop(store(&dir, 3));
    let node = Node::start(config(dir_source(&dir))).await.expect("a node");
    let router = node.router();
    for (method, uri) in [
        ("POST", "/search"),
        ("GET", "/search"),
        ("GET", "/refs/5a5a5a5a-5a5a-5a5a-5a5a-5a5a00000000"),
        ("POST", "/v1/nothing"),
        ("GET", "/"),
    ] {
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .body(Body::from(body(&clip(0))))
            .unwrap();
        let (status, headers, bytes) = call_full(&router, request).await;
        assert_error(status, &headers, &bytes, StatusCode::NOT_FOUND);
    }
    // The routes take the methods they take.
    for (method, uri) in [
        ("GET", "/v1/search"),
        ("PUT", "/v1/search"),
        ("POST", "/v1/refs/5a5a5a5a-5a5a-5a5a-5a5a-5a5a00000000"),
        ("POST", "/healthz"),
    ] {
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .body(Body::empty())
            .unwrap();
        let (status, headers, bytes) = call_full(&router, request).await;
        assert_error(status, &headers, &bytes, StatusCode::METHOD_NOT_ALLOWED);
    }
    // What stays as it was.
    assert_eq!(get_json(&router, "/status").await["live_references"], 3);
    for uri in ["/healthz", "/readyz"] {
        let (status, _) = call(&router, Request::get(uri).body(Body::empty()).unwrap()).await;
        assert_eq!(status, StatusCode::OK, "{uri}");
    }
    assert!(
        metrics(&router)
            .await
            .contains("hashtally_catalog_live_references 3")
    );
    node.stop().await;
}

/// A configuration file defines presets and the default one; `?preset=`
/// picks one and single options in the query string override it.
#[tokio::test(flavor = "multi_thread")]
async fn presets_and_overrides_choose_the_options() {
    let scratch = TempDir::new("presets");
    let dir = scratch.0.join("catalog");
    drop(store(&dir, 30));
    let config = configured(
        &scratch.0,
        &dir,
        r#"
        default_preset = "strict"

        [presets.strict]
        min_total_votes = 100
        min_best_votes = 100

        [presets.loose]
        min_total_votes = 2
        fanout = 0
        max_times = 0

        [presets.per_row]
        floor_base = 3
        floor_density = 0.01
        "#,
    );
    let node = Node::start(config).await.expect("a node");
    let router = node.router();
    let catalog = Catalog::map_dir(&dir).expect("the catalog");
    let named = |id: u32| Some(uuid(&key_of(id)));
    let pairs = clip(9);

    // What the server should run with, option by option.
    let options = |total: u32, best: u32, fanout: Option<usize>| {
        let mut options = SearchOptions::default();
        options.min_total_votes = total;
        options.min_best_votes = best;
        options.fanout = fanout;
        options
    };
    let ask = |query: &'static str| {
        let (router, pairs) = (router.clone(), pairs.clone());
        async move {
            let (status, found) = search(&router, &format!("/v1/search{query}"), &pairs).await;
            assert_eq!(status, StatusCode::OK, "{query}: {found}");
            seen(&found)
        }
    };
    // No options at all: the default preset, here strict.
    let strict = in_process(
        &catalog,
        &pairs,
        Some(64),
        &options(100, 100, Some(64)),
        named,
    );
    assert_eq!(strict.len(), 1);
    assert_eq!(ask("").await, strict);
    assert_eq!(ask("?preset=strict").await, strict);
    // Another preset.
    let loose = in_process(&catalog, &pairs, None, &options(2, 0, None), named);
    assert!(
        loose.len() > 5,
        "a floor of two lets many references through"
    );
    assert_eq!(ask("?preset=loose").await, loose);
    // A preset with a floor proportional to the query: 3, or 1% of 400 rows.
    let per_row = in_process(&catalog, &pairs, Some(64), &options(4, 0, Some(64)), named);
    assert_eq!(ask("?preset=per_row").await, per_row);
    // An option of the query replaces the preset's; the rest is the preset's.
    let relaxed = in_process(
        &catalog,
        &pairs,
        Some(64),
        &options(2, 100, Some(64)),
        named,
    );
    assert_eq!(ask("?min_total_votes=2").await, relaxed);
    assert_eq!(ask("?preset=strict&min_total_votes=2").await, relaxed);
    let both = in_process(&catalog, &pairs, None, &options(2, 0, None), named);
    assert_eq!(ask("?preset=loose&min_best_votes=0").await, both);
    let narrow = in_process(&catalog, &pairs, None, &options(2, 0, Some(1)), named);
    assert_eq!(ask("?preset=loose&fanout=1").await, narrow);
    let mut sixty_four = options(2, 0, Some(64));
    sixty_four.offset_tolerance = 0;
    sixty_four.min_noise_bins = 1;
    let want = in_process(&catalog, &pairs, Some(64), &sixty_four, named);
    assert_eq!(
        ask("?preset=loose&fanout=64&max_times=64&offset_tolerance=0&min_noise_bins=1").await,
        want
    );
    // A floor of nothing is raised to the server's minimum.
    let floor = in_process(&catalog, &pairs, Some(64), &options(2, 0, Some(64)), named);
    assert_eq!(ask("?min_total_votes=0&min_best_votes=0").await, floor);
    // A best-bin floor nothing reaches leaves no candidate.
    assert_eq!(
        ask("?preset=loose&min_best_votes=100000").await,
        Vec::<Seen>::new()
    );
    // An unknown preset is refused, and the others are not hurt.
    let (status, _) = search(&router, "/v1/search?preset=Loose", &pairs).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    node.stop().await;
}

/// Each candidate's reference, `near_votes` and `second_peak`, `null`
/// for a field that is not there.
fn extras(found: &Value) -> Vec<(u64, Value, Value)> {
    found["candidates"]
        .as_array()
        .expect("candidates")
        .iter()
        .map(|c| {
            (
                c["reference"].as_u64().unwrap(),
                c["near_votes"].clone(),
                c["second_peak"].clone(),
            )
        })
        .collect()
}

/// Whether `field` is there in each candidate.
fn has(found: &Value, field: &str) -> Vec<bool> {
    found["candidates"]
        .as_array()
        .expect("candidates")
        .iter()
        .map(|c| c.get(field).is_some())
        .collect()
}

/// The scoring extras come back when a preset or the query asks for them,
/// as the catalog computes them: `near_votes`, and `second_peak` as a bin,
/// or `null` where no bin lies far enough from the best. Not asked for,
/// neither field is there.
#[tokio::test(flavor = "multi_thread")]
async fn the_scoring_extras_come_back_when_asked() {
    let scratch = TempDir::new("extras");
    let dir = scratch.0.join("catalog");
    drop(store(&dir, 30));
    let config = configured(
        &scratch.0,
        &dir,
        "
        [presets.loose]
        min_total_votes = 2
        fanout = 0
        max_times = 0

        [presets.extras]
        min_total_votes = 2
        fanout = 0
        max_times = 0
        near_bins = 1
        second_peak = true
        ",
    );
    let node = Node::start(config).await.expect("a node");
    let router = node.router();
    let catalog = Catalog::map_dir(&dir).expect("the catalog");
    let pairs = clip(9);
    let mut options = SearchOptions::default();
    options.min_total_votes = 2;
    options.fanout = None;
    options.near_bins = Some(1);
    options.second_peak = true;
    let want: Vec<(u64, Value, Value)> = catalog
        .search(
            &Query::from_pairs(pairs.iter().copied(), None),
            &options,
            &mut Scratch::new(),
        )
        .expect("a search")
        .iter()
        .map(|c| {
            let peak = c.second_peak.map_or(Value::Null, |bin| {
                serde_json::json!({
                    "delta": bin.delta,
                    "votes": bin.votes,
                    "first_time": bin.first_time,
                    "last_time": bin.last_time,
                })
            });
            (
                u64::from(c.reference),
                c.near_votes.map_or(Value::Null, Value::from),
                peak,
            )
        })
        .collect();
    assert!(
        want.len() > 5,
        "a floor of two lets many references through"
    );
    assert!(
        want.iter().any(|(_, _, peak)| !peak.is_null()),
        "some candidate has a second peak"
    );
    for query in [
        "?preset=extras",
        "?preset=loose&near_bins=1&second_peak=true",
    ] {
        let (status, found) = search(&router, &format!("/v1/search{query}"), &pairs).await;
        assert_eq!(status, StatusCode::OK, "{query}: {found}");
        assert_eq!(extras(&found), want, "{query}");
        assert!(
            has(&found, "second_peak").into_iter().all(|there| there),
            "{query}: second_peak is there, a bin or null"
        );
    }
    let (_, plain) = search(&router, "/v1/search?preset=loose", &pairs).await;
    assert!(has(&plain, "near_votes").into_iter().all(|there| !there));
    assert!(has(&plain, "second_peak").into_iter().all(|there| !there));
    let (_, off) = search(
        &router,
        "/v1/search?preset=extras&second_peak=false",
        &pairs,
    )
    .await;
    assert!(has(&off, "near_votes").into_iter().all(|there| there));
    assert!(has(&off, "second_peak").into_iter().all(|there| !there));
    node.stop().await;
}

/// Without a file the one preset is `default`: a floor of
/// `vote_floor(rows, 16, 0.02)`, 64 times per hash and the library's
/// other options. `--default-preset` and the file's `default_preset` choose
/// among others, and a flag beats the file.
#[tokio::test(flavor = "multi_thread")]
async fn the_default_preset_is_the_one_named() {
    let scratch = TempDir::new("default-preset");
    let dir = scratch.0.join("catalog");
    drop(store(&dir, 30));
    let args = |extra: &[&str]| {
        let mut args = vec!["--dir".to_owned(), dir.display().to_string()];
        args.extend(extra.iter().map(|&a| a.to_owned()));
        let mut config = Config::from_args(args).unwrap().unwrap();
        config.tokens = Some(credentials::credentials().token_source());
        config
    };
    let file = scratch.0.join("hashtally.toml");
    std::fs::write(
        &file,
        "default_preset = \"loose\"\n[presets.loose]\nmin_total_votes = 2\n[presets.strict]\nmin_best_votes = 100\n",
    )
    .unwrap();
    let file = file.display().to_string();
    let count = |config: Config| async move {
        let node = Node::start(config).await.expect("a node");
        let (_, found) = search(&node.router(), "/v1/search", &clip(9)).await;
        node.stop().await;
        found["candidates"].as_array().unwrap().len()
    };
    let plain = count(args(&[])).await;
    assert_eq!(plain, 1, "the built-in default is the strict floor of 16");
    let loose = count(args(&["--config", &file])).await;
    assert!(loose > 5, "{loose}");
    assert_eq!(
        count(args(&["--config", &file, "--default-preset", "strict"])).await,
        1
    );
    // The preset called default can be replaced, and the built-in one is
    // still there beside others.
    assert_eq!(
        count(args(&["--config", &file, "--default-preset", "default"])).await,
        1
    );
}

/// `GET /v1/refs/{key}`: live or not, its version and its rows; 404 for
/// a key the catalog does not know.
#[tokio::test(flavor = "multi_thread")]
async fn a_reference_is_looked_up_by_key() {
    let scratch = TempDir::new("refs");
    let dir = scratch.0.join("catalog");
    let mut writer = store(&dir, 10);
    let node = Node::start(config(dir_source(&dir))).await.expect("a node");
    let router = node.router();
    let path = |r: u32| format!("/v1/refs/{}", uuid(&key_of(r)));

    let found = get_json(&router, &path(4)).await;
    assert_eq!(found["key"], uuid(&key_of(4)));
    assert_eq!(found["live"], true);
    assert_eq!(found["version"], VERSION + 4);
    assert_eq!(found["rows"], 300);
    assert_eq!(found["lsn"], Value::Null);
    // The key may be written in capitals.
    let upper = format!("/v1/refs/{}", uuid(&key_of(4)).to_uppercase());
    assert_eq!(get_json(&router, &upper).await, found);

    // Unknown: a key nobody added.
    let (status, error) = get(&router, &path(99)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(error["error"].as_str().is_some());

    // A replaced reference: the new version and rows; a removed key is still
    // known, not live, at the version of its removal.
    writer
        .upsert(key_of(4), VERSION + 500, rows(4).into_iter().take(120))
        .expect("an upsert");
    assert!(
        writer
            .remove_key(key_of(5), VERSION + 600)
            .expect("a removal")
    );
    writer.save().expect("a save");
    wait_for(&router, "generation", 2).await;
    let found = get_json(&router, &path(4)).await;
    assert_eq!(
        (
            found["live"].clone(),
            found["version"].clone(),
            found["rows"].clone()
        ),
        (true.into(), (VERSION + 500).into(), 120.into())
    );
    let found = get_json(&router, &path(5)).await;
    assert_eq!(found["live"], false);
    assert_eq!(found["version"], VERSION + 600);
    assert_eq!(found["rows"], Value::Null);
    // A key added later is found after the next load.
    writer.upsert(key_of(50), 7, rows(50)).expect("an upsert");
    writer.save().expect("a save");
    wait_for(&router, "generation", 3).await;
    let found = get_json(&router, &path(50)).await;
    assert_eq!(
        (
            found["live"].clone(),
            found["version"].clone(),
            found["rows"].clone()
        ),
        (true.into(), 7.into(), 300.into())
    );
    node.stop().await;
}

/// Callers name references by key, so a catalog whose references have none
/// is refused unless the server is told to serve it for what it is.
#[tokio::test(flavor = "multi_thread")]
async fn a_catalog_without_keys_is_refused_unless_allowed() {
    let scratch = TempDir::new("keyless");
    let dir = scratch.0.join("catalog");
    drop(keyless_store(&dir, 6));
    let err = Node::start(config(dir_source(&dir)))
        .await
        .expect_err("keyless");
    assert!(err.contains("6 of 6 live references have no key"), "{err}");
    assert!(err.contains("--allow-keyless"), "{err}");

    let mut allowed = config(dir_source(&dir));
    allowed.allow_keyless = true;
    let node = Node::start(allowed).await.expect("a node");
    let router = node.router();
    let (status, found) = search(&router, "/v1/search", &clip(3)).await;
    assert_eq!(status, StatusCode::OK);
    let candidates = found["candidates"].as_array().unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0]["key"], Value::Null);
    assert_eq!(candidates[0]["reference"], 3);
    // No key is known.
    let (status, error) = get(&router, "/v1/refs/5a5a5a5a-5a5a-5a5a-5a5a-5a5a00000003").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(
        error["error"].as_str().unwrap().contains("no keys"),
        "{error}"
    );
    node.stop().await;

    // Some of the references keyed and some not is as bad.
    let mixed = scratch.0.join("mixed");
    let mut writer = keyless_store(&mixed, 4);
    writer.upsert(key_of(9), 1, rows(9)).expect("an upsert");
    writer.save().expect("a save");
    let err = Node::start(config(dir_source(&mixed)))
        .await
        .expect_err("mixed");
    assert!(err.contains("4 of 5 live references have no key"), "{err}");
    // Removing the references without keys makes it servable.
    for id in 0..4 {
        assert!(writer.remove(id));
    }
    writer.save().expect("a save");
    let node = Node::start(config(dir_source(&mixed)))
        .await
        .expect("a node");
    let (_, found) = search(&node.router(), "/v1/search", &clip(9)).await;
    assert_eq!(best(&found), expect_best(9));
    node.stop().await;
}

/// A reload that would bring references without keys is refused like a
/// broken one: the catalog served stays, and the refusal is counted.
#[tokio::test(flavor = "multi_thread")]
async fn a_reload_without_keys_is_refused() {
    let scratch = TempDir::new("keyless-reload");
    let dir = scratch.0.join("catalog");
    let mut writer = store(&dir, 5);
    let node = Node::start(config(dir_source(&dir))).await.expect("a node");
    let router = node.router();
    writer.add(rows(5)).expect("an addition");
    writer.save().expect("a save");
    let until = Instant::now() + Duration::from_secs(10);
    while !metrics(&router)
        .await
        .lines()
        .any(|l| l == "hashtally_reload_errors_total 1")
    {
        assert!(Instant::now() < until, "the refusal is counted");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(get_json(&router, "/status").await["generation"], 1);
    assert_eq!(
        best(&search(&router, "/v1/search", &clip(2)).await.1),
        expect_best(2)
    );
    // A save with the reference keyed is loaded.
    assert!(writer.remove(5));
    writer.upsert(key_of(6), 1, rows(6)).expect("an upsert");
    writer.save().expect("a save");
    wait_for(&router, "generation", 3).await;
    assert_eq!(
        best(&search(&router, "/v1/search", &clip(6)).await.1),
        expect_best(6)
    );
    node.stop().await;
}

/// A save to the directory served is picked up by the next check, and the
/// searches after it see the new references.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_generation_is_swapped_in() {
    let scratch = TempDir::new("reload");
    let dir = scratch.0.join("catalog");
    let mut writer = store(&dir, 10);
    let node = Node::start(config(dir_source(&dir))).await.expect("a node");
    let router = node.router();
    assert_eq!(
        best(&search(&router, "/v1/search", &clip(3)).await.1),
        expect_best(3)
    );
    let (_, found) = search(&router, "/v1/search", &clip(10)).await;
    assert!(
        found["candidates"].as_array().unwrap().is_empty(),
        "not yet added"
    );

    writer
        .upsert(key_of(10), VERSION + 10, rows(10))
        .expect("an upsert");
    writer.save().expect("a save");
    wait_for(&router, "generation", 2).await;
    let (_, found) = search(&router, "/v1/search", &clip(10)).await;
    assert_eq!(best(&found), expect_best(10));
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
    assert_eq!(
        best(&search(&router, "/v1/search", &clip(5)).await.1),
        expect_best(5)
    );

    writer
        .upsert(key_of(12), VERSION + 12, rows(12))
        .expect("an upsert");
    assert!(writer.remove(5));
    writer.compact().expect("a compaction");
    writer.save().expect("a save");
    wait_for(&router, "generation", 2).await;
    assert_eq!(
        best(&search(&router, "/v1/search", &clip(12)).await.1),
        expect_best(12)
    );
    let (_, found) = search(&router, "/v1/search", &clip(5)).await;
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

/// A snapshot renamed over the one served replaces it. A snapshot holds no
/// keys, so it is served only where keyless catalogs are allowed.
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
    let err = Node::start(config(Source::Snapshot(path.clone())))
        .await
        .expect_err("a snapshot has no keys");
    assert!(err.contains("no key"), "{err}");
    let mut config = config(Source::Snapshot(path.clone()));
    config.allow_keyless = true;
    let node = Node::start(config).await.expect("a node");
    let router = node.router();
    let (_, found) = search(&router, "/v1/search", &clip(2)).await;
    assert_eq!(found["candidates"][0]["key"], Value::Null);
    assert_eq!(found["candidates"][0]["reference"], 2);
    assert_eq!(found["generation"], Value::Null);
    write(6);
    wait_for(&router, "version", 2).await;
    let (_, found) = search(&router, "/v1/search", &clip(5)).await;
    assert_eq!(found["candidates"][0]["reference"], 5);
    node.stop().await;
}

/// A source that holds no catalog stops the start, rather than serving
/// nothing.
#[tokio::test(flavor = "multi_thread")]
async fn no_catalog_no_node() {
    let scratch = TempDir::new("empty");
    let err = Node::start(config(dir_source(&scratch.0)))
        .await
        .expect_err("no manifest");
    assert!(err.contains("MANIFEST"), "{err}");
}

/// One line of the answer of `/v1/admin/digests`, read back.
#[derive(Debug, PartialEq, Eq)]
struct Digest {
    key: String,
    version: u64,
    rows: u64,
    checksum: u64,
}

/// The lines of an answer: each is JSON, compact, and ends in a newline.
fn digests_of(bytes: &[u8]) -> Vec<Digest> {
    let text = std::str::from_utf8(bytes).expect("UTF-8");
    assert!(text.is_empty() || text.ends_with('\n'), "ends in a newline");
    text.lines()
        .map(|line| {
            let json: Value = serde_json::from_str(line).expect("a line of JSON");
            let names: Vec<&str> = json
                .as_object()
                .expect("an object")
                .keys()
                .map(String::as_str)
                .collect();
            assert_eq!(names, ["checksum", "key", "rows", "version"], "{line}");
            assert!(
                line.starts_with(r#"{"key":""#) && !line.contains(' '),
                "compact: {line}"
            );
            let number = |name: &str| json[name].as_u64().expect("a number");
            Digest {
                key: json["key"].as_str().expect("a string").to_owned(),
                version: number("version"),
                rows: number("rows"),
                // A string, so that no reader rounds it.
                checksum: json["checksum"]
                    .as_str()
                    .expect("a string")
                    .parse()
                    .expect("digits"),
            }
        })
        .collect()
}

/// The digest of the rows of reference `r` as a pass over them would make it, with
/// the checksum worked out here and not by the library's pass.
fn naive_digest(r: u32) -> Digest {
    let distinct: std::collections::BTreeSet<(u32, u32)> = rows(r).into_iter().collect();
    Digest {
        key: uuid(&key_of(r)),
        version: VERSION + u64::from(r),
        rows: distinct.len() as u64,
        checksum: distinct.iter().fold(0u64, |sum, &(hash, time)| {
            sum.wrapping_add(ReferenceDigest::row_checksum(hash, time))
        }),
    }
}

async fn digests(router: &Router, query: &str) -> (StatusCode, HeaderMap, Vec<u8>) {
    let uri = format!("/v1/admin/digests{query}");
    call_full(router, Request::get(uri).body(Body::empty()).unwrap()).await
}

/// The digests are the live references with keys, sorted by key, with the
/// version, the distinct rows and a checksum of them; the headers name the
/// catalog they are of, and a reload changes both.
#[tokio::test(flavor = "multi_thread")]
async fn the_digests_are_the_live_keyed_references_sorted_by_key() {
    let scratch = TempDir::new("digests");
    let dir = scratch.0.join("catalog");
    let mut writer = store(&dir, 12);
    assert!(
        writer
            .remove_key(key_of(5), VERSION + 600)
            .expect("a removal")
    );
    writer.save().expect("a save");
    let node = Node::start(config(dir_source(&dir))).await.expect("a node");
    let router = node.router();

    let (status, headers, bytes) = digests(&router, "").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[header::CONTENT_TYPE], "application/x-ndjson");
    let status_now = get_json(&router, "/status").await;
    assert_eq!(headers["x-catalog-version"], "1");
    assert_eq!(
        headers["x-catalog-generation"].to_str().unwrap(),
        status_now["generation"].to_string()
    );
    let got = digests_of(&bytes);
    let want: Vec<Digest> = (0..12).filter(|&r| r != 5).map(naive_digest).collect();
    assert_eq!(got, want);
    assert!(got.windows(2).all(|w| w[0].key < w[1].key), "sorted by key");

    // A reference added and saved is in the answer once the node has
    // loaded it, and the headers say which load.
    writer
        .upsert(key_of(20), VERSION + 20, rows(20))
        .expect("an upsert");
    writer.save().expect("a save");
    wait_for(&router, "version", 2).await;
    let (_, headers, bytes) = digests(&router, "").await;
    assert_eq!(headers["x-catalog-version"], "2");
    let want: Vec<Digest> = (0..12)
        .filter(|&r| r != 5)
        .chain([20])
        .map(naive_digest)
        .collect();
    assert_eq!(digests_of(&bytes), want);
    node.stop().await;
}

/// Two nodes whose catalogs hold the same data by different histories answer
/// the same bytes; a catalog with one row of one reference changed differs
/// in that reference's line and in no other, however many threads ran.
#[tokio::test(flavor = "multi_thread")]
async fn nodes_with_the_same_data_give_the_same_digests() {
    let scratch = TempDir::new("digests-same");
    let (a_dir, b_dir, c_dir) = (
        scratch.0.join("a"),
        scratch.0.join("b"),
        scratch.0.join("c"),
    );
    store(&a_dir, 10);
    // B: the references in the other order, each first at an older version
    // with other rows, rows shuffled and repeated, merged and saved.
    let mut b = CatalogStore::create(&b_dir).expect("a store");
    b.set_spill_postings(0);
    for r in (0..10).rev() {
        b.upsert(key_of(r), 1, rows(r + 100)).expect("an upsert");
        let mut again = rows(r);
        again.reverse();
        again.extend(rows(r).into_iter().take(40));
        b.upsert(key_of(r), VERSION + u64::from(r), again)
            .expect("an upsert");
    }
    b.compact().expect("a compaction");
    b.save().expect("a save");
    // C: as A but for one row of reference 4.
    let mut c = CatalogStore::create(&c_dir).expect("a store");
    c.set_spill_postings(0);
    for r in 0..10 {
        let mut mine = rows(r);
        if r == 4 {
            mine[17].1 += 1;
        }
        c.upsert(key_of(r), VERSION + u64::from(r), mine)
            .expect("an upsert");
    }
    c.save().expect("a save");

    let mut answers = Vec::new();
    for dir in [&a_dir, &b_dir, &c_dir] {
        let node = Node::start(config(dir_source(dir))).await.expect("a node");
        let router = node.router();
        let (status, _, one) = digests(&router, "").await;
        assert_eq!(status, StatusCode::OK);
        for threads in [2, 5, 64] {
            let (_, _, many) = digests(&router, &format!("?threads={threads}")).await;
            assert_eq!(many, one, "{threads} threads");
        }
        answers.push(one);
        node.stop().await;
    }
    assert_eq!(answers[0], answers[1], "the same data, the same bytes");
    let (a, c) = (digests_of(&answers[0]), digests_of(&answers[2]));
    let differing: Vec<&str> = a
        .iter()
        .zip(&c)
        .filter(|(a, c)| a != c)
        .map(|(a, _)| a.key.as_str())
        .collect();
    assert_eq!(differing, [uuid(&key_of(4))]);
    let (a4, c4) = (&a[4], &c[4]);
    assert_eq!((a4.version, a4.rows), (c4.version, c4.rows));
    assert_ne!(a4.checksum, c4.checksum);
}

/// A catalog served without keys has no digests: an empty answer, with the
/// headers.
#[tokio::test(flavor = "multi_thread")]
async fn a_catalog_without_keys_has_no_digests() {
    let scratch = TempDir::new("digests-keyless");
    let dir = scratch.0.join("catalog");
    keyless_store(&dir, 4);
    let mut keyless = config(dir_source(&dir));
    keyless.allow_keyless = true;
    let node = Node::start(keyless).await.expect("a node");
    let (status, headers, bytes) = digests(&node.router(), "").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes, b"");
    assert_eq!(headers["x-catalog-version"], "1");
    node.stop().await;
}

/// One pass runs at a time: a request while another pass has not finished
/// writing is a 503, and one is taken again as soon as the caller of the
/// first has gone.
#[tokio::test(flavor = "multi_thread")]
async fn one_pass_runs_at_a_time() {
    // About 130 bytes a line: far more than the chunks the answer queues.
    const REFS: u32 = 4_000;
    let scratch = TempDir::new("digests-one");
    let dir = scratch.0.join("catalog");
    let mut writer = CatalogStore::create(&dir).expect("a store");
    for r in 0..REFS {
        writer
            .upsert(key_of(r), 1, [(r, 0), (r + 1, 1)])
            .expect("an upsert");
    }
    writer.save().expect("a save");
    let node = Node::start(config(dir_source(&dir))).await.expect("a node");
    let router = node.router();

    // The first answer is started and not read.
    let first = router
        .clone()
        .oneshot(credentials::authorized(
            Request::get("/v1/admin/digests")
                .body(Body::empty())
                .unwrap(),
        ))
        .await
        .expect("an answer");
    assert_eq!(first.status(), StatusCode::OK);
    let (status, headers, bytes) = digests(&router, "").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(headers[header::RETRY_AFTER], "1");
    assert_error(status, &headers, &bytes, StatusCode::SERVICE_UNAVAILABLE);

    // The first caller reads a little and goes.
    let mut body = first.into_body();
    let frame = body.frame().await.expect("a frame").expect("no error");
    assert!(frame.into_data().is_ok_and(|data| !data.is_empty()));
    drop(body);
    let until = Instant::now() + Duration::from_secs(10);
    let bytes = loop {
        let (status, _, bytes) = digests(&router, "").await;
        if status == StatusCode::OK {
            break bytes;
        }
        assert!(
            Instant::now() < until,
            "the pass is released when its caller goes"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let got = digests_of(&bytes);
    assert_eq!(got.len(), REFS as usize);
    assert!(got.windows(2).all(|w| w[0].key < w[1].key));
    node.stop().await;
}
