//! What a request may hold of the node: the size of its body, the rows of a
//! reference, the time its body may take, and the room that bodies being read
//! may take together. The routers are driven directly, as the other tests of
//! the routes are; the sockets (a head that does not come, connections that are
//! too many) are in tests/slow.rs.

#![cfg(unix)]

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, Bytes, HttpBody as _};
use axum::http::{HeaderMap, Request, StatusCode, header};
use hashtally::CatalogStore;
use hashtally_server::ops::BatchBuilder;
use hashtally_server::{Config, Log, Node, Source};
use http_body_util::BodyExt;
use serde_json::Value;
use tower::ServiceExt;

#[path = "group/certs.rs"]
mod certs;
#[path = "group/credentials.rs"]
mod credentials;

use credentials::{authorized, credentials};

/// A directory removed at the end of the test.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "hashtally-server-limits-{name}-{}-{n}",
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

const KEY: &str = "5a5a5a5a-5a5a-5a5a-5a5a-5a5a5a5a5a5a";

fn rows(n: u32) -> Vec<(u32, u32)> {
    (0..n)
        .map(|i| (i.wrapping_mul(2_654_435_761) % 50_000, 100 + i * 30))
        .collect()
}

fn body(pairs: &[(u32, u32)]) -> Vec<u8> {
    pairs
        .iter()
        .flat_map(|&(h, t)| h.to_le_bytes().into_iter().chain(t.to_le_bytes()))
        .collect()
}

/// A node that writes its store, with the limits `tune` sets.
async fn start(scratch: &TempDir, tune: impl FnOnce(&mut Config)) -> Node {
    let (store, wal) = (scratch.0.join("store"), scratch.0.join("wal"));
    let mut seeded = CatalogStore::create(&store).expect("a store");
    seeded.upsert([0x5A; 16], 1, rows(200)).expect("an upsert");
    seeded.save().expect("a save");
    drop(seeded);
    let mut config = Config::new(Source::Store { path: store, wal });
    config.search_threads = 2;
    config.log = Log::off();
    config.tokens = Some(credentials().token_source());
    tune(&mut config);
    Node::start(config).await.expect("a node")
}

struct Answer {
    status: StatusCode,
    headers: HeaderMap,
    body: Vec<u8>,
}

impl Answer {
    fn error(&self) -> String {
        let parsed: Value = serde_json::from_slice(&self.body).unwrap_or_else(|_| {
            panic!(
                "an error is JSON: {:?}",
                String::from_utf8_lossy(&self.body)
            )
        });
        parsed["error"].as_str().expect("a message").to_owned()
    }
}

async fn send(router: &Router, mut request: Request<Body>) -> Answer {
    // What a client does: a body of a length it knows says so.
    if !request.headers().contains_key(header::CONTENT_LENGTH)
        && let Some(length) = request.body().size_hint().exact()
        && length > 0
    {
        request
            .headers_mut()
            .insert(header::CONTENT_LENGTH, length.into());
    }
    let response = router
        .clone()
        .oneshot(authorized(request))
        .await
        .expect("an answer");
    let (status, headers) = (response.status(), response.headers().clone());
    let body = response
        .into_body()
        .collect()
        .await
        .expect("the body")
        .to_bytes()
        .to_vec();
    Answer {
        status,
        headers,
        body,
    }
}

fn search(bytes: Vec<u8>) -> Request<Body> {
    Request::post("/v1/search").body(Body::from(bytes)).unwrap()
}

fn put(version: u64, bytes: Vec<u8>) -> Request<Body> {
    Request::put(format!("/v1/refs/{KEY}"))
        .header("x-version", version.to_string())
        .body(Body::from(bytes))
        .unwrap()
}

/// A body of the chunks `chunks`, which says nothing of its length (as a
/// chunked body does not), and after them does not end.
fn unending(chunks: Vec<Vec<u8>>) -> Body {
    let mut chunks = chunks.into_iter();
    Body::from_stream(futures_util::stream::poll_fn(move |_| {
        chunks.next().map_or(std::task::Poll::Pending, |c| {
            std::task::Poll::Ready(Some(Ok::<_, std::io::Error>(Bytes::from(c))))
        })
    }))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_body_over_the_limit_is_a_413_whether_or_not_it_says_how_long_it_is() {
    let scratch = TempDir::new("big");
    let node = start(&scratch, |c| {
        c.max_body = 8 * 100;
        c.max_write_body = 8 * 100;
    })
    .await;
    let router = node.router();
    // Within it.
    assert_eq!(
        send(&router, search(body(&rows(100)))).await.status,
        StatusCode::OK
    );
    // Over it, and said so: refused before a byte is read.
    let started = Instant::now();
    let request = Request::post("/v1/search")
        .header(header::CONTENT_LENGTH, "801")
        .body(unending(vec![vec![0; 8]]))
        .unwrap();
    let answer = send(&router, request).await;
    assert_eq!(
        answer.status,
        StatusCode::PAYLOAD_TOO_LARGE,
        "{}",
        answer.error()
    );
    assert!(started.elapsed() < Duration::from_secs(2));
    // Over it, and not saying: refused when it is, though the body goes on.
    let request = Request::post("/v1/search")
        .body(unending(vec![vec![0; 400], vec![0; 400], vec![0; 400]]))
        .unwrap();
    let answer = send(&router, request).await;
    assert_eq!(
        answer.status,
        StatusCode::PAYLOAD_TOO_LARGE,
        "{}",
        answer.error()
    );
    assert!(answer.error().contains("800"), "{}", answer.error());
    // The same for a write, and for a batch.
    let answer = send(&router, put(2, body(&rows(101)))).await;
    assert_eq!(answer.status, StatusCode::PAYLOAD_TOO_LARGE);
    let request = Request::post("/v1/refs:batch")
        .body(unending(vec![vec![0; 500], vec![0; 500]]))
        .unwrap();
    assert_eq!(
        send(&router, request).await.status,
        StatusCode::PAYLOAD_TOO_LARGE
    );
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reference_of_too_many_rows_is_a_413_in_a_put_and_in_a_batch() {
    let scratch = TempDir::new("rows");
    let node = start(&scratch, |c| c.max_rows = 10).await;
    let router = node.router();
    assert_eq!(
        send(&router, put(2, body(&rows(10)))).await.status,
        StatusCode::OK
    );
    let answer = send(&router, put(3, body(&rows(11)))).await;
    assert_eq!(answer.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(answer.error().contains("11 rows"), "{}", answer.error());
    let key = [0x5A; 16];
    let mut batch = BatchBuilder::new();
    batch
        .upsert(&key, 4, rows(10))
        .upsert(&[0x5B; 16], 1, rows(11));
    let request = Request::post("/v1/refs:batch")
        .body(Body::from(batch.finish()))
        .unwrap();
    let answer = send(&router, request).await;
    assert_eq!(answer.status, StatusCode::PAYLOAD_TOO_LARGE);
    // A row count that is a lie, over the limit, is refused without being
    // believed: it asks for nothing.
    let mut lie = BatchBuilder::new();
    lie.upsert(&key, 5, rows(1));
    let mut lie = lie.finish();
    lie[25..29].copy_from_slice(&u32::MAX.to_le_bytes());
    let request = Request::post("/v1/refs:batch")
        .body(Body::from(lie))
        .unwrap();
    assert_eq!(
        send(&router, request).await.status,
        StatusCode::PAYLOAD_TOO_LARGE
    );
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_body_that_does_not_come_in_time_is_a_408_for_a_search_a_write_and_a_batch() {
    let scratch = TempDir::new("slow");
    let node = start(&scratch, |c| c.body_timeout = Duration::from_millis(200)).await;
    let router = node.router();
    for (what, request) in [
        (
            "a search",
            Request::post("/v1/search")
                .body(unending(vec![vec![0; 16]]))
                .unwrap(),
        ),
        (
            "a write",
            Request::put(format!("/v1/refs/{KEY}"))
                .header("x-version", "9")
                .body(unending(vec![vec![0; 16]]))
                .unwrap(),
        ),
        (
            "a batch",
            Request::post("/v1/refs:batch")
                .body(unending(vec![vec![1; 16]]))
                .unwrap(),
        ),
    ] {
        let started = Instant::now();
        let answer = send(&router, request).await;
        let took = started.elapsed();
        assert_eq!(
            answer.status,
            StatusCode::REQUEST_TIMEOUT,
            "{what}: {}",
            answer.error()
        );
        assert!(
            answer.error().contains("did not arrive"),
            "{what}: {}",
            answer.error()
        );
        assert!(
            took >= Duration::from_millis(150) && took < Duration::from_secs(3),
            "{what}: {took:?}"
        );
    }
    // A body that comes in time is not touched by the clock.
    assert_eq!(
        send(&router, search(body(&rows(50)))).await.status,
        StatusCode::OK
    );
    // And the node is not the worse for it: nothing of the cut writes was
    // queued, the next write is applied.
    assert_eq!(
        send(&router, put(2, body(&rows(20)))).await.status,
        StatusCode::OK
    );
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn bodies_that_would_pass_the_room_are_a_503_before_they_are_read() {
    let scratch = TempDir::new("room");
    let node = start(&scratch, |c| {
        c.max_inflight_bytes = 1000;
        // A body that does not come stays for a while.
        c.body_timeout = Duration::from_secs(30);
    })
    .await;
    let router = node.router();

    // One that says 800 bytes and sends 8: it holds 800 of the 1000.
    let holder = {
        let router = router.clone();
        tokio::spawn(async move {
            let request = Request::post("/v1/search")
                .header(header::CONTENT_LENGTH, "800")
                .body(unending(vec![vec![0; 8]]))
                .unwrap();
            send(&router, request).await.status
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    // One that says 400 does not fit, and is told so at once, with a retry-after.
    let started = Instant::now();
    let request = Request::post("/v1/search")
        .header(header::CONTENT_LENGTH, "400")
        .body(unending(vec![vec![0; 8]]))
        .unwrap();
    let answer = send(&router, request).await;
    assert_eq!(
        answer.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{}",
        answer.error()
    );
    assert_eq!(answer.headers[header::RETRY_AFTER], "1");
    assert!(started.elapsed() < Duration::from_secs(1));
    // One that says 200 does, and so does a lookup, which has no body.
    assert_eq!(
        send(&router, search(body(&rows(25)))).await.status,
        StatusCode::OK
    );
    let lookup = Request::get(format!("/v1/refs/{KEY}"))
        .body(Body::empty())
        .unwrap();
    assert_eq!(send(&router, lookup).await.status, StatusCode::OK);
    // A request that does not say is counted at its route's limit: all of
    // the room, so the first is taken and a second finds none.
    holder.abort();
    let _ = holder.await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let chunked = {
        let router = router.clone();
        tokio::spawn(async move {
            let request = Request::post("/v1/search")
                .body(unending(vec![vec![0; 8]]))
                .unwrap();
            send(&router, request).await.status
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let answer = send(&router, search(body(&rows(2)))).await;
    assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
    chunked.abort();
    let _ = chunked.await;
    // The room is given back when a request goes: abandoned, or answered.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        send(&router, search(body(&rows(25)))).await.status,
        StatusCode::OK
    );
    let text = send(
        &router,
        Request::get("/metrics").body(Body::empty()).unwrap(),
    )
    .await;
    let text = String::from_utf8(text.body).unwrap();
    let busy: u64 = text
        .lines()
        .find_map(|l| {
            l.strip_prefix("hashtally_requests_busy_total ")?
                .parse()
                .ok()
        })
        .expect("the counter");
    assert_eq!(busy, 2, "{text}");
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_search_for_more_memory_than_one_may_have_is_a_422() {
    let scratch = TempDir::new("search-memory");
    let node = start(&scratch, |c| c.search_memory = 10_000).await;
    let router = node.router();
    let search = |n| {
        Request::post("/v1/search")
            .body(Body::from(body(&rows(n))))
            .unwrap()
    };
    // The rows of the one reference, which survives: 200 runs to read.
    let answer = send(&router, search(200)).await;
    assert_eq!(answer.status, StatusCode::UNPROCESSABLE_ENTITY);
    let message = answer.error();
    assert!(message.contains("bytes of memory"), "{message}");
    // A search that needs little goes on being answered.
    let answer = send(&router, search(20)).await;
    assert_eq!(answer.status, StatusCode::OK, "{:?}", answer.body);
    let metrics = send(
        &router,
        Request::get("/metrics").body(Body::empty()).unwrap(),
    )
    .await;
    let text = String::from_utf8(metrics.body).unwrap();
    for line in [
        "hashtally_search_memory_refusals_total 1",
        "hashtally_searches_total{outcome=\"failed\"} 1",
    ] {
        assert!(text.lines().any(|l| l == line), "{line} in\n{text}");
    }
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_that_asks_for_everything_is_answered_not_a_failure_of_the_search() {
    // The options a request sets itself are numbers, taken from the query
    // string: a number at the end of its range is a search, or a refusal, but
    // not a panic of the search thread (which would be a 500).
    let scratch = TempDir::new("numbers");
    let node = start(&scratch, |_| {}).await;
    let router = node.router();
    for query in [
        "min_total_votes=4294967295",
        "min_best_votes=4294967295&fanout=18446744073709551615",
        "offset_tolerance=4294967295",
        "near_bins=4294967295&second_peak=true",
        "min_noise_bins=18446744073709551615",
        "max_times=18446744073709551615&fanout=0",
        "fanout=0&max_times=0&offset_tolerance=0&near_bins=0&min_noise_bins=0",
    ] {
        let request = Request::post(format!("/v1/search?{query}"))
            .body(Body::from(body(&rows(200))))
            .unwrap();
        let answer = send(&router, request).await;
        assert!(
            matches!(
                answer.status,
                StatusCode::OK | StatusCode::UNPROCESSABLE_ENTITY
            ),
            "{query}: {} {}",
            answer.status,
            String::from_utf8_lossy(&answer.body)
        );
    }
    node.stop().await;
}
