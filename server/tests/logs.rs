//! The log: one JSON line per state change, per slow search and per
//! error, read back as JSON; and no token value in any of them.

use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use hashtally::{CatalogStore, Key};
use hashtally_server::{Config, Log, Node, Role, Source};
use http_body_util::BodyExt;
use serde_json::Value;
use tower::ServiceExt;

#[path = "group/certs.rs"]
mod certs;
#[path = "crash/client.rs"]
mod client;
#[path = "group/credentials.rs"]
mod credentials;

/// A token a caller might send that the node does not have, and a part of it
/// that is as telling.
const TOKEN: &str = "tok_9f3a7c51-SECRET-d41d8cd9-0123456789";
const TOKEN_PART: &str = "SECRET-d41d";

/// Every token of the test process's credentials, which the node knows.
fn valid_tokens() -> Vec<String> {
    Role::ALL
        .iter()
        .flat_map(|&role| (0..credentials::TOKENS_PER_ROLE).map(move |n| (role, n)))
        .map(|(role, n)| credentials::credentials().token(role, n).to_owned())
        .collect()
}

/// A directory removed at the end of the test.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "hashtally-server-log-{name}-{}-{n}",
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

fn clip(r: u32) -> Vec<(u32, u32)> {
    let mut out: Vec<(u32, u32)> = rows(r).into_iter().map(|(h, t)| (h, t - 40)).collect();
    out.extend((0..100u32).map(|i| (20_000 + i, i)));
    out
}

fn key_of(r: u32) -> Key {
    let mut key = [0x5A; 16];
    key[12..].copy_from_slice(&r.to_be_bytes());
    key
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
        store
            .upsert(key_of(r), 1_000 + u64::from(r), rows(r))
            .expect("an upsert");
    }
    store.save().expect("a save");
    store
}

/// What the log wrote, to read back.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Captured {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).expect("UTF-8")
    }

    /// Every line as JSON: each is one object, or the test fails.
    fn lines(&self) -> Vec<Value> {
        lines_of(&self.text())
    }
}

fn lines_of(text: &str) -> Vec<Value> {
    assert!(
        text.is_empty() || text.ends_with('\n'),
        "a last line without its end"
    );
    text.lines()
        .map(|line| {
            let parsed: Value =
                serde_json::from_str(line).unwrap_or_else(|e| panic!("not JSON ({e}): {line:?}"));
            assert!(parsed.is_object(), "{line}");
            parsed
        })
        .collect()
}

fn events(lines: &[Value]) -> Vec<&str> {
    lines
        .iter()
        .map(|l| l["event"].as_str().expect("an event"))
        .collect()
}

/// Every line has the time, level and event, in a form a log service reads.
fn assert_framed(lines: &[Value]) {
    for line in lines {
        let ts = line["ts"].as_str().expect("a ts").as_bytes();
        assert_eq!(ts.len(), 24, "{line}");
        for (at, want) in [
            (4, b'-'),
            (7, b'-'),
            (10, b'T'),
            (13, b':'),
            (16, b':'),
            (19, b'.'),
            (23, b'Z'),
        ] {
            assert_eq!(ts[at], want, "{line}");
        }
        assert!(["info", "warn", "error"].contains(&line["level"].as_str().expect("a level")));
        assert!(line["event"].as_str().is_some_and(|e| !e.is_empty()));
    }
}

fn config(source: Source, log: &Captured) -> Config {
    let mut config = Config::new(source);
    config.poll = Duration::from_millis(20);
    config.search_threads = 2;
    config.log = Log::to(log.clone());
    config.tokens = Some(credentials::credentials().token_source());
    config
}

fn dir_source(path: &Path) -> Source {
    Source::Dir {
        path: path.to_owned(),
        sync_from: None,
    }
}

async fn call(router: &Router, request: Request<Body>) -> (StatusCode, Vec<u8>) {
    let request = credentials::authorized(request);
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

async fn post(router: &Router, uri: &str, pairs: &[(u32, u32)]) -> StatusCode {
    let request = Request::post(uri).body(Body::from(body(pairs))).unwrap();
    call(router, request).await.0
}

async fn metrics(router: &Router) -> String {
    let (_, text) = call(
        router,
        Request::get("/metrics").body(Body::empty()).unwrap(),
    )
    .await;
    String::from_utf8(text).unwrap()
}

async fn until(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let by = Instant::now() + Duration::from_secs(10);
    while !done().await {
        assert!(Instant::now() < by, "{what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The state changes, the slow searches and the errors of a node's life,
/// in the order they happened, each a line of JSON.
#[tokio::test(flavor = "multi_thread")]
async fn the_log_reads_back_as_json_lines() {
    let scratch = TempDir::new("events");
    let dir = scratch.0.join("catalog");
    let mut writer = store(&dir, 10);
    let log = Captured::default();
    let mut config = config(dir_source(&dir), &log);
    // Every search is slow, to see each one.
    config.slow_search = Duration::from_nanos(1);
    let node = Node::start(config).await.expect("a node");
    let router = node.router();

    // A search that is answered, one that is refused for its deadline.
    assert_eq!(post(&router, "/v1/search", &clip(3)).await, StatusCode::OK);
    let request = Request::post("/v1/search")
        .header("x-deadline-ms", "0")
        .body(Body::from(body(&clip(3))))
        .unwrap();
    assert_eq!(call(&router, request).await.0, StatusCode::GATEWAY_TIMEOUT);
    // Requests that are refused before they are searched are not slow searches.
    let status = post(&router, "/v1/search?nope=1", &clip(3)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // A new catalog, then one the server refuses.
    writer
        .upsert(key_of(10), 1_010, rows(10))
        .expect("an upsert");
    writer.save().expect("a save");
    until("the reload", async || {
        metrics(&router).await.contains("hashtally_reloads_total 1")
    })
    .await;
    writer.add(rows(11)).expect("an addition");
    writer.save().expect("a save");
    until("the refusal", async || {
        metrics(&router)
            .await
            .contains("hashtally_reload_errors_total 1")
    })
    .await;
    // Only a change is a line: the second call changes nothing.
    node.set_ready(false);
    node.set_ready(false);
    node.stop().await;

    let lines = log.lines();
    assert_framed(&lines);
    assert_eq!(
        events(&lines),
        [
            "loaded",
            "ready",
            "slow_search",
            "slow_search",
            "loaded",
            "reload_failed",
            "ready",
            "stopped"
        ]
    );
    assert_loads_and_readiness(&lines);
    assert_slow_searches(&lines);
    // The refusal: an error, with the reason and the version kept.
    let failed = by_event(&lines, "reload_failed");
    assert_eq!(failed[0]["level"], "error");
    assert_eq!(failed[0]["kept_version"], 2);
    assert!(
        failed[0]["error"].as_str().unwrap().contains("no key"),
        "{}",
        failed[0]
    );
    assert_eq!(by_event(&lines, "stopped")[0]["level"], "info");
}

fn by_event<'a>(lines: &'a [Value], event: &str) -> Vec<&'a Value> {
    lines.iter().filter(|l| l["event"] == event).collect()
}

/// The two loads and the two changes of readiness of a node's life.
fn assert_loads_and_readiness(lines: &[Value]) {
    let loaded = by_event(lines, "loaded");
    assert_eq!(loaded[0]["level"], "info");
    for (line, version, keys) in [(loaded[0], 1, 10), (loaded[1], 2, 11)] {
        assert_eq!(line["version"], version, "{line}");
        assert_eq!(line["generation"], version, "{line}");
        assert_eq!(line["references"], keys, "{line}");
        assert_eq!(line["keys"], keys, "{line}");
    }
    assert_eq!(loaded[0]["postings"], 3000);
    let ready = by_event(lines, "ready");
    assert_eq!(ready.len(), 2);
    assert_eq!(
        (&ready[0]["ready"], &ready[1]["ready"]),
        (&Value::Bool(true), &Value::Bool(false))
    );
}

/// The slow ones: where the time went and how each ended.
fn assert_slow_searches(lines: &[Value]) {
    let slow = by_event(lines, "slow_search");
    for line in &slow {
        assert_eq!(line["level"], "warn");
        assert_eq!(line["preset"], "default");
        assert_eq!(line["rows"], clip(3).len());
        assert!(line["request_us"].as_u64().is_some() && line["search_us"].as_u64().is_some());
    }
    assert_eq!(
        (&slow[0]["outcome"], &slow[0]["status"]),
        (&Value::from("ok"), &Value::from(200))
    );
    assert!(slow[0]["candidates"].as_u64().unwrap() >= 1);
    assert!(slow[0]["request_us"].as_u64() >= slow[0]["search_us"].as_u64());
    assert_eq!(
        (&slow[1]["outcome"], &slow[1]["status"]),
        (&Value::from("expired"), &Value::from(504))
    );
    assert_eq!(slow[1]["search_us"], 0);
}

/// A search is slow by the threshold in the configuration: nothing below it
/// is logged, and zero turns the log of searches off.
#[tokio::test(flavor = "multi_thread")]
async fn only_a_search_over_the_threshold_is_logged() {
    let scratch = TempDir::new("threshold");
    let dir = scratch.0.join("catalog");
    drop(store(&dir, 10));
    for (threshold, logged) in [
        (Duration::from_secs(60), 0),
        (Duration::ZERO, 0),
        (Duration::from_nanos(1), 5),
    ] {
        let log = Captured::default();
        let mut config = config(dir_source(&dir), &log);
        config.slow_search = threshold;
        let node = Node::start(config).await.expect("a node");
        let router = node.router();
        for r in 0..5 {
            assert_eq!(post(&router, "/v1/search", &clip(r)).await, StatusCode::OK);
        }
        node.stop().await;
        let lines = log.lines();
        assert_eq!(
            lines.iter().filter(|l| l["event"] == "slow_search").count(),
            logged,
            "{threshold:?}"
        );
        assert_framed(&lines);
    }
}

/// The slow-search threshold comes from the configuration file, in ms.
#[test]
fn the_threshold_is_set_in_the_file_and_by_a_flag() {
    let scratch = TempDir::new("threshold-file");
    let file = scratch.0.join("hashtally.toml");
    std::fs::write(&file, "slow_search_ms = 40\n").unwrap();
    let args = |extra: &[&str]| {
        let mut args = vec![
            "--dir".to_owned(),
            "/c".to_owned(),
            "--config".to_owned(),
            file.display().to_string(),
        ];
        args.extend(extra.iter().map(|&a| a.to_owned()));
        Config::from_args(args).unwrap().unwrap().slow_search
    };
    assert_eq!(args(&[]), Duration::from_millis(40));
    assert_eq!(args(&["--slow-search-ms", "7"]), Duration::from_millis(7));
    let plain = Config::from_args(["--dir".to_owned(), "/c".to_owned()])
        .unwrap()
        .unwrap();
    assert_eq!(plain.slow_search, Duration::from_millis(250));
}

/// A token in any part of a request reaches no line of the log: not in a
/// header, a parameter, a path or a body, whether the request is searched,
/// refused or slow, and whether the token is one the node has or not. The
/// lines of a request name the role of its token and nothing else of it, and
/// no line names the caller's address.
#[allow(
    clippy::too_many_lines,
    reason = "each place a token could reach a log, one after another"
)]
#[tokio::test(flavor = "multi_thread")]
async fn no_token_value_reaches_a_log_line() {
    let scratch = TempDir::new("tokens");
    let dir = scratch.0.join("catalog");
    drop(store(&dir, 10));
    let log = Captured::default();
    let mut config = config(dir_source(&dir), &log);
    config.slow_search = Duration::from_nanos(1);
    let node = Node::start(config).await.expect("a node");
    let router = node.router();

    // The token of the route's role is sent as the node's callers send it (`call`
    // adds it); the made-up one is everywhere else.
    let with_token = |request: axum::http::request::Builder| {
        request
            .header("x-api-key", TOKEN)
            .header("cookie", format!("session={TOKEN}"))
    };
    let mut slow_ones = 0;
    // Searched, and slow: the token in the headers and in the rows.
    let request = with_token(Request::post("/v1/search"))
        .body(Body::from(body(&clip(2))))
        .unwrap();
    assert_eq!(call(&router, request).await.0, StatusCode::OK);
    slow_ones += 1;
    let mut junk = TOKEN.as_bytes().to_vec();
    junk.resize(junk.len().div_ceil(8) * 8, b'!');
    let request = with_token(Request::post("/v1/search"))
        .body(Body::from(junk))
        .unwrap();
    assert_eq!(call(&router, request).await.0, StatusCode::OK);
    slow_ones += 1;
    // Refused: in a parameter's name and value, in the preset, the deadline.
    for uri in [
        format!("/v1/search?preset={TOKEN}"),
        format!("/v1/search?{TOKEN}=1"),
        format!("/v1/search?min_total_votes={TOKEN}"),
        format!("/v1/search?token={TOKEN}"),
    ] {
        let request = with_token(Request::post(uri))
            .body(Body::from(body(&clip(2))))
            .unwrap();
        assert_eq!(call(&router, request).await.0, StatusCode::BAD_REQUEST);
    }
    let request = with_token(Request::post("/v1/search"))
        .header("x-deadline-ms", TOKEN)
        .body(Body::from(body(&clip(2))))
        .unwrap();
    assert_eq!(call(&router, request).await.0, StatusCode::BAD_REQUEST);
    // Lookups and paths that are not routes.
    for (uri, want) in [
        (format!("/v1/refs/{TOKEN}"), StatusCode::BAD_REQUEST),
        (format!("/{TOKEN}"), StatusCode::NOT_FOUND),
        (format!("/v1/{TOKEN}/search"), StatusCode::NOT_FOUND),
        (
            "/v1/refs/5a5a5a5a-5a5a-5a5a-5a5a-5a5a000000ff".to_owned(),
            StatusCode::NOT_FOUND,
        ),
    ] {
        let request = with_token(Request::get(uri)).body(Body::empty()).unwrap();
        assert_eq!(call(&router, request).await.0, want);
    }
    // The digests: in the headers, in the parameters, and a pass that runs.
    for (uri, want) in [
        (
            format!("/v1/admin/digests?threads={TOKEN}"),
            StatusCode::BAD_REQUEST,
        ),
        (
            format!("/v1/admin/digests?{TOKEN}=1"),
            StatusCode::BAD_REQUEST,
        ),
        ("/v1/admin/digests".to_owned(), StatusCode::OK),
    ] {
        let request = with_token(Request::get(uri)).body(Body::empty()).unwrap();
        assert_eq!(call(&router, request).await.0, want);
    }
    // Refused for a token: a valid one of another role, and one the node does
    // not have, in the header. The first is logged, by role; the second came
    // within the second and is only counted.
    let other_role = Request::post("/v1/search")
        .header(
            "authorization",
            format!(
                "Bearer {}",
                credentials::credentials().token(Role::Write, 1)
            ),
        )
        .body(Body::from(body(&clip(2))))
        .unwrap();
    assert_eq!(call(&router, other_role).await.0, StatusCode::FORBIDDEN);
    let unknown = Request::post("/v1/search")
        .header("authorization", format!("Bearer {TOKEN}"))
        .body(Body::from(body(&clip(2))))
        .unwrap();
    assert_eq!(call(&router, unknown).await.0, StatusCode::UNAUTHORIZED);
    until("the line of the digest pass", async || {
        log.lines().iter().any(|l| l["event"] == "digests")
    })
    .await;
    node.stop().await;

    let text = log.text();
    assert!(
        !text.contains(TOKEN) && !text.contains(TOKEN_PART),
        "{text}"
    );
    for token in valid_tokens() {
        assert!(
            !text.contains(&token),
            "a valid token is in the log: {text}"
        );
        assert!(!text.contains(&token[..12]), "part of a token: {text}");
    }
    // Nothing of where a request came from: the loopback address is nowhere.
    assert!(
        !text.contains("127.0.0.1") && !text.contains("::1"),
        "{text}"
    );
    let by_role = |event: &str| -> Vec<String> {
        log.lines()
            .iter()
            .filter(|l| l["event"] == event)
            .map(|l| l["role"].as_str().unwrap_or("").to_owned())
            .collect()
    };
    assert!(by_role("slow_search").iter().all(|r| r == "search"));
    assert_eq!(by_role("digests"), ["admin"]);
    let denied: Vec<Value> = log
        .lines()
        .into_iter()
        .filter(|l| l["event"] == "denied")
        .collect();
    assert_eq!(denied.len(), 1, "a refusal a second: {denied:?}");
    assert_eq!(
        (
            &denied[0]["reason"],
            &denied[0]["needed"],
            &denied[0]["presented"]
        ),
        (
            &Value::from("forbidden"),
            &Value::from("search"),
            &Value::from("write")
        )
    );
    assert_eq!(denied[0]["level"], "warn");
    assert_eq!(denied[0]["also"], 0, "no refusal came before it");
    for forbidden in ["authorization", "Bearer", "cookie", "x-api-key"] {
        assert!(
            !text.to_lowercase().contains(&forbidden.to_lowercase()),
            "{forbidden} in {text}"
        );
    }
    let lines = log.lines();
    assert_eq!(
        lines.iter().filter(|l| l["event"] == "slow_search").count(),
        slow_ones
    );
    assert_eq!(events(&lines).first(), Some(&"loaded"));
    assert_eq!(events(&lines).last(), Some(&"stopped"));
}

/// One request on its own connection, over TLS and with the token of its
/// route's role: the status and the body.
fn http(addr: &str, method: &str, path: &str, body: &[u8]) -> (u16, String) {
    let addr: std::net::SocketAddr = addr.parse().expect("an address");
    let mut client = client::Client::connect(addr, Duration::from_secs(60)).expect("a connection");
    let answer = client.send(method, path, &[], body).expect("an answer");
    (
        answer.status,
        String::from_utf8_lossy(&answer.body).into_owned(),
    )
}

/// A server process and what it has written to its standard output, line
/// by line, as it writes it.
struct Process {
    child: std::process::Child,
    lines: mpsc::Receiver<String>,
    reader: std::thread::JoinHandle<()>,
    /// Every line read so far.
    seen: Vec<String>,
}

impl Process {
    fn start(dir: &Path, args: &[&str]) -> Self {
        let credentials = credentials::credentials().flags(&dir.with_file_name("client"));
        let mut child = Command::new(env!("CARGO_BIN_EXE_hashtally-server"))
            .args(["--dir", dir.to_str().unwrap(), "--listen", "127.0.0.1:0"])
            .args(credentials)
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("the server");
        let stdout = child.stdout.take().unwrap();
        let (send, lines) = mpsc::channel::<String>();
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if send.send(line).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            lines,
            reader,
            seen: Vec::new(),
        }
    }

    /// Read lines, each of which must be JSON, until one of `event`.
    fn wait_for(&mut self, event: &str) -> Value {
        let by = Instant::now() + Duration::from_secs(60);
        loop {
            let left = by.saturating_duration_since(Instant::now());
            let line = self
                .lines
                .recv_timeout(left)
                .unwrap_or_else(|_| panic!("no {event} line in {:?}", self.seen));
            self.seen.push(line.clone());
            let parsed: Value =
                serde_json::from_str(&line).unwrap_or_else(|e| panic!("{e}: {line:?}"));
            if parsed["event"] == event {
                return parsed;
            }
        }
    }

    /// Send SIGTERM, wait for the exit, and return what is left of the
    /// standard output and all of the standard error.
    fn terminate(mut self) -> (std::process::ExitStatus, String, String) {
        let killed = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status()
            .expect("kill");
        assert!(killed.success());
        let by = Instant::now() + Duration::from_secs(60);
        let exit = loop {
            if let Some(exit) = self.child.try_wait().expect("a wait") {
                break exit;
            }
            assert!(Instant::now() < by, "the server did not stop");
            std::thread::sleep(Duration::from_millis(20));
        };
        self.reader.join().expect("the reader");
        self.seen.extend(self.lines.try_iter());
        let mut stderr = String::new();
        self.child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        (exit, format!("{}\n", self.seen.join("\n")), stderr)
    }
}

/// The real process: JSON lines on its standard output, nothing on its
/// standard error, a state change at each step of its life, and no token.
#[cfg(unix)]
#[test]
fn the_process_writes_json_lines_to_stdout() {
    let scratch = TempDir::new("process");
    let dir = scratch.0.join("catalog");
    drop(store(&dir, 30));
    let mut server = Process::start(&dir, &["--search-threads", "2", "--slow-search-ms", "1"]);
    let listening = server.wait_for("listening");
    let addr = listening["addr"].as_str().expect("an address").to_owned();
    assert!(
        !addr.ends_with(":0"),
        "the address bound, not the one asked for: {addr}"
    );

    // A heavy search, with a token in the request, which is slow.
    // Three times the rows of every reference's clip, so that even an
    // optimised build takes more than the millisecond of the threshold.
    let heavy: Vec<(u32, u32)> = (0..90).flat_map(|r| clip(r % 30)).collect();
    assert_eq!(
        http(&addr, "POST", "/v1/search?preset=default", &body(&heavy)).0,
        200
    );
    let slow = server.wait_for("slow_search");
    assert_eq!(
        (&slow["level"], &slow["preset"], &slow["status"]),
        (
            &Value::from("warn"),
            &Value::from("default"),
            &Value::from(200)
        )
    );
    assert_eq!(slow["rows"], heavy.len());
    assert_eq!(http(&addr, "GET", &format!("/v1/refs/{TOKEN}"), &[]).0, 400);

    // A signal: not ready, then stopped, and the exit is clean.
    let (exit, stdout, stderr) = server.terminate();
    assert!(exit.success(), "{exit}");
    assert_eq!(stderr, "", "everything is on stdout");
    assert!(
        !stdout.contains(TOKEN) && !stdout.contains(TOKEN_PART),
        "{stdout}"
    );
    for token in valid_tokens() {
        assert!(!stdout.contains(&token), "a token is in the log: {stdout}");
    }
    let lines = lines_of(&stdout);
    assert_framed(&lines);
    // The one line that names an address is the one that says where the node
    // listens: not the caller's.
    for line in stdout.lines().filter(|l| l.contains("127.0.0.1")) {
        assert!(line.contains("\"event\":\"listening\""), "{line}");
    }
    assert!(
        by_event(&lines, "slow_search")
            .iter()
            .all(|l| l["role"] == "search")
    );
    let kinds = events(&lines);
    let at = |event| {
        kinds
            .iter()
            .position(|&k| k == event)
            .unwrap_or_else(|| panic!("no {event} in {kinds:?}"))
    };
    for (before, after) in [
        ("loaded", "ready"),
        ("ready", "listening"),
        ("listening", "slow_search"),
        ("slow_search", "draining"),
        ("draining", "stopped"),
    ] {
        assert!(
            at(before) < at(after),
            "{before} before {after} in {kinds:?}"
        );
    }
    let readiness: Vec<bool> = by_event(&lines, "ready")
        .iter()
        .map(|l| l["ready"].as_bool().unwrap())
        .collect();
    assert_eq!(readiness, [true, false]);
    assert_eq!(kinds.last(), Some(&"stopped"));
}

/// A node whose log no one reads goes on answering, health probes too, and
/// stops when it is told to: the pipe of its standard output is full, and no
/// thread that answers waits for it. What was logged meanwhile is there when the
/// log is read again.
#[cfg(unix)]
#[test]
fn a_node_answers_though_no_one_reads_its_log() {
    /// The pipe of the standard output holds this much.
    const PIPE: usize = 64 << 10;

    let scratch = TempDir::new("stalled");
    let dir = scratch.0.join("catalog");
    drop(store(&dir, 30));
    // Slow by the threshold, as in the test above: each is a line of about 200
    // bytes, and together they are more than twice what the pipe holds.
    let heavy: Vec<(u32, u32)> = (0..90).flat_map(|r| clip(r % 30)).collect();
    let heavy = body(&heavy);
    for read_again in [true, false] {
        let mut child = Command::new(env!("CARGO_BIN_EXE_hashtally-server"))
            .args(["--dir", dir.to_str().unwrap(), "--listen", "127.0.0.1:0"])
            .args(["--slow-search-ms", "1"])
            .args(credentials::credentials().flags(&dir.with_file_name("client")))
            .stdout(Stdio::piped())
            .spawn()
            .expect("the server");
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let mut text = String::new();
        let addr: std::net::SocketAddr = loop {
            let at = text.len();
            assert_ne!(stdout.read_line(&mut text).expect("a line"), 0, "{text}");
            let line: Value = serde_json::from_str(&text[at..]).expect("JSON");
            if line["event"] == "listening" {
                let addr = line["addr"].as_str().expect("an address");
                break addr.parse().expect("an address");
            }
        };

        // From here on no one reads.
        let wait = Duration::from_secs(10);
        let mut caller = client::Client::connect(addr, wait).expect("a connection");
        for i in 0..700 {
            let answer = caller
                .send("POST", "/v1/search?preset=default", &[], &heavy)
                .unwrap_or_else(|e| {
                    let _ = child.kill();
                    panic!("search {i} was not answered: {e}")
                });
            assert_eq!(answer.status, 200, "search {i}");
        }
        let health = client::Client::connect(addr, wait)
            .and_then(|mut probe| probe.send("GET", "/healthz", &[], &[]))
            .expect("the probe is answered");
        assert_eq!(health.status, 200);

        let killed = Command::new("kill")
            .args(["-TERM", &child.id().to_string()])
            .status()
            .expect("kill");
        assert!(killed.success());
        if read_again {
            stdout.read_to_string(&mut text).expect("the rest");
        }
        let by = Instant::now() + Duration::from_secs(20);
        let exit = loop {
            if let Some(exit) = child.try_wait().expect("a wait") {
                break exit;
            }
            if Instant::now() > by {
                let _ = child.kill();
                panic!("the node did not stop (read again: {read_again})");
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        assert!(exit.success(), "{exit}");
        if read_again {
            assert!(text.len() > 2 * PIPE, "{} bytes fit the pipe", text.len());
            let lines = lines_of(&text);
            assert_eq!(events(&lines).last(), Some(&"stopped"));
            assert_eq!(by_event(&lines, "log_lines_lost").len(), 0);
        }
    }
}

/// A server that cannot start says why as a line of JSON, with the level
/// error, and exits with a failure; a bad command line is refused before any
/// of that, with a message on the standard error and the code 2.
#[cfg(unix)]
#[test]
fn a_failed_start_is_an_error_line() {
    fn with<'a>(dir: &'a str, extra: &[&'a str]) -> Vec<&'a str> {
        let mut args = vec!["--dir", dir, "--listen", "127.0.0.1:0"];
        args.extend(extra);
        args
    }
    let scratch = TempDir::new("failed");
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_hashtally-server"))
            .args(args)
            .output()
            .expect("the server")
    };
    let credentials = credentials::credentials().flags(&scratch.0.join("client"));
    let dir = scratch.0.to_str().unwrap();
    let mut args = with(dir, &[]);
    args.extend(credentials.iter().map(String::as_str));
    let output = run(&args);
    assert_eq!(output.status.code(), Some(1));
    let lines = lines_of(&String::from_utf8(output.stdout).unwrap());
    assert_eq!(events(&lines), ["failed"]);
    assert_eq!(lines[0]["level"], "error");
    assert!(
        lines[0]["error"].as_str().unwrap().contains("MANIFEST"),
        "{}",
        lines[0]
    );

    // There is no plaintext port to fall back to: a node without its
    // certificate, or without tokens, says so and does not listen, whatever
    // else it is given.
    let files = credentials::credentials().write(&scratch.0.join("client"));
    for (extra, wants) in [
        (vec![], "TLS only"),
        (vec!["--tokens", files.tokens.to_str().unwrap()], "TLS only"),
        (
            vec![
                "--tls-cert",
                files.cert.to_str().unwrap(),
                "--tls-key",
                files.key.to_str().unwrap(),
            ],
            "--tokens",
        ),
    ] {
        let output = run(&with(dir, &extra));
        assert_eq!(output.status.code(), Some(1), "{extra:?}");
        let lines = lines_of(&String::from_utf8(output.stdout).unwrap());
        assert_eq!(events(&lines), ["failed"], "{extra:?}");
        let error = lines[0]["error"].as_str().unwrap();
        assert!(error.contains(wants), "{error} for {extra:?}");
        assert!(
            !error.contains("MANIFEST"),
            "it failed before the catalog: {error}"
        );
    }
    let output = run(&with(dir, &["--tls-cert", files.cert.to_str().unwrap()]));
    assert_eq!(
        output.status.code(),
        Some(2),
        "a certificate without its key"
    );

    let output = run(&["--bogus"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(
        String::from_utf8(output.stderr)
            .unwrap()
            .contains("unknown argument --bogus")
    );
    assert_eq!(output.stdout.len(), 0, "nothing on the standard output");
}

/// A digest pass is one line, when it has written its last chunk: the
/// references, the threads, the time the sums took and the whole pass, and
/// how it ended.
#[tokio::test(flavor = "multi_thread")]
async fn a_digest_pass_is_logged_when_it_ends() {
    let scratch = TempDir::new("digests");
    let dir = scratch.0.join("catalog");
    drop(store(&dir, 7));
    let log = Captured::default();
    let node = Node::start(config(dir_source(&dir), &log))
        .await
        .expect("a node");
    let router = node.router();
    let request = Request::get("/v1/admin/digests?threads=3")
        .body(Body::empty())
        .unwrap();
    let (status, bytes) = call(&router, request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(String::from_utf8_lossy(&bytes).lines().count(), 7);
    until("the line of the digest pass", async || {
        log.lines().iter().any(|l| l["event"] == "digests")
    })
    .await;
    node.stop().await;

    let lines = log.lines();
    let ended: Vec<&Value> = lines.iter().filter(|l| l["event"] == "digests").collect();
    assert_eq!(ended.len(), 1);
    let line = ended[0];
    assert_eq!(line["level"], "info");
    assert_eq!(line["references"], 7);
    assert_eq!(line["threads"], 3);
    assert_eq!(line["outcome"], "complete");
    assert!(
        line["sum_ms"].is_u64() && line["total_ms"].is_u64(),
        "{line}"
    );
    assert!(
        events(&lines).iter().position(|e| *e == "digests")
            < events(&lines).iter().position(|e| *e == "stopped")
    );
}
