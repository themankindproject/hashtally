//! Slow and greedy callers of the client port, as a process: a head that does
//! not come, a body that does not come, connections that are too many, bodies
//! that are too many at once, and a node that is told to stop meanwhile.
//!
//! The real server binary runs with clocks of a fraction of a second (`--header-
//! timeout-ms`, `--body-timeout-ms`), and is called over TLS 1.3 by raw
//! connections that send what they send and then wait. What is held: each of
//! them is cut off by the clock the configuration gives it, an answer to a
//! caller that has none of the node's time is made at once, nobody else waits
//! for any of it, and what a node holds for a caller it gives back when the
//! caller goes.

#![cfg(unix)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use hashtally::{CatalogStore, Key};
use hashtally_server::Role;
use rustls::pki_types::ServerName;
use rustls::{ClientConnection, StreamOwned};
use serde_json::Value;

#[path = "group/certs.rs"]
mod certs;
#[path = "crash/client.rs"]
mod client;
#[path = "group/credentials.rs"]
mod credentials;

use client::Client;
use credentials::{ClientFiles, credentials};

const BINARY: &str = env!("CARGO_BIN_EXE_hashtally-server");

/// A directory removed at the end of the test.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "hashtally-server-slow-{name}-{}-{n}",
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

fn key() -> Key {
    [0x5A; 16]
}

fn rows() -> Vec<(u32, u32)> {
    (0..200u32)
        .map(|i| (i.wrapping_mul(2_654_435_761) % 50_000, 100 + i * 30))
        .collect()
}

fn body() -> Vec<u8> {
    rows()
        .iter()
        .flat_map(|&(h, t)| h.to_le_bytes().into_iter().chain(t.to_le_bytes()))
        .collect()
}

/// A server process, and the lines it logs. Dropping it kills it.
struct Server {
    child: Child,
    lines: Arc<Mutex<Vec<String>>>,
    reader: Option<JoinHandle<()>>,
    addr: SocketAddr,
}

impl Server {
    /// Start a node over a catalog of `scratch` with the flags `extra`.
    fn start(scratch: &TempDir, files: &ClientFiles, extra: &[&str]) -> Self {
        let dir = scratch.0.join("catalog");
        if !dir.exists() {
            let mut store = CatalogStore::create(&dir).expect("a store");
            store.upsert(key(), 1, rows()).expect("an upsert");
            store.save().expect("a save");
        }
        let mut child = Command::new(BINARY)
            .args(["--dir", dir.to_str().unwrap(), "--listen", "127.0.0.1:0"])
            .args(["--search-threads", "2", "--poll-ms", "60000"])
            .arg("--tls-cert")
            .arg(&files.cert)
            .arg("--tls-key")
            .arg(&files.key)
            .arg("--tokens")
            .arg(&files.tokens)
            .args(extra)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("the server");
        let lines = Arc::new(Mutex::new(Vec::new()));
        let (send, listening) = std::sync::mpsc::channel();
        let stdout = child.stdout.take().unwrap();
        let sink = lines.clone();
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Ok(event) = serde_json::from_str::<Value>(&line)
                    && event["event"] == "listening"
                    && let Some(addr) = event["addr"].as_str().and_then(|a| a.parse().ok())
                {
                    let _ = send.send(addr);
                }
                sink.lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(line);
            }
        });
        let addr = listening
            .recv_timeout(Duration::from_secs(60))
            .unwrap_or_else(|_| {
                let _ = child.kill();
                panic!(
                    "the node did not listen:\n{}",
                    lines.lock().unwrap().join("\n")
                );
            });
        Self {
            child,
            lines,
            reader: Some(reader),
            addr,
        }
    }

    /// Everything the node has logged so far.
    fn log(&self) -> String {
        self.lines
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .join("\n")
    }

    /// A caller that sends the token of each route's role and reads what it
    /// is answered.
    fn client(&self) -> Client {
        Client::connect(self.addr, Duration::from_secs(30)).expect("a connection")
    }

    /// The value of the counter `name` (with its labels, if it has some) of
    /// `/metrics`.
    fn counter(&self, name: &str) -> u64 {
        let text =
            String::from_utf8(self.client().get("/metrics").expect("an answer").body).unwrap();
        text.lines()
            .find_map(|l| l.strip_prefix(name)?.trim().parse().ok())
            .unwrap_or_else(|| panic!("no {name} in {text}"))
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

type Raw = StreamOwned<ClientConnection, TcpStream>;

/// A TLS 1.3 connection to the node, the handshake done, that the test writes
/// to as it likes. Reads give up after `timeout`, once the handshake is done.
fn raw(addr: SocketAddr, timeout: Duration) -> Raw {
    let tcp = TcpStream::connect_timeout(&addr, Duration::from_secs(10)).expect("a connection");
    tcp.set_nodelay(true).unwrap();
    // The handshake takes as long as a busy machine needs: it is not what a test
    // of a slow caller measures.
    let patience = Some(Duration::from_secs(10));
    tcp.set_read_timeout(patience).unwrap();
    tcp.set_write_timeout(patience).unwrap();
    let name = ServerName::try_from(credentials::CLIENT_NAME).unwrap();
    let conn = ClientConnection::new(client::tls_config(credentials().ca_pem()), name).unwrap();
    let mut stream = StreamOwned::new(conn, tcp);
    while stream.conn.is_handshaking() {
        stream
            .conn
            .complete_io(&mut stream.sock)
            .expect("a handshake");
    }
    stream.sock.set_read_timeout(Some(timeout)).unwrap();
    stream.sock.set_write_timeout(Some(timeout)).unwrap();
    stream
}

fn bearer(role: Role) -> String {
    format!("Bearer {}", credentials().token(role, 0))
}

/// The head of a request, with the token of `role`.
fn head(method: &str, path: &str, role: Option<Role>, length: usize) -> String {
    let authorization = role.map_or_else(String::new, |role| {
        format!("authorization: {}\r\n", bearer(role))
    });
    format!(
        "{method} {path} HTTP/1.1\r\nhost: node\r\n{authorization}content-length: {length}\r\n\r\n"
    )
}

/// What the node has sent on `stream` until it closes it or `within` passes:
/// the bytes, and whether the node closed.
fn read_until_closed(stream: &mut Raw, within: Duration) -> (Vec<u8>, bool) {
    let by = Instant::now() + within;
    let mut seen = Vec::new();
    let mut buf = [0u8; 4096];
    while Instant::now() < by {
        match stream.read(&mut buf) {
            Ok(0) => return (seen, true),
            Ok(n) => seen.extend_from_slice(&buf[..n]),
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            // A reset, or a close without a TLS close notify.
            Err(_) => return (seen, true),
        }
    }
    (seen, false)
}

fn status_of(answer: &[u8]) -> Option<u16> {
    let text = String::from_utf8_lossy(answer);
    text.strip_prefix("HTTP/1.1 ")?
        .split(' ')
        .next()?
        .parse()
        .ok()
}

/// The flags of clocks of a fraction of a second.
const FAST: [&str; 6] = [
    "--header-timeout-ms",
    "600",
    "--body-timeout-ms",
    "600",
    "--write-timeout-ms",
    "600",
];

#[test]
fn a_head_that_does_not_come_ends_the_connection_and_holds_up_nobody() {
    let scratch = TempDir::new("head");
    let files = credentials().write(&scratch.0.join("client"));
    let server = Server::start(&scratch, &files, &FAST);

    // Half a head, and then nothing: the slowloris.
    let started = Instant::now();
    let mut slow = raw(server.addr, Duration::from_millis(100));
    slow.write_all(b"POST /v1/search HTTP/1.1\r\nhost: node\r\nx-a: b\r\n")
        .unwrap();
    // Others are answered while it stalls.
    assert_eq!(
        server.client().get("/readyz").expect("an answer").status,
        200
    );
    let (seen, closed) = read_until_closed(&mut slow, Duration::from_secs(10));
    let took = started.elapsed();
    assert!(closed, "the connection is still open after {took:?}");
    assert!(
        took >= Duration::from_millis(500) && took < Duration::from_secs(5),
        "{took:?}"
    );
    // Cut off, or told so; never answered as a request.
    assert!(
        seen.is_empty() || status_of(&seen) == Some(408),
        "{:?}",
        String::from_utf8_lossy(&seen)
    );
    // Nothing of the caller is logged: not where it came from.
    let log = server.log();
    assert!(
        !log.contains("127.0.0.1") || log.contains("\"listening\""),
        "{log}"
    );
    for line in log.lines().filter(|l| !l.contains("\"listening\"")) {
        assert!(!line.contains("127.0.0.1"), "{line}");
    }
}

#[test]
fn a_head_that_trickles_is_cut_off_at_the_time_of_the_head_not_of_each_byte() {
    let scratch = TempDir::new("trickle");
    let files = credentials().write(&scratch.0.join("client"));
    let server = Server::start(&scratch, &files, &FAST);

    let started = Instant::now();
    let mut slow = raw(server.addr, Duration::from_millis(20));
    let head = b"GET /readyz HTTP/1.1\r\nhost: node\r\nx-padding: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let mut cut = None;
    for byte in head {
        // A byte every 100 ms, which never leaves it silent for the clock.
        if slow.write_all(&[*byte]).is_err() || slow.flush().is_err() {
            cut = Some(started.elapsed());
            break;
        }
        std::thread::sleep(Duration::from_millis(80));
        let mut buf = [0u8; 256];
        match slow.read(&mut buf) {
            Ok(0) => {
                cut = Some(started.elapsed());
                break;
            }
            Ok(_) => {}
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(_) => {
                cut = Some(started.elapsed());
                break;
            }
        }
        if started.elapsed() > Duration::from_secs(6) {
            break;
        }
    }
    let cut = cut.expect("the node cut the connection off");
    // 600 ms for the whole head: not a clock that every byte starts again.
    assert!(cut < Duration::from_secs(3), "{cut:?}");
}

#[test]
fn an_idle_connection_is_closed_after_the_clock() {
    let scratch = TempDir::new("idle");
    let files = credentials().write(&scratch.0.join("client"));
    let server = Server::start(&scratch, &files, &FAST);

    let mut conn = raw(server.addr, Duration::from_millis(100));
    conn.write_all(
        head("GET", "/readyz", None, 0)
            .replace("content-length: 0\r\n", "")
            .as_bytes(),
    )
    .unwrap();
    let started = Instant::now();
    let (seen, closed) = read_until_closed(&mut conn, Duration::from_secs(10));
    assert!(closed, "an idle connection is kept");
    assert_eq!(
        status_of(&seen),
        Some(200),
        "{:?}",
        String::from_utf8_lossy(&seen)
    );
    let took = started.elapsed();
    assert!(
        took >= Duration::from_millis(400) && took < Duration::from_secs(5),
        "{took:?}"
    );
}

#[test]
fn a_body_that_does_not_come_is_answered_408_and_the_connection_closed() {
    let scratch = TempDir::new("body");
    let files = credentials().write(&scratch.0.join("client"));
    let server = Server::start(&scratch, &files, &FAST);

    let mut slow = raw(server.addr, Duration::from_millis(100));
    let rows = body();
    slow.write_all(head("POST", "/v1/search", Some(Role::Search), rows.len()).as_bytes())
        .unwrap();
    slow.write_all(&rows[..100]).unwrap();
    let started = Instant::now();
    let (seen, closed) = read_until_closed(&mut slow, Duration::from_secs(10));
    assert_eq!(
        status_of(&seen),
        Some(408),
        "{:?}",
        String::from_utf8_lossy(&seen)
    );
    assert!(
        closed,
        "the connection is kept after a body that was cut off"
    );
    let took = started.elapsed();
    assert!(took < Duration::from_secs(4), "{took:?}");
    let text = String::from_utf8_lossy(&seen);
    assert!(text.contains("did not arrive"), "{text}");
    // The same body sent whole, on a new connection, is a search.
    let found = server
        .client()
        .send("POST", "/v1/search", &[], &rows)
        .expect("an answer");
    assert_eq!(found.status, 200);
}

#[test]
fn a_body_with_no_token_is_refused_before_a_byte_of_it_is_read() {
    let scratch = TempDir::new("untoken");
    let files = credentials().write(&scratch.0.join("client"));
    // A body clock that would be seen if the body were waited for.
    let server = Server::start(&scratch, &files, &["--body-timeout-ms", "20000"]);

    for (role, wanted) in [(None, 401), (Some(Role::Write), 403)] {
        let mut conn = raw(server.addr, Duration::from_millis(100));
        conn.write_all(head("POST", "/v1/search", role, 8 << 20).as_bytes())
            .unwrap();
        let started = Instant::now();
        let (seen, _) = read_until_closed(&mut conn, Duration::from_millis(1500));
        assert_eq!(
            status_of(&seen),
            Some(wanted),
            "{:?}",
            String::from_utf8_lossy(&seen)
        );
        assert!(started.elapsed() < Duration::from_secs(2));
    }
}

#[test]
fn connections_past_the_limit_are_closed_and_counted() {
    let scratch = TempDir::new("many");
    let files = credentials().write(&scratch.0.join("client"));
    let server = Server::start(
        &scratch,
        &files,
        &["--max-connections", "6", "--header-timeout-ms", "20000"],
    );

    // Six held: every place there is.
    let mut held: Vec<Raw> = (0..6)
        .map(|_| raw(server.addr, Duration::from_secs(5)))
        .collect();
    // The seventh finds no room: its TCP connection is closed, so that its
    // handshake does not finish.
    let seventh = TcpStream::connect_timeout(&server.addr, Duration::from_secs(5)).unwrap();
    seventh
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut late = StreamOwned::new(
        ClientConnection::new(
            client::tls_config(credentials().ca_pem()),
            ServerName::try_from(credentials::CLIENT_NAME).unwrap(),
        )
        .unwrap(),
        seventh,
    );
    let refused = late.write_all(b"GET /readyz HTTP/1.1\r\nhost: node\r\n\r\n");
    let mut seen = Vec::new();
    let read = late.read_to_end(&mut seen);
    assert!(
        refused.is_err() || read.is_err() || seen.is_empty(),
        "a connection past the limit was served: {:?}",
        String::from_utf8_lossy(&seen)
    );
    // A place that is given back is taken again, by this test's question.
    drop(held.pop());
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let again =
            Client::connect(server.addr, Duration::from_secs(5)).and_then(|mut c| c.get("/readyz"));
        if again.is_ok_and(|r| r.status == 200) {
            break;
        }
        assert!(Instant::now() < deadline, "the places were not given back");
        std::thread::sleep(Duration::from_millis(50));
    }
    // The connection past the limit was counted.
    drop(held.pop());
    std::thread::sleep(Duration::from_millis(200));
    let shed = server.counter("hashtally_tls_handshakes_total{outcome=\"shed\"} ");
    assert!(shed >= 1, "{shed}");
}

#[test]
fn bodies_being_read_are_bounded_and_the_room_is_given_back() {
    let scratch = TempDir::new("room");
    let files = credentials().write(&scratch.0.join("client"));
    // Room for 100 KB of bodies in flight; a clock that does not matter here.
    let server = Server::start(
        &scratch,
        &files,
        &[
            "--max-inflight-bytes",
            "100000",
            "--body-timeout-ms",
            "30000",
        ],
    );

    // A holds all of it: a body that says it is 100 KB, and sends a little.
    let mut a = raw(server.addr, Duration::from_millis(100));
    a.write_all(head("POST", "/v1/search", Some(Role::Search), 100_000).as_bytes())
        .unwrap();
    a.write_all(&body()[..64]).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    // B is answered 503 at once, with a retry-after, and without its body.
    let started = Instant::now();
    let refused = server
        .client()
        .send("POST", "/v1/search", &[], &body())
        .expect("an answer");
    assert_eq!(
        refused.status,
        503,
        "{:?}",
        String::from_utf8_lossy(&refused.body)
    );
    assert_eq!(refused.header("retry-after"), Some("1"));
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    // Not for a request that has no body to read.
    assert_eq!(
        server.client().get("/readyz").expect("an answer").status,
        200
    );
    // When A goes, the room is free again.
    drop(a);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let again = server.client().send("POST", "/v1/search", &[], &body());
        if again.is_ok_and(|r| r.status == 200) {
            break;
        }
        assert!(Instant::now() < deadline, "the room was not given back");
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(server.counter("hashtally_requests_busy_total ") >= 1);
}

#[test]
fn a_head_over_the_limit_is_refused() {
    let scratch = TempDir::new("big");
    let files = credentials().write(&scratch.0.join("client"));
    let server = Server::start(&scratch, &files, &FAST);

    let mut conn = raw(server.addr, Duration::from_millis(100));
    let padding = "a".repeat(200 << 10);
    conn.write_all(
        format!("GET /readyz HTTP/1.1\r\nhost: node\r\nx-padding: {padding}\r\n\r\n").as_bytes(),
    )
    .ok();
    let (seen, _) = read_until_closed(&mut conn, Duration::from_secs(5));
    let status = status_of(&seen);
    assert!(
        status.is_none() || status == Some(431) || status == Some(400),
        "{:?}",
        String::from_utf8_lossy(&seen)
    );
    // And the node is as it was.
    assert_eq!(
        server.client().get("/readyz").expect("an answer").status,
        200
    );
}

#[test]
fn a_node_told_to_stop_does_not_wait_for_a_caller_that_has_stopped_sending() {
    let scratch = TempDir::new("stop");
    let files = credentials().write(&scratch.0.join("client"));
    let mut server = Server::start(&scratch, &files, &FAST);

    // In the middle of a body, and silent.
    let mut slow = raw(server.addr, Duration::from_millis(100));
    slow.write_all(head("POST", "/v1/search", Some(Role::Search), 1600).as_bytes())
        .unwrap();
    slow.write_all(&body()[..100]).unwrap();
    std::thread::sleep(Duration::from_millis(100));
    let sent = Command::new("kill")
        .args(["-TERM", &server.child.id().to_string()])
        .status()
        .expect("kill");
    assert!(sent.success());
    let started = Instant::now();
    let status = loop {
        if let Some(status) = server.child.try_wait().expect("wait") {
            break status;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the node did not stop"
        );
        std::thread::sleep(Duration::from_millis(20));
    };
    assert!(status.success(), "{status}");
    let _ = (Path::new(""), &slow);
}
