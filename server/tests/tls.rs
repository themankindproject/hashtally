//! The client port as a process: TLS and nothing else, and tokens and the
//! certificate taken with no restart.
//!
//! The real server binary runs, with the certificate, the key and the tokens
//! of this test process's credentials, and is called over TLS 1.3 by the test
//! client (rustls, which trusts the authority of those credentials). What is
//! held here: nothing else answers on the port (a plain HTTP request, a client
//! that speaks only TLS 1.2 and one that trusts another authority get no
//! answer), nothing a flag, a file or the environment says turns TLS off, a
//! node that stalls its handshakes does not hold up the others, and a new
//! tokens file or a new certificate is served from the next request or
//! connection after a `SIGHUP` or the poll, by the same process.

#![cfg(unix)]

use std::fmt::Write as _;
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
            "hashtally-server-tls-{name}-{}-{n}",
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

/// A catalog directory with one reference, which a node serves.
fn catalog(dir: &Path) {
    let mut store = CatalogStore::create(dir).expect("a store");
    store.upsert(key(), 1, rows()).expect("an upsert");
    store.save().expect("a save");
}

/// A server process, and the lines it logs. Dropping it kills it.
struct Server {
    child: Child,
    lines: Arc<Mutex<Vec<String>>>,
    reader: Option<JoinHandle<()>>,
    addr: SocketAddr,
}

impl Server {
    /// Start a node over a catalog of `scratch`, with the files `files` and
    /// the flags `extra`.
    fn start(scratch: &TempDir, files: &ClientFiles, extra: &[&str]) -> Self {
        let dir = scratch.0.join("catalog");
        if !dir.exists() {
            catalog(&dir);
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

    fn signal(&self, name: &str) {
        let sent = Command::new("kill")
            .args([name, &self.child.id().to_string()])
            .status()
            .expect("kill");
        assert!(sent.success());
    }

    /// The lines of the log that are events `event`.
    fn events(&self, event: &str) -> Vec<Value> {
        self.lines
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|line| line["event"] == event)
            .collect()
    }

    fn client(&self) -> Client {
        Client::connect(self.addr, Duration::from_secs(30)).expect("a connection")
    }

    /// The status of `method path` on a new connection with `authorization`
    /// (the token of the route's role when there is none).
    fn status(&self, method: &str, path: &str, authorization: Option<&str>) -> u16 {
        let mut client = self.client();
        let headers: Vec<(&str, String)> = authorization
            .map(|a| vec![("authorization", a.to_owned())])
            .unwrap_or_default();
        client
            .send(method, path, &headers, &body_for(method, path))
            .expect("an answer")
            .status
    }
}

fn body_for(method: &str, path: &str) -> Vec<u8> {
    if method == "POST" && path == "/v1/search" {
        body()
    } else {
        Vec::new()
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

/// Wait until `condition` holds, or fail.
fn until(what: &str, mut condition: impl FnMut() -> bool) {
    let by = Instant::now() + Duration::from_secs(20);
    while !condition() {
        assert!(Instant::now() < by, "gave up waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Write `text` to `path` as a deployment does: a file beside it, renamed over.
fn replace(path: &Path, text: &str) {
    let beside = path.with_extension("new");
    std::fs::write(&beside, text).expect("a file");
    std::fs::rename(&beside, path).expect("a rename");
}

/// A TLS configuration that speaks only 1.2 (rustls has it built, for the
/// archive's client).
#[allow(
    deprecated,
    reason = "rustls deprecates its ring provider; it is the server's too"
)]
fn tls12_only(ca_pem: &str) -> Arc<rustls::ClientConfig> {
    use rustls::pki_types::{CertificateDer, pem::PemObject};
    let mut roots = rustls::RootCertStore::empty();
    for ca in CertificateDer::pem_slice_iter(ca_pem.as_bytes()) {
        roots.add(ca.unwrap()).unwrap();
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    Arc::new(
        rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS12])
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    )
}

#[test]
fn the_client_port_speaks_tls_13_and_nothing_else() {
    let scratch = TempDir::new("only");
    let files = credentials().write(&scratch.0.join("client"));
    let server = Server::start(&scratch, &files, &[]);

    // TLS 1.3, with the token of the route's role: what a caller does.
    let mut client = server.client();
    assert_eq!(client.get("/status").expect("an answer").status, 200);
    assert_eq!(client.protocol().as_deref(), Some("TLSv1_3"));
    let found = client
        .send("POST", "/v1/search", &[], &body())
        .expect("an answer");
    assert_eq!(found.status, 200);
    let found: Value = serde_json::from_slice(&found.body).unwrap();
    assert_eq!(found["candidates"].as_array().map(Vec::len), Some(1));

    // Plain HTTP gets no HTTP back: the port reads a TLS handshake, and
    // answers anything else with an alert, or nothing, and closes.
    let attempt = |request: &[u8]| {
        let mut plain = TcpStream::connect(server.addr).expect("a connection");
        plain
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let _ = plain.write_all(request);
        let mut answer = Vec::new();
        let _ = plain.read_to_end(&mut answer);
        answer
    };
    for request in [
        &b"GET /healthz HTTP/1.1\r\nhost: node\r\n\r\n"[..],
        b"GET /status HTTP/1.1\r\nhost: node\r\nauthorization: Bearer nothing\r\n\r\n",
        b"POST /v1/search HTTP/1.1\r\nhost: node\r\ncontent-length: 0\r\n\r\n",
        b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n",
        b"",
    ] {
        let answer = attempt(request);
        assert!(
            !answer.starts_with(b"HTTP/") && !String::from_utf8_lossy(&answer).contains("HTTP/1.1"),
            "plain HTTP is answered: {:?}",
            String::from_utf8_lossy(&answer)
        );
    }

    // A client that speaks only TLS 1.2, and one that trusts another
    // authority, get no answer.
    let old = Client::open(
        server.addr,
        Duration::from_secs(10),
        Duration::from_secs(10),
        tls12_only(credentials().ca_pem()),
    )
    .expect("a connection");
    let mut old = old;
    assert!(old.get("/healthz").is_err(), "TLS 1.2 is refused");
    let stranger = certs::Authority::new("an authority nobody trusts");
    let strange = Client::open(
        server.addr,
        Duration::from_secs(10),
        Duration::from_secs(10),
        client::tls_config(&stranger.pem()),
    );
    assert!(strange.expect("a connection").get("/healthz").is_err());

    // Connections that never finish a handshake hold up no one else.
    let idle: Vec<TcpStream> = (0..40)
        .map(|_| TcpStream::connect(server.addr).expect("a connection"))
        .collect();
    let started = Instant::now();
    assert_eq!(server.status("GET", "/readyz", None), 200);
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "{:?}",
        started.elapsed()
    );
    drop(idle);

    // What it counted: the handshakes that failed are not the ones that did.
    let metrics =
        String::from_utf8(server.client().get("/metrics").expect("an answer").body).unwrap();
    let count = |outcome: &str| -> u64 {
        let name = format!("hashtally_tls_handshakes_total{{outcome=\"{outcome}\"}} ");
        metrics
            .lines()
            .find_map(|l| l.strip_prefix(name.as_str())?.parse().ok())
            .unwrap_or_else(|| panic!("no {name} in {metrics}"))
    };
    assert!(count("ok") >= 3, "{metrics}");
    assert!(count("failed") >= 4, "{metrics}");
    assert!(
        !server.events("tls_handshake_failed").is_empty(),
        "a failed handshake is logged"
    );
    // Never the caller's address.
    for line in server.lines.lock().unwrap().iter() {
        if !line.contains("\"event\":\"listening\"") {
            assert!(!line.contains("127.0.0.1"), "{line}");
        }
    }
}

/// There is nothing to turn TLS off with: not a flag, not a key of the file,
/// not the environment. Without a certificate and a key, with or without
/// tokens, the node says so and ends.
#[test]
fn nothing_turns_tls_off() {
    let scratch = TempDir::new("off");
    let files = credentials().write(&scratch.0.join("client"));
    let dir = scratch.0.join("catalog");
    catalog(&dir);
    let toml = scratch.0.join("plain.toml");
    std::fs::write(&toml, "tls = false\n").unwrap();
    let run = |extra: &[&str], env: &[(&str, &str)]| {
        Command::new(BINARY)
            .args(["--dir", dir.to_str().unwrap(), "--listen", "127.0.0.1:0"])
            .arg("--tokens")
            .arg(&files.tokens)
            .args(extra)
            .envs(env.iter().copied())
            .stdin(Stdio::null())
            .output()
            .expect("the server")
    };
    // Flags and a key of the file that are not options at all.
    for flag in [
        "--insecure",
        "--no-tls",
        "--plaintext",
        "--http",
        "--disable-tls",
        "--tls=off",
    ] {
        let output = run(&[flag], &[]);
        assert_eq!(output.status.code(), Some(2), "{flag}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("unknown argument"),
            "{flag}"
        );
    }
    let output = run(&["--config", toml.to_str().unwrap()], &[]);
    assert_eq!(output.status.code(), Some(2), "a key of the file");
    // Without the certificate it does not listen, whatever the environment says.
    let env = [
        ("HASHTALLY_INSECURE", "1"),
        ("HASHTALLY_NO_TLS", "1"),
        ("HASHTALLY_PLAINTEXT", "1"),
        ("INSECURE", "1"),
    ];
    for (extra, why) in [
        (vec![], "no certificate"),
        (
            vec![
                "--tls-cert",
                files.cert.to_str().unwrap(),
                "--tls-key",
                "/no/such/key",
            ],
            "a key that is not there",
        ),
    ] {
        let output = run(&extra, &env);
        assert_eq!(output.status.code(), Some(1), "{why}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains("\"event\":\"failed\""), "{why}: {stdout}");
        assert!(
            !stdout.contains("\"event\":\"listening\""),
            "{why}: {stdout}"
        );
    }
    // A certificate that is not the key's: refused, not served.
    let other = certs::Authority::new("another").issue(&["localhost"]);
    let mismatched = scratch.0.join("mismatched-key.pem");
    std::fs::write(&mismatched, other.1).unwrap();
    let output = run(
        &[
            "--tls-cert",
            files.cert.to_str().unwrap(),
            "--tls-key",
            mismatched.to_str().unwrap(),
        ],
        &[],
    );
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stdout).contains("\"event\":\"failed\""));
}

/// The tokens of a rotation, from the file, with no restart: on a `SIGHUP`,
/// and by the poll. The process is the same throughout.
#[test]
fn new_tokens_are_taken_on_a_signal_and_by_the_poll_with_no_restart() {
    const NEW: &str = "Nw3sQa7LzP0xYtB5HcVe9RdKfJm2UiOg";
    let scratch = TempDir::new("tokens");
    let files = credentials().write(&scratch.0.join("client"));
    let text = |more: &[(Role, &str)], without: &[&str]| {
        let mut text = String::new();
        for role in Role::ALL {
            for which in 0..credentials::TOKENS_PER_ROLE {
                let token = credentials().token(role, which);
                if !without.contains(&token) {
                    let _ = writeln!(text, "{} {token}", role.name());
                }
            }
        }
        for (role, token) in more {
            let _ = writeln!(text, "{} {token}", role.name());
        }
        text
    };
    // Only the signal looks at the file.
    let server = Server::start(&scratch, &files, &["--credentials-poll-ms", "0"]);
    let pid = server.child.id();
    let first = credentials().token(Role::Search, 0);
    let second = credentials().token(Role::Search, 1);
    let search = |server: &Server, token: &str| {
        server.status("POST", "/v1/search", Some(&format!("Bearer {token}")))
    };
    assert_eq!((search(&server, first), search(&server, NEW)), (200, 401));
    // A new token beside the old two... three is too many for a role: refused.
    let mut third = text(&[(Role::Search, NEW)], &[]);
    replace(&files.tokens, &third);
    server.signal("-HUP");
    until("the failed reload to be logged", || {
        !server.events("credentials_reload_failed").is_empty()
    });
    let failed = server.events("credentials_reload_failed");
    assert_eq!(failed[0]["what"], "tokens");
    let message = failed[0]["error"].as_str().unwrap();
    assert!(message.contains("more than 2 tokens"), "{message}");
    assert!(!message.contains(NEW), "{message}");
    assert_eq!(
        (search(&server, first), search(&server, NEW)),
        (200, 401),
        "unchanged"
    );
    // The same bad file again, and again: said once.
    server.signal("-HUP");
    server.signal("-HUP");
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(server.events("credentials_reload_failed").len(), 1);

    // The new token beside one old one (the file has two for each role at most).
    third = text(&[(Role::Search, NEW)], &[second]);
    replace(&files.tokens, &third);
    server.signal("-HUP");
    until("the new token", || search(&server, NEW) == 200);
    assert_eq!(
        (search(&server, first), search(&server, second)),
        (200, 401)
    );
    let reloaded = server.events("credentials_reloaded");
    assert_eq!(reloaded.last().unwrap()["what"], "tokens");
    assert_eq!(reloaded.last().unwrap()["search"], 2);
    // The old one dropped.
    replace(
        &files.tokens,
        &text(&[(Role::Search, NEW)], &[first, second]),
    );
    server.signal("-HUP");
    until("the old token to go", || search(&server, first) == 401);
    assert_eq!(search(&server, NEW), 200);
    // The other roles went through every file untouched, and the process is
    // the one that was started.
    assert_eq!(
        server.status("GET", "/metrics", None),
        200,
        "the metrics token still works"
    );
    assert!(server.child.id() == pid && server.events("listening").len() == 1);
    drop(server);

    // The poll: no signal at all.
    let scratch = TempDir::new("poll");
    let files = credentials().write(&scratch.0.join("client"));
    let server = Server::start(&scratch, &files, &["--credentials-poll-ms", "50"]);
    assert_eq!(search(&server, NEW), 401);
    replace(&files.tokens, &text(&[(Role::Search, NEW)], &[second]));
    until("the poll to find the new token", || {
        search(&server, NEW) == 200
    });
    replace(
        &files.tokens,
        &text(&[], &[first, second]).replace("search ", "# search "),
    );
    std::thread::sleep(Duration::from_millis(400));
    assert_eq!(
        search(&server, NEW),
        200,
        "a file with no search token is refused whole"
    );
    assert_eq!(server.events("credentials_reload_failed").len(), 1);
    let metrics = String::from_utf8(server.client().get("/metrics").unwrap().body).unwrap();
    assert!(
        metrics
            .contains("hashtally_credentials_reloads_total{what=\"tokens\",outcome=\"failed\"} 1"),
        "{metrics}"
    );
}

/// A new certificate (the renewal of one that expires), from the same files:
/// served from the next connection, with no restart, and the connection that
/// was open goes on.
#[test]
fn a_new_certificate_is_served_from_the_next_connection_with_no_restart() {
    let scratch = TempDir::new("certificate");
    let files = credentials().write(&scratch.0.join("client"));
    let server = Server::start(&scratch, &files, &["--credentials-poll-ms", "0"]);
    let timeout = Duration::from_secs(10);
    let trusting = |ca: &str| {
        Client::open(server.addr, timeout, timeout, client::tls_config(ca)).expect("a connection")
    };
    let first = credentials().ca_pem().to_owned();
    let second = certs::Authority::new("the authority of the renewed certificate");
    let (cert, key) = second.issue(&["localhost", "127.0.0.1"]);
    let mut open = trusting(&first);
    assert_eq!(open.get("/healthz").expect("an answer").status, 200);
    assert!(trusting(&second.pem()).get("/healthz").is_err(), "not yet");

    // Renewed: the certificate and its key replaced, one after the other.
    replace(&files.cert, &cert);
    replace(&files.key, &key);
    server.signal("-HUP");
    until("the new certificate", || {
        trusting(&second.pem())
            .get("/healthz")
            .is_ok_and(|a| a.status == 200)
    });
    assert!(
        trusting(&first).get("/healthz").is_err(),
        "the old one is not served"
    );
    assert_eq!(
        open.get("/healthz")
            .expect("the connection that was open")
            .status,
        200
    );
    let reloaded = server.events("credentials_reloaded");
    assert_eq!(reloaded.last().unwrap()["what"], "certificate");

    // Files that are not a certificate and its key: refused, said once, and
    // the certificate in force stays.
    let broken = certs::Authority::new("a key that is not the certificate's").issue(&["localhost"]);
    replace(&files.key, &broken.1);
    server.signal("-HUP");
    until("the failed reload", || {
        !server.events("credentials_reload_failed").is_empty()
    });
    server.signal("-HUP");
    std::thread::sleep(Duration::from_millis(300));
    let failed = server.events("credentials_reload_failed");
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert_eq!(failed[0]["what"], "certificate");
    assert!(
        trusting(&second.pem())
            .get("/healthz")
            .is_ok_and(|a| a.status == 200)
    );
    let metrics = String::from_utf8(
        trusting(&second.pem())
            .send("GET", "/metrics", &[], &[])
            .unwrap()
            .body,
    )
    .unwrap();
    assert!(
        metrics
            .contains("hashtally_credentials_reloads_total{what=\"certificate\",outcome=\"ok\"} 1"),
        "{metrics}"
    );
    assert!(
        metrics.contains(
            "hashtally_credentials_reloads_total{what=\"certificate\",outcome=\"failed\"} 1"
        ),
        "{metrics}"
    );
}
