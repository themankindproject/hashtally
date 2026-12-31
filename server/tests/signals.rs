//! Signals that arrive while a node starts.
//!
//! The node is held in its start by a certificate that is a FIFO, which it
//! reads until the test writes it.
#![cfg(target_os = "linux")]

use std::fs;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use hashtally::CatalogStore;

#[path = "group/certs.rs"]
mod certs;
#[path = "group/credentials.rs"]
mod credentials;

/// A scratch directory that is removed when the test ends.
struct Scratch(PathBuf);

impl Scratch {
    fn new(what: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("hashtally-{what}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("a scratch directory");
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// A node that is killed if the test ends before it does.
struct Node(Child);

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn run(program: &str, args: &[&str]) {
    let status = Command::new(program).args(args).status().expect(program);
    assert!(status.success(), "{program} {args:?}");
}

fn until(what: &str, mut condition: impl FnMut() -> bool) {
    let by = Instant::now() + Duration::from_secs(60);
    while !condition() {
        assert!(Instant::now() < by, "gave up waiting for {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Whether the process has a handler for the signal of this number.
fn catches(pid: u32, signal: u32) -> bool {
    let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
    let mask = status
        .lines()
        .find_map(|line| line.strip_prefix("SigCgt:"))
        .and_then(|mask| u64::from_str_radix(mask.trim(), 16).ok())
        .unwrap_or(0);
    mask & (1 << (signal - 1)) != 0
}

/// A node that waits for its certificate, and where to write it.
fn starting(scratch: &Path) -> (Node, PathBuf, Vec<u8>) {
    let store = scratch.join("catalog");
    let mut built = CatalogStore::create(&store).expect("a store");
    built.add([(1, 0), (2, 1)]).expect("an id");
    built.save().expect("a save");
    drop(built);
    let files = credentials::credentials().write(&scratch.join("client"));
    let certificate = fs::read(&files.cert).expect("the certificate");
    let fifo = scratch.join("cert.fifo");
    run("mkfifo", &[fifo.to_str().unwrap()]);
    let child = Command::new(env!("CARGO_BIN_EXE_hashtally-server"))
        .args(["--dir", store.to_str().unwrap(), "--listen", "127.0.0.1:0"])
        .args(["--tls-cert", fifo.to_str().unwrap()])
        .args(["--tls-key", files.key.to_str().unwrap()])
        .args(["--tokens", files.tokens.to_str().unwrap()])
        .args([
            "--credentials-poll-ms",
            "0",
            "--drain-ms",
            "0",
            "--allow-keyless",
        ])
        .stdout(Stdio::piped())
        .spawn()
        .expect("the server");
    let node = Node(child);
    // SIGHUP and SIGTERM.
    until("the handlers", || {
        catches(node.0.id(), 1) && catches(node.0.id(), 15)
    });
    (node, fifo, certificate)
}

/// Send the signal, give it time to arrive, and let the node go on.
fn signal_then_release(node: &Node, name: &str, fifo: &Path, certificate: &[u8]) {
    run("kill", &[name, &node.0.id().to_string()]);
    std::thread::sleep(Duration::from_millis(200));
    fs::write(fifo, certificate).expect("the certificate");
}

#[test]
fn sighup_during_the_start_does_not_end_the_node() {
    let scratch = Scratch::new("hup");
    let (mut node, fifo, certificate) = starting(&scratch.0);
    signal_then_release(&node, "-HUP", &fifo, &certificate);
    let lines = BufReader::new(node.0.stdout.take().expect("stdout")).lines();
    assert!(
        lines
            .map_while(Result::ok)
            .any(|line| line.contains(r#""event":"listening""#)),
        "the node did not listen"
    );
}

#[test]
fn sigterm_during_the_start_ends_the_node_cleanly() {
    let scratch = Scratch::new("term");
    let (mut node, fifo, certificate) = starting(&scratch.0);
    signal_then_release(&node, "-TERM", &fifo, &certificate);
    until("the exit", || node.0.try_wait().expect("a wait").is_some());
    let mut out = String::new();
    node.0
        .stdout
        .take()
        .expect("stdout")
        .read_to_string(&mut out)
        .expect("the log");
    assert!(node.0.wait().expect("the exit").success(), "{out}");
    assert!(out.contains("stopped_while_starting"), "{out}");
    assert!(!out.contains(r#""event":"listening""#), "{out}");
}
