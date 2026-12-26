//! A group of three server processes: they elect a leader over mutual TLS,
//! replicate what is written to it, copy a checkpoint to a node that fell
//! behind, and elect again when the leader is killed.
//!
//! The real server binary runs three times, each over a store and a log of its
//! own, with certificates of one authority made here. Nothing is shared but
//! the sockets. After each step every node is asked what it holds: the
//! digest of every reference (`GET /v1/admin/digests`) and the answer to a
//! search must be the same on all of them.
//!
//! A write may go to any node's client port: a follower forwards it to the
//! leader and answers as the leader does; a node that knows no leader answers
//! 503 with a `Retry-After`, and the write succeeds when it is sent again. A
//! search that carries the `lsn` of a write in `x-min-lsn` waits on whichever
//! node it reaches until that node has applied it.

#![cfg(target_os = "linux")]

mod archive;
mod certs;
#[path = "../crash/client.rs"]
mod client;
mod credentials;
mod drill;
mod restore;

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use client::Client;
use serde_json::Value;

const BINARY: &str = env!("CARGO_BIN_EXE_hashtally-server");

/// The binary the nodes run: `GROUP_SERVER` if set (a measurement of another
/// build), the one cargo built if not.
fn binary() -> String {
    std::env::var("GROUP_SERVER").unwrap_or_else(|_| BINARY.to_owned())
}

/// How long to wait for the group to do anything: elect, catch up, copy.
const PATIENCE: Duration = Duration::from_secs(90);

/// A directory removed at the end of the test.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("hashtally-group-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("a directory");
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A server process. Dropping it kills it, so that a test that fails leaves
/// nothing running.
struct Proc {
    child: Child,
    lines: Arc<Mutex<Vec<String>>>,
    readers: Vec<JoinHandle<()>>,
    /// The client port.
    addr: SocketAddr,
}

impl Proc {
    fn spawn(args: &[String]) -> Result<Self, String> {
        let mut child = Command::new(binary())
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| format!("starting {}: {e}", binary()))?;
        let lines = Arc::new(Mutex::new(Vec::new()));
        let (send, listening) = std::sync::mpsc::channel();
        let mut readers = Vec::new();
        let streams: [Box<dyn std::io::Read + Send>; 2] = [
            Box::new(child.stdout.take().expect("stdout")),
            Box::new(child.stderr.take().expect("stderr")),
        ];
        for stream in streams {
            let (lines, send) = (lines.clone(), send.clone());
            readers.push(thread::spawn(move || {
                for line in BufReader::new(stream).lines().map_while(Result::ok) {
                    if let Ok(event) = serde_json::from_str::<Value>(&line)
                        && event["event"] == "listening"
                        && let Some(addr) = event["addr"]
                            .as_str()
                            .and_then(|a| a.parse::<SocketAddr>().ok())
                    {
                        let _ = send.send(addr);
                    }
                    lines
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push(line);
                }
            }));
        }
        let mut proc = Self {
            child,
            lines,
            readers,
            addr: ([127, 0, 0, 1], 0).into(),
        };
        let started = Instant::now();
        loop {
            if let Ok(addr) = listening.recv_timeout(Duration::from_millis(20)) {
                proc.addr = addr;
                return Ok(proc);
            }
            if let Ok(Some(status)) = proc.child.try_wait() {
                thread::sleep(Duration::from_millis(100));
                return Err(format!(
                    "the node ended before it listened ({status}):\n{}",
                    proc.tail(30)
                ));
            }
            if started.elapsed() > PATIENCE {
                return Err(format!("the node did not listen:\n{}", proc.tail(30)));
            }
        }
    }

    fn tail(&self, n: usize) -> String {
        let lines = self.lines.lock().unwrap_or_else(PoisonError::into_inner);
        lines[lines.len().saturating_sub(n)..].join("\n")
    }

    /// Ask the process to stop as an orchestrator does (SIGTERM) and wait for
    /// it to; how it ended.
    fn terminate(&mut self) -> std::process::ExitStatus {
        let sent = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status()
            .expect("kill runs");
        assert!(sent.success(), "SIGTERM was sent");
        let started = Instant::now();
        loop {
            if let Some(status) = self
                .child
                .try_wait()
                .expect("the process can be waited for")
            {
                return status;
            }
            assert!(
                started.elapsed() < PATIENCE,
                "the node did not stop on SIGTERM:\n{}",
                self.tail(20)
            );
            thread::sleep(Duration::from_millis(50));
        }
    }

    /// Stop the process in its tracks (SIGSTOP) or let it go on (SIGCONT):
    /// its sockets stay open and fill, and it answers nothing meanwhile.
    fn signal(&self, signal: &str) {
        let sent = Command::new("kill")
            .args([signal, &self.child.id().to_string()])
            .status()
            .expect("kill runs");
        assert!(sent.success(), "{signal} was sent");
    }

    fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        for reader in self.readers.drain(..) {
            let _ = reader.join();
        }
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        self.kill();
    }
}

/// A free port on loopback. Another process could take it before it is used;
/// on loopback, in a test, that is rare enough.
fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("a port")
        .local_addr()
        .expect("an address")
        .port()
}

/// The flags of a node with no group, over the directories `store` and `wal`
/// of `dir`, listening on a port of its own, with the credentials of its client
/// port.
fn single(dir: &std::path::Path) -> Vec<String> {
    let mut args: Vec<String> = vec![
        "--store".into(),
        dir.join("store").display().to_string(),
        "--wal".into(),
        dir.join("wal").display().to_string(),
        "--listen".into(),
        "127.0.0.1:0".into(),
    ];
    args.extend(credentials::credentials().flags(&dir.join("client")));
    args
}

/// The group: where each node's peer port is, the certificates, and the
/// processes that run.
struct Group {
    dir: TempDir,
    peers: BTreeMap<u64, SocketAddr>,
    files: BTreeMap<u64, certs::Files>,
    flags: Vec<String>,
    procs: BTreeMap<u64, Proc>,
    /// The nodes the group is bootstrapped with (the others are spares, which
    /// are seeded and added to it).
    members: Vec<u64>,
}

impl Group {
    fn new(name: &str, ids: &[u64], flags: &[&str]) -> Self {
        Self::with_spares(name, ids, &[], flags)
    }

    /// A group of `ids` and ports and certificates for `spares`, which join it.
    fn with_spares(name: &str, ids: &[u64], spares: &[u64], flags: &[&str]) -> Self {
        let dir = TempDir::new(name);
        let authority = certs::Authority::new("hashtally test authority");
        let mut peers = BTreeMap::new();
        let mut files = BTreeMap::new();
        for &id in ids.iter().chain(spares) {
            peers.insert(id, SocketAddr::from(([127, 0, 0, 1], free_port())));
            files.insert(
                id,
                authority.write(
                    &dir.0.join("certs"),
                    &format!("node{id}"),
                    &["hashtally-peer"],
                ),
            );
        }
        Self {
            dir,
            peers,
            files,
            flags: flags.iter().map(ToString::to_string).collect(),
            procs: BTreeMap::new(),
            members: ids.to_vec(),
        }
    }

    fn path(&self, id: u64, what: &str) -> PathBuf {
        self.dir.0.join(format!("node{id}")).join(what)
    }

    /// Start (or start again) node `id` over what its directories hold.
    fn start(&mut self, id: u64, bootstrap: bool) {
        let files = &self.files[&id];
        let mut args: Vec<String> = vec![
            "--store".into(),
            self.path(id, "store").display().to_string(),
            "--wal".into(),
            self.path(id, "wal").display().to_string(),
            "--listen".into(),
            "127.0.0.1:0".into(),
            "--node-id".into(),
            id.to_string(),
            "--peer-listen".into(),
            self.peers[&id].to_string(),
            "--peer-ca".into(),
            files.ca.display().to_string(),
            "--peer-cert".into(),
            files.cert.display().to_string(),
            "--peer-key".into(),
            files.key.display().to_string(),
        ];
        // A node that joins a running group has no list of members: the leader
        // tells it.
        if self.members.contains(&id) {
            for (peer, addr) in self.peers.iter().filter(|(p, _)| self.members.contains(p)) {
                args.push("--peer".into());
                args.push(format!("{peer}={addr}"));
            }
        }
        if bootstrap {
            args.push("--bootstrap".into());
        }
        // The client port: TLS, and tokens.
        args.extend(credentials::credentials().flags(&self.dir.0.join("client")));
        args.extend(self.flags.iter().cloned());
        let proc = Proc::spawn(&args).unwrap_or_else(|e| panic!("node {id}: {e}"));
        self.procs.insert(id, proc);
    }

    fn stop(&mut self, id: u64) {
        let mut proc = self.procs.remove(&id).expect("a running node");
        proc.kill();
    }

    /// Stop node `id` with SIGTERM, as an orchestrator does: it must end
    /// cleanly.
    fn shut_down(&mut self, id: u64) {
        let mut proc = self.procs.remove(&id).expect("a running node");
        let status = proc.terminate();
        assert!(
            status.success(),
            "node {id} stopped with {status}:\n{}",
            proc.tail(20)
        );
    }

    fn client(&self, id: u64) -> Client {
        Client::connect(self.procs[&id].addr, Duration::from_secs(60)).expect("a connection")
    }

    fn get(&self, id: u64, path: &str) -> client::Response {
        self.client(id)
            .get(path)
            .unwrap_or_else(|e| panic!("node {id} {path}: {e}"))
    }

    fn status(&self, id: u64) -> Value {
        let answer = self.get(id, "/status");
        assert_eq!(answer.status, 200);
        serde_json::from_slice(&answer.body).expect("JSON")
    }

    /// The counter `name` of node `id`'s metrics.
    fn counter(&self, id: u64, name: &str) -> u64 {
        let text = String::from_utf8(self.get(id, "/metrics").body).expect("text");
        text.lines()
            .find_map(|line| line.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
            .unwrap_or_else(|| panic!("node {id} has no counter {name}"))
    }

    /// Wait until `condition` holds, then return what it returned.
    fn wait<T>(&self, what: &str, mut condition: impl FnMut(&Self) -> Option<T>) -> T {
        let started = Instant::now();
        loop {
            if let Some(found) = condition(self) {
                return found;
            }
            assert!(
                started.elapsed() < PATIENCE,
                "gave up waiting for {what}\n{}",
                self.tails()
            );
            thread::sleep(Duration::from_millis(50));
        }
    }

    fn tails(&self) -> String {
        self.procs
            .iter()
            .map(|(id, p)| format!("--- node {id}\n{}", p.tail(15)))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// The leader every running node agrees on.
    fn leader(&self) -> Option<u64> {
        let mut seen = None;
        for &id in self.procs.keys() {
            let group = &self.status(id)["group"];
            let leader = group["leader"].as_u64()?;
            if seen.replace(leader).is_some_and(|before| before != leader) {
                return None;
            }
            if leader == id && group["state"] != "leader" {
                return None;
            }
        }
        seen.filter(|leader| self.procs.contains_key(leader))
    }

    /// Wait until the running nodes agree on a leader, and which it is.
    fn elected(&self) -> u64 {
        self.wait("a leader", Self::leader)
    }

    /// Wait until every running node has applied log position `lsn`.
    fn applied(&self, lsn: u64) {
        self.wait(&format!("every node to apply {lsn}"), |g| {
            g.procs
                .keys()
                .all(|&id| {
                    g.status(id)["group"]["applied"]
                        .as_u64()
                        .is_some_and(|a| a >= lsn)
                })
                .then_some(())
        });
    }

    /// Every reference of node `id` as a line of its digests, sorted.
    fn digests(&self, id: u64) -> Vec<String> {
        let answer = self.get(id, "/v1/admin/digests");
        assert_eq!(answer.status, 200, "node {id}'s digests");
        let mut lines: Vec<String> = String::from_utf8(answer.body)
            .expect("text")
            .lines()
            .map(String::from)
            .collect();
        lines.sort();
        lines
    }

    /// Pause node `id` (it takes no connection and runs nothing) or let it
    /// go on.
    fn pause(&self, id: u64) {
        self.procs[&id].signal("-STOP");
    }

    fn resume(&self, id: u64) {
        self.procs[&id].signal("-CONT");
    }

    /// Search `clip` on node `id` with an `x-min-lsn` of `min` and an
    /// `x-deadline-ms` of `deadline_ms`: the status and the answer.
    fn search_at(&self, id: u64, clip: &[(u32, u32)], min: u64, deadline_ms: u64) -> (u16, Value) {
        let answer = self
            .client(id)
            .send(
                "POST",
                "/v1/search",
                &[
                    ("x-min-lsn", min.to_string()),
                    ("x-deadline-ms", deadline_ms.to_string()),
                ],
                &row_bytes(clip),
            )
            .unwrap_or_else(|e| panic!("node {id}'s search: {e}"));
        let body = serde_json::from_slice(&answer.body)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&answer.body).into_owned()));
        (answer.status, body)
    }

    /// Search `clip` on node `id`: the candidates it answers.
    fn search(&self, id: u64, clip: &[(u32, u32)]) -> Value {
        let answer = self
            .client(id)
            .send("POST", "/v1/search", &[], &row_bytes(clip))
            .unwrap_or_else(|e| panic!("node {id}'s search: {e}"));
        assert_eq!(
            answer.status,
            200,
            "node {id}'s search: {}",
            String::from_utf8_lossy(&answer.body)
        );
        let body: Value = serde_json::from_slice(&answer.body).expect("JSON");
        body["candidates"].clone()
    }

    /// Every node holds what every other does, and searches find what was
    /// written: the digests are the same, and so is the answer to a search of
    /// each clip.
    fn assert_equal(&self, clips: &[Vec<(u32, u32)>]) {
        let ids: Vec<u64> = self.procs.keys().copied().collect();
        let first = self.digests(ids[0]);
        assert!(!first.is_empty(), "the nodes hold references");
        for &id in &ids[1..] {
            assert_eq!(
                self.digests(id),
                first,
                "node {id} holds what node {} does",
                ids[0]
            );
        }
        for clip in clips {
            let want = self.search(ids[0], clip);
            assert!(
                want.as_array().is_some_and(|c| !c.is_empty()),
                "a search of a written clip finds it: {want}"
            );
            for &id in &ids[1..] {
                assert_eq!(
                    self.search(id, clip),
                    want,
                    "node {id} answers a search as node {} does",
                    ids[0]
                );
            }
        }
    }
}

fn row_bytes(rows: &[(u32, u32)]) -> Vec<u8> {
    rows.iter()
        .flat_map(|&(h, t)| h.to_le_bytes().into_iter().chain(t.to_le_bytes()))
        .collect()
}

fn key(n: u32) -> [u8; 16] {
    let mut key = [0u8; 16];
    key[..4].copy_from_slice(&[0xfa, 0xce, 0xb0, 0x0c]);
    key[12..].copy_from_slice(&n.to_be_bytes());
    key
}

fn uuid(key: &[u8; 16]) -> String {
    use std::fmt::Write as _;
    let mut text = String::with_capacity(36);
    for (at, byte) in key.iter().enumerate() {
        if matches!(at, 4 | 6 | 8 | 10) {
            text.push('-');
        }
        write!(text, "{byte:02x}").expect("a string takes text");
    }
    text
}

/// A little generator: the tests are the same on every run.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 33
    }

    fn rows(&mut self, n: usize) -> Vec<(u32, u32)> {
        (0..n)
            .map(|i| ((self.next() % 20_000) as u32, i as u32 * 3))
            .collect()
    }
}

/// Write reference `n` at `version` through node `id`'s client port: what the
/// write did and its log position. A 503 is sent again, as the API tells a
/// caller to: a leader that was just elected takes no write until a quorum has
/// answered it.
fn put_status(group: &Group, id: u64, n: u32, version: u64, rows: &[(u32, u32)]) -> (String, u64) {
    let (status, lsn, _) = put_status_tried(group, id, n, version, rows);
    (status, lsn)
}

/// [`put_status`], and whether the write was sent again: the first try of one
/// that was refused may have landed (`leadership moved as the write was made`),
/// and what the second says of it is then `ignored`, not what the write was.
fn put_status_tried(
    group: &Group,
    id: u64,
    n: u32,
    version: u64,
    rows: &[(u32, u32)],
) -> (String, u64, bool) {
    let started = Instant::now();
    let mut tries = 0;
    let answer = loop {
        let answer = group
            .client(id)
            .send(
                "PUT",
                &format!("/v1/refs/{}", uuid(&key(n))),
                &[("x-version", version.to_string())],
                &row_bytes(rows),
            )
            .unwrap_or_else(|e| panic!("a write to node {id}: {e}"));
        if answer.status != 503 || started.elapsed() > PATIENCE {
            break answer;
        }
        assert!(
            answer.header("retry-after").is_some(),
            "a 503 says when to try again"
        );
        tries += 1;
        thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(
        answer.status,
        200,
        "a write to node {id}: {}",
        String::from_utf8_lossy(&answer.body)
    );
    let body: Value = serde_json::from_slice(&answer.body).expect("JSON");
    (
        body["status"].as_str().expect("a status").to_owned(),
        body["lsn"].as_u64().expect("a log position"),
        tries > 0,
    )
}

/// The log position of the write of reference `n` at `version` through node `id`.
fn put(group: &Group, id: u64, n: u32, version: u64, rows: &[(u32, u32)]) -> u64 {
    put_status(group, id, n, version, rows).1
}

/// Write the references `from..to`: every fifth of 4150 rows (the size of a
/// reference of the service), the others of a few dozen. The rows of the
/// first of the big ones, and the last log position.
fn fill(group: &Group, id: u64, rng: &mut Rng, from: u32, to: u32) -> (Vec<(u32, u32)>, u64) {
    let (mut clip, mut last) = (Vec::new(), 0);
    for n in from..to {
        let rows = if n % 5 == 0 {
            rng.rows(4_150)
        } else {
            rng.rows(24 + (n as usize % 40))
        };
        if clip.is_empty() && rows.len() == 4_150 {
            clip = rows[..600].to_vec();
        }
        let lsn = put(group, id, n, 1, &rows);
        assert!(lsn > last, "log positions grow");
        last = lsn;
    }
    (clip, last)
}

/// What the group has been written so far: clips of the first big reference
/// of each step, which a search of every node must find.
type Clips = Vec<Vec<(u32, u32)>>;

/// Start the three nodes and wait until they agree on a leader and on the
/// members: the leader.
fn start_group(group: &mut Group) -> u64 {
    for id in [1, 2, 3] {
        group.start(id, id == 1);
    }
    let leader = group.elected();
    // A node learns the membership with the first entries it takes.
    group.wait("every node to know the members", |g| {
        [1, 2, 3]
            .iter()
            .all(|&id| g.status(id)["group"]["voters"] == serde_json::json!([1, 2, 3]))
            .then_some(())
    });
    for id in [1, 2, 3] {
        assert_eq!(group.status(id)["group"]["node"], id);
    }
    leader
}

/// Every node takes a write and answers as the leader does: what the write
/// did, and a log position that grows; sent again, it is ignored, at a later
/// position; a removal and a batch through a follower answer too. The last
/// position.
fn every_node_takes_writes(group: &Group, leader: u64, follower: u64) -> u64 {
    let rows = [(1, 1), (2, 2), (3, 3)];
    let mut last = 0;
    for (n, id) in [leader, follower, 6 - leader - follower]
        .into_iter()
        .enumerate()
    {
        let n = 900 + n as u32;
        let (status, lsn, retried) = put_status_tried(group, id, n, 1, &rows);
        // A write that was sent again after a refusal may have landed the first time.
        assert!(
            status == "added" || (retried && status == "ignored"),
            "through node {id}: {status}"
        );
        assert!(lsn > last, "positions grow: {lsn} after {last}");
        let (status, again) = put_status(group, id, n, 1, &rows);
        assert_eq!(status, "ignored", "the same write through node {id}");
        assert!(again > lsn, "an ignored write has a position too");
        let (status, newer, retried) = put_status_tried(group, id, n, 2, &[(9, 9)]);
        assert!(
            status == "replaced" || (retried && status == "ignored"),
            "a newer version through node {id}: {status}"
        );
        assert!(newer > again);
        last = newer;
    }
    // A removal through the follower, a batch through the follower.
    let removed = group
        .client(follower)
        .send(
            "DELETE",
            &format!("/v1/refs/{}?version=3", uuid(&key(900))),
            &[],
            &[],
        )
        .expect("an answer");
    assert_eq!(
        removed.status,
        200,
        "{}",
        String::from_utf8_lossy(&removed.body)
    );
    let removed: Value = serde_json::from_slice(&removed.body).expect("JSON");
    assert_eq!(removed["status"], "removed");
    assert!(removed["lsn"].as_u64().expect("a position") > last);
    let mut batch = Vec::new();
    for (n, version) in [(910u32, 1u64), (911, 1)] {
        batch.push(1u8);
        batch.extend_from_slice(&key(n));
        batch.extend_from_slice(&version.to_le_bytes());
        batch.extend_from_slice(&2u32.to_le_bytes());
        batch.extend_from_slice(&row_bytes(&[(5, 5), (6, 6)]));
    }
    batch.push(2u8);
    batch.extend_from_slice(&key(910));
    batch.extend_from_slice(&2u64.to_le_bytes());
    batch.extend_from_slice(&0u32.to_le_bytes());
    let answer = group
        .client(follower)
        .send("POST", "/v1/refs:batch", &[], &batch)
        .expect("an answer");
    assert_eq!(
        answer.status,
        200,
        "{}",
        String::from_utf8_lossy(&answer.body)
    );
    let answer: Value = serde_json::from_slice(&answer.body).expect("JSON");
    let results = answer["results"].as_array().expect("results");
    let statuses: Vec<&str> = results
        .iter()
        .map(|r| r["status"].as_str().expect("status"))
        .collect();
    assert_eq!(statuses, ["added", "added", "removed"]);
    let positions: Vec<u64> = results
        .iter()
        .map(|r| r["lsn"].as_u64().expect("lsn"))
        .collect();
    assert_eq!(positions[1], positions[0] + 1);
    assert_eq!(positions[2], positions[0] + 2);
    // A bad write through a follower is the follower's 400, as on the leader.
    let bad = group
        .client(follower)
        .send("POST", "/v1/refs:batch", &[], &[1, 2, 3])
        .expect("an answer");
    assert_eq!(bad.status, 400);
    positions[2]
}

/// A node that is away while the group writes past what its log keeps is sent
/// a checkpoint when it is back, and installs it. The last log position.
fn a_node_that_fell_behind_is_sent_a_checkpoint(
    group: &mut Group,
    leader: u64,
    away: u64,
    rng: &mut Rng,
    clips: &mut Clips,
) -> u64 {
    let behind = group.status(away)["group"]["applied"]
        .as_u64()
        .expect("applied");
    group.stop(away);
    let (clip, last) = fill(group, leader, rng, 60, 260);
    clips.push(clip);
    group.wait("the leader to purge what the node needs", |g| {
        g.status(leader)["group"]["purged"]
            .as_u64()
            .filter(|&p| p > behind)
            .map(drop)
    });
    group.start(away, false);
    // A search for the last position, sent to the node as it takes the
    // checkpoint and the log after it, waits for it and finds what it has
    // been written (the first big reference of the batch is 60).
    let clip = clips.last().expect("a clip").clone();
    let answer = group.wait(
        "the node to answer a search for the position it is brought to",
        |g| {
            let (status, body) = g.search_at(away, &clip, last, 20_000);
            match status {
                200 => Some(body),
                503 | 504 => None,
                other => panic!("node {away}'s search answered {other}: {body}"),
            }
        },
    );
    assert!(answer["lsn"].as_u64() >= Some(last), "{answer}");
    assert!(finds(&answer, 60), "{answer}");
    group.applied(last);
    group.assert_equal(clips);
    // A checkpoint is counted when its installation is over, a moment after
    // the node has applied what follows it.
    group.wait("the leader to count the checkpoint it sent", |g| {
        (g.counter(leader, "hashtally_peer_snapshots_sent_total") >= 1).then_some(())
    });
    assert!(group.counter(leader, "hashtally_peer_snapshot_files_sent_total") >= 1);
    group.wait("the node to count the checkpoint it installed", |g| {
        (g.counter(away, "hashtally_peer_snapshots_installed_total") >= 1).then_some(())
    });
    assert_eq!(
        group.counter(away, "hashtally_peer_snapshots_installed_total"),
        1,
        "and the node installed it once"
    );
    assert_eq!(group.leader(), Some(leader), "the group was not disturbed");
    last
}

#[test]
fn three_processes_elect_replicate_copy_a_checkpoint_and_elect_again() {
    // Elections that take a second or two (a machine that is late with a
    // heartbeat by half a second is no reason for one), a checkpoint every 20
    // entries and a log kept 10 entries behind it, so that a node that is away
    // for a while must be sent a checkpoint.
    let mut group = Group::new(
        "three",
        &[1, 2, 3],
        &[
            "--heartbeat-ms",
            "50",
            "--election-min-ms",
            "1000",
            "--election-max-ms",
            "2000",
            "--checkpoint-entries",
            "20",
            "--raft-log-keep",
            "10",
            "--raft-log-keep-ms",
            "0",
            "--wal-segment-bytes",
            "262144",
        ],
    );
    let leader = start_group(&mut group);
    let follower = [1, 2, 3]
        .into_iter()
        .find(|&id| id != leader)
        .expect("a follower");
    let last = every_node_takes_writes(&group, leader, follower);
    group.applied(last);
    assert!(
        group.counter(follower, "hashtally_forwarded_writes_total") > 0,
        "the follower forwarded"
    );
    assert_eq!(group.counter(leader, "hashtally_forwarded_writes_total"), 0);
    assert!(group.counter(leader, "hashtally_forwards_received_total") > 0);

    // What the leader is written is on every node.
    let mut rng = Rng(7);
    let (clip, last) = fill(&group, leader, &mut rng, 0, 60);
    let mut clips = vec![clip];
    group.applied(last);
    group.assert_equal(&clips);
    for id in [1, 2, 3] {
        assert!(group.counter(id, "hashtally_peer_connections_accepted_total") > 0 || id == leader);
    }
    assert!(group.counter(leader, "hashtally_peer_append_bytes_sent_total") > 12 * 4_150 * 8);

    a_node_that_fell_behind_is_sent_a_checkpoint(
        &mut group, leader, follower, &mut rng, &mut clips,
    );

    // The leader is killed: the others elect, take writes, and the old
    // leader comes back as a follower and catches up.
    group.stop(leader);
    let next = group.elected();
    assert_ne!(next, leader);
    let (clip, last) = fill(&group, next, &mut rng, 260, 300);
    clips.push(clip);
    group.start(leader, false);
    group.applied(last);
    assert_eq!(group.status(leader)["group"]["state"], "follower");
    group.assert_equal(&clips);

    // Every node is stopped as an orchestrator stops it, and ends cleanly;
    // started again, the group elects, takes writes and holds what it held.
    for id in [1, 2, 3] {
        group.shut_down(id);
    }
    for id in [1, 2, 3] {
        group.start(id, false);
    }
    let leader = group.elected();
    let (clip, last) = fill(&group, leader, &mut rng, 300, 320);
    clips.push(clip);
    group.applied(last);
    group.assert_equal(&clips);
}

#[test]
fn a_node_without_a_group_is_as_it_was_and_its_status_has_no_group() {
    let dir = TempDir::new("single");
    let proc = Proc::spawn(&single(&dir.0)).expect("a node");
    let mut client = Client::connect(proc.addr, Duration::from_secs(30)).expect("a connection");
    let status = client.get("/status").expect("an answer");
    let status: Value = serde_json::from_slice(&status.body).expect("JSON");
    assert!(status.get("group").is_none(), "{status}");
    let answer = client
        .send(
            "PUT",
            &format!("/v1/refs/{}", uuid(&key(1))),
            &[("x-version", "1".into())],
            &row_bytes(&[(1, 1), (2, 2)]),
        )
        .expect("an answer");
    assert_eq!(answer.status, 200);
    let metrics = String::from_utf8(client.get("/metrics").expect("an answer").body).expect("text");
    assert!(
        !metrics.contains("hashtally_peer_"),
        "a single node has no peer counters"
    );
    assert!(!metrics.contains("hashtally_raft_"));
}

/// A write to `id` that is refused: its answer and its `retry-after`.
fn refused_write(group: &Group, id: u64, n: u32) -> (u16, String, Option<String>) {
    let answer = group
        .client(id)
        .send(
            "PUT",
            &format!("/v1/refs/{}", uuid(&key(n))),
            &[("x-version", "1".into())],
            &row_bytes(&[(n, n)]),
        )
        .unwrap_or_else(|e| panic!("a write to node {id}: {e}"));
    (
        answer.status,
        String::from_utf8_lossy(&answer.body).into_owned(),
        answer.header("retry-after").map(str::to_owned),
    )
}

#[test]
fn writes_during_an_election_get_503_and_succeed_when_sent_again() {
    let mut group = Group::new(
        "election",
        &[1, 2, 3],
        // Elections slow enough that the survivor is seen taking the dead
        // leader for the leader (the first 1.5 s) on a machine that takes
        // some hundreds of milliseconds to do anything at all.
        &[
            "--heartbeat-ms",
            "50",
            "--election-min-ms",
            "1500",
            "--election-max-ms",
            "3000",
        ],
    );
    let leader = start_group(&mut group);
    let mut others = [1, 2, 3].into_iter().filter(|&id| id != leader);
    let (survivor, away) = (
        others.next().expect("a node"),
        others.next().expect("a node"),
    );
    let mut rng = Rng(11);
    let (clip, last) = fill(&group, survivor, &mut rng, 0, 20);
    group.applied(last);

    // Two nodes of three are gone: no leader can be elected. The node that is
    // left refuses writes with a 503 that says when to come back, from the
    // moment the leader is gone (it still takes the dead one for the leader, and
    // cannot reach it) and for as long as the election lasts (it knows none).
    // The follower that is not asked goes first, so that the survivor's view
    // of the leader changes only with the leader's own death, which is the
    // last thing done before asking.
    group.stop(away);
    group.stop(leader);
    let started = Instant::now();
    let mut seen_unreachable = false;
    let mut seen_no_leader = false;
    let mut n = 100;
    // Until both have been seen, not for a time: an election that takes the
    // longest it may (3 s) on a machine that is late with everything.
    while !(seen_unreachable && seen_no_leader) && started.elapsed() < PATIENCE {
        let (status, body, retry) = refused_write(&group, survivor, n);
        n += 1;
        assert_eq!(status, 503, "{body}");
        assert!(retry.is_some(), "a 503 that says when to try again: {body}");
        seen_unreachable |= body.contains("could not be reached");
        seen_no_leader |= body.contains("no leader is known");
        thread::sleep(Duration::from_millis(100));
    }
    assert!(seen_unreachable, "the dead leader is found out");
    assert!(seen_no_leader, "and then no leader is known");
    // Nor does the node say that the dead one leads.
    assert_eq!(group.status(survivor)["group"]["leader"], Value::Null);
    assert_eq!(group.counter(survivor, "hashtally_raft_current_leader"), 0);

    // The others are back: a quorum elects, and the write that was refused
    // goes through when sent again, as does one that landed (ignored).
    group.start(leader, false);
    group.start(away, false);
    let mut refusals = 0;
    let lsn = group.wait("a write to go through", |g| {
        let (status, body, _) = refused_write(g, survivor, 5_000);
        match status {
            200 => Some(
                serde_json::from_str::<Value>(&body).expect("JSON")["lsn"]
                    .as_u64()
                    .expect("a position"),
            ),
            503 => {
                refusals += 1;
                None
            }
            other => panic!("{other}: {body}"),
        }
    });
    assert!(lsn > last);
    eprintln!("{refusals} more refusals until a write went through");
    let again = put_status(&group, survivor, 5_000, 1, &[(5_000, 5_000)]);
    assert_eq!(again.0, "ignored");
    group.applied(again.1);
    group.assert_equal(&[clip]);
}

#[test]
fn the_clock_checkpoints_a_node_and_the_log_is_kept_for_a_time_past_the_checkpoint() {
    // No checkpoint by entries: only the clock makes one, 1.5 s after the last.
    // The log behind a checkpoint is kept 12 s, and 5 entries before it: long
    // enough that a busy machine, where each request of this test is a TLS
    // handshake, is not slower than the clock between the writes and the check.
    let mut group = Group::new(
        "clock",
        &[1],
        &[
            "--heartbeat-ms",
            "50",
            "--election-min-ms",
            "300",
            "--election-max-ms",
            "600",
            "--checkpoint-entries",
            "0",
            "--checkpoint-ms",
            "1500",
            "--raft-log-keep",
            "5",
            "--raft-log-keep-ms",
            "12000",
            "--wal-segment-bytes",
            "1024",
        ],
    );
    group.start(1, true);
    group.elected();
    let mut rng = Rng(3);
    let (_, last) = fill(&group, 1, &mut rng, 0, 30);
    group.applied(last);
    assert!(
        group.status(1)["group"]["snapshot"].is_null()
            || group.status(1)["group"]["snapshot"].as_u64() < Some(last)
    );

    // The clock makes a checkpoint of what was applied (there is no other
    // trigger), and counts it.
    let snapshot = group.wait("the clock's checkpoint", |g| {
        g.status(1)["group"]["snapshot"]
            .as_u64()
            .filter(|&s| s >= last)
    });
    let seen = Instant::now();
    assert!(group.counter(1, "hashtally_raft_snapshots_triggered_total") >= 1);
    // The log behind it is kept: not purged yet, and not for most of the time.
    assert!(
        group.status(1)["group"]["purged"].is_null()
            || group.status(1)["group"]["purged"].as_u64() == Some(0)
    );
    let purged = group.wait("the log to be purged past the time it is kept", |g| {
        g.status(1)["group"]["purged"].as_u64().filter(|&p| p > 0)
    });
    assert!(
        seen.elapsed() >= Duration::from_secs(6),
        "the log was kept {:?} past the checkpoint (the clock says 12 s, less the time to see it)",
        seen.elapsed()
    );
    assert_eq!(
        purged,
        snapshot - 5,
        "purged up to the checkpoint, less the entries kept"
    );
    assert!(group.counter(1, "hashtally_raft_purges_total") >= 1);
}

/// Whether the answer to a search has the reference `n` among its candidates.
fn finds(answer: &Value, n: u32) -> bool {
    let key = uuid(&key(n));
    answer["candidates"]
        .as_array()
        .is_some_and(|c| c.iter().any(|c| c["key"] == key))
}

#[test]
fn a_search_with_the_position_of_a_write_on_another_node_always_sees_it() {
    // A longer deadline than the default: a node that is a little behind waits
    // for what it is behind by, and the test is of what it finds, not of how
    // fast.
    let mut group = Group::new(
        "min-lsn",
        &[1, 2, 3],
        &[
            "--heartbeat-ms",
            "50",
            "--election-min-ms",
            "1000",
            "--election-max-ms",
            "2000",
            "--deadline-ms",
            "20000",
        ],
    );
    start_group(&mut group);
    let ids = [1u64, 2, 3];
    let mut rng = Rng(23);

    // A write through each node in turn, and at once a search through each of
    // the others with the position it was answered: the write is in what it
    // finds, whichever node is behind.
    let mut last = 0;
    for round in 0..90u32 {
        let writer = ids[round as usize % 3];
        let rows = rng.rows(30 + round as usize % 20);
        let lsn = put(&group, writer, round, 1, &rows);
        assert!(lsn > last);
        last = lsn;
        for &reader in ids.iter().filter(|&&id| id != writer) {
            let (status, answer) = group.search_at(reader, &rows, lsn, 20_000);
            assert_eq!(status, 200, "round {round}, node {reader}: {answer}");
            assert!(
                answer["lsn"].as_u64() >= Some(lsn),
                "round {round}, node {reader} answered at {} for {lsn}",
                answer["lsn"]
            );
            assert!(
                finds(&answer, round),
                "round {round}: node {reader} does not find what node {writer} wrote at {lsn}"
            );
        }
    }
    let waited: u64 = ids
        .iter()
        .map(|&id| group.counter(id, "hashtally_min_lsn_waits_total"))
        .sum();
    let timeouts: u64 = ids
        .iter()
        .map(|&id| group.counter(id, "hashtally_min_lsn_timeouts_total"))
        .sum();
    eprintln!("180 searches, {waited} found their node behind and waited");
    assert_eq!(timeouts, 0);

    // A position the group has not reached is 504 at the deadline on every
    // node, the follower included, and the answer says where the node was.
    for id in ids {
        let started = Instant::now();
        let (status, answer) = group.search_at(id, &rng.rows(30), last + 1_000, 300);
        assert_eq!(status, 504, "node {id}: {answer}");
        assert!(started.elapsed() >= Duration::from_millis(290));
        // Well past the 300 ms asked for, and no more than "at the deadline":
        // a machine that is busy with other work answers late, not never.
        assert!(started.elapsed() < Duration::from_secs(30));
        assert!(
            answer["error"]
                .as_str()
                .is_some_and(|e| e.contains("applied")),
            "{answer}"
        );
    }
}

/// The roles hold on every node of a group. A write that a follower takes is
/// checked at the follower, by the write token, and forwarded to the leader
/// over the peer port: the leader never sees the caller's token, and a write
/// that the follower refuses is not forwarded.
#[allow(
    clippy::too_many_lines,
    reason = "one group walked through each role on each node, start to end"
)]
#[test]
fn the_roles_hold_on_every_node_and_a_follower_checks_the_token_of_the_write_it_forwards() {
    use hashtally_server::Role;

    let mut group = Group::new(
        "roles",
        &[1, 2, 3],
        &[
            "--heartbeat-ms",
            "50",
            "--election-min-ms",
            "1000",
            "--election-max-ms",
            "2000",
        ],
    );
    let leader = start_group(&mut group);
    let follower = [1u64, 2, 3].into_iter().find(|&id| id != leader).unwrap();
    let rows = [(1u32, 1u32), (2, 2), (3, 3)];
    let (path, other) = (
        format!("/v1/refs/{}", uuid(&key(0))),
        format!("/v1/refs/{}", uuid(&key(1))),
    );
    let bearer = |role: Role, which: usize| {
        (
            "authorization",
            format!("Bearer {}", credentials::credentials().token(role, which)),
        )
    };
    // A request to node `id` that sends exactly the headers it is given.
    let call = |id: u64, method: &str, path: &str, headers: &[(&str, String)], body: &[u8]| {
        group
            .client(id)
            .without_tokens()
            .send(method, path, headers, body)
            .unwrap_or_else(|e| panic!("node {id} {method} {path}: {e}"))
            .status
    };
    let version = ("x-version", "1".to_owned());

    // On every node, in turn: a write with no token, with a token of each
    // other role and with an unknown one is refused, and nothing is written.
    for id in [follower, leader] {
        let unknown = (
            "authorization",
            "Bearer an-unknown-token-of-more-than-32-chars".to_owned(),
        );
        let refused = [
            (401, vec![version.clone()]),
            (401, vec![version.clone(), unknown]),
            (403, vec![version.clone(), bearer(Role::Search, 0)]),
            (403, vec![version.clone(), bearer(Role::Admin, 1)]),
            (403, vec![version.clone(), bearer(Role::Metrics, 0)]),
        ];
        for (status, headers) in refused {
            assert_eq!(
                call(id, "PUT", &path, &headers, &row_bytes(&rows)),
                status,
                "node {id}: {headers:?}"
            );
        }
        assert_eq!(
            group.get(id, &path).status,
            404,
            "node {id} wrote what it refused"
        );
    }
    // Each node counts the five refusals it made itself: a follower does not
    // pass a refused write on, so the leader is never asked.
    let denied = |id: u64| -> u64 {
        ["missing", "unknown", "forbidden"]
            .iter()
            .map(|why| {
                group.counter(
                    id,
                    &format!("hashtally_auth_denied_total{{reason=\"{why}\"}}"),
                )
            })
            .sum()
    };
    assert_eq!(denied(follower), 5);
    assert_eq!(denied(leader), 5);

    // The follower takes the write with the write token (the second one, to
    // show that either is good) and forwards it; the leader answers.
    let answer = group
        .client(follower)
        .without_tokens()
        .send(
            "PUT",
            &path,
            &[version.clone(), bearer(Role::Write, 1)],
            &row_bytes(&rows),
        )
        .expect("an answer");
    assert_eq!(
        answer.status,
        200,
        "{}",
        String::from_utf8_lossy(&answer.body)
    );
    let lsn = serde_json::from_slice::<Value>(&answer.body).unwrap()["lsn"]
        .as_u64()
        .unwrap();
    group.applied(lsn);
    // It was the follower that checked that token: the leader counts no use of
    // it, the follower one.
    let used = |id: u64| {
        group.counter(
            id,
            "hashtally_auth_token_requests_total{role=\"write\",slot=\"2\"}",
        )
    };
    assert_eq!((used(follower), used(leader)), (1, 0));
    // A write through the leader with the first token.
    let answer = call(
        leader,
        "PUT",
        &other,
        &[version.clone(), bearer(Role::Write, 0)],
        &row_bytes(&rows),
    );
    assert_eq!(answer, 200);

    // Every node searches and looks up with a search token, and refuses the
    // others'; the digests and the metrics and the status each take theirs.
    let clip = row_bytes(&rows);
    for id in [1u64, 2, 3] {
        let checks: [(&str, &str, Role, &[u8]); 4] = [
            ("POST", "/v1/search", Role::Search, &clip),
            ("GET", &path, Role::Search, &[]),
            ("GET", "/v1/admin/digests", Role::Admin, &[]),
            ("GET", "/metrics", Role::Metrics, &[]),
        ];
        for (method, route, role, body) in checks {
            assert_eq!(
                call(id, method, route, &[], body),
                401,
                "node {id} {method} {route}: no token"
            );
            for wrong in Role::ALL.into_iter().filter(|&r| r != role) {
                let status = call(id, method, route, &[bearer(wrong, 0)], body);
                assert_eq!(
                    status,
                    403,
                    "node {id} {method} {route}: the {} token",
                    wrong.name()
                );
            }
            for which in 0..2 {
                let status = call(id, method, route, &[bearer(role, which)], body);
                assert_eq!(
                    status,
                    200,
                    "node {id} {method} {route}: the {} token {which}",
                    role.name()
                );
            }
        }
        // The membership routes, a read of them, take the admin token only.
        assert_eq!(
            call(id, "GET", "/v1/admin/members", &[], &[]),
            401,
            "node {id}"
        );
        assert_eq!(
            call(
                id,
                "GET",
                "/v1/admin/members",
                &[bearer(Role::Search, 0)],
                &[]
            ),
            403,
            "node {id}"
        );
        assert_eq!(
            call(
                id,
                "PUT",
                "/v1/admin/members/9",
                &[bearer(Role::Write, 0)],
                b"{}"
            ),
            403,
            "node {id}"
        );
        assert_eq!(
            call(id, "DELETE", "/v1/admin/members/9", &[], &[]),
            401,
            "node {id}"
        );
        assert_eq!(
            call(
                id,
                "POST",
                "/v1/admin/members/9/promote",
                &[bearer(Role::Metrics, 1)],
                &[]
            ),
            403,
            "node {id}"
        );
        // The probes and the status take none, and the status is the same
        // with a token of any role.
        for route in ["/healthz", "/readyz", "/status"] {
            assert_eq!(call(id, "GET", route, &[], &[]), 200, "node {id} {route}");
            assert_eq!(
                call(id, "GET", route, &[bearer(Role::Search, 0)], &[]),
                200,
                "node {id} {route}"
            );
        }
    }
    // The leader's members, with the admin token.
    let members = group
        .client(leader)
        .get("/v1/admin/members")
        .expect("an answer");
    assert_eq!(
        members.status,
        200,
        "{}",
        String::from_utf8_lossy(&members.body)
    );

    // No node's log holds a token.
    for id in [1u64, 2, 3] {
        let tail = group.procs[&id].tail(10_000);
        for role in Role::ALL {
            for which in 0..2 {
                assert!(
                    !tail.contains(credentials::credentials().token(role, which)),
                    "node {id}'s log holds a token"
                );
            }
        }
    }
}

#[test]
fn a_follower_that_is_behind_makes_the_search_wait_until_it_has_caught_up() {
    let mut group = Group::new(
        "min-lsn-behind",
        &[1, 2, 3],
        &[
            "--heartbeat-ms",
            "50",
            "--election-min-ms",
            "1000",
            "--election-max-ms",
            "2000",
            "--deadline-ms",
            "30000",
        ],
    );
    let leader = start_group(&mut group);
    let mut others = [1, 2, 3].into_iter().filter(|&id| id != leader);
    let (behind, with) = (
        others.next().expect("a node"),
        others.next().expect("a node"),
    );
    let mut rng = Rng(5);
    let (_, first) = fill(&group, leader, &mut rng, 0, 5);
    group.applied(first);

    // One follower is stopped in its tracks: the leader and the other
    // follower are a majority, the writes are answered, and the stopped node
    // takes none of them.
    group.pause(behind);
    let (clip, last) = fill(&group, leader, &mut rng, 5, 45);
    assert!(last > first);
    let on_with = group.search_at(with, &clip, last, 20_000);
    assert_eq!(on_with.0, 200, "{}", on_with.1);

    // The request is in the stopped node's socket when it goes on, beside
    // the entries it is behind by: it does not answer from what it has, it
    // answers when it has applied `last`, and finds all that was written.
    let mut client = group.client(behind);
    let asking = thread::spawn(move || {
        client
            .send(
                "POST",
                "/v1/search",
                &[
                    ("x-min-lsn", last.to_string()),
                    ("x-deadline-ms", "30000".to_string()),
                ],
                &row_bytes(&clip),
            )
            .expect("an answer")
    });
    thread::sleep(Duration::from_millis(300));
    let started = Instant::now();
    group.resume(behind);
    let answer = asking.join().expect("the search ends");
    let body: Value = serde_json::from_slice(&answer.body).expect("JSON");
    assert_eq!(answer.status, 200, "{body}");
    assert!(body["lsn"].as_u64() >= Some(last), "{body}");
    assert!(
        finds(&body, 5),
        "the first of the references it was behind by: {body}"
    );
    assert_eq!(group.counter(behind, "hashtally_min_lsn_waits_total"), 1);
    assert_eq!(group.counter(behind, "hashtally_min_lsn_timeouts_total"), 0);
    eprintln!(
        "the stopped node answered {:?} after it went on",
        started.elapsed()
    );
    group.applied(last);
    group.assert_equal(&[]);
}

// Learners and membership changes.

/// A copy of the files of directory `from` in `to`: what a checkpoint copied
/// out of band to another node's volume is.
fn copy_dir(from: &std::path::Path, to: &std::path::Path) -> std::io::Result<u64> {
    std::fs::create_dir_all(to)?;
    let mut bytes = 0;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            bytes += std::fs::copy(entry.path(), to.join(entry.file_name()))?;
        }
    }
    Ok(bytes)
}

/// Run `hashtally-server seed` for node `id` over `checkpoint` into `store` and
/// `wal`, with the options `more`.
fn seed_into(
    checkpoint: &std::path::Path,
    store: &std::path::Path,
    wal: &std::path::Path,
    id: u64,
    more: &[&str],
) -> std::process::Output {
    Command::new(BINARY)
        .args(["seed", "--checkpoint"])
        .arg(checkpoint)
        .arg("--store")
        .arg(store)
        .arg("--wal")
        .arg(wal)
        .args(["--node-id", &id.to_string()])
        .args(more)
        .output()
        .expect("the seed command runs")
}

impl Group {
    /// The newest whole pin of node `id`: the directory of its newest checkpoint
    /// (`<store>/pins/<index>-<n>`; the manifest is written last).
    fn newest_pin(&self, id: u64) -> PathBuf {
        let pins = self.path(id, "store").join("pins");
        std::fs::read_dir(&pins)
            .unwrap_or_else(|e| panic!("node {id}'s pins: {e}"))
            .flatten()
            .filter_map(|entry| {
                let name = entry.file_name().into_string().ok()?;
                let (index, n) = name.split_once('-')?;
                let key = (index.parse::<u64>().ok()?, n.parse::<u64>().ok()?);
                entry
                    .path()
                    .join("MANIFEST")
                    .exists()
                    .then_some((key, entry.path()))
            })
            .max()
            .unwrap_or_else(|| panic!("node {id} has no pin in {}", pins.display()))
            .1
    }

    /// Copy node `id`'s newest pin to `to`, as a checkpoint is copied out of
    /// band: a pin is a directory of files that never change, but the node
    /// removes it when a newer one replaces it, so a copy that finds it gone is
    /// made again. The bytes copied.
    fn copy_pin(&self, id: u64, to: &std::path::Path) -> u64 {
        for _ in 0..10 {
            let _ = std::fs::remove_dir_all(to);
            if let Ok(bytes) = copy_dir(&self.newest_pin(id), to) {
                return bytes;
            }
        }
        panic!("node {id}'s pin could not be copied");
    }

    /// Run `hashtally-server seed` for node `id` over the checkpoint at
    /// `checkpoint`, with the options `more`.
    fn seed(&self, id: u64, checkpoint: &std::path::Path, more: &[&str]) -> std::process::Output {
        seed_into(
            checkpoint,
            &self.path(id, "store"),
            &self.path(id, "wal"),
            id,
            more,
        )
    }

    /// An admin request to node `id`: the status, the body as JSON and
    /// `retry-after`.
    fn admin(
        &self,
        id: u64,
        method: &str,
        path: &str,
        body: &[u8],
    ) -> (u16, Value, Option<String>) {
        let answer = self
            .client(id)
            .send(method, path, &[], body)
            .unwrap_or_else(|e| panic!("node {id} {method} {path}: {e}"));
        let json = serde_json::from_slice(&answer.body)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&answer.body).into_owned()));
        (
            answer.status,
            json,
            answer.header("retry-after").map(str::to_owned),
        )
    }

    /// `PUT /v1/admin/members/{member}` through node `id`: node `member` at the
    /// address its peer port listens at.
    fn add_member(&self, id: u64, member: u64) -> (u16, Value) {
        let body = format!(r#"{{"addr":"{}"}}"#, self.peers[&member]);
        let (status, body, _) = self.admin(
            id,
            "PUT",
            &format!("/v1/admin/members/{member}"),
            body.as_bytes(),
        );
        (status, body)
    }

    fn promote(&self, id: u64, member: u64) -> (u16, Value) {
        let (status, body, _) = self.admin(
            id,
            "POST",
            &format!("/v1/admin/members/{member}/promote"),
            &[],
        );
        (status, body)
    }

    fn remove_member(&self, id: u64, member: u64) -> (u16, Value) {
        let (status, body, _) =
            self.admin(id, "DELETE", &format!("/v1/admin/members/{member}"), &[]);
        (status, body)
    }

    /// The members the answer of an admin request lists, as (id, role).
    fn roles(answer: &Value) -> Vec<(u64, String)> {
        answer["members"]
            .as_array()
            .expect("members")
            .iter()
            .map(|m| {
                (
                    m["id"].as_u64().expect("an id"),
                    m["role"].as_str().expect("a role").to_owned(),
                )
            })
            .collect()
    }

    /// Wait until the leader's answer of `GET /v1/admin/members` satisfies
    /// `condition`.
    fn members_of_leader<T>(
        &self,
        what: &str,
        mut condition: impl FnMut(&Value) -> Option<T>,
    ) -> T {
        self.wait(what, |g| {
            let leader = g.leader()?;
            let (status, body, _) = g.admin(leader, "GET", "/v1/admin/members", &[]);
            (status == 200).then(|| condition(&body)).flatten()
        })
    }
}

/// The flags of the groups of these tests: short timers, and a checkpoint every
/// 40 entries, with the log kept as long as it is by default (an hour past a
/// checkpoint), so that a node that takes up from a checkpoint finds the log
/// after it.
const FAST: [&str; 10] = [
    "--heartbeat-ms",
    "50",
    "--election-min-ms",
    "1000",
    "--election-max-ms",
    "2000",
    "--checkpoint-entries",
    "40",
    "--wal-segment-bytes",
    "262144",
];

#[allow(
    clippy::too_many_lines,
    reason = "one group walked through what it is for, start to end"
)]
#[test]
fn a_node_replaced_from_nothing_is_seeded_joins_as_a_learner_and_is_promoted_with_no_snapshot_sent()
{
    let mut group = Group::with_spares("replace", &[1, 2, 3], &[4], &FAST);
    let leader = start_group(&mut group);
    let mut others = [1, 2, 3].into_iter().filter(|&id| id != leader);
    let (donor, gone) = (
        others.next().expect("a node"),
        others.next().expect("a node"),
    );
    let mut rng = Rng(31);
    let (clip, last) = fill(&group, leader, &mut rng, 0, 60);
    let mut clips = vec![clip];
    group.applied(last);
    group.assert_equal(&clips);

    // The checkpoint of a node that stays, copied out of band to where the
    // new node's volume is (a real copy of its files).
    let snapshot = group.wait("a checkpoint of the donor's", |g| {
        g.status(donor)["group"]["snapshot"]
            .as_u64()
            .filter(|&s| s >= 40)
    });
    group.wait("the leader to be quiet", |g| {
        let applied = g.status(donor)["group"]["applied"].as_u64()?;
        (applied == last).then_some(())
    });
    let incoming = group.dir.0.join("incoming");
    let snapshot = group.status(donor)["group"]["snapshot"]
        .as_u64()
        .unwrap_or(snapshot);
    let copied = group.copy_pin(donor, &incoming);
    assert!(copied > 0);
    eprintln!("a checkpoint at log position {snapshot}: {copied} bytes copied out of band");

    // A node is lost, and its directories with it; the group goes on and
    // writes past the checkpoint.
    group.stop(gone);
    std::fs::remove_dir_all(group.path(gone, "")).expect("the directory goes");
    let (clip, last) = fill(&group, leader, &mut rng, 60, 120);
    clips.push(clip);
    group.applied(last);

    // The new node (id 4) is seeded from the checkpoint with nothing else.
    let seeded = group.seed(4, &incoming, &[]);
    assert!(
        seeded.status.success(),
        "{}",
        String::from_utf8_lossy(&seeded.stderr)
    );
    let line: Value = serde_json::from_slice(&seeded.stdout).expect("a line of JSON");
    assert_eq!(line["event"], "seeded");
    assert_eq!(line["index"].as_u64(), Some(snapshot), "{line}");
    assert!(line["bytes"].as_u64() >= Some(copied));
    std::fs::remove_dir_all(&incoming).expect("the copy is not needed");
    group.start(4, false);
    let status = group.status(4);
    let new = &status["group"];
    assert_eq!(new["state"], "learner", "{new}");
    assert_eq!(new["voters"], serde_json::json!([1, 2, 3]));
    assert_eq!(new["applied"].as_u64(), Some(snapshot));
    assert_eq!(new["purged"].as_u64(), Some(snapshot));
    assert!(new["leader"].is_null(), "it has not heard from the group");

    // Only the leader adds it, and a follower says who that is.
    let (status, body) = group.add_member(donor, 4);
    assert_eq!(status, 421, "{body}");
    assert_eq!(body["reason"], "not_leader");
    assert_eq!(body["leader"], leader);
    let (status, body) = group.add_member(leader, 4);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["changed"], true);
    assert!(
        Group::roles(&body).contains(&(4, "learner".into())),
        "{body}"
    );
    let (status, again) = group.add_member(leader, 4);
    assert_eq!(status, 200, "{again}");
    assert_eq!(
        again["changed"], false,
        "asked again, it is a member already"
    );

    // It takes up from the log after the checkpoint, and the group is
    // told how far it is.
    let member = group.members_of_leader("the learner to catch up", |body| {
        let member = body["members"].as_array()?.iter().find(|m| m["id"] == 4)?;
        (member["lag"].as_u64() == Some(0) && member["matched"].as_u64() >= Some(last))
            .then(|| member.clone())
    });
    assert_eq!(member["role"], "learner");
    group.applied(last);
    let replication = group.status(leader)["group"]["replication"].clone();
    let row = replication
        .as_array()
        .expect("the leader reports replication")
        .iter()
        .find(|r| r["node"] == 4)
        .expect("a row for the learner")
        .clone();
    assert_eq!(row["role"], "learner");
    assert_eq!(row["lag"], 0);
    let metrics = String::from_utf8(group.get(leader, "/metrics").body).expect("text");
    assert!(
        metrics.contains("hashtally_raft_replication_lag{node=\"4\",role=\"learner\"} 0"),
        "{metrics}"
    );
    assert_eq!(group.counter(leader, "hashtally_raft_learners"), 1);
    assert_eq!(group.counter(4, "hashtally_raft_learners"), 1);
    assert_eq!(
        group.counter(leader, "hashtally_raft_membership_changes_total"),
        1
    );

    // No snapshot crossed the peer port: not sent by any node, not installed
    // by the new one, and not a file of one received.
    for id in [leader, donor, 4] {
        assert_eq!(
            group.counter(id, "hashtally_peer_snapshots_sent_total"),
            0,
            "node {id}"
        );
        assert_eq!(
            group.counter(id, "hashtally_peer_snapshots_installed_total"),
            0,
            "node {id}"
        );
        assert_eq!(
            group.counter(id, "hashtally_peer_snapshot_files_received_total"),
            0,
            "node {id}"
        );
        assert_eq!(
            group.counter(id, "hashtally_peer_snapshot_files_sent_total"),
            0,
            "node {id}"
        );
    }
    assert!(group.counter(4, "hashtally_peer_appends_received_total") > 0);
    group.assert_equal(&clips);
    assert_eq!(group.status(4)["group"]["state"], "learner");
    assert_eq!(group.status(4)["group"]["leader"], leader);

    // A learner takes writes as a follower does (forwards them), and a search
    // that names the position of the write finds it on the learner.
    let rows = rng.rows(30);
    let lsn = put(&group, 4, 900, 1, &rows);
    let (status, found) = group.search_at(4, &rows, lsn, 20_000);
    assert_eq!(
        status,
        200,
        "{found}\nthe learner: {}\nthe leader: {}",
        group.status(4)["group"],
        group.status(leader)["group"]
    );
    assert!(finds(&found, 900), "{found}");
    assert!(group.counter(4, "hashtally_forwarded_writes_total") >= 1);

    // Promoted, it votes; asked again, it is one.
    let (status, body) = group.promote(leader, 4);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["changed"], true);
    assert!(Group::roles(&body).contains(&(4, "voter".into())), "{body}");
    let (status, again) = group.promote(leader, 4);
    assert_eq!(
        (status, &again["changed"]),
        (200, &Value::Bool(false)),
        "{again}"
    );
    group.wait("every node to know the new voter", |g| {
        [1, 2, 3, 4]
            .iter()
            .filter(|id| g.procs.contains_key(id))
            .all(|&id| g.status(id)["group"]["voters"] == serde_json::json!([1, 2, 3, 4]))
            .then_some(())
    });

    // The node that was lost leaves the membership (it is not there to
    // object); asked again, it is gone already.
    let (status, body) = group.remove_member(leader, gone);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["changed"], true);
    let staying: Vec<u64> = [1, 2, 3, 4].into_iter().filter(|&id| id != gone).collect();
    assert_eq!(
        Group::roles(&body).iter().map(|r| r.0).collect::<Vec<_>>(),
        staying,
        "{body}"
    );
    let (status, again) = group.remove_member(leader, gone);
    assert_eq!(
        (status, &again["changed"]),
        (200, &Value::Bool(false)),
        "{again}"
    );
    assert_eq!(
        group.counter(leader, "hashtally_raft_membership_changes_total"),
        3
    );

    // The replacement is a voter in earnest: the leader is killed, and the
    // other two (the donor and the new node) elect and take writes.
    group.stop(leader);
    let next = group.elected();
    assert_ne!(next, leader);
    let (clip, last) = fill(&group, next, &mut rng, 120, 140);
    clips.push(clip);
    group.applied(last);
    group.assert_equal(&clips);
    assert_eq!(
        group.status(4)["group"]["voters"].as_array().map(Vec::len),
        Some(3)
    );
}

#[allow(
    clippy::too_many_lines,
    reason = "one group walked through what it is for, start to end"
)]
#[test]
fn the_admin_routes_answer_as_documented_and_a_second_change_is_refused_while_one_is_in_progress() {
    // Election timeouts too long for an election to begin while two nodes are
    // stopped in their tracks.
    let mut group = Group::with_spares(
        "admin",
        &[1, 2, 3],
        &[4, 5, 6],
        &[
            "--heartbeat-ms",
            "100",
            "--election-min-ms",
            "3000",
            "--election-max-ms",
            "6000",
        ],
    );
    let leader = start_group(&mut group);
    let followers: Vec<u64> = [1, 2, 3].into_iter().filter(|&id| id != leader).collect();
    let mut rng = Rng(53);
    let (_, last) = fill(&group, leader, &mut rng, 0, 6);
    group.applied(last);

    // Every node says what the membership is; the leader adds where each
    // member's log stands, and the others do not know.
    for id in [1, 2, 3] {
        let (status, body, _) = group.admin(id, "GET", "/v1/admin/members", &[]);
        assert_eq!(status, 200, "{body}");
        assert_eq!(
            (&body["node"], &body["leader"], &body["settled"]),
            (&Value::from(id), &Value::from(leader), &Value::Bool(true))
        );
        assert_eq!(
            Group::roles(&body),
            [
                (1, "voter".to_owned()),
                (2, "voter".to_owned()),
                (3, "voter".to_owned())
            ]
        );
        for member in body["members"].as_array().expect("members") {
            let at = group.peers[&member["id"].as_u64().expect("an id")].to_string();
            assert_eq!(member["addr"], at.as_str());
            if id == leader {
                assert!(member["matched"].as_u64() >= Some(last), "{body}");
                assert_eq!(member["lag"], 0);
            } else {
                assert!(
                    member["matched"].is_null() && member["lag"].is_null(),
                    "{body}"
                );
            }
        }
    }

    // What a request that is wrong is told.
    let admin = |method: &str, path: &str, body: &[u8]| group.admin(leader, method, path, body);
    let good = format!(r#"{{"addr":"{}"}}"#, group.peers[&4]);
    for (path, body) in [
        ("/v1/admin/members/four", good.as_bytes()),
        ("/v1/admin/members/-1", good.as_bytes()),
        ("/v1/admin/members/4", b"nope".as_slice()),
        ("/v1/admin/members/4", b"".as_slice()),
        ("/v1/admin/members/4", br#"{"addr":"nowhere"}"#.as_slice()),
        ("/v1/admin/members/4", br#"{"addr":"a b:7000"}"#.as_slice()),
        ("/v1/admin/members/4", br#"{"addr":"host:0"}"#.as_slice()),
        (
            "/v1/admin/members/4",
            br#"{"addr":"host:70000"}"#.as_slice(),
        ),
        (
            "/v1/admin/members/4",
            br#"{"addr":"127.0.0.1:1","role":"voter"}"#.as_slice(),
        ),
        ("/v1/admin/members/4", br"{}".as_slice()),
    ] {
        let (status, body, _) = admin("PUT", path, body);
        assert_eq!(status, 400, "{path}: {body}");
        assert!(body["error"].is_string(), "{body}");
    }
    let (status, body, _) = admin("PUT", "/v1/admin/members/4", &vec![b' '; 5000]);
    assert_eq!(status, 413, "{body}");
    for path in [
        "/v1/admin/members/four/promote",
        "/v1/admin/members/4/promote?max_lag=x",
        "/v1/admin/members/4/promote?nope=1",
    ] {
        assert_eq!(admin("POST", path, &[]).0, 400, "{path}");
    }
    assert_eq!(admin("DELETE", "/v1/admin/members/four", &[]).0, 400);
    // An address is one member's.
    let (status, body) = group.add_member(leader, 4);
    assert_eq!(status, 200, "{body}");
    let taken = format!(r#"{{"addr":"{}"}}"#, group.peers[&4]);
    let (status, body, _) = admin("PUT", "/v1/admin/members/5", taken.as_bytes());
    assert_eq!(status, 409, "{body}");
    assert_eq!(body["reason"], "address_taken");
    // Not a member: promoted, no; removed, already.
    let (status, body) = group.promote(leader, 9);
    assert_eq!(
        (status, &body["reason"]),
        (404, &Value::from("not_a_member")),
        "{body}"
    );
    let (status, body) = group.remove_member(leader, 9);
    assert_eq!(
        (status, &body["changed"]),
        (200, &Value::Bool(false)),
        "{body}"
    );
    // A learner that is not there is not promoted, and the answer says what
    // is wrong with it; once removed, it is removed already.
    let (status, body) = group.promote(leader, 4);
    assert_eq!(status, 409, "{body}");
    assert_eq!(body["reason"], "not_caught_up");
    assert_eq!(body["max_lag"], 1000);
    assert!(
        body.get("lag").is_none(),
        "the leader has not heard of it: {body}"
    );
    let (status, body, _) = admin("POST", "/v1/admin/members/4/promote?max_lag=0", &[]);
    assert_eq!((status, &body["max_lag"]), (409, &Value::from(0)), "{body}");
    let (status, body) = group.remove_member(leader, 4);
    assert_eq!(
        (status, &body["changed"]),
        (200, &Value::Bool(true)),
        "{body}"
    );
    let (status, body) = group.remove_member(leader, 4);
    assert_eq!(
        (status, &body["changed"]),
        (200, &Value::Bool(false)),
        "{body}"
    );
    // The last voter stays (the leader is no longer the only one: take the
    // others out first, one at a time).
    for id in &followers {
        let (status, body) = group.remove_member(leader, *id);
        assert_eq!(
            (status, &body["changed"]),
            (200, &Value::Bool(true)),
            "{body}"
        );
    }
    let (status, body) = group.remove_member(leader, leader);
    assert_eq!(
        (status, &body["reason"]),
        (409, &Value::from("last_voter")),
        "{body}"
    );
    // And back: the nodes are still running, and are added again as learners,
    // promoted when caught up.
    for id in &followers {
        let (status, body) = group.add_member(leader, *id);
        assert_eq!(
            (status, &body["changed"]),
            (200, &Value::Bool(true)),
            "{body}"
        );
    }
    for id in &followers {
        let promoted = group.wait("a learner to be promoted", |g| {
            match g.promote(leader, *id) {
                (200, body) => Some(body),
                (409 | 503, _) => None,
                other => panic!("{other:?}"),
            }
        });
        assert_eq!(promoted["changed"], true);
    }
    assert_eq!(
        group.status(leader)["group"]["voters"],
        serde_json::json!([1, 2, 3])
    );

    // A change that cannot commit (both followers are stopped in their
    // tracks) is in the log and waits; another is refused, not queued behind
    // it, and so is one that would change nothing.
    for id in &followers {
        group.pause(*id);
    }
    let waiting = {
        let mut client = group.client(leader);
        let body = format!(r#"{{"addr":"{}"}}"#, group.peers[&5]);
        thread::spawn(move || {
            client
                .send("PUT", "/v1/admin/members/5", &[], body.as_bytes())
                .expect("an answer")
        })
    };
    group.wait("the change to be in the log", |g| {
        g.status(leader)["group"]["changing"]
            .as_bool()
            .filter(|&c| c)
            .map(drop)
    });
    let started = Instant::now();
    let (status, body) = group.add_member(leader, 6);
    assert_eq!(status, 409, "{body}");
    assert_eq!(body["reason"], "change_in_progress");
    let (status, body) = group.remove_member(leader, 9);
    assert_eq!(
        (status, &body["reason"]),
        (409, &Value::from("change_in_progress")),
        "{body}"
    );
    let (status, body, _) = group.admin(leader, "GET", "/v1/admin/members", &[]);
    assert_eq!(
        (status, &body["settled"]),
        (200, &Value::Bool(false)),
        "{body}"
    );
    // Queued behind the change it would not answer until the followers were
    // resumed, which is after this; a loaded machine can take seconds to say no.
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "refused at once, not queued"
    );
    assert_eq!(
        group.counter(leader, "hashtally_raft_membership_changing"),
        1
    );
    for id in &followers {
        group.resume(*id);
    }
    let answer = waiting.join().expect("the request ends");
    assert_eq!(
        answer.status,
        200,
        "{}",
        String::from_utf8_lossy(&answer.body)
    );
    let body: Value = serde_json::from_slice(&answer.body).expect("JSON");
    assert_eq!(body["changed"], true);
    assert_eq!(body["settled"], true);
    assert_eq!(group.status(leader)["group"]["changing"], false);
    assert_eq!(
        group.counter(leader, "hashtally_raft_membership_changing"),
        0
    );
    // The next one goes through.
    let (status, body) = group.add_member(leader, 6);
    assert_eq!(
        (status, &body["changed"]),
        (200, &Value::Bool(true)),
        "{body}"
    );
    group.applied(last);

    // A follower sends whoever asks to the leader, for every change.
    let follower = followers[0];
    for (method, path) in [
        ("PUT", "/v1/admin/members/6"),
        ("DELETE", "/v1/admin/members/6"),
        ("POST", "/v1/admin/members/6/promote"),
    ] {
        let (status, body, _) = group.admin(follower, method, path, good.as_bytes());
        assert_eq!(status, 421, "{method} {path}: {body}");
        assert_eq!(
            (&body["reason"], &body["leader"]),
            (&Value::from("not_leader"), &Value::from(leader))
        );
    }
}

#[test]
fn a_group_restored_from_one_checkpoint_starts_from_a_seeded_vote_term() {
    let mut group = Group::new("restore", &[1, 2, 3], &FAST);
    let leader = start_group(&mut group);
    let mut rng = Rng(41);
    let (clip, last) = fill(&group, leader, &mut rng, 0, 50);
    group.applied(last);
    let mut clips = vec![clip];
    group.assert_equal(&clips);
    let before = group.digests(leader);

    // The group is stopped as it is stopped to be moved: every node's last
    // checkpoint holds all it applied. One is kept, and every directory goes.
    // A leader hands leadership over as it stops, in a term above its own: the
    // last node to go has seen them all, and has no one to hand it to.
    for id in [1, 2] {
        group.shut_down(id);
    }
    let term = group.status(3)["group"]["term"].as_u64().expect("a term");
    group.shut_down(3);
    let checkpoint = group.dir.0.join("checkpoint");
    group.copy_pin(1, &checkpoint);
    for id in [1, 2, 3] {
        std::fs::remove_dir_all(group.path(id, "")).expect("the directory goes");
    }

    // Seeded as a voter, with no vote term, the node is refused: so is a
    // vote term that is no higher than any the log has had.
    let refused = group.seed(1, &checkpoint, &[]);
    assert_eq!(refused.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("voter"),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
    let refused = group.seed(1, &checkpoint, &["--vote-term", "0"]);
    assert_eq!(refused.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&refused.stderr).contains("not above"));
    assert!(
        !group.path(1, "store").exists() && !group.path(1, "wal").exists(),
        "nothing was left"
    );

    // Every node is seeded from the one checkpoint with a vote in a term above
    // every term the group had.
    let vote = (term + 1).to_string();
    for id in [1, 2, 3] {
        let seeded = group.seed(id, &checkpoint, &["--vote-term", &vote]);
        assert!(
            seeded.status.success(),
            "{}",
            String::from_utf8_lossy(&seeded.stderr)
        );
        let line: Value = serde_json::from_slice(&seeded.stdout).expect("a line of JSON");
        assert_eq!(line["vote_term"].as_u64(), Some(term + 1), "{line}");
    }
    for id in [1, 2, 3] {
        group.start(id, false);
    }
    for id in [1, 2, 3] {
        assert!(
            group.status(id)["group"]["term"].as_u64() >= Some(term + 1),
            "node {id} starts in the term of its vote"
        );
    }
    let leader = group.elected();
    assert!(group.status(leader)["group"]["term"].as_u64() >= Some(term + 2));
    // It holds what the group held, and takes writes that every node applies.
    for id in [1, 2, 3] {
        assert_eq!(
            group.digests(id),
            before,
            "node {id} holds what the group held"
        );
    }
    let (clip, last) = fill(&group, leader, &mut rng, 50, 70);
    clips.push(clip);
    group.applied(last);
    group.assert_equal(&clips);
}

#[allow(
    clippy::too_many_lines,
    reason = "one group walked through what it is for, start to end"
)]
#[test]
fn the_seed_command_refuses_what_would_start_a_node_wrongly_and_leaves_nothing_after_a_failure() {
    let mut group = Group::new("seed-refusals", &[1], &FAST);
    group.start(1, true);
    group.elected();
    for n in 0..45 {
        put(&group, 1, n, 1, &[(n, 1), (n + 1, 2)]);
    }
    group.wait("a checkpoint", |g| {
        g.status(1)["group"]["snapshot"]
            .as_u64()
            .filter(|&s| s >= 30)
    });
    let checkpoint = group.dir.0.join("checkpoint");
    group.copy_pin(1, &checkpoint);
    let root = group.dir.0.clone();
    let into = |name: &str| (root.join(name).join("store"), root.join(name).join("wal"));
    let stderr = |out: &std::process::Output| String::from_utf8_lossy(&out.stderr).into_owned();

    // The group's only voter is not the id of a node that joins.
    let (store, wal) = into("voter");
    let out = seed_into(&checkpoint, &store, &wal, 1, &[]);
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("voter"), "{}", stderr(&out));
    assert!(!store.exists() && !wal.exists());

    // A new id is seeded; what it makes is a store that holds the checkpoint's
    // files (linked, not copied) and a log that starts after it.
    let (store, wal) = into("new");
    let out = seed_into(&checkpoint, &store, &wal, 4, &[]);
    assert!(out.status.success(), "{}", stderr(&out));
    let line: Value = serde_json::from_slice(&out.stdout).expect("a line of JSON");
    assert_eq!(line["event"], "seeded");
    assert_eq!(line["node"], 4);
    assert!(line["vote_term"].is_null());
    assert!(line["index"].as_u64() >= Some(30), "{line}");
    assert!(store.join("LIVE").exists());
    let linked = std::fs::read_dir(store.join("live-1"))
        .expect("the store")
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with("seg-"))
        .count();
    assert!(linked >= 1);
    assert!(
        std::fs::read_dir(&wal)
            .expect("the log")
            .flatten()
            .next()
            .is_some()
    );
    // Seeded again, it is refused, and what is there is left as it is.
    let out = seed_into(&checkpoint, &store, &wal, 4, &[]);
    assert_eq!(out.status.code(), Some(1));
    assert!(store.join("LIVE").exists());

    // A checkpoint that is damaged is refused, and the directories made for it
    // are removed.
    let damaged = group.dir.0.join("damaged");
    copy_dir(&checkpoint, &damaged).expect("a copy");
    let segment = std::fs::read_dir(&damaged)
        .expect("the copy")
        .flatten()
        .map(|e| e.path())
        .find(|p| {
            p.file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with("seg-"))
        })
        .expect("a segment file");
    let mut bytes = std::fs::read(&segment).expect("the file");
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0xff;
    std::fs::write(&segment, bytes).expect("the file");
    let (store, wal) = into("damaged");
    let out = seed_into(&damaged, &store, &wal, 4, &[]);
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("damaged"), "{}", stderr(&out));
    assert!(
        !store.exists() && !wal.exists(),
        "nothing is left of a failed seed"
    );

    // A checkpoint of a node that is in no group records no membership.
    group.shut_down(1);
    let plain_dir = TempDir::new("seed-plain");
    let mut plain = Proc::spawn(&single(&plain_dir.0)).expect("a node");
    let mut client = Client::connect(plain.addr, Duration::from_secs(30)).expect("a connection");
    let answer = client
        .send(
            "PUT",
            &format!("/v1/refs/{}", uuid(&key(1))),
            &[("x-version", "1".into())],
            &row_bytes(&[(1, 1), (2, 2)]),
        )
        .expect("an answer");
    assert_eq!(answer.status, 200);
    assert!(plain.terminate().success());
    let (store, wal) = into("plain");
    let out = seed_into(&plain_dir.0.join("store"), &store, &wal, 4, &[]);
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("membership"), "{}", stderr(&out));
    assert!(!store.exists() && !wal.exists());

    // The command line.
    let help = Command::new(BINARY)
        .args(["seed", "--help"])
        .output()
        .expect("runs");
    assert!(help.status.success());
    assert!(String::from_utf8_lossy(&help.stdout).contains("--vote-term"));
    for args in [
        &["seed"][..],
        &["seed", "--nope"],
        &["seed", "--node-id", "x"],
    ] {
        let out = Command::new(BINARY).args(args).output().expect("runs");
        assert_eq!(out.status.code(), Some(2), "{args:?}");
    }
}

/// Microseconds each request of a load took, by kind.
#[derive(Default)]
struct Latencies {
    writes: Vec<u64>,
    searches: Vec<u64>,
}

/// The `q` quantile (0 to 1) of `values`, in milliseconds.
fn quantile_ms(values: &[u64], q: f64) -> f64 {
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    sorted
        .get(((sorted.len().max(1) - 1) as f64 * q) as usize)
        .map_or(0.0, |&us| us as f64 / 1000.0)
}

/// Load node `id` while `work` runs: a client that writes a reference of
/// 4,150 rows 40 times a second and another that searches 200 times a second
/// (600 rows of a reference), each as a closed loop with a pace. `work`'s
/// answer and what the requests took.
fn under_load<T>(
    group: &Group,
    id: u64,
    refs: u32,
    version: &std::sync::atomic::AtomicU64,
    clip: &[(u32, u32)],
    work: impl FnOnce() -> T,
) -> (T, Latencies) {
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    let stop = AtomicBool::new(false);
    thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let mut client = group.client(id);
            let mut rng = Rng(version.load(SeqCst));
            let (mut took, mut next) = (Vec::new(), Instant::now());
            while !stop.load(SeqCst) {
                let v = version.fetch_add(1, SeqCst);
                let n = u32::try_from(v % u64::from(refs)).expect("a reference");
                let rows = row_bytes(&rng.rows(4_150));
                let started = Instant::now();
                let answer = client
                    .send(
                        "PUT",
                        &format!("/v1/refs/{}", uuid(&key(n))),
                        &[("x-version", v.to_string())],
                        &rows,
                    )
                    .expect("an answer");
                if answer.status == 200 {
                    took.push(u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX));
                }
                next += Duration::from_millis(25);
                thread::sleep(next.saturating_duration_since(Instant::now()));
            }
            took
        });
        let searcher = scope.spawn(|| {
            let mut client = group.client(id);
            let body = row_bytes(clip);
            let (mut took, mut next) = (Vec::new(), Instant::now());
            while !stop.load(SeqCst) {
                let started = Instant::now();
                let answer = client
                    .send("POST", "/v1/search", &[], &body)
                    .expect("an answer");
                if answer.status == 200 {
                    took.push(u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX));
                }
                next += Duration::from_millis(5);
                thread::sleep(next.saturating_duration_since(Instant::now()));
            }
            took
        });
        let out = work();
        stop.store(true, SeqCst);
        let latencies = Latencies {
            writes: writer.join().expect("the writer"),
            searches: searcher.join().expect("the searcher"),
        };
        (out, latencies)
    })
}

/// How long a learner takes to join, and what a group that does the writing
/// meanwhile is made to do. Run it on a release build:
/// `cargo test --release --test group -- --ignored --nocapture learner_join_cost`
/// (`JOIN_REFS` references of 4,150 rows make the catalog, `JOIN_TAIL` more are
/// written past the checkpoint before each join, `JOIN_ROUNDS` rounds).
#[test]
#[ignore = "a measurement"]
#[allow(
    clippy::too_many_lines,
    reason = "a measurement, read from top to bottom"
)]
fn learner_join_cost() {
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
    let env = |name: &str, default: u32| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    };
    let (refs, tail, rounds) = (
        env("JOIN_REFS", 800),
        env("JOIN_TAIL", 400),
        env("JOIN_ROUNDS", 6),
    );
    let window = Duration::from_secs(env("JOIN_WINDOW", 6).into());
    let mut group = Group::with_spares(
        "join-cost",
        &[1, 2, 3],
        &[4],
        &[
            "--checkpoint-ms",
            "2000",
            "--checkpoint-entries",
            "100000",
            "--raft-log-keep-ms",
            "60000",
        ],
    );
    let leader = start_group(&mut group);
    let donor = [1, 2, 3]
        .into_iter()
        .find(|&id| id != leader)
        .expect("a follower");
    let mut rng = Rng(7);
    let started = Instant::now();
    let mut clip = Vec::new();
    let mut last = 0;
    for n in 0..refs {
        let rows = rng.rows(4_150);
        if n == 0 {
            clip = rows[..600].to_vec();
        }
        last = put(&group, leader, n, 1, &rows);
    }
    eprintln!(
        "catalog: {refs} references of 4,150 rows written in {:.1} s ({:.0} a second)",
        started.elapsed().as_secs_f64(),
        f64::from(refs) / started.elapsed().as_secs_f64()
    );
    let version = AtomicU64::new(10);
    let dir_size = |path: PathBuf| -> u64 {
        let out = Command::new("du")
            .arg("-sb")
            .arg(path)
            .output()
            .expect("du runs");
        String::from_utf8_lossy(&out.stdout)
            .split_whitespace()
            .next()
            .and_then(|n| n.parse().ok())
            .unwrap_or(0)
    };
    let (mut quiet, mut joining) = (Vec::new(), Vec::new());
    for round in 0..rounds {
        // The checkpoint the new node is seeded from covers what has been
        // written; then more is written, which it takes up from the log.
        group.wait("a checkpoint of everything", |g| {
            let snapshot = g.status(donor)["group"]["snapshot"].as_u64()?;
            (snapshot >= last).then_some(())
        });
        let incoming = group.dir.0.join("incoming");
        let copying = Instant::now();
        let bytes = group.copy_pin(donor, &incoming);
        let copy_ms = copying.elapsed().as_secs_f64() * 1000.0;
        let burst = Instant::now();
        for n in 0..tail {
            last = put(
                &group,
                leader,
                n % refs,
                100 + u64::from(round) * 1_000 + u64::from(n),
                &rng.rows(4_150),
            );
        }
        let burst_s = burst.elapsed().as_secs_f64();

        let quiet_window = |group: &Group| {
            under_load(group, leader, refs, &version, &clip, || {
                thread::sleep(window);
            })
            .1
        };
        let join = |group: &mut Group| {
            let _ = std::fs::remove_dir_all(group.path(4, ""));
            let seeding = Instant::now();
            let out = group.seed(4, &incoming, &[]);
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
            let seed_ms = seeding.elapsed().as_secs_f64() * 1000.0;
            let seeded: Value = serde_json::from_slice(&out.stdout).expect("a line");
            let starting = Instant::now();
            group.start(4, false);
            let start_ms = starting.elapsed().as_secs_f64() * 1000.0;
            let seeded_at = seeded["index"].as_u64().expect("an index");
            let ((caught_s, entries), latencies) =
                under_load(group, leader, refs, &version, &clip, || {
                    let joining = Instant::now();
                    let (status, body) = group.add_member(leader, 4);
                    assert_eq!(status, 200, "{body}");
                    let end = group.members_of_leader("the learner to catch up", |body| {
                        let member = body["members"].as_array()?.iter().find(|m| m["id"] == 4)?;
                        (member["lag"].as_u64() == Some(0)).then(|| member["matched"].as_u64())?
                    });
                    let caught_up = joining.elapsed();
                    // The load goes on as long as the quiet window's, the
                    // learner being a fourth node that is sent every entry.
                    thread::sleep(window.saturating_sub(caught_up));
                    (caught_up.as_secs_f64(), end - seeded_at)
                });
            let received = group.counter(4, "hashtally_peer_append_bytes_received_total");
            let (sent_snapshots, installed) = (
                group.counter(leader, "hashtally_peer_snapshots_sent_total"),
                group.counter(4, "hashtally_peer_snapshots_installed_total"),
            );
            assert_eq!(
                (sent_snapshots, installed),
                (0, 0),
                "no checkpoint crossed the peer port"
            );
            let (status, body) = group.remove_member(leader, 4);
            assert_eq!(status, 200, "{body}");
            group.stop(4);
            eprintln!(
                "round {round}: seed {seed_ms:.1} ms ({} files, {} bytes linked), start {start_ms:.0} ms, \
                 catch-up {entries} entries in {caught_s:.2} s ({:.0} entries a second, {:.1} MB a second \
                 over the peer port)",
                seeded["files"],
                seeded["bytes"],
                entries as f64 / caught_s,
                received as f64 / caught_s / 1e6,
            );
            latencies
        };
        if round % 2 == 0 {
            quiet.push(quiet_window(&group));
            joining.push(join(&mut group));
        } else {
            joining.push(join(&mut group));
            quiet.push(quiet_window(&group));
        }
        eprintln!(
            "round {round}: checkpoint {bytes} bytes copied out of band in {copy_ms:.0} ms; {tail} writes past it in {burst_s:.1} s; store {} MB",
            dir_size(group.path(donor, "store")) / 1_000_000
        );
        std::fs::remove_dir_all(&incoming).expect("the copy goes");
    }
    let row = |name: &str, runs: &[Latencies]| {
        let each = |f: &dyn Fn(&Latencies) -> f64| -> String {
            let mut v: Vec<f64> = runs.iter().map(f).collect();
            v.sort_by(f64::total_cmp);
            format!(
                "{:.2} [{:.2} to {:.2}]",
                v[v.len() / 2],
                v[0],
                v[v.len() - 1]
            )
        };
        eprintln!(
            "{name}: writes {} a round, p50 {} ms, p99 {} ms; searches {} a round, p50 {} ms, p99 {} ms",
            runs.iter().map(|r| r.writes.len()).sum::<usize>() / runs.len(),
            each(&|r| quantile_ms(&r.writes, 0.5)),
            each(&|r| quantile_ms(&r.writes, 0.99)),
            runs.iter().map(|r| r.searches.len()).sum::<usize>() / runs.len(),
            each(&|r| quantile_ms(&r.searches, 0.5)),
            each(&|r| quantile_ms(&r.searches, 0.99)),
        );
    };
    row("no learner  ", &quiet);
    row("learner joins", &joining);
    let _ = SeqCst;
}

// What a failover costs: the measurements of the failover settings.

/// How long the group takes to replace a leader that is gone, as the clients
/// see it, and what a leader that hands leadership over costs. Run it on a
/// release build:
/// `cargo test --release --test group -- --ignored --nocapture failover_takeover`
///
/// Each round the leader is stopped (`TAKEOVER_MODE=kill`, SIGKILL: its
/// sockets are closed at once; `pause`, SIGSTOP: they stay open and nothing
/// answers) and the clock runs until a survivor says it leads, and until a
/// write through the other survivor succeeds, tried again at once as a client
/// that follows the retry rule does. The node is then started (or continued) and
/// the group settles. `TAKEOVER_ROUNDS`, `TAKEOVER_HEARTBEAT`,
/// `TAKEOVER_MIN` and `TAKEOVER_MAX` (milliseconds) set the rounds and the timers.
#[test]
#[ignore = "a measurement"]
#[allow(
    clippy::too_many_lines,
    reason = "a measurement, read from top to bottom"
)]
fn failover_takeover() {
    let env = |name: &str, default: &str| -> String {
        std::env::var(name).unwrap_or_else(|_| default.to_owned())
    };
    let rounds: u32 = env("TAKEOVER_ROUNDS", "10").parse().expect("a number");
    // A round that takes longer than this has its trace printed.
    let slow_ms: u64 = env("TAKEOVER_TRACE_MS", "4000").parse().expect("a number");
    let pause = env("TAKEOVER_MODE", "kill") == "pause";
    // `TAKEOVER_WRITER=off` leaves the clients out: only the survivors are asked.
    let with_writer = env("TAKEOVER_WRITER", "on") != "off";
    let timers = [
        "--heartbeat-ms".to_owned(),
        env("TAKEOVER_HEARTBEAT", "250"),
        "--election-min-ms".to_owned(),
        env("TAKEOVER_MIN", "750"),
        "--election-max-ms".to_owned(),
        env("TAKEOVER_MAX", "1500"),
    ];
    let flags: Vec<&str> = timers.iter().map(String::as_str).collect();
    let mut group = Group::new("takeover", &[1, 2, 3], &flags);
    let first = start_group(&mut group);
    let mut rng = Rng(11);
    let (_, mut last) = fill(&group, first, &mut rng, 0, 20);
    group.applied(last);
    let (mut leader_ms, mut write_ms) = (Vec::new(), Vec::new());
    for round in 0..rounds {
        let leader = group.elected();
        let others: Vec<u64> = [1, 2, 3].into_iter().filter(|&id| id != leader).collect();
        let via = others[round as usize % 2];
        let stopped = Instant::now();
        if pause {
            group.pause(leader);
        } else {
            group.stop(leader);
        }
        // The clients' own clock: writes through `via`, tried again at once.
        let writer = with_writer.then(|| {
            let mut client = group.client(via);
            let mut n = 0u64;
            thread::spawn(move || {
                let body = row_bytes(&[(1, 1), (2, 2), (3, 3)]);
                let mut failed = 0u32;
                let mut last_said = String::new();
                loop {
                    n += 1;
                    let version = 1_000_000 * u64::from(round + 1) + n;
                    let sent = client.send(
                        "PUT",
                        &format!("/v1/refs/{}", uuid(&key(5_000 + (n % 50) as u32))),
                        &[("x-version", version.to_string())],
                        &body,
                    );
                    match sent {
                        Ok(answer) if answer.status == 200 => return (stopped.elapsed(), failed),
                        Ok(answer) => {
                            failed += 1;
                            let said = String::from_utf8_lossy(&answer.body).into_owned();
                            if said != last_said {
                                eprintln!(
                                    "  {:.0} ms: a write through node {via} is refused with {}: {said}",
                                    stopped.elapsed().as_secs_f64() * 1000.0,
                                    answer.status
                                );
                                last_said = said;
                            }
                        }
                        Err(e) => panic!("a write through node {via}: {e}"),
                    }
                    assert!(
                        stopped.elapsed() <= PATIENCE,
                        "no write succeeded in {PATIENCE:?}"
                    );
                    thread::sleep(Duration::from_millis(5));
                }
            })
        });
        // What the survivors say of themselves, each time it changes.
        let mut trace: Vec<String> = Vec::new();
        let mut seen: BTreeMap<u64, (String, u64, u64)> = BTreeMap::new();
        let mut new = None;
        let mut elected = Duration::ZERO;
        while writer.as_ref().is_some_and(|w| !w.is_finished()) || new.is_none() {
            for &id in &others {
                let asked = Instant::now();
                let status = group.status(id);
                let took = asked.elapsed();
                let g = &status["group"];
                let now = (
                    g["state"].as_str().unwrap_or("?").to_owned(),
                    g["leader"].as_u64().unwrap_or(0),
                    g["term"].as_u64().unwrap_or(0),
                );
                if took > Duration::from_millis(200) {
                    trace.push(format!("node {id}'s status took {} ms", took.as_millis()));
                }
                if seen.get(&id) != Some(&now) {
                    trace.push(format!(
                        "{:.0} ms: node {id} is a {} of term {}, its leader {} (log {}, committed {}, applied {})",
                        stopped.elapsed().as_secs_f64() * 1000.0,
                        now.0,
                        now.2,
                        now.1,
                        g["last_log"],
                        g["committed"],
                        g["applied"]
                    ));
                    seen.insert(id, now.clone());
                }
                if new.is_none() && now.0 == "leader" {
                    new = Some(id);
                    elected = stopped.elapsed();
                }
            }
            assert!(stopped.elapsed() < PATIENCE, "no leader\n{}", group.tails());
            thread::sleep(Duration::from_millis(5));
        }
        let new = new.expect("a leader");
        let (written, refused) = writer.map_or((elected, 0), |w| w.join().expect("the writer"));
        if written.as_millis() > u128::from(slow_ms) {
            eprintln!("{}", trace.join("\n"));
        }
        eprintln!(
            "round {round}: node {leader} gone; node {new} leads after {:.0} ms; a write through node {via} lands after {:.0} ms ({refused} refused)",
            elected.as_secs_f64() * 1000.0,
            written.as_secs_f64() * 1000.0
        );
        leader_ms.push(elected.as_secs_f64() * 1000.0);
        write_ms.push(written.as_secs_f64() * 1000.0);
        if pause {
            group.resume(leader);
        } else {
            group.start(leader, false);
        }
        last = group.status(new)["group"]["last_log"]
            .as_u64()
            .unwrap_or(last);
        group.applied(last);
        // The node is a follower of the new leader before the next round.
        group.wait("every node to follow the new leader", |g| {
            (g.leader() == Some(new)).then_some(())
        });
    }
    let line = |name: &str, mut v: Vec<f64>| {
        v.sort_by(f64::total_cmp);
        eprintln!(
            "{name}: min {:.0}, median {:.0}, p90 {:.0}, max {:.0} ms over {} rounds",
            v[0],
            v[v.len() / 2],
            v[(v.len() - 1) * 9 / 10],
            v[v.len() - 1],
            v.len()
        );
    };
    line("a survivor leads", leader_ms);
    line("a write lands", write_ms);
}

/// The flags of the groups of the tests of leadership and checkpoints: short
/// timers, and no checkpoint but the one a test asks for.
const MANUAL: [&str; 10] = [
    "--heartbeat-ms",
    "50",
    "--election-min-ms",
    "1000",
    "--election-max-ms",
    "2000",
    "--checkpoint-entries",
    "0",
    "--checkpoint-ms",
    "0",
];

/// `POST /v1/admin/transfer-leader`, with `to` when given, through node `id`.
fn transfer(group: &Group, id: u64, to: Option<u64>) -> (u16, Value) {
    let path = match to {
        Some(to) => format!("/v1/admin/transfer-leader?to={to}"),
        None => "/v1/admin/transfer-leader".to_owned(),
    };
    let (status, body, _) = group.admin(id, "POST", &path, &[]);
    (status, body)
}

/// Hand leadership to `to` and wait until it leads, sending the request again as
/// the route says to (it is idempotent): to the node that leads, or the one a
/// 421 names. A machine that is busy may need more than one try.
fn lead_to(group: &Group, to: u64) {
    let started = Instant::now();
    let mut via = group.leader().unwrap_or(to);
    loop {
        let (status, body) = transfer(group, via, Some(to));
        match status {
            200 => return,
            421 => via = body["leader"].as_u64().unwrap_or(via),
            _ => via = group.leader().unwrap_or(via),
        }
        assert!(
            started.elapsed() < PATIENCE,
            "leadership did not move to node {to} in {PATIENCE:?}: {status} {body}"
        );
        thread::sleep(Duration::from_millis(200));
    }
}

#[test]
fn the_transfer_route_hands_leadership_over_by_the_conventions_of_the_membership_routes() {
    let mut group = Group::new("transfer-route", &[1, 2, 3], &MANUAL);
    let first = start_group(&mut group);
    let mut rng = Rng(7);
    let (clip, last) = fill(&group, first, &mut rng, 0, 20);
    group.applied(last);
    let (to, other) = {
        let mut others = [1, 2, 3].into_iter().filter(|&id| id != first);
        (
            others.next().expect("a node"),
            others.next().expect("a node"),
        )
    };

    // A node that does not lead names the leader, and does not forward.
    let (status, body) = transfer(&group, other, Some(to));
    assert_eq!(status, 421, "{body}");
    assert_eq!(body["reason"], "not_leader");
    assert_eq!(body["leader"], first);
    // What cannot be asked.
    let (status, body) = transfer(&group, first, Some(9));
    assert_eq!(
        (status, &body["reason"]),
        (404, &Value::from("not_a_member")),
        "{body}"
    );
    for bad in ["to=x", "to=-1", "to=1.5", "nope=1"] {
        let (status, _, _) = group.admin(
            first,
            "POST",
            &format!("/v1/admin/transfer-leader?{bad}"),
            &[],
        );
        assert_eq!(status, 400, "{bad}");
    }
    let (status, _, _) = group.admin(first, "GET", "/v1/admin/transfer-leader", &[]);
    assert_eq!(status, 405);

    // The hand-off: answered when the voter leads.
    let (status, body) = transfer(&group, first, Some(to));
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        (body["changed"].clone(), body["to"].clone()),
        (true.into(), to.into())
    );
    assert_eq!(body["leader"], to, "the node that answers has seen it");
    assert_eq!(group.status(to)["group"]["state"], "leader");
    // Asked again of the old leader, the new one and the third: an answer,
    // not an error, and nothing changes.
    for id in [first, to, other] {
        let (status, body) = transfer(&group, id, Some(to));
        assert_eq!(status, 200, "node {id}: {body}");
        assert_eq!(body["changed"], false, "node {id}");
    }
    // The old leader names the new one for a hand-off to anyone else.
    let (status, body) = transfer(&group, first, Some(other));
    assert_eq!(status, 421, "{body}");
    assert_eq!(body["leader"], to);
    // The group takes writes through every node, and holds what was written.
    group.wait("every node to follow the new leader", |g| {
        (g.leader() == Some(to)).then_some(())
    });
    let last = every_node_takes_writes(&group, to, first);
    group.applied(last);
    group.assert_equal(&[clip]);
    // Without a name, the voter that answers and is nearest the log: not the
    // leader itself.
    let (status, body) = transfer(&group, to, None);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["changed"], true);
    assert_ne!(body["to"], to);
    // It was counted where it was made.
    assert_eq!(
        group.counter(to, "hashtally_raft_leader_transfers_total"),
        1
    );
    assert_eq!(
        group.counter(first, "hashtally_raft_leader_transfers_total"),
        1
    );
}

/// A leader that is told to stop hands leadership over before it goes: the
/// others have a leader when it has gone, and need not wait out its lease.
#[test]
fn a_leader_told_to_stop_hands_leadership_over_first() {
    let mut group = Group::new("stop-leader", &[1, 2, 3], &MANUAL);
    let first = start_group(&mut group);
    let mut rng = Rng(23);
    let (clip, last) = fill(&group, first, &mut rng, 0, 20);
    group.applied(last);

    let mut stopped = group.procs.remove(&first).expect("a running node");
    let status = stopped.terminate();
    // Its output is read to the end.
    stopped.kill();
    let log = stopped.tail(usize::MAX);
    assert!(status.success(), "{status}:\n{log}");
    let handed: Value = log
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|event| event["event"] == "leadership_transferred")
        .unwrap_or_else(|| panic!("no hand-off:\n{log}"));
    assert_eq!(handed["role"], "node", "no one asked for it: {handed}");
    assert_eq!(handed["from"], first);
    assert_eq!(group.elected(), handed["to"].as_u64().expect("a node"));

    group.start(first, false);
    let leader = group.elected();
    let last = every_node_takes_writes(&group, leader, first);
    group.applied(last);
    group.assert_equal(&[clip]);
}

/// A follower that was paused for longer than an election takes comes back to
/// the leader it had: it asks whether it could win before it stands, and does
/// not depose a leader the others hear.
#[test]
fn a_follower_that_was_paused_does_not_depose_the_leader() {
    let mut group = Group::new("paused-follower", &[1, 2, 3], &MANUAL);
    start_group(&mut group);
    let term = |group: &Group, id: u64| group.status(id)["group"]["term"].as_u64();
    // A machine that stalls elects for reasons of its own: one round in which
    // nothing changes shows that the pause does not change it.
    let kept = (0..3).any(|_| {
        let leader = group.elected();
        let before = term(&group, leader);
        let paused = if leader == 1 { 2 } else { 1 };
        group.pause(paused);
        // More than its lease on the leader and the longest draw after it.
        thread::sleep(Duration::from_secs(5));
        group.resume(paused);
        // Time to stand, and to be elected.
        thread::sleep(Duration::from_secs(3));
        group.elected() == leader && term(&group, leader) == before
    });
    assert!(
        kept,
        "the leader was deposed in every round\n{}",
        group.tails()
    );
}

#[test]
fn the_leader_is_removed_by_the_one_it_hands_leadership_to_and_a_voter_is_not_removed_without_a_quorum_left()
 {
    let mut group = Group::new("remove-leader", &[1, 2, 3], &MANUAL);
    let first = start_group(&mut group);
    let mut rng = Rng(9);
    let (_, last) = fill(&group, first, &mut rng, 0, 12);
    group.applied(last);
    group.wait("the leader to settle", |g| {
        let (status, body, _) = g.admin(first, "GET", "/v1/admin/members", &[]);
        (status == 200 && body["settled"] == true).then_some(())
    });

    // The leader leaves: it hands leadership off first and names the new
    // leader, which the removal is sent to.
    let (status, body) = group.remove_member(first, first);
    assert_eq!(status, 421, "{body}");
    assert_eq!(body["reason"], "leadership_handed_off");
    let next = body["leader"].as_u64().expect("the new leader");
    assert_ne!(next, first);
    assert_eq!(group.status(next)["group"]["state"], "leader");
    assert_eq!(
        group.status(first)["group"]["voters"],
        serde_json::json!([1, 2, 3])
    );
    group.wait("the new leader to settle", |g| {
        let (status, body, _) = g.admin(next, "GET", "/v1/admin/members", &[]);
        (status == 200 && body["settled"] == true).then_some(())
    });
    let (status, body) = group.remove_member(next, first);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["changed"], true);
    assert_eq!(body["members"].as_array().map(Vec::len), Some(2));
    let (status, body) = group.remove_member(next, first);
    assert_eq!((status, &body["changed"]), (200, &Value::from(false)));
    group.shut_down(first);
    group.applied(last);

    // One of the two that remain is down: the other cannot be asked to leave
    // (the leader and a node that does not answer are no quorum), and the one
    // that is down may.
    let down = [1, 2, 3]
        .into_iter()
        .find(|&id| id != first && id != next)
        .expect("a node");
    group.stop(down);
    group.wait("the leader to find the node silent", |g| {
        let (status, body, _) = g.admin(next, "GET", "/v1/admin/members", &[]);
        let member = body["members"]
            .as_array()?
            .iter()
            .find(|m| m["id"] == down)?;
        (status == 200 && member["lag"].as_u64().is_some()).then_some(())
    });
    // Two voters, one down: removing the leader would leave a voter that does
    // not answer, and none that could take over.
    std::thread::sleep(Duration::from_millis(1_500));
    let (status, body) = group.remove_member(next, next);
    assert_eq!(status, 409, "{body}");
    assert_eq!(body["reason"], "quorum_unreachable", "{body}");
    assert_eq!(
        (body["reachable"].clone(), body["needed"].clone()),
        (0.into(), 1.into())
    );
    assert_eq!(
        group.status(next)["group"]["voters"]
            .as_array()
            .map(Vec::len),
        Some(2),
        "nothing changed"
    );
}

#[test]
fn a_checkpoint_asked_for_is_made_by_the_node_it_is_asked_of() {
    let mut group = Group::new("checkpoint-route", &[1, 2, 3], &MANUAL);
    let leader = start_group(&mut group);
    let follower = [1, 2, 3]
        .into_iter()
        .find(|&id| id != leader)
        .expect("a node");
    let mut rng = Rng(13);
    let (_, last) = fill(&group, leader, &mut rng, 0, 25);
    group.applied(last);
    for id in [follower, leader] {
        assert_eq!(
            group.status(id)["group"]["snapshot"],
            Value::Null,
            "node {id} has none yet"
        );
        let (status, body, _) = group.admin(id, "POST", "/v1/admin/checkpoint", &[]);
        assert_eq!(status, 200, "{body}");
        assert_eq!(
            (body["changed"].clone(), body["node"].clone()),
            (true.into(), id.into()),
            "{body}"
        );
        assert!(
            body["snapshot"].as_u64() >= body["applied"].as_u64(),
            "{body}"
        );
        assert_eq!(group.status(id)["group"]["snapshot"], body["snapshot"]);
        // Asked again, with nothing applied since, it is made already.
        let (status, again, _) = group.admin(id, "POST", "/v1/admin/checkpoint", &[]);
        assert_eq!(status, 200, "{again}");
        assert_eq!(again["changed"], false);
        assert_eq!(again["snapshot"], body["snapshot"]);
    }
    // A node that leads its own log has its schedule only.
    let dir = TempDir::new("checkpoint-single");
    let mut node = Proc::spawn(&single(&dir.0)).expect("a node");
    let answer = Client::connect(node.addr, Duration::from_secs(60))
        .expect("a connection")
        .send("POST", "/v1/admin/checkpoint", &[], &[])
        .expect("an answer");
    assert_eq!(answer.status, 409);
    let body: Value = serde_json::from_slice(&answer.body).expect("JSON");
    assert_eq!(body["reason"], "no_group");
    node.kill();
}

#[test]
fn a_leader_at_the_disk_line_refuses_writes_and_the_rest_goes_on() {
    // The line is a percent of the real disk: one percent is under what any
    // disk that holds this test has used.
    let used = std::process::Command::new("df")
        .args(["--output=pcent"])
        .arg(std::env::temp_dir())
        .output()
        .ok()
        .and_then(|out| String::from_utf8(out.stdout).ok())
        .and_then(|text| {
            text.lines()
                .nth(1)?
                .trim()
                .trim_end_matches('%')
                .parse::<u64>()
                .ok()
        });
    if used.is_none_or(|used| used < 3) {
        eprintln!("skipped: the disk is not known to be 3 percent used ({used:?})");
        return;
    }
    let mut group = Group::new("disk-line-process", &[1, 2, 3], &MANUAL);
    let first = start_group(&mut group);
    let mut rng = Rng(21);
    let (clip, last) = fill(&group, first, &mut rng, 0, 15);
    group.applied(last);
    let (to, other) = {
        let mut others = [1, 2, 3].into_iter().filter(|&id| id != first);
        (
            others.next().expect("a node"),
            others.next().expect("a node"),
        )
    };
    for id in [1, 2, 3] {
        assert_eq!(group.counter(id, "hashtally_disk_full"), 0, "node {id}");
    }
    // Node `to` is started again with a line it is over.
    group.stop(to);
    group
        .flags
        .extend(["--disk-full-pct".to_owned(), "1".to_owned()]);
    group.start(to, false);
    group.flags.truncate(group.flags.len() - 2);
    group.wait("the node to be over the line", |g| {
        (g.counter(to, "hashtally_disk_full") == 1).then_some(())
    });
    group.wait("the node to follow the leader", |g| {
        (g.leader() == Some(first)).then_some(())
    });
    let text = String::from_utf8(group.get(to, "/metrics").body).expect("text");
    for gauge in [
        "hashtally_disk_total_bytes{path=\"store\"}",
        "hashtally_disk_free_bytes{path=\"wal\"}",
        "hashtally_disk_used_ratio{path=\"store\"}",
    ] {
        assert!(text.contains(gauge), "{gauge} in {text}");
    }
    // A follower over the line takes what it is sent, and writes through it
    // are made by the leader, which is under it.
    let more = put(&group, to, 500, 1, &[(1, 1), (2, 2)]);
    group.applied(more);
    assert_eq!(group.counter(to, "hashtally_disk_writes_refused_total"), 0);
    // Leadership moves to it: it refuses what it would append, and says why
    // and when to try again. Searches and the rest go on.
    lead_to(&group, to);
    for id in [to, other, first] {
        let answer = group
            .client(id)
            .send(
                "PUT",
                &format!("/v1/refs/{}", uuid(&key(501))),
                &[("x-version", "1".to_owned())],
                &row_bytes(&[(3, 3)]),
            )
            .expect("an answer");
        assert_eq!(
            answer.status,
            503,
            "through node {id}: {}",
            String::from_utf8_lossy(&answer.body)
        );
        assert_eq!(answer.header("retry-after"), Some("30"));
        let text = String::from_utf8_lossy(&answer.body).into_owned();
        assert!(
            text.contains("percent full") && text.contains("--disk-full-pct"),
            "{text}"
        );
    }
    assert!(group.counter(to, "hashtally_disk_writes_refused_total") >= 3);
    group.assert_equal(std::slice::from_ref(&clip));
    assert_eq!(
        group.get(to, "/readyz").status,
        200,
        "the node is ready: searches go on"
    );
    // The leader moves back to a node under the line, and writes are taken.
    lead_to(&group, first);
    let later = put(&group, to, 502, 1, &[(4, 4)]);
    group.applied(later);
    group.assert_equal(&[clip]);
}

/// How long writes wait while leadership is handed over, as clients see it:
/// three clients, one through each node, write one after another without a
/// pause (a refused write is sent again at once), and the leader hands
/// leadership to another voter `TRANSFER_ROUNDS` times. For each hand-off: how
/// long the route took to answer, and the longest a client went with no write
/// answered (the quiet is from one answer to the next, so it holds the time a
/// write was refused or waiting).
#[test]
#[ignore = "a measurement"]
#[allow(
    clippy::too_many_lines,
    reason = "a measurement, read from top to bottom"
)]
fn transfer_leader_write_gap() {
    let rounds: u32 = std::env::var("TRANSFER_ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10);
    let mut group = Group::new("transfer-gap", &[1, 2, 3], &[]);
    let first = start_group(&mut group);
    let mut rng = Rng(5);
    let (_, last) = fill(&group, first, &mut rng, 0, 20);
    group.applied(last);
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let begun = Instant::now();
    let writers: Vec<_> = [1u64, 2, 3]
        .into_iter()
        .map(|via| {
            let mut client = group.client(via);
            let stop = stop.clone();
            thread::spawn(move || {
                let body = row_bytes(&[(1, 1), (2, 2), (3, 3)]);
                let mut answered = Vec::new();
                let mut n = 0u64;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    n += 1;
                    let sent = client.send(
                        "PUT",
                        &format!("/v1/refs/{}", uuid(&key(7_000 + (n % 64) as u32))),
                        &[("x-version", (via * 1_000_000_000 + n).to_string())],
                        &body,
                    );
                    match sent {
                        Ok(answer) if answer.status == 200 => answered.push(begun.elapsed()),
                        Ok(_) => thread::sleep(Duration::from_millis(2)),
                        Err(e) => panic!("a write through node {via}: {e}"),
                    }
                }
                answered
            })
        })
        .collect();
    thread::sleep(Duration::from_millis(500));
    let mut took = Vec::new();
    let mut windows = Vec::new();
    let mut leader = first;
    for round in 0..rounds {
        let to = [1u64, 2, 3]
            .into_iter()
            .filter(|&id| id != leader)
            .nth(round as usize % 2)
            .expect("a node");
        let from = begun.elapsed();
        let asked = Instant::now();
        let (status, body) = transfer(&group, leader, Some(to));
        let call = asked.elapsed();
        assert_eq!(status, 200, "{body}");
        took.push(call.as_secs_f64() * 1000.0);
        windows.push((from, begun.elapsed() + Duration::from_millis(300)));
        leader = to;
        thread::sleep(Duration::from_millis(600));
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let answered: Vec<Vec<Duration>> = writers
        .into_iter()
        .map(|w| w.join().expect("a writer"))
        .collect();
    let mut every: Vec<Duration> = answered.iter().flatten().copied().collect();
    every.sort();
    let gap = |times: &[Duration], (from, to): (Duration, Duration)| -> f64 {
        let inside: Vec<Duration> = std::iter::once(from)
            .chain(times.iter().copied().filter(|&t| t >= from && t <= to))
            .chain(std::iter::once(to))
            .collect();
        inside
            .windows(2)
            .map(|w| w[1].saturating_sub(w[0]).as_secs_f64() * 1000.0)
            .fold(0.0, f64::max)
    };
    let (mut all_gaps, mut client_gaps) = (Vec::new(), Vec::new());
    for window in &windows {
        all_gaps.push(gap(&every, *window));
        client_gaps.push(
            answered
                .iter()
                .map(|times| gap(times, *window))
                .fold(0.0, f64::max),
        );
    }
    let line = |name: &str, mut v: Vec<f64>| {
        v.sort_by(f64::total_cmp);
        eprintln!(
            "{name}: min {:.0}, median {:.0}, p90 {:.0}, max {:.0} ms over {} hand-offs",
            v[0],
            v[v.len() / 2],
            v[(v.len() - 1) * 9 / 10],
            v[v.len() - 1],
            v.len()
        );
    };
    eprintln!("{} writes answered in all", every.len());
    line("the route answers after", took);
    line("no write answered to any client, longest quiet", all_gaps);
    line(
        "no write answered to one client, longest quiet",
        client_gaps,
    );
}

#[test]
fn a_write_waiting_on_a_leader_that_hung_is_let_go_when_the_group_elects_another() {
    // The dial of a node that does not answer takes the connect timeout (5 s
    // here), and a follower goes on naming a leader that hung until it stands
    // for election, a second or so: the write it forwards in between is let go
    // when it does, not when the dial gives up.
    let flags = [
        "--heartbeat-ms",
        "50",
        "--election-min-ms",
        "300",
        "--election-max-ms",
        "600",
        "--peer-connect-ms",
        "5000",
        "--peer-timeout-ms",
        "5000",
        "--checkpoint-entries",
        "0",
        "--checkpoint-ms",
        "0",
    ];
    let mut group = Group::new("hung-leader", &[1, 2, 3], &flags);
    let leader = start_group(&mut group);
    let follower = [1, 2, 3]
        .into_iter()
        .find(|&id| id != leader)
        .expect("a node");
    // No write has gone through the follower: it holds no connection to the leader.
    let mut client = group.client(follower);
    group.pause(leader);
    thread::sleep(Duration::from_millis(100));
    let started = Instant::now();
    let answer = client
        .send(
            "PUT",
            &format!("/v1/refs/{}", uuid(&key(1))),
            &[("x-version", "1".to_owned())],
            &row_bytes(&[(1, 1), (2, 2)]),
        )
        .expect("an answer");
    let took = started.elapsed();
    group.resume(leader);
    assert!(
        matches!(answer.status, 200 | 503),
        "{}: {}",
        answer.status,
        String::from_utf8_lossy(&answer.body)
    );
    assert!(
        took < Duration::from_millis(3_500),
        "the write waited {took:?} on a leader that was paused: the group elects another in about a second, and the dial's limit is 5 s"
    );
    // Sent again, it goes through, and the group is whole.
    let lsn = put(&group, follower, 1, 1, &[(1, 1), (2, 2)]);
    group.applied(lsn);
}

/// The latencies of the paths a change must not slow, as one client sees them
/// on a connection it keeps: writes through the leader and through a follower
/// of a group of three, searches at a follower, and the same of a single
/// node. `GROUP_SERVER` is the binary to run (the one cargo built if it is not
/// set), so that two builds are measured by the same client, one after the other,
/// and `AB_COUNT` the requests of each kind. One line of `AB ...` for each kind:
/// microseconds at the 50th, 90th and 99th percentile and the mean.
#[test]
#[ignore = "a measurement"]
#[allow(
    clippy::too_many_lines,
    reason = "a measurement, read from top to bottom"
)]
fn write_and_search_latency() {
    let count: usize = std::env::var("AB_COUNT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1_500);
    let label = std::env::var("AB_LABEL").unwrap_or_else(|_| "this".to_owned());
    let line = |kind: &str, mut micros: Vec<f64>| {
        micros.sort_by(f64::total_cmp);
        let at = |p: usize| micros[(micros.len() - 1) * p / 100];
        let mean = micros.iter().sum::<f64>() / micros.len() as f64;
        eprintln!(
            "AB {label} {kind} p50 {:.0} p90 {:.0} p99 {:.0} mean {mean:.0}",
            at(50),
            at(90),
            at(99)
        );
    };
    let time = |client: &mut Client,
                method: &str,
                path: &dyn Fn(usize) -> String,
                headers: &dyn Fn(usize) -> Vec<(&'static str, String)>,
                body: &[u8]|
     -> Vec<f64> {
        (0..count)
            .map(|n| {
                let started = Instant::now();
                let answer = client
                    .send(method, &path(n), &headers(n), body)
                    .unwrap_or_else(|e| panic!("{method}: {e}"));
                let micros = started.elapsed().as_secs_f64() * 1e6;
                assert_eq!(
                    answer.status,
                    200,
                    "{method} {}",
                    String::from_utf8_lossy(&answer.body)
                );
                micros
            })
            .collect()
    };
    let rows = Rng(3).rows(40);
    let body = row_bytes(&rows);
    // `AB_FLAGS`: options for every node (a build's timers, to measure it with the other's).
    let extra: Vec<String> = std::env::var("AB_FLAGS")
        .map(|v| v.split_whitespace().map(str::to_owned).collect())
        .unwrap_or_default();
    let flags: Vec<&str> = extra.iter().map(String::as_str).collect();
    let mut group = Group::new("ab-group", &[1, 2, 3], &flags);
    let leader = start_group(&mut group);
    eprintln!("AB {label} the leader is node {leader}");
    let follower = [1, 2, 3]
        .into_iter()
        .find(|&id| id != leader)
        .expect("a node");
    let mut rng = Rng(11);
    let (clip, last) = fill(&group, leader, &mut rng, 0, 40);
    group.applied(last);
    let search = row_bytes(&clip);
    // A warm-up, then each kind.
    for (id, first, kind) in [
        (leader, 100_000, "group write at the leader"),
        (follower, 200_000, "group write at a follower"),
    ] {
        let mut client = group.client(id);
        let put = |n: usize| format!("/v1/refs/{}", uuid(&key(first + n as u32)));
        let version = |_: usize| vec![("x-version", "1".to_owned())];
        time(&mut client, "PUT", &put, &version, &body);
        let put = |n: usize| format!("/v1/refs/{}", uuid(&key(first + 50_000 + n as u32)));
        line(kind, time(&mut client, "PUT", &put, &version, &body));
    }
    let mut client = group.client(follower);
    let at = |_: usize| "/v1/search".to_owned();
    let no_headers = |_: usize| Vec::new();
    time(&mut client, "POST", &at, &no_headers, &search);
    line(
        "group search at a follower",
        time(&mut client, "POST", &at, &no_headers, &search),
    );
    drop(group);

    let dir = TempDir::new("ab-single");
    let mut node = Proc::spawn(&single(&dir.0)).expect("a node");
    let mut client = Client::connect(node.addr, Duration::from_secs(60)).expect("a connection");
    let version = |_: usize| vec![("x-version", "1".to_owned())];
    let mut rng = Rng(11);
    // The same references, written one by one.
    let mut clip = Vec::new();
    for n in 0..40u32 {
        let rows = if n % 5 == 0 {
            rng.rows(4_150)
        } else {
            rng.rows(24 + (n as usize % 40))
        };
        if clip.is_empty() && rows.len() == 4_150 {
            clip = rows[..600].to_vec();
        }
        let answer = client
            .send(
                "PUT",
                &format!("/v1/refs/{}", uuid(&key(n))),
                &[("x-version", "1".to_owned())],
                &row_bytes(&rows),
            )
            .expect("a write");
        assert_eq!(answer.status, 200);
    }
    for (first, kind) in [
        (100_000u32, "single write (warm-up)"),
        (150_000, "single write"),
    ] {
        let put = |n: usize| format!("/v1/refs/{}", uuid(&key(first + n as u32)));
        let micros = time(&mut client, "PUT", &put, &version, &body);
        if !kind.contains("warm-up") {
            line(kind, micros);
        }
    }
    let search = row_bytes(&clip);
    time(&mut client, "POST", &at, &no_headers, &search);
    line(
        "single search",
        time(&mut client, "POST", &at, &no_headers, &search),
    );
    node.kill();
}
