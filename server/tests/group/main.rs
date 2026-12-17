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
//! Writes go to the leader's client port; what a follower does with a write
//! (forward it) is not built yet, and a follower answers 503.

#![cfg(target_os = "linux")]

mod certs;
#[path = "../crash/client.rs"]
mod client;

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
        let mut child = Command::new(BINARY)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| format!("starting {BINARY}: {e}"))?;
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

/// The group: where each node's peer port is, the certificates, and the
/// processes that run.
struct Group {
    dir: TempDir,
    peers: BTreeMap<u64, SocketAddr>,
    files: BTreeMap<u64, certs::Files>,
    flags: Vec<String>,
    procs: BTreeMap<u64, Proc>,
}

impl Group {
    fn new(name: &str, ids: &[u64], flags: &[&str]) -> Self {
        let dir = TempDir::new(name);
        let authority = certs::Authority::new("hashtally test authority");
        let mut peers = BTreeMap::new();
        let mut files = BTreeMap::new();
        for &id in ids {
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
        for (peer, addr) in &self.peers {
            args.push("--peer".into());
            args.push(format!("{peer}={addr}"));
        }
        if bootstrap {
            args.push("--bootstrap".into());
        }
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

/// Write reference `n` at `version` through node `id`'s client port: the
/// log position of the write.
fn put(group: &Group, id: u64, n: u32, version: u64, rows: &[(u32, u32)]) -> u64 {
    let answer = group
        .client(id)
        .send(
            "PUT",
            &format!("/v1/refs/{}", uuid(&key(n))),
            &[("x-version", version.to_string())],
            &row_bytes(rows),
        )
        .unwrap_or_else(|e| panic!("a write to node {id}: {e}"));
    assert_eq!(
        answer.status,
        200,
        "a write to node {id}: {}",
        String::from_utf8_lossy(&answer.body)
    );
    let body: Value = serde_json::from_slice(&answer.body).expect("JSON");
    body["lsn"].as_u64().expect("a log position")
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

/// A follower does not take a write: it says who leads.
fn a_follower_refuses_and_names_the_leader(group: &Group, follower: u64, leader: u64) {
    let refused = group
        .client(follower)
        .send(
            "PUT",
            &format!("/v1/refs/{}", uuid(&key(0))),
            &[("x-version", "1".into())],
            &row_bytes(&[(1, 1)]),
        )
        .expect("an answer");
    let body = String::from_utf8_lossy(&refused.body);
    assert_eq!(refused.status, 503, "{body}");
    assert!(body.contains(&format!("node {leader}")), "{body}");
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
    // Short timers so that elections take a fraction of a second, a
    // checkpoint every 20 entries and a log kept 10 entries behind it, so that
    // a node that is away for a while must be sent a checkpoint.
    let mut group = Group::new(
        "three",
        &[1, 2, 3],
        &[
            "--heartbeat-ms",
            "50",
            "--election-min-ms",
            "300",
            "--election-max-ms",
            "600",
            "--checkpoint-entries",
            "20",
            "--raft-log-keep",
            "10",
            "--wal-segment-bytes",
            "262144",
        ],
    );
    let leader = start_group(&mut group);
    let follower = [1, 2, 3]
        .into_iter()
        .find(|&id| id != leader)
        .expect("a follower");
    a_follower_refuses_and_names_the_leader(&group, follower, leader);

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
    let proc = Proc::spawn(&[
        "--store".into(),
        dir.0.join("store").display().to_string(),
        "--wal".into(),
        dir.0.join("wal").display().to_string(),
        "--listen".into(),
        "127.0.0.1:0".into(),
    ])
    .expect("a node");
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
