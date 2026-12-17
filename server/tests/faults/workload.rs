//! What the clients do: writers that upsert, remove and replay writes at
//! growing, equal and old versions, retrying whatever was not answered, and
//! readers that search for what the writers wrote and look keys up. Every
//! request and what came back is a line of the history.
//!
//! **The keys and their rows.** A key is a number; its UUID and the hash its
//! rows carry come from it. The reference a key has at version `v` is
//! `v + 1` rows `(hash, t)` for `t` from 0 to `v`, so that a search for the
//! single row `(hash, 0)` finds the reference with `total_votes = v + 1`: a
//! search says which version of a key it found, not only that it found one, and
//! the digest of a key says what its rows are. A key is written at versions 1 to
//! `vmax`, then its slot gets a new key, so that references stay small and the
//! run goes on creating keys.
//!
//! **Who writes what.** A writer owns some slots and writes each of its keys in
//! turn at the next version, now and then at an old version it knows was
//! answered (which must be ignored) or again the write it last had answered
//! (also ignored). Some slots are shared: every writer takes versions of such a
//! key from one counter and sends them as it pleases, so the version rule decides
//! among writes that race. A batch is made of the writer's own keys.
//!
//! **What a client does with a refusal.** A write that is answered 503 or 504,
//! or whose connection broke or did not answer in time, may have landed or may
//! land later: it is sent again (to any node, as the API says), the same write,
//! until it is answered. Each request is a line of the history; the operations
//! carry an id that is the same across their requests.
//!
//! **Reads.** A `strong` search carries as `x-min-lsn` the highest log position
//! anything this run has been answered (a write or a read of any thread): it
//! must see every write that was answered before it began. A `session` search
//! carries the position of the last read of the thread, and a `get` waits for
//! nothing: those two are held only to the positions they report.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::SeqCst};
use std::sync::{Mutex, PoisonError, RwLock};
use std::thread;
use std::time::Duration;

use serde_json::{Value, json};

use crate::client::{Client, Response};
use crate::history::History;
use crate::rng::Rng;

/// The hash of key 0's rows; key `n` has `HASH_BASE + n`.
pub const HASH_BASE: u32 = 0x1000_0000;

/// A key as bytes: a tag the tests of this repository share and its number.
pub fn key_bytes(key: u32) -> [u8; 16] {
    let mut bytes = [0u8; 16];
    bytes[..4].copy_from_slice(&[0xfa, 0xce, 0xb0, 0x0c]);
    bytes[12..].copy_from_slice(&key.to_be_bytes());
    bytes
}

/// A key as a UUID, lower case and hyphenated.
pub fn uuid(key: u32) -> String {
    use std::fmt::Write as _;
    let mut text = String::with_capacity(36);
    for (at, byte) in key_bytes(key).iter().enumerate() {
        if matches!(at, 4 | 6 | 8 | 10) {
            text.push('-');
        }
        write!(text, "{byte:02x}").expect("a string takes text");
    }
    text
}

/// The number of a key from its UUID.
pub fn key_of(uuid: &str) -> Option<u32> {
    let hex: String = uuid.chars().filter(|c| *c != '-').collect();
    if hex.len() != 32 || !hex.starts_with("faceb00c") {
        return None;
    }
    u32::from_str_radix(&hex[24..], 16).ok()
}

/// The rows of the reference a key has at `version`.
pub fn rows(key: u32, version: u64) -> Vec<u8> {
    let hash = HASH_BASE + key;
    let mut bytes = Vec::with_capacity(8 * (usize::try_from(version).unwrap_or(0) + 1));
    for t in 0..=u32::try_from(version).expect("a version that fits") {
        bytes.extend_from_slice(&hash.to_le_bytes());
        bytes.extend_from_slice(&t.to_le_bytes());
    }
    bytes
}

/// The one row a search sends to find a key.
pub fn probe(key: u32) -> [u8; 8] {
    let mut row = [0u8; 8];
    row[..4].copy_from_slice(&(HASH_BASE + key).to_le_bytes());
    row
}

/// What an operation does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Upsert,
    Remove,
}

impl Kind {
    pub fn word(self) -> &'static str {
        match self {
            Self::Upsert => "upsert",
            Self::Remove => "remove",
        }
    }
}

/// One write operation, which keeps its id across the requests that carry it.
#[derive(Clone, Copy, Debug)]
pub struct Op {
    pub lid: u64,
    pub key: u32,
    pub kind: Kind,
    pub version: u64,
}

/// Where the nodes are, for the clients to connect to: it changes when a node
/// is replaced.
#[derive(Debug, Default)]
pub struct Nodes(RwLock<Vec<(u64, SocketAddr)>>);

impl Nodes {
    pub fn set(&self, nodes: Vec<(u64, SocketAddr)>) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = nodes;
    }

    pub fn get(&self) -> Vec<(u64, SocketAddr)> {
        self.0
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// A key everybody writes.
#[derive(Debug)]
struct Hot {
    key: u32,
    version: u64,
}

/// What the threads of a run share.
#[derive(Debug)]
pub struct Shared {
    pub history: History,
    pub nodes: Nodes,
    /// The highest log position anything has been answered at.
    pub high: AtomicU64,
    /// Keys made so far.
    pub next_key: AtomicU32,
    /// Writers and readers end when this is set; writers first finish the
    /// writes they have in hand, as long as `grace` lets them.
    pub stop: AtomicBool,
    pub vmax: u64,
    hot: Vec<Mutex<Hot>>,
    pub counters: Counters,
}

/// What happened, in numbers.
#[derive(Debug, Default)]
pub struct Counters {
    pub writes: AtomicU64,
    pub answered: AtomicU64,
    pub indeterminate: AtomicU64,
    pub errors: AtomicU64,
    pub abandoned: AtomicU64,
    pub reads: AtomicU64,
    pub reads_answered: AtomicU64,
}

impl Shared {
    pub fn new(history: History, nodes: Nodes, vmax: u64, hot_keys: usize) -> Self {
        let next_key = AtomicU32::new(0);
        let hot = (0..hot_keys)
            .map(|_| {
                Mutex::new(Hot {
                    key: next_key.fetch_add(1, SeqCst),
                    version: 0,
                })
            })
            .collect();
        Self {
            history,
            nodes,
            high: AtomicU64::new(0),
            next_key,
            stop: AtomicBool::new(false),
            vmax,
            hot,
            counters: Counters::default(),
        }
    }

    pub fn stopping(&self) -> bool {
        self.stop.load(SeqCst)
    }

    /// Note a position that something was answered at.
    pub fn saw(&self, lsn: u64) {
        self.high.fetch_max(lsn, SeqCst);
    }

    fn new_key(&self) -> u32 {
        self.next_key.fetch_add(1, SeqCst)
    }

    /// The next version of one of the shared keys, and the key.
    fn hot_op(&self, rng: &mut Rng) -> (u32, u64) {
        let slot = &self.hot[rng.below(self.hot.len() as u64) as usize];
        let mut slot = slot.lock().unwrap_or_else(PoisonError::into_inner);
        if slot.version >= self.vmax {
            slot.key = self.new_key();
            slot.version = 0;
        }
        slot.version += 1;
        (slot.key, slot.version)
    }
}

/// One connection to each node, made when it is needed and dropped when it
/// fails.
#[derive(Debug, Default)]
struct Pool(HashMap<u64, Client>);

impl Pool {
    /// Send a request to `node`; any failure is the caller's to treat as an
    /// answer that never came.
    fn send(
        &mut self,
        node: (u64, SocketAddr),
        timeout: Duration,
        method: &str,
        path: &str,
        headers: &[(&str, String)],
        body: &[u8],
    ) -> std::io::Result<Response> {
        let (id, addr) = node;
        let client = match self.0.entry(id) {
            Entry::Occupied(client) => client.into_mut(),
            Entry::Vacant(slot) => slot.insert(Client::connect_within(
                addr,
                Duration::from_millis(1200),
                timeout,
            )?),
        };
        let answer = client.send(method, path, headers, body);
        if answer.is_err() {
            self.0.remove(&id);
        }
        answer
    }
}

/// What one request came to.
#[derive(Debug)]
struct Attempt {
    http: u16,
    /// `ok` (answered), `indeterminate` (may have landed) or `error`.
    outcome: &'static str,
    answers: Vec<(String, u64)>,
    note: String,
}

/// The wire form of operations: a tag and a payload each.
fn batch_body(ops: &[Op]) -> Vec<u8> {
    let mut body = Vec::new();
    for op in ops {
        let rows = match op.kind {
            Kind::Upsert => rows(op.key, op.version),
            Kind::Remove => Vec::new(),
        };
        body.push(match op.kind {
            Kind::Upsert => 1,
            Kind::Remove => 2,
        });
        body.extend_from_slice(&key_bytes(op.key));
        body.extend_from_slice(&op.version.to_le_bytes());
        body.extend_from_slice(
            &u32::try_from(rows.len() / 8)
                .expect("rows fit")
                .to_le_bytes(),
        );
        body.extend_from_slice(&rows);
    }
    body
}

fn attempt(pool: &mut Pool, node: (u64, SocketAddr), ops: &[Op], timeout: Duration) -> Attempt {
    let answer = match ops {
        [op] if op.kind == Kind::Upsert => pool.send(
            node,
            timeout,
            "PUT",
            &format!("/v1/refs/{}", uuid(op.key)),
            &[("x-version", op.version.to_string())],
            &rows(op.key, op.version),
        ),
        [op] => pool.send(
            node,
            timeout,
            "DELETE",
            &format!("/v1/refs/{}?version={}", uuid(op.key), op.version),
            &[],
            &[],
        ),
        _ => pool.send(
            node,
            timeout,
            "POST",
            "/v1/refs:batch",
            &[],
            &batch_body(ops),
        ),
    };
    let answer = match answer {
        Ok(answer) => answer,
        Err(e) => {
            return Attempt {
                http: 0,
                outcome: "indeterminate",
                answers: Vec::new(),
                note: e.to_string(),
            };
        }
    };
    match answer.status {
        200 => match answers(&answer.body, ops.len()) {
            Some(answers) => Attempt {
                http: 200,
                outcome: "ok",
                answers,
                note: String::new(),
            },
            None => Attempt {
                http: 200,
                outcome: "error",
                answers: Vec::new(),
                note: format!(
                    "an answer that is not one: {}",
                    String::from_utf8_lossy(&answer.body)
                ),
            },
        },
        503 | 504 => Attempt {
            http: answer.status,
            outcome: "indeterminate",
            answers: Vec::new(),
            note: String::from_utf8_lossy(&answer.body).into_owned(),
        },
        status => Attempt {
            http: status,
            outcome: "error",
            answers: Vec::new(),
            note: String::from_utf8_lossy(&answer.body).into_owned(),
        },
    }
}

/// The statuses and positions of an answer to a write of `n` operations.
fn answers(body: &[u8], n: usize) -> Option<Vec<(String, u64)>> {
    let body: Value = serde_json::from_slice(body).ok()?;
    let one = |v: &Value| Some((v["status"].as_str()?.to_owned(), v["lsn"].as_u64()?));
    if n == 1 && body.get("status").is_some() {
        return Some(vec![one(&body)?]);
    }
    let results = body["results"].as_array()?;
    (results.len() == n)
        .then(|| results.iter().map(one).collect::<Option<Vec<_>>>())
        .flatten()
}

/// Write `ops` until they are answered: the lines of the history, and whether
/// they were.
fn write_until_answered(
    shared: &Shared,
    pool: &mut Pool,
    th: u64,
    rng: &mut Rng,
    ops: &[Op],
    write_timeout: Duration,
    grace: Duration,
) -> Option<Vec<(String, u64)>> {
    let c = &shared.counters;
    c.writes.fetch_add(1, SeqCst);
    let mut ended_at = None;
    for try_no in 1u32.. {
        if shared.stopping() {
            let since = *ended_at.get_or_insert_with(std::time::Instant::now);
            if since.elapsed() > grace {
                c.abandoned.fetch_add(1, SeqCst);
                return None;
            }
        }
        let nodes = shared.nodes.get();
        let node = nodes[rng.below(nodes.len() as u64) as usize];
        let inv = shared.history.now();
        let done = attempt(pool, node, ops, write_timeout);
        // Before the time of the answer: see the module's note.
        for (_, lsn) in &done.answers {
            shared.saw(*lsn);
        }
        let ret = shared.history.now();
        let lines: Vec<Value> = ops
            .iter()
            .enumerate()
            .map(|(i, op)| {
                let mut line = json!({
                    "lid": op.lid, "key": op.key, "kind": op.kind.word(), "ver": op.version,
                });
                if let Some((status, lsn)) = done.answers.get(i) {
                    line["status"] = json!(status);
                    line["lsn"] = json!(lsn);
                }
                line
            })
            .collect();
        shared.history.push(&json!({
            "e": "write", "id": shared.history.id(), "th": th, "node": node.0,
            "inv": inv, "ret": ret, "http": done.http, "outcome": done.outcome,
            "try": try_no, "ops": lines, "note": done.note,
        }));
        match done.outcome {
            "ok" => {
                c.answered.fetch_add(1, SeqCst);
                return Some(done.answers);
            }
            "indeterminate" => {
                c.indeterminate.fetch_add(1, SeqCst);
            }
            _ => {
                c.errors.fetch_add(1, SeqCst);
                if done.http != 500 || try_no >= 5 {
                    // Not something that sending again changes.
                    return None;
                }
            }
        }
        if try_no >= 400 {
            c.abandoned.fetch_add(1, SeqCst);
            return None;
        }
        thread::sleep(Duration::from_millis(rng.between(50, 300)));
    }
    None
}

/// A slot of a writer's own: its key and how far it has been written.
#[derive(Debug)]
struct Slot {
    key: u32,
    version: u64,
    /// The highest version of the key that was answered, and the last write
    /// that was.
    answered: u64,
    last: Option<(Kind, u64)>,
}

/// What a writer does until `stop`.
#[allow(clippy::too_many_arguments, reason = "a run's few knobs")]
pub fn writer(
    shared: &Shared,
    th: u64,
    seed: u64,
    own_slots: usize,
    pace: (u64, u64),
    write_timeout: Duration,
    grace: Duration,
) {
    let mut rng = Rng::stream(seed, 1000 + th);
    let mut pool = Pool::default();
    let mut slots: Vec<Slot> = (0..own_slots)
        .map(|_| Slot {
            key: shared.new_key(),
            version: 0,
            answered: 0,
            last: None,
        })
        .collect();
    while !shared.stopping() {
        let roll = rng.below(100);
        let ops: Vec<Op> = if roll < 18 {
            // A hot key, the version from the counter all writers share.
            let (key, version) = shared.hot_op(&mut rng);
            let kind = if rng.chance(12) {
                Kind::Remove
            } else {
                Kind::Upsert
            };
            vec![Op {
                lid: shared.history.id(),
                key,
                kind,
                version,
            }]
        } else if roll < 38 {
            // A batch over some of the writer's own keys.
            let n = (rng.between(2, 4) as usize).min(slots.len());
            let mut picked: Vec<usize> = Vec::new();
            while picked.len() < n {
                let at = rng.below(slots.len() as u64) as usize;
                if !picked.contains(&at) {
                    picked.push(at);
                }
            }
            picked
                .into_iter()
                .map(|at| next_op(shared, &mut rng, &mut slots[at], false))
                .collect()
        } else {
            let at = rng.below(slots.len() as u64) as usize;
            vec![next_op(shared, &mut rng, &mut slots[at], true)]
        };
        let landed =
            write_until_answered(shared, &mut pool, th, &mut rng, &ops, write_timeout, grace);
        if let Some(answers) = landed {
            for (op, (status, _)) in ops.iter().zip(&answers) {
                if let Some(slot) = slots.iter_mut().find(|s| s.key == op.key) {
                    // A write that was answered and was not ignored has its
                    // version; one that was ignored does not change what is
                    // known.
                    if status != "ignored" {
                        slot.answered = slot.answered.max(op.version);
                    }
                    slot.last = Some((op.kind, op.version));
                }
            }
        }
        if shared.stopping() {
            break;
        }
        thread::sleep(Duration::from_millis(rng.between(pace.0, pace.1)));
    }
}

/// The next operation on a slot. `stale` lets it be an old write.
fn next_op(shared: &Shared, rng: &mut Rng, slot: &mut Slot, stale: bool) -> Op {
    let lid = shared.history.id();
    if stale && slot.answered >= 2 && rng.chance(8) {
        // An old version: it must be answered ignored.
        let version = rng.between(1, slot.answered - 1);
        let kind = if rng.chance(30) {
            Kind::Remove
        } else {
            Kind::Upsert
        };
        return Op {
            lid,
            key: slot.key,
            kind,
            version,
        };
    }
    if stale
        && rng.chance(5)
        && let Some((kind, version)) = slot.last
    {
        // The write that was last answered, again.
        return Op {
            lid,
            key: slot.key,
            kind,
            version,
        };
    }
    if slot.version >= shared.vmax {
        *slot = Slot {
            key: shared.new_key(),
            version: 0,
            answered: 0,
            last: None,
        };
    }
    slot.version += 1;
    let kind = if rng.chance(14) {
        Kind::Remove
    } else {
        Kind::Upsert
    };
    Op {
        lid,
        key: slot.key,
        kind,
        version: slot.version,
    }
}

/// The three kinds of read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Strong,
    Session,
    Get,
}

impl Mode {
    pub fn word(self) -> &'static str {
        match self {
            Self::Strong => "strong",
            Self::Session => "session",
            Self::Get => "get",
        }
    }
}

/// What a search found of the keys it was sent for: each key's observation as
/// a JSON object, and the position the node had applied.
pub fn search_observation(body: &[u8], keys: &[u32]) -> Option<(u64, Vec<Value>)> {
    let body: Value = serde_json::from_slice(body).ok()?;
    let lsn = body["lsn"].as_u64()?;
    let mut found: HashMap<u32, u64> = HashMap::new();
    for candidate in body["candidates"].as_array()? {
        let key = key_of(candidate["key"].as_str()?)?;
        found.insert(key, candidate["total_votes"].as_u64()?);
    }
    let obs = keys
        .iter()
        .map(|&key| match found.get(&key) {
            Some(&votes) => json!({"key": key, "live": true, "ver": votes - 1}),
            None => json!({"key": key, "live": false}),
        })
        .collect();
    Some((lsn, obs))
}

/// One search for `keys` at `node`: the line of the history and what it saw.
/// `min` is the position it asks the node to have applied.
#[allow(clippy::too_many_arguments, reason = "what a read is")]
pub fn search(
    shared: &Shared,
    pool: &mut ReadPool,
    th: u64,
    node: (u64, SocketAddr),
    mode: &str,
    keys: &[u32],
    min: u64,
    inv: u64,
) -> Option<u64> {
    let body: Vec<u8> = keys.iter().flat_map(|&k| probe(k)).collect();
    let answer = pool.0.send(
        node,
        Duration::from_secs(4),
        "POST",
        "/v1/search",
        &[
            ("x-min-lsn", min.to_string()),
            ("x-deadline-ms", "1000".into()),
        ],
        &body,
    );
    shared.counters.reads.fetch_add(1, SeqCst);
    let (http, found) = match answer {
        Ok(answer) if answer.status == 200 => match search_observation(&answer.body, keys) {
            Some((lsn, obs)) => (200, Some((lsn, obs))),
            None => (599, None),
        },
        Ok(answer) => (answer.status, None),
        Err(_) => (0, None),
    };
    let lsn = found.as_ref().map(|(lsn, _)| *lsn);
    if let Some(lsn) = lsn {
        shared.saw(lsn);
    }
    let ret = shared.history.now();
    let mut line = json!({
        "e": "read", "id": shared.history.id(), "th": th, "node": node.0, "inv": inv, "ret": ret,
        "mode": mode, "min": min, "http": http, "lsn": lsn.unwrap_or(0),
    });
    if let Some((_, obs)) = found {
        line["obs"] = Value::Array(obs);
        shared.counters.reads_answered.fetch_add(1, SeqCst);
    }
    shared.history.push(&line);
    lsn
}

/// One `GET /v1/refs/{key}`: the line of the history. A key the node has never
/// heard of (404) is no answer to hold to a position, except when `at_rest` says
/// the position the node is at.
#[allow(clippy::too_many_arguments, reason = "what a read is")]
pub fn lookup(
    shared: &Shared,
    pool: &mut ReadPool,
    th: u64,
    node: (u64, SocketAddr),
    mode: &str,
    key: u32,
    at_rest: Option<u64>,
    inv: u64,
) -> Option<u64> {
    let answer = pool.0.send(
        node,
        Duration::from_secs(4),
        "GET",
        &format!("/v1/refs/{}", uuid(key)),
        &[],
        &[],
    );
    shared.counters.reads.fetch_add(1, SeqCst);
    let mut lsn = None;
    let mut obs = None;
    let http = match answer {
        Ok(answer) if answer.status == 200 => {
            let body: Option<Value> = serde_json::from_slice(&answer.body).ok();
            match body {
                Some(body) if body["lsn"].is_u64() && body["version"].is_u64() => {
                    lsn = body["lsn"].as_u64();
                    let live = body["live"].as_bool().unwrap_or(false);
                    // A lookup reads the key table as it is, which can be a
                    // batch ahead of the position the node says it is at.
                    let mut o =
                        json!({"key": key, "live": live, "ver": body["version"], "lookup": true});
                    if live {
                        o["rows"] = body["rows"].clone();
                    }
                    obs = Some(o);
                    200
                }
                _ => 599,
            }
        }
        Ok(answer) if answer.status == 404 && at_rest.is_some() => {
            lsn = at_rest;
            obs = Some(json!({"key": key, "live": false, "ver": 0}));
            404
        }
        Ok(answer) => answer.status,
        Err(_) => 0,
    };
    if let Some(lsn) = lsn {
        shared.saw(lsn);
    }
    let ret = shared.history.now();
    let mut line = json!({
        "e": "read", "id": shared.history.id(), "th": th, "node": node.0, "inv": inv, "ret": ret,
        "mode": mode, "min": 0, "http": http, "lsn": lsn.unwrap_or(0),
    });
    if let Some(obs) = obs {
        line["obs"] = json!([obs]);
        shared.counters.reads_answered.fetch_add(1, SeqCst);
    }
    shared.history.push(&line);
    lsn
}

/// The connections of a reader.
#[derive(Debug, Default)]
pub struct ReadPool(Pool);

/// What a reader does until `stop`.
pub fn reader(shared: &Shared, th: u64, seed: u64, pace: (u64, u64)) {
    let mut rng = Rng::stream(seed, 2000 + th);
    let mut pool = ReadPool::default();
    let mut session = 0u64;
    while !shared.stopping() {
        let nodes = shared.nodes.get();
        let node = nodes[rng.below(nodes.len() as u64) as usize];
        let known = u64::from(shared.next_key.load(SeqCst)).max(1);
        // Most reads are of the keys written most lately.
        let pick = |rng: &mut Rng| -> u32 {
            let span = if rng.chance(70) { known.min(60) } else { known };
            u32::try_from(known - 1 - rng.below(span)).expect("a key")
        };
        let mode = match rng.below(100) {
            0..45 => Mode::Strong,
            45..65 => Mode::Session,
            _ => Mode::Get,
        };
        let inv = shared.history.now();
        match mode {
            Mode::Strong | Mode::Session => {
                let n = rng.between(1, 4) as usize;
                let mut keys: Vec<u32> = Vec::new();
                while keys.len() < n {
                    let key = pick(&mut rng);
                    if !keys.contains(&key) {
                        keys.push(key);
                    }
                }
                let min = if mode == Mode::Strong {
                    shared.high.load(SeqCst)
                } else {
                    session
                };
                if let Some(lsn) = search(shared, &mut pool, th, node, mode.word(), &keys, min, inv)
                {
                    session = session.max(lsn);
                }
            }
            Mode::Get => {
                let key = pick(&mut rng);
                lookup(shared, &mut pool, th, node, "get", key, None, inv);
            }
        }
        thread::sleep(Duration::from_millis(rng.between(pace.0, pace.1)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_and_uuids_go_both_ways() {
        for key in [0u32, 1, 255, 65_536, u32::MAX] {
            let text = uuid(key);
            assert_eq!(text.len(), 36);
            assert_eq!(key_of(&text), Some(key), "{text}");
        }
        assert_eq!(uuid(1), "faceb00c-0000-0000-0000-000000000001");
        assert_eq!(key_of("00000000-0000-0000-0000-000000000001"), None);
    }

    #[test]
    fn a_version_is_its_row_count_less_one() {
        for version in [1u64, 2, 99] {
            let bytes = rows(7, version);
            assert_eq!(bytes.len() as u64, 8 * (version + 1));
            assert_eq!(&bytes[..4], &(HASH_BASE + 7).to_le_bytes());
            // The probe is the first row.
            assert_eq!(&bytes[..8], &probe(7));
        }
    }

    #[test]
    fn a_batch_body_is_tags_and_payloads_back_to_back() {
        let ops = [
            Op {
                lid: 1,
                key: 3,
                kind: Kind::Upsert,
                version: 2,
            },
            Op {
                lid: 2,
                key: 4,
                kind: Kind::Remove,
                version: 9,
            },
        ];
        let body = batch_body(&ops);
        assert_eq!(body.len(), (1 + 28 + 3 * 8) + (1 + 28));
        assert_eq!(body[0], 1);
        assert_eq!(&body[1..17], &key_bytes(3));
        assert_eq!(u64::from_le_bytes(body[17..25].try_into().unwrap()), 2);
        assert_eq!(u32::from_le_bytes(body[25..29].try_into().unwrap()), 3);
        let second = 1 + 28 + 24;
        assert_eq!(body[second], 2);
        assert_eq!(
            u32::from_le_bytes(body[second + 25..second + 29].try_into().unwrap()),
            0
        );
    }

    #[test]
    fn answers_are_read_for_one_operation_and_for_a_batch() {
        let one = br#"{"status":"added","lsn":12}"#;
        assert_eq!(answers(one, 1), Some(vec![("added".to_owned(), 12)]));
        assert_eq!(answers(one, 2), None);
        let many = br#"{"results":[{"status":"added","lsn":3},{"status":"ignored","lsn":4}]}"#;
        assert_eq!(
            answers(many, 2),
            Some(vec![("added".to_owned(), 3), ("ignored".to_owned(), 4)])
        );
        assert_eq!(answers(many, 1), None);
        assert_eq!(answers(b"{}", 1), None);
    }

    #[test]
    fn a_search_says_each_probed_keys_version_from_its_votes() {
        let body = format!(
            r#"{{"lsn": 40, "generation": 1, "version": 1, "candidates": [{{"key": "{}", "total_votes": 8}}]}}"#,
            uuid(5)
        );
        let (lsn, obs) = search_observation(body.as_bytes(), &[5, 6]).expect("an answer");
        assert_eq!(lsn, 40);
        assert_eq!(obs[0], json!({"key": 5, "live": true, "ver": 7}));
        assert_eq!(obs[1], json!({"key": 6, "live": false}));
    }
}
