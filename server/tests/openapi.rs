//! `openapi.json` held to the server.
//!
//! The document is written by hand. This test starts nodes on small
//! catalogs, sends every route the requests the document describes (every
//! status code it lists, every parameter and header at its example, its
//! bounds and past them) and compares what comes back, status, headers and
//! body, with what the document says; it also asks of every parameter name
//! the server could plausibly read whether the document lists it, and of
//! every method whether the router takes it. The routes come from
//! `hashtally_server::routes`, the list the router is built from, so a route
//! added to the server and not to the document fails here, and so does the
//! reverse.
//!
//! The checker is held to account as well: the second test makes each kind
//! of drift in a copy of the document and expects it to be caught.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, Request};
use hashtally::{CatalogStore, Key, SearchOptions};
use hashtally_server::{Config, GroupConfig, Log, Node, Role, Source, routes};
use http_body_util::BodyExt;
use serde_json::{Number, Value, json};
use tower::ServiceExt;

#[path = "group/certs.rs"]
mod certs;
#[path = "group/credentials.rs"]
mod credentials;

/// The committed document.
const DOCUMENT: &str = include_str!("../openapi.json");

/// The key of reference 0, and the example key of the document.
const LIVE_KEY: &str = "0f8fad5b-d9cb-469f-a165-70867728950e";

/// The version reference 0 is added at; reference `r` is added at this plus
/// `r`.
const VERSION: u64 = 1_000;

/// The version reference 5 is removed at.
const REMOVED_AT: u64 = VERSION + 600;

/// Headers the server reads on some route. Sent with a value it cannot use
/// to a route whose entry in the document does not list it, the answer must
/// be as without it: a header that changes the answer is one the document
/// has to list.
const HEADERS_READ: [&str; 3] = ["x-deadline-ms", "x-min-lsn", "x-version"];

/// Query parameters a search might plausibly take that the document need
/// not list, besides the options of the library: each must be refused where
/// the document does not list it.
const NAMES_TRIED: [&str; 6] = [
    "floor_base",
    "floor_density",
    "default_preset",
    "top_k",
    "limit",
    "unknown",
];

/// Response headers that carry no contract: the framing of a body.
const FRAMING: [&str; 2] = ["content-length", "date"];

/// What no request can make the server answer: a search that panics, a
/// count of rows that fails, a write the log or the store fails, and one
/// that waits past its deadline; on the membership routes the answer of a
/// node that is not the leader (the group here is one node, which is), a
/// change that a quorum does not answer, and one that fails inside the node;
/// a hand-off of leadership that the node asked for does not take, and a
/// checkpoint that is not finished in ten minutes.
/// Each answers with the shared `Error` body, which the lint below demands of
/// every error, and the document's example of the answer is held to it.
const NOT_PROVOKED: [(&str, &str, u16); 23] = [
    ("post", "/v1/admin/transfer-leader", 421),
    ("post", "/v1/admin/transfer-leader", 504),
    ("post", "/v1/admin/checkpoint", 504),
    ("post", "/v1/admin/finalize", 421),
    ("post", "/v1/admin/finalize", 500),
    ("post", "/v1/admin/finalize", 504),
    ("put", "/v1/admin/members/{id}", 421),
    ("put", "/v1/admin/members/{id}", 500),
    ("put", "/v1/admin/members/{id}", 504),
    ("delete", "/v1/admin/members/{id}", 421),
    ("delete", "/v1/admin/members/{id}", 500),
    ("delete", "/v1/admin/members/{id}", 504),
    ("post", "/v1/admin/members/{id}/promote", 421),
    ("post", "/v1/admin/members/{id}/promote", 500),
    ("post", "/v1/admin/members/{id}/promote", 504),
    ("post", "/v1/search", 500),
    ("get", "/v1/refs/{key}", 500),
    ("put", "/v1/refs/{key}", 500),
    ("put", "/v1/refs/{key}", 504),
    ("delete", "/v1/refs/{key}", 500),
    ("delete", "/v1/refs/{key}", 504),
    ("post", "/v1/refs:batch", 500),
    ("post", "/v1/refs:batch", 504),
];

const METHODS: [&str; 8] = [
    "get", "put", "post", "delete", "options", "head", "patch", "trace",
];

/// Schema keywords the checker understands. Any other is refused, so that
/// the document cannot say something nobody holds the server to.
const KEYWORDS: [&str; 19] = [
    "$ref",
    "type",
    "const",
    "enum",
    "format",
    "minimum",
    "maximum",
    "minLength",
    "maxLength",
    "required",
    "properties",
    "additionalProperties",
    "items",
    "description",
    "title",
    "example",
    "examples",
    "default",
    "contentMediaType",
];

/// A directory removed at the end of the test.
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "hashtally-server-openapi-{}-{n}",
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
fn clip(r: u32) -> Vec<u8> {
    let heard = rows(r).into_iter().map(|(h, t)| (h, t - 40));
    heard
        .chain((0..100u32).map(|i| (20_000 + i, i)))
        .flat_map(|(h, t)| h.to_le_bytes().into_iter().chain(t.to_le_bytes()))
        .collect()
}

/// The key of reference `r` but 0, which has `LIVE_KEY`.
fn key_of(r: u32) -> Key {
    if r == 0 {
        return parse_key(LIVE_KEY);
    }
    let mut key = [0x5A; 16];
    key[12..].copy_from_slice(&r.to_be_bytes());
    key
}

fn parse_key(text: &str) -> Key {
    let digits: Vec<u32> = text
        .chars()
        .filter(|&c| c != '-')
        .map(|c| c.to_digit(16).expect("a hex digit"))
        .collect();
    let mut key = [0; 16];
    for (byte, pair) in key.iter_mut().zip(digits.chunks(2)) {
        *byte = ((pair[0] << 4) | pair[1]) as u8;
    }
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

fn config(path: &std::path::Path) -> Config {
    let mut config = Config::new(Source::Dir {
        path: path.to_owned(),
        sync_from: None,
    });
    config.poll = Duration::from_secs(60);
    config.search_threads = 2;
    config.log = Log::off();
    config.tokens = Some(credentials::credentials().token_source());
    config
}

/// A token the nodes do not have.
const UNKNOWN_TOKEN: &str = "u7Gd0TZq9WmB3xLhYp2NcVfK8sRjEa41";

/// The token a request carries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Token {
    /// The first token of the role the route takes, as a caller that holds
    /// every role's token sends it (`credentials::role_for`, written apart from the
    /// server's own table); none where the route takes none.
    #[default]
    Route,
    /// No `authorization` header.
    Missing,
    /// A token no node has.
    Unknown,
    /// A header that is not `Bearer <token>`.
    Malformed,
    /// The second token of a role.
    Role(Role),
}

/// The nodes the requests go to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Which {
    /// 30 references with keys, one of them removed.
    Normal,
    /// The same, with a body limit of 4,000 bytes and a vote limit of one.
    Tight,
    /// A catalog of references without keys, served for what it is.
    Keyless,
    /// The 30 references in a store the node writes, with a write body
    /// limit of 4,000 bytes and a row limit of 400.
    Writer,
    /// The only voter of a group of its own, node 1, with an empty store.
    Group,
}

/// The id of the node of `Which::Group`.
const GROUP_NODE: u64 = 1;

/// A free port on loopback.
fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("a port")
        .local_addr()
        .expect("an address")
        .port()
}

struct Rig {
    _scratch: TempDir,
    nodes: [Node; 5],
}

impl Rig {
    async fn start() -> Self {
        let scratch = TempDir::new();
        let dir = scratch.0.join("catalog");
        let written = scratch.0.join("written");
        for dir in [&dir, &written] {
            let mut store = CatalogStore::create(dir).expect("a store");
            store.set_spill_postings(0);
            for r in 0..30 {
                let version = VERSION + u64::from(r);
                store
                    .upsert(key_of(r), version, rows(r))
                    .expect("an upsert");
            }
            assert!(store.remove_key(key_of(5), REMOVED_AT).expect("a removal"));
            store.save().expect("a save");
        }
        let keyless = scratch.0.join("keyless");
        let mut store = CatalogStore::create(&keyless).expect("a store");
        store.set_spill_postings(0);
        for r in 0..6 {
            store.add(rows(r)).expect("an addition");
        }
        store.save().expect("a save");

        let normal = Node::start(config(&dir)).await.expect("a node");
        let mut tight = config(&dir);
        tight.max_body = 4_000;
        tight.max_votes = 1;
        let tight = Node::start(tight).await.expect("a node");
        let mut keyless = config(&keyless);
        keyless.allow_keyless = true;
        let keyless = Node::start(keyless).await.expect("a node");
        let mut writer = config(&written);
        writer.source = Source::Store {
            path: written,
            wal: scratch.0.join("wal"),
        };
        writer.max_write_body = 4_000;
        writer.max_rows = 400;
        let writer = Node::start(writer).await.expect("a node");

        // A group of one voter, bootstrapped: the membership routes answer
        // for what they are, and the node leads.
        let files = certs::Authority::new("hashtally openapi authority").write(
            &scratch.0.join("certs"),
            "node",
            &["hashtally-peer"],
        );
        let peer = SocketAddr::from(([127, 0, 0, 1], free_port()));
        let (store, wal) = (scratch.0.join("group-store"), scratch.0.join("group-wal"));
        let mut grouped = config(&store);
        grouped.source = Source::Store { path: store, wal };
        let mut group = GroupConfig::new(
            GROUP_NODE,
            peer,
            BTreeMap::from([(GROUP_NODE, peer.to_string())]),
            files.ca,
            files.cert,
            files.key,
        );
        group.bootstrap = true;
        group.heartbeat = Duration::from_millis(50);
        group.election_min = Duration::from_millis(200);
        group.election_max = Duration::from_millis(400);
        grouped.group = Some(group);
        let grouped = Node::start(grouped).await.expect("a node");
        let rig = Self {
            _scratch: scratch,
            nodes: [normal, tight, keyless, writer, grouped],
        };
        // It is the leader, and its membership settled, before a request is
        // sent: a leader elected a moment ago refuses changes.
        for _ in 0..600 {
            let seen = rig.send(&members()).await;
            let body: Value = serde_json::from_slice(&seen.body).unwrap_or(Value::Null);
            if seen.status == 200 && body["settled"] == true && body["leader"] == GROUP_NODE {
                return rig;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("the group's node did not become its leader");
    }

    async fn stop(self) {
        for node in self.nodes {
            node.stop().await;
        }
    }

    async fn send(&self, call: &Call) -> Seen {
        let node = &self.nodes[call.node as usize];
        let mut request = Request::builder().method(call.method.as_str());
        request = request.uri(call.uri());
        for (name, value) in &call.headers {
            request = request.header(name, value);
        }
        let authorization = match call.token {
            Token::Route => credentials::role_for(&call.method, &call.template)
                .map(|role| format!("Bearer {}", credentials::credentials().token(role, 0))),
            Token::Missing => None,
            Token::Unknown => Some(format!("Bearer {UNKNOWN_TOKEN}")),
            Token::Malformed => Some("Basic dXNlcjpwYXNz".to_owned()),
            Token::Role(role) => Some(format!(
                "Bearer {}",
                credentials::credentials().token(role, 1)
            )),
        };
        if let Some(authorization) = authorization {
            request = request.header("authorization", authorization);
        }
        let request = request
            .body(Body::from(call.body.clone()))
            .expect("a request");
        if call.draining {
            node.set_ready(false);
        }
        let response = node.router().oneshot(request).await.expect("an answer");
        if call.draining {
            node.set_ready(true);
        }
        let (status, headers) = (response.status().as_u16(), response.headers().clone());
        let body = response
            .into_body()
            .collect()
            .await
            .expect("the body")
            .to_bytes()
            .to_vec();
        Seen {
            status,
            headers,
            body,
        }
    }
}

/// What came back.
struct Seen {
    status: u16,
    headers: HeaderMap,
    body: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    Query,
    Header,
    Path,
}

/// A request to send: the operation it is for, and what it carries.
#[derive(Clone, Debug)]
struct Call {
    node: Which,
    /// In capitals.
    method: String,
    /// The path as the document spells it, `{key}` and all.
    template: String,
    path_params: Vec<(String, String)>,
    query: Vec<(String, String)>,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    /// The node is not ready while the request is made.
    draining: bool,
    token: Token,
}

impl Call {
    fn new(method: &str, template: &str) -> Self {
        Self {
            node: Which::Normal,
            method: method.to_uppercase(),
            template: template.to_owned(),
            path_params: Vec::new(),
            query: Vec::new(),
            headers: Vec::new(),
            body: Vec::new(),
            draining: false,
            token: Token::Route,
        }
    }

    fn token(mut self, token: Token) -> Self {
        self.token = token;
        self
    }

    fn on(mut self, node: Which) -> Self {
        self.node = node;
        self
    }

    fn draining(mut self) -> Self {
        self.draining = true;
        self
    }

    fn body(mut self, body: Vec<u8>) -> Self {
        self.body = body;
        self
    }

    /// Set a parameter, replacing one of the same name.
    fn with(mut self, place: Place, name: &str, value: &str) -> Self {
        let list = match place {
            Place::Query => &mut self.query,
            Place::Header => &mut self.headers,
            Place::Path => &mut self.path_params,
        };
        list.retain(|(n, _)| n != name);
        list.push((name.to_owned(), value.to_owned()));
        self
    }

    fn without(mut self, place: Place, name: &str) -> Self {
        let list = match place {
            Place::Query => &mut self.query,
            Place::Header => &mut self.headers,
            Place::Path => &mut self.path_params,
        };
        list.retain(|(n, _)| n != name);
        self
    }

    fn uri(&self) -> String {
        let mut uri = self.template.clone();
        for (name, value) in &self.path_params {
            uri = uri.replace(&format!("{{{name}}}"), value);
        }
        for (i, (name, value)) in self.query.iter().enumerate() {
            uri.push(if i == 0 { '?' } else { '&' });
            write!(uri, "{name}={value}").expect("a string takes text");
        }
        uri
    }

    /// The operation: lowercase method, then path as the document spells it.
    fn operation(&self) -> (String, String) {
        (self.method.to_lowercase(), self.template.clone())
    }
}

/// A search for the rows of reference 0.
fn search() -> Call {
    Call::new("POST", "/v1/search")
        .with(Place::Header, "content-type", "application/octet-stream")
        .body(clip(0))
}

fn lookup(key: &str) -> Call {
    Call::new("GET", "/v1/refs/{key}").with(Place::Path, "key", key)
}

/// Rows as a body carries them: little-endian `u32` pairs.
fn row_bytes(rows: &[(u32, u32)]) -> Vec<u8> {
    rows.iter()
        .flat_map(|(h, t)| h.to_le_bytes().into_iter().chain(t.to_le_bytes()))
        .collect()
}

/// An upsert of the rows of reference 0 to the writer, at version 0: below
/// the key's, so it is ignored however often it is sent.
fn put() -> Call {
    Call::new("PUT", "/v1/refs/{key}")
        .on(Which::Writer)
        .with(Place::Path, "key", LIVE_KEY)
        .with(Place::Header, "x-version", "0")
        .with(Place::Header, "content-type", "application/octet-stream")
        .body(row_bytes(&rows(0)))
}

/// A removal of reference 0 from the writer at version 0: ignored, as
/// `put`.
fn remove_ref() -> Call {
    Call::new("DELETE", "/v1/refs/{key}")
        .on(Which::Writer)
        .with(Place::Path, "key", LIVE_KEY)
        .with(Place::Query, "version", "0")
}

/// One operation of a batch, written as the document says: a tag, the key,
/// the version, the row count and the rows.
fn operation(tag: u8, key: &Key, version: u64, rows: &[(u32, u32)]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend_from_slice(key);
    out.extend_from_slice(&version.to_le_bytes());
    out.extend_from_slice(&u32::try_from(rows.len()).expect("a count").to_le_bytes());
    out.extend(row_bytes(rows));
    out
}

/// A batch to the writer: an upsert and a removal of reference 0, both at
/// version 0 and so both ignored.
fn batch() -> Call {
    let mut body = operation(1, &key_of(0), 0, &rows(0)[..10]);
    body.extend(operation(2, &key_of(0), 0, &[]));
    Call::new("POST", "/v1/refs:batch")
        .on(Which::Writer)
        .with(Place::Header, "content-type", "application/octet-stream")
        .body(body)
}

/// The membership of the group.
fn members() -> Call {
    Call::new("GET", "/v1/admin/members").on(Which::Group)
}

/// The group's node is the only voter, node 1; node 7 is another that is
/// added to it at an address nothing listens at, so that it stays a learner
/// that never catches up.
const MEMBER: &str = "7";

/// Where node 7 is, and the body that says so.
const MEMBER_BODY: &[u8] = br#"{"addr":"127.0.0.1:9"}"#;

/// Add node 7 as a learner (or leave it as it is).
fn put_member() -> Call {
    Call::new("PUT", "/v1/admin/members/{id}")
        .on(Which::Group)
        .with(Place::Path, "id", MEMBER)
        .with(Place::Header, "content-type", "application/json")
        .body(MEMBER_BODY.to_vec())
}

/// Promote node 1, which votes: nothing changes, however often it is sent.
fn promote_member() -> Call {
    Call::new("POST", "/v1/admin/members/{id}/promote")
        .on(Which::Group)
        .with(Place::Path, "id", "1")
}

/// Hand leadership to node 1, which leads.
fn transfer_leader() -> Call {
    Call::new("POST", "/v1/admin/transfer-leader").on(Which::Group)
}

/// Checkpoint the group's node.
fn checkpoint_now() -> Call {
    Call::new("POST", "/v1/admin/checkpoint").on(Which::Group)
}

/// Finalize the group, which is node 1 alone: every member runs this release,
/// so the first request writes the entry and the ones after find it written.
fn finalize_group() -> Call {
    Call::new("POST", "/v1/admin/finalize").on(Which::Group)
}

/// Remove node 7, which is a member or is not: either way it is not one after.
fn remove_member() -> Call {
    Call::new("DELETE", "/v1/admin/members/{id}")
        .on(Which::Group)
        .with(Place::Path, "id", MEMBER)
}

/// The membership routes, on the node of a group and on one that has none.
/// Each scenario leaves the group as the next one expects it: node 1 the only
/// voter, node 7 a learner at an address nothing listens at.
#[allow(
    clippy::too_many_lines,
    reason = "a table of requests, one to a way a route answers"
)]
fn member_scenarios() -> Vec<Scenario> {
    let promote = |id: &str| promote_member().with(Place::Path, "id", id);
    let remove = |id: &str| remove_member().with(Place::Path, "id", id);
    let put_at =
        |id: &str, body: &[u8]| put_member().with(Place::Path, "id", id).body(body.to_vec());
    vec![
        scenario(
            members(),
            200,
            vec![
                ("/node", json!(1)),
                ("/leader", json!(1)),
                ("/settled", json!(true)),
                ("/members/0/id", json!(1)),
                ("/members/0/role", json!("voter")),
                ("/members/0/lag", json!(0)),
            ],
        ),
        scenario(members().draining(), 503, vec![]),
        scenario(
            Call::new("GET", "/v1/admin/members"),
            409,
            vec![("/reason", json!("no_group"))],
        ),
        // Added as a learner (the first time; after it, it is there).
        scenario(
            put_member(),
            200,
            vec![
                ("/members/1/id", json!(7)),
                ("/members/1/role", json!("learner")),
                ("/members/1/addr", json!("127.0.0.1:9")),
            ],
        ),
        scenario(put_member(), 200, vec![("/changed", json!(false))]),
        scenario(
            put_at("8", MEMBER_BODY),
            409,
            vec![("/reason", json!("address_taken"))],
        ),
        scenario(
            put_member().on(Which::Normal),
            409,
            vec![("/reason", json!("no_group"))],
        ),
        scenario(put_member().with(Place::Path, "id", "nope"), 400, vec![]),
        scenario(put_member().with(Place::Path, "id", "-1"), 400, vec![]),
        scenario(put_at(MEMBER, b"nope"), 400, vec![]),
        scenario(put_at(MEMBER, b""), 400, vec![]),
        scenario(put_at(MEMBER, b"{}"), 400, vec![]),
        scenario(put_at(MEMBER, br#"{"addr":"nowhere"}"#), 400, vec![]),
        scenario(put_at(MEMBER, br#"{"addr":"a b:7"}"#), 400, vec![]),
        scenario(put_at(MEMBER, br#"{"addr":"host:0"}"#), 400, vec![]),
        scenario(put_at(MEMBER, br#"{"addr":"host:70000"}"#), 400, vec![]),
        scenario(
            put_at(MEMBER, br#"{"addr":"127.0.0.1:9","role":"voter"}"#),
            400,
            vec![],
        ),
        scenario(put_member().body(vec![b' '; 4_097]), 413, vec![]),
        scenario(put_member().draining(), 503, vec![]),
        // Promoted: a voter already is left as it is; a learner that is not
        // there is not promoted; a node that is none is not found.
        scenario(promote("1"), 200, vec![("/changed", json!(false))]),
        scenario(
            promote(MEMBER),
            409,
            vec![
                ("/reason", json!("not_caught_up")),
                ("/max_lag", json!(1_000)),
            ],
        ),
        scenario(
            promote(MEMBER).with(Place::Query, "max_lag", "5"),
            409,
            vec![("/max_lag", json!(5))],
        ),
        scenario(promote("8"), 404, vec![("/reason", json!("not_a_member"))]),
        scenario(promote("nope"), 400, vec![]),
        scenario(promote("1").with(Place::Query, "max_lag", "x"), 400, vec![]),
        scenario(promote("1").with(Place::Query, "nope", "1"), 400, vec![]),
        scenario(
            promote("1").on(Which::Normal),
            409,
            vec![("/reason", json!("no_group"))],
        ),
        scenario(promote_member().draining(), 503, vec![]),
        // Removed: a node that is none is removed already; the last voter
        // stays.
        scenario(remove("8"), 200, vec![("/changed", json!(false))]),
        scenario(remove("1"), 409, vec![("/reason", json!("last_voter"))]),
        scenario(remove("nope"), 400, vec![]),
        scenario(
            remove("1").on(Which::Normal),
            409,
            vec![("/reason", json!("no_group"))],
        ),
        scenario(remove_member().draining(), 503, vec![]),
        // Leadership: node 1 leads, and is asked to; the learner cannot, and with
        // no other voter there is none to hand it to.
        scenario(
            transfer_leader().with(Place::Query, "to", "1"),
            200,
            vec![
                ("/changed", json!(false)),
                ("/to", json!(1)),
                ("/leader", json!(1)),
            ],
        ),
        scenario(
            transfer_leader(),
            409,
            vec![("/reason", json!("no_successor"))],
        ),
        scenario(
            transfer_leader().with(Place::Query, "to", MEMBER),
            409,
            vec![("/reason", json!("not_a_voter"))],
        ),
        scenario(
            transfer_leader().with(Place::Query, "to", "8"),
            404,
            vec![("/reason", json!("not_a_member"))],
        ),
        scenario(
            transfer_leader().with(Place::Query, "to", "nope"),
            400,
            vec![],
        ),
        scenario(
            transfer_leader().with(Place::Query, "to", "-1"),
            400,
            vec![],
        ),
        scenario(
            transfer_leader().with(Place::Query, "nope", "1"),
            400,
            vec![],
        ),
        scenario(
            transfer_leader().on(Which::Normal),
            409,
            vec![("/reason", json!("no_group"))],
        ),
        scenario(transfer_leader().draining(), 503, vec![]),
        // A checkpoint is the node's own, and a node of no group has none to
        // make on request.
        scenario(checkpoint_now(), 200, vec![("/node", json!(1))]),
        scenario(
            checkpoint_now().on(Which::Normal),
            409,
            vec![("/reason", json!("no_group"))],
        ),
        scenario(checkpoint_now().draining(), 503, vec![]),
        // A finalize is the group's, the leader's, and waits for every member to
        // say it runs this release: node 7, a learner at an address nothing
        // listens at, holds it back and is named. Without it the group of one
        // writes the entry at once and says so, and says nothing changed when it
        // is asked again; node 7 is put back as the scenarios after expect it.
        scenario(
            finalize_group(),
            409,
            vec![
                ("/reason", json!("not_all_current")),
                ("/nodes/0/node", json!(7)),
                ("/nodes/0/release", Value::Null),
            ],
        ),
        scenario(remove_member(), 200, vec![]),
        scenario(
            finalize_group(),
            200,
            vec![
                ("/changed", json!(true)),
                ("/release", json!(hashtally_server::release::RELEASE)),
                ("/node", json!(1)),
            ],
        ),
        scenario(
            finalize_group(),
            200,
            vec![
                ("/changed", json!(false)),
                ("/index", Value::Null),
                ("/release", json!(hashtally_server::release::RELEASE)),
            ],
        ),
        scenario(put_member(), 200, vec![]),
        scenario(
            finalize_group().on(Which::Normal),
            409,
            vec![("/reason", json!("no_group"))],
        ),
        scenario(finalize_group().draining(), 503, vec![]),
        // The group's own status says what it is.
        scenario(
            Call::new("GET", "/status").on(Which::Group),
            200,
            vec![
                ("/group/state", json!("leader")),
                ("/group/changing", json!(false)),
                (
                    "/release/release",
                    json!(hashtally_server::release::RELEASE),
                ),
                ("/release/finalized", json!(true)),
                ("/release/level", json!(hashtally_server::release::RELEASE)),
            ],
        ),
        scenario(
            Call::new("GET", "/status"),
            200,
            vec![
                (
                    "/release/release",
                    json!(hashtally_server::release::RELEASE),
                ),
                ("/release/oldest", json!(hashtally_server::release::OLDEST)),
                ("/release/finalized", json!(false)),
            ],
        ),
    ]
}

/// A request and the status and body fields it must answer with.
struct Scenario {
    call: Call,
    status: u16,
    /// JSON pointers into the body and the values found there.
    fields: Vec<(&'static str, Value)>,
}

fn scenario(call: Call, status: u16, fields: Vec<(&'static str, Value)>) -> Scenario {
    Scenario {
        call,
        status,
        fields,
    }
}

/// Searches that name a log position (`x-min-lsn`).
fn min_lsn_scenarios() -> Vec<Scenario> {
    vec![
        scenario(
            search().with(Place::Header, "x-min-lsn", "soon"),
            400,
            vec![],
        ),
        scenario(search().with(Place::Header, "x-min-lsn", "-1"), 400, vec![]),
        // A node without a log has no position to reach but 0.
        scenario(search().with(Place::Header, "x-min-lsn", "1"), 400, vec![]),
        scenario(
            search().with(Place::Header, "x-min-lsn", "0"),
            200,
            vec![("/candidates/0/key", json!(LIVE_KEY))],
        ),
        // A node whose log is at its start has applied 0 and not a position
        // past it: the search waits for its deadline.
        scenario(
            search()
                .on(Which::Writer)
                .with(Place::Header, "x-min-lsn", "0"),
            200,
            vec![("/candidates/0/key", json!(LIVE_KEY))],
        ),
        scenario(
            search()
                .on(Which::Writer)
                .with(Place::Header, "x-min-lsn", "1000000")
                .with(Place::Header, "x-deadline-ms", "60"),
            504,
            vec![],
        ),
    ]
}

/// One request for every way each operation answers.
fn scenarios() -> Vec<Scenario> {
    let removed = uuid(&key_of(5));
    let unknown = uuid(&key_of(99));
    let get = |template| Call::new("GET", template);
    vec![
        scenario(search(), 200, vec![("/candidates/0/key", json!(LIVE_KEY))]),
        scenario(
            search().body(Vec::new()),
            200,
            vec![("/candidates", json!([]))],
        ),
        scenario(
            search().on(Which::Keyless),
            200,
            vec![("/candidates/0/key", Value::Null)],
        ),
        scenario(search().body(vec![0; 7]), 400, vec![]),
        scenario(search().with(Place::Query, "nope", "1"), 400, vec![]),
        scenario(search().with(Place::Query, "preset", "nope"), 400, vec![]),
        scenario(
            search().with(Place::Header, "x-deadline-ms", "soon"),
            400,
            vec![],
        ),
        scenario(
            search().with(Place::Header, "x-deadline-ms", "0"),
            504,
            vec![],
        ),
        scenario(search().on(Which::Tight).body(vec![0; 4_001]), 413, vec![]),
        scenario(search().on(Which::Tight), 422, vec![]),
        scenario(search().draining(), 503, vec![]),
        scenario(
            lookup(LIVE_KEY),
            200,
            vec![
                ("/live", json!(true)),
                ("/rows", json!(300)),
                ("/version", json!(VERSION)),
            ],
        ),
        scenario(
            lookup(&removed),
            200,
            vec![
                ("/live", json!(false)),
                ("/rows", Value::Null),
                ("/version", json!(REMOVED_AT)),
            ],
        ),
        scenario(lookup("nope"), 400, vec![]),
        scenario(lookup(&unknown), 404, vec![]),
        scenario(lookup(LIVE_KEY).draining(), 503, vec![]),
        scenario(get("/v1/admin/digests"), 200, vec![]),
        scenario(get("/v1/admin/digests").on(Which::Writer), 200, vec![]),
        scenario(get("/v1/admin/digests").on(Which::Keyless), 200, vec![]),
        scenario(
            get("/v1/admin/digests").with(Place::Query, "threads", "x"),
            400,
            vec![],
        ),
        scenario(
            get("/v1/admin/digests").with(Place::Query, "threads", "0"),
            400,
            vec![],
        ),
        scenario(
            get("/v1/admin/digests").with(Place::Query, "nope", "1"),
            400,
            vec![],
        ),
        scenario(get("/v1/admin/digests").draining(), 503, vec![]),
        scenario(get("/healthz"), 200, vec![]),
        scenario(get("/readyz"), 200, vec![]),
        scenario(get("/readyz").draining(), 503, vec![]),
        scenario(get("/status"), 200, vec![("/live_references", json!(29))]),
        scenario(get("/metrics"), 200, vec![]),
    ]
    .into_iter()
    .chain(min_lsn_scenarios())
    .chain(write_scenarios())
    .chain(member_scenarios())
    .collect()
}

/// One request for every way each write answers, on the node that writes
/// and on one that does not.
fn write_scenarios() -> Vec<Scenario> {
    vec![
        scenario(put(), 200, vec![("/status", json!("ignored"))]),
        scenario(put().on(Which::Normal), 409, vec![]),
        scenario(put().with(Place::Path, "key", "nope"), 400, vec![]),
        scenario(put().without(Place::Header, "x-version"), 400, vec![]),
        scenario(put().with(Place::Header, "x-version", "-1"), 400, vec![]),
        scenario(put().body(Vec::new()), 400, vec![]),
        scenario(put().body(vec![0; 9]), 400, vec![]),
        scenario(put().body(row_bytes(&[(1, 1); 401])), 413, vec![]),
        scenario(put().body(vec![0; 4_008]), 413, vec![]),
        scenario(put().draining(), 503, vec![]),
        scenario(remove_ref(), 200, vec![("/status", json!("ignored"))]),
        scenario(remove_ref().on(Which::Normal), 409, vec![]),
        scenario(remove_ref().without(Place::Query, "version"), 400, vec![]),
        scenario(remove_ref().with(Place::Query, "version", "x"), 400, vec![]),
        scenario(remove_ref().draining(), 503, vec![]),
        scenario(
            batch(),
            200,
            vec![
                ("/results/0/status", json!("ignored")),
                ("/results/1/status", json!("ignored")),
            ],
        ),
        scenario(batch().on(Which::Normal), 409, vec![]),
        scenario(batch().body(Vec::new()), 400, vec![]),
        scenario(batch().body(vec![3; 29]), 400, vec![]),
        scenario(batch().body(operation(1, &key_of(0), 0, &[])), 400, vec![]),
        scenario(
            batch().body(operation(1, &key_of(0), 0, &[(1, 1); 401])),
            413,
            vec![],
        ),
        scenario(batch().draining(), 503, vec![]),
    ]
}

/// The call that makes an operation answer as it should, for the probes
/// that change one thing about it, and the status it answers with.
fn base(method: &str, template: &str) -> (Call, u16) {
    match (method, template) {
        ("post", "/v1/search") => (search(), 200),
        ("get", "/v1/refs/{key}") => (lookup(LIVE_KEY), 200),
        ("put", "/v1/refs/{key}") => (put(), 200),
        ("delete", "/v1/refs/{key}") => (remove_ref(), 200),
        ("post", "/v1/refs:batch") => (batch(), 200),
        ("get", "/v1/admin/members") => (members(), 200),
        ("put", "/v1/admin/members/{id}") => (put_member(), 200),
        ("delete", "/v1/admin/members/{id}") => (remove_member(), 200),
        ("post", "/v1/admin/members/{id}/promote") => (promote_member(), 200),
        ("post", "/v1/admin/transfer-leader") => {
            (transfer_leader().with(Place::Query, "to", "1"), 200)
        }
        ("post", "/v1/admin/checkpoint") => (checkpoint_now(), 200),
        ("post", "/v1/admin/finalize") => (finalize_group(), 200),
        _ => (Call::new(method, template), 200),
    }
}

/// Follow `$ref`s, which must be local.
fn resolve<'a>(doc: &'a Value, mut node: &'a Value) -> Result<&'a Value, String> {
    for _ in 0..8 {
        let Some(target) = node["$ref"].as_str() else {
            return Ok(node);
        };
        let Some(pointer) = target.strip_prefix('#') else {
            return Err(format!("{target} is not a local reference"));
        };
        node = doc
            .pointer(pointer)
            .ok_or_else(|| format!("{target} does not exist"))?;
    }
    Err("references nest too deep".into())
}

/// Every operation of the document: method, path and the operation.
fn operations(doc: &Value) -> Vec<(String, String, &Value)> {
    let mut found = Vec::new();
    for (template, item) in doc["paths"].as_object().into_iter().flatten() {
        for (method, operation) in item.as_object().into_iter().flatten() {
            if METHODS.contains(&method.as_str()) {
                found.push((method.clone(), template.clone(), operation));
            }
        }
    }
    found
}

/// A parameter an operation lists.
struct Param {
    name: String,
    place: Place,
    required: bool,
    schema: Value,
    example: Option<Value>,
}

fn params(doc: &Value, operation: &Value) -> Vec<Param> {
    let listed = operation["parameters"].as_array().into_iter().flatten();
    listed
        .filter_map(|parameter| {
            let parameter = resolve(doc, parameter).ok()?;
            let place = match parameter["in"].as_str()? {
                "query" => Place::Query,
                "header" => Place::Header,
                "path" => Place::Path,
                _ => return None,
            };
            Some(Param {
                name: parameter["name"].as_str()?.to_owned(),
                place,
                required: parameter["required"].as_bool().unwrap_or(false),
                schema: resolve(doc, &parameter["schema"]).ok()?.clone(),
                example: parameter.get("example").cloned(),
            })
        })
        .collect()
}

fn int(number: &Number) -> Option<i128> {
    number
        .as_i64()
        .map(i128::from)
        .or_else(|| number.as_u64().map(i128::from))
}

/// The text of a value as a parameter carries it.
fn text(value: &Value) -> String {
    value
        .as_str()
        .map_or_else(|| value.to_string(), str::to_owned)
}

/// A header's text as a value of the type its schema gives.
fn typed(schema: &Value, text: &str) -> Value {
    let parsed = match schema["type"].as_str() {
        Some("integer") => text
            .parse::<i64>()
            .map(Value::from)
            .or_else(|_| text.parse::<u64>().map(Value::from))
            .ok(),
        Some("number") => text.parse::<f64>().ok().map(Value::from),
        _ => None,
    };
    parsed.unwrap_or_else(|| Value::String(text.to_owned()))
}

/// Values a parameter must refuse, from its schema.
fn invalid_values(schema: &Value, place: Place) -> Vec<String> {
    let mut values = Vec::new();
    match schema["type"].as_str() {
        Some("integer") => {
            values.extend(["x".to_owned(), "1.5".to_owned()]);
            let (min, max) = (schema["minimum"].as_number(), schema["maximum"].as_number());
            values.extend(min.and_then(int).map(|m| (m - 1).to_string()));
            values.extend(max.and_then(int).map(|m| (m + 1).to_string()));
        }
        Some("string") => {
            // A path without its last segment is another path.
            if schema["minLength"].as_u64() >= Some(1) && place != Place::Path {
                values.push(String::new());
            }
            if let Some(max) = schema["maxLength"].as_u64() {
                values.push("a".repeat(max as usize + 1));
            }
            if schema["format"] == "uuid" {
                values.push("nope".to_owned());
                values.push("0f8fad5b-d9cb-469f-a165-70867728950g".to_owned());
            }
        }
        Some("boolean") => values.extend(["x".to_owned(), "1".to_owned()]),
        _ => {}
    }
    values
}

/// Values at the ends of a parameter's range, which it must take.
fn boundary_values(schema: &Value) -> Vec<String> {
    ["minimum", "maximum"]
        .iter()
        .filter_map(|bound| schema[*bound].as_number().map(Number::to_string))
        .collect()
}

/// The names of the fields of a `Debug` of a struct.
fn field_names(debug: &str) -> Vec<String> {
    let inner = debug.split_once('{').map_or("", |(_, rest)| rest);
    inner
        .trim_end_matches('}')
        .split(", ")
        .filter_map(|field| field.split_once(':'))
        .map(|(name, _)| name.trim().to_owned())
        .collect()
}

/// Whether the document is the server's, and why not.
struct Check<'a> {
    doc: &'a Value,
    errors: Vec<String>,
    /// The method, path and status of every answer the server gave.
    answered: BTreeSet<(String, String, u16)>,
}

impl<'a> Check<'a> {
    fn new(doc: &'a Value) -> Self {
        Self {
            doc,
            errors: Vec::new(),
            answered: BTreeSet::new(),
        }
    }

    fn fail(&mut self, message: impl Into<String>) {
        self.errors.push(message.into());
    }

    /// Whether `value` is what `schema` describes. A keyword the checker
    /// does not know is an error: nothing may be written that is not held.
    fn validate(&mut self, schema: &Value, value: &Value, at: &str) {
        let doc = self.doc;
        let schema = match resolve(doc, schema) {
            Ok(schema) => schema,
            Err(e) => return self.fail(format!("{at}: {e}")),
        };
        let Some(keywords) = schema.as_object() else {
            return self.fail(format!("{at}: a schema is an object"));
        };
        for (keyword, rule) in keywords {
            match keyword.as_str() {
                "description" | "title" | "example" | "examples" | "default"
                | "contentMediaType" => {}
                other if other.starts_with("x-") => {}
                "type" => {
                    let types: Vec<&str> = match rule {
                        Value::Array(list) => list.iter().filter_map(Value::as_str).collect(),
                        one => one.as_str().into_iter().collect(),
                    };
                    if !types.iter().any(|t| is_type(value, t)) {
                        self.fail(format!("{at}: {value} is not of type {rule}"));
                    }
                }
                "const" if value != rule => self.fail(format!("{at}: {value} is not {rule}")),
                "const" => {}
                "enum" => {
                    if !rule.as_array().is_some_and(|list| list.contains(value)) {
                        self.fail(format!("{at}: {value} is not one of {rule}"));
                    }
                }
                "format" => self.format(rule, value, at),
                "minimum" | "maximum" => self.bound(keyword == "maximum", rule, value, at),
                "minLength" | "maxLength" => {
                    let len = value.as_str().map(|s| s.chars().count() as u64);
                    let bound = rule.as_u64();
                    let broken = match (len, bound) {
                        (Some(len), Some(bound)) if keyword == "minLength" => len < bound,
                        (Some(len), Some(bound)) => len > bound,
                        _ => false,
                    };
                    if broken {
                        self.fail(format!("{at}: {value} breaks {keyword} {rule}"));
                    }
                }
                "required" => {
                    let names = rule
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str);
                    if let Some(object) = value.as_object() {
                        for name in names {
                            if !object.contains_key(name) {
                                self.fail(format!("{at}: the field {name} is missing"));
                            }
                        }
                    }
                }
                "properties" => {
                    for (name, member) in value.as_object().into_iter().flatten() {
                        if let Some(schema) = rule.get(name) {
                            self.validate(schema, member, &format!("{at}.{name}"));
                        }
                    }
                }
                "additionalProperties" if *rule == Value::Bool(false) => {
                    for name in value.as_object().into_iter().flat_map(|o| o.keys()) {
                        if schema["properties"].get(name).is_none() {
                            self.fail(format!("{at}: the field {name} is not in the document"));
                        }
                    }
                }
                "items" => {
                    for (i, member) in value.as_array().into_iter().flatten().enumerate() {
                        self.validate(rule, member, &format!("{at}[{i}]"));
                    }
                }
                other => self.fail(format!("{at}: the checker does not know {other}")),
            }
        }
    }

    fn format(&mut self, format: &Value, value: &Value, at: &str) {
        let ok = match (format.as_str(), value) {
            (Some("uuid"), Value::String(text)) => {
                let groups: Vec<&str> = text.split('-').collect();
                let lengths: Vec<usize> = groups.iter().map(|g| g.len()).collect();
                lengths == [8, 4, 4, 4, 12]
                    && text
                        .chars()
                        .all(|c| c == '-' || c.is_ascii_digit() || ('a'..='f').contains(&c))
            }
            (Some("int64"), Value::Number(n)) => n.as_i64().is_some(),
            // The decimal digits of a u64, with no sign and no leading zero.
            (Some("uint64"), Value::String(text)) => {
                text.parse::<u64>().is_ok_and(|n| n.to_string() == *text)
            }
            (Some("double"), Value::Number(_))
            | (Some("uuid" | "int64" | "double" | "uint64"), _) => true,
            _ => {
                self.fail(format!(
                    "{at}: the checker does not know the format {format}"
                ));
                true
            }
        };
        if !ok {
            self.fail(format!("{at}: {value} is not a {format}"));
        }
    }

    fn bound(&mut self, upper: bool, rule: &Value, value: &Value, at: &str) {
        let (Some(value), Some(rule)) = (value.as_number(), rule.as_number()) else {
            return;
        };
        let order = match (int(value), int(rule)) {
            (Some(v), Some(r)) => v.cmp(&r),
            _ => value
                .as_f64()
                .unwrap_or(0.0)
                .total_cmp(&rule.as_f64().unwrap_or(0.0)),
        };
        if (upper && order.is_gt()) || (!upper && order.is_lt()) {
            let which = if upper { "maximum" } else { "minimum" };
            self.fail(format!("{at}: {value} is past the {which} {rule}"));
        }
    }

    /// Send a request and compare the answer with the document.
    async fn send(&mut self, rig: &Rig, call: &Call) -> Seen {
        let seen = rig.send(call).await;
        self.conform(call, &seen);
        seen
    }

    /// Whether an answer is one the document lists for the operation: its
    /// status, content type, headers and body.
    fn conform(&mut self, call: &Call, seen: &Seen) {
        let doc = self.doc;
        let (method, template) = call.operation();
        let who = format!("{method} {template}");
        let operation = &doc["paths"][template.as_str()][method.as_str()];
        let status = seen.status;
        let response = &operation["responses"][status.to_string()];
        if response.is_null() {
            return self.fail(format!(
                "{who} answered {status}, which the document does not list"
            ));
        }
        self.answered.insert((method, template, status));
        let response = match resolve(doc, response) {
            Ok(response) => response,
            Err(e) => return self.fail(format!("{who} {status}: {e}")),
        };
        self.conform_headers(&who, response, seen);
        self.conform_body(&who, response, seen);
    }

    fn conform_headers(&mut self, who: &str, response: &Value, seen: &Seen) {
        let doc = self.doc;
        let listed = response["headers"].as_object();
        for (name, header) in listed.into_iter().flatten() {
            let Ok(header) = resolve(doc, header) else {
                self.fail(format!("{who}: the header {name} does not resolve"));
                continue;
            };
            match seen.headers.get(name.to_lowercase()) {
                None if header["required"].as_bool() == Some(true) => {
                    self.fail(format!(
                        "{who} {}: no {name} header, which the document requires",
                        seen.status
                    ));
                }
                None => {}
                Some(value) => {
                    let value = typed(&header["schema"], value.to_str().unwrap_or("?"));
                    self.validate(&header["schema"], &value, &format!("{who} header {name}"));
                }
            }
        }
        for name in seen.headers.keys() {
            let name = name.as_str();
            let known = listed.is_some_and(|l| l.keys().any(|k| k.eq_ignore_ascii_case(name)));
            if !known && name != "content-type" && !FRAMING.contains(&name) {
                self.fail(format!(
                    "{who} {}: the header {name} is not in the document",
                    seen.status
                ));
            }
        }
    }

    fn conform_body(&mut self, who: &str, response: &Value, seen: &Seen) {
        let status = seen.status;
        let content = response["content"].as_object();
        let kind = seen
            .headers
            .get("content-type")
            .and_then(|v| v.to_str().ok());
        let media = kind.and_then(|k| content.and_then(|c| c.get(k)));
        match (kind, content, media) {
            (None, None, _) if seen.body.is_empty() => {}
            (_, None, _) => {
                self.fail(format!(
                    "{who} {status}: the answer has a body, which the document does not describe"
                ));
            }
            (None, Some(_), _) => self.fail(format!("{who} {status}: no content-type")),
            (Some(kind), Some(_), None) => {
                self.fail(format!(
                    "{who} {status}: the content type {kind:?} is not in the document"
                ));
            }
            // A line of JSON each, the schema describing one line.
            (Some("application/x-ndjson"), Some(_), Some(media)) => {
                let at = format!("{who} {status} body");
                let text = String::from_utf8_lossy(&seen.body);
                if !text.is_empty() && !text.ends_with('\n') {
                    self.fail(format!("{at}: the last line does not end in a newline"));
                }
                for (i, line) in text.lines().enumerate() {
                    match serde_json::from_str::<Value>(line) {
                        Ok(value) => {
                            self.validate(&media["schema"], &value, &format!("{at} line {i}"));
                        }
                        Err(e) => self.fail(format!("{at} line {i}: not JSON: {e}")),
                    }
                }
            }
            (Some(kind), Some(_), Some(media)) => {
                let at = format!("{who} {status} body");
                let value = if kind == "application/json" {
                    match serde_json::from_slice(&seen.body) {
                        Ok(value) => value,
                        Err(e) => return self.fail(format!("{at}: not JSON: {e}")),
                    }
                } else {
                    Value::String(String::from_utf8_lossy(&seen.body).into_owned())
                };
                self.validate(&media["schema"], &value, &at);
            }
        }
    }
}

fn is_type(value: &Value, kind: &str) -> bool {
    match kind {
        "string" => value.is_string(),
        "integer" => value.as_number().is_some_and(|n| int(n).is_some()),
        "number" => value.is_number(),
        "boolean" => value.is_boolean(),
        "object" => value.is_object(),
        "array" => value.is_array(),
        "null" => value.is_null(),
        _ => false,
    }
}

/// Every `$ref` in `value`.
fn references(value: &Value, found: &mut Vec<String>) {
    match value {
        Value::Object(members) => {
            for (key, member) in members {
                match (key.as_str(), member.as_str()) {
                    ("$ref", Some(target)) => found.push(target.to_owned()),
                    _ => references(member, found),
                }
            }
        }
        Value::Array(members) => members.iter().for_each(|m| references(m, found)),
        _ => {}
    }
}

/// The schemas of the document: those of `components` and every one under a
/// `schema` key. Members of a schema are not roots.
fn schema_roots<'a>(value: &'a Value, at: &str, found: &mut Vec<(String, &'a Value)>) {
    match value {
        Value::Object(members) => {
            for (key, member) in members {
                let here = format!("{at}/{key}");
                if key == "schema" || at == "/components/schemas" {
                    found.push((here, member));
                } else {
                    schema_roots(member, &here, found);
                }
            }
        }
        Value::Array(members) => {
            for (i, member) in members.iter().enumerate() {
                schema_roots(member, &format!("{at}/{i}"), found);
            }
        }
        _ => {}
    }
}

/// Every object that has a `schema` and an `example` beside it: a
/// parameter or a media type.
fn examples<'a>(value: &'a Value, at: &str, found: &mut Vec<(String, &'a Value, &'a Value)>) {
    match value {
        Value::Object(members) => {
            if let (Some(schema), Some(example)) = (members.get("schema"), members.get("example")) {
                found.push((at.to_owned(), schema, example));
            }
            for (key, member) in members {
                examples(member, &format!("{at}/{key}"), found);
            }
        }
        Value::Array(members) => {
            for (i, member) in members.iter().enumerate() {
                examples(member, &format!("{at}/{i}"), found);
            }
        }
        _ => {}
    }
}

/// The names in braces in a path.
fn placeholders(template: &str) -> Vec<&str> {
    template
        .split('{')
        .skip(1)
        .filter_map(|rest| rest.split_once('}').map(|(name, _)| name))
        .collect()
}

/// An example of path parameter `name` of `template` from the document.
fn path_example(doc: &Value, template: &str, name: &str) -> String {
    let operations = operations(doc);
    operations
        .iter()
        .filter(|(_, t, _)| t == template)
        .flat_map(|(_, _, operation)| params(doc, operation))
        .find(|p| p.place == Place::Path && p.name == name)
        .and_then(|p| p.example)
        .map_or_else(|| "x".to_owned(), |example| text(&example))
}

impl Check<'_> {
    /// What the document must be on its own, with no server: valid for what
    /// the checker reads, closed, and consistent with itself.
    fn lint(&mut self) {
        let doc = self.doc;
        if !doc["openapi"]
            .as_str()
            .is_some_and(|v| v.starts_with("3.1."))
        {
            self.fail("openapi: the document is OpenAPI 3.1");
        }
        if doc["info"]["version"] != env!("CARGO_PKG_VERSION") {
            let version = &doc["info"]["version"];
            self.fail(format!(
                "info.version is {version}, the version of the server is {:?}",
                env!("CARGO_PKG_VERSION")
            ));
        }
        let mut targets = Vec::new();
        references(doc, &mut targets);
        for target in targets {
            if !target.starts_with("#/") || doc.pointer(&target[1..]).is_none() {
                self.fail(format!("{target} does not exist"));
            }
        }
        let mut roots = Vec::new();
        schema_roots(doc, "", &mut roots);
        for (at, schema) in roots {
            self.lint_schema(schema, &at);
        }
        let mut shown = Vec::new();
        examples(doc, "", &mut shown);
        for (at, schema, example) in shown {
            self.validate(schema, example, &format!("{at}/example"));
        }
        self.lint_security_schemes();
        let mut ids = BTreeSet::new();
        for (template, item) in doc["paths"].as_object().into_iter().flatten() {
            for key in item.as_object().into_iter().flat_map(|o| o.keys()) {
                if !METHODS.contains(&key.as_str()) {
                    self.fail(format!("{template}: {key} is not a method"));
                }
            }
        }
        for (method, template, operation) in operations(doc) {
            self.lint_operation(&method, &template, operation, &mut ids);
        }
    }

    /// A bearer scheme for each role, and no other.
    fn lint_security_schemes(&mut self) {
        let schemes = self.doc["components"]["securitySchemes"].as_object();
        let names: BTreeSet<&str> = schemes
            .into_iter()
            .flat_map(|schemes| schemes.keys().map(String::as_str))
            .collect();
        let roles: BTreeSet<&str> = Role::ALL.iter().map(|role| role.name()).collect();
        if names != roles {
            self.fail(format!(
                "securitySchemes are the four roles {roles:?}, not {names:?}"
            ));
        }
        for role in roles {
            let scheme = &self.doc["components"]["securitySchemes"][role];
            if scheme["type"] != "http" || scheme["scheme"] != "bearer" {
                self.fail(format!("securitySchemes.{role} is an http bearer scheme"));
            }
        }
    }

    /// An operation names the role of its token, or has `security: []`, and
    /// lists 401 and 403 exactly when it takes one.
    fn lint_security(&mut self, who: &str, operation: &Value) {
        let Some(requirements) = operation["security"].as_array() else {
            return self.fail(format!(
                "{who}: security names the role of the token, [] for a route that takes none"
            ));
        };
        let mut roles = Vec::new();
        for requirement in requirements {
            let named: Vec<(&String, &Value)> = requirement
                .as_object()
                .into_iter()
                .flat_map(|object| object.iter())
                .collect();
            match named.as_slice() {
                [(name, scopes)]
                    if Role::from_name(name).is_some()
                        && scopes.as_array().is_some_and(Vec::is_empty) =>
                {
                    roles.push(name.as_str());
                }
                _ => self.fail(format!(
                    "{who}: a security requirement is one role's scheme, with no scopes"
                )),
            }
        }
        if roles.len() > 1 {
            self.fail(format!("{who}: an operation takes one role's token"));
        }
        for code in ["401", "403"] {
            if operation["responses"][code].is_null() != roles.is_empty() {
                self.fail(format!(
                    "{who}: {code} is listed when the operation takes a token, and only then"
                ));
            }
        }
    }

    fn lint_schema(&mut self, schema: &Value, at: &str) {
        let Some(keywords) = schema.as_object() else {
            return self.fail(format!("{at}: a schema is an object"));
        };
        if keywords.contains_key("$ref") {
            return;
        }
        for keyword in keywords.keys() {
            if !KEYWORDS.contains(&keyword.as_str()) && !keyword.starts_with("x-") {
                self.fail(format!("{at}: the checker does not know {keyword}"));
            }
        }
        let object = keywords.contains_key("properties")
            || keywords.get("type").is_some_and(|kind| {
                kind == "object"
                    || kind
                        .as_array()
                        .is_some_and(|l| l.iter().any(|k| k == "object"))
            });
        if object && keywords.get("additionalProperties") != Some(&Value::Bool(false)) {
            self.fail(format!("{at}: an object says additionalProperties: false"));
        }
        for (name, member) in keywords
            .get("properties")
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
        {
            self.lint_schema(member, &format!("{at}/properties/{name}"));
        }
        if let Some(items) = keywords.get("items") {
            self.lint_schema(items, &format!("{at}/items"));
        }
    }

    fn lint_operation(
        &mut self,
        method: &str,
        template: &str,
        operation: &Value,
        ids: &mut BTreeSet<String>,
    ) {
        let doc = self.doc;
        let who = format!("{method} {template}");
        match operation["operationId"].as_str() {
            Some(id) if ids.insert(id.to_owned()) => {}
            _ => self.fail(format!("{who}: an operationId, one to an operation")),
        }
        self.lint_security(&who, operation);
        let listed = params(doc, operation);
        let raw = operation["parameters"].as_array().map_or(0, Vec::len);
        if listed.len() != raw {
            self.fail(format!("{who}: a parameter the checker cannot read"));
        }
        for p in &listed {
            if p.example.is_none() {
                self.fail(format!("{who}: the parameter {} has no example", p.name));
            }
            if p.place == Place::Path && !p.required {
                self.fail(format!("{who}: the path parameter {} is required", p.name));
            }
        }
        let in_path: BTreeSet<&str> = listed
            .iter()
            .filter(|p| p.place == Place::Path)
            .map(|p| p.name.as_str())
            .collect();
        if in_path != placeholders(template).into_iter().collect() {
            self.fail(format!(
                "{who}: the path parameters are not the braces of the path"
            ));
        }
        let responses = operation["responses"].as_object();
        if responses.is_none_or(serde_json::Map::is_empty) {
            self.fail(format!("{who}: no responses"));
        }
        for (status, response) in responses.into_iter().flatten() {
            let code = status.parse::<u16>().unwrap_or(0);
            if !(100..600).contains(&code) {
                self.fail(format!("{who}: {status} is not a status code"));
            }
            let Ok(response) = resolve(doc, response) else {
                continue;
            };
            let schema = &response["content"]["application/json"]["schema"]["$ref"];
            if template.starts_with("/v1/") && code >= 400 && schema != "#/components/schemas/Error"
            {
                self.fail(format!(
                    "{who} {status}: an error answers with the Error body"
                ));
            }
        }
    }

    /// The router takes the methods `routes()` says and no others, and every
    /// route is in the document and every operation of it a route.
    async fn probe_routes(&mut self, rig: &Rig) {
        let doc = self.doc;
        let served: BTreeSet<(String, String)> = routes()
            .map(|(method, path)| (method.to_lowercase(), path.to_owned()))
            .collect();
        let listed: BTreeSet<(String, String)> = operations(doc)
            .into_iter()
            .map(|(method, template, _)| (method, template))
            .collect();
        for (method, path) in served.difference(&listed) {
            self.fail(format!("{method} {path} is served but not in the document"));
        }
        for (method, path) in listed.difference(&served) {
            self.fail(format!("{method} {path} is in the document but not served"));
        }
        let templates: BTreeSet<&String> = served.iter().map(|(_, path)| path).collect();
        for template in templates {
            for method in ["GET", "POST", "PUT", "PATCH", "DELETE"] {
                let mut call = Call::new(method, template);
                for name in placeholders(template) {
                    call = call.with(Place::Path, name, &path_example(doc, template, name));
                }
                let takes = served.contains(&(method.to_lowercase(), template.clone()));
                let seen = rig.send(&call).await;
                let who = format!("{method} {template}");
                if takes && (seen.status == 405 || is_no_such_path(&seen)) {
                    self.fail(format!("{who} is a route, and the router does not take it"));
                } else if !takes && seen.status != 405 {
                    let status = seen.status;
                    self.fail(format!(
                        "{who} is not a route, and answers {status}, not 405"
                    ));
                } else if !takes {
                    self.error_body(&who, &seen);
                }
            }
        }
        for (method, uri) in [
            ("GET", "/v1/nothing"),
            ("POST", "/search"),
            ("GET", "/"),
            ("GET", "/v1/refs"),
        ] {
            let seen = rig.send(&Call::new(method, uri)).await;
            let who = format!("{method} {uri}");
            if !is_no_such_path(&seen) {
                self.fail(format!("{who} is not a path, and answers {}", seen.status));
            }
            self.error_body(&who, &seen);
        }
    }

    /// Who may call what, as the document says and the server does: to each
    /// operation, with no token, a token that is not one, a header that is
    /// not a bearer token, and each role's token. An operation that takes a
    /// role's token refuses (401) the first three and (403) the tokens of
    /// the other roles, and takes its own; one that takes none is not
    /// refused for any of them.
    async fn probe_security(&mut self, rig: &Rig) {
        let doc = self.doc;
        for (method, template, operation) in operations(doc) {
            let who = format!("{method} {template}");
            let declared: Vec<Role> = operation["security"]
                .as_array()
                .into_iter()
                .flatten()
                .flat_map(|requirement| requirement.as_object().into_iter().flat_map(|o| o.keys()))
                .filter_map(|name| Role::from_name(name))
                .collect();
            let (call, _) = base(&method, &template);
            let mut tries = vec![Token::Missing, Token::Unknown, Token::Malformed];
            tries.extend(Role::ALL.map(Token::Role));
            tries.push(Token::Route);
            for token in tries {
                let seen = self.send(rig, &call.clone().token(token)).await;
                let wanted = match token {
                    _ if declared.is_empty() => None,
                    Token::Missing | Token::Unknown | Token::Malformed => Some(401),
                    Token::Role(role) if !declared.contains(&role) => Some(403),
                    Token::Role(_) | Token::Route => None,
                };
                let refused = matches!(seen.status, 401 | 403);
                match wanted {
                    Some(status) if seen.status != status => self.fail(format!(
                        "{who} with {token:?}: the document says {declared:?} and the server answers {}, not {status}",
                        seen.status
                    )),
                    None if refused => self.fail(format!(
                        "{who} with {token:?}: the document says {declared:?} and the server refuses it with {}",
                        seen.status
                    )),
                    _ => {}
                }
            }
        }
    }

    /// An answer that is an error body: JSON that fits `Error`.
    fn error_body(&mut self, who: &str, seen: &Seen) {
        let kind = seen
            .headers
            .get("content-type")
            .and_then(|v| v.to_str().ok());
        if kind != Some("application/json") {
            self.fail(format!("{who}: an error is application/json, not {kind:?}"));
        }
        match serde_json::from_slice::<Value>(&seen.body) {
            Ok(body) => {
                let error = json!({"$ref": "#/components/schemas/Error"});
                self.validate(&error, &body, &format!("{who} error"));
            }
            Err(e) => self.fail(format!("{who}: an error body is JSON: {e}")),
        }
    }

    /// Every request of `scenarios()`: the answer it should get, in the
    /// shape the document gives.
    async fn run_scenarios(&mut self, rig: &Rig) {
        for Scenario {
            call,
            status,
            fields,
        } in scenarios()
        {
            let seen = self.send(rig, &call).await;
            let who = format!("{} {}", call.method, call.uri());
            if seen.status != status {
                self.fail(format!("{who} answered {}, not {status}", seen.status));
            }
            let body = serde_json::from_slice::<Value>(&seen.body).unwrap_or(Value::Null);
            for (pointer, want) in fields {
                if body.pointer(pointer) != Some(&want) {
                    let found = body.pointer(pointer);
                    self.fail(format!("{who}: {pointer} is {found:?}, not {want}"));
                }
            }
        }
    }

    /// Each parameter, header and body the document lists: taken at its
    /// example and the ends of its range, refused outside it; and each name
    /// the server might read that the document does not list.
    async fn probe_parameters(&mut self, rig: &Rig) {
        let doc = self.doc;
        for (method, template, operation) in operations(doc) {
            let who = format!("{method} {template}");
            let (call, status) = base(&method, &template);
            let listed = params(doc, operation);
            for p in &listed {
                let name = &p.name;
                let mut tries = Vec::new();
                if let Some(example) = &p.example {
                    tries.push((text(example), Some(status)));
                }
                tries.extend(boundary_values(&p.schema).into_iter().map(|v| (v, None)));
                for (value, want) in tries {
                    let seen = self
                        .send(rig, &call.clone().with(p.place, name, &value))
                        .await;
                    let answer = seen.status;
                    if want.is_some_and(|w| w != answer) || seen.status == 400 {
                        self.fail(format!(
                            "{who}: {name}={value} is in its range and answers {answer}"
                        ));
                    }
                }
                for value in invalid_values(&p.schema, p.place) {
                    let seen = self
                        .send(rig, &call.clone().with(p.place, name, &value))
                        .await;
                    if seen.status != 400 {
                        let answer = seen.status;
                        self.fail(format!("{who}: {name}={value} is out of its range and answers {answer}, not 400"));
                    }
                }
                if p.required && p.place != Place::Path {
                    let seen = self.send(rig, &call.clone().without(p.place, name)).await;
                    if seen.status != 400 {
                        self.fail(format!(
                            "{who}: {name} is required and its absence answers {}",
                            seen.status
                        ));
                    }
                }
            }
            if listed.iter().any(|p| p.place == Place::Query) {
                let mut names = field_names(&format!("{:?}", SearchOptions::default()));
                names.extend(NAMES_TRIED.map(str::to_owned));
                for name in names {
                    if listed
                        .iter()
                        .any(|p| p.place == Place::Query && p.name == name)
                    {
                        continue;
                    }
                    let seen = self
                        .send(rig, &call.clone().with(Place::Query, &name, "1"))
                        .await;
                    if seen.status != 400 {
                        self.fail(format!(
                            "{who}: the parameter {name} is not in the document and is not refused"
                        ));
                    }
                }
            }
            for name in HEADERS_READ {
                if listed
                    .iter()
                    .any(|p| p.place == Place::Header && p.name.eq_ignore_ascii_case(name))
                {
                    continue;
                }
                let seen = self
                    .send(rig, &call.clone().with(Place::Header, name, "!"))
                    .await;
                if seen.status != status {
                    self.fail(format!(
                        "{who}: the header {name} is read and not in the document"
                    ));
                }
            }
            if !operation["requestBody"].is_null() {
                self.probe_body(rig, &who, &call, operation).await;
            }
        }
    }

    /// The rows of a body: whole rows of the size the document gives are
    /// taken, other lengths refused, and an empty body is as the document
    /// says.
    async fn probe_body(&mut self, rig: &Rig, who: &str, call: &Call, operation: &Value) {
        let Ok(body) = resolve(self.doc, &operation["requestBody"]) else {
            return self.fail(format!("{who}: the request body does not resolve"));
        };
        if body["content"]["application/json"].is_object() {
            return self.probe_json_body(rig, who, call, body).await;
        }
        let media = &body["content"]["application/octet-stream"];
        if !media["schema"]["x-head-bytes"].is_null() {
            return self
                .probe_operations(rig, who, call, &media["schema"])
                .await;
        }
        let Some(row) = media["schema"]["x-row-bytes"].as_u64().filter(|&r| r > 0) else {
            return self.fail(format!(
                "{who}: the request body is application/octet-stream with x-row-bytes"
            ));
        };
        let row = row as usize;
        let mut refused = vec![row - 1, row + 1, 2 * row - 1];
        if row.is_multiple_of(2) {
            refused.push(row / 2);
        }
        for len in [row, 2 * row, 3 * row, 0] {
            let seen = self.send(rig, &call.clone().body(vec![0; len])).await;
            let required = body["required"].as_bool().unwrap_or(false);
            if len == 0 && (seen.status == 400) != required {
                self.fail(format!(
                    "{who}: an empty body answers {}, and the document says required: {required}",
                    seen.status
                ));
            } else if len > 0 && seen.status == 400 {
                self.fail(format!(
                    "{who}: a body of {len} bytes, whole rows of {row}, is refused"
                ));
            }
        }
        for len in refused {
            let seen = self.send(rig, &call.clone().body(vec![0; len])).await;
            if seen.status != 400 {
                self.fail(format!(
                    "{who}: a body of {len} bytes is not whole rows of {row} bytes, and answers {}",
                    seen.status
                ));
            }
        }
    }

    /// A JSON body: the document's example is taken, and so is the example
    /// with only the members the schema requires; the example with a member
    /// the schema does not list, with any required member missing, a body
    /// that is not JSON, one that is not an object and, where the body is
    /// required, an empty one are refused.
    async fn probe_json_body(&mut self, rig: &Rig, who: &str, call: &Call, body: &Value) {
        let media = &body["content"]["application/json"];
        let schema = match resolve(self.doc, &media["schema"]) {
            Ok(schema) => schema.clone(),
            Err(e) => return self.fail(format!("{who}: {e}")),
        };
        let Some(example) = media["example"].as_object() else {
            return self.fail(format!("{who}: a JSON request body has an example object"));
        };
        let json = |members: &serde_json::Map<String, Value>| {
            serde_json::to_vec(members).expect("an object is JSON")
        };
        let required: Vec<&str> = schema["required"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        let mut taken = vec![(json(example), "the example".to_owned())];
        let mut only = example.clone();
        only.retain(|name, _| required.contains(&name.as_str()));
        taken.push((
            json(&only),
            "the example with only its required members".to_owned(),
        ));
        for (bytes, what) in taken {
            let seen = self.send(rig, &call.clone().body(bytes)).await;
            if seen.status == 400 {
                self.fail(format!("{who}: {what} is refused"));
            }
        }
        let mut refused = vec![
            (b"nope".to_vec(), "a body that is not JSON".to_owned()),
            (b"[]".to_vec(), "an array".to_owned()),
        ];
        if body["required"].as_bool().unwrap_or(false) {
            refused.push((Vec::new(), "an empty body".to_owned()));
        }
        if schema["additionalProperties"] == Value::Bool(false) {
            let mut more = example.clone();
            more.insert("unlisted".to_owned(), json!(1));
            refused.push((
                json(&more),
                "a member the document does not list".to_owned(),
            ));
        }
        for name in required {
            let mut less = example.clone();
            less.remove(name);
            refused.push((json(&less), format!("the example without {name}")));
        }
        for (bytes, what) in refused {
            let seen = self.send(rig, &call.clone().body(bytes)).await;
            if seen.status != 400 {
                let answer = seen.status;
                self.fail(format!("{who}: {what} answers {answer}, not 400"));
            }
        }
    }

    /// The operations of a batch body: a removal written by the head the
    /// document gives is taken, alone and twice over; one cut short, or a
    /// byte longer, is refused, and so are an unknown tag and an empty body.
    async fn probe_operations(&mut self, rig: &Rig, who: &str, call: &Call, schema: &Value) {
        let number = |name: &str| schema[name].as_u64().and_then(|n| usize::try_from(n).ok());
        let (Some(head), Some(remove), Some(upsert)) = (
            number("x-head-bytes"),
            number("x-remove-tag").and_then(|t| u8::try_from(t).ok()),
            number("x-upsert-tag").and_then(|t| u8::try_from(t).ok()),
        ) else {
            return self.fail(format!(
                "{who}: a batch body names its head bytes and its upsert and removal tags"
            ));
        };
        // The document's head: the tag, the key, the version, and the row
        // count last, as the request body's description gives them.
        let removal = |tag: u8| {
            let mut op = operation(tag, &key_of(0), 0, &[]);
            op.resize(head, 0);
            op
        };
        let one = removal(remove);
        let two = [one.clone(), one.clone()].concat();
        for (body, what) in [
            (one.clone(), "a batch of one removal"),
            (two, "a batch of two removals"),
        ] {
            let seen = self.send(rig, &call.clone().body(body)).await;
            if seen.status != 200 {
                self.fail(format!("{who}: {what} answers {}", seen.status));
            }
        }
        let unknown = (0..=u8::MAX)
            .find(|t| ![remove, upsert].contains(t))
            .expect("a free tag");
        let refused = [
            (one[..head - 1].to_vec(), "a removal cut short"),
            ([one.as_slice(), &[0]].concat(), "a removal and a byte"),
            (removal(unknown), "an operation of an unknown tag"),
            (Vec::new(), "an empty batch"),
        ];
        for (body, what) in refused {
            let seen = self.send(rig, &call.clone().body(body)).await;
            if seen.status != 400 {
                self.fail(format!("{who}: {what} answers {}, not 400", seen.status));
            }
        }
    }

    /// Every status code the document lists was answered, but the ones no
    /// request can bring about.
    fn coverage(&mut self) {
        for (method, template, operation) in operations(self.doc) {
            for status in operation["responses"]
                .as_object()
                .into_iter()
                .flat_map(|r| r.keys())
            {
                let code = status.parse::<u16>().unwrap_or(0);
                let asked = (method.clone(), template.clone(), code);
                let excused = NOT_PROVOKED.contains(&(method.as_str(), template.as_str(), code));
                if !self.answered.contains(&asked) && !excused {
                    self.fail(format!(
                        "{method} {template}: the document lists {status}, and no request got it"
                    ));
                }
            }
        }
    }
}

fn is_no_such_path(seen: &Seen) -> bool {
    let body: Value = serde_json::from_slice(&seen.body).unwrap_or(Value::Null);
    seen.status == 404 && body["error"] == "no such path"
}

/// Everything the server and the document disagree about.
async fn check(rig: &Rig, doc: &Value) -> Vec<String> {
    let mut check = Check::new(doc);
    check.lint();
    check.probe_routes(rig).await;
    check.run_scenarios(rig).await;
    check.probe_security(rig).await;
    check.probe_parameters(rig).await;
    check.coverage();
    // A route is asked about many times; say each thing once.
    let mut told = BTreeSet::new();
    let mut errors = check.errors;
    errors.retain(|e| told.insert(e.clone()));
    errors
}

fn committed() -> Value {
    serde_json::from_str(DOCUMENT).expect("openapi.json is JSON")
}

/// The document is the server's: the same routes, and for each the same
/// parameters, headers, status codes and bodies.
#[tokio::test(flavor = "multi_thread")]
async fn the_document_describes_the_server() {
    let rig = Rig::start().await;
    let errors = check(&rig, &committed()).await;
    rig.stop().await;
    assert!(
        errors.is_empty(),
        "openapi.json and the server differ ({}):\n  {}",
        errors.len(),
        errors.join("\n  ")
    );
}

/// A change to the document or to the server that leaves the other as it
/// was.
struct Drift {
    what: &'static str,
    /// Part of the message that must report it.
    reported: &'static str,
    change: Box<dyn Fn(&mut Value)>,
}

fn drift(
    what: &'static str,
    reported: &'static str,
    change: impl Fn(&mut Value) + 'static,
) -> Drift {
    Drift {
        what,
        reported,
        change: Box::new(change),
    }
}

fn at<'a>(doc: &'a mut Value, pointer: &str) -> &'a mut Value {
    doc.pointer_mut(pointer)
        .unwrap_or_else(|| panic!("{pointer} is in the document"))
}

fn remove(doc: &mut Value, pointer: &str, key: &str) {
    at(doc, pointer)
        .as_object_mut()
        .expect("an object")
        .remove(key)
        .unwrap_or_else(|| panic!("{key} is in {pointer}"));
}

fn parameter(doc: &mut Value, name: &str) -> Value {
    let listed = at(doc, "/paths/~1v1~1search/post/parameters");
    let listed = listed.as_array_mut().expect("parameters");
    let found = listed.iter().position(|p| p["name"] == name);
    listed.remove(found.expect("a parameter"))
}

/// Each way the document can drift from the server, and what reports it.
#[allow(
    clippy::too_many_lines,
    reason = "a table of changes to the document, one to a case"
)]
fn drifts() -> Vec<Drift> {
    const SEARCH: &str = "/paths/~1v1~1search/post";
    const REF: &str = "/paths/~1v1~1refs~1{key}/get";
    const DIGESTS: &str = "/paths/~1v1~1admin~1digests/get";
    const BATCH: &str = "/paths/~1v1~1refs:batch/post";
    let none = json!({"operationId": "x", "responses": {"204": {"description": "x"}}});
    vec![
        drift(
            "a batch head the server does not read",
            "a batch of one removal",
            |d| {
                *at(
                    d,
                    &format!(
                        "{BATCH}/requestBody/content/application~1octet-stream/schema/x-head-bytes"
                    ),
                ) = json!(28);
            },
        ),
        drift(
            "a route the document lacks",
            "get /status is served but not in the document",
            |d| {
                remove(d, "/paths", "/status");
            },
        ),
        drift(
            "a path the server lacks",
            "post /v1/admin/compact is in the document but not served",
            {
                let none = none.clone();
                move |d| d["paths"]["/v1/admin/compact"] = json!({"post": none})
            },
        ),
        drift(
            "a method the server lacks",
            "put /healthz is in the document but not served",
            {
                let none = none.clone();
                move |d| d["paths"]["/healthz"]["put"] = none.clone()
            },
        ),
        drift(
            "a path parameter renamed",
            "get /v1/refs/{key} is served but not in the document",
            |d| {
                let item = d["paths"]["/v1/refs/{key}"].take();
                remove(d, "/paths", "/v1/refs/{key}");
                d["paths"]["/v1/refs/{id}"] = item;
            },
        ),
        drift(
            "a query parameter not listed",
            "fanout is not in the document",
            |d| {
                parameter(d, "fanout");
            },
        ),
        drift(
            "a query parameter the server refuses",
            "top_k=3 is in its range",
            |d| {
                let listed = at(d, &format!("{SEARCH}/parameters"));
                listed.as_array_mut().unwrap().push(json!({
                    "name": "top_k", "in": "query", "example": 3,
                    "schema": {"type": "integer", "minimum": 0}
                }));
            },
        ),
        drift(
            "a header not listed",
            "the header x-deadline-ms is read and not in the document",
            |d| {
                parameter(d, "x-deadline-ms");
            },
        ),
        drift(
            "a bound that is too wide",
            "min_total_votes=101 is out of its range",
            |d| {
                let mut found = parameter(d, "min_total_votes");
                found["schema"] = json!({"type": "integer", "minimum": 0, "maximum": 100});
                at(d, &format!("{SEARCH}/parameters"))
                    .as_array_mut()
                    .unwrap()
                    .push(found);
            },
        ),
        drift(
            "a status not listed",
            "answered 503, which the document does not list",
            |d| {
                remove(d, &format!("{SEARCH}/responses"), "503");
            },
        ),
        drift(
            "a status the server never gives",
            "lists 418, and no request got it",
            |d| {
                d["paths"]["/healthz"]["get"]["responses"]["418"] = json!({"description": "x"});
            },
        ),
        drift(
            "a header not listed on a response",
            "the header retry-after is not in the document",
            |d| {
                d["components"]["responses"]["Unavailable"]["headers"] = json!({});
            },
        ),
        drift(
            "a field not listed",
            "the field noise_max is not in the document",
            |d| {
                remove(d, "/components/schemas/Candidate/properties", "noise_max");
                let required = at(d, "/components/schemas/Candidate/required");
                required
                    .as_array_mut()
                    .unwrap()
                    .retain(|n| n != "noise_max");
            },
        ),
        drift(
            "a field the server does not send",
            "the field score is missing",
            |d| {
                d["components"]["schemas"]["Status"]["properties"]["score"] =
                    json!({"type": "integer"});
                let required = at(d, "/components/schemas/Status/required");
                required.as_array_mut().unwrap().push(json!("score"));
            },
        ),
        drift("a field of another type", "delta", |d| {
            d["components"]["schemas"]["Candidate"]["properties"]["delta"] =
                json!({"type": "string"});
        }),
        drift(
            "a field that may be null and is not said to",
            "body.rows",
            |d| {
                d["components"]["schemas"]["Reference"]["properties"]["rows"] =
                    json!({"type": "integer"});
            },
        ),
        drift(
            "a key that may be null and is not said to",
            "candidates[0].key",
            |d| {
                d["components"]["schemas"]["Candidate"]["properties"]["key"] =
                    json!({"type": "string"});
            },
        ),
        drift("a media type that differs", "the content type", |d| {
            let responses = at(d, "/paths/~1metrics/get/responses/200/content");
            let media = responses
                .as_object_mut()
                .unwrap()
                .remove("text/plain; version=0.0.4");
            responses["text/plain"] = media.unwrap();
        }),
        drift("a row size that differs", "a body of 4 bytes", |d| {
            *at(
                d,
                &format!(
                    "{SEARCH}/requestBody/content/application~1octet-stream/schema/x-row-bytes"
                ),
            ) = json!(4);
        }),
        drift("a body said to be required", "an empty body", |d| {
            *at(d, &format!("{SEARCH}/requestBody/required")) = json!(true);
        }),
        drift("a version that is not the server's", "info.version", |d| {
            d["info"]["version"] = json!("0.0.0");
        }),
        drift(
            "an error that is not the Error body",
            "an error answers with the Error body",
            |d| {
                let schema = at(
                    d,
                    &format!("{REF}/responses/400/content/application~1json/schema"),
                );
                *schema = json!({"$ref": "#/components/schemas/Status"});
            },
        ),
        drift(
            "an object that is open",
            "an object says additionalProperties: false",
            |d| {
                remove(d, "/components/schemas/Status", "additionalProperties");
            },
        ),
        drift(
            "a keyword nobody holds the server to",
            "the checker does not know pattern",
            |d| {
                d["components"]["schemas"]["Error"]["properties"]["error"]["pattern"] = json!("^a");
            },
        ),
        drift("an example that is not the schema's", "live", |d| {
            *at(
                d,
                &format!("{REF}/responses/200/content/application~1json/example/live"),
            ) = json!("yes");
        }),
        drift(
            "a parameter with no example",
            "the parameter preset has no example",
            |d| {
                let listed = at(d, &format!("{SEARCH}/parameters"));
                let preset = listed
                    .as_array_mut()
                    .unwrap()
                    .iter_mut()
                    .find(|p| p["name"] == "preset");
                preset.unwrap().as_object_mut().unwrap().remove("example");
            },
        ),
        drift("a digest field of another type", "checksum", |d| {
            d["components"]["schemas"]["Digest"]["properties"]["checksum"] =
                json!({"type": "integer"});
        }),
        drift("a checksum of another format", "is not a \"uuid\"", |d| {
            d["components"]["schemas"]["Digest"]["properties"]["checksum"]["format"] =
                json!("uuid");
        }),
        drift(
            "a digest field not listed",
            "the field rows is not in the document",
            |d| {
                remove(d, "/components/schemas/Digest/properties", "rows");
                let required = at(d, "/components/schemas/Digest/required");
                required.as_array_mut().unwrap().retain(|n| n != "rows");
            },
        ),
        drift(
            "a header of the digests not listed",
            "the header x-catalog-version is not in the document",
            |d| {
                remove(
                    d,
                    &format!("{DIGESTS}/responses/200/headers"),
                    "x-catalog-version",
                );
            },
        ),
        drift(
            "a bound of the digests that is too wide",
            "threads=100 is in its range",
            |d| {
                *at(d, &format!("{DIGESTS}/parameters/0/schema/maximum")) = json!(100);
            },
        ),
        drift(
            "a media type of the digests that differs",
            "the content type",
            |d| {
                let content = at(d, &format!("{DIGESTS}/responses/200/content"));
                let media = content
                    .as_object_mut()
                    .unwrap()
                    .remove("application/x-ndjson");
                content["application/json"] = media.unwrap();
            },
        ),
        drift(
            "a reason the server gives that the document does not",
            "is not one of",
            |d| {
                let reasons = at(d, "/components/schemas/Error/properties/reason/enum");
                reasons
                    .as_array_mut()
                    .expect("a list")
                    .retain(|reason| reason != "last_voter");
            },
        ),
        drift(
            "a status the membership route never answers",
            "the document lists 404",
            |d| {
                let put = at(d, "/paths/~1v1~1admin~1members~1{id}/put/responses");
                put["404"] = json!({"$ref": "#/components/responses/NotLeader"});
            },
        ),
        drift(
            "a member of the address body that is optional and is not",
            "the example with only its required members is refused",
            |d| {
                *at(d, "/components/schemas/MemberAddress/required") = json!([]);
            },
        ),
        drift(
            "a body the server takes that the document requires a member of",
            "the example without",
            |d| {
                let schema = at(d, "/components/schemas/MemberAddress");
                schema["properties"]["more"] = json!({"type": "string"});
                schema["required"] = json!(["addr", "more"]);
            },
        ),
        drift(
            "an id that is not a whole number taken",
            "is out of its range",
            |d| {
                let id = at(
                    d,
                    "/paths/~1v1~1admin~1members~1{id}/delete/parameters/0/schema",
                );
                *id = json!({"type": "integer", "maximum": 5});
            },
        ),
        drift(
            "a search that takes the write role's token",
            "post /v1/search with",
            |d| {
                *at(d, &format!("{SEARCH}/security")) = json!([{"write": []}]);
            },
        ),
        drift(
            "a route that takes a token, said to take none",
            "get /v1/admin/digests with",
            |d| {
                *at(d, &format!("{DIGESTS}/security")) = json!([]);
            },
        ),
        drift(
            "a route that takes none, said to take a token",
            "get /status with",
            |d| {
                *at(d, "/paths/~1status/get/security") = json!([{"metrics": []}]);
            },
        ),
        drift(
            "metrics said to take the search token",
            "get /metrics with",
            |d| {
                *at(d, "/paths/~1metrics/get/security") = json!([{"search": []}]);
            },
        ),
        drift(
            "an operation with no word on its token",
            "security names the role of the token",
            |d| {
                remove(d, REF, "security");
            },
        ),
        drift(
            "a refusal the document does not list",
            "answered 401, which the document does not list",
            |d| {
                remove(d, &format!("{BATCH}/responses"), "401");
            },
        ),
        drift(
            "a refusal listed that nothing brings about",
            "401 is listed when the operation takes a token, and only then",
            |d| {
                at(d, "/paths/~1healthz/get/responses")["401"] =
                    json!({"$ref": "#/components/responses/Unauthorized"});
            },
        ),
        drift(
            "a role without its scheme",
            "securitySchemes are the four roles",
            |d| {
                remove(d, "/components/securitySchemes", "metrics");
            },
        ),
        drift("a body that is not the one served", "is not \"OK\"", |d| {
            d["paths"]["/healthz"]["get"]["responses"]["200"]["content"]["text/plain; charset=utf-8"]
                ["schema"]["const"] = json!("OK");
        }),
    ]
}

/// Each way the document can drift from the server is reported, so the
/// check above is not a check that passes whatever it is given.
#[tokio::test(flavor = "multi_thread")]
async fn a_drifted_document_is_caught() {
    let rig = Rig::start().await;
    let mut missed = Vec::new();
    for case in &drifts() {
        let mut doc = committed();
        (case.change)(&mut doc);
        let errors = check(&rig, &doc).await;
        if !errors.iter().any(|e| e.contains(case.reported)) {
            missed.push(format!(
                "{}: wanted {:?} in {errors:#?}",
                case.what, case.reported
            ));
        }
    }
    rig.stop().await;
    assert!(
        missed.is_empty(),
        "drift not reported:\n{}",
        missed.join("\n")
    );
}

/// The `uint64` format of the document is the decimal digits of a `u64`:
/// what a digest line's checksum is held to.
#[test]
fn the_uint64_format_is_the_digits_of_a_u64() {
    let doc = committed();
    let schema = json!({"type": "string", "format": "uint64"});
    for (text, ok) in [
        ("0", true),
        ("10174444404140520337", true),
        ("18446744073709551615", true),
        ("18446744073709551616", false),
        ("-1", false),
        ("+1", false),
        ("007", false),
        ("", false),
        ("0x10", false),
        (" 1", false),
    ] {
        let mut check = Check::new(&doc);
        check.validate(&schema, &json!(text), "checksum");
        assert_eq!(check.errors.is_empty(), ok, "{text:?}: {:?}", check.errors);
    }
}
