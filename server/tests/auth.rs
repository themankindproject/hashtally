//! Who may call what: the four token roles, route by route, and the rotation
//! of tokens with no restart.
//!
//! The routes and the role each takes are written out here, apart from the
//! server's own table and from openapi.json (tests/openapi.rs holds the
//! document to the server): the test fails when a route is added and not
//! written here. Every route is asked with no token, with one the node does
//! not have, and with each of the eight tokens that are valid (two for each
//! role), and answers 401, 401 and 403 or whatever the route answers, as its
//! role says. The routers are driven directly, as the other tests of the routes
//! are; the real process, TLS and the signals are in tests/tls.rs.

#![cfg(unix)]

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode, header};
use hashtally::{CatalogStore, Key};
use hashtally_server::{Config, Log, Node, Role, Source, TokenSource, routes};
use http_body_util::BodyExt;
use serde_json::Value;
use tower::ServiceExt;

#[path = "group/certs.rs"]
mod certs;
#[path = "group/credentials.rs"]
mod credentials;

use credentials::credentials;

/// A directory removed at the end of the test.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "hashtally-server-auth-{name}-{}-{n}",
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

/// Every route of the server and the role of the token it takes. A route that
/// takes none is open to whoever reaches the port, a statement worth a line.
const ROUTES: [(&str, &str, Option<Role>); 17] = [
    ("POST", "/v1/search", Some(Role::Search)),
    ("GET", "/v1/refs/{key}", Some(Role::Search)),
    ("PUT", "/v1/refs/{key}", Some(Role::Write)),
    ("DELETE", "/v1/refs/{key}", Some(Role::Write)),
    ("POST", "/v1/refs:batch", Some(Role::Write)),
    ("GET", "/v1/admin/digests", Some(Role::Admin)),
    ("GET", "/v1/admin/members", Some(Role::Admin)),
    ("PUT", "/v1/admin/members/{id}", Some(Role::Admin)),
    ("DELETE", "/v1/admin/members/{id}", Some(Role::Admin)),
    ("POST", "/v1/admin/members/{id}/promote", Some(Role::Admin)),
    ("POST", "/v1/admin/transfer-leader", Some(Role::Admin)),
    ("POST", "/v1/admin/checkpoint", Some(Role::Admin)),
    ("POST", "/v1/admin/finalize", Some(Role::Admin)),
    ("GET", "/healthz", None),
    ("GET", "/readyz", None),
    ("GET", "/status", None),
    ("GET", "/metrics", Some(Role::Metrics)),
];

/// The UUID of the one reference the catalog has.
const KEY: &str = "5a5a5a5a-5a5a-5a5a-5a5a-5a5a5a5a5a5a";

fn key() -> Key {
    [0x5A; 16]
}

fn rows() -> Vec<(u32, u32)> {
    (0..200u32)
        .map(|i| (i.wrapping_mul(2_654_435_761) % 50_000, 100 + i * 30))
        .collect()
}

fn body(pairs: &[(u32, u32)]) -> Vec<u8> {
    pairs
        .iter()
        .flat_map(|&(h, t)| h.to_le_bytes().into_iter().chain(t.to_le_bytes()))
        .collect()
}

/// A node that writes its store, which has the one reference, with the tokens
/// `tokens`.
async fn start(scratch: &TempDir, tokens: TokenSource) -> Node {
    let (store, wal) = (scratch.0.join("store"), scratch.0.join("wal"));
    let mut seeded = CatalogStore::create(&store).expect("a store");
    seeded.upsert(key(), 1, rows()).expect("an upsert");
    seeded.save().expect("a save");
    drop(seeded);
    let mut config = Config::new(Source::Store { path: store, wal });
    config.search_threads = 2;
    config.log = Log::off();
    config.tokens = Some(tokens);
    Node::start(config).await.expect("a node")
}

/// A token file's lines: the first token of each role but the ones in `more`,
/// which are added, and the ones in `less`, which are not there.
fn tokens_text(more: &[(Role, &str)], less: &[&str]) -> String {
    let mut text = String::new();
    for role in Role::ALL {
        for which in 0..credentials::TOKENS_PER_ROLE {
            let token = credentials().token(role, which);
            if which == 0 && !less.contains(&token) {
                let _ = writeln!(text, "{} {token}", role.name());
            }
        }
    }
    for (role, token) in more {
        let _ = writeln!(text, "{} {token}", role.name());
    }
    text
}

struct Answer {
    status: StatusCode,
    headers: HeaderMap,
    body: Vec<u8>,
}

impl Answer {
    fn error(&self) -> String {
        let body: Value = serde_json::from_slice(&self.body).unwrap_or_else(|_| {
            panic!(
                "an error is JSON: {:?}",
                String::from_utf8_lossy(&self.body)
            )
        });
        body["error"].as_str().expect("an error message").to_owned()
    }
}

async fn send(router: &Router, request: Request<Body>) -> Answer {
    let response = router.clone().oneshot(request).await.expect("an answer");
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

/// A request to `method path` (a path as the table spells it) that carries
/// `authorization`, if there is one.
fn request(method: &str, path: &str, authorization: Option<&str>) -> Request<Body> {
    let path = path.replace("{key}", KEY).replace("{id}", "7");
    let mut request = Request::builder().method(method).uri(path.as_str());
    if let Some(value) = authorization {
        request = request.header(header::AUTHORIZATION, value);
    }
    let body = match (method, path.as_str()) {
        ("POST", "/v1/search") | ("PUT", _)
            if path.starts_with("/v1/refs/") || path == "/v1/search" =>
        {
            body(&rows())
        }
        ("PUT", "/v1/admin/members/7") => br#"{"addr":"127.0.0.1:9"}"#.to_vec(),
        _ => Vec::new(),
    };
    request.body(Body::from(body)).expect("a request")
}

fn bearer(token: &str) -> String {
    format!("Bearer {token}")
}

/// What the table says of a token of `has` on a route of `needs`.
fn wanted(needs: Option<Role>, has: Option<Role>) -> Option<StatusCode> {
    match (needs, has) {
        (None, _) => None,
        (Some(_), None) => Some(StatusCode::UNAUTHORIZED),
        (Some(needs), Some(has)) if needs == has => None,
        (Some(_), Some(_)) => Some(StatusCode::FORBIDDEN),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_routes_are_the_ones_written_here() {
    let served: BTreeSet<(String, String)> = routes()
        .map(|(method, path)| (method.to_owned(), path.to_owned()))
        .collect();
    let written: BTreeSet<(String, String)> = ROUTES
        .iter()
        .map(|(method, path, _)| ((*method).to_owned(), (*path).to_owned()))
        .collect();
    assert_eq!(served, written, "a route is added or gone: write it here");
}

#[tokio::test(flavor = "multi_thread")]
async fn every_route_takes_the_role_it_is_given_and_no_other() {
    let scratch = TempDir::new("roles");
    let node = start(&scratch, credentials().token_source()).await;
    let router = node.router();
    // No token, a token no node has, and each of the eight valid tokens.
    let unknown = "u7Gd0TZq9WmB3xLhYp2NcVfK8sRjEa41";
    let mut callers: Vec<(String, Option<Role>, Option<String>)> = vec![
        ("no token".into(), None, None),
        ("an unknown token".into(), None, Some(bearer(unknown))),
    ];
    for role in Role::ALL {
        for which in 0..credentials::TOKENS_PER_ROLE {
            callers.push((
                format!("the {} token {which}", role.name()),
                Some(role),
                Some(bearer(credentials().token(role, which))),
            ));
        }
    }
    let mut taken = 0;
    for (method, path, needs) in ROUTES {
        for (who, has, authorization) in &callers {
            let answer = send(&router, request(method, path, authorization.as_deref())).await;
            let what = format!("{method} {path} with {who}");
            if let Some(status) = wanted(needs, *has) {
                assert_eq!(answer.status, status, "{what}");
                let message = answer.error();
                assert!(!message.contains(unknown), "{what}: {message}");
                if status == StatusCode::UNAUTHORIZED {
                    assert_eq!(answer.headers[header::WWW_AUTHENTICATE], "Bearer", "{what}");
                } else {
                    assert!(
                        !answer.headers.contains_key(header::WWW_AUTHENTICATE),
                        "{what}"
                    );
                    let role = needs.expect("a role").name();
                    assert!(
                        message.contains(role),
                        "{what}: names the role it takes: {message}"
                    );
                }
            } else {
                taken += 1;
                assert!(
                    ![StatusCode::UNAUTHORIZED, StatusCode::FORBIDDEN].contains(&answer.status),
                    "{what} is refused: {} {}",
                    answer.status,
                    String::from_utf8_lossy(&answer.body)
                );
            }
        }
    }
    // Every route was taken by its role's tokens (two each) and the open ones by
    // everyone: the table is not all refusals.
    let open = ROUTES.iter().filter(|r| r.2.is_none()).count() * callers.len();
    let by_role = ROUTES.iter().filter(|r| r.2.is_some()).count() * credentials::TOKENS_PER_ROLE;
    assert_eq!(taken, open + by_role);
    node.stop().await;
}

/// The whole of `/v1/admin` is for the admin role, routes there are and routes
/// there are not yet (the admin routes of later tickets: a new row of the
/// table that forgot its role, or a path nobody wrote): a caller with any other
/// token, or none, is refused before a word is said of whether the path exists,
/// and the admin's own token finds out that it does not.
#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_path_under_admin_is_for_the_admin_and_nobody_else() {
    let scratch = TempDir::new("admin-default");
    let node = start(&scratch, credentials().token_source()).await;
    let router = node.router();
    let token = |role| bearer(credentials().token(role, 0));
    let paths = [
        "/v1/admin",
        "/v1/admin/",
        "/v1/admin/transfer-leader/now",
        "/v1/admin/checkpoint/now",
        "/v1/admin/compact",
        "/v1/admin/restore",
        "/v1/admin/members/7/nope",
        "/v1/admin/digests/more",
        "/v1/admin/%2e%2e/search",
    ];
    for path in paths {
        for method in ["GET", "POST", "PUT", "DELETE"] {
            // No token, one that is no one's, and a token of every other role.
            let mut refused: Vec<(&str, Option<String>, StatusCode)> = vec![
                ("no token", None, StatusCode::UNAUTHORIZED),
                (
                    "an unknown token",
                    Some(bearer("u7Gd0TZq9WmB3xLhYp2NcVfK8sRjEa41")),
                    StatusCode::UNAUTHORIZED,
                ),
            ];
            for role in [Role::Search, Role::Write, Role::Metrics] {
                refused.push((role.name(), Some(token(role)), StatusCode::FORBIDDEN));
            }
            for (who, authorization, status) in refused {
                let answer = send(&router, request(method, path, authorization.as_deref())).await;
                let what = format!("{method} {path} with {who}");
                assert_eq!(answer.status, status, "{what}");
                let message = answer.error();
                assert!(
                    !message.contains("no such path") && !message.contains("does not take"),
                    "{what} learns whether the path is there: {message}"
                );
            }
            // The admin's token is let through to the 404 or the 405 that any
            // path of the server would get.
            let answer = send(&router, request(method, path, Some(&token(Role::Admin)))).await;
            assert!(
                [StatusCode::NOT_FOUND, StatusCode::METHOD_NOT_ALLOWED].contains(&answer.status),
                "{method} {path} with the admin token: {}",
                answer.status
            );
        }
    }
    // A method a real admin route does not take is refused the same way.
    for method in ["POST", "DELETE"] {
        let answer = send(&router, request(method, "/v1/admin/digests", None)).await;
        assert_eq!(answer.status, StatusCode::UNAUTHORIZED, "{method}");
    }
    // Not under it: no token is asked for a path that is not a route, and the
    // names that only begin like it are not it.
    for path in [
        "/v1/administrator",
        "/v1/adminx/y",
        "/v2/admin/x",
        "/admin",
        "/V1/admin/x",
    ] {
        let answer = send(&router, request("GET", path, None)).await;
        assert_eq!(answer.status, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(answer.error(), "no such path");
    }
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_right_token_does_what_the_route_does() {
    let scratch = TempDir::new("does");
    let node = start(&scratch, credentials().token_source()).await;
    let router = node.router();
    let token = |role| bearer(credentials().token(role, 1));
    // The search finds the reference, with the second search token.
    let answer = send(
        &router,
        request("POST", "/v1/search", Some(&token(Role::Search))),
    )
    .await;
    assert_eq!(answer.status, StatusCode::OK);
    let found: Value = serde_json::from_slice(&answer.body).unwrap();
    assert_eq!(found["candidates"][0]["key"], KEY);
    // The write adds another, and the lookup, with the search token, sees it.
    let other = "5a5a5a5a-5a5a-5a5a-5a5a-5a5a00000001";
    let put = Request::put(format!("/v1/refs/{other}"))
        .header("x-version", "5")
        .header(header::AUTHORIZATION, token(Role::Write))
        .body(Body::from(body(&rows())))
        .unwrap();
    let answer = send(&router, put).await;
    assert_eq!(
        answer.status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&answer.body)
    );
    let lookup = Request::get(format!("/v1/refs/{other}"))
        .header(header::AUTHORIZATION, token(Role::Search))
        .body(Body::empty())
        .unwrap();
    let found: Value = serde_json::from_slice(&send(&router, lookup).await.body).unwrap();
    assert_eq!(
        (&found["live"], &found["version"]),
        (&Value::Bool(true), &Value::from(5))
    );
    // The admin token reads the digests, the metrics token the metrics.
    let digests = send(
        &router,
        request("GET", "/v1/admin/digests", Some(&token(Role::Admin))),
    )
    .await;
    assert_eq!(digests.status, StatusCode::OK);
    assert_eq!(String::from_utf8_lossy(&digests.body).lines().count(), 2);
    let metrics = send(
        &router,
        request("GET", "/metrics", Some(&token(Role::Metrics))),
    )
    .await;
    assert_eq!(metrics.status, StatusCode::OK);
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_bearer_header_with_one_token_is_a_token() {
    let scratch = TempDir::new("forms");
    let node = start(&scratch, credentials().token_source()).await;
    let router = node.router();
    let search = credentials().token(Role::Search, 0);
    let other = credentials().token(Role::Search, 1);
    let post = |request: axum::http::request::Builder| {
        request.body(Body::from(body(&rows()))).expect("a request")
    };
    // Taken: the scheme in any case.
    for scheme in ["Bearer", "bearer", "BEARER", "bEaReR"] {
        let request = post(
            Request::post("/v1/search").header(header::AUTHORIZATION, format!("{scheme} {search}")),
        );
        assert_eq!(
            send(&router, request).await.status,
            StatusCode::OK,
            "{scheme}"
        );
    }
    // Refused: not the form.
    let forms = [
        "Bearer".to_owned(),
        "Bearer ".to_owned(),
        format!("Bearer  {search}"),
        format!("Bearer {search} "),
        format!("Bearer {search} {other}"),
        format!("Bearer\t{search}"),
        format!("Bearer {search}x"),
        format!("Bearer {}", &search[1..]),
        format!("Basic {search}"),
        format!("Token {search}"),
        format!("Bearer{search}"),
        search.to_owned(),
        String::new(),
    ];
    for form in forms {
        let request = post(Request::post("/v1/search").header(header::AUTHORIZATION, form.clone()));
        let answer = send(&router, request).await;
        assert_eq!(answer.status, StatusCode::UNAUTHORIZED, "{form:?}");
    }
    // Two headers are not one token, though both are good.
    let request = post(
        Request::post("/v1/search")
            .header(header::AUTHORIZATION, bearer(search))
            .header(header::AUTHORIZATION, bearer(other)),
    );
    assert_eq!(
        send(&router, request).await.status,
        StatusCode::UNAUTHORIZED
    );
    // A header that is not text.
    let request = Request::post("/v1/search")
        .header(header::AUTHORIZATION, &b"Bearer \xff\xfe"[..])
        .body(Body::from(body(&rows())))
        .unwrap();
    assert_eq!(
        send(&router, request).await.status,
        StatusCode::UNAUTHORIZED
    );
    // The token is taken from the header and nowhere else: not the query, not
    // another header, not a cookie, not the body.
    for (uri, header_name) in [
        (format!("/v1/search?token={search}"), "x-token"),
        (format!("/v1/search?access_token={search}"), "x-api-key"),
        ("/v1/search".to_owned(), "x-api-key"),
        ("/v1/search".to_owned(), "cookie"),
        ("/v1/search".to_owned(), "proxy-authorization"),
    ] {
        let value = if header_name == "cookie" {
            format!("token={search}")
        } else {
            bearer(search)
        };
        let request = post(Request::post(uri.as_str()).header(header_name, value));
        assert_eq!(
            send(&router, request).await.status,
            StatusCode::UNAUTHORIZED,
            "{uri} {header_name}"
        );
    }
    let mut with_token_in_body = search.as_bytes().to_vec();
    with_token_in_body.resize(with_token_in_body.len().div_ceil(8) * 8, 0);
    let request = Request::post("/v1/search")
        .body(Body::from(with_token_in_body))
        .unwrap();
    assert_eq!(
        send(&router, request).await.status,
        StatusCode::UNAUTHORIZED
    );
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_open_routes_ignore_what_a_token_says() {
    let scratch = TempDir::new("open");
    let node = start(&scratch, credentials().token_source()).await;
    let router = node.router();
    for path in ["/healthz", "/readyz", "/status"] {
        for authorization in [None, Some("Bearer nonsense"), Some("Basic x"), Some("")] {
            let answer = send(&router, request("GET", path, authorization)).await;
            assert_eq!(answer.status, StatusCode::OK, "{path} {authorization:?}");
        }
    }
    node.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_comes_before_anything_else_about_the_request() {
    let scratch = TempDir::new("first");
    let node = start(&scratch, credentials().token_source()).await;
    let router = node.router();
    let write = bearer(credentials().token(Role::Write, 0));
    let search = bearer(credentials().token(Role::Search, 0));
    // A body over the limit is a 413 for a caller with the token, and a 401
    // for one with none: the body is not read for a caller that may not send
    // one.
    let big = || Body::from(vec![0u8; 17 << 20]);
    let put = |authorization: Option<&str>| {
        let mut request = Request::put(format!("/v1/refs/{KEY}")).header("x-version", "9");
        if let Some(value) = authorization {
            request = request.header(header::AUTHORIZATION, value);
        }
        request.body(big()).unwrap()
    };
    assert_eq!(
        send(&router, put(None)).await.status,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send(&router, put(Some(&search))).await.status,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        send(&router, put(Some(&write))).await.status,
        StatusCode::PAYLOAD_TOO_LARGE
    );
    // A key that is not one is a 400 for a caller with the token, and a 401
    // for one with none: nothing is said of the route to a caller that may
    // not use it.
    let lookup = |authorization: Option<&str>| {
        let mut request = Request::get("/v1/refs/not-a-key");
        if let Some(value) = authorization {
            request = request.header(header::AUTHORIZATION, value);
        }
        request.body(Body::empty()).unwrap()
    };
    assert_eq!(
        send(&router, lookup(None)).await.status,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send(&router, lookup(Some(&write))).await.status,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        send(&router, lookup(Some(&search))).await.status,
        StatusCode::BAD_REQUEST
    );
    // A method a path does not take, and a path that is none, are what they
    // are whoever asks: the answer says nothing the document does not.
    for (method, path, status) in [
        ("GET", "/v1/search", StatusCode::METHOD_NOT_ALLOWED),
        ("DELETE", "/v1/search", StatusCode::METHOD_NOT_ALLOWED),
        ("POST", "/metrics", StatusCode::METHOD_NOT_ALLOWED),
        ("GET", "/v1/nothing", StatusCode::NOT_FOUND),
        ("GET", "/", StatusCode::NOT_FOUND),
    ] {
        let answer = send(&router, request(method, path, None)).await;
        assert_eq!(answer.status, status, "{method} {path}");
    }
    node.stop().await;
}

/// A node that is stopped and one that is draining still say who may not
/// come in.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_is_not_ready_still_asks_for_a_token() {
    let scratch = TempDir::new("draining");
    let node = start(&scratch, credentials().token_source()).await;
    let router = node.router();
    node.set_ready(false);
    let search = bearer(credentials().token(Role::Search, 0));
    assert_eq!(
        send(&router, request("POST", "/v1/search", None))
            .await
            .status,
        StatusCode::UNAUTHORIZED
    );
    let answer = send(&router, request("POST", "/v1/search", Some(&search))).await;
    assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
    node.set_ready(true);
    node.stop().await;
}

/// The count of `name` (with its labels as written) in the node's metrics.
async fn counted(router: &Router, name: &str) -> u64 {
    let token = bearer(credentials().token(Role::Metrics, 0));
    let answer = send(router, request("GET", "/metrics", Some(&token))).await;
    assert_eq!(answer.status, StatusCode::OK);
    String::from_utf8(answer.body)
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or_else(|| panic!("no metric {name}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn refusals_and_the_use_of_each_token_are_counted() {
    let scratch = TempDir::new("counts");
    let node = start(&scratch, credentials().token_source()).await;
    let router = node.router();
    let (s0, s1) = (
        bearer(credentials().token(Role::Search, 0)),
        bearer(credentials().token(Role::Search, 1)),
    );
    let refuse = |authorization: Option<&str>| request("POST", "/v1/search", authorization);
    for authorization in [
        None,
        None,
        Some("Basic x"),
        Some("Bearer unknown"),
        Some(s0.as_str()),
    ] {
        send(&router, refuse(authorization)).await;
    }
    for (path, token) in [
        ("/v1/search", &s1),
        ("/v1/search", &s1),
        ("/v1/refs/{key}", &s0),
    ] {
        let method = if path == "/v1/search" { "POST" } else { "GET" };
        assert_eq!(
            send(&router, request(method, path, Some(token)))
                .await
                .status,
            StatusCode::OK
        );
    }
    send(&router, request("PUT", "/v1/refs/{key}", Some(&s0))).await;
    let denied = |reason: &str| format!("hashtally_auth_denied_total{{reason=\"{reason}\"}}");
    assert_eq!(counted(&router, &denied("missing")).await, 2);
    assert_eq!(counted(&router, &denied("malformed")).await, 1);
    assert_eq!(counted(&router, &denied("unknown")).await, 1);
    assert_eq!(counted(&router, &denied("forbidden")).await, 1);
    let used = |role: &str, slot: u8| {
        format!("hashtally_auth_token_requests_total{{role=\"{role}\",slot=\"{slot}\"}}")
    };
    // The first search token was presented to a search, a lookup and, to be
    // refused for its role, a write; the second to two searches.
    assert_eq!(counted(&router, &used("search", 1)).await, 3);
    assert_eq!(counted(&router, &used("search", 2)).await, 2);
    assert_eq!(
        counted(&router, "hashtally_auth_tokens{role=\"search\"}").await,
        2
    );
    assert_eq!(
        counted(&router, "hashtally_auth_tokens{role=\"admin\"}").await,
        2
    );
    node.stop().await;
}

fn write_tokens(path: &Path, text: &str) {
    // As a deployment does: a file beside it, renamed over.
    let beside = path.with_extension("new");
    std::fs::write(&beside, text).expect("a file");
    std::fs::rename(&beside, path).expect("a rename");
}

const NEW_SEARCH: &str = "Nw3sQa7LzP0xYtB5HcVe9RdKfJm2UiOg";
const NEWER_SEARCH: &str = "Xk1pTn8CvZq4WyLd6AsEh0GbMrJu3FoI";

/// A rotation, as the deployment does it: the new token beside the old, and
/// callers moved; then the old one dropped. The node takes each file with no
/// restart and no request in between is refused for a token that is valid
/// before and after.
#[tokio::test(flavor = "multi_thread")]
async fn a_rotation_takes_no_restart_and_cuts_no_caller_off() {
    let scratch = TempDir::new("rotation");
    let file = scratch.0.join("tokens");
    let (old, search_only) = (credentials().token(Role::Search, 0), "search");
    write_tokens(&file, &tokens_text(&[], &[]));
    let node = start(&scratch, TokenSource::File(file.clone())).await;
    let router = node.router();
    let search = |token: &str| {
        let router = router.clone();
        let authorization = bearer(token);
        async move {
            send(&router, request("POST", "/v1/search", Some(&authorization)))
                .await
                .status
        }
    };
    assert_eq!(search(old).await, StatusCode::OK);
    assert_eq!(search(NEW_SEARCH).await, StatusCode::UNAUTHORIZED);
    assert_eq!(node.reload_tokens(), Ok(false), "nothing changed");

    // The new token beside the old.
    write_tokens(&file, &tokens_text(&[(Role::Search, NEW_SEARCH)], &[]));
    assert_eq!(node.reload_tokens(), Ok(true));
    assert_eq!(
        search(old).await,
        StatusCode::OK,
        "the old one is valid until it is dropped"
    );
    assert_eq!(search(NEW_SEARCH).await, StatusCode::OK);
    assert_eq!(
        counted(&router, "hashtally_auth_tokens{role=\"search\"}").await,
        2
    );
    assert_eq!(
        counted(
            &router,
            &format!("hashtally_auth_token_requests_total{{role=\"{search_only}\",slot=\"2\"}}")
        )
        .await,
        1
    );

    // The old token dropped.
    write_tokens(&file, &tokens_text(&[(Role::Search, NEW_SEARCH)], &[old]));
    assert_eq!(node.reload_tokens(), Ok(true));
    assert_eq!(search(old).await, StatusCode::UNAUTHORIZED);
    assert_eq!(search(NEW_SEARCH).await, StatusCode::OK);
    assert_eq!(
        counted(&router, "hashtally_auth_tokens{role=\"search\"}").await,
        1
    );
    // The other roles' tokens went through it untouched.
    let write = bearer(credentials().token(Role::Write, 0));
    let answer = send(&router, request("PUT", "/v1/refs/{key}", Some(&write))).await;
    assert_ne!(answer.status, StatusCode::UNAUTHORIZED);

    // A file that is not whole changes nothing: not a token, and not the
    // ones that are in force.
    for text in [
        String::new(),
        "search\n".to_owned(),
        format!("search {NEWER_SEARCH}\n"),
        tokens_text(&[(Role::Search, "short")], &[]),
        tokens_text(
            &[(Role::Search, NEW_SEARCH), (Role::Search, NEWER_SEARCH)],
            &[],
        ),
    ] {
        write_tokens(&file, &text);
        assert!(node.reload_tokens().is_err(), "{text:?}");
        assert_eq!(
            search(NEW_SEARCH).await,
            StatusCode::OK,
            "still in force after {text:?}"
        );
        assert_eq!(
            search(NEWER_SEARCH).await,
            StatusCode::UNAUTHORIZED,
            "{text:?}"
        );
        assert_eq!(search(old).await, StatusCode::UNAUTHORIZED, "{text:?}");
    }
    std::fs::remove_file(&file).expect("removed");
    assert!(node.reload_tokens().is_err(), "a file that is gone");
    assert_eq!(search(NEW_SEARCH).await, StatusCode::OK);
    assert_eq!(
        counted(
            &router,
            "hashtally_credentials_reloads_total{what=\"tokens\",outcome=\"ok\"}"
        )
        .await,
        2
    );
    assert_eq!(
        counted(
            &router,
            "hashtally_credentials_reloads_total{what=\"tokens\",outcome=\"failed\"}"
        )
        .await,
        6
    );

    // Whole again, with a token that was never there: taken.
    write_tokens(&file, &tokens_text(&[(Role::Search, NEWER_SEARCH)], &[old]));
    assert_eq!(node.reload_tokens(), Ok(true));
    assert_eq!(search(NEWER_SEARCH).await, StatusCode::OK);
    assert_eq!(search(NEW_SEARCH).await, StatusCode::UNAUTHORIZED);
    node.stop().await;
}

/// A reload while requests come never refuses a token that is valid before
/// and after it, and never takes one that is valid in neither.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reload_in_the_middle_of_traffic_refuses_no_one_who_stays_valid() {
    let scratch = TempDir::new("race");
    let file = scratch.0.join("tokens");
    let stays = credentials().token(Role::Search, 0);
    // Two files: the token that stays with one other, then with another.
    let a = tokens_text(&[(Role::Search, NEW_SEARCH)], &[]);
    let b = tokens_text(&[(Role::Search, NEWER_SEARCH)], &[]);
    write_tokens(&file, &a);
    let node = std::sync::Arc::new(start(&scratch, TokenSource::File(file.clone())).await);
    let router = node.router();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut clients = Vec::new();
    for _ in 0..3 {
        let (router, stop) = (router.clone(), stop.clone());
        clients.push(tokio::spawn(async move {
            let mut asked = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let kept = send(
                    &router,
                    request("GET", "/v1/refs/{key}", Some(&bearer(stays))),
                )
                .await;
                assert_eq!(
                    kept.status,
                    StatusCode::OK,
                    "a token that stays valid is taken"
                );
                let never = send(
                    &router,
                    request(
                        "GET",
                        "/v1/refs/{key}",
                        Some(&bearer("n3verHeldByAnyNodeNo0neEverMadeThis")),
                    ),
                )
                .await;
                assert_eq!(never.status, StatusCode::UNAUTHORIZED);
                asked += 2;
            }
            asked
        }));
    }
    for round in 0..60 {
        write_tokens(&file, if round % 2 == 0 { &b } else { &a });
        assert_eq!(node.reload_tokens(), Ok(true), "round {round}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    stop.store(true, Ordering::Relaxed);
    let mut asked = 0;
    for client in clients {
        asked += client.await.expect("a client that was never refused");
    }
    assert!(asked > 100, "{asked} requests went through the reloads");
    let node = std::sync::Arc::into_inner(node).expect("the only holder");
    node.stop().await;
}

/// A node that only reads (a catalog directory another process writes) asks
/// for tokens as a node that writes does, and answers a write it cannot take
/// with the 409 of its kind only to a caller that may write.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_only_reads_asks_for_tokens_too() {
    let scratch = TempDir::new("reader");
    let dir = scratch.0.join("catalog");
    let mut store = CatalogStore::create(&dir).expect("a store");
    store.upsert(key(), 1, rows()).expect("an upsert");
    store.save().expect("a save");
    drop(store);
    let mut config = Config::new(Source::Dir {
        path: dir,
        sync_from: None,
    });
    config.log = Log::off();
    config.search_threads = 1;
    config.poll = Duration::from_secs(60);
    config.tokens = Some(credentials().token_source());
    let node = Node::start(config).await.expect("a node");
    let router = node.router();
    let put = |authorization: Option<String>| {
        let mut request = Request::put(format!("/v1/refs/{KEY}")).header("x-version", "9");
        if let Some(value) = authorization {
            request = request.header(header::AUTHORIZATION, value);
        }
        request.body(Body::from(body(&rows()))).unwrap()
    };
    assert_eq!(
        send(&router, put(None)).await.status,
        StatusCode::UNAUTHORIZED
    );
    let search = bearer(credentials().token(Role::Search, 0));
    assert_eq!(
        send(&router, put(Some(search))).await.status,
        StatusCode::FORBIDDEN
    );
    let write = bearer(credentials().token(Role::Write, 1));
    assert_eq!(
        send(&router, put(Some(write))).await.status,
        StatusCode::CONFLICT
    );
    node.stop().await;
}

/// A node does not start without tokens, and the library has no way to give it
/// a router that is open.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_without_tokens_does_not_start() {
    let scratch = TempDir::new("none");
    let mut config = Config::new(Source::Store {
        path: scratch.0.join("store"),
        wal: scratch.0.join("wal"),
    });
    config.log = Log::off();
    let error = Node::start(config).await.expect_err("no tokens");
    assert!(error.contains("--tokens"), "{error}");
    let mut config = Config::new(Source::Dir {
        path: scratch.0.join("nowhere"),
        sync_from: None,
    });
    config.tokens = Some(TokenSource::File(scratch.0.join("no-such-file")));
    config.log = Log::off();
    assert!(Node::start(config).await.is_err());
}
