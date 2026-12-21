//! The restored catalog, served by a node of this process: the routes a
//! drill's comparison asks, answered by the same handlers a node answers them
//! with, and called without a port (so no certificate, and no token that
//! leaves the process).

use std::fmt::Write as _;
use std::path::Path;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, Response};
use http_body_util::BodyExt;
use ring::rand::{SecureRandom, SystemRandom};
use serde_json::Value;
use tower::Service;

use super::compare::{Answer, DIGEST_WAIT, Lines, Side, lines};
use crate::{Config, Log, Node, Role, TokenSource, Tokens};

/// A search is allowed this long, which is more than a node's own deadline: what
/// this side answers is not held to the one second the callers' searches are.
const DEADLINE: Duration = Duration::from_secs(60);

/// A node over a restored catalog directory, and the two tokens its routes
/// take (made for this node, here, and never written anywhere).
pub(super) struct Local {
    node: Node,
    router: Router,
    admin: String,
    search: String,
    name: String,
    /// How long the node took to start serving.
    pub(super) started_in: Duration,
}

impl std::fmt::Debug for Local {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Local")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

fn token() -> Result<String, String> {
    let mut bytes = [0u8; 32];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| "no randomness for a token".to_owned())?;
    Ok(bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    }))
}

impl Local {
    /// Start a node that serves the catalog in `dir`, read only. `file` is the
    /// configuration file the live node was given (its presets and floors), so
    /// that the same search means the same on both sides.
    ///
    /// # Errors
    ///
    /// The configuration cannot be read, or the catalog cannot be served.
    pub(super) async fn start(
        dir: &Path,
        name: &str,
        file: Option<&Path>,
        threads: usize,
    ) -> Result<Self, String> {
        let began = Instant::now();
        let mut config = Config::serving(dir, file)?;
        let (admin, search) = (token()?, token()?);
        let (write, metrics) = (token()?, token()?);
        config.tokens = Some(TokenSource::Fixed(Tokens::of(&[
            (Role::Admin, &admin),
            (Role::Search, &search),
            (Role::Write, &write),
            (Role::Metrics, &metrics),
        ])?));
        config.log = Log::off();
        config.search_threads = threads.max(1);
        config.queue = 64;
        config.deadline = DEADLINE;
        config.poll = Duration::from_secs(3600);
        let node = Node::start(config).await?;
        let router = node.router();
        Ok(Self {
            node,
            router,
            admin,
            search,
            name: name.to_owned(),
            started_in: began.elapsed(),
        })
    }

    /// Stop the node.
    pub(super) async fn stop(self) {
        self.node.stop().await;
    }

    /// The router's answer to `request`. A router's service never fails: what goes
    /// wrong is a status.
    async fn call(&self, request: Request<Body>) -> Response<Body> {
        let mut router = self.router.clone();
        let ready = std::future::poll_fn(|cx| {
            <Router as Service<Request<Body>>>::poll_ready(&mut router, cx)
        })
        .await;
        let Ok(()) = ready;
        match router.call(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        }
    }
}

impl Side for Local {
    fn name(&self) -> String {
        self.name.clone()
    }

    async fn digests(&self, threads: usize) -> Result<Lines, String> {
        let request = Request::builder()
            .uri(format!(
                "/v1/admin/digests?threads={}",
                threads.clamp(1, 64)
            ))
            .header("authorization", format!("Bearer {}", self.admin))
            .body(Body::empty())
            .map_err(|e| e.to_string())?;
        let response = self.call(request).await;
        if response.status() != 200 {
            return Err(format!("the digests answered {}", response.status()));
        }
        Ok(lines(response.into_body(), DIGEST_WAIT))
    }

    async fn search(&self, body: &[u8], query: &str) -> Result<Answer, String> {
        let request = Request::builder()
            .method("POST")
            .uri(format!("/v1/search{query}"))
            .header("authorization", format!("Bearer {}", self.search))
            .body(Body::from(body.to_vec()))
            .map_err(|e| e.to_string())?;
        let response = self.call(request).await;
        let status = response.status().as_u16();
        let bytes = response
            .into_body()
            .collect()
            .await
            .map_err(|e| e.to_string())?
            .to_bytes();
        let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        let lsn = body.get("lsn").and_then(Value::as_u64);
        Ok(Answer { status, body, lsn })
    }
}
