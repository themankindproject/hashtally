//! The live node a drill compares with, reached as any caller reaches it: over
//! TLS 1.3 with a bearer token. There is no other way to speak to it, and this
//! client does not have one: a URL that is not `https` is refused.

use std::fmt;
use std::path::Path;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::Request;
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::client::legacy::Client as HyperClient;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use rustls::{ClientConfig, RootCertStore};
use serde_json::Value;

use super::compare::{Answer, DIGEST_WAIT, Lines, Side, lines};
use crate::tls::{certificates, provider};

/// A secret that is never written out.
#[derive(Clone)]
pub struct Secret(pub String);

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(..)")
    }
}

/// How the live node is reached.
#[derive(Clone, Debug)]
pub struct FollowerConfig {
    /// Its address, `https://host:port`.
    pub url: String,
    /// The authority its certificate was issued by (PEM); the bundled public roots
    /// without it.
    pub ca: Option<std::path::PathBuf>,
    /// A token of the `admin` role: the digests.
    pub admin_token: Secret,
    /// A token of the `search` role: the searches.
    pub search_token: Secret,
}

/// A request that has not answered in this long has failed.
const REQUEST_WAIT: Duration = Duration::from_secs(120);
const CONNECT_WAIT: Duration = Duration::from_secs(10);
/// The largest answer to a search or to `/status` that is read.
const ANSWER_LIMIT: usize = 16 << 20;

type Client = HyperClient<hyper_rustls::HttpsConnector<HttpConnector>, Full<Bytes>>;

/// The live node.
pub(super) struct Follower {
    client: Client,
    base: String,
    admin: String,
    search: String,
}

impl fmt::Debug for Follower {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Follower")
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}

impl Follower {
    /// A client for the node at `config.url`.
    ///
    /// # Errors
    ///
    /// A URL that is not `https`, or an authority file that cannot be read.
    pub(super) fn new(config: &FollowerConfig) -> Result<Self, String> {
        let base = config.url.trim_end_matches('/').to_owned();
        let uri: hyper::Uri = base
            .parse()
            .map_err(|e| format!("--follower {base:?}: {e}"))?;
        if uri.scheme_str() != Some("https") || uri.host().is_none() {
            return Err(format!(
                "--follower {base:?}: the node speaks TLS only, so the address is https://host:port"
            ));
        }
        let mut http = HttpConnector::new();
        // The TLS connector wraps this one and needs it to take `https` URLs.
        http.enforce_http(false);
        http.set_nodelay(true);
        http.set_connect_timeout(Some(CONNECT_WAIT));
        let builder = HttpsConnectorBuilder::new();
        let builder = match &config.ca {
            Some(ca) => builder.with_tls_config(tls(ca)?),
            None => builder.with_webpki_roots(),
        };
        let https = builder.https_only().enable_http1().wrap_connector(http);
        Ok(Self {
            client: HyperClient::builder(TokioExecutor::new()).build(https),
            base,
            admin: format!("Bearer {}", config.admin_token.0),
            search: format!("Bearer {}", config.search_token.0),
        })
    }

    async fn send(
        &self,
        method: &str,
        path: &str,
        token: Option<&str>,
        body: Bytes,
    ) -> Result<hyper::Response<hyper::body::Incoming>, String> {
        let mut request = Request::builder()
            .method(method)
            .uri(format!("{}{path}", self.base));
        if let Some(token) = token {
            request = request.header("authorization", token);
        }
        let request = request.body(Full::new(body)).map_err(|e| e.to_string())?;
        match tokio::time::timeout(REQUEST_WAIT, self.client.request(request)).await {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(e)) => Err(format!("{}: {}", self.base, source_chain(&e))),
            Err(_) => Err(format!("{}: no answer in {REQUEST_WAIT:?}", self.base)),
        }
    }

    /// What the node says of itself, `GET /status` (no token): its role in the
    /// group, for the verdict.
    pub(super) async fn state(&self) -> Result<Option<String>, String> {
        let response = self.send("GET", "/status", None, Bytes::new()).await?;
        let status = response.status();
        let bytes = read(response).await?;
        if status != 200 {
            return Err(format!("{}: /status answered {status}", self.base));
        }
        let body: Value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        Ok(body
            .pointer("/group/state")
            .and_then(Value::as_str)
            .map(str::to_owned))
    }

    /// The address, for the verdict.
    pub(super) fn url(&self) -> &str {
        &self.base
    }
}

/// The chain of causes of an error, as one line: the client's own message is
/// only "client error (Connect)".
fn source_chain(e: &(dyn std::error::Error + 'static)) -> String {
    let mut text = e.to_string();
    let mut next = e.source();
    while let Some(cause) = next {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        next = cause.source();
    }
    text
}

async fn read(response: hyper::Response<hyper::body::Incoming>) -> Result<Bytes, String> {
    let body = Limited::new(response.into_body(), ANSWER_LIMIT);
    match tokio::time::timeout(REQUEST_WAIT, body.collect()).await {
        Ok(Ok(collected)) => Ok(collected.to_bytes()),
        Ok(Err(e)) => Err(e.to_string()),
        Err(_) => Err("timed out reading the answer".to_owned()),
    }
}

/// TLS 1.3 only, the suites of the node's own ports, trusting `ca` and nothing
/// else.
fn tls(ca: &Path) -> Result<ClientConfig, String> {
    let mut roots = RootCertStore::empty();
    for root in certificates(ca)? {
        roots
            .add(root)
            .map_err(|e| format!("{}: {e}", ca.display()))?;
    }
    Ok(ClientConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| e.to_string())?
        .with_root_certificates(roots)
        .with_no_client_auth())
}

impl Side for Follower {
    fn name(&self) -> String {
        "follower".to_owned()
    }

    async fn digests(&self, threads: usize) -> Result<Lines, String> {
        // A pass that is already running answers 503: it is waited for.
        for _ in 0..120 {
            let response = self
                .send(
                    "GET",
                    &format!("/v1/admin/digests?threads={}", threads.clamp(1, 64)),
                    Some(&self.admin),
                    Bytes::new(),
                )
                .await?;
            match response.status().as_u16() {
                200 => return Ok(lines(response.into_body(), DIGEST_WAIT)),
                503 => tokio::time::sleep(Duration::from_secs(1)).await,
                other => return Err(format!("the digests answered {other}")),
            }
        }
        Err("the node kept answering 503 to the digests".to_owned())
    }

    async fn search(&self, body: &[u8], query: &str) -> Result<Answer, String> {
        let response = self
            .send(
                "POST",
                &format!("/v1/search{query}"),
                Some(&self.search),
                Bytes::copy_from_slice(body),
            )
            .await?;
        let status = response.status().as_u16();
        let bytes = read(response).await?;
        let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        let lsn = body.get("lsn").and_then(Value::as_u64);
        Ok(Answer { status, body, lsn })
    }
}
