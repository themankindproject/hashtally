//! The node's errors, to Sentry.
//!
//! The `error` events of the log (see [`crate::log`]) are the ones that matter:
//! a node that has stopped, a write path that failed, an archive that cannot
//! continue, a drill that failed. With a DSN configured, each of them is also
//! sent to Sentry as an event. Without one this module does nothing and costs
//! nothing: the log's check for it is a null pointer, made only for an error.
//!
//! **A Sentry that is slow or dead must cost the node nothing.** An event is
//! offered to a queue of [`QUEUE`] with `try_send`, by the thread that logs it, and
//! a task of its own sends them one at a time, over the HTTPS client the S3
//! backend already has, each request with its limit of [`SEND_WAIT`]. An event the
//! queue has no room for is dropped and counted (`hashtally_sentry_events_total`);
//! so is one over the limit of each kind of event (a burst of [`BURST`], then one
//! in [`REFILL`]: a fault that repeats is one issue, not a thousand events), and
//! one that arrives while Sentry has said it is receiving too much (a 429 with
//! its `Retry-After`). A node that stops waits at most [`FLUSH`] for what is
//! queued, and only when something is.
//!
//! **What an event holds** is what the log line holds: the name of the event, its
//! fields (numbers, fixed words, the errors of the node's own operations) and
//! the node's number. A log line holds nothing a request carried (see the log's
//! documentation); this module does not rely on that alone: the text of a field
//! is cut at [`FIELD_BYTES`] bytes and every run of [`LONG_RUN`] letters, digits,
//! `-` and `_` in it, which is the shape of a token, a UUID (a reference's key)
//! or a digest, is replaced by `[redacted]`. The node's address and host name are
//! not sent: Sentry is told the node by its number.
//!
//! **The DSN is a secret**, as the tokens are: it is read from a file (`--sentry-dsn-file`)
//! that the deployment writes, never from the command line or the environment,
//! kept in memory as its parts, and never logged or printed: its [`Debug`] says
//! `Dsn(..)`, and an error about the file does not quote it. A DSN that is not
//! one, or a file that cannot be read, stops the node at start, since a node
//! that was meant to report and does not is worse than one that does not start
//! where somebody is looking.

use std::collections::HashMap;
use std::fmt::{self, Write as _};
use std::path::PathBuf;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::atomic::{AtomicU64, AtomicUsize};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use hyper::body::Bytes;
use hyper::{Method, Request};
use ring::rand::{SecureRandom, SystemRandom};
use serde_json::{Map, Value as Json, json};
use tokio::sync::mpsc;

use crate::archive::{HttpClient, ReqBody, https_client};
use crate::log::{Field, Value};

/// Events that wait for the task that sends them.
const QUEUE: usize = 32;

/// How long one request may take, connecting and answering.
const SEND_WAIT: Duration = Duration::from_secs(5);

/// The longest a node waits for its queue to be sent when it stops.
pub(crate) const FLUSH: Duration = Duration::from_secs(1);

/// Events of one kind that are sent in a burst, and how often another is
/// allowed after it.
const BURST: u32 = 5;
const REFILL: Duration = Duration::from_secs(10);

/// The most bytes of the text of a field.
const FIELD_BYTES: usize = 1024;

/// A run of this many characters of a token's alphabet, or more, is not sent.
const LONG_RUN: usize = 32;

/// The longest a Sentry that is refusing us may be waited out, whatever it asks.
const MAX_PAUSE: Duration = Duration::from_mins(15);

/// How long it is waited out when it says nothing of it.
const DEFAULT_PAUSE: Duration = Duration::from_mins(1);

/// What a node is told to report its errors with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SentryConfig {
    /// The file that holds the DSN: the address of the Sentry project and the
    /// key that is allowed to send to it, one line of text.
    pub dsn_file: PathBuf,
    /// What the events say of where they come from: `staging`, `production`.
    pub environment: String,
}

/// A Sentry project's address and key, from its DSN
/// (`https://KEY@HOST/PROJECT`). Not printable: see the module.
#[derive(Clone)]
struct Dsn {
    /// `https` or, for a relay on the same machine, `http`.
    scheme: &'static str,
    /// The host, and the port if there is one.
    authority: String,
    /// What lies between the host and the project's number: nothing for Sentry's
    /// own, a path when it is served under one.
    prefix: String,
    key: String,
    project: String,
}

impl fmt::Debug for Dsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Dsn(..)")
    }
}

impl Dsn {
    /// Parse a DSN. The error says what is wrong and never says what the text was.
    fn parse(text: &str) -> Result<Self, &'static str> {
        let text = text.trim();
        let (scheme, rest) = if let Some(rest) = text.strip_prefix("https://") {
            ("https", rest)
        } else if let Some(rest) = text.strip_prefix("http://") {
            ("http", rest)
        } else {
            return Err("it does not begin with https://");
        };
        let (credentials, rest) = rest.split_once('@').ok_or("it has no key before an @")?;
        // The secret key of an old DSN is not used: the public one is enough.
        let key = credentials.split(':').next().unwrap_or_default();
        let (authority, path) = rest.split_once('/').ok_or("it has no project")?;
        let mut parts: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
        let project = parts.pop().ok_or("it has no project")?;
        let token = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.');
        if key.is_empty() || !key.chars().all(token) {
            return Err("its key is empty or has characters a key does not");
        }
        if project.is_empty() || !project.chars().all(token) {
            return Err("its project is empty or has characters a project's number does not");
        }
        if parts.iter().any(|part| !part.chars().all(token)) {
            return Err("its path has characters a path does not");
        }
        let host = authority
            .rsplit_once(':')
            .map_or(authority, |(host, port)| {
                if port.chars().all(|c| c.is_ascii_digit()) {
                    host
                } else {
                    authority
                }
            });
        if host.is_empty()
            || !host
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '.' | '[' | ']' | ':'))
        {
            return Err("its host is empty or has characters a host does not");
        }
        // Events leave the machine over TLS, or do not leave it at all: a relay
        // on the loopback is the one plain connection.
        if scheme == "http" && !is_loopback(host) {
            return Err(
                "it is http:// to a host that is not on this machine: events go over https",
            );
        }
        Ok(Self {
            scheme,
            authority: authority.to_owned(),
            prefix: if parts.is_empty() {
                String::new()
            } else {
                format!("/{}", parts.join("/"))
            },
            key: key.to_owned(),
            project: project.to_owned(),
        })
    }

    /// Where an envelope is posted.
    fn envelope_url(&self) -> String {
        format!(
            "{}://{}{}/api/{}/envelope/",
            self.scheme, self.authority, self.prefix, self.project
        )
    }
}

/// Whether `host` is this machine's own.
fn is_loopback(host: &str) -> bool {
    let host = host.trim_start_matches('[').trim_end_matches(']');
    host == "localhost" || host == "::1" || host.starts_with("127.")
}

/// A value of a field, owned so that it can wait in the queue.
#[derive(Debug)]
enum Owned {
    Text(String),
    Uint(u64),
    Float(f64),
    Bool(bool),
    Null,
}

impl Owned {
    fn of(value: &Value<'_>) -> Self {
        match *value {
            Value::Str(text) => Self::Text(scrub(text)),
            Value::Uint(n) => Self::Uint(n),
            Value::Float(x) => Self::Float(x),
            Value::Bool(b) => Self::Bool(b),
            Value::Null => Self::Null,
        }
    }

    fn json(&self) -> Json {
        match self {
            Self::Text(text) => json!(text),
            Self::Uint(n) => json!(n),
            Self::Float(x) => json!(x),
            Self::Bool(b) => json!(b),
            Self::Null => Json::Null,
        }
    }
}

/// `text` as it may leave the node: cut at [`FIELD_BYTES`], and without any run of
/// [`LONG_RUN`] or more characters of a token's alphabet (letters, digits, `-`, `_`).
fn scrub(text: &str) -> String {
    let mut out = String::with_capacity(text.len().min(FIELD_BYTES));
    let mut run = 0;
    for (at, c) in text.char_indices() {
        if at >= FIELD_BYTES {
            out.push('…');
            break;
        }
        if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
            run += 1;
            if run == LONG_RUN {
                // The run is already in `out`, less its last character: take it
                // back and say so once.
                let kept = out.len() - (LONG_RUN - 1);
                out.truncate(kept);
                out.push_str("[redacted]");
            } else if run < LONG_RUN {
                out.push(c);
            }
        } else {
            run = 0;
            out.push(c);
        }
    }
    out
}

/// An error event on its way: what happened, when, and what it said.
#[derive(Debug)]
struct Event {
    at: SystemTime,
    name: &'static str,
    fields: Vec<(&'static str, Owned)>,
}

/// What the events came to, for `/metrics`.
#[derive(Debug, Default)]
struct Counts {
    sent: AtomicU64,
    failed: AtomicU64,
    queue_full: AtomicU64,
    rate_limited: AtomicU64,
    paused: AtomicU64,
}

/// A kind of event's allowance: how many it may send now, and when it was last
/// topped up.
#[derive(Debug)]
struct Allowance {
    left: f64,
    at: Instant,
}

/// What the reporting thread and the sending task share.
#[derive(Debug, Default)]
struct Shared {
    counts: Counts,
    /// Events in the queue or being sent.
    pending: AtomicUsize,
    /// Each kind of event's allowance, by its name.
    allowed: Mutex<HashMap<&'static str, Allowance>>,
    /// Until when Sentry has asked not to be sent to, in milliseconds of
    /// `started` plus one; 0 for no such request.
    paused_until: AtomicU64,
}

/// The handle the log reports through: see the module.
#[derive(Debug)]
pub(crate) struct Reporter {
    queue: mpsc::Sender<Event>,
    shared: Arc<Shared>,
    started: Instant,
}

impl Reporter {
    /// Read the DSN of `config` and start the task that sends. Must run inside
    /// a Tokio runtime.
    ///
    /// # Errors
    ///
    /// The file cannot be read, or holds no DSN: the message says which, and never
    /// what the file holds.
    pub(crate) fn start(config: &SentryConfig, node: Option<u64>) -> Result<Arc<Self>, String> {
        let text = std::fs::read_to_string(&config.dsn_file)
            .map_err(|e| format!("--sentry-dsn-file {}: {e}", config.dsn_file.display()))?;
        let dsn = Dsn::parse(&text)
            .map_err(|why| format!("--sentry-dsn-file {}: {why}", config.dsn_file.display()))?;
        Ok(Self::to(&dsn, &config.environment, node, https_client()))
    }

    fn to(dsn: &Dsn, environment: &str, node: Option<u64>, client: HttpClient) -> Arc<Self> {
        let (queue, events) = mpsc::channel(QUEUE);
        let shared = Arc::new(Shared::default());
        let started = Instant::now();
        let sender = Sender {
            client,
            url: dsn.envelope_url(),
            auth: format!(
                "Sentry sentry_version=7, sentry_client=hashtally-server/{}, sentry_key={}",
                env!("CARGO_PKG_VERSION"),
                dsn.key
            ),
            environment: environment.to_owned(),
            node,
            shared: shared.clone(),
            started,
        };
        tokio::spawn(sender.run(events));
        Arc::new(Self {
            queue,
            shared,
            started,
        })
    }

    /// An error event of the log: queue it, or drop it and count why. Never waits.
    pub(crate) fn report(&self, name: &'static str, fields: &[Field<'_>]) {
        let counts = &self.shared.counts;
        if self.paused() {
            counts.paused.fetch_add(1, Relaxed);
            return;
        }
        if !self.allow(name) {
            counts.rate_limited.fetch_add(1, Relaxed);
            return;
        }
        let event = Event {
            at: SystemTime::now(),
            name,
            fields: fields
                .iter()
                .map(|(field, value)| (*field, Owned::of(value)))
                .collect(),
        };
        self.shared.pending.fetch_add(1, Relaxed);
        if self.queue.try_send(event).is_err() {
            self.shared.pending.fetch_sub(1, Relaxed);
            counts.queue_full.fetch_add(1, Relaxed);
        }
    }

    fn paused(&self) -> bool {
        let until = self.shared.paused_until.load(Relaxed);
        until > 0 && self.millis() + 1 < until
    }

    fn millis(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// Whether another event of the kind `name` may go: a burst of [`BURST`], and
    /// then one more each [`REFILL`].
    fn allow(&self, name: &'static str) -> bool {
        let now = Instant::now();
        let mut allowed = self
            .shared
            .allowed
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let one = allowed.entry(name).or_insert(Allowance {
            left: f64::from(BURST),
            at: now,
        });
        let earned = now.saturating_duration_since(one.at).as_secs_f64() / REFILL.as_secs_f64();
        one.left = (one.left + earned).min(f64::from(BURST));
        one.at = now;
        if one.left >= 1.0 {
            one.left -= 1.0;
            true
        } else {
            false
        }
    }

    /// Wait until what is queued is sent or dropped, for `wait` at most: whether
    /// it was.
    pub(crate) async fn flush(&self, wait: Duration) -> bool {
        let by = Instant::now() + wait;
        while self.shared.pending.load(Relaxed) > 0 {
            if Instant::now() >= by {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        true
    }

    /// The reporter's part of `/metrics`.
    pub(crate) fn render(&self, out: &mut String) {
        let counts = &self.shared.counts;
        out.push_str(
            "# HELP hashtally_sentry_events_total Error events of the log, by what became of them: sent to Sentry, failed (Sentry did not take them), or dropped for the queue's room, the limit on each kind of event, or Sentry's own request to be left alone.\n# TYPE hashtally_sentry_events_total counter\n",
        );
        for (outcome, n) in [
            ("sent", &counts.sent),
            ("failed", &counts.failed),
            ("queue_full", &counts.queue_full),
            ("rate_limited", &counts.rate_limited),
            ("paused", &counts.paused),
        ] {
            let _ = writeln!(
                out,
                "hashtally_sentry_events_total{{outcome=\"{outcome}\"}} {}",
                n.load(Relaxed)
            );
        }
    }
}

/// The task that sends.
struct Sender {
    client: HttpClient,
    url: String,
    /// The value of `X-Sentry-Auth`: it holds the key.
    auth: String,
    environment: String,
    node: Option<u64>,
    shared: Arc<Shared>,
    started: Instant,
}

impl Sender {
    async fn run(self, mut events: mpsc::Receiver<Event>) {
        while let Some(event) = events.recv().await {
            self.send(&event).await;
            self.shared.pending.fetch_sub(1, Relaxed);
        }
    }

    async fn send(&self, event: &Event) {
        let counts = &self.shared.counts;
        let until = self.shared.paused_until.load(Relaxed);
        let millis = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
        if until > 0 && millis + 1 < until {
            counts.paused.fetch_add(1, Relaxed);
            return;
        }
        let Some(body) = self.envelope(event) else {
            counts.failed.fetch_add(1, Relaxed);
            return;
        };
        let request = Request::builder()
            .method(Method::POST)
            .uri(&self.url)
            .header("content-type", "application/x-sentry-envelope")
            .header("x-sentry-auth", &self.auth)
            .body(ReqBody::Whole(Bytes::from(body)));
        let Ok(request) = request else {
            counts.failed.fetch_add(1, Relaxed);
            return;
        };
        match tokio::time::timeout(SEND_WAIT, self.client.request(request)).await {
            Ok(Ok(response)) if response.status().is_success() => {
                counts.sent.fetch_add(1, Relaxed);
            }
            Ok(Ok(response)) => {
                counts.failed.fetch_add(1, Relaxed);
                if response.status().as_u16() == 429 {
                    let wait = response
                        .headers()
                        .get("retry-after")
                        .and_then(|value| value.to_str().ok())
                        .and_then(|value| value.trim().parse::<u64>().ok())
                        .map_or(DEFAULT_PAUSE, Duration::from_secs)
                        .min(MAX_PAUSE);
                    let now = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
                    let wait = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX);
                    self.shared
                        .paused_until
                        .store(now.saturating_add(wait).saturating_add(1), Relaxed);
                }
            }
            Ok(Err(_)) | Err(_) => {
                counts.failed.fetch_add(1, Relaxed);
            }
        }
    }

    /// The envelope of `event`: a header line, an item header and the event.
    fn envelope(&self, event: &Event) -> Option<Vec<u8>> {
        let mut id = [0u8; 16];
        SystemRandom::new().fill(&mut id).ok()?;
        let id = id.iter().fold(String::with_capacity(32), |mut hex, byte| {
            let _ = write!(hex, "{byte:02x}");
            hex
        });
        let seconds = event
            .at
            .duration_since(UNIX_EPOCH)
            .map_or(0.0, |since| since.as_secs_f64());
        let mut extra = Map::new();
        for (name, value) in &event.fields {
            extra.insert((*name).to_owned(), value.json());
        }
        let mut tags = Map::new();
        tags.insert("event".to_owned(), json!(event.name));
        if let Some(node) = self.node {
            tags.insert("node".to_owned(), json!(node.to_string()));
        }
        // What went wrong, as the node names it, tells one issue from another.
        let cause = event.fields.iter().find_map(|(name, value)| match value {
            Owned::Text(text) if *name == "cause" => Some(text.as_str()),
            _ => None,
        });
        if let Some(cause) = cause {
            tags.insert("cause".to_owned(), json!(cause));
        }
        let version = env!("CARGO_PKG_VERSION");
        let payload = json!({
            "event_id": id,
            "timestamp": seconds,
            "platform": "other",
            "level": "error",
            "logger": "hashtally",
            "message": { "formatted": event.name },
            "release": format!("hashtally-server@{version}"),
            "environment": self.environment,
            "server_name": self.node.map_or_else(|| "node".to_owned(), |node| format!("node-{node}")),
            "tags": tags,
            "extra": extra,
            "fingerprint": cause.map_or_else(|| vec![event.name], |cause| vec![event.name, cause]),
            "sdk": { "name": "hashtally-server", "version": version },
        });
        let payload = serde_json::to_vec(&payload).ok()?;
        let header =
            json!({ "event_id": id, "sdk": { "name": "hashtally-server", "version": version } });
        let item = json!({ "type": "event", "length": payload.len() });
        let mut body = Vec::with_capacity(payload.len() + 200);
        for line in [header.to_string(), item.to_string()] {
            body.extend_from_slice(line.as_bytes());
            body.push(b'\n');
        }
        body.extend_from_slice(&payload);
        body.push(b'\n');
        Some(body)
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;
    use crate::log::Log;

    #[test]
    fn a_dsn_is_read_and_never_shown() {
        let dsn = Dsn::parse("https://abc123@o1.ingest.example.com/4500\n").unwrap();
        assert_eq!(
            dsn.envelope_url(),
            "https://o1.ingest.example.com/api/4500/envelope/"
        );
        assert_eq!(format!("{dsn:?}"), "Dsn(..)");
        let dsn = Dsn::parse("https://k:oldsecret@sentry.internal:9000/errors/7").unwrap();
        assert_eq!(
            dsn.envelope_url(),
            "https://sentry.internal:9000/errors/api/7/envelope/"
        );
        assert_eq!(dsn.key, "k", "the secret key of an old DSN is not kept");
        // A relay on this machine may be plain.
        assert!(Dsn::parse("http://k@127.0.0.1:3000/1").is_ok());
        assert!(Dsn::parse("http://k@localhost/1").is_ok());
        for (bad, why) in [
            ("", "https://"),
            ("ftp://k@h/1", "https://"),
            ("https://h/1", "@"),
            ("https://@h/1", "key"),
            ("https://k@h", "project"),
            ("https://k@h/", "project"),
            ("https://k@/1", "host"),
            ("https://k@h/1 2", "project"),
            ("http://k@sentry.example.com/1", "https"),
        ] {
            let error = Dsn::parse(bad).unwrap_err();
            assert!(error.contains(why), "{bad:?}: {error}");
            assert!(
                !error.contains(bad) || bad.is_empty(),
                "the text is quoted: {error}"
            );
        }
    }

    #[test]
    fn what_looks_like_a_token_or_a_key_is_not_sent() {
        let token = "Ptd0DUwVcN6vJ8aW3hNqZgYHuFTLKcm1x9";
        let uuid = "123e4567-e89b-12d3-a456-426614174000";
        let digest = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";
        let said = scrub(&format!(
            "no {token} and {uuid} and {digest}, only 31 chars: abcdefghijklmnopqrstuvwxyz01234"
        ));
        assert!(
            !said.contains(token) && !said.contains(uuid) && !said.contains(digest),
            "{said}"
        );
        assert_eq!(said.matches("[redacted]").count(), 3, "{said}");
        assert!(
            said.contains("abcdefghijklmnopqrstuvwxyz01234"),
            "31 characters are not a token"
        );
        // A path of the node's own is not one: its slashes and dots break the run.
        let path = "/data/store/segments/seg-0000002a.afs: No space left on device";
        assert_eq!(scrub(path), path);
        // Long text is cut on a character.
        let long = "é ".repeat(FIELD_BYTES);
        let cut = scrub(&long);
        assert!(
            cut.len() <= FIELD_BYTES + 4 && cut.ends_with('…'),
            "{}",
            cut.len()
        );
    }

    /// A server that answers every request with `status` (and `extra` header
    /// lines) after `delay`, and keeps what it was sent.
    struct Fake {
        addr: SocketAddr,
        got: Arc<Mutex<Vec<(String, String)>>>,
    }

    impl Fake {
        async fn start(status: &'static str, extra: &'static str, delay: Duration) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let got: Arc<Mutex<Vec<(String, String)>>> = Arc::default();
            let kept = got.clone();
            tokio::spawn(async move {
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        return;
                    };
                    let kept = kept.clone();
                    tokio::spawn(async move {
                        let mut seen = Vec::new();
                        let mut chunk = [0u8; 4096];
                        loop {
                            let Ok(n) = stream.read(&mut chunk).await else {
                                return;
                            };
                            if n == 0 {
                                return;
                            }
                            seen.extend_from_slice(&chunk[..n]);
                            let text = String::from_utf8_lossy(&seen).into_owned();
                            let Some((head, body)) = text.split_once("\r\n\r\n") else {
                                continue;
                            };
                            let length = head
                                .lines()
                                .find_map(|l| {
                                    l.to_ascii_lowercase()
                                        .strip_prefix("content-length: ")
                                        .map(str::to_owned)
                                })
                                .and_then(|n| n.trim().parse::<usize>().ok())
                                .unwrap_or(0);
                            if body.len() < length {
                                continue;
                            }
                            kept.lock()
                                .unwrap()
                                .push((head.to_owned(), body.to_owned()));
                            tokio::time::sleep(delay).await;
                            let answer = format!(
                                "HTTP/1.1 {status}\r\ncontent-length: 2\r\n{extra}connection: close\r\n\r\n{{}}"
                            );
                            let _ = stream.write_all(answer.as_bytes()).await;
                            return;
                        }
                    });
                }
            });
            Self { addr, got }
        }

        fn reporter(&self, node: Option<u64>) -> Arc<Reporter> {
            let dsn = Dsn::parse(&format!("http://publickey@{}/42", self.addr)).unwrap();
            Reporter::to(&dsn, "staging", node, https_client())
        }

        fn events(&self) -> usize {
            self.got.lock().unwrap().len()
        }
    }

    fn count(reporter: &Reporter, which: fn(&Counts) -> &AtomicU64) -> u64 {
        which(&reporter.shared.counts).load(Relaxed)
    }

    /// An error of the log reaches Sentry as an event, and nothing else of the
    /// log does; the event says the node by its number, holds what the line held
    /// and no key or token that was in it.
    #[tokio::test]
    async fn an_error_of_the_log_is_an_event_and_a_warning_is_not() {
        let fake = Fake::start("200 OK", "", Duration::ZERO).await;
        let reporter = fake.reporter(Some(2));
        let log = Log::off().with_errors(reporter.clone());
        let token = "Ptd0DUwVcN6vJ8aW3hNqZgYHuFTLKcm1x9";
        let key = "123e4567-e89b-12d3-a456-426614174000";
        log.warn("slow_search", &[("rows", 5u64.into())]);
        log.info("ready", &[("ready", true.into())]);
        log.error(
            "write_failed",
            &[
                ("stage", "group".into()),
                ("cause", "log".into()),
                (
                    "error",
                    format!("key {key}: authorization Bearer {token}")
                        .as_str()
                        .into(),
                ),
                ("lsn", 77u64.into()),
            ],
        );
        assert!(reporter.flush(Duration::from_secs(10)).await);
        assert_eq!(fake.events(), 1, "the error and nothing else");
        let (head, body) = fake.got.lock().unwrap()[0].clone();
        assert!(
            head.starts_with("POST /api/42/envelope/ HTTP/1.1"),
            "{head}"
        );
        assert!(
            head.to_lowercase()
                .contains("x-sentry-auth: sentry sentry_version=7"),
            "{head}"
        );
        assert!(head.contains("sentry_key=publickey"), "{head}");
        let lines: Vec<&str> = body.lines().collect();
        assert_eq!(lines.len(), 3, "{body}");
        let item: Json = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(item["type"], "event");
        assert_eq!(item["length"], lines[2].len());
        let event: Json = serde_json::from_str(lines[2]).unwrap();
        assert_eq!(event["level"], "error");
        assert_eq!(event["environment"], "staging");
        assert_eq!(event["server_name"], "node-2");
        assert_eq!(event["message"]["formatted"], "write_failed");
        assert_eq!(event["tags"]["node"], "2");
        assert_eq!(event["tags"]["cause"], "log");
        assert_eq!(event["extra"]["lsn"], 77);
        assert_eq!(event["extra"]["stage"], "group");
        assert_eq!(event["fingerprint"], json!(["write_failed", "log"]));
        assert!(
            lines[0].contains(event["event_id"].as_str().unwrap()),
            "{body}"
        );
        for secret in [token, key, "127.0.0.1"] {
            assert!(!body.contains(secret), "{secret} left the node: {body}");
        }
        assert_eq!(count(&reporter, |c| &c.sent), 1);
        let mut metrics = String::new();
        log.render_metrics(&mut metrics);
        assert!(
            metrics.contains("hashtally_sentry_events_total{outcome=\"sent\"} 1\n"),
            "{metrics}"
        );
    }

    /// A Sentry that never answers, and one that is not there, cost the thread
    /// that logs nothing: the queue fills, the rest is dropped and counted, and a
    /// flush gives up when it is told to.
    #[tokio::test]
    async fn a_sentry_that_does_not_answer_costs_the_node_nothing() {
        const KINDS: [&str; 6] = ["a", "b", "c", "d", "e", "f"];
        let fake = Fake::start("200 OK", "", Duration::from_secs(3600)).await;
        let reporter = fake.reporter(None);
        let log = Log::off().with_errors(reporter.clone());
        let began = Instant::now();
        // Many kinds, so that the limit on each does not drop them first.
        for round in 0..2_000u64 {
            for kind in KINDS {
                log.error(kind, &[("round", round.into())]);
            }
        }
        let took = began.elapsed();
        assert!(took < Duration::from_secs(1), "12,000 errors took {took:?}");
        let dropped = count(&reporter, |c| &c.queue_full) + count(&reporter, |c| &c.rate_limited);
        assert!(dropped > 11_900, "{dropped} dropped");
        assert!(
            count(&reporter, |c| &c.queue_full) > 0 || count(&reporter, |c| &c.rate_limited) > 0
        );
        let flushing = Instant::now();
        assert!(!reporter.flush(Duration::from_millis(100)).await);
        assert!(flushing.elapsed() < Duration::from_secs(1));
        // Nothing listens at all.
        let dead = Dsn::parse("http://k@127.0.0.1:9/1").unwrap();
        let reporter = Reporter::to(&dead, "staging", None, https_client());
        Log::off().with_errors(reporter.clone()).error("x", &[]);
        assert!(
            reporter.flush(Duration::from_secs(10)).await,
            "a refused connection ends at once"
        );
        assert_eq!(count(&reporter, |c| &c.failed), 1);
        assert_eq!(count(&reporter, |c| &c.sent), 0);
    }

    /// Each kind of event has a burst and then a trickle; another kind is not
    /// held back by it.
    #[tokio::test]
    async fn a_fault_that_repeats_is_a_few_events_not_a_thousand() {
        let fake = Fake::start("200 OK", "", Duration::ZERO).await;
        let reporter = fake.reporter(None);
        let log = Log::off().with_errors(reporter.clone());
        for _ in 0..100 {
            log.error("archive_log_failed", &[("cause", "archive".into())]);
        }
        log.error("node_failed", &[("cause", "wal".into())]);
        assert!(reporter.flush(Duration::from_secs(10)).await);
        assert_eq!(fake.events(), BURST as usize + 1);
        assert_eq!(
            count(&reporter, |c| &c.rate_limited),
            100 - u64::from(BURST)
        );
    }

    /// A Sentry that says it has had enough is left alone for as long as it asks.
    #[tokio::test]
    async fn a_429_pauses_the_sending_for_the_time_it_asks() {
        let fake = Fake::start(
            "429 Too Many Requests",
            "retry-after: 1\r\n",
            Duration::ZERO,
        )
        .await;
        let reporter = fake.reporter(None);
        let log = Log::off().with_errors(reporter.clone());
        log.error("first", &[]);
        assert!(reporter.flush(Duration::from_secs(10)).await);
        assert_eq!(fake.events(), 1);
        assert_eq!(count(&reporter, |c| &c.failed), 1);
        log.error("second", &[]);
        assert!(reporter.flush(Duration::from_secs(10)).await);
        assert_eq!(fake.events(), 1, "left alone");
        assert_eq!(count(&reporter, |c| &c.paused), 1);
        tokio::time::sleep(Duration::from_millis(1100)).await;
        log.error("third", &[]);
        assert!(reporter.flush(Duration::from_secs(10)).await);
        assert_eq!(fake.events(), 2, "asked again when the time was up");
    }

    #[tokio::test]
    async fn a_dsn_file_that_is_not_good_stops_the_start_and_is_not_quoted() {
        let dir = std::env::temp_dir().join(format!("hashtally-sentry-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("dsn");
        std::fs::write(&file, "https://key@example.com/\n").unwrap();
        let config = SentryConfig {
            dsn_file: file.clone(),
            environment: "staging".into(),
        };
        let error = Reporter::start(&config, None).unwrap_err();
        assert!(
            error.contains("project") && !error.contains("key@example"),
            "{error}"
        );
        let missing = SentryConfig {
            dsn_file: dir.join("nope"),
            environment: "staging".into(),
        };
        assert!(
            Reporter::start(&missing, None)
                .unwrap_err()
                .contains("nope")
        );
        std::fs::write(&file, "https://key@example.com/1\n").unwrap();
        assert!(Reporter::start(&config, Some(1)).is_ok());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
