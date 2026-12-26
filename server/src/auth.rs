//! Who may call what: bearer tokens in four roles.
//!
//! A caller sends `authorization: Bearer <token>`, and every route that is not open takes
//! one role: **search** (`POST /v1/search`, `GET /v1/refs/{key}`), **write** (`PUT`
//! and `DELETE /v1/refs/{key}`, `POST /v1/refs:batch`), **admin** (everything under
//! `/v1/admin`, the reference digests and the membership of the group included)
//! and **metrics** (`/metrics`). A role is exactly itself: a token of one role is
//! refused on the routes of another, with 403, so that a leaked search token
//! cannot write. `/healthz`, `/readyz` and `/status` take no token. No token, one that
//! is not the `Bearer <token>` form and one the node does not know are 401.
//!
//! **Two tokens a role** are valid at once, so that a rotation never cuts a
//! caller off: add the new token as the second, move the callers, then drop the
//! old one. The tokens are read from one file (`--tokens`; see [`Tokens::parse`]
//! for its lines), which the node looks at again every few seconds and on
//! `SIGHUP`, so a rotation needs no restart. A file that does not parse is
//! refused as a whole and the node goes on with the tokens it has.
//!
//! **What is kept.** Only the SHA-256 of each token, never the token: a
//! dump of the node's memory holds nothing a caller could present. A request's
//! token is hashed and the hash compared with every stored hash, all of them,
//! in constant time (`subtle`'s `ct_eq`): how long a refusal takes
//! says nothing about how near the token came. Tokens are long random
//! strings, so a bare hash is enough; a short or guessable one is refused when
//! the file is read (32 characters at least).
//!
//! **What is logged.** The role, and only the role: a line that a request
//! causes names the role of its token (a fixed word of this file), never the
//! token, and no line names an address. Refusals are counted for `/metrics`
//! and logged at most once a second, with how many the line stands for.

use std::fmt;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use arc_swap::ArcSwap;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::Next;
use axum::response::Response;
use ring::digest::{SHA256, digest};
use subtle::ConstantTimeEq;

use crate::config::{Config, TokenSource};
use crate::http::error;
use crate::log::{Log, Value};

/// What a token may be used for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Role {
    /// Searches, and lookups of a reference by key.
    Search,
    /// Upserts, removals and batches.
    Write,
    /// Operations: the reference digests and the membership of the group.
    Admin,
    /// `/metrics`.
    Metrics,
}

impl Role {
    /// Every role, in the order the tokens file and the metrics list them.
    pub const ALL: [Self; 4] = [Self::Search, Self::Write, Self::Admin, Self::Metrics];

    /// The word for it in the tokens file, in logs and in metrics.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Search => "search",
            Self::Write => "write",
            Self::Admin => "admin",
            Self::Metrics => "metrics",
        }
    }

    /// The role a word names.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|role| role.name() == name)
    }
}

/// The fewest characters of a token: 32 (`openssl rand -base64 24` gives 32).
pub const MIN_TOKEN: usize = 32;

/// The most characters of a token. A request's token past it is not hashed.
pub const MAX_TOKEN: usize = 256;

/// Tokens of one role that are valid at once.
pub const MAX_PER_ROLE: usize = 2;

/// One valid token: the hash of it, and the requests that have presented it
/// since the tokens were loaded. Each on a cache line of its own, as the
/// histograms are: threads that authorize count into neighbours.
#[repr(align(64))]
struct Entry {
    role: Role,
    hash: [u8; 32],
    used: AtomicU64,
}

/// The tokens that are valid: up to [`MAX_PER_ROLE`] for each role, as hashes.
pub struct Tokens {
    entries: Vec<Entry>,
}

impl Clone for Tokens {
    /// The same tokens, their counts of requests at zero.
    fn clone(&self) -> Self {
        Self {
            entries: self
                .entries
                .iter()
                .map(|e| Entry {
                    role: e.role,
                    hash: e.hash,
                    used: AtomicU64::new(0),
                })
                .collect(),
        }
    }
}

impl fmt::Debug for Tokens {
    /// How many tokens each role has: nothing that identifies one.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut counts = f.debug_struct("Tokens");
        for role in Role::ALL {
            counts.field(role.name(), &self.count(role));
        }
        counts.finish()
    }
}

/// The SHA-256 of `token`.
fn hash(token: &[u8]) -> [u8; 32] {
    let mut out = [0; 32];
    out.copy_from_slice(digest(&SHA256, token).as_ref());
    out
}

/// Whether `token` is made of the characters of a bearer token (RFC 6750:
/// letters, digits and `-._~+/`, then any `=`), so that it is one header word that no
/// log line has to escape.
fn is_token68(token: &[u8]) -> bool {
    let end = token
        .iter()
        .rposition(|&b| b != b'=')
        .map_or(0, |at| at + 1);
    end > 0
        && token[..end]
            .iter()
            .all(|&b| b.is_ascii_alphanumeric() || b"-._~+/".contains(&b))
}

impl Tokens {
    /// Read the tokens of a file's text: a line is a role, white space and a
    /// token; empty lines and lines that start with `#` are not read. Every role
    /// has one token or two, and no token is listed twice. The error names the
    /// line and what is wrong with it, never the token.
    ///
    /// ```text
    /// # a rotation in progress: the old token and the new one
    /// search  Ptd0DUwVcN6vJ8aW3hNqZgYHuFTLKcm1
    /// search  b2fK5w9Jt3EoaQz7XnLyUvM0dRiGCh4p
    /// write   mQ8sLx2pVbNfD6yKtJ3uWaRcHeZ9oG1i
    /// admin   Zc7YrTn4XwVqLk2oMs9PbJhUfAe3dG5i
    /// metrics R1tWz8KbNxQy4LcVo6SdJmFh2UaEg7pP
    /// ```
    ///
    /// # Errors
    ///
    /// The first thing wrong with the text, as a message.
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut entries: Vec<Entry> = Vec::new();
        let mut lines: Vec<usize> = Vec::new();
        for (at, line) in text.lines().enumerate() {
            let (n, line) = (at + 1, line.trim());
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let mut words = line.split_whitespace();
            let (Some(role), Some(token), None) = (words.next(), words.next(), words.next()) else {
                return Err(format!("line {n}: a line is a role and a token"));
            };
            let role = Role::from_name(role).ok_or_else(|| {
                format!("line {n}: the first word is not a role (search, write, admin, metrics)")
            })?;
            let token = token.as_bytes();
            if token.len() < MIN_TOKEN {
                return Err(format!(
                    "line {n}: a token has {MIN_TOKEN} characters at least"
                ));
            }
            if token.len() > MAX_TOKEN {
                return Err(format!(
                    "line {n}: a token has {MAX_TOKEN} characters at most"
                ));
            }
            if !is_token68(token) {
                return Err(format!(
                    "line {n}: a token is letters, digits and - . _ ~ + / only"
                ));
            }
            let hash = hash(token);
            if let Some(same) = entries.iter().position(|e| e.hash == hash) {
                return Err(format!(
                    "line {n}: the same token as on line {}",
                    lines[same]
                ));
            }
            if entries.iter().filter(|e| e.role == role).count() == MAX_PER_ROLE {
                return Err(format!(
                    "line {n}: more than {MAX_PER_ROLE} tokens for the role {}",
                    role.name()
                ));
            }
            entries.push(Entry {
                role,
                hash,
                used: AtomicU64::new(0),
            });
            lines.push(n);
        }
        let tokens = Self { entries };
        for role in Role::ALL {
            if tokens.count(role) == 0 {
                return Err(format!("no token for the role {}", role.name()));
            }
        }
        Ok(tokens)
    }

    /// Tokens from the words a test or a program that embeds the node has,
    /// the same checks as [`Tokens::parse`] made.
    ///
    /// # Errors
    ///
    /// The first token that is not one, or a role left without.
    pub fn of(list: &[(Role, &str)]) -> Result<Self, String> {
        let mut text = String::new();
        for (role, token) in list {
            text.push_str(role.name());
            text.push(' ');
            text.push_str(token);
            text.push('\n');
        }
        Self::parse(&text)
    }

    /// How many tokens `role` has.
    #[must_use]
    pub fn count(&self, role: Role) -> usize {
        self.entries.iter().filter(|e| e.role == role).count()
    }

    /// The role of `token`, or `None` if it is none of the tokens. The hash of
    /// the token is compared with the hash of every token, none skipped, so that
    /// the time taken is the same for any token that is not valid; nothing
    /// branches on a comparison until all are made.
    #[must_use]
    pub fn role_of(&self, token: &[u8]) -> Option<Role> {
        if token.len() > MAX_TOKEN {
            return None;
        }
        let hash = hash(token);
        let mut found = 0u8;
        for (at, entry) in self.entries.iter().enumerate() {
            let same = hash[..].ct_eq(&entry.hash[..]).unwrap_u8();
            // Entries are at most 8: the index fits a byte, 0 meaning none.
            found |= same * (at as u8 + 1);
        }
        let entry = self.entries.get(usize::from(found).checked_sub(1)?)?;
        entry.used.fetch_add(1, Relaxed);
        Some(entry.role)
    }
}

/// Why a request was refused.
#[derive(Clone, Copy, Debug)]
enum Denied {
    /// No `authorization` header.
    Missing,
    /// A header that is not `Bearer <token>`, or several.
    Malformed,
    /// A token the node does not have.
    Unknown,
    /// A token of another role.
    Forbidden,
}

impl Denied {
    const ALL: [Self; 4] = [
        Self::Missing,
        Self::Malformed,
        Self::Unknown,
        Self::Forbidden,
    ];

    const fn name(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::Malformed => "malformed",
            Self::Unknown => "unknown",
            Self::Forbidden => "forbidden",
        }
    }
}

/// What the credentials did, for `/metrics`: refusals, reloads and, from the
/// listener, handshakes.
#[derive(Debug, Default)]
pub(crate) struct Stats {
    denied: [AtomicU64; 4],
    /// Reloads of the tokens and of the certificate: took, did not.
    reloads: [[AtomicU64; 2]; 2],
    /// When the tokens and the certificate in use were read, seconds since
    /// the epoch.
    loaded: [AtomicU64; 2],
    /// TLS handshakes of the client port: completed, failed, timed out, and
    /// connections shed for want of room.
    pub(crate) handshakes: [AtomicU64; 4],
}

/// Which credentials a reload is about.
#[derive(Clone, Copy, Debug)]
pub(crate) enum What {
    Tokens,
    Certificate,
}

impl What {
    const fn name(self) -> &'static str {
        match self {
            Self::Tokens => "tokens",
            Self::Certificate => "certificate",
        }
    }
}

/// How a handshake ended, as the counters have it.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Handshake {
    Done = 0,
    Failed = 1,
    TimedOut = 2,
    Shed = 3,
}

impl Stats {
    pub(crate) fn handshake(&self, how: Handshake) {
        self.handshakes[how as usize].fetch_add(1, Relaxed);
    }

    /// A reload of `what` ended; `took` if it changed what is in use.
    pub(crate) fn reloaded(&self, what: What, took: bool) {
        self.reloads[what as usize][usize::from(!took)].fetch_add(1, Relaxed);
        if took {
            self.stamp(what);
        }
    }

    /// `what` has just been read, at start or by a reload.
    pub(crate) fn stamp(&self, what: What) {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        self.loaded[what as usize].store(now, Relaxed);
    }
}

/// How often at most a line of one kind is logged: once a second, with a
/// count of the ones it stands for.
const LOG_EVERY_MS: u64 = 1000;

/// A limit on how often a line is logged: refusals and failed handshakes can
/// come as fast as someone sends them.
#[derive(Debug)]
struct Limiter {
    started: Instant,
    /// When a line was last logged, in ms after `started` plus one; 0 for never.
    logged: AtomicU64,
    /// What happened since, which the next line stands for.
    unlogged: AtomicU64,
}

impl Limiter {
    fn new() -> Self {
        Self {
            started: Instant::now(),
            logged: AtomicU64::new(0),
            unlogged: AtomicU64::new(0),
        }
    }

    /// Whether a line may be logged now, and if so how many events the ones
    /// it follows were.
    fn allow(&self) -> Option<u64> {
        let at = u64::try_from(self.started.elapsed().as_millis())
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        let last = self.logged.load(Relaxed);
        if (last != 0 && at < last.saturating_add(LOG_EVERY_MS))
            || self
                .logged
                .compare_exchange(last, at, Relaxed, Relaxed)
                .is_err()
        {
            self.unlogged.fetch_add(1, Relaxed);
            return None;
        }
        Some(self.unlogged.swap(0, Relaxed))
    }
}

/// What was last made of a set of credential files, so that files that have
/// not changed are not read into anything again, and a failure that goes on is
/// said once.
#[derive(Debug)]
pub(crate) struct Watch {
    seen: Mutex<Seen>,
}

#[derive(Debug)]
struct Seen {
    /// The hash of the files' text as last read, applied or refused.
    files: [u8; 32],
    /// The message of the last failure.
    failure: Option<String>,
}

impl Watch {
    /// A watch on files whose text is `files`, as just read and in force.
    pub(crate) fn new(files: &[Vec<u8>]) -> Self {
        Self {
            seen: Mutex::new(Seen {
                files: fingerprint(files),
                failure: None,
            }),
        }
    }

    fn seen(&self) -> std::sync::MutexGuard<'_, Seen> {
        self.seen.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A hash of the text of several files, each by its length and its bytes.
fn fingerprint(files: &[Vec<u8>]) -> [u8; 32] {
    let mut context = ring::digest::Context::new(&SHA256);
    for file in files {
        context.update(&(file.len() as u64).to_le_bytes());
        context.update(file);
    }
    let mut out = [0; 32];
    out.copy_from_slice(context.finish().as_ref());
    out
}

/// The node's access control: the tokens in force, and what is told of them.
#[derive(Debug)]
pub(crate) struct Auth {
    tokens: ArcSwap<Tokens>,
    /// The tokens file and what was last made of it; none for tokens given
    /// in the configuration.
    watched: Option<(PathBuf, Watch)>,
    pub(crate) stats: Stats,
    pub(crate) log: Log,
    denials: Limiter,
    handshakes: Limiter,
}

impl Auth {
    /// The tokens `config` names, read now.
    ///
    /// # Errors
    ///
    /// The node has no tokens, or its file cannot be read or does not parse.
    pub(crate) fn new(config: &Config) -> Result<Self, String> {
        let (tokens, watched) = match &config.tokens {
            None => {
                return Err(
                    "the node has no tokens: --tokens FILE is needed (no route is open to anyone \
                     who has the address, bar /healthz, /readyz and /status)"
                        .into(),
                );
            }
            Some(TokenSource::Fixed(tokens)) => (tokens.clone(), None),
            Some(TokenSource::File(path)) => {
                let bytes = fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
                let tokens = parse(&bytes).map_err(|e| format!("{}: {e}", path.display()))?;
                let watch = Watch::new(&[bytes]);
                (tokens, Some((path.clone(), watch)))
            }
        };
        let stats = Stats::default();
        stats.stamp(What::Tokens);
        stats.stamp(What::Certificate);
        Ok(Self {
            tokens: ArcSwap::from_pointee(tokens),
            watched,
            stats,
            log: config.log.clone(),
            denials: Limiter::new(),
            handshakes: Limiter::new(),
        })
    }

    /// Read the tokens file again, and put what it holds in force if it is
    /// not what was last read. `Ok(true)` when the tokens changed. A file that cannot
    /// be read or does not parse changes nothing and is an error, which is
    /// logged (once for as long as it goes on) and counted.
    ///
    /// # Errors
    ///
    /// The message of what is wrong with the file.
    pub(crate) fn reload(&self) -> Result<bool, String> {
        let Some((path, watch)) = &self.watched else {
            return Ok(false);
        };
        self.reload_with(
            What::Tokens,
            watch,
            || {
                fs::read(path)
                    .map(|bytes| vec![bytes])
                    .map_err(|e| format!("{}: {e}", path.display()))
            },
            |files| parse(&files[0]).map_err(|e| format!("{}: {e}", path.display())),
            |tokens| {
                let counts = Role::ALL
                    .iter()
                    .map(|&role| (role.name(), tokens.count(role) as u64))
                    .collect();
                self.tokens.store(Arc::new(tokens));
                counts
            },
        )
    }

    /// The steps of every reload of credentials from files: `read` them, and if
    /// their text is not what `watch` last saw, `build` what they say and, if that
    /// is whole, `apply` it (it returns numbers for the log line). Whatever goes
    /// wrong leaves what is in force as it is, and is counted and logged, a
    /// failure that goes on once.
    pub(crate) fn reload_with<T>(
        &self,
        what: What,
        watch: &Watch,
        read: impl FnOnce() -> Result<Vec<Vec<u8>>, String>,
        build: impl FnOnce(&[Vec<u8>]) -> Result<T, String>,
        apply: impl FnOnce(T) -> Vec<(&'static str, u64)>,
    ) -> Result<bool, String> {
        let files = match read() {
            Ok(files) => files,
            Err(message) => return self.refused(what, watch, None, message),
        };
        let text = fingerprint(&files);
        if watch.seen().files == text {
            return Ok(false);
        }
        match build(&files) {
            Ok(new) => {
                let counts = apply(new);
                let mut seen = watch.seen();
                seen.files = text;
                seen.failure = None;
                drop(seen);
                self.stats.reloaded(what, true);
                let mut fields: Vec<(&'static str, Value<'_>)> = vec![("what", what.name().into())];
                fields.extend(counts.into_iter().map(|(name, n)| (name, n.into())));
                self.log.info("credentials_reloaded", &fields);
                Ok(true)
            }
            Err(message) => self.refused(what, watch, Some(text), message),
        }
    }

    /// A reload that failed: counted, and logged unless it is the failure the
    /// last one was. `text`, if the files were read, is not tried again until
    /// they change.
    fn refused(
        &self,
        what: What,
        watch: &Watch,
        text: Option<[u8; 32]>,
        message: String,
    ) -> Result<bool, String> {
        self.stats.reloaded(what, false);
        let mut seen = watch.seen();
        if let Some(text) = text {
            seen.files = text;
        }
        if seen.failure.as_deref() != Some(message.as_str()) {
            self.log.error(
                "credentials_reload_failed",
                &[
                    ("what", what.name().into()),
                    ("error", message.as_str().into()),
                ],
            );
            seen.failure = Some(message.clone());
        }
        Err(message)
    }

    /// A TLS handshake of the client port that did not finish: counted, and
    /// logged at most once a second.
    pub(crate) fn handshake_failed(&self, how: Handshake, error: &std::io::Error) {
        self.stats.handshake(how);
        if let Some(also) = self.handshakes.allow() {
            self.log.warn(
                "tls_handshake_failed",
                &[
                    (
                        "reason",
                        match how {
                            Handshake::TimedOut => "timeout",
                            _ => "failed",
                        }
                        .into(),
                    ),
                    ("error", crate::log::chain(error).as_str().into()),
                    ("also", also.into()),
                ],
            );
        }
    }

    /// Whether the request, by its headers, may use a route of `needed`. The
    /// refusal is the answer to send.
    pub(crate) fn authorize(&self, needed: Role, headers: &HeaderMap) -> Result<(), Response> {
        let mut values = headers.get_all(header::AUTHORIZATION).iter();
        let Some(value) = values.next() else {
            return Err(self.deny(Denied::Missing, needed, None));
        };
        let Some(token) = values.next().is_none().then(|| bearer(value)).flatten() else {
            return Err(self.deny(Denied::Malformed, needed, None));
        };
        match self.tokens.load().role_of(token) {
            Some(role) if role == needed => Ok(()),
            Some(role) => Err(self.deny(Denied::Forbidden, needed, Some(role))),
            None => Err(self.deny(Denied::Unknown, needed, None)),
        }
    }

    /// Count a refusal, log it if one has not been in the last second, and
    /// make the answer: 401, or 403 for a valid token of another role.
    fn deny(&self, why: Denied, needed: Role, presented: Option<Role>) -> Response {
        self.stats.denied[why as usize].fetch_add(1, Relaxed);
        self.note(why, needed, presented);
        let (status, message) = match why {
            Denied::Missing => (
                StatusCode::UNAUTHORIZED,
                "a token is needed: send it as 'authorization: Bearer <token>'".to_owned(),
            ),
            Denied::Malformed => (
                StatusCode::UNAUTHORIZED,
                "the authorization header is not 'Bearer <token>', once".to_owned(),
            ),
            Denied::Unknown => (
                StatusCode::UNAUTHORIZED,
                "the token is not valid".to_owned(),
            ),
            Denied::Forbidden => (
                StatusCode::FORBIDDEN,
                format!("this route takes a token of the {} role", needed.name()),
            ),
        };
        let mut response = error(status, message);
        if status == StatusCode::UNAUTHORIZED {
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        response
    }

    fn note(&self, why: Denied, needed: Role, presented: Option<Role>) {
        let Some(also) = self.denials.allow() else {
            return;
        };
        self.log.warn(
            "denied",
            &[
                ("reason", why.name().into()),
                ("needed", needed.name().into()),
                (
                    "presented",
                    presented.map_or(Value::Null, |role| Value::Str(role.name())),
                ),
                ("also", also.into()),
            ],
        );
    }

    /// The tokens' and the certificate's part of `/metrics`.
    pub(crate) fn render_metrics(&self, out: &mut String) {
        use std::fmt::Write as _;

        let stats = &self.stats;
        out.push_str(
            "# HELP hashtally_auth_denied_total Requests refused for their token, by why.\n\
             # TYPE hashtally_auth_denied_total counter\n",
        );
        for why in Denied::ALL {
            let n = stats.denied[why as usize].load(Relaxed);
            let _ = writeln!(
                out,
                "hashtally_auth_denied_total{{reason=\"{}\"}} {n}",
                why.name()
            );
        }
        let tokens = self.tokens.load();
        out.push_str(
            "# HELP hashtally_auth_tokens Tokens valid now, by role: two while a rotation is \
             under way.\n# TYPE hashtally_auth_tokens gauge\n",
        );
        for role in Role::ALL {
            let _ = writeln!(
                out,
                "hashtally_auth_tokens{{role=\"{}\"}} {}",
                role.name(),
                tokens.count(role)
            );
        }
        out.push_str(
            "# HELP hashtally_auth_token_requests_total Requests that presented each valid token \
             since the tokens were loaded, by role and the token's place among its role's \
             lines of the tokens file: a rotation is done when the old token's count \
             stops.\n# TYPE hashtally_auth_token_requests_total counter\n",
        );
        for role in Role::ALL {
            let used = tokens.entries.iter().filter(|e| e.role == role);
            for (slot, entry) in used.enumerate() {
                let _ = writeln!(
                    out,
                    "hashtally_auth_token_requests_total{{role=\"{}\",slot=\"{}\"}} {}",
                    role.name(),
                    slot + 1,
                    entry.used.load(Relaxed)
                );
            }
        }
        out.push_str(
            "# HELP hashtally_credentials_reloads_total Reloads of the tokens file and of the \
             client port's certificate files, by whether they took.\n\
             # TYPE hashtally_credentials_reloads_total counter\n",
        );
        for what in [What::Tokens, What::Certificate] {
            for (outcome, at) in [("ok", 0), ("failed", 1)] {
                let n = stats.reloads[what as usize][at].load(Relaxed);
                let _ = writeln!(
                    out,
                    "hashtally_credentials_reloads_total{{what=\"{}\",outcome=\"{outcome}\"}} {n}",
                    what.name()
                );
            }
        }
        out.push_str(
            "# HELP hashtally_credentials_loaded_timestamp_seconds When the tokens and the \
             certificate in force were read.\n\
             # TYPE hashtally_credentials_loaded_timestamp_seconds gauge\n",
        );
        for what in [What::Tokens, What::Certificate] {
            let at = stats.loaded[what as usize].load(Relaxed);
            let _ = writeln!(
                out,
                "hashtally_credentials_loaded_timestamp_seconds{{what=\"{}\"}} {at}",
                what.name()
            );
        }
        out.push_str(
            "# HELP hashtally_tls_handshakes_total TLS handshakes of the client port, by how \
             they ended; shed ones found too many handshakes under way.\n\
             # TYPE hashtally_tls_handshakes_total counter\n",
        );
        for (outcome, n) in ["ok", "failed", "timeout", "shed"]
            .iter()
            .zip(&stats.handshakes)
        {
            let _ = writeln!(
                out,
                "hashtally_tls_handshakes_total{{outcome=\"{outcome}\"}} {}",
                n.load(Relaxed)
            );
        }
    }
}

/// Tokens from the bytes of a file.
fn parse(bytes: &[u8]) -> Result<Tokens, String> {
    Tokens::parse(std::str::from_utf8(bytes).map_err(|_| "the file is not UTF-8 text")?)
}

/// The token of an `authorization` header value of the form `Bearer <token>`: the
/// scheme in any case (RFC 9110), one space, one word.
fn bearer(value: &HeaderValue) -> Option<&[u8]> {
    let value = value.as_bytes();
    let (scheme, token) = value.split_at_checked(7)?;
    (scheme[..6].eq_ignore_ascii_case(b"bearer") && scheme[6] == b' ' && !token.contains(&b' '))
        .then_some(token)
        .filter(|token| !token.is_empty())
}

/// What a route's layer holds: the node's access control and the role the
/// route takes.
#[derive(Clone, Debug)]
pub(crate) struct Guard {
    pub(crate) auth: Arc<Auth>,
    pub(crate) role: Role,
}

/// The layer of a route that takes a token: the request goes on if it has
/// one of the route's role, and is answered 401 or 403 if not, before its
/// body is read.
pub(crate) async fn guard(State(guard): State<Guard>, request: Request, next: Next) -> Response {
    match guard.auth.authorize(guard.role, request.headers()) {
        Ok(()) => next.run(request).await,
        Err(refusal) => refusal,
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::AtomicUsize;

    use super::*;
    use crate::config::Config;
    use crate::{Log, Source};

    const SEARCH: &str = "Ptd0DUwVcN6vJ8aW3hNqZgYHuFTLKcm1";
    const SEARCH2: &str = "b2fK5w9Jt3EoaQz7XnLyUvM0dRiGCh4p";
    const WRITE: &str = "mQ8sLx2pVbNfD6yKtJ3uWaRcHeZ9oG1i";
    const ADMIN: &str = "Zc7YrTn4XwVqLk2oMs9PbJhUfAe3dG5i";
    const METRICS: &str = "R1tWz8KbNxQy4LcVo6SdJmFh2UaEg7pP";

    fn file() -> String {
        format!(
            "# a rotation in progress\nsearch {SEARCH}\r\nsearch   {SEARCH2}\n\nwrite {WRITE}\nadmin {ADMIN}\nmetrics {METRICS}\n"
        )
    }

    /// A directory removed at the end of the test.
    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let dir = std::env::temp_dir().join(format!(
                "hashtally-server-auth-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Relaxed)
            ));
            fs::create_dir_all(&dir).expect("a directory");
            Self(dir)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn a_file_has_one_token_or_two_for_each_role() {
        let tokens = Tokens::parse(&file()).expect("a good file");
        assert_eq!(
            Role::ALL.map(|role| tokens.count(role)),
            [2, 1, 1, 1],
            "{tokens:?}"
        );
        for (token, role) in [
            (SEARCH, Role::Search),
            (SEARCH2, Role::Search),
            (WRITE, Role::Write),
            (ADMIN, Role::Admin),
            (METRICS, Role::Metrics),
        ] {
            assert_eq!(tokens.role_of(token.as_bytes()), Some(role), "{role:?}");
        }
    }

    #[test]
    fn only_the_exact_token_is_a_token() {
        let tokens = Tokens::parse(&file()).expect("a good file");
        let mut flipped = SEARCH.to_owned().into_bytes();
        flipped[10] ^= 1;
        let near: Vec<Vec<u8>> = vec![
            Vec::new(),
            SEARCH[..SEARCH.len() - 1].into(),
            format!("{SEARCH}x").into(),
            format!(" {SEARCH}").into(),
            format!("{SEARCH}\n").into(),
            SEARCH.to_uppercase().into(),
            SEARCH.to_lowercase().into(),
            flipped,
            format!("{SEARCH}{SEARCH}").into(),
            vec![b'a'; MAX_TOKEN + 1],
            vec![0; 40],
        ];
        for token in near {
            assert_eq!(tokens.role_of(&token), None, "{token:?}");
        }
    }

    #[test]
    fn a_file_that_is_not_whole_is_refused_without_a_word_of_a_token() {
        let long = "x".repeat(MAX_TOKEN + 1);
        let bad: Vec<String> = vec![
            String::new(),
            "# nothing\n".into(),
            format!("search {SEARCH}\nwrite {WRITE}\nadmin {ADMIN}\n"),
            format!("{}search {SEARCH2}\nsearch {SEARCH}\n", file()),
            format!("{}admin {WRITE}\n", file()),
            format!("search {SEARCH}\nwrite {SEARCH}\nadmin {ADMIN}\nmetrics {METRICS}\n"),
            format!("search {SEARCH} {WRITE}\nwrite {WRITE}\nadmin {ADMIN}\nmetrics {METRICS}\n"),
            format!("search\nwrite {WRITE}\nadmin {ADMIN}\nmetrics {METRICS}\n"),
            format!("{SEARCH} search\nwrite {WRITE}\nadmin {ADMIN}\nmetrics {METRICS}\n"),
            format!("root {SEARCH}\nwrite {WRITE}\nadmin {ADMIN}\nmetrics {METRICS}\n"),
            format!("Search {SEARCH}\nwrite {WRITE}\nadmin {ADMIN}\nmetrics {METRICS}\n"),
            format!("search short\nwrite {WRITE}\nadmin {ADMIN}\nmetrics {METRICS}\n"),
            format!("search {long}\nwrite {WRITE}\nadmin {ADMIN}\nmetrics {METRICS}\n"),
            format!(
                "search {}\nwrite {WRITE}\nadmin {ADMIN}\nmetrics {METRICS}\n",
                "a b".repeat(20)
            ),
            format!(
                "search {}\nwrite {WRITE}\nadmin {ADMIN}\nmetrics {METRICS}\n",
                "ä".repeat(20)
            ),
            format!(
                "search {}\nwrite {WRITE}\nadmin {ADMIN}\nmetrics {METRICS}\n",
                "=".repeat(40)
            ),
            format!(
                "search {}\"\nwrite {WRITE}\nadmin {ADMIN}\nmetrics {METRICS}\n",
                "a".repeat(40)
            ),
        ];
        for text in &bad {
            let error = Tokens::parse(text).expect_err(text);
            for word in text.split_whitespace().filter(|w| w.len() >= 8) {
                assert!(!error.contains(word), "{error:?} has a word of {text:?}");
            }
            assert!(
                error.starts_with("line") || error.starts_with("no token"),
                "{error}"
            );
        }
        let error = parse(&[0xff, 0xfe]).expect_err("not text");
        assert!(error.contains("UTF-8"), "{error}");
    }

    #[test]
    fn what_is_printed_of_tokens_holds_none() {
        let tokens = Tokens::parse(&file()).expect("a good file");
        let printed = format!("{tokens:?} {:?}", tokens.clone());
        for token in [SEARCH, SEARCH2, WRITE, ADMIN, METRICS] {
            assert!(!printed.contains(token), "{printed}");
        }
        assert!(printed.contains("search: 2"), "{printed}");
    }

    #[test]
    fn an_authorization_header_is_bearer_and_a_token() {
        let value = |text: &str| HeaderValue::from_str(text).expect("a header value");
        assert_eq!(bearer(&value("Bearer abc")), Some(&b"abc"[..]));
        assert_eq!(bearer(&value("bearer abc")), Some(&b"abc"[..]));
        assert_eq!(bearer(&value("BEARER abc")), Some(&b"abc"[..]));
        for bad in [
            "Bearer",
            "Bearer ",
            "Bearer  abc",
            "Bearer abc def",
            "Basic abc",
            "Bearerabc",
            "abc",
            "",
        ] {
            assert_eq!(bearer(&value(bad)), None, "{bad:?}");
        }
    }

    #[test]
    fn a_line_is_logged_once_a_second_with_the_count_of_those_it_follows() {
        let limit = Limiter::new();
        assert_eq!(limit.allow(), Some(0));
        assert_eq!(limit.allow(), None);
        assert_eq!(limit.allow(), None);
        assert_eq!(limit.unlogged.load(Relaxed), 2);
        // The same limiter three seconds on, its last line long ago, two of
        // the ones since not logged.
        let backdated = Limiter {
            started: Instant::now()
                .checked_sub(std::time::Duration::from_secs(3))
                .expect("a machine that has been up for three seconds"),
            logged: AtomicU64::new(1),
            unlogged: AtomicU64::new(7),
        };
        assert_eq!(backdated.allow(), Some(7));
        assert_eq!(backdated.allow(), None);
    }

    fn config(tokens: &std::path::Path) -> Config {
        let mut config = Config::new(Source::Snapshot(PathBuf::new()));
        config.tokens = Some(TokenSource::File(tokens.to_owned()));
        config.log = Log::off();
        config
    }

    #[test]
    fn a_node_without_tokens_does_not_start() {
        let mut no_tokens = Config::new(Source::Snapshot(PathBuf::new()));
        no_tokens.log = Log::off();
        let error = Auth::new(&no_tokens).expect_err("no tokens");
        assert!(error.contains("--tokens"), "{error}");
        let scratch = Scratch::new();
        let missing = Auth::new(&config(&scratch.0.join("nope"))).expect_err("no file");
        assert!(missing.contains("nope"), "{missing}");
        let path = scratch.0.join("tokens");
        fs::write(&path, format!("search {SEARCH}\n")).expect("a file");
        let error = Auth::new(&config(&path)).expect_err("a role short");
        assert!(error.contains("no token for the role write"), "{error}");
        assert!(!error.contains(SEARCH));
    }

    #[test]
    fn a_rotation_takes_the_new_file_and_a_bad_file_changes_nothing() {
        let scratch = Scratch::new();
        let path = scratch.0.join("tokens");
        let before = format!("search {SEARCH}\nwrite {WRITE}\nadmin {ADMIN}\nmetrics {METRICS}\n");
        fs::write(&path, &before).expect("a file");
        let auth = Auth::new(&config(&path)).expect("tokens");
        let role = |token: &str| auth.tokens.load().role_of(token.as_bytes());
        assert_eq!((role(SEARCH), role(SEARCH2)), (Some(Role::Search), None));
        assert_eq!(auth.reload(), Ok(false), "the file has not changed");

        // The new token beside the old: both are valid.
        fs::write(&path, file()).expect("a file");
        assert_eq!(auth.reload(), Ok(true));
        assert_eq!(
            (role(SEARCH), role(SEARCH2)),
            (Some(Role::Search), Some(Role::Search))
        );
        assert_eq!(auth.reload(), Ok(false));

        // A file that is not whole: refused, said once, and the tokens stay.
        fs::write(&path, "search\n").expect("a file");
        let error = auth.reload().expect_err("a bad file");
        assert!(error.contains("line 1"), "{error}");
        assert_eq!(
            (role(SEARCH), role(SEARCH2)),
            (Some(Role::Search), Some(Role::Search))
        );
        assert_eq!(auth.reload(), Ok(false), "the same text is not tried again");
        fs::remove_file(&path).expect("removed");
        assert!(auth.reload().is_err(), "a file that is gone");
        assert_eq!(role(WRITE), Some(Role::Write), "and the tokens stay");

        // The old token dropped, the new one alone.
        let after = format!("search {SEARCH2}\nwrite {WRITE}\nadmin {ADMIN}\nmetrics {METRICS}\n");
        fs::write(&path, after).expect("a file");
        assert_eq!(auth.reload(), Ok(true));
        assert_eq!((role(SEARCH), role(SEARCH2)), (None, Some(Role::Search)));
        let reloads =
            |what: What, outcome: usize| auth.stats.reloads[what as usize][outcome].load(Relaxed);
        // Took twice (the new file, the old token dropped), failed twice (a bad
        // file, and no file): the same bad text again was not tried.
        assert_eq!((reloads(What::Tokens, 0), reloads(What::Tokens, 1)), (2, 2));
    }

    #[test]
    fn the_metrics_count_tokens_and_the_requests_each_took() {
        let scratch = Scratch::new();
        let path = scratch.0.join("tokens");
        fs::write(&path, file()).expect("a file");
        let auth = Auth::new(&config(&path)).expect("tokens");
        for token in [SEARCH, SEARCH2, SEARCH2, WRITE] {
            assert!(auth.tokens.load().role_of(token.as_bytes()).is_some());
        }
        let mut text = String::new();
        auth.render_metrics(&mut text);
        for line in [
            "hashtally_auth_tokens{role=\"search\"} 2",
            "hashtally_auth_token_requests_total{role=\"search\",slot=\"1\"} 1",
            "hashtally_auth_token_requests_total{role=\"search\",slot=\"2\"} 2",
            "hashtally_auth_token_requests_total{role=\"write\",slot=\"1\"} 1",
            "hashtally_auth_token_requests_total{role=\"admin\",slot=\"1\"} 0",
            "hashtally_auth_denied_total{reason=\"unknown\"} 0",
        ] {
            assert!(text.lines().any(|l| l == line), "{line}\n{text}");
        }
        for token in [SEARCH, SEARCH2, WRITE, ADMIN, METRICS] {
            assert!(!text.contains(token));
        }
    }
}
