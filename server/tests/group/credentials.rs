//! Certificates and tokens for tests of the client port, which speaks TLS and
//! takes tokens: what a test needs to call a node and to start one that can be
//! called. The authority callers trust, the node's certificate for
//! `localhost` and the loopback addresses, and two tokens for each role. Made
//! once for the test process (`credentials()`) and written where a node is
//! started; the test client (`crash/client.rs`) trusts the authority and sends
//! the token of the role a route takes.

#![allow(
    dead_code,
    reason = "each test that includes this file uses a part of it"
)]

use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use hashtally_server::{Role, TokenSource, Tokens};

use crate::certs::Authority;

/// A name of the node's certificate, which a client verifies the node by.
pub const CLIENT_NAME: &str = "localhost";

/// Tokens a role has in a rotation: two, either valid.
pub const TOKENS_PER_ROLE: usize = 2;

/// The paths of the files of a node's client port: its certificate and key,
/// and the tokens it takes.
#[derive(Clone, Debug)]
pub struct ClientFiles {
    pub cert: PathBuf,
    pub key: PathBuf,
    pub tokens: PathBuf,
}

/// What it takes to call a node, and to start one that can be called.
pub struct Credentials {
    ca: String,
    cert: String,
    key: String,
    /// Two tokens for each role, in the order of [`Role::ALL`].
    tokens: Vec<[String; TOKENS_PER_ROLE]>,
}

/// The credentials of this test process: made on first use.
pub fn credentials() -> &'static Credentials {
    static CREDENTIALS: OnceLock<Credentials> = OnceLock::new();
    CREDENTIALS.get_or_init(|| {
        let authority = Authority::new("hashtally test authority of the client port");
        let (cert, key) = authority.issue(&[CLIENT_NAME, "127.0.0.1", "::1", "hashtally-peer"]);
        let mut state = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(1, |d| d.as_nanos() as u64)
            ^ (u64::from(std::process::id()) << 32)
            | 1;
        let mut token = || {
            const ALPHABET: &[u8] =
                b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
            (0..43)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    char::from(ALPHABET[(state >> 32) as usize % ALPHABET.len()])
                })
                .collect::<String>()
        };
        let tokens = Role::ALL.iter().map(|_| [token(), token()]).collect();
        Credentials {
            ca: authority.pem(),
            cert,
            key,
            tokens,
        }
    })
}

impl Credentials {
    /// The authority a caller trusts, PEM.
    pub fn ca_pem(&self) -> &str {
        &self.ca
    }

    /// The first or second token of `role` (`which` 0 or 1).
    pub fn token(&self, role: Role, which: usize) -> &str {
        let at = Role::ALL.iter().position(|r| *r == role).expect("a role");
        &self.tokens[at][which]
    }

    /// The lines of a tokens file with the first `per_role` tokens of every role.
    pub fn tokens_text(&self, per_role: usize) -> String {
        let mut text = String::new();
        for role in Role::ALL {
            for which in 0..per_role {
                let _ = writeln!(text, "{} {}", role.name(), self.token(role, which));
            }
        }
        text
    }

    /// The tokens, two for each role, as a node that a test starts in its own
    /// process takes them.
    pub fn token_source(&self) -> TokenSource {
        let text = self.tokens_text(TOKENS_PER_ROLE);
        TokenSource::Fixed(Tokens::parse(&text).expect("good tokens"))
    }

    /// The node's certificate chain and key, PEM.
    pub fn node_pem(&self) -> (&str, &str) {
        (&self.cert, &self.key)
    }

    /// Write the certificate, the key and the tokens (two a role) into `dir`,
    /// unless they are there already.
    pub fn write(&self, dir: &Path) -> ClientFiles {
        fs::create_dir_all(dir).expect("a directory");
        let files = ClientFiles {
            cert: dir.join("client.pem"),
            key: dir.join("client-key.pem"),
            tokens: dir.join("tokens"),
        };
        for (path, text) in [
            (&files.cert, self.cert.clone()),
            (&files.key, self.key.clone()),
            (&files.tokens, self.tokens_text(TOKENS_PER_ROLE)),
        ] {
            if !path.exists() {
                fs::write(path, text).expect("a credentials file");
            }
        }
        files
    }

    /// The flags that give a node the files `write` made in `dir`.
    pub fn flags(&self, dir: &Path) -> Vec<String> {
        let files = self.write(dir);
        [
            ("--tls-cert", files.cert),
            ("--tls-key", files.key),
            ("--tokens", files.tokens),
        ]
        .into_iter()
        .flat_map(|(flag, path)| [flag.to_owned(), path.display().to_string()])
        .collect()
    }
}

/// The role a route takes, written here independently of the server's own
/// table: what a caller with every role's token would send.
pub fn role_for(method: &str, path: &str) -> Option<Role> {
    let path = path.split('?').next().unwrap_or(path);
    match (method, path) {
        (_, "/metrics") => Some(Role::Metrics),
        (_, p) if p.starts_with("/v1/admin/") => Some(Role::Admin),
        ("POST", "/v1/search") => Some(Role::Search),
        ("GET", p) if p.starts_with("/v1/refs/") => Some(Role::Search),
        ("POST", "/v1/refs:batch") => Some(Role::Write),
        ("PUT" | "DELETE", p) if p.starts_with("/v1/refs/") => Some(Role::Write),
        _ => None,
    }
}

/// `request` with the token its route takes, unless it carries an
/// `authorization` header already.
pub fn authorized<B>(mut request: axum::http::Request<B>) -> axum::http::Request<B> {
    if !request.headers().contains_key("authorization")
        && let Some(bearer) = bearer_for(request.method().as_str(), request.uri().path())
    {
        request
            .headers_mut()
            .insert("authorization", bearer.parse().expect("a header value"));
    }
    request
}

/// The value of the `authorization` header a caller with every role's token
/// sends to `method path`; `None` where no token is taken.
pub fn bearer_for(method: &str, path: &str) -> Option<String> {
    role_for(method, path).map(|role| format!("Bearer {}", credentials().token(role, 0)))
}
