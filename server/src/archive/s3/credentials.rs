//! Where the S3 backend's credentials come from.
//!
//! The chain, in the AWS SDKs' order for what it covers: the environment
//! (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`), the
//! shared credentials file (`~/.aws/credentials`, or
//! `AWS_SHARED_CREDENTIALS_FILE`; the profile `AWS_PROFILE` or `default`; keys
//! only), and the instance role from the instance metadata service (`IMDSv2`).
//! Not covered: web identity, ECS task roles, SSO, assume-role profiles and
//! `credential_process`. In production the instance role is the one.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use hyper::{Method, Request, StatusCode};
use serde::Deserialize;
use tokio::sync::Mutex;

use super::super::Error;
use super::http::{Client, ReqBody, read_small};
use super::time::parse_iso8601;

/// Credentials with this long or less to run are fetched again. Instance
/// metadata offers new ones at least five minutes before the old expire.
const REFRESH_BEFORE: Duration = Duration::from_secs(5 * 60);
/// The most a metadata request may take: off EC2 nothing answers.
const IMDS_WAIT: Duration = Duration::from_secs(2);
/// The instance metadata service's address.
const IMDS_ENDPOINT: &str = "http://169.254.169.254";
/// How long a metadata session token lives, which the service takes in seconds.
const IMDS_TOKEN_TTL: &str = "21600";

/// An access key and its secret, with a session token when they are
/// temporary.
#[derive(Clone)]
pub struct Credentials {
    access_key_id: String,
    secret_access_key: String,
    session_token: Option<String>,
    expires: Option<SystemTime>,
}

impl Credentials {
    /// Long-lived credentials: an access key id and its secret.
    pub fn new(access_key_id: impl Into<String>, secret_access_key: impl Into<String>) -> Self {
        Self {
            access_key_id: access_key_id.into(),
            secret_access_key: secret_access_key.into(),
            session_token: None,
            expires: None,
        }
    }

    /// Add the session token that temporary credentials come with.
    #[must_use]
    pub fn with_session_token(mut self, token: impl Into<String>) -> Self {
        self.session_token = Some(token.into());
        self
    }

    pub(super) fn access_key_id(&self) -> &str {
        &self.access_key_id
    }

    pub(super) fn secret_access_key(&self) -> &str {
        &self.secret_access_key
    }

    pub(super) fn session_token(&self) -> Option<&str> {
        self.session_token.as_deref()
    }

    fn stale(&self, now: SystemTime) -> bool {
        self.expires.is_some_and(|at| at <= now + REFRESH_BEFORE)
    }
}

/// The secret and the token stay out of logs and error messages.
impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials")
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"<redacted>")
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "<redacted>"),
            )
            .field("expires", &self.expires)
            .finish()
    }
}

/// The credentials in use, fetched when first needed and again as they
/// expire.
#[derive(Debug)]
pub(super) struct Source {
    fixed: Option<Arc<Credentials>>,
    current: Mutex<Option<Arc<Credentials>>>,
}

impl Source {
    /// Given credentials, or the chain when there are none.
    pub(super) fn new(fixed: Option<Credentials>) -> Self {
        Self {
            fixed: fixed.map(Arc::new),
            current: Mutex::new(None),
        }
    }

    /// Credentials good for a request that starts now.
    pub(super) async fn get(&self, http: &Client) -> Result<Arc<Credentials>, Error> {
        if let Some(fixed) = &self.fixed {
            return Ok(fixed.clone());
        }
        // One fetch at a time: the callers behind it get its answer.
        let mut current = self.current.lock().await;
        if let Some(have) = &*current
            && !have.stale(SystemTime::now())
        {
            return Ok(have.clone());
        }
        let fresh = Arc::new(resolve(http, &|name| std::env::var(name).ok()).await?);
        *current = Some(fresh.clone());
        Ok(fresh)
    }

    /// Drop what was fetched: S3 said it had expired.
    pub(super) async fn forget(&self) {
        *self.current.lock().await = None;
    }
}

type Env<'a> = &'a (dyn Fn(&str) -> Option<String> + Sync);

fn non_empty(env: Env<'_>, name: &str) -> Option<String> {
    env(name).filter(|v| !v.is_empty())
}

async fn resolve(http: &Client, env: Env<'_>) -> Result<Credentials, Error> {
    if let Some(found) = from_env(env) {
        return Ok(found);
    }
    if let Some(found) = from_file(env, &|path| std::fs::read_to_string(path).ok()) {
        return Ok(found);
    }
    if non_empty(env, "AWS_EC2_METADATA_DISABLED").is_some_and(|v| v.eq_ignore_ascii_case("true")) {
        return Err(Error::Credentials(
            "not in the environment or the shared credentials file, and instance metadata is disabled"
                .to_owned(),
        ));
    }
    let base = non_empty(env, "AWS_EC2_METADATA_SERVICE_ENDPOINT")
        .unwrap_or_else(|| IMDS_ENDPOINT.to_owned());
    from_metadata(http, base.trim_end_matches('/')).await.map_err(|why| {
        Error::Credentials(format!(
            "not in the environment or the shared credentials file, and instance metadata gave none ({why})"
        ))
    })
}

fn from_env(env: Env<'_>) -> Option<Credentials> {
    let mut found = Credentials::new(
        non_empty(env, "AWS_ACCESS_KEY_ID")?,
        non_empty(env, "AWS_SECRET_ACCESS_KEY")?,
    );
    found.session_token = non_empty(env, "AWS_SESSION_TOKEN");
    Some(found)
}

fn from_file(env: Env<'_>, read: &dyn Fn(&Path) -> Option<String>) -> Option<Credentials> {
    let path = match non_empty(env, "AWS_SHARED_CREDENTIALS_FILE") {
        Some(path) => PathBuf::from(path),
        None => PathBuf::from(non_empty(env, "HOME")?)
            .join(".aws")
            .join("credentials"),
    };
    let profile = non_empty(env, "AWS_PROFILE").unwrap_or_else(|| "default".to_owned());
    parse_profile(&read(&path)?, &profile)
}

/// The keys of `[profile]` in the text of a credentials file.
fn parse_profile(text: &str, profile: &str) -> Option<Credentials> {
    let (mut id, mut secret, mut token) = (None, None, None);
    let mut inside = false;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if let Some(name) = line.strip_prefix('[').and_then(|l| l.strip_suffix(']')) {
            inside = name.trim() == profile;
        } else if inside && let Some((name, value)) = line.split_once('=') {
            let value = value.trim().to_owned();
            match name.trim() {
                "aws_access_key_id" => id = Some(value),
                "aws_secret_access_key" => secret = Some(value),
                "aws_session_token" => token = Some(value),
                _ => {}
            }
        }
    }
    let mut found = Credentials::new(id?, secret?);
    found.session_token = token;
    Some(found)
}

/// One request to the metadata service: its body as text.
async fn metadata(
    http: &Client,
    method: Method,
    url: &str,
    header: (&str, &str),
) -> Result<String, String> {
    let request = Request::builder()
        .method(method)
        .uri(url)
        .header(header.0, header.1)
        .body(ReqBody::Empty)
        .map_err(|e| e.to_string())?;
    let answer = async {
        let response = http.request(request).await.map_err(|e| e.to_string())?;
        let status = response.status();
        let body = read_small(response, 64 * 1024, IMDS_WAIT).await?;
        if status != StatusCode::OK {
            return Err(format!("{status} from {url}"));
        }
        String::from_utf8(body.to_vec()).map_err(|e| e.to_string())
    };
    tokio::time::timeout(IMDS_WAIT, answer)
        .await
        .map_err(|_| format!("no answer from {url}"))?
}

/// The instance role's credentials, by `IMDSv2`: a session token first, then
/// the role's name, then its credentials. There is no fall back to `IMDSv1`,
/// which an SSRF can use.
async fn from_metadata(http: &Client, base: &str) -> Result<Credentials, String> {
    #[derive(Deserialize)]
    #[serde(rename_all = "PascalCase")]
    struct Document {
        access_key_id: String,
        secret_access_key: String,
        token: Option<String>,
        expiration: Option<String>,
    }

    let token = metadata(
        http,
        Method::PUT,
        &format!("{base}/latest/api/token"),
        ("x-aws-ec2-metadata-token-ttl-seconds", IMDS_TOKEN_TTL),
    )
    .await?;
    let auth = ("x-aws-ec2-metadata-token", token.trim());
    let roles = format!("{base}/latest/meta-data/iam/security-credentials/");
    let listing = metadata(http, Method::GET, &roles, auth).await?;
    let role = listing
        .lines()
        .next()
        .map(str::trim)
        .filter(|r| !r.is_empty());
    let role = role.ok_or("the instance has no role")?;
    let body = metadata(http, Method::GET, &format!("{roles}{role}"), auth).await?;
    let doc: Document = serde_json::from_str(&body).map_err(|e| format!("credentials: {e}"))?;
    let mut found = Credentials::new(doc.access_key_id, doc.secret_access_key);
    found.session_token = doc.token;
    found.expires = doc.expiration.as_deref().and_then(parse_iso8601);
    Ok(found)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + Sync {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |name| map.get(name).cloned()
    }

    #[test]
    fn the_environment_gives_keys_and_a_token() {
        let get = env(&[
            ("AWS_ACCESS_KEY_ID", "AKIA"),
            ("AWS_SECRET_ACCESS_KEY", "s3cr3t"),
            ("AWS_SESSION_TOKEN", "tok"),
        ]);
        let found = from_env(&get).expect("credentials");
        assert_eq!(
            (
                found.access_key_id(),
                found.secret_access_key(),
                found.session_token()
            ),
            ("AKIA", "s3cr3t", Some("tok"))
        );
        // A key with no secret, or an empty one, is nothing.
        assert!(from_env(&env(&[("AWS_ACCESS_KEY_ID", "AKIA")])).is_none());
        let empty = env(&[("AWS_ACCESS_KEY_ID", ""), ("AWS_SECRET_ACCESS_KEY", "x")]);
        assert!(from_env(&empty).is_none());
    }

    const FILE: &str = "# keys\n[default]\naws_access_key_id = DEFAULTID\naws_secret_access_key=DEFAULTSECRET\n\n[ci]\n; the other\naws_access_key_id = CIID\naws_secret_access_key = CISECRET\naws_session_token = CITOKEN\nregion = eu-west-1\n";

    #[test]
    fn a_profile_of_the_credentials_file() {
        let found = parse_profile(FILE, "default").expect("default");
        assert_eq!(
            (found.access_key_id(), found.secret_access_key()),
            ("DEFAULTID", "DEFAULTSECRET")
        );
        assert_eq!(found.session_token(), None);
        let found = parse_profile(FILE, "ci").expect("ci");
        assert_eq!(
            (
                found.access_key_id(),
                found.secret_access_key(),
                found.session_token()
            ),
            ("CIID", "CISECRET", Some("CITOKEN"))
        );
        assert!(parse_profile(FILE, "missing").is_none());
        assert!(parse_profile("[default]\naws_access_key_id = only\n", "default").is_none());
    }

    #[test]
    fn the_file_is_found_by_environment() {
        let read = |p: &Path| match p.to_str() {
            Some("/home/u/.aws/credentials") => Some(FILE.to_owned()),
            Some("/elsewhere") => Some(FILE.replace("DEFAULT", "ELSE")),
            _ => None,
        };
        let by_home = from_file(&env(&[("HOME", "/home/u")]), &read).expect("by home");
        assert_eq!(by_home.access_key_id(), "DEFAULTID");
        let named = from_file(
            &env(&[("AWS_SHARED_CREDENTIALS_FILE", "/elsewhere")]),
            &read,
        )
        .expect("named");
        assert_eq!(named.access_key_id(), "ELSEID");
        let profile =
            from_file(&env(&[("HOME", "/home/u"), ("AWS_PROFILE", "ci")]), &read).expect("profile");
        assert_eq!(profile.access_key_id(), "CIID");
        assert!(from_file(&env(&[("HOME", "/nowhere")]), &read).is_none());
    }

    #[test]
    fn expiry_asks_for_new_credentials_in_time() {
        let now = SystemTime::now();
        let mut c = Credentials::new("a", "b");
        assert!(!c.stale(now), "long-lived credentials never expire");
        c.expires = Some(now + Duration::from_secs(3600));
        assert!(!c.stale(now));
        c.expires = Some(now + Duration::from_secs(240));
        assert!(c.stale(now), "inside the five minutes");
        c.expires = Some(now - Duration::from_secs(1));
        assert!(c.stale(now));
    }

    /// A metadata service that answers as EC2's does, one request to a
    /// connection, and keeps the heads of the requests it got.
    async fn fake_metadata(
        credentials: &'static str,
    ) -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let base = format!("http://{}", listener.local_addr().expect("addr"));
        let heads = Arc::new(std::sync::Mutex::new(Vec::new()));
        let kept = heads.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                let kept = kept.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let mut n = 0;
                    while !buf[..n].windows(4).any(|w| w == b"\r\n\r\n") {
                        match stream.read(&mut buf[n..]).await {
                            Ok(0) | Err(_) => return,
                            Ok(read) => n += read,
                        }
                    }
                    let head = String::from_utf8_lossy(&buf[..n]).into_owned();
                    let line = head.lines().next().unwrap_or_default().to_owned();
                    kept.lock().expect("lock").push(head);
                    let (status, body) = if line.starts_with("PUT /latest/api/token ") {
                        ("200 OK", "TOKEN123".to_owned())
                    } else if line.starts_with("GET /latest/meta-data/iam/security-credentials/ ") {
                        ("200 OK", "the-role\n".to_owned())
                    } else if line
                        .starts_with("GET /latest/meta-data/iam/security-credentials/the-role ")
                    {
                        ("200 OK", credentials.to_owned())
                    } else {
                        ("404 Not Found", String::new())
                    };
                    let reply = format!(
                        "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(reply.as_bytes()).await;
                });
            }
        });
        (base, heads)
    }

    #[tokio::test]
    async fn the_instance_role_is_read_through_a_session_token() {
        let (base, heads) = fake_metadata(
            r#"{"Code":"Success","Type":"AWS-HMAC","AccessKeyId":"ASIAROLE","SecretAccessKey":"rolesecret","Token":"roletoken","Expiration":"2030-01-01T06:00:00Z"}"#,
        )
        .await;
        let found = from_metadata(&super::super::http::client(), &base)
            .await
            .expect("credentials");
        assert_eq!(
            (
                found.access_key_id(),
                found.secret_access_key(),
                found.session_token()
            ),
            ("ASIAROLE", "rolesecret", Some("roletoken"))
        );
        assert_eq!(found.expires, parse_iso8601("2030-01-01T06:00:00Z"));
        assert!(!found.stale(SystemTime::now()));
        let heads = heads.lock().expect("lock").clone();
        assert_eq!(heads.len(), 3, "token, role, credentials: {heads:?}");
        assert!(heads[0].starts_with("PUT /latest/api/token "));
        assert!(
            heads[0]
                .to_lowercase()
                .contains("x-aws-ec2-metadata-token-ttl-seconds: 21600")
        );
        for head in &heads[1..] {
            assert!(
                head.to_lowercase()
                    .contains("x-aws-ec2-metadata-token: token123"),
                "{head}"
            );
        }
    }

    #[tokio::test]
    async fn a_service_that_refuses_is_an_error_naming_what_was_asked() {
        // Answers 404 to the token request, as a host with no metadata does.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let base = format!("http://{}", listener.local_addr().expect("addr"));
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                    )
                    .await;
            }
        });
        let why = from_metadata(&super::super::http::client(), &base)
            .await
            .expect_err("refused");
        assert!(
            why.contains("404") && why.contains("/latest/api/token"),
            "{why}"
        );
    }

    #[test]
    fn the_secret_is_not_printed() {
        let c = Credentials::new("AKIAEXAMPLE", "topsecretvalue").with_session_token("tokenvalue");
        let shown = format!("{c:?}");
        assert!(shown.contains("AKIAEXAMPLE"));
        assert!(
            !shown.contains("topsecretvalue") && !shown.contains("tokenvalue"),
            "{shown}"
        );
    }
}
