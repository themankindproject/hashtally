//! The S3 backend: a bucket in S3, or in a server that speaks its protocol.
//!
//! Requests are signed with Signature Version 4 (the payload unsigned, so a
//! file streams without a pass to hash it) and sent over hyper, the HTTP
//! library the server already has, with rustls and the bundled root
//! certificates. An object up to one part is one `PUT`; a larger one is a
//! multipart upload, whose parts are sent four at a time, each read from
//! the file as the socket takes it. A request that fails in a way that can
//! pass (a reset, a timeout, a 500, a 503) is sent again, with growing
//! pauses; one that cannot (a 403, a 404) is not.

mod credentials;
pub(super) mod http;
mod sigv4;
mod time;
mod xml;

use std::collections::hash_map::RandomState;
use std::fmt::Write as _;
use std::future::Future;
use std::hash::BuildHasher;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use http_body_util::BodyExt;
use hyper::body::{Bytes, Incoming};
use hyper::header::{CONTENT_LENGTH, ETAG, LAST_MODIFIED};
use hyper::http::uri::Authority;
use hyper::{Method, Request, Response};
use tokio::fs::File;
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::task::JoinSet;

pub use credentials::Credentials;

use super::files::{TempFile, part_path};
use super::{Archive, Error, ObjectInfo, Pace, Stored, check_key, check_prefix};
use crate::log::chain;
use http::{Client, ReqBody, client, read_small};
use sigv4::{Canonical, Signer, UNSIGNED_PAYLOAD};

const MIB: u64 = 1024 * 1024;
/// The least size S3 takes for a part of a multipart upload, the last aside.
const MIN_PART: u64 = 5 * MIB;
/// The most S3 takes in one `PUT` or one part.
const MAX_PART: u64 = 5 * 1024 * MIB;
/// The most parts a multipart upload has.
const MAX_PARTS: u64 = 10_000;
/// Part size when none is set: 32 MiB is 4 GiB in 128 parts, few enough
/// requests, and a part to send again after a failure that takes seconds.
const DEFAULT_PART: u64 = 32 * MIB;
/// Parts of one upload in flight when none is set: enough to fill the
/// link of one instance, few enough to hold a few megabytes of file.
const DEFAULT_PARALLEL: usize = 4;
const DEFAULT_RETRIES: u32 = 4;

/// The first pause before a request is sent again; each is twice the last,
/// up to [`MAX_BACKOFF`], and each is cut by a random half.
const BACKOFF: Duration = Duration::from_millis(200);
const MAX_BACKOFF: Duration = Duration::from_secs(5);
/// The time a request gets before it counts as lost, with the time its body
/// needs at [`MIN_RATE`] added.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// The slowest link, in bytes a second, that an upload is expected to keep up.
const MIN_RATE: u64 = MIB;
/// How long a response, or a part of an object, may take to arrive once it
/// has begun.
const BODY_WAIT: Duration = Duration::from_secs(30);
/// The most an error response is read for.
const ERROR_LIMIT: usize = 64 * 1024;
/// The most a page of a listing is read for: a thousand keys are 300 KB.
const PAGE_LIMIT: usize = 16 * 1024 * 1024;
/// A download is written through a buffer this large, so that the file sees
/// writes of a megabyte, not of the sizes the network delivers.
const WRITE_BUFFER: usize = 1 << 20;

/// How to reach an S3 bucket.
///
/// `S3Config::new(bucket)` is the production setup: AWS in us-east-1, the
/// credentials chain, 32 MiB parts. Set the fields that differ.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct S3Config {
    /// The bucket: 3 to 63 lower-case letters, digits and hyphens.
    pub bucket: String,
    /// The region the requests are signed for. Default `us-east-1`.
    pub region: String,
    /// The base URL of an S3-compatible server, such as `http://127.0.0.1:9000`,
    /// whose buckets are in the path. `None` is AWS, at
    /// `BUCKET.s3.REGION.amazonaws.com` over HTTPS.
    pub endpoint: Option<String>,
    /// A prefix for every key, to keep several archives in one bucket: the
    /// keys `log/1` and `log/2` of an archive with the prefix `prod` are
    /// `prod/log/1` and `prod/log/2` in the bucket. A `/` is added if
    /// missing. Default none.
    pub prefix: String,
    /// The credentials to sign with. `None` looks for them where the AWS SDKs
    /// do, as far as this backend goes: the environment, the shared
    /// credentials file, then the instance role. Default `None`.
    pub credentials: Option<Credentials>,
    /// The bytes of a part, and the size above which an object goes in
    /// parts: from 5 MiB to 5 GiB. A larger object gets larger parts if it
    /// would need more than 10,000. Default 32 MiB.
    pub part_size: u64,
    /// The parts of one upload sent at the same time. Default 4.
    pub parallel_parts: usize,
    /// The times a request that failed in a way that can pass is sent
    /// again. Default 4.
    pub retries: u32,
    /// The bytes a second that every upload of this archive is held to, all of
    /// them together (the file is read as fast as the socket is let take it),
    /// so that sending a node's checkpoint does not take its network from its
    /// searches. 0 for no limit. Downloads are not held. Default 0.
    pub upload_rate: u64,
}

impl S3Config {
    /// The configuration of `bucket` on AWS in us-east-1, with the defaults.
    pub fn new(bucket: impl Into<String>) -> Self {
        Self {
            bucket: bucket.into(),
            region: "us-east-1".to_owned(),
            endpoint: None,
            prefix: String::new(),
            credentials: None,
            part_size: DEFAULT_PART,
            parallel_parts: DEFAULT_PARALLEL,
            retries: DEFAULT_RETRIES,
            upload_rate: 0,
        }
    }
}

/// An archive in an S3 bucket. Cloning is cheap, and the clones share their
/// connections and credentials.
#[derive(Clone, Debug)]
pub struct S3Archive {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    http: Client,
    credentials: credentials::Source,
    target: Target,
    region: String,
    /// The configured prefix: empty, or ending in `/`.
    prefix: String,
    part_size: u64,
    parallel: usize,
    retries: u32,
    /// The rate uploads are held to, if any.
    pace: Option<Arc<Pace>>,
}

/// Where requests go.
#[derive(Debug)]
struct Target {
    https: bool,
    /// The host, with the port when there is one: the `Host` header.
    authority: String,
    /// The bucket's name, when it is the first part of the path; with the
    /// bucket in the host, `None`.
    path_bucket: Option<String>,
}

impl Target {
    /// The path of an object, or of the bucket for `None`, unencoded.
    fn path(&self, key: Option<&str>) -> String {
        match (&self.path_bucket, key) {
            (Some(bucket), Some(key)) => format!("/{bucket}/{key}"),
            (Some(bucket), None) => format!("/{bucket}"),
            (None, Some(key)) => format!("/{key}"),
            (None, None) => "/".to_owned(),
        }
    }
}

impl S3Archive {
    /// Check `config` and set the client up. Nothing is sent: the
    /// credentials are looked for and the bucket is reached with the first
    /// request.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] when the bucket, region, endpoint, prefix or sizes
    /// are not usable.
    pub fn new(config: S3Config) -> Result<Self, Error> {
        let S3Config {
            bucket,
            region,
            endpoint,
            mut prefix,
            credentials,
            part_size,
            parallel_parts,
            retries,
            upload_rate,
        } = config;
        let bad = |why: &str| Error::Config(why.to_owned());
        let name_ok = |s: &str| {
            s.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        };
        if !(3..=63).contains(&bucket.len())
            || !name_ok(&bucket)
            || bucket.starts_with('-')
            || bucket.ends_with('-')
        {
            return Err(bad(
                "the bucket is not 3 to 63 lower-case letters, digits and hyphens",
            ));
        }
        if region.is_empty() || !name_ok(&region) {
            return Err(bad(
                "the region is not lower-case letters, digits and hyphens",
            ));
        }
        if !prefix.is_empty() {
            check_prefix(&prefix).map_err(|e| Error::Config(format!("the prefix: {e}")))?;
            if !prefix.ends_with('/') {
                prefix.push('/');
            }
        }
        if !(MIN_PART..=MAX_PART).contains(&part_size) {
            return Err(bad("the part size is not from 5 MiB to 5 GiB"));
        }
        if parallel_parts == 0 {
            return Err(bad("parallel_parts is 0"));
        }
        let target = match endpoint {
            None => Target {
                https: true,
                authority: format!("{bucket}.s3.{region}.amazonaws.com"),
                path_bucket: None,
            },
            Some(url) => {
                let (https, rest) = if let Some(rest) = url.strip_prefix("https://") {
                    (true, rest)
                } else if let Some(rest) = url.strip_prefix("http://") {
                    (false, rest)
                } else {
                    return Err(bad("the endpoint does not start with http:// or https://"));
                };
                let authority = rest.trim_end_matches('/');
                if authority.parse::<Authority>().is_err() || authority.contains('@') {
                    return Err(bad("the endpoint is not a host and an optional port"));
                }
                Target {
                    https,
                    authority: authority.to_owned(),
                    path_bucket: Some(bucket),
                }
            }
        };
        Ok(Self {
            inner: Arc::new(Inner {
                http: client(),
                credentials: credentials::Source::new(credentials),
                target,
                region,
                prefix,
                part_size,
                parallel: parallel_parts,
                retries,
                pace: Pace::new(upload_rate).map(Arc::new),
            }),
        })
    }
}

/// What a request sent once came to.
enum Reply {
    /// A 2xx answer.
    Ok(Response<Incoming>),
    /// A 404 for an object that is not there.
    NotFound,
    /// A 412: the object a conditional write found.
    Exists,
}

/// A request that did not succeed, and whether sending it again may.
#[derive(Debug)]
struct Failure {
    error: Error,
    retry: bool,
}

impl Failure {
    fn retry(error: Error) -> Self {
        Self { error, retry: true }
    }

    fn fatal(error: Error) -> Self {
        Self {
            error,
            retry: false,
        }
    }
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        Self::fatal(error)
    }
}

/// What a request sends as its body.
enum Payload<'a> {
    None,
    Bytes(Bytes),
    /// `len` bytes of a file from `offset`.
    File {
        path: &'a Path,
        offset: u64,
        len: u64,
    },
}

impl Payload<'_> {
    fn len(&self) -> u64 {
        match self {
            Self::None => 0,
            Self::Bytes(bytes) => bytes.len() as u64,
            Self::File { len, .. } => *len,
        }
    }
}

/// One request: what is signed, sent and, when it fails, sent again.
struct Call<'a> {
    method: Method,
    /// The key in the bucket, with the configured prefix; `None` is the
    /// bucket itself.
    key: Option<&'a str>,
    query: Vec<(&'static str, String)>,
    /// Headers besides the ones every request has: lower-case names.
    headers: Vec<(&'static str, String)>,
    payload: Payload<'a>,
}

impl<'a> Call<'a> {
    fn new(method: Method, key: &'a str) -> Self {
        Self {
            method,
            key: Some(key),
            query: Vec::new(),
            headers: Vec::new(),
            payload: Payload::None,
        }
    }

    /// A request to the bucket itself, as a listing is.
    fn bucket(method: Method) -> Self {
        Self {
            method,
            key: None,
            query: Vec::new(),
            headers: Vec::new(),
            payload: Payload::None,
        }
    }

    fn headers(mut self, headers: Vec<(&'static str, String)>) -> Self {
        self.headers = headers;
        self
    }

    fn query(mut self, name: &'static str, value: impl Into<String>) -> Self {
        self.query.push((name, value.into()));
        self
    }

    fn payload(mut self, payload: Payload<'a>) -> Self {
        self.payload = payload;
        self
    }
}

/// Whether a write may replace an object.
#[derive(Clone, Copy)]
enum Mode {
    Replace,
    IfAbsent,
}

impl Mode {
    fn headers(self) -> Vec<(&'static str, String)> {
        match self {
            Self::Replace => Vec::new(),
            Self::IfAbsent => vec![("if-none-match", "*".to_owned())],
        }
    }
}

/// A pause before the `attempt`th new try (1 for the first): doubling from
/// [`BACKOFF`] to [`MAX_BACKOFF`], then cut to between half and all, so
/// that callers that failed together do not come back together.
fn backoff(attempt: u32) -> Duration {
    let full = (BACKOFF * 2u32.saturating_pow(attempt - 1)).min(MAX_BACKOFF);
    let spread = u64::try_from(full.as_nanos() / 2).unwrap_or(0) + 1;
    full / 2 + Duration::from_nanos(RandomState::new().hash_one(attempt) % spread)
}

/// The time a request with a body of `len` bytes gets to be answered.
fn wait_for(len: u64) -> Duration {
    REQUEST_TIMEOUT + Duration::from_secs(len / MIN_RATE)
}

/// The size of the parts of an object of `len` bytes: the one asked for, or
/// larger when that would make more than 10,000 parts.
fn part_size(len: u64, asked: u64) -> u64 {
    asked
        .max(len.div_ceil(MAX_PARTS).next_multiple_of(MIB))
        .min(MAX_PART)
}

impl Inner {
    fn full_key(&self, key: &str) -> String {
        format!("{}{key}", self.prefix)
    }

    /// Sign `call` with `creds` as of now, as a request to send.
    fn request(&self, call: &Call<'_>, creds: &Credentials) -> Result<Request<ReqBody>, String> {
        let amz_date = time::amz_date(SystemTime::now());
        let host = self.target.authority.as_str();
        let path = sigv4::encode(&self.target.path(call.key), true);
        let params: Vec<(&str, &str)> = call.query.iter().map(|(n, v)| (*n, v.as_str())).collect();
        let query = sigv4::canonical_query(&params);

        let mut headers: Vec<(String, String)> = vec![
            ("host".to_owned(), host.to_owned()),
            (
                "x-amz-content-sha256".to_owned(),
                UNSIGNED_PAYLOAD.to_owned(),
            ),
            ("x-amz-date".to_owned(), amz_date.clone()),
        ];
        if let Some(token) = creds.session_token() {
            headers.push(("x-amz-security-token".to_owned(), token.to_owned()));
        }
        headers.extend(
            call.headers
                .iter()
                .map(|(n, v)| ((*n).to_owned(), v.clone())),
        );
        headers.sort_unstable();
        let authorization = sigv4::authorization(
            &Signer {
                access_key_id: creds.access_key_id(),
                secret_access_key: creds.secret_access_key(),
                region: &self.region,
            },
            &amz_date,
            &Canonical {
                method: call.method.as_str(),
                path: &path,
                query: &query,
                headers: &headers,
                payload_hash: UNSIGNED_PAYLOAD,
            },
        );

        let scheme = if self.target.https { "https" } else { "http" };
        let uri = if query.is_empty() {
            format!("{scheme}://{host}{path}")
        } else {
            format!("{scheme}://{host}{path}?{query}")
        };
        // Every signed header is sent as signed, `Host` included.
        let mut request = Request::builder().method(call.method.clone()).uri(uri);
        for (name, value) in &headers {
            request = request.header(name.as_str(), value.as_str());
        }
        let body = match &call.payload {
            Payload::None => ReqBody::Empty,
            Payload::Bytes(bytes) => ReqBody::Whole(bytes.clone()),
            Payload::File { path, offset, len } => {
                ReqBody::file(path, *offset, *len, self.pace.clone())
            }
        };
        request
            .header("authorization", authorization)
            .body(body)
            .map_err(|e| e.to_string())
    }

    /// Sign and send `call` once. A 2xx answer, and the two a caller can
    /// act on (a 404 for a key that is not there, a 412 from a conditional
    /// write), come back; every other is an error, to be sent again when
    /// that may help.
    async fn send_once(&self, op: &'static str, call: &Call<'_>) -> Result<Reply, Failure> {
        let creds = self.credentials.get(&self.http).await?;
        let request = self
            .request(call, &creds)
            .map_err(|why| Failure::fatal(Error::remote(op, None, "BadRequest", why)))?;
        let wait = wait_for(call.payload.len());
        let response = match tokio::time::timeout(wait, self.http.request(request)).await {
            Ok(Ok(response)) => response,
            Ok(Err(e)) => {
                return Err(Failure::retry(Error::remote(
                    op,
                    None,
                    "RequestFailed",
                    chain(&e),
                )));
            }
            Err(_) => {
                let message = format!("no answer in {}s", wait.as_secs());
                return Err(Failure::retry(Error::remote(op, None, "Timeout", message)));
            }
        };
        if response.status().is_success() {
            return Ok(Reply::Ok(response));
        }
        self.refusal(op, response).await
    }

    /// What an answer that is not a success means: a reply the caller can
    /// act on, or the error, and whether sending again may help.
    async fn refusal(
        &self,
        op: &'static str,
        response: Response<Incoming>,
    ) -> Result<Reply, Failure> {
        let status = response.status();
        let body = read_small(response, ERROR_LIMIT, BODY_WAIT)
            .await
            .unwrap_or_default();
        let text = String::from_utf8_lossy(&body);
        let code = xml::text(&text, "Code");
        let code = code.as_deref();
        let message = xml::text(&text, "Message")
            .map(std::borrow::Cow::into_owned)
            .unwrap_or_default();
        match (status.as_u16(), code) {
            (404, None | Some("NoSuchKey")) => return Ok(Reply::NotFound),
            (412, _) => return Ok(Reply::Exists),
            _ => {}
        }
        let expired = matches!(code, Some("ExpiredToken" | "ExpiredTokenException"));
        if expired {
            self.credentials.forget().await;
        }
        // 408 and 429 ask to be sent again, a 409 is a write that met another
        // (S3 settles it on the next try), the 5xx are S3's own trouble.
        let retry = expired || matches!(status.as_u16(), 408 | 409 | 429 | 500 | 502 | 503 | 504);
        let error = Error::remote(
            op,
            Some(status.as_u16()),
            code.unwrap_or_else(|| status.canonical_reason().unwrap_or("Error")),
            message,
        );
        Err(Failure { error, retry })
    }

    /// Run `attempt` until it succeeds, fails for good, or fails the
    /// configured number of times too often, with pauses between.
    async fn retrying<T, Fut>(&self, mut attempt: impl FnMut() -> Fut) -> Result<T, Error>
    where
        Fut: Future<Output = Result<T, Failure>>,
    {
        let mut failures = 0;
        loop {
            match attempt().await {
                Ok(done) => return Ok(done),
                Err(f) if f.retry && failures < self.retries => {
                    failures += 1;
                    tokio::time::sleep(backoff(failures)).await;
                }
                Err(f) => return Err(f.error),
            }
        }
    }

    async fn upload(self: &Arc<Self>, key: &str, path: &Path, mode: Mode) -> Result<Stored, Error> {
        check_key(key)?;
        let meta = tokio::fs::metadata(path)
            .await
            .map_err(|e| Error::io("stat", path, e))?;
        if !meta.is_file() {
            let not_a_file = io::Error::new(io::ErrorKind::InvalidInput, "not a file");
            return Err(Error::io("open", path, not_a_file));
        }
        let len = meta.len();
        let full = self.full_key(key);
        if len <= self.part_size {
            self.put_whole(&full, path, len, mode).await
        } else {
            self.put_parts(&full, path, len, mode).await
        }
    }

    async fn put_whole(
        &self,
        full: &str,
        path: &Path,
        len: u64,
        mode: Mode,
    ) -> Result<Stored, Error> {
        self.retrying(|| async {
            let call = Call::new(Method::PUT, full)
                .headers(mode.headers())
                .payload(Payload::File {
                    path,
                    offset: 0,
                    len,
                });
            match self.send_once("put", &call).await? {
                Reply::Ok(_) => Ok(Stored::New),
                Reply::Exists => Ok(Stored::Existing),
                Reply::NotFound => Err(Failure::fatal(Error::remote(
                    "put",
                    Some(404),
                    "NotFound",
                    "the bucket was not found",
                ))),
            }
        })
        .await
    }

    /// A multipart upload: start it, send the parts, finish it. A failure
    /// aborts it, so that what was sent is not kept.
    async fn put_parts(
        self: &Arc<Self>,
        full: &str,
        path: &Path,
        len: u64,
        mode: Mode,
    ) -> Result<Stored, Error> {
        let size = part_size(len, self.part_size);
        let id = self.initiate(full).await?;
        let outcome = async {
            let etags = self.send_parts(full, &id, path, len, size).await?;
            self.complete(full, &id, &etags, mode).await
        }
        .await;
        if !matches!(outcome, Ok(Stored::New)) {
            self.abort(full, &id).await;
        }
        outcome
    }

    async fn initiate(&self, full: &str) -> Result<String, Error> {
        self.retrying(|| async {
            let call = Call::new(Method::POST, full).query("uploads", "");
            let Reply::Ok(response) = self.send_once("put", &call).await? else {
                return Err(Failure::fatal(Error::remote(
                    "put",
                    Some(404),
                    "NotFound",
                    "the bucket was not found",
                )));
            };
            let body = read_small(response, ERROR_LIMIT, BODY_WAIT)
                .await
                .map_err(|why| Failure::retry(Error::remote("put", None, "BodyFailed", why)))?;
            let text = String::from_utf8_lossy(&body);
            xml::text(&text, "UploadId")
                .filter(|id| !id.is_empty())
                .map(std::borrow::Cow::into_owned)
                .ok_or_else(|| {
                    Failure::fatal(Error::remote(
                        "put",
                        Some(200),
                        "BadResponse",
                        "no upload id",
                    ))
                })
        })
        .await
    }

    /// Send every part, `parallel` at a time, and give the `ETag` of each in
    /// order. The first part to fail for good ends it: the parts still
    /// running are dropped, and with them the reads of the file.
    async fn send_parts(
        self: &Arc<Self>,
        full: &str,
        id: &str,
        path: &Path,
        len: u64,
        size: u64,
    ) -> Result<Vec<String>, Error> {
        let count = len.div_ceil(size);
        let mut etags = vec![String::new(); usize::try_from(count).unwrap_or(usize::MAX)];
        let mut tasks = JoinSet::new();
        let mut next = 0;
        loop {
            while next < count && tasks.len() < self.parallel {
                let (this, full, id, path) = (
                    self.clone(),
                    full.to_owned(),
                    id.to_owned(),
                    path.to_owned(),
                );
                let offset = next * size;
                let part_len = size.min(len - offset);
                let number = next + 1;
                tasks.spawn(async move {
                    let etag = this
                        .send_part(&full, &id, &path, number, offset, part_len)
                        .await?;
                    Ok::<_, Error>((number, etag))
                });
                next += 1;
            }
            match tasks.join_next().await {
                None => return Ok(etags),
                Some(Ok(Ok((number, etag)))) => etags[(number - 1) as usize] = etag,
                Some(Ok(Err(e))) => return Err(e),
                Some(Err(e)) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                Some(Err(_)) => {
                    let gone =
                        io::Error::new(io::ErrorKind::Interrupted, "the runtime is shutting down");
                    return Err(Error::io("run", path, gone));
                }
            }
        }
    }

    async fn send_part(
        &self,
        full: &str,
        id: &str,
        path: &Path,
        number: u64,
        offset: u64,
        len: u64,
    ) -> Result<String, Error> {
        self.retrying(|| async {
            let call = Call::new(Method::PUT, full)
                .query("partNumber", number.to_string())
                .query("uploadId", id)
                .payload(Payload::File { path, offset, len });
            let Reply::Ok(response) = self.send_once("put", &call).await? else {
                return Err(Failure::fatal(Error::remote(
                    "put",
                    Some(404),
                    "NoSuchUpload",
                    "the upload is gone",
                )));
            };
            response
                .headers()
                .get(ETAG)
                .and_then(|etag| etag.to_str().ok())
                .map(str::to_owned)
                .ok_or_else(|| {
                    Failure::fatal(Error::remote(
                        "put",
                        Some(200),
                        "BadResponse",
                        "a part came back with no ETag",
                    ))
                })
        })
        .await
    }

    async fn complete(
        &self,
        full: &str,
        id: &str,
        etags: &[String],
        mode: Mode,
    ) -> Result<Stored, Error> {
        let mut list = String::from("<CompleteMultipartUpload>");
        for (i, etag) in etags.iter().enumerate() {
            let _ = write!(
                list,
                "<Part><PartNumber>{}</PartNumber><ETag>{etag}</ETag></Part>",
                i + 1
            );
        }
        list.push_str("</CompleteMultipartUpload>");
        let list = Bytes::from(list);
        self.retrying(|| async {
            let call = Call::new(Method::POST, full)
                .query("uploadId", id)
                .headers(mode.headers())
                .payload(Payload::Bytes(list.clone()));
            let response = match self.send_once("put", &call).await? {
                Reply::Ok(response) => response,
                Reply::Exists => return Ok(Stored::Existing),
                Reply::NotFound => {
                    return Err(Failure::fatal(Error::remote(
                        "put",
                        Some(404),
                        "NoSuchUpload",
                        "the upload is gone",
                    )));
                }
            };
            let body = read_small(response, ERROR_LIMIT, BODY_WAIT)
                .await
                .map_err(|why| Failure::retry(Error::remote("put", None, "BodyFailed", why)))?;
            let text = String::from_utf8_lossy(&body);
            // S3 can answer 200 and then say, in the body, that it failed.
            if text.contains("<Error>") {
                let code = xml::text(&text, "Code")
                    .map(std::borrow::Cow::into_owned)
                    .unwrap_or_default();
                let message = xml::text(&text, "Message")
                    .map(std::borrow::Cow::into_owned)
                    .unwrap_or_default();
                let retry = matches!(code.as_str(), "InternalError" | "SlowDown");
                return Err(Failure {
                    error: Error::remote("put", Some(200), &code, message),
                    retry,
                });
            }
            Ok(Stored::New)
        })
        .await
    }

    /// Drop an upload and the parts it holds, once and without waiting on
    /// the answer: a bucket's lifecycle rule collects what this misses.
    async fn abort(&self, full: &str, id: &str) {
        let call = Call::new(Method::DELETE, full).query("uploadId", id);
        let _ = self.send_once("abort", &call).await;
    }

    async fn fetch(&self, key: &str, dest: &Path) -> Result<u64, Error> {
        check_key(key)?;
        let full = self.full_key(key);
        let tmp = TempFile::new(part_path(dest));
        let size = self.retrying(|| self.download(&full, key, &tmp)).await?;
        tmp.publish(dest)?;
        Ok(size)
    }

    /// One try at the object, written to `tmp` as it arrives and synced.
    async fn download(&self, full: &str, key: &str, tmp: &TempFile) -> Result<u64, Failure> {
        let call = Call::new(Method::GET, full);
        let response = match self.send_once("get", &call).await? {
            Reply::Ok(response) => response,
            Reply::NotFound => {
                return Err(Failure::fatal(Error::NotFound {
                    key: key.to_owned(),
                }));
            }
            Reply::Exists => {
                return Err(Failure::fatal(Error::remote(
                    "get",
                    Some(412),
                    "PreconditionFailed",
                    "",
                )));
            }
        };
        let expected = response
            .headers()
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok());
        let io_error = |op, e| Failure::fatal(Error::io(op, tmp.path(), e));
        let file = File::create(tmp.path())
            .await
            .map_err(|e| io_error("create", e))?;
        let mut out = BufWriter::with_capacity(WRITE_BUFFER, file);
        let mut body = response.into_body();
        let mut size = 0u64;
        loop {
            let frame = match tokio::time::timeout(BODY_WAIT, body.frame()).await {
                Ok(Some(Ok(frame))) => frame,
                Ok(None) => break,
                Ok(Some(Err(e))) => {
                    return Err(Failure::retry(Error::remote(
                        "get",
                        None,
                        "BodyFailed",
                        chain(&e),
                    )));
                }
                Err(_) => {
                    let message =
                        format!("the object stopped arriving for {}s", BODY_WAIT.as_secs());
                    return Err(Failure::retry(Error::remote(
                        "get", None, "Timeout", message,
                    )));
                }
            };
            if let Ok(data) = frame.into_data() {
                size += data.len() as u64;
                out.write_all(&data)
                    .await
                    .map_err(|e| io_error("write", e))?;
            }
        }
        if expected.is_some_and(|n| n != size) {
            let message = format!("{size} bytes arrived of {}", expected.unwrap_or(0));
            return Err(Failure::retry(Error::remote(
                "get",
                None,
                "Truncated",
                message,
            )));
        }
        out.flush().await.map_err(|e| io_error("write", e))?;
        out.get_ref()
            .sync_all()
            .await
            .map_err(|e| io_error("sync", e))?;
        Ok(size)
    }

    async fn stat(&self, key: &str) -> Result<Option<ObjectInfo>, Error> {
        check_key(key)?;
        let full = self.full_key(key);
        self.retrying(|| async {
            let call = Call::new(Method::HEAD, &full);
            let response = match self.send_once("head", &call).await? {
                Reply::Ok(response) => response,
                Reply::NotFound | Reply::Exists => return Ok(None),
            };
            let headers = response.headers();
            let size = headers
                .get(CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse().ok());
            let modified = headers
                .get(LAST_MODIFIED)
                .and_then(|v| v.to_str().ok())
                .and_then(time::parse_http_date);
            match (size, modified) {
                (Some(size), Some(modified)) => Ok(Some(ObjectInfo {
                    key: key.to_owned(),
                    size,
                    modified,
                })),
                _ => Err(Failure::fatal(Error::remote(
                    "head",
                    Some(200),
                    "BadResponse",
                    "no size or no last-modified time",
                ))),
            }
        })
        .await
    }

    async fn remove(&self, key: &str) -> Result<(), Error> {
        check_key(key)?;
        let full = self.full_key(key);
        self.retrying(|| async {
            let call = Call::new(Method::DELETE, &full);
            // Gone either way.
            self.send_once("delete", &call).await.map(|_| ())
        })
        .await
    }

    async fn scan(&self, prefix: &str, after: Option<&str>) -> Result<Vec<ObjectInfo>, Error> {
        check_prefix(prefix)?;
        if let Some(after) = after {
            check_prefix(after)?;
        }
        let full_prefix = self.full_key(prefix);
        let full_after = after.map(|a| self.full_key(a));
        let mut found = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let (page, next) = self
                .retrying(|| async {
                    let mut call = Call::bucket(Method::GET)
                        .query("list-type", "2")
                        .query("prefix", &full_prefix);
                    match (&token, &full_after) {
                        (Some(token), _) => call = call.query("continuation-token", token),
                        (None, Some(after)) => call = call.query("start-after", after),
                        (None, None) => {}
                    }
                    let Reply::Ok(response) = self.send_once("list", &call).await? else {
                        return Err(Failure::fatal(Error::remote(
                            "list",
                            Some(404),
                            "NotFound",
                            "the bucket was not found",
                        )));
                    };
                    let body =
                        read_small(response, PAGE_LIMIT, BODY_WAIT)
                            .await
                            .map_err(|why| {
                                Failure::retry(Error::remote("list", None, "BodyFailed", why))
                            })?;
                    parse_page(&self.prefix, &String::from_utf8_lossy(&body))
                        .map_err(Failure::fatal)
                })
                .await?;
            found.extend(page);
            match next {
                Some(next) => token = Some(next),
                None => return Ok(found),
            }
        }
    }
}

/// The objects of one page of a listing, with their keys as the archive
/// names them (`prefix` taken off), and the token for the next page when there
/// is one.
fn parse_page(prefix: &str, page: &str) -> Result<(Vec<ObjectInfo>, Option<String>), Error> {
    let bad = |why: &str| Error::remote("list", Some(200), "BadResponse", why);
    let mut objects = Vec::new();
    for entry in xml::elements(page, "Contents") {
        let key = xml::text(entry, "Key").ok_or_else(|| bad("an entry has no key"))?;
        let size = xml::text(entry, "Size").and_then(|s| s.parse().ok());
        let modified = xml::text(entry, "LastModified").and_then(|s| time::parse_iso8601(&s));
        let (Some(size), Some(modified)) = (size, modified) else {
            return Err(bad("an entry has no size or no last-modified time"));
        };
        // A key that is not an archive's: another's, or put by a tool.
        let Some(key) = key.strip_prefix(prefix) else {
            continue;
        };
        if check_key(key).is_ok() {
            objects.push(ObjectInfo {
                key: key.to_owned(),
                size,
                modified,
            });
        }
    }
    let truncated = xml::text(page, "IsTruncated").is_some_and(|t| t == "true");
    let next = if truncated {
        let token = xml::text(page, "NextContinuationToken")
            .ok_or_else(|| bad("a truncated listing has no token"))?;
        Some(token.into_owned())
    } else {
        None
    };
    Ok((objects, next))
}

impl S3Archive {
    /// Read `body` as every answer of S3 is read: as a page of a listing under
    /// `prefix`, as an error, as the start of a multipart upload, and its text
    /// as a date. For the fuzz target (`server/fuzz`) and for nothing else: what
    /// a bucket, or whatever stands in its place, sends is bytes that no code
    /// of ours wrote, and none of them may panic. The count is for the fuzzer's
    /// coverage; an archive key that does not pass the archive's own check is
    /// a panic.
    #[doc(hidden)]
    #[must_use]
    pub fn read_response_for_fuzzing(prefix: &str, body: &[u8]) -> usize {
        let text = String::from_utf8_lossy(body);
        let mut seen = 0;
        if let Ok((objects, next)) = parse_page(prefix, &text) {
            for object in &objects {
                assert!(check_key(&object.key).is_ok(), "{:?}", object.key);
            }
            seen += objects.len() + usize::from(next.is_some());
        }
        for name in ["Code", "Message", "UploadId", "ETag"] {
            seen += xml::text(&text, name).map_or(0, |found| found.len());
        }
        seen += usize::from(text.contains("<Error>"));
        seen + usize::from(time::parse_iso8601(&text).is_some())
            + usize::from(time::parse_http_date(&text).is_some())
    }
}

impl Archive for S3Archive {
    async fn put(&self, key: &str, path: &Path) -> Result<(), Error> {
        self.inner
            .upload(key, path, Mode::Replace)
            .await
            .map(|_| ())
    }

    async fn put_if_absent(&self, key: &str, path: &Path) -> Result<Stored, Error> {
        self.inner.upload(key, path, Mode::IfAbsent).await
    }

    async fn get(&self, key: &str, path: &Path) -> Result<u64, Error> {
        self.inner.fetch(key, path).await
    }

    async fn head(&self, key: &str) -> Result<Option<ObjectInfo>, Error> {
        self.inner.stat(key).await
    }

    async fn list(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> Result<Vec<ObjectInfo>, Error> {
        self.inner.scan(prefix, start_after).await
    }

    async fn delete(&self, key: &str) -> Result<(), Error> {
        self.inner.remove(key).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parts_are_sized_to_fit_ten_thousand() {
        assert_eq!(part_size(100 * MIB, 32 * MIB), 32 * MIB);
        assert_eq!(part_size(5 * 1024 * MIB, 32 * MIB), 32 * MIB);
        // 5 TiB, S3's largest object, in 10,000 parts of at least 524 MiB.
        let tib5 = 5 * 1024 * 1024 * MIB;
        let size = part_size(tib5, 32 * MIB);
        assert!(
            size * MAX_PARTS >= tib5 && size.is_multiple_of(MIB) && size < MAX_PART,
            "{size}"
        );
        assert_eq!(part_size(0, MIN_PART), MIN_PART);
    }

    #[test]
    fn pauses_grow_and_stay_bounded() {
        for attempt in 1..=40 {
            let pause = backoff(attempt);
            let full = (BACKOFF * 2u32.saturating_pow((attempt - 1).min(10))).min(MAX_BACKOFF);
            assert!(
                pause >= full / 2 && pause <= full,
                "attempt {attempt}: {pause:?}"
            );
        }
    }

    #[test]
    fn a_configuration_is_checked() {
        let ok = |edit: fn(&mut S3Config)| {
            let mut config = S3Config::new("my-bucket");
            edit(&mut config);
            S3Archive::new(config).map(|_| ())
        };
        assert!(ok(|_| {}).is_ok());
        assert!(ok(|c| c.endpoint = Some("http://127.0.0.1:9000/".into())).is_ok());
        assert!(ok(|c| c.prefix = "prod/hashtally".into()).is_ok());
        for edit in [
            (|c: &mut S3Config| c.bucket = "AB".into()) as fn(&mut S3Config),
            |c| c.bucket = "Upper-Case".into(),
            |c| c.bucket = "-leading".into(),
            |c| c.bucket = "dotted.name".into(),
            |c| c.region = String::new(),
            |c| c.region = "US_EAST".into(),
            |c| c.prefix = "../up".into(),
            |c| c.prefix = "/abs".into(),
            |c| c.part_size = MIB,
            |c| c.part_size = 6 * 1024 * MIB,
            |c| c.parallel_parts = 0,
            |c| c.endpoint = Some("127.0.0.1:9000".into()),
            |c| c.endpoint = Some("http://user@host".into()),
            |c| c.endpoint = Some("http://".into()),
        ] {
            assert!(matches!(ok(edit), Err(Error::Config(_))));
        }
    }

    #[test]
    fn a_target_places_the_bucket() {
        let aws = Target {
            https: true,
            authority: "b.s3.us-east-1.amazonaws.com".into(),
            path_bucket: None,
        };
        assert_eq!(aws.path(Some("p/k")), "/p/k");
        assert_eq!(aws.path(None), "/");
        let local = Target {
            https: false,
            authority: "127.0.0.1:9000".into(),
            path_bucket: Some("b".into()),
        };
        assert_eq!(local.path(Some("p/k")), "/b/p/k");
        assert_eq!(local.path(None), "/b");
    }
}
