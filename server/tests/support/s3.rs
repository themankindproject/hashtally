//! An S3 on loopback: the requests as they are sent, and a bucket in memory.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use hashtally_server::archive::{Credentials, S3Config};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

/// A configuration for the bucket of a fake at `endpoint`.
pub fn config(endpoint: &str) -> S3Config {
    let mut config = S3Config::new("wire-bucket");
    config.endpoint = Some(endpoint.to_owned());
    config.credentials = Some(Credentials::new(
        "AKIDEXAMPLE",
        "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
    ));
    config.prefix = "pre".to_owned();
    config
}

/// What the server was sent.
#[derive(Clone, Debug)]
pub struct Seen {
    pub method: String,
    pub path: String,
    pub query: HashMap<String, String>,
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
}

impl Seen {
    pub fn header(&self, name: &str) -> &str {
        self.headers.get(name).map_or("", String::as_str)
    }
}

/// A status, headers and a body.
pub type Reply = (u16, Vec<(&'static str, String)>, Vec<u8>);

pub fn xml(status: u16, body: &str) -> Reply {
    let headers = vec![("content-type", "application/xml".to_owned())];
    (status, headers, body.as_bytes().to_vec())
}

pub fn xml_error(status: u16, code: &str, message: &str) -> Reply {
    xml(
        status,
        &format!("<Error><Code>{code}</Code><Message>{message}</Message></Error>"),
    )
}

fn decode(s: &str) -> String {
    let mut out = Vec::new();
    let b = s.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            out.push(u8::from_str_radix(&s[i + 1..i + 3], 16).expect("hex"));
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out).expect("utf-8")
}

pub async fn read_request(reader: &mut BufReader<TcpStream>) -> Option<Seen> {
    let mut line = String::new();
    if reader.read_line(&mut line).await.ok()? == 0 {
        return None;
    }
    let mut parts = line.split_whitespace();
    let method = parts.next()?.to_owned();
    let target = parts.next()?.to_owned();
    let mut headers = HashMap::new();
    loop {
        let mut h = String::new();
        reader.read_line(&mut h).await.ok()?;
        let h = h.trim_end();
        if h.is_empty() {
            break;
        }
        let (name, value) = h.split_once(':')?;
        headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
    }
    assert!(
        !headers.contains_key("transfer-encoding"),
        "a body of known size is sent with its length, not chunked: {headers:?}"
    );
    let len: usize = headers
        .get("content-length")
        .map_or(0, |l| l.parse().expect("length"));
    let mut body = vec![0; len];
    reader.read_exact(&mut body).await.ok()?;
    let (path, query) = target.split_once('?').unwrap_or((&target, ""));
    let query = query
        .split('&')
        .filter(|kv| !kv.is_empty())
        .map(|kv| {
            let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
            (decode(k), decode(v))
        })
        .collect();
    Some(Seen {
        method,
        path: decode(path),
        query,
        headers,
        body,
    })
}

pub async fn write_reply(
    stream: &mut TcpStream,
    (status, mut headers, body): Reply,
) -> std::io::Result<()> {
    if !headers.iter().any(|(k, _)| *k == "content-length") {
        headers.push(("content-length", body.len().to_string()));
    }
    let mut head = format!("HTTP/1.1 {status} X\r\n");
    for (k, v) in headers {
        let _ = write!(head, "{k}: {v}\r\n");
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(&body).await
}

/// A write the bucket was asked for.
#[derive(Clone, Debug)]
pub struct Put {
    pub key: String,
    pub len: usize,
    pub conditional: bool,
    /// A conditional write that found the object there and was refused.
    pub refused: bool,
}

#[derive(Default)]
pub struct Bucket {
    /// Object keys (with the archive's prefix) to bytes and the second they were
    /// written, by the clock below.
    pub objects: BTreeMap<String, (Vec<u8>, u64)>,
    pub writes: Vec<Put>,
    /// Writes that replaced an object with other bytes.
    pub clobbered: Vec<String>,
    /// The second a write is stamped with; 0 for the system's.
    pub clock: u64,
    /// Answer everything with S3's refusal of the clock.
    pub skewed: bool,
    /// Refuse a delete (403) once this many have been taken.
    pub deletes_allowed: Option<usize>,
    pub deletes: usize,
    pub lists: usize,
    pub list_pages: usize,
    pub requests: usize,
}

/// A server of one [`Bucket`].
pub struct Fake {
    pub endpoint: String,
    bucket: Arc<Mutex<Bucket>>,
}

impl Fake {
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let bucket = Arc::new(Mutex::new(Bucket::default()));
        let kept = bucket.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let bucket = kept.clone();
                tokio::spawn(async move {
                    let mut reader = BufReader::new(stream);
                    while let Some(request) = read_request(&mut reader).await {
                        let reply = answer(&bucket, &request);
                        if write_reply(reader.get_mut(), reply).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        Self {
            endpoint: format!("http://{addr}"),
            bucket,
        }
    }

    pub fn with<T>(&self, f: impl FnOnce(&mut Bucket) -> T) -> T {
        f(&mut self.bucket.lock().unwrap_or_else(PoisonError::into_inner))
    }

    pub fn writes(&self) -> Vec<Put> {
        self.with(|b| b.writes.clone())
    }

    pub fn created(&self) -> Vec<Put> {
        self.writes().into_iter().filter(|w| !w.refused).collect()
    }

    pub fn created_bytes(&self) -> usize {
        self.created().iter().map(|w| w.len).sum()
    }

    pub fn clear(&self) {
        self.with(|b| b.writes.clear());
    }
}

/// Days since 1970-01-01 to a date (Hinnant's `civil_from_days`).
fn civil(secs: u64) -> (i64, u32, u32, u64) {
    let days = i64::try_from(secs / 86_400).unwrap();
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = u32::try_from(doy - (153 * mp + 2) / 5 + 1).unwrap();
    let month = u32::try_from(if mp < 10 { mp + 3 } else { mp - 9 }).unwrap();
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day, (secs / 86_400 + 4) % 7)
}

fn iso(secs: u64) -> String {
    let (y, m, d, _) = civil(secs);
    let r = secs % 86_400;
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.000Z",
        r / 3600,
        r % 3600 / 60,
        r % 60
    )
}

fn http_date(secs: u64) -> String {
    const DAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let (y, m, d, wd) = civil(secs);
    let r = secs % 86_400;
    format!(
        "{}, {d:02} {} {y:04} {:02}:{:02}:{:02} GMT",
        DAYS[wd as usize],
        MONTHS[(m - 1) as usize],
        r / 3600,
        r % 3600 / 60,
        r % 60
    )
}

fn stamp(b: &Bucket) -> u64 {
    if b.clock != 0 {
        return b.clock;
    }
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

/// The keys a page of a listing holds.
pub const PAGE: usize = 4;

/// One request of the fake: S3's path-style object calls on one bucket.
#[allow(clippy::too_many_lines, reason = "one match on the calls of S3")]
fn answer(bucket: &Mutex<Bucket>, r: &Seen) -> Reply {
    let mut b = bucket.lock().unwrap_or_else(PoisonError::into_inner);
    b.requests += 1;
    let head = r.method == "HEAD";
    if b.skewed {
        return if head {
            (403, vec![("content-length", "0".to_owned())], Vec::new())
        } else {
            xml_error(
                403,
                "RequestTimeTooSkewed",
                "The difference between the request time and the current time is too large.",
            )
        };
    }
    let Some(rest) = r.path.strip_prefix("/wire-bucket") else {
        return xml_error(404, "NoSuchBucket", "no such bucket");
    };
    let key = rest.strip_prefix('/').unwrap_or(rest).to_owned();
    match r.method.as_str() {
        "PUT" => {
            assert!(
                !r.query.contains_key("uploadId") && !r.query.contains_key("uploads"),
                "the files here are small: no multipart"
            );
            let conditional = r.header("if-none-match") == "*";
            let exists = b.objects.get(&key).map(|(bytes, _)| *bytes != r.body);
            let refused = conditional && exists.is_some();
            b.writes.push(Put {
                key: key.clone(),
                len: r.body.len(),
                conditional,
                refused,
            });
            if refused {
                return xml_error(
                    412,
                    "PreconditionFailed",
                    "At least one of the pre-conditions you specified did not hold",
                );
            }
            if exists == Some(true) {
                b.clobbered.push(key.clone());
            }
            let at = stamp(&b);
            b.objects.insert(key, (r.body.clone(), at));
            (200, vec![("etag", "\"fake\"".to_owned())], Vec::new())
        }
        "GET" if r.query.get("list-type").is_some_and(|v| v == "2") => {
            b.list_pages += 1;
            if !r.query.contains_key("continuation-token") {
                b.lists += 1;
            }
            let prefix = r.query.get("prefix").cloned().unwrap_or_default();
            let after = r
                .query
                .get("continuation-token")
                .or_else(|| r.query.get("start-after"))
                .cloned()
                .unwrap_or_default();
            let mut keys = b
                .objects
                .iter()
                .filter(|(k, _)| k.starts_with(&prefix) && **k > after);
            let page: Vec<_> = keys.by_ref().take(PAGE).collect();
            let more = keys.next().is_some();
            let mut xml = String::from("<ListBucketResult>");
            let _ = write!(xml, "<IsTruncated>{more}</IsTruncated>");
            if more {
                let _ = write!(
                    xml,
                    "<NextContinuationToken>{}</NextContinuationToken>",
                    page.last().unwrap().0
                );
            }
            for (k, (bytes, at)) in page {
                let _ = write!(
                    xml,
                    "<Contents><Key>{k}</Key><LastModified>{}</LastModified><Size>{}</Size></Contents>",
                    iso(*at),
                    bytes.len()
                );
            }
            xml.push_str("</ListBucketResult>");
            (
                200,
                vec![("content-type", "application/xml".to_owned())],
                xml.into_bytes(),
            )
        }
        "GET" => match b.objects.get(&key) {
            Some((bytes, _)) => (200, Vec::new(), bytes.clone()),
            None => xml_error(404, "NoSuchKey", "The specified key does not exist."),
        },
        "HEAD" => match b.objects.get(&key) {
            Some((bytes, at)) => (
                200,
                vec![
                    ("content-length", bytes.len().to_string()),
                    ("last-modified", http_date(*at)),
                ],
                Vec::new(),
            ),
            None => (404, vec![("content-length", "0".to_owned())], Vec::new()),
        },
        "DELETE" => {
            if b.deletes_allowed
                .is_some_and(|allowed| b.deletes >= allowed)
            {
                return xml_error(403, "AccessDenied", "Access Denied");
            }
            b.deletes += 1;
            b.objects.remove(&key);
            (204, Vec::new(), Vec::new())
        }
        other => panic!("{other} {}", r.path),
    }
}
