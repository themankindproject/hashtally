//! Archived checkpoints against S3 and against a running node.
//!
//! A stateful fake S3 server on loopback keeps objects, answers a conditional
//! create (`If-None-Match: *`) as S3 does and counts every write, so that
//! what an upload sends, and that nothing is ever overwritten, can be read off
//! it. A node is started in this process (directory archive) and as the real
//! binary (S3 archive, and a clock S3 refuses).
#![cfg(unix)]

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use tower::ServiceExt;

use hashtally::{CatalogStore, ReferenceDigest, ReferenceDigests, verify};
use hashtally_server::archive::checkpoints::{Uploader, describe, fetch, list};
use hashtally_server::archive::{Credentials, DirArchive, Error, S3Archive, S3Config};
use hashtally_server::{ArchiveBackend, ArchiveConfig, Config, Log, Node, Source};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader as AsyncBufReader};
use tokio::net::TcpListener;

#[path = "group/certs.rs"]
mod certs;
#[path = "group/credentials.rs"]
mod credentials;

const BINARY: &str = env!("CARGO_BIN_EXE_hashtally-server");

/// A scratch directory removed at the end.
struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let base =
            std::env::var_os("HASHTALLY_TEST_DIR").map_or_else(std::env::temp_dir, PathBuf::from);
        let dir = base.join(format!(
            "hashtally-archived-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("a directory");
        Self(dir)
    }

    fn sub(&self, name: &str) -> PathBuf {
        let path = self.0.join(name);
        fs::create_dir_all(&path).expect("a directory");
        path
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

// --------------------------------------------------------------- the fake S3

/// A write the fake took.
#[derive(Clone, Debug)]
struct Put {
    key: String,
    len: usize,
    conditional: bool,
    /// A conditional write that found the object there and was refused.
    refused: bool,
}

#[derive(Default)]
struct Bucket {
    /// Object keys (with the archive's prefix) to bytes and the second they
    /// were written.
    objects: BTreeMap<String, (Vec<u8>, u64)>,
    writes: Vec<Put>,
    /// Writes that replaced an object with other bytes.
    clobbered: Vec<String>,
    /// Answer everything with the clock refusal.
    skewed: bool,
    requests: usize,
}

struct Fake {
    endpoint: String,
    bucket: Arc<Mutex<Bucket>>,
}

impl Fake {
    fn with<T>(&self, f: impl FnOnce(&mut Bucket) -> T) -> T {
        f(&mut self.bucket.lock().unwrap_or_else(PoisonError::into_inner))
    }

    fn writes(&self) -> Vec<Put> {
        self.with(|b| b.writes.clone())
    }

    fn created(&self) -> Vec<Put> {
        self.writes().into_iter().filter(|w| !w.refused).collect()
    }

    fn created_bytes(&self) -> usize {
        self.created().iter().map(|w| w.len).sum()
    }

    fn clear(&self) {
        self.with(|b| b.writes.clear());
    }
}

struct Seen {
    method: String,
    path: String,
    query: HashMap<String, String>,
    headers: HashMap<String, String>,
    body: Vec<u8>,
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

async fn read_request(reader: &mut AsyncBufReader<tokio::net::TcpStream>) -> Option<Seen> {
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

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn xml_error(
    status: u16,
    code: &str,
    message: &str,
) -> (u16, Vec<(&'static str, String)>, Vec<u8>) {
    let body = format!("<Error><Code>{code}</Code><Message>{message}</Message></Error>");
    (
        status,
        vec![("content-type", "application/xml".to_owned())],
        body.into_bytes(),
    )
}

/// One request of the fake: S3's path-style object calls on one bucket.
#[allow(clippy::too_many_lines, reason = "one match on the calls of S3")]
fn answer(bucket: &Mutex<Bucket>, r: &Seen) -> (u16, Vec<(&'static str, String)>, Vec<u8>) {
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
            let conditional = r.headers.get("if-none-match").is_some_and(|v| v == "*");
            let len = r.body.len();
            let exists = b.objects.get(&key).map(|(bytes, _)| bytes.clone());
            if conditional && exists.is_some() {
                b.writes.push(Put {
                    key,
                    len,
                    conditional,
                    refused: true,
                });
                return xml_error(
                    412,
                    "PreconditionFailed",
                    "At least one of the pre-conditions you specified did not hold",
                );
            }
            if exists.is_some_and(|old| old != r.body) {
                b.clobbered.push(key.clone());
            }
            b.writes.push(Put {
                key: key.clone(),
                len,
                conditional,
                refused: false,
            });
            b.objects.insert(key, (r.body.clone(), now()));
            (200, vec![("etag", "\"fake\"".to_owned())], Vec::new())
        }
        "GET" if r.query.get("list-type").is_some_and(|v| v == "2") => {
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
            let page: Vec<_> = keys.by_ref().take(4).collect();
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
            b.objects.remove(&key);
            (204, Vec::new(), Vec::new())
        }
        other => panic!("{other} {}", r.path),
    }
}

async fn serve_connection(stream: tokio::net::TcpStream, bucket: Arc<Mutex<Bucket>>) {
    let mut reader = AsyncBufReader::new(stream);
    while let Some(request) = read_request(&mut reader).await {
        let (status, mut headers, body) = answer(&bucket, &request);
        if !headers.iter().any(|(k, _)| *k == "content-length") {
            headers.push(("content-length", body.len().to_string()));
        }
        let mut head = format!("HTTP/1.1 {status} X\r\n");
        for (k, v) in headers {
            let _ = write!(head, "{k}: {v}\r\n");
        }
        head.push_str("\r\n");
        let stream = reader.get_mut();
        if stream.write_all(head.as_bytes()).await.is_err()
            || stream.write_all(&body).await.is_err()
        {
            return;
        }
    }
}

async fn fake() -> Fake {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let bucket = Arc::new(Mutex::new(Bucket::default()));
    let kept = bucket.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(serve_connection(stream, kept.clone()));
        }
    });
    Fake {
        endpoint: format!("http://{addr}"),
        bucket,
    }
}

fn s3(fake: &Fake) -> S3Archive {
    let mut config = S3Config::new("wire-bucket");
    config.endpoint = Some(fake.endpoint.clone());
    config.credentials = Some(Credentials::new(
        "AKIDEXAMPLE",
        "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
    ));
    config.prefix = "pre".to_owned();
    config.retries = 3;
    S3Archive::new(config).expect("a valid configuration")
}

// -------------------------------------------------------- checkpoints to make

fn metadata(index: u64) -> Vec<u8> {
    let mut bytes = b"HTCP".to_vec();
    bytes.extend_from_slice(&1u16.to_le_bytes());
    bytes.extend_from_slice(&[0, 0]);
    for word in [1u64, 1, index] {
        bytes.extend_from_slice(&word.to_le_bytes());
    }
    bytes
}

fn grow(store: &mut CatalogStore, refs: std::ops::Range<u32>, index: u64) {
    for n in refs {
        let mut key = [9; 16];
        key[12..].copy_from_slice(&n.to_be_bytes());
        let rows: Vec<(u32, u32)> = (0..80).map(|i| (n * 31 + i * 17 % 4093, i * 5)).collect();
        store.upsert(key, 1, rows).expect("an upsert");
    }
    store.set_metadata(metadata(index));
    store.save().expect("a save");
}

fn pin(store: &Path, into: &Path) -> PathBuf {
    hashtally::replica::link(store, into).expect("a pin");
    into.to_owned()
}

fn digests(dir: &Path) -> Vec<ReferenceDigest> {
    let store = CatalogStore::open(dir).expect("a store opens");
    ReferenceDigests::compute(store.catalog(), store.keys(), 1)
        .iter()
        .collect()
}

/// What a store that is open holds: the digest of every live reference.
fn held(store: &CatalogStore) -> Vec<ReferenceDigest> {
    ReferenceDigests::compute(store.catalog(), store.keys(), 1)
        .iter()
        .collect()
}

fn is_clean(dir: &Path) {
    let report = verify::dir(dir);
    assert!(report.is_clean(), "{:?}", report.faults);
}

// ------------------------------------------------------------------ S3 tests

#[tokio::test]
async fn checkpoints_go_to_s3_create_only_incremental_and_restore() {
    let dir = Dir::new("s3-roundtrip");
    let fake = fake().await;
    let archive = s3(&fake);
    let source = dir.sub("source");
    let mut live = CatalogStore::create(&source).unwrap();
    live.set_spill_postings(0);
    grow(&mut live, 0..120, 1000);
    let up = Uploader::new(archive.clone(), Some(1), dir.sub("work"));

    let first = up
        .archive_dir(&pin(&source, &dir.0.join("p1")), None)
        .await
        .expect("an upload");
    assert!(first.committed);
    let first_bytes = fake.created_bytes();
    assert_eq!(first.uploaded_bytes as usize, first_bytes);
    // Every object was made with a create-only write, the prefix is the
    // archive's, and the layout is the documented one.
    for w in fake.writes() {
        assert!(w.conditional, "{} was written as a replacement", w.key);
        assert!(w.key.starts_with("pre/checkpoints/"), "{}", w.key);
        assert!(
            ["files/", "manifests/", "points/"]
                .iter()
                .any(|p| w.key["pre/checkpoints/".len()..].starts_with(p)),
            "{}",
            w.key
        );
    }

    fake.clear();
    grow(&mut live, 120..126, 1100);
    let second = up
        .archive_dir(&pin(&source, &dir.0.join("p2")), None)
        .await
        .expect("a second upload");
    assert!(second.committed && second.kept_files >= 1, "{second:?}");
    let sent = fake.created_bytes();
    assert_eq!(second.uploaded_bytes as usize, sent);
    assert!(sent * 2 < first_bytes, "{sent} of {first_bytes}");

    // A repeat of the same checkpoint: the archive has it, nothing is written.
    fake.clear();
    let again = up
        .archive_dir(&pin(&source, &dir.0.join("p3")), None)
        .await
        .expect("a repeat");
    assert!(!again.committed);
    assert!(fake.writes().is_empty());

    // The listing pages (four keys a page here), and each checkpoint restores.
    let points = list(&archive, None).await.expect("a listing");
    assert_eq!(
        points.iter().map(|p| p.index).collect::<Vec<_>>(),
        [1000, 1100]
    );
    let scratch = dir.sub("scratch");
    let mut expected = [120, 126].into_iter();
    for (i, point) in points.iter().enumerate() {
        let d = describe(&archive, &point.key, &scratch)
            .await
            .expect("a description");
        let dest = dir.sub(&format!("restored{i}"));
        fetch(&archive, &d, &dest, 3).await.expect("a fetch");
        is_clean(&dest);
        assert_eq!(digests(&dest).len(), expected.next().unwrap());
    }
    assert_eq!(digests(&dir.0.join("restored1")), held(&live));
    assert!(fake.with(|b| b.clobbered.is_empty()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(
    clippy::many_single_char_names,
    reason = "node a and node b, their pins and uploaders"
)]
async fn two_uploaders_to_s3_leave_one_description_and_clobber_nothing() {
    let dir = Dir::new("s3-two");
    let fake = fake().await;
    // Two nodes of one history at one position, whose files differ.
    let (a, b) = (dir.sub("a"), dir.sub("b"));
    let mut live_a = CatalogStore::create(&a).unwrap();
    live_a.set_spill_postings(0);
    grow(&mut live_a, 0..60, 700);
    let mut live_b = CatalogStore::create(&b).unwrap();
    live_b.set_spill_postings(0);
    for n in 0..6u32 {
        grow(&mut live_b, n * 10..n * 10 + 10, 600 + u64::from(n));
    }
    grow(&mut live_b, 60..60, 700);
    let (pa, pb) = (pin(&a, &dir.0.join("pa")), pin(&b, &dir.0.join("pb")));

    // The two race, with a client each.
    let (x, y) = (
        Uploader::new(s3(&fake), Some(1), dir.sub("wx")),
        Uploader::new(s3(&fake), Some(2), dir.sub("wy")),
    );
    let (ra, rb) = tokio::join!(x.archive_dir(&pa, None), y.archive_dir(&pb, None));
    let (ra, rb) = (ra.expect("a"), rb.expect("b"));
    assert_eq!(ra.key, rb.key);
    assert_eq!(
        usize::from(ra.committed) + usize::from(rb.committed),
        1,
        "{ra:?} {rb:?}"
    );
    assert!(
        fake.with(|b| b.clobbered.is_empty()),
        "an object was replaced with other bytes"
    );
    assert!(fake.writes().iter().all(|w| w.conditional));
    let descriptions = fake
        .created()
        .iter()
        .filter(|w| w.key.contains("/points/"))
        .count();
    assert_eq!(descriptions, 1, "one description was made");

    // The loser's attempt at the description was refused by the server.
    let archive = s3(&fake);
    let points = list(&archive, None).await.unwrap();
    assert_eq!(points.len(), 1);
    let d = describe(&archive, &points[0].key, &dir.sub("s"))
        .await
        .unwrap();
    assert_eq!(d.node, Some(if ra.committed { 1 } else { 2 }));
    let dest = dir.sub("restored");
    fetch(&archive, &d, &dest, 3).await.expect("a fetch");
    is_clean(&dest);
    assert_eq!(digests(&dest), held(&live_a));
}

#[tokio::test]
async fn a_second_node_uploading_a_position_that_is_archived_is_refused_by_the_server_and_changes_nothing()
 {
    let dir = Dir::new("s3-late");
    let fake = fake().await;
    let (a, b) = (dir.sub("a"), dir.sub("b"));
    let mut live_a = CatalogStore::create(&a).unwrap();
    live_a.set_spill_postings(0);
    grow(&mut live_a, 0..30, 50);
    let mut live_b = CatalogStore::create(&b).unwrap();
    live_b.set_spill_postings(0);
    grow(&mut live_b, 0..15, 20);
    grow(&mut live_b, 15..30, 50);
    let first = Uploader::new(s3(&fake), Some(1), dir.sub("wa"))
        .archive_dir(&pin(&a, &dir.0.join("pa")), None)
        .await
        .unwrap();
    assert!(first.committed);
    let before = fake.with(|bk| bk.objects.clone());

    // The other node did not see it (its listing was stale): it goes ahead
    // and sends its description, which the server refuses.
    let late = Uploader::new(s3(&fake), Some(2), dir.sub("wb"));
    let outcome = late
        .archive_dir(&pin(&b, &dir.0.join("pb")), None)
        .await
        .unwrap();
    assert!(!outcome.committed);
    let after = fake.with(|bk| bk.objects.clone());
    for (key, (bytes, _)) in &before {
        assert_eq!(after[key].0, *bytes, "{key} changed");
    }
    assert!(fake.with(|bk| bk.clobbered.is_empty()));
}

#[tokio::test]
async fn s3s_refusal_for_the_clock_is_a_named_error_and_is_not_retried() {
    let dir = Dir::new("s3-skew");
    let fake = fake().await;
    fake.with(|b| b.skewed = true);
    let archive = s3(&fake);
    let e = list(&archive, None).await.expect_err("refused");
    assert!(e.is_clock_skew(), "{e}");
    assert!(e.to_string().contains("RequestTimeTooSkewed"), "{e}");
    assert_eq!(fake.with(|b| b.requests), 1, "a 403 is not sent again");

    let source = dir.sub("source");
    let mut live = CatalogStore::create(&source).unwrap();
    grow(&mut live, 0..5, 9);
    let up = Uploader::new(archive, Some(1), dir.sub("w"));
    // (A HEAD that is refused has no body to name the cause in, so an upload,
    // which begins with one, says only that it was forbidden; the node's loop
    // lists the archive first, which names it.)
    let e = up
        .archive_dir(&pin(&source, &dir.0.join("p")), None)
        .await
        .expect_err("refused");
    assert!(
        matches!(
            e,
            hashtally_server::archive::checkpoints::Error::Archive(Error::Remote {
                status: Some(403),
                ..
            })
        ),
        "{e}"
    );
    assert!(fake.with(|b| b.writes.is_empty()));
    // Another 403 is not the clock.
    let other = Error::Remote {
        op: "put",
        status: Some(403),
        code: "AccessDenied".into(),
        message: "no".into(),
    };
    assert!(!other.is_clock_skew());
}

// --------------------------------------------------------------- node tests

/// A TLS 1.3 client configuration that trusts the test process's authority.
#[allow(
    deprecated,
    reason = "rustls deprecates its ring provider; it is the one the server is built on"
)]
fn tls() -> Arc<rustls::ClientConfig> {
    static CONFIG: std::sync::OnceLock<Arc<rustls::ClientConfig>> = std::sync::OnceLock::new();
    CONFIG
        .get_or_init(|| {
            use rustls::pki_types::{CertificateDer, pem::PemObject};
            let mut roots = rustls::RootCertStore::empty();
            for ca in CertificateDer::pem_slice_iter(credentials::credentials().ca_pem().as_bytes())
            {
                roots.add(ca.expect("a certificate")).expect("a root");
            }
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            Arc::new(
                rustls::ClientConfig::builder_with_provider(provider)
                    .with_protocol_versions(&[&rustls::version::TLS13])
                    .expect("TLS 1.3")
                    .with_root_certificates(roots)
                    .with_no_client_auth(),
            )
        })
        .clone()
}

/// A GET or PUT to a node over TLS, with the token its route takes.
fn http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> (u16, Vec<u8>) {
    let tcp = TcpStream::connect(addr).expect("a connection");
    tcp.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    let name = rustls::pki_types::ServerName::try_from(credentials::CLIENT_NAME).expect("a name");
    let connection = rustls::ClientConnection::new(tls(), name).expect("a TLS client");
    let mut stream = rustls::StreamOwned::new(connection, tcp);
    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nhost: node\r\nconnection: close\r\ncontent-length: {}\r\n",
        body.len()
    );
    if let Some(bearer) = credentials::bearer_for(method, path) {
        let _ = write!(request, "authorization: {bearer}\r\n");
    }
    for (k, v) in headers {
        let _ = write!(request, "{k}: {v}\r\n");
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes()).unwrap();
    stream.write_all(body).unwrap();
    let mut raw = Vec::new();
    let _ = stream.read_to_end(&mut raw);
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("a head")
        + 4;
    let head = String::from_utf8_lossy(&raw[..split]).into_owned();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    let chunked = head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked");
    let mut body = raw[split..].to_vec();
    if chunked {
        let mut out = Vec::new();
        let mut rest = &body[..];
        loop {
            let line_end = rest.windows(2).position(|w| w == b"\r\n").unwrap();
            let n =
                usize::from_str_radix(std::str::from_utf8(&rest[..line_end]).unwrap().trim(), 16)
                    .unwrap();
            if n == 0 {
                break;
            }
            out.extend_from_slice(&rest[line_end + 2..line_end + 2 + n]);
            rest = &rest[line_end + 2 + n + 2..];
        }
        body = out;
    }
    (status, body)
}

/// The reference `n`: its UUID and its rows, as the write route takes them.
fn reference(n: u32) -> (String, Vec<u8>) {
    let mut key = [0xA5; 16];
    key[12..].copy_from_slice(&n.to_be_bytes());
    let mut uuid = String::new();
    for (i, byte) in key.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            uuid.push('-');
        }
        let _ = write!(uuid, "{byte:02x}");
    }
    let mut body = Vec::new();
    for i in 0..120u32 {
        body.extend_from_slice(&((n * 97 + i * 13) % 30_011).to_le_bytes());
        body.extend_from_slice(&(100 + i * 30).to_le_bytes());
    }
    (uuid, body)
}

fn put_ref(addr: SocketAddr, n: u32) {
    let (uuid, body) = reference(n);
    let (status, answer) = http(
        addr,
        "PUT",
        &format!("/v1/refs/{uuid}"),
        &[("x-version", "1")],
        &body,
    );
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&answer));
}

fn sample(text: &str, name: &str) -> Option<u64> {
    text.lines()
        .filter(|l| !l.starts_with('#'))
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
}

fn metrics(addr: SocketAddr) -> String {
    String::from_utf8(http(addr, "GET", "/metrics", &[], &[]).1).expect("text")
}

/// `PUT` the reference `n` to a router.
async fn put_to(router: &Router, n: u32) {
    let (uuid, body) = reference(n);
    let request = Request::put(format!("/v1/refs/{uuid}"))
        .header("x-version", "1")
        .body(Body::from(body))
        .unwrap();
    let response = router
        .clone()
        .oneshot(credentials::authorized(request))
        .await
        .expect("an answer");
    assert_eq!(response.status(), StatusCode::OK);
}

async fn metric_of(router: &Router, name: &str) -> u64 {
    let request = credentials::authorized(Request::get("/metrics").body(Body::empty()).unwrap());
    let response = router.clone().oneshot(request).await.unwrap();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    sample(std::str::from_utf8(&body).unwrap(), name).unwrap_or_else(|| panic!("no metric {name}"))
}

async fn until_metric(router: &Router, name: &str, at_least: u64) {
    let started = Instant::now();
    while metric_of(router, name).await < at_least {
        assert!(
            started.elapsed() < Duration::from_secs(90),
            "{name} did not reach {at_least}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_with_one_store_archives_its_checkpoints_and_they_restore() {
    let dir = Dir::new("node");
    let archive_dir = dir.sub("archive");
    let mut config = Config::new(Source::Store {
        path: dir.0.join("store"),
        wal: dir.0.join("wal"),
    });
    config.search_threads = 2;
    config.log = Log::off();
    config.checkpoint_entries = 4;
    config.checkpoint_every = Duration::ZERO;
    config.archive = Some(ArchiveConfig {
        checkpoint_every: Duration::from_millis(400),
        checkpoint_rate: 0,
        ..ArchiveConfig::new(ArchiveBackend::Dir(archive_dir.clone()))
    });
    config.tokens = Some(credentials::credentials().token_source());
    let node = Node::start(config).await.expect("a node");
    let router = node.router();

    for n in 0..60 {
        put_to(&router, n).await;
    }
    until_metric(&router, "hashtally_archive_checkpoints_total", 1).await;
    assert!(metric_of(&router, "hashtally_archive_checkpoint_uploaded_bytes_total").await > 0);

    // A few more: a newer checkpoint, uploaded once the interval has passed.
    for n in 60..64 {
        put_to(&router, n).await;
    }
    until_metric(&router, "hashtally_archive_checkpoint_last_lsn", 60).await;
    assert_eq!(
        metric_of(&router, "hashtally_archive_clock_skewed").await,
        0
    );
    assert!(metric_of(&router, "hashtally_archive_checkpoint_last_lsn").await >= 40);
    node.stop().await;

    // What the node left is a store; what it archived is checkpoints of it.
    let archive = DirArchive::open(&archive_dir).unwrap();
    let points = list(&archive, None).await.unwrap();
    assert!(points.len() >= 2, "{points:?}");
    let all = digests(&dir.0.join("store"));
    assert_eq!(all.len(), 64);
    let newest = points.last().unwrap();
    let d = describe(&archive, &newest.key, &dir.sub("s"))
        .await
        .unwrap();
    let dest = dir.sub("restored");
    fetch(&archive, &d, &dest, 3).await.expect("a fetch");
    is_clean(&dest);
    let restored = digests(&dest);
    // The checkpoint is the store as of its position: one reference a write.
    assert_eq!(restored.len() as u64, newest.index);
    assert_eq!(d.live_references, newest.index);
    for digest in &restored {
        assert!(
            all.contains(digest),
            "a restored reference the node does not hold"
        );
    }
    assert_eq!(d.node, None, "a node with no group has no id");
    assert!(!d.group);
}

/// A server process that is killed when it is dropped.
struct Server {
    child: Child,
    lines: Arc<Mutex<Vec<String>>>,
    addr: SocketAddr,
}

impl Server {
    fn spawn(args: &[String], env: &[(&str, &str)]) -> Self {
        let mut command = Command::new(BINARY);
        command
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (k, v) in env {
            command.env(k, v);
        }
        let mut child = command.spawn().expect("the server starts");
        let lines = Arc::new(Mutex::new(Vec::new()));
        let (send, listening) = std::sync::mpsc::channel();
        let streams: [Box<dyn Read + Send>; 2] = [
            Box::new(child.stdout.take().unwrap()),
            Box::new(child.stderr.take().unwrap()),
        ];
        for stream in streams {
            let (lines, send) = (lines.clone(), send.clone());
            thread::spawn(move || {
                for line in BufReader::new(stream).lines().map_while(Result::ok) {
                    if let Ok(event) = serde_json::from_str::<serde_json::Value>(&line)
                        && event["event"] == "listening"
                        && let Some(addr) = event["addr"]
                            .as_str()
                            .and_then(|a| a.parse::<SocketAddr>().ok())
                    {
                        let _ = send.send(addr);
                    }
                    lines
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push(line);
                }
            });
        }
        let addr = listening
            .recv_timeout(Duration::from_secs(90))
            .unwrap_or_else(|_| {
                panic!(
                    "the server did not listen:\n{}",
                    lines.lock().unwrap().join("\n")
                )
            });
        Self { child, lines, addr }
    }

    fn log(&self) -> Vec<String> {
        self.lines
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop();
    }
}

fn server_args(dir: &Dir, fake: &Fake) -> Vec<String> {
    [
        "--store",
        dir.0.join("store").to_str().unwrap(),
        "--wal",
        dir.0.join("wal").to_str().unwrap(),
        "--listen",
        "127.0.0.1:0",
        "--search-threads",
        "2",
        "--checkpoint-entries",
        "4",
        "--checkpoint-ms",
        "0",
        "--archive-s3-bucket",
        "wire-bucket",
        "--archive-s3-region",
        "us-east-1",
        "--archive-s3-endpoint",
        &fake.endpoint,
        "--archive-s3-prefix",
        "pre",
        "--archive-checkpoint-ms",
        "300",
    ]
    .map(str::to_owned)
    .into_iter()
    .chain(credentials::credentials().flags(&dir.0.join("credentials")))
    .collect()
}

const KEYS: [(&str, &str); 2] = [
    ("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE"),
    (
        "AWS_SECRET_ACCESS_KEY",
        "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
    ),
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_server_binary_archives_to_s3_and_what_it_archived_restores() {
    let dir = Dir::new("binary");
    let fake = fake().await;
    let mut server = Server::spawn(&server_args(&dir, &fake), &KEYS);
    for n in 0..10 {
        put_ref(server.addr, n);
    }
    let started = Instant::now();
    while sample(&metrics(server.addr), "hashtally_archive_checkpoints_total").unwrap_or(0) < 1 {
        assert!(
            started.elapsed() < Duration::from_secs(90),
            "nothing was archived:\n{}",
            server.log().join("\n")
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let text = metrics(server.addr);
    assert!(
        sample(
            &text,
            "hashtally_archive_checkpoint_newest_timestamp_seconds"
        )
        .unwrap()
            > 0
    );
    server.stop();
    assert!(
        server
            .log()
            .iter()
            .any(|l| l.contains("\"event\":\"checkpoint_archived\"")),
        "{}",
        server.log().join("\n")
    );
    assert!(fake.with(|b| b.clobbered.is_empty()));
    assert!(
        fake.writes()
            .iter()
            .all(|w| w.conditional && w.key.starts_with("pre/checkpoints/"))
    );

    let archive = s3(&fake);
    let points = list(&archive, None).await.expect("a listing");
    let newest = points.last().expect("a checkpoint was archived");
    let d = describe(&archive, &newest.key, &dir.sub("s"))
        .await
        .unwrap();
    let dest = dir.sub("restored");
    fetch(&archive, &d, &dest, 3).await.expect("a fetch");
    is_clean(&dest);
    assert_eq!(digests(&dest).len() as u64, points.last().unwrap().index);

    // The restore command reads the same bucket over S3 and makes a node's
    // directories from the newest checkpoint (the log was not shipped yet).
    let (store, wal) = (dir.sub("restored-store"), dir.sub("restored-wal"));
    let _ = fs::remove_dir_all(&store);
    let _ = fs::remove_dir_all(&wal);
    let output = Command::new(BINARY)
        .args(["restore", "--latest", "--archive-s3-bucket", "wire-bucket"])
        .args([
            "--archive-s3-region",
            "us-east-1",
            "--archive-s3-endpoint",
            &fake.endpoint,
        ])
        .args(["--archive-s3-prefix", "pre", "--store"])
        .arg(&store)
        .arg("--wal")
        .arg(&wal)
        .envs(KEYS)
        .output()
        .expect("the restore command runs");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let line = String::from_utf8_lossy(&output.stdout)
        .lines()
        .find(|l| l.contains("\"event\":\"restored\""))
        .expect("a restored line")
        .to_owned();
    let line: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(line["index"].as_u64(), Some(newest.index), "{line}");
    is_clean(&store);
    assert_eq!(digests(&store).len() as u64, newest.index);
    assert!(
        fake.with(|b| b.clobbered.is_empty()),
        "a restore writes nothing"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_server_binary_says_when_s3_refuses_its_clock() {
    let dir = Dir::new("binary-skew");
    let fake = fake().await;
    fake.with(|b| b.skewed = true);
    let server = Server::spawn(&server_args(&dir, &fake), &KEYS);
    for n in 0..8 {
        put_ref(server.addr, n);
    }
    let started = Instant::now();
    while sample(&metrics(server.addr), "hashtally_archive_clock_skewed") != Some(1) {
        assert!(
            started.elapsed() < Duration::from_secs(90),
            "no word of the clock:\n{}",
            server.log().join("\n")
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let text = metrics(server.addr);
    assert!(sample(&text, "hashtally_archive_clock_skew_errors_total").unwrap() >= 1);
    assert_eq!(
        sample(&text, "hashtally_archive_checkpoints_total"),
        Some(0)
    );
    let log = server.log();
    let line = log
        .iter()
        .find(|l| l.contains("checkpoint_archive_failed"))
        .unwrap_or_else(|| panic!("no log line for it:\n{}", log.join("\n")));
    assert!(line.contains("\"cause\":\"clock_skew\""), "{line}");
    assert!(line.contains("RequestTimeTooSkewed"), "{line}");
    // The node still serves while the archive refuses it.
    assert_eq!(http(server.addr, "GET", "/healthz", &[], &[]).0, 200);
    // And when the clock is right again, it archives and the gauge clears.
    fake.with(|b| b.skewed = false);
    let started = Instant::now();
    while sample(&metrics(server.addr), "hashtally_archive_checkpoints_total").unwrap_or(0) < 1 {
        assert!(
            started.elapsed() < Duration::from_secs(90),
            "no recovery:\n{}",
            server.log().join("\n")
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        sample(&metrics(server.addr), "hashtally_archive_clock_skewed"),
        Some(0)
    );
}
