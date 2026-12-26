//! The collector against the real backends, and in a running node.
//!
//! - A directory archive whose objects were aged by setting their modified
//!   times: a pass with a simulated clock, two collectors at once on threads,
//!   a collector that cannot delete part of the way.
//! - A stateful fake S3 on loopback with a clock the test sets and pages of
//!   four keys, so that every listing is paged: the same world, the same
//!   pass, the same archive as the directory's; a collector refused the right
//!   to delete; a clock S3 refuses.
//! - A node in this process that collects its own archive while it is
//!   written, and what it keeps restores.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use tower::ServiceExt;

use hashtally::{CatalogStore, ReferenceDigest, ReferenceDigests, verify};
use hashtally_server::archive::checkpoints::{
    self, Description, FILES, FileRef, MANIFESTS, ManifestRef, POINTS, Position, point_key,
};
use hashtally_server::archive::collect::{CLOCK, Collector, clock};
use hashtally_server::archive::log::{self, Chunk};
use hashtally_server::archive::retention::{Policy, plan};
use hashtally_server::archive::{Archive, Credentials, DirArchive, S3Archive, S3Config};
use hashtally_server::{ArchiveBackend, ArchiveConfig, Config, Log, Node, Source};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader as AsyncBufReader};
use tokio::net::TcpListener;

#[path = "group/certs.rs"]
mod certs;
#[path = "group/credentials.rs"]
mod credentials;

/// 2025-01-01T00:00:00Z, where the simulated archive begins: in the past, so
/// that a pass at the system's clock finds it old.
const START: u64 = 1_735_689_600;
const HOUR: u64 = 3_600;
const DAY: u64 = 86_400;

fn at(secs: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(secs)
}

/// A scratch directory removed at the end.
struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let base =
            std::env::var_os("HASHTALLY_TEST_DIR").map_or_else(std::env::temp_dir, PathBuf::from);
        let dir = base.join(format!(
            "hashtally-collector-{name}-{}-{}",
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

// ---------------------------------------------------------------- the world

/// What puts the objects of a world at moments of its own: a fake S3's clock, or
/// a directory's modified times.
trait Clockwork {
    /// Called before the next object is put, with the moment it is to have.
    fn before(&self, secs: u64);
    /// Called after it was.
    fn after(&self, key: &str, secs: u64);
}

fn file_key(id: u32) -> String {
    format!("{FILES}seg-{id:08x}.afs.{}.{id:064x}", 100 + id % 7)
}

fn manifest_key(n: u64) -> String {
    format!("{MANIFESTS}{n:064x}")
}

fn chunk_key(first: u64, last: u64) -> String {
    Chunk {
        first,
        last,
        tail: 0xabcd,
    }
    .key()
}

async fn put<A: Archive, C: Clockwork>(
    archive: &A,
    work: &C,
    scratch: &Path,
    key: &str,
    bytes: &[u8],
    secs: u64,
) {
    let path = scratch.join("object");
    fs::write(&path, bytes).expect("a file");
    work.before(secs);
    archive.put_if_absent(key, &path).await.expect("a put");
    work.after(key, secs);
}

/// Ten days of an archive: a checkpoint every six hours and a chunk every
/// three, a file each, a file that every checkpoint names, and the leftovers of
/// two uploads that lost, one long ago and one that is under way. The moment
/// after the last object.
async fn ten_days<A: Archive, C: Clockwork>(archive: &A, work: &C, scratch: &Path) -> u64 {
    let mut now = START;
    put(archive, work, scratch, &file_key(0), &[0; 100], now).await;
    for k in 0..40u64 {
        for m in 0..2u64 {
            now += 3 * HOUR;
            let (first, last) = (200 * k + 100 * m + 1, 200 * k + 100 * m + 100);
            put(
                archive,
                work,
                scratch,
                &chunk_key(first, last),
                &[2; 64],
                now,
            )
            .await;
        }
        let id = 10 + k as u32;
        put(archive, work, scratch, &file_key(id), &[0; 100], now).await;
        let manifest = manifest_key(k);
        put(archive, work, scratch, &manifest, &[1; 10], now).await;
        let position = Position {
            term: 1,
            node: 1,
            index: 200 * (k + 1) - 5,
        };
        let description = Description {
            format: 1,
            position,
            group: false,
            membership: None,
            taken_ms: 0,
            archived_ms: 0,
            node: None,
            store_id: None,
            generation: 1,
            references: 0,
            live_references: 0,
            segments: 2,
            postings: 0,
            manifest: ManifestRef {
                key: manifest.clone(),
                bytes: 10,
                sha256: format!("{k:064x}"),
            },
            files: [0, id]
                .iter()
                .map(|&id| FileRef {
                    name: format!("seg-{id:08x}.afs"),
                    key: file_key(id),
                    bytes: u64::from(100 + id % 7),
                })
                .collect(),
        };
        let json = serde_json::to_vec(&description).expect("json");
        put(archive, work, scratch, &point_key(position), &json, now).await;
    }
    put(archive, work, scratch, &file_key(900), &[0; 100], now).await;
    put(archive, work, scratch, &manifest_key(899), &[1; 10], now).await;
    now += 2 * HOUR;
    put(archive, work, scratch, &file_key(901), &[0; 100], now).await;
    put(archive, work, scratch, &manifest_key(900), &[1; 10], now).await;
    now
}

fn policy() -> Policy {
    Policy {
        window: Duration::from_secs(2 * DAY),
        daily: Duration::from_secs(5 * DAY),
        monthly: 0,
        grace: Duration::from_secs(HOUR),
        margin: Duration::from_secs(HOUR),
    }
}

/// Every key under `prefix`.
async fn keys<A: Archive>(archive: &A, prefix: &str) -> BTreeSet<String> {
    archive
        .list(prefix, None)
        .await
        .expect("a listing")
        .into_iter()
        .map(|o| o.key)
        .collect()
}

/// Everything the archive holds that the collector keeps nothing of its own in.
async fn everything<A: Archive>(archive: &A) -> BTreeSet<String> {
    let mut all = keys(archive, "").await;
    all.remove(CLOCK);
    all
}

/// What the archive must hold after a pass at `now`: the descriptions of the
/// kept set now and a grace ago and what they name, the leftovers too young to
/// go, the log above the floor and the chunk at its end.
async fn expected<A: Archive>(archive: &A, scratch: &Path, now: u64) -> BTreeSet<String> {
    let policy = policy();
    let points = checkpoints::list(archive, None).await.expect("a listing");
    let kept = plan(&points, at(now), &policy, |_| true);
    let then = now - policy.grace.as_secs();
    let ghosts = plan(
        points.iter().filter(|p| p.modified <= at(then)),
        at(then),
        &policy,
        |_| true,
    );
    let mut want = BTreeSet::new();
    for keep in kept.checkpoints().iter().chain(ghosts.checkpoints()) {
        want.insert(keep.key.clone());
        let description = checkpoints::describe(archive, &keep.key, scratch)
            .await
            .expect("it reads");
        want.extend(description.keys().map(str::to_owned));
    }
    // What nothing names and is younger than the grace.
    for prefix in [FILES, MANIFESTS] {
        for object in archive.list(prefix, None).await.expect("a listing") {
            let age = at(now).duration_since(object.modified).unwrap_or_default();
            if age < policy.grace {
                want.insert(object.key);
            }
        }
    }
    let chunks = log::list(archive, None).await.expect("the log lists");
    let end = log::end(&chunks).expect("a log");
    let floor = kept.log_floor().expect("a floor");
    for chunk in &chunks {
        if chunk.last > floor || *chunk == end {
            want.insert(chunk.key());
        }
    }
    want
}

/// No description names an object that is gone, and the log above the floor of
/// what is kept has no gap.
async fn whole<A: Archive>(archive: &A, scratch: &Path, now: u64) {
    for key in keys(archive, POINTS).await {
        let description = checkpoints::describe(archive, &key, scratch)
            .await
            .expect("it reads");
        for named in description.keys() {
            assert!(
                archive.head(named).await.expect("a head").is_some(),
                "{named} of {key} is gone"
            );
        }
    }
    let points = checkpoints::list(archive, None).await.expect("a listing");
    let kept = plan(&points, at(now), &policy(), |_| true);
    let chunks = log::list(archive, None).await.expect("the log lists");
    log::cover(
        &chunks,
        kept.log_floor().expect("a floor") + 1,
        log::end(&chunks).expect("a log").last,
    )
    .expect("the log above the floor has no gap");
}

// ------------------------------------------------------------- a directory

/// A directory whose objects are aged by setting their modified times.
struct Aged(PathBuf);

impl Clockwork for Aged {
    fn before(&self, _secs: u64) {}

    fn after(&self, key: &str, secs: u64) {
        let file = File::options()
            .write(true)
            .open(self.0.join(key))
            .expect("the object");
        file.set_modified(at(secs)).expect("a modified time");
    }
}

#[tokio::test]
async fn a_directory_archive_is_collected_to_what_retention_names() {
    let dir = Dir::new("dir");
    let root = dir.sub("archive");
    let archive = DirArchive::open(&root).expect("an archive");
    let now = ten_days(&archive, &Aged(root.clone()), &dir.sub("scratch")).await;
    let before = everything(&archive).await.len();
    let want = expected(&archive, &dir.sub("scratch"), now).await;

    let mut collector = Collector::new(archive.clone(), policy(), dir.sub("work"));
    let report = collector
        .collect_at(at(now), &|| true)
        .await
        .expect("a pass");
    assert_eq!(report.skipped, None);
    assert_eq!(everything(&archive).await, want);
    assert!(want.len() < before, "{} kept of {before}", want.len());
    assert_eq!(report.waiting, 2);
    whole(&archive, &dir.sub("scratch"), now).await;

    // Again: nothing to do.
    let again = collector
        .collect_at(at(now), &|| true)
        .await
        .expect("a pass");
    assert_eq!(
        (
            again.checkpoints_deleted,
            again.objects_deleted,
            again.chunks_deleted
        ),
        (0, 0, 0)
    );

    // The same pass at the archive's own clock: the file the pass wrote and
    // read back says what time it is, which is real time, years after the world.
    let wall = collector.pass(&|| true).await.expect("a pass");
    assert!(wall.now > at(now), "the world is in the past");
    assert!(wall.checkpoints_kept >= 1, "the newest is kept at any age");
    assert!(archive.head(CLOCK).await.expect("a head").is_some());
    let left = keys(&archive, POINTS).await;
    assert!(left.contains(&point_key(Position {
        term: 1,
        node: 1,
        index: 200 * 40 - 5
    })));
    assert!(
        left.len() <= 2,
        "the newest, and the checkpoint a grace ago kept: {left:?}"
    );
}

#[tokio::test]
async fn a_collector_that_stops_part_of_the_way_is_finished_by_the_next() {
    // A clean pass, for what to compare with.
    let clean = Dir::new("stop-clean");
    let root = clean.sub("archive");
    let archive = DirArchive::open(&root).expect("an archive");
    let now = ten_days(&archive, &Aged(root.clone()), &clean.sub("scratch")).await;
    Collector::new(archive.clone(), policy(), clean.sub("work"))
        .collect_at(at(now), &|| true)
        .await
        .expect("a pass");
    let want = everything(&archive).await;

    // A pass told to stop at its nth look at whether to go on, which it takes
    // before each batch: of descriptions (0), of objects (1) and of log chunks
    // (2); at 3 it is not stopped. What it did is whole, and the next pass is
    // the clean one.
    let base = Dir::new("stop-base");
    let root = base.sub("archive");
    let archive = DirArchive::open(&root).expect("an archive");
    ten_days(&archive, &Aged(root.clone()), &base.sub("scratch")).await;
    for stop_after in [0usize, 1, 2, 3] {
        let run = Dir::new("stop-run");
        let copy = run.0.join("archive");
        assert!(
            Command::new("cp")
                .arg("-a")
                .arg(&root)
                .arg(&copy)
                .status()
                .expect("cp")
                .success()
        );
        let archive = DirArchive::open(&copy).expect("an archive");
        let looks = AtomicUsize::new(0);
        let more = move || looks.fetch_add(1, Ordering::SeqCst) < stop_after;
        let report = Collector::new(archive.clone(), policy(), run.sub("work"))
            .collect_at(at(now), &more)
            .await
            .expect("a pass");
        assert_eq!(
            report.interrupted,
            stop_after < 3,
            "stopped at look {stop_after}"
        );
        whole(&archive, &run.sub("scratch"), now).await;
        Collector::new(archive.clone(), policy(), run.sub("work"))
            .collect_at(at(now), &|| true)
            .await
            .expect("a pass");
        assert_eq!(
            everything(&archive).await,
            want,
            "stopped at look {stop_after}"
        );
    }
}

#[test]
fn two_collectors_at_once_on_one_directory_leave_what_one_leaves() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime")
    };
    let base = Dir::new("two-base");
    let root = base.sub("archive");
    let archive = DirArchive::open(&root).expect("an archive");
    let now = runtime().block_on(ten_days(
        &archive,
        &Aged(root.clone()),
        &base.sub("scratch"),
    ));
    let want = runtime().block_on(async {
        let clean = Dir::new("two-clean");
        let copy = clean.0.join("archive");
        assert!(
            Command::new("cp")
                .arg("-a")
                .arg(&root)
                .arg(&copy)
                .status()
                .expect("cp")
                .success()
        );
        let archive = DirArchive::open(&copy).expect("an archive");
        Collector::new(archive.clone(), policy(), clean.sub("work"))
            .collect_at(at(now), &|| true)
            .await
            .expect("a pass");
        everything(&archive).await
    });

    for round in 0..6 {
        let run = Dir::new("two-run");
        let copy = run.0.join("archive");
        assert!(
            Command::new("cp")
                .arg("-a")
                .arg(&root)
                .arg(&copy)
                .status()
                .expect("cp")
                .success()
        );
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let threads: Vec<_> = (0..2)
            .map(|n| {
                let (copy, work, barrier) =
                    (copy.clone(), run.sub(&format!("work{n}")), barrier.clone());
                std::thread::spawn(move || {
                    let archive = DirArchive::open(&copy).expect("an archive");
                    let mut collector = Collector::new(archive, policy(), work);
                    barrier.wait();
                    runtime()
                        .block_on(collector.collect_at(at(now), &|| true))
                        .expect("a pass");
                })
            })
            .collect();
        for thread in threads {
            thread.join().expect("a collector");
        }
        let archive = DirArchive::open(&copy).expect("an archive");
        runtime().block_on(async {
            assert_eq!(everything(&archive).await, want, "round {round}");
            whole(&archive, &run.sub("scratch"), now).await;
        });
    }
}

// ------------------------------------------------------------ the fake S3

#[derive(Default)]
struct Bucket {
    /// Object keys (with the archive's prefix) to bytes and the second they were
    /// written, by the clock below.
    objects: BTreeMap<String, (Vec<u8>, u64)>,
    /// The second a write is stamped with; 0 for the system's.
    clock: u64,
    /// Answer everything with S3's refusal of the clock.
    skewed: bool,
    /// Refuse a delete (403) once this many have been taken.
    deletes_allowed: Option<usize>,
    deletes: usize,
    lists: usize,
    list_pages: usize,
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
}

impl Clockwork for Fake {
    fn before(&self, secs: u64) {
        self.with(|b| b.clock = secs);
    }

    fn after(&self, _key: &str, _secs: u64) {}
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

fn stamp(b: &Bucket) -> u64 {
    if b.clock != 0 {
        return b.clock;
    }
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

/// The keys a page of a listing holds.
const PAGE: usize = 4;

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
            let conditional = r.headers.get("if-none-match").is_some_and(|v| v == "*");
            if conditional && b.objects.contains_key(&key) {
                return xml_error(
                    412,
                    "PreconditionFailed",
                    "At least one of the pre-conditions you specified did not hold",
                );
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
    config.retries = 0;
    S3Archive::new(config).expect("a valid configuration")
}

#[tokio::test]
async fn an_s3_archive_is_collected_through_paged_listings_to_what_retention_names() {
    let dir = Dir::new("s3");
    let fake = fake().await;
    let archive = s3(&fake);
    let now = ten_days(&archive, &fake, &dir.sub("scratch")).await;
    let objects = fake.with(|b| b.objects.len());
    assert!(objects > 200, "{objects} objects: many pages");
    let want = expected(&archive, &dir.sub("scratch"), now).await;
    fake.with(|b| {
        b.clock = now;
        b.lists = 0;
        b.list_pages = 0;
    });

    // The pass at the archive's clock: the fake's, which is the world's.
    let mut collector = Collector::new(archive.clone(), policy(), dir.sub("work"));
    let report = collector.pass(&|| true).await.expect("a pass");
    assert_eq!(
        report.now,
        at(now),
        "the archive's clock, read back from its own object"
    );
    assert_eq!(report.skipped, None);
    assert_eq!(everything(&archive).await, want);
    whole(&archive, &dir.sub("scratch"), now).await;
    assert_eq!(report.waiting, 2);

    // Every listing was paged: the pass listed the checkpoints, objects and log
    // and again before each batch, and a page holds four.
    let (lists, pages) = fake.with(|b| (b.lists, b.list_pages));
    assert!(lists >= 5, "{lists} listings");
    assert!(
        pages as u64 >= (objects as u64) / (PAGE as u64),
        "{pages} pages for {objects} objects"
    );

    // The state is the directory's: a second pass has nothing to do.
    let again = collector.pass(&|| true).await.expect("a pass");
    assert_eq!(
        (
            again.checkpoints_deleted,
            again.objects_deleted,
            again.chunks_deleted
        ),
        (0, 0, 0)
    );
}

#[tokio::test]
async fn an_s3_collector_that_is_refused_deletes_part_of_the_way_leaves_a_whole_archive() {
    let dir = Dir::new("s3-denied");
    let fake = fake().await;
    let archive = s3(&fake);
    let now = ten_days(&archive, &fake, &dir.sub("scratch")).await;
    let want = expected(&archive, &dir.sub("scratch"), now).await;
    fake.with(|b| b.clock = now);

    // The role may delete a few objects and then no more.
    for allowed in [0usize, 1, 7, 30] {
        let total = everything(&archive).await.len();
        fake.with(|b| {
            b.deletes = 0;
            b.deletes_allowed = Some(allowed);
        });
        let mut collector = Collector::new(archive.clone(), policy(), dir.sub("work"));
        let failed = collector
            .pass(&|| true)
            .await
            .expect_err("a refused delete");
        assert!(failed.to_string().contains("AccessDenied"), "{failed}");
        let left = everything(&archive).await.len();
        assert!(
            left <= total && total - left <= allowed,
            "{allowed} allowed: {total} to {left}"
        );
        whole(&archive, &dir.sub("scratch"), now).await;
    }
    // Allowed again, it finishes what the others began.
    fake.with(|b| b.deletes_allowed = None);
    Collector::new(archive.clone(), policy(), dir.sub("work"))
        .pass(&|| true)
        .await
        .expect("a pass");
    assert_eq!(everything(&archive).await, want);
}

#[tokio::test]
async fn a_clock_s3_refuses_is_a_named_error_and_deletes_nothing() {
    let dir = Dir::new("s3-skew");
    let fake = fake().await;
    let archive = s3(&fake);
    let now = ten_days(&archive, &fake, &dir.sub("scratch")).await;
    let before = everything(&archive).await;
    fake.with(|b| {
        b.clock = now;
        b.skewed = true;
    });
    let failed = Collector::new(archive.clone(), policy(), dir.sub("work"))
        .pass(&|| true)
        .await
        .expect_err("a refused request");
    assert!(failed.is_clock_skew(), "{failed}");
    fake.with(|b| b.skewed = false);
    assert_eq!(everything(&archive).await, before);
}

// ------------------------------------------------------------ a running node

fn sample(text: &str, name: &str) -> Option<u64> {
    text.lines()
        .filter(|l| !l.starts_with('#'))
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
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
            started.elapsed() < Duration::from_secs(120),
            "{name} did not reach {at_least}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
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

fn digests(dir: &Path) -> Vec<ReferenceDigest> {
    let store = CatalogStore::open(dir).expect("a store opens");
    ReferenceDigests::compute(store.catalog(), store.keys(), 1)
        .iter()
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_is_written_collects_its_archive_and_what_it_keeps_restores() {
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
    // A window of two seconds: what a 14-day window does in a fortnight happens
    // in a few seconds.
    let retention = Policy {
        window: Duration::from_secs(2),
        daily: Duration::ZERO,
        monthly: 0,
        // Longer than an upload takes even on a machine that is busy: what a
        // collector does with an upload that outlasts the grace is documented
        // (see the README), and not what this test is about.
        grace: Duration::from_secs(3),
        margin: Duration::ZERO,
    };
    config.archive = Some(ArchiveConfig {
        checkpoint_every: Duration::from_millis(250),
        checkpoint_rate: 0,
        log_every: Duration::from_millis(100),
        retention,
        collect_every: Duration::from_millis(200),
        ..ArchiveConfig::new(ArchiveBackend::Dir(archive_dir.clone()))
    });
    config.tokens = Some(credentials::credentials().token_source());
    let node = Node::start(config).await.expect("a node");
    let router = node.router();

    // Written for a while, paced; the collector runs every 200 ms meanwhile.
    for n in 0..120 {
        put_to(&router, n).await;
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    until_metric(
        &router,
        "hashtally_archive_collector_deleted_checkpoints_total",
        2,
    )
    .await;
    until_metric(
        &router,
        "hashtally_archive_collector_deleted_chunks_total",
        2,
    )
    .await;
    assert_eq!(
        metric_of(&router, "hashtally_archive_collector_active").await,
        1
    );
    assert!(metric_of(&router, "hashtally_archive_collector_passes_total").await >= 2);
    assert_eq!(
        metric_of(&router, "hashtally_archive_collector_errors_total").await,
        0
    );
    assert_eq!(
        metric_of(&router, "hashtally_archive_collector_dangling_checkpoints").await,
        0
    );
    assert!(metric_of(&router, "hashtally_archive_collector_log_floor_lsn").await > 0);
    node.stop().await;
    what_is_left_restores(&dir, &archive_dir, retention).await;
}

/// What a node that was written for a while and collected its archive left: the
/// window of checkpoints (and a few the grace holds), all the log above the
/// floor, and every position of it restores.
async fn what_is_left_restores(dir: &Dir, archive_dir: &Path, retention: Policy) {
    let archive = DirArchive::open(archive_dir).expect("an archive");
    let scratch = dir.sub("scratch");
    let points = checkpoints::list(&archive, None).await.expect("a listing");
    let now = clock(&archive, &scratch).await.expect("a clock");
    let kept = plan(&points, now, &retention, |_| true);
    assert_ne!(kept.checkpoints(), []);
    for keep in kept.checkpoints() {
        assert!(
            points.iter().any(|p| p.key == keep.key),
            "{} was deleted",
            keep.key
        );
    }
    let all = digests(&dir.0.join("store"));
    assert_eq!(all.len(), 120);
    let chunks = log::list(&archive, None).await.expect("a log");
    let end = log::end(&chunks).expect("a log").last;
    assert_eq!(end, 120, "one position a write");
    let floor = kept.log_floor().expect("an anchor older than the window");
    assert!(floor > 0 && floor <= end, "{floor} of {end}");

    // The oldest position the window promises: the anchor itself, from the archive.
    let anchor = kept
        .checkpoint_for(floor)
        .expect("a checkpoint for the floor");
    let description = checkpoints::describe(&archive, &anchor.key, &scratch)
        .await
        .expect("it reads");
    let restored = dir.sub("restored");
    checkpoints::fetch(&archive, &description, &restored, 3)
        .await
        .expect("a fetch");
    let report = verify::dir(&restored);
    assert!(report.is_clean(), "{:?}", report.faults);
    let held = digests(&restored);
    assert_eq!(held.len() as u64, anchor.index);
    for digest in &held {
        assert!(all.contains(digest));
    }
    // And the log after it to the end, every position once.
    if anchor.index < end {
        let wanted = log::cover(&chunks, anchor.index + 1, end).expect("no gap");
        let mut reader = log::Reader::new(&archive, wanted, anchor.index + 1, end, dir.sub("read"));
        let mut read = 0;
        while let Some(batch) = reader.next_batch().await.expect("a chunk reads") {
            read += batch.len() as u64;
        }
        assert_eq!(read, end - anchor.index);
    }
}
