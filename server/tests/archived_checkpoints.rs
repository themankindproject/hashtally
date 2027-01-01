//! Archived checkpoints against S3 and against a running node.
//!
//! A stateful fake S3 server on loopback keeps objects, answers a conditional
//! create (`If-None-Match: *`) as S3 does and counts every write, so that
//! what an upload sends, and that nothing is ever overwritten, can be read off
//! it. A node is started in this process (directory archive) and as the real
//! binary (S3 archive, and a clock S3 refuses).
#![cfg(unix)]

use std::fmt::Write as _;
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;

use hashtally::{CatalogStore, ReferenceDigest, ReferenceDigests, verify};
use hashtally_server::archive::checkpoints::{Uploader, describe, fetch, list};
use hashtally_server::archive::{DirArchive, Error, S3Archive};
use hashtally_server::{ArchiveBackend, ArchiveConfig, Config, Log, Node, Source};

mod support;

use support::calls::{metric_of, put_reference, sample};
use support::credentials;
use support::dir::TempDir;
use support::process::{BINARY, Server};
use support::refs::reference;
use support::s3::{self, Fake};

// --------------------------------------------------------------- the fake S3

fn s3(fake: &Fake) -> S3Archive {
    let mut config = s3::config(&fake.endpoint);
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
    let dir = TempDir::new("s3-roundtrip");
    let fake = Fake::start().await;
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
    let dir = TempDir::new("s3-two");
    let fake = Fake::start().await;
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
    let dir = TempDir::new("s3-late");
    let fake = Fake::start().await;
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
    let dir = TempDir::new("s3-skew");
    let fake = Fake::start().await;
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

fn metrics(addr: SocketAddr) -> String {
    String::from_utf8(http(addr, "GET", "/metrics", &[], &[]).1).expect("text")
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
    let dir = TempDir::new("node");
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
        put_reference(&router, n).await;
    }
    until_metric(&router, "hashtally_archive_checkpoints_total", 1).await;
    assert!(metric_of(&router, "hashtally_archive_checkpoint_uploaded_bytes_total").await > 0);

    // A few more: a newer checkpoint, uploaded once the interval has passed.
    for n in 60..64 {
        put_reference(&router, n).await;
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

fn server_args(dir: &TempDir, fake: &Fake) -> Vec<String> {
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
    let dir = TempDir::new("binary");
    let fake = Fake::start().await;
    let mut server = Server::spawn(server_args(&dir, &fake), &KEYS);
    for n in 0..10 {
        put_ref(server.addr, n);
    }
    let started = Instant::now();
    while sample(&metrics(server.addr), "hashtally_archive_checkpoints_total").unwrap_or(0) < 1 {
        assert!(
            started.elapsed() < Duration::from_secs(90),
            "nothing was archived:\n{}",
            server.log()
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
            .lines()
            .iter()
            .any(|l| l.contains("\"event\":\"checkpoint_archived\"")),
        "{}",
        server.log()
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
    let dir = TempDir::new("binary-skew");
    let fake = Fake::start().await;
    fake.with(|b| b.skewed = true);
    let server = Server::spawn(server_args(&dir, &fake), &KEYS);
    for n in 0..8 {
        put_ref(server.addr, n);
    }
    let started = Instant::now();
    while sample(&metrics(server.addr), "hashtally_archive_clock_skewed") != Some(1) {
        assert!(
            started.elapsed() < Duration::from_secs(90),
            "no word of the clock:\n{}",
            server.log()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let text = metrics(server.addr);
    assert!(sample(&text, "hashtally_archive_clock_skew_errors_total").unwrap() >= 1);
    assert_eq!(
        sample(&text, "hashtally_archive_checkpoints_total"),
        Some(0)
    );
    let log = server.lines();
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
            server.log()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        sample(&metrics(server.addr), "hashtally_archive_clock_skewed"),
        Some(0)
    );
}
