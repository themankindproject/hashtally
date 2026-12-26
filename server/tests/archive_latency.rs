//! What uploading an archived checkpoint costs the searches of the node that
//! uploads it: the latency of a fixed rate of searches while an upload runs
//! against the same searches with no archive, rounds of one and the other
//! interleaved so that a drift of the machine falls on both.
//!
//! `cargo test --release --test archive_latency -- --ignored --nocapture`
//!
//! The store is made once (through the node, so that it has a log and a
//! checkpoint) in `HASHTALLY_LATENCY_DIR`, which must be on a disk and is kept
//! between runs. Knobs, by environment: `LATENCY_REFS` (references, 40000),
//! `LATENCY_ROWS` (rows each, 600), `LATENCY_ROUNDS` (pairs of rounds, 6),
//! `LATENCY_RATE` (upload bytes a second, 64 MiB; 0 for no limit),
//! `LATENCY_QPS` (searches a second, 100), `LATENCY_WINDOW_MS` (8000).
#![cfg(unix)]

use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use hashtally_server::{ArchiveBackend, ArchiveConfig, Config, Log, Node, Source};
use http_body_util::BodyExt;
use tower::ServiceExt;

#[path = "group/certs.rs"]
mod certs;
#[path = "group/credentials.rs"]
mod credentials;

fn knob(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn uuid(r: u32) -> String {
    let mut key = [0xA5u8; 16];
    key[12..].copy_from_slice(&r.to_be_bytes());
    let hex = key.iter().fold(String::new(), |mut hex, b| {
        let _ = write!(hex, "{b:02x}");
        hex
    });
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

/// The rows of reference `r`: `rows` hashes over a million, times from 100.
fn rows_of(r: u32, rows: u32) -> Vec<(u32, u32)> {
    let mut state = u64::from(r).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..rows)
        .map(|i| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            ((state % 1_000_000) as u32, 100 + i * 30)
        })
        .collect()
}

fn body(pairs: &[(u32, u32)]) -> Vec<u8> {
    pairs
        .iter()
        .flat_map(|&(h, t)| h.to_le_bytes().into_iter().chain(t.to_le_bytes()))
        .collect()
}

fn config(dir: &Path) -> Config {
    let mut config = Config::new(Source::Store {
        path: dir.join("store"),
        wal: dir.join("wal"),
    });
    config.search_threads = 2;
    config.log = Log::off();
    config.deadline = Duration::from_secs(30);
    config.tokens = Some(credentials::credentials().token_source());
    config
}

async fn status(router: &Router, request: Request<Body>) -> (StatusCode, Vec<u8>) {
    let response = router
        .clone()
        .oneshot(credentials::authorized(request))
        .await
        .expect("an answer");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("a body")
        .to_bytes();
    (status, bytes.to_vec())
}

async fn metric(router: &Router, name: &str) -> u64 {
    let (_, bytes) = status(
        router,
        Request::get("/metrics").body(Body::empty()).unwrap(),
    )
    .await;
    String::from_utf8(bytes)
        .unwrap()
        .lines()
        .filter(|l| !l.starts_with('#'))
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or(0)
}

/// Make the store: `refs` references through the node, stopped at the end so
/// that it checkpoints.
async fn make(dir: &Path, refs: u32, rows: u32) {
    let _ = fs::remove_dir_all(dir);
    fs::create_dir_all(dir).unwrap();
    let node = Node::start(config(dir)).await.expect("a node");
    let router = node.router();
    let began = Instant::now();
    let mut tasks = tokio::task::JoinSet::new();
    for t in 0..24u32 {
        let router = router.clone();
        tasks.spawn(async move {
            let mut r = t;
            while r < refs {
                let request = Request::put(format!("/v1/refs/{}", uuid(r)))
                    .header("x-version", "1")
                    .body(Body::from(body(&rows_of(r, rows))))
                    .unwrap();
                let (code, answer) = status(&router, request).await;
                assert_eq!(code, StatusCode::OK, "{}", String::from_utf8_lossy(&answer));
                r += 24;
            }
        });
    }
    while let Some(done) = tasks.join_next().await {
        done.expect("a writer");
    }
    eprintln!("wrote {refs} references in {:.1?}", began.elapsed());
    node.stop().await;
}

fn dir_bytes(dir: &Path) -> u64 {
    fs::read_dir(dir).map_or(0, |entries| {
        entries
            .flatten()
            .map(|e| {
                let meta = e.metadata().unwrap();
                if meta.is_dir() {
                    dir_bytes(&e.path())
                } else {
                    meta.len()
                }
            })
            .sum()
    })
}

/// When each search was sent since the start of the window, and how long it took in microseconds.
type Searches = Vec<(Duration, u64)>;

struct Round {
    /// (when since the start of the window, microseconds) of every search.
    searches: Vec<(Duration, u64)>,
    /// When the upload ran, since the start of the window.
    upload: Option<(Duration, Duration)>,
    uploaded: u64,
}

/// A window of searches at a fixed rate against the node in `dir`, which
/// archives to `archive` if that is given.
async fn round(dir: &Path, archive: Option<(&Path, u64)>, refs: u32, rows: u32) -> Round {
    let qps = knob("LATENCY_QPS", 100);
    let window = Duration::from_millis(knob("LATENCY_WINDOW_MS", 8000));
    let mut config = config(dir);
    if let Some((archive, rate)) = archive {
        config.archive = Some(ArchiveConfig {
            checkpoint_every: Duration::from_mins(15),
            checkpoint_rate: rate,
            ..ArchiveConfig::new(ArchiveBackend::Dir(archive.to_owned()))
        });
    }
    let node = Node::start(config).await.expect("a node");
    let router = node.router();
    // The same clips every round.
    let clips: Vec<Vec<u8>> = (0..64u32)
        .map(|i| {
            let r = (i * 613) % refs;
            let mut clip: Vec<(u32, u32)> = rows_of(r, rows)
                .into_iter()
                .map(|(h, t)| (h, t - 40))
                .collect();
            clip.truncate(200);
            body(&clip)
        })
        .collect();
    if archive.is_none() {
        // The node that archives is measured from its start, since the upload
        // starts then; the other is given the time to warm that one does not
        // have, which can only favour it.
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let began = Instant::now();
    let clients = 2u32;
    let interval = Duration::from_micros(1_000_000 * u64::from(clients) / qps);
    let mut tasks = Vec::new();
    for c in 0..clients {
        let (router, clips) = (router.clone(), clips.clone());
        tasks.push(tokio::spawn(async move {
            let mut out = Vec::new();
            let mut k = 0u32;
            loop {
                let due = Duration::from_micros(
                    u64::from(c) * interval.as_micros() as u64 / u64::from(clients),
                ) + interval * k;
                if due > window {
                    return out;
                }
                tokio::time::sleep_until(tokio::time::Instant::from_std(began + due)).await;
                let request = Request::post("/v1/search")
                    .body(Body::from(
                        clips[(k as usize * 7 + c as usize) % clips.len()].clone(),
                    ))
                    .unwrap();
                let sent = Instant::now();
                let (code, _) = status(&router, request).await;
                let took = sent.elapsed();
                assert_eq!(code, StatusCode::OK);
                out.push((sent - began, took.as_micros() as u64));
                k += 1;
            }
        }));
    }
    // Watch the upload.
    let watch = {
        let router = router.clone();
        tokio::spawn(async move {
            let mut upload: Option<(Duration, Duration)> = None;
            while began.elapsed() < window {
                let uploading = metric(&router, "hashtally_archive_checkpoint_uploading").await;
                let now = began.elapsed();
                match (&mut upload, uploading) {
                    (None, 1) => upload = Some((now, now)),
                    (Some((_, end)), 1) => *end = now,
                    _ => {}
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            upload
        })
    };
    let mut searches = Vec::new();
    for task in tasks {
        searches.extend(task.await.expect("a client"));
    }
    let upload = watch.await.expect("a watcher");
    let uploaded = metric(&router, "hashtally_archive_checkpoint_uploaded_bytes_total").await;
    node.stop().await;
    Round {
        searches,
        upload,
        uploaded,
    }
}

#[derive(Clone, Copy, Debug)]
struct Stats {
    n: usize,
    p50: u64,
    p90: u64,
    p99: u64,
    max: u64,
}

fn stats(mut micros: Vec<u64>) -> Stats {
    micros.sort_unstable();
    let at = |q: f64| {
        micros
            .get(((micros.len() as f64 * q) as usize).min(micros.len().saturating_sub(1)))
            .copied()
            .unwrap_or(0)
    };
    Stats {
        n: micros.len(),
        p50: at(0.5),
        p90: at(0.9),
        p99: at(0.99),
        max: micros.last().copied().unwrap_or(0),
    }
}

fn show(label: &str, s: Stats) -> String {
    format!(
        "{label:>14}  n {:>5}  p50 {:>7} us  p90 {:>7} us  p99 {:>7} us  max {:>8} us",
        s.n, s.p50, s.p90, s.p99, s.max
    )
}

fn median(mut v: Vec<u64>) -> u64 {
    v.sort_unstable();
    v[v.len() / 2]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement: run it by hand"]
async fn searches_while_a_checkpoint_uploads() {
    let base = PathBuf::from(
        std::env::var("HASHTALLY_LATENCY_DIR")
            .expect("HASHTALLY_LATENCY_DIR, a directory on a disk"),
    );
    let (refs, rows) = (
        knob("LATENCY_REFS", 40_000) as u32,
        knob("LATENCY_ROWS", 600) as u32,
    );
    let rate = knob("LATENCY_RATE", 64 << 20);
    let rounds = knob("LATENCY_ROUNDS", 6);
    let dir = base.join("node");
    if !dir.join("store").exists() {
        make(&dir, refs, rows).await;
    }
    eprintln!(
        "store: {:.0} MB, upload rate {} MB/s, {} searches a second",
        dir_bytes(&dir.join("store")) as f64 / 1e6,
        rate >> 20,
        knob("LATENCY_QPS", 100)
    );

    let mut plain = Vec::new();
    let mut during = Vec::new();
    let mut after = Vec::new();
    for i in 0..rounds {
        let a = round(&dir, None, refs, rows).await;
        let archive = base.join("archive");
        let _ = fs::remove_dir_all(&archive);
        let b = round(&dir, Some((&archive, rate)), refs, rows).await;
        let archived = dir_bytes(&archive);
        let _ = fs::remove_dir_all(&archive);
        let (from, to) = b.upload.expect("the upload ran in the window");
        let (d, f): (Searches, Searches) = b
            .searches
            .iter()
            .copied()
            .partition(|&(at, _)| at >= from && at <= to + Duration::from_millis(20));
        let d: Vec<u64> = d.into_iter().map(|(_, us)| us).collect();
        let f: Vec<u64> = f
            .into_iter()
            .filter(|&(at, _)| at > to)
            .map(|(_, us)| us)
            .collect();
        let (pa, pd, pf) = (
            stats(a.searches.iter().map(|(_, us)| *us).collect()),
            stats(d),
            stats(f),
        );
        eprintln!(
            "round {i}: upload {:.2}s-{:.2}s ({:.1} s, {} MB sent, {} MB in the archive)",
            from.as_secs_f64(),
            to.as_secs_f64(),
            to.saturating_sub(from).as_secs_f64(),
            b.uploaded / 1_000_000,
            archived / 1_000_000
        );
        eprintln!("{}", show("no archive", pa));
        eprintln!("{}", show("during upload", pd));
        eprintln!("{}", show("after upload", pf));
        plain.push(pa);
        during.push(pd);
        after.push(pf);
    }
    eprintln!("\nacross {rounds} rounds (median [min-max] of each round's figure):");
    for (label, set) in [
        ("no archive", &plain),
        ("during upload", &during),
        ("after upload", &after),
    ] {
        let col = |f: fn(&Stats) -> u64| {
            let v: Vec<u64> = set.iter().map(f).collect();
            format!(
                "{} [{}-{}]",
                median(v.clone()),
                v.iter().min().unwrap(),
                v.iter().max().unwrap()
            )
        };
        eprintln!(
            "{label:>14}  p50 {} us  p90 {} us  p99 {} us  max {} us",
            col(|s| s.p50),
            col(|s| s.p90),
            col(|s| s.p99),
            col(|s| s.max)
        );
    }
}
