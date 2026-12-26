//! Load a node that writes: writes (`PUT` or batches) at a rate or as fast
//! as it takes them, with searches alongside, and the latency of each.
//!
//! ```text
//! cargo run --release --example writeload -- --url https://127.0.0.1:8080 \
//!     --ca ca.pem --tokens tokens --refs 1000 --rows 4150 --batch 1 --rate 100 \
//!     --search-rate 50
//! ```
//!
//! A node speaks TLS and takes tokens, so an `https` URL needs the authority
//! its certificate is signed by (`--ca FILE`, a PEM file; the platform's
//! public roots are not used) and `--tokens FILE`, a file of the format the
//! node reads (lines of `ROLE TOKEN`): the writes take the `write` token and
//! the searches the `search` one. `--server-name NAME` verifies the
//! certificate against a name other than the URL's host (a node reached by
//! address, whose certificate names it by a DNS name). Tokens are never taken
//! from the command line. An `http` URL is spoken as plain HTTP, to an
//! earlier build or whatever else listens: no node of this one does.
//!
//! With `--rate`, requests start on a schedule whatever the answers do, and
//! a latency runs from the time a request was due, so a stall shows in every
//! request it held up. Without it, `--concurrency` requests are kept in
//! flight. References are keys `--first` to `--first + --refs`, each of
//! `--rows` rows drawn from its key, at `--version`.
//!
//! `--search-url` sends the searches to another node than the writes (a
//! follower of the group the writes go to), and `--search-min-lsn` makes each
//! carry the position of the latest write answered, as `x-min-lsn`: the
//! node it reaches has to have applied that write before it searches.

use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use rustls::pki_types::{CertificateDer, pem::PemObject};
use tokio::sync::Mutex;

type Http = Client<HttpsConnector<HttpConnector>, Full<Bytes>>;

#[derive(Clone, Debug)]
struct Args {
    url: String,
    /// The authority the node's certificate is signed by, as PEM.
    ca: Option<String>,
    /// The name the certificate is verified against, if not the URL's host.
    server_name: Option<String>,
    /// The first token of each role of a node's tokens file: what the writes
    /// and the searches present.
    write_token: Option<String>,
    search_token: Option<String>,
    first: u64,
    refs: u64,
    rows: usize,
    batch: u64,
    concurrency: usize,
    rate: Option<f64>,
    search_rate: Option<f64>,
    search_preset: String,
    /// Where the searches go, if not to `url`.
    search_url: Option<String>,
    /// Searches carry the position of the latest write answered.
    search_min_lsn: bool,
    version: u64,
    /// Bodies of real clips to search with, one per `.csv` file of
    /// `hash,time` lines, in place of clips cut from the written rows.
    clips: Arc<Vec<Bytes>>,
    /// Seconds the run lasts: the searches go on for at least as long, and
    /// no write starts after it.
    secs: Option<f64>,
}

fn args() -> Result<Args, String> {
    let mut out = Args {
        url: "https://127.0.0.1:8080".into(),
        ca: None,
        server_name: None,
        write_token: None,
        search_token: None,
        first: 0,
        refs: 1000,
        rows: 4150,
        batch: 1,
        concurrency: 1,
        rate: None,
        search_rate: None,
        search_preset: "default".into(),
        search_url: None,
        search_min_lsn: false,
        version: 1,
        clips: Arc::new(Vec::new()),
        secs: None,
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut value = || it.next().ok_or(format!("{flag} needs a value"));
        let bad = |e: &dyn std::fmt::Display| format!("{flag}: {e}");
        match flag.as_str() {
            "--url" => out.url = value()?,
            "--ca" => {
                let path = value()?;
                out.ca = Some(std::fs::read_to_string(&path).map_err(|e| format!("{path}: {e}"))?);
            }
            "--server-name" => out.server_name = Some(value()?),
            "--tokens" => {
                let path = value()?;
                let text = std::fs::read_to_string(&path).map_err(|e| format!("{path}: {e}"))?;
                (out.write_token, out.search_token) =
                    (role_token(&text, "write"), role_token(&text, "search"));
                if out.write_token.is_none() || out.search_token.is_none() {
                    return Err(format!("{path}: it has no write token and search token"));
                }
            }
            "--first" => out.first = value()?.parse().map_err(|e| bad(&e))?,
            "--refs" => out.refs = value()?.parse().map_err(|e| bad(&e))?,
            "--rows" => out.rows = value()?.parse().map_err(|e| bad(&e))?,
            "--batch" => out.batch = value()?.parse().map_err(|e| bad(&e))?,
            "--concurrency" => out.concurrency = value()?.parse().map_err(|e| bad(&e))?,
            "--rate" => out.rate = Some(value()?.parse().map_err(|e| bad(&e))?),
            "--search-rate" => out.search_rate = Some(value()?.parse().map_err(|e| bad(&e))?),
            "--search-preset" => out.search_preset = value()?,
            "--search-url" => out.search_url = Some(value()?),
            "--search-min-lsn" => out.search_min_lsn = true,
            "--version" => out.version = value()?.parse().map_err(|e| bad(&e))?,
            "--clips" => out.clips = Arc::new(read_clips(&value()?)?),
            "--secs" => out.secs = Some(value()?.parse().map_err(|e| bad(&e))?),
            other => return Err(format!("unknown argument {other}")),
        }
    }
    if out.secs.is_some_and(|secs| !(secs > 0.0 && secs < 1e9)) {
        return Err("--secs is a positive number of seconds".into());
    }
    if out.batch == 0 || out.concurrency == 0 || out.rows == 0 {
        return Err("--batch, --concurrency and --rows are at least 1".into());
    }
    Ok(out)
}

/// The first token of `role` in a tokens file's text: lines of `ROLE TOKEN`,
/// with comments and blank lines left out.
fn role_token(text: &str, role: &str) -> Option<String> {
    text.lines()
        .map(str::trim)
        .filter(|line| !line.starts_with('#'))
        .find_map(|line| {
            let (name, token) = line.split_once(char::is_whitespace)?;
            (name == role).then(|| token.trim().to_owned())
        })
}

/// The client: plain HTTP for `http` URLs, TLS 1.3 that trusts `--ca` for
/// `https` ones.
#[allow(
    deprecated,
    reason = "rustls deprecates its ring provider; it is the one the server is built on"
)]
fn client(args: &Args) -> Result<Http, String> {
    let mut roots = rustls::RootCertStore::empty();
    if let Some(pem) = &args.ca {
        for cert in CertificateDer::pem_slice_iter(pem.as_bytes()) {
            let cert = cert.map_err(|e| format!("--ca: {e}"))?;
            roots.add(cert).map_err(|e| format!("--ca: {e}"))?;
        }
    }
    if args.url.starts_with("https://") && roots.is_empty() {
        return Err("an https URL needs --ca FILE, the authority of the node's certificate".into());
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| e.to_string())?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = HttpsConnectorBuilder::new()
        .with_tls_config(config)
        .https_or_http();
    let connector = match &args.server_name {
        Some(name) => connector.with_server_name(name.clone()),
        None => connector,
    }
    .enable_http1()
    .build();
    Ok(Client::builder(TokioExecutor::new())
        .pool_max_idle_per_host(1024)
        .build(connector))
}

/// The `.csv` files of `dir`, in name order, each as a search body: its
/// `hash,time` lines as rows.
fn read_clips(dir: &str) -> Result<Vec<Bytes>, String> {
    let mut paths: Vec<_> = std::fs::read_dir(dir)
        .map_err(|e| format!("{dir}: {e}"))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|e| e == "csv"))
        .collect();
    paths.sort();
    let clips = paths
        .iter()
        .map(|path| {
            let text =
                std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
            let mut body = Vec::new();
            for line in text.lines().map(str::trim).filter(|l| !l.is_empty()) {
                let parsed = line.split_once(',').and_then(|(h, t)| {
                    Some((h.trim().parse::<u32>().ok()?, t.trim().parse::<u32>().ok()?))
                });
                let (hash, time) =
                    parsed.ok_or(format!("{}: not hash,time: {line}", path.display()))?;
                body.extend_from_slice(&hash.to_le_bytes());
                body.extend_from_slice(&time.to_le_bytes());
            }
            Ok(Bytes::from(body))
        })
        .collect::<Result<Vec<_>, String>>()?;
    if clips.is_empty() {
        return Err(format!("{dir}: no .csv clip"));
    }
    Ok(clips)
}

/// The key of reference `r`.
fn key(r: u64) -> [u8; 16] {
    let mut key = [0u8; 16];
    key[..8].copy_from_slice(&0x6861_7368_7461_6C6Cu64.to_be_bytes());
    key[8..].copy_from_slice(&r.to_be_bytes());
    key
}

fn uuid(key: &[u8; 16]) -> String {
    use std::fmt::Write as _;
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

/// The rows of reference `r`: hashes over all of `u32`, a frame apart,
/// as a fingerprint of `rows / 3` frames gives about three a frame.
fn rows(r: u64, count: usize, out: &mut Vec<u8>) {
    let mut state = r.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    for i in 0..count {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        out.extend_from_slice(&((state >> 16) as u32).to_le_bytes());
        out.extend_from_slice(&((i / 3) as u32).to_le_bytes());
    }
}

/// A clip of reference `r`: a fifth of its rows from the middle, shifted.
fn clip(r: u64, count: usize) -> Vec<u8> {
    let mut all = Vec::with_capacity(count * 8);
    rows(r, count, &mut all);
    let (from, to) = (count * 2 / 5, count * 3 / 5);
    let mut out = Vec::with_capacity((to - from) * 8);
    for row in all.as_chunks::<8>().0.iter().skip(from).take(to - from) {
        out.extend_from_slice(&row[..4]);
        let t = u32::from_le_bytes(row[4..].try_into().unwrap());
        out.extend_from_slice(&(t - (from / 3) as u32).to_le_bytes());
    }
    out
}

/// One request's body and path: a PUT of one reference or a batch.
fn request(args: &Args, i: u64) -> Request<Full<Bytes>> {
    let from = args.first + i * args.batch;
    let to = (from + args.batch).min(args.first + args.refs);
    if args.batch == 1 {
        let mut body = Vec::with_capacity(args.rows * 8);
        rows(from, args.rows, &mut body);
        return authorized(
            Request::builder()
                .method(Method::PUT)
                .uri(format!("{}/v1/refs/{}", args.url, uuid(&key(from))))
                .header("x-version", args.version.to_string()),
            args.write_token.as_deref(),
        )
        .body(Full::new(Bytes::from(body)))
        .unwrap();
    }
    let mut body = Vec::with_capacity((to - from) as usize * (29 + args.rows * 8));
    for r in from..to {
        body.push(1);
        body.extend_from_slice(&key(r));
        body.extend_from_slice(&args.version.to_le_bytes());
        body.extend_from_slice(&(args.rows as u32).to_le_bytes());
        rows(r, args.rows, &mut body);
    }
    authorized(
        Request::builder()
            .method(Method::POST)
            .uri(format!("{}/v1/refs:batch", args.url)),
        args.write_token.as_deref(),
    )
    .body(Full::new(Bytes::from(body)))
    .unwrap()
}

/// `request` with the bearer token, if there is one.
fn authorized(
    request: hyper::http::request::Builder,
    token: Option<&str>,
) -> hyper::http::request::Builder {
    match token {
        Some(token) => request.header("authorization", format!("Bearer {token}")),
        None => request,
    }
}

#[derive(Default)]
struct Tally {
    micros: Vec<u64>,
    statuses: std::collections::BTreeMap<String, u64>,
}

impl Tally {
    fn report(&mut self, what: &str, elapsed: Duration, per_request: u64, rows: usize) {
        let n = self.micros.len();
        if n == 0 {
            return;
        }
        self.micros.sort_unstable();
        let q =
            |p: f64| self.micros[((n as f64 * p).ceil() as usize).clamp(1, n) - 1] as f64 / 1000.0;
        let secs = elapsed.as_secs_f64();
        println!(
            "{what}: {n} requests in {secs:.1} s, {:.1}/s ({:.0} refs/s, {:.1} MB/s of rows) | ms p50 {:.2} p90 {:.2} p99 {:.2} p99.9 {:.2} max {:.2} mean {:.2} | {:?}",
            n as f64 / secs,
            (n as u64 * per_request) as f64 / secs,
            (n as u64 * per_request) as f64 * rows as f64 * 8.0 / secs / 1e6,
            q(0.5),
            q(0.9),
            q(0.99),
            q(0.999),
            q(1.0),
            self.micros.iter().sum::<u64>() as f64 / n as f64 / 1000.0,
            self.statuses
        );
    }
}

/// The greatest log position any answer has told of.
static LATEST_LSN: AtomicU64 = AtomicU64::new(0);

/// Note the log positions of an answer (`"lsn":N`): the one of a write, or of
/// each operation of a batch.
fn note_lsn(body: &str) {
    for part in body.split("\"lsn\":").skip(1) {
        let digits: String = part.chars().take_while(char::is_ascii_digit).collect();
        if let Ok(lsn) = digits.parse::<u64>() {
            LATEST_LSN.fetch_max(lsn, Relaxed);
        }
    }
}

async fn send(http: &Http, request: Request<Full<Bytes>>) -> String {
    match http.request(request).await {
        Ok(response) => {
            let status = response.status();
            let body = response
                .into_body()
                .collect()
                .await
                .map(http_body_util::Collected::to_bytes)
                .unwrap_or_default();
            if status.is_success() {
                // The word of a PUT, or "batch".
                let text = std::str::from_utf8(&body).unwrap_or("");
                note_lsn(text);
                text.split("\"status\":\"")
                    .nth(1)
                    .and_then(|s| s.split('"').next())
                    .map_or_else(|| "ok".to_owned(), str::to_owned)
            } else {
                format!(
                    "{} {}",
                    status.as_u16(),
                    String::from_utf8_lossy(&body)
                        .chars()
                        .take(80)
                        .collect::<String>()
                )
            }
        }
        Err(e) => format!("error {e}"),
    }
}

/// Searches on a schedule, of references already written, until `done`
/// reaches `u64::MAX`.
fn start_searches(
    http: &Http,
    args: &Args,
    rate: f64,
    searches: &Arc<Mutex<Tally>>,
    done: &Arc<AtomicU64>,
    started: Instant,
) -> tokio::task::JoinHandle<()> {
    let (http, args, searches, done) = (http.clone(), args.clone(), searches.clone(), done.clone());
    tokio::spawn(async move {
        let every = Duration::from_secs_f64(1.0 / rate);
        let mut tasks = Vec::new();
        let mut n = 0u64;
        let mut state = 0x2545_F491_4F6C_DD1Du64;
        while done.load(Relaxed) != u64::MAX {
            let due = started + every.mul_f64(n as f64);
            tokio::time::sleep_until(due.into()).await;
            n += 1;
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let body = if args.clips.is_empty() {
                let written = done.load(Relaxed).saturating_mul(args.batch).min(args.refs);
                let r = args.first + if written == 0 { 0 } else { state % written };
                Bytes::from(clip(r, args.rows))
            } else {
                args.clips[(n - 1) as usize % args.clips.len()].clone()
            };
            let mut request = authorized(
                Request::builder().method(Method::POST).uri(format!(
                    "{}/v1/search?preset={}",
                    args.search_url.as_deref().unwrap_or(&args.url),
                    args.search_preset
                )),
                args.search_token.as_deref(),
            );
            if args.search_min_lsn {
                request = request.header("x-min-lsn", LATEST_LSN.load(Relaxed).to_string());
            }
            let request = request.body(Full::new(body)).unwrap();
            let (http, searches) = (http.clone(), searches.clone());
            tasks.push(tokio::spawn(async move {
                let status = send(&http, request).await;
                let took = due.elapsed().as_micros() as u64;
                let failed =
                    status.starts_with("error") || status.starts_with(|c: char| c.is_ascii_digit());
                let mut t = searches.lock().await;
                t.micros.push(took);
                *t.statuses
                    .entry(if failed { status } else { "ok".into() })
                    .or_default() += 1;
            }));
        }
        for task in tasks {
            let _ = task.await;
        }
    })
}

/// The writes: on a schedule with `--rate`, else `--concurrency` at a time.
async fn run_writes(
    http: &Http,
    args: &Args,
    writes: &Arc<Mutex<Tally>>,
    done: &Arc<AtomicU64>,
    started: Instant,
) {
    let requests = args.refs.div_ceil(args.batch);
    let end = args
        .secs
        .map(|secs| started + Duration::from_secs_f64(secs));
    let over = move || end.is_some_and(|end| Instant::now() >= end);
    let mut tasks = Vec::new();
    let record = |writes: Arc<Mutex<Tally>>, done: Arc<AtomicU64>, status: String, took: u64| async move {
        done.fetch_add(1, Relaxed);
        let mut t = writes.lock().await;
        t.micros.push(took);
        *t.statuses.entry(status).or_default() += 1;
    };
    if let Some(rate) = args.rate {
        let every = Duration::from_secs_f64(1.0 / rate);
        for i in 0..requests {
            let due = started + every.mul_f64(i as f64);
            tokio::time::sleep_until(due.into()).await;
            if over() {
                break;
            }
            let request = request(args, i);
            let (http, writes, done) = (http.clone(), writes.clone(), done.clone());
            tasks.push(tokio::spawn(async move {
                let status = send(&http, request).await;
                record(writes, done, status, due.elapsed().as_micros() as u64).await;
            }));
        }
    } else {
        let next = Arc::new(AtomicU64::new(0));
        for _ in 0..args.concurrency {
            let (http, writes, done, next, args) = (
                http.clone(),
                writes.clone(),
                done.clone(),
                next.clone(),
                args.clone(),
            );
            tasks.push(tokio::spawn(async move {
                loop {
                    let i = next.fetch_add(1, Relaxed);
                    if i >= requests || over() {
                        return;
                    }
                    let request = request(&args, i);
                    let sent = Instant::now();
                    let status = send(&http, request).await;
                    record(
                        writes.clone(),
                        done.clone(),
                        status,
                        sent.elapsed().as_micros() as u64,
                    )
                    .await;
                }
            }));
        }
    }
    for task in tasks {
        let _ = task.await;
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = match args() {
        Ok(args) => args,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::FAILURE;
        }
    };
    let http = match client(&args) {
        Ok(http) => http,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::FAILURE;
        }
    };
    let writes = Arc::new(Mutex::new(Tally::default()));
    let searches = Arc::new(Mutex::new(Tally::default()));
    let done = Arc::new(AtomicU64::new(0));
    let started = Instant::now();
    let searching = args
        .search_rate
        .map(|rate| start_searches(&http, &args, rate, &searches, &done, started));
    run_writes(&http, &args, &writes, &done, started).await;
    if let Some(secs) = args.secs {
        tokio::time::sleep_until((started + Duration::from_secs_f64(secs)).into()).await;
    }
    let elapsed = started.elapsed();
    done.store(u64::MAX, Relaxed);
    if let Some(searching) = searching {
        let _ = searching.await;
    }
    writes
        .lock()
        .await
        .report("writes", elapsed, args.batch, args.rows);
    searches
        .lock()
        .await
        .report("searches", elapsed, 1, args.rows / 5);
    ExitCode::SUCCESS
}
