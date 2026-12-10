//! What the server adds to a search: the same queries searched in process
//! and over HTTP, alternately, on one keep-alive connection, and requests
//! with an empty body for the fixed cost of a round trip (parse, queue,
//! hand-off to a search thread, JSON, loopback TCP).
//!
//! ```bash
//! cargo run --release --example overhead -- [refs] [postings_per_ref] [hashes] [queries] [query_rows]
//! ```

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::time::Instant;

use hashtally::{Catalog, CatalogBuilder, Query, Scratch, SearchOptions, vote_floor};
use hashtally_server::{Config, Node, Source};

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// Reference `r`'s rows, ascending in time.
fn rows(r: u32, per_ref: usize, hashes: u64) -> Vec<(u32, u32)> {
    let mut rng = Rng(u64::from(r).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut rows: Vec<(u32, u32)> = (0..per_ref)
        .map(|_| (rng.below(hashes) as u32, rng.below(32_000) as u32))
        .collect();
    rows.sort_unstable_by_key(|&(_, t)| t);
    rows
}

fn percentiles(mut micros: Vec<f64>) -> String {
    micros.sort_by(f64::total_cmp);
    let at = |p: f64| micros[((micros.len() - 1) as f64 * p).round() as usize];
    format!(
        "p50 {:>8.1} us   p90 {:>8.1} us   p99 {:>8.1} us",
        at(0.5),
        at(0.9),
        at(0.99)
    )
}

/// One request on a keep-alive connection; the status and the body.
fn post(conn: &mut BufReader<TcpStream>, body: &[u8]) -> (u16, Vec<u8>) {
    let mut request = format!(
        "POST /search HTTP/1.1\r\nhost: bench\r\ncontent-type: application/octet-stream\r\ncontent-length: {}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    request.extend_from_slice(body);
    exchange(conn, &request)
}

/// `GET /healthz`: a round trip that never reaches a search thread.
fn health(conn: &mut BufReader<TcpStream>) -> (u16, Vec<u8>) {
    exchange(conn, b"GET /healthz HTTP/1.1\r\nhost: bench\r\n\r\n")
}

fn exchange(conn: &mut BufReader<TcpStream>, request: &[u8]) -> (u16, Vec<u8>) {
    conn.get_mut().write_all(request).expect("a write");
    let mut line = String::new();
    conn.read_line(&mut line).expect("a status line");
    let status = line[9..12].parse().expect("a status");
    let mut len = 0;
    loop {
        line.clear();
        conn.read_line(&mut line).expect("a header");
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            len = value.trim().parse().expect("a length");
        }
    }
    let mut body = vec![0; len];
    conn.read_exact(&mut body).expect("the body");
    (status, body)
}

/// One query: its rows, and the same rows as a request body.
struct Sample {
    pairs: Vec<(u32, u32)>,
    body: Vec<u8>,
}

/// Round trips in microseconds, one entry per query.
#[derive(Default)]
struct Timings {
    direct: Vec<f64>,
    http: Vec<f64>,
    empty: Vec<f64>,
    bare: Vec<f64>,
}

/// Build the synthetic catalog and write it to `path`.
fn build(path: &std::path::Path, refs: u32, per_ref: usize, hashes: u64) {
    let started = Instant::now();
    let mut builder = CatalogBuilder::default();
    for r in 0..refs {
        builder.add(rows(r, per_ref, hashes));
    }
    let catalog = builder.build();
    let mut out = std::io::BufWriter::new(std::fs::File::create(path).unwrap());
    catalog.write_to(&mut out).unwrap();
    println!(
        "catalog: {refs} references x {per_ref} postings over {hashes} hashes, built in {:.1} s",
        started.elapsed().as_secs_f64()
    );
}

/// Windows of random references' rows, shifted to start at 0, filled up
/// to `query_rows` with random rows.
fn samples(
    refs: u32,
    per_ref: usize,
    hashes: u64,
    queries: usize,
    query_rows: usize,
) -> Vec<Sample> {
    let mut rng = Rng(0xBEEF);
    (0..queries)
        .map(|_| {
            let all = rows(rng.below(u64::from(refs)) as u32, per_ref, hashes);
            let take = (query_rows * 2 / 3).min(all.len());
            let start = rng.below((all.len() - take + 1) as u64) as usize;
            let shift = all[start].1;
            let mut pairs: Vec<(u32, u32)> = all[start..start + take]
                .iter()
                .map(|&(hash, time)| (hash, time - shift))
                .collect();
            while pairs.len() < query_rows {
                pairs.push((rng.below(hashes) as u32, rng.below(30_000) as u32));
            }
            let body = pairs
                .iter()
                .flat_map(|&(hash, time)| hash.to_le_bytes().into_iter().chain(time.to_le_bytes()))
                .collect();
            Sample { pairs, body }
        })
        .collect()
}

/// Every sample in process and over HTTP, alternately, with an empty
/// request and a `GET /healthz` after each; the first round only warms.
fn measure(catalog: &Catalog, conn: &mut BufReader<TcpStream>, samples: &[Sample]) -> Timings {
    let micros = |since: Instant| since.elapsed().as_secs_f64() * 1e6;
    let mut scratch = Scratch::new();
    let mut timings = Timings::default();
    for round in 0..2 {
        for sample in samples {
            let query = Query::from_pairs(sample.pairs.iter().copied(), Some(64));
            let mut options = SearchOptions::default();
            options.min_total_votes = vote_floor(sample.pairs.len(), 16, 0.02).max(2);
            let started = Instant::now();
            let found = catalog
                .search(&query, &options, &mut scratch)
                .expect("a search");
            let direct = micros(started);
            std::hint::black_box(found);
            let started = Instant::now();
            let (status, answer) = post(conn, &sample.body);
            let http = micros(started);
            assert_eq!(status, 200, "{}", String::from_utf8_lossy(&answer));
            let started = Instant::now();
            assert_eq!(post(conn, &[]).0, 200);
            let empty = micros(started);
            let started = Instant::now();
            assert_eq!(health(conn).0, 200);
            let bare = micros(started);
            if round == 1 {
                timings.direct.push(direct);
                timings.http.push(http);
                timings.empty.push(empty);
                timings.bare.push(bare);
            }
        }
    }
    timings
}

/// The mean of the server's own timing of its searches: the empty ones
/// take next to nothing, so the sum is the real queries'.
fn server_mean(conn: &mut BufReader<TcpStream>, queries: usize) -> f64 {
    let (_, text) = exchange(conn, b"GET /metrics HTTP/1.1\r\nhost: bench\r\n\r\n");
    let text = String::from_utf8(text).unwrap();
    let sum: f64 = text
        .lines()
        .find_map(|l| {
            l.strip_prefix("hashtally_search_seconds_sum")?
                .trim()
                .parse()
                .ok()
        })
        .unwrap_or(0.0);
    sum * 1e6 / (2 * queries) as f64
}

fn median(values: &[f64]) -> f64 {
    let mut values = values.to_vec();
    values.sort_by(f64::total_cmp);
    values[values.len() / 2]
}

fn main() {
    let args: Vec<usize> = std::env::args()
        .skip(1)
        .map(|a| a.parse().expect("integer"))
        .collect();
    let arg = |i: usize, default: usize| args.get(i).copied().unwrap_or(default);
    let (refs, per_ref, hashes) = (arg(0, 20_000) as u32, arg(1, 500), arg(2, 450_000) as u64);
    let (queries, query_rows) = (arg(3, 400), arg(4, 750));

    let dir = std::env::temp_dir().join(format!("hashtally-overhead-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("catalog.afc");
    build(&path, refs, per_ref, hashes);

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut config = Config::new(Source::Snapshot(path.clone()));
    config.search_threads = 1;
    let node = runtime.block_on(Node::start(config)).expect("a node");
    let listener = runtime
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let router = node.router();
    runtime.spawn(async move { axum::serve(listener, router).await });

    let catalog = Catalog::map_from_trusted(&path).unwrap();
    catalog.warm_references();
    let samples = samples(refs, per_ref, hashes, queries, query_rows);
    let stream = TcpStream::connect(addr).unwrap();
    stream.set_nodelay(true).unwrap();
    let mut conn = BufReader::new(stream);
    let timings = measure(&catalog, &mut conn, &samples);
    let server = server_mean(&mut conn, queries);
    let direct_mean = timings.direct.iter().sum::<f64>() / timings.direct.len() as f64;
    let added = median(&timings.http) - median(&timings.direct);
    println!("{queries} queries of {query_rows} rows, one at a time:");
    println!("  in process      {}", percentiles(timings.direct));
    println!("  over HTTP       {}", percentiles(timings.http));
    println!("  empty request   {}", percentiles(timings.empty));
    println!("  GET /healthz    {}", percentiles(timings.bare));
    println!("  HTTP adds {added:.1} us at the median");
    println!(
        "  mean search: {direct_mean:.1} us in process, {server:.1} us on a server thread (both rounds)"
    );
    runtime.block_on(node.stop());
    let _ = std::fs::remove_dir_all(&dir);
}
