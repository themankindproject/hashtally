//! What the node's counters cost its searches, and what a scrape of `/metrics`
//! costs: the same queries over one keep-alive connection to a node with one
//! search thread, with the CPU the node's own threads spend on each (read from
//! the kernel's per-thread accounting, the client's thread left out), the mean
//! the node itself timed for a search, and the cost of a scrape.
//!
//! The example uses only what the library exports, so that the same file builds
//! in an older tree: run it in each, alternately, and compare the lines that
//! start with `RESULT`.
//!
//! ```bash
//! cargo run --release --example observe_cost -- [refs] [postings_per_ref] [hashes] [queries] [query_rows] [passes] [scrapes]
//! ```

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Instant;

use hashtally::{CatalogStore, Key};
use hashtally_server::{Config, Log, Node, Role, Source, TokenSource, Tokens};

const TOKENS: [(Role, &str); 4] = [
    (Role::Search, "bench-search-0123456789abcdefghijklmnop"),
    (Role::Write, "bench-write-0123456789abcdefghijklmnopq"),
    (Role::Admin, "bench-admin-0123456789abcdefghijklmnopq"),
    (Role::Metrics, "bench-metrics-0123456789abcdefghijklmno"),
];

fn token(role: Role) -> &'static str {
    TOKENS.iter().find(|(r, _)| *r == role).expect("a role").1
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

fn rows(r: u32, per_ref: usize, hashes: u64) -> Vec<(u32, u32)> {
    let mut rng = Rng(u64::from(r).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut rows: Vec<(u32, u32)> = (0..per_ref)
        .map(|_| (rng.below(hashes) as u32, rng.below(32_000) as u32))
        .collect();
    rows.sort_unstable_by_key(|&(_, t)| t);
    rows
}

fn key_of(r: u32) -> Key {
    let mut key = [0xB7; 16];
    key[12..].copy_from_slice(&r.to_be_bytes());
    key
}

/// The bodies of queries: windows of random references' rows, filled up to
/// `query_rows` with random rows.
fn bodies(
    refs: u32,
    per_ref: usize,
    hashes: u64,
    queries: usize,
    query_rows: usize,
) -> Vec<Vec<u8>> {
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
            pairs
                .iter()
                .flat_map(|&(hash, time)| hash.to_le_bytes().into_iter().chain(time.to_le_bytes()))
                .collect()
        })
        .collect()
}

/// One request on a keep-alive connection: the status, and the body.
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

fn search(conn: &mut BufReader<TcpStream>, body: &[u8]) -> u16 {
    let mut request = format!(
        "POST /v1/search HTTP/1.1\r\nhost: bench\r\nauthorization: Bearer {}\r\ncontent-type: application/octet-stream\r\ncontent-length: {}\r\n\r\n",
        token(Role::Search),
        body.len()
    )
    .into_bytes();
    request.extend_from_slice(body);
    exchange(conn, &request).0
}

fn get(conn: &mut BufReader<TcpStream>, path: &str, role: Option<Role>) -> (u16, Vec<u8>) {
    let auth = role.map_or_else(String::new, |role| {
        format!("authorization: Bearer {}\r\n", token(role))
    });
    exchange(
        conn,
        format!("GET {path} HTTP/1.1\r\nhost: bench\r\n{auth}\r\n").as_bytes(),
    )
}

/// Nanoseconds each thread of this process has been on a CPU, by thread id
/// (Linux's `schedstat`).
fn cpu() -> HashMap<u32, u64> {
    let mut all = HashMap::new();
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return all;
    };
    for task in tasks.flatten() {
        let Some(tid) = task
            .file_name()
            .to_str()
            .and_then(|t| t.parse::<u32>().ok())
        else {
            continue;
        };
        if let Ok(text) = std::fs::read_to_string(task.path().join("schedstat"))
            && let Some(on) = text.split_whitespace().next().and_then(|n| n.parse().ok())
        {
            all.insert(tid, on);
        }
    }
    all
}

/// What the node's threads, this one (the client) left out, spent between two
/// readings: a thread that was not there before spent all it has.
fn spent(before: &HashMap<u32, u64>, after: &HashMap<u32, u64>) -> u64 {
    let me = std::process::id();
    after
        .iter()
        .filter(|&(&tid, _)| tid != me)
        .map(|(tid, on)| on - before.get(tid).copied().unwrap_or(0).min(*on))
        .sum()
}

fn median(mut values: Vec<f64>) -> f64 {
    values.sort_by(f64::total_cmp);
    values[values.len() / 2]
}

/// The sum of a histogram of the node's `/metrics` over its searches, in seconds,
/// as the node timed them (a labelled series, or the one without labels that an
/// older node has), and their count.
fn timed(text: &str, family: &str) -> (f64, f64) {
    let read = |suffix: &str| -> f64 {
        let name = format!("{family}_{suffix}");
        text.lines()
            .filter_map(|l| l.strip_prefix(name.as_str()))
            .filter(|rest| rest.starts_with(' ') || rest.starts_with('{'))
            .filter_map(|rest| rest.rsplit_once(' ')?.1.parse::<f64>().ok())
            .sum()
    };
    (read("sum"), read("count"))
}

fn main() {
    let args: Vec<usize> = std::env::args()
        .skip(1)
        .map(|a| a.parse().expect("integer"))
        .collect();
    let arg = |i: usize, default: usize| args.get(i).copied().unwrap_or(default);
    let (refs, per_ref, hashes) = (arg(0, 4_000) as u32, arg(1, 500), arg(2, 450_000) as u64);
    let (queries, query_rows, passes, scrapes) =
        (arg(3, 400), arg(4, 750), arg(5, 5), arg(6, 2_000));

    let dir = std::env::temp_dir().join(format!("hashtally-observe-{}", std::process::id()));
    let path = dir.join("catalog");
    std::fs::create_dir_all(&dir).unwrap();
    let mut store = CatalogStore::create(&path).unwrap();
    for r in 0..refs {
        store
            .upsert(key_of(r), 1 + u64::from(r), rows(r, per_ref, hashes))
            .unwrap();
    }
    store.compact().unwrap();
    store.save().unwrap();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut config = Config::new(Source::Dir {
        path: path.clone(),
        sync_from: None,
    });
    config.search_threads = 1;
    config.log = Log::off();
    config.tokens = Some(TokenSource::Fixed(Tokens::of(&TOKENS).unwrap()));
    let node = Arc::new(runtime.block_on(Node::start(config)).expect("a node"));
    let listener = runtime
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let router = node.router();
    runtime.spawn(async move { axum::serve(listener, router).await });
    let stream = TcpStream::connect(addr).unwrap();
    stream.set_nodelay(true).unwrap();
    let mut conn = BufReader::new(stream);

    let bodies = bodies(refs, per_ref, hashes, queries, query_rows);
    // The first pass warms the pages of the catalog and the memory of the threads.
    for body in &bodies {
        assert_eq!(search(&mut conn, body), 200);
    }
    let (sum0, count0) = timed(
        &String::from_utf8(get(&mut conn, "/metrics", Some(Role::Metrics)).1).unwrap(),
        "hashtally_search_seconds",
    );
    let before = cpu();
    let mut took = Vec::with_capacity(queries * passes);
    for _ in 0..passes {
        for body in &bodies {
            let started = Instant::now();
            assert_eq!(search(&mut conn, body), 200);
            took.push(started.elapsed().as_secs_f64() * 1e6);
        }
    }
    let after = cpu();
    let searches = (queries * passes) as f64;
    let (sum1, count1) = timed(
        &String::from_utf8(get(&mut conn, "/metrics", Some(Role::Metrics)).1).unwrap(),
        "hashtally_search_seconds",
    );
    let cpu_us = spent(&before, &after) as f64 / 1e3 / searches;
    let on_thread_us = (sum1 - sum0) * 1e6 / (count1 - count0).max(1.0);

    // A scrape, and for what the connection and the client cost, a request that
    // answers at once.
    let before = cpu();
    let mut scrape_times = Vec::with_capacity(scrapes);
    let mut bytes = 0;
    for _ in 0..scrapes {
        let started = Instant::now();
        let (status, body) = get(&mut conn, "/metrics", Some(Role::Metrics));
        scrape_times.push(started.elapsed().as_secs_f64() * 1e6);
        assert_eq!(status, 200);
        bytes = body.len();
    }
    let scrape_cpu = spent(&before, &cpu()) as f64 / 1e3 / scrapes as f64;
    let before = cpu();
    let mut asked = Vec::with_capacity(scrapes);
    for _ in 0..scrapes {
        let started = Instant::now();
        assert_eq!(get(&mut conn, "/healthz", None).0, 200);
        asked.push(started.elapsed().as_secs_f64() * 1e6);
    }
    let health_cpu = spent(&before, &cpu()) as f64 / 1e3 / scrapes as f64;

    println!(
        "RESULT search_cpu_us={cpu_us:.2} search_on_thread_us={on_thread_us:.2} search_round_trip_p50_us={:.1} scrape_round_trip_p50_us={:.1} scrape_cpu_us={:.2} scrape_bytes={bytes} healthz_round_trip_p50_us={:.1} healthz_cpu_us={health_cpu:.2}",
        median(took),
        median(scrape_times),
        scrape_cpu - health_cpu,
        median(asked),
    );

    let node = Arc::into_inner(node).expect("no other holder");
    runtime.block_on(node.stop());
    let _ = std::fs::remove_dir_all(&dir);
}
