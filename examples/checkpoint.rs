//! What a save costs the thread that applies changes, in one piece and in
//! three: how long `checkpoint` and `finish` take, and how long the
//! upserts of that thread take while a checkpoint is written on another.
//!
//! ```bash
//! cargo run --release --features mmap --example checkpoint -- --dir <dir> [options]
//! ```
//!
//! Options (all `--name value`):
//!
//! - `--afc <file>`: start from a catalog snapshot (`Catalog::write_to`).
//!   Without it the catalog is synthetic: `--refs` references of
//!   `--per-ref` rows over `--hashes` hashes (20000, 3000, 3600000).
//! - `--rate <n>`: upserts offered a second, open loop (200). Each has
//!   4150 rows, the production average. The latency of an upsert is the
//!   time from when it was due to when it was applied, so an upsert that
//!   waits behind a long save counts the wait.
//! - `--pending <n>`: upserts waiting for the second kind of save, a
//!   small one after the first has made the base catalog mapped (13000).
//! - `--freeze-only`: time `checkpoint` on the catalog and stop.
//!
//! The directory is made for each run from the same catalog on the heap,
//! and removed after it: the largest it holds is the catalog written once,
//! so mind the disk it is on. A run is a store with the catalog on the heap
//! and no file, so its first save writes every segment: the idle run does
//! no save, the blocking one calls `save`, and the last takes the three
//! steps apart with the write on a thread of its own. Its `finish` is
//! `finish_deferred`, timed apart from the clearing it leaves to the
//! caller: the sum is what `finish` costs.

use std::fs::{self, File};
use std::io::BufReader;
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

use hashtally::{Catalog, CatalogStore, Key, Segment};

mod support;
use support::{Rng, rows_of};

/// Rows of an upsert: the production average of a reference.
const ROWS: usize = 4_150;
/// Distinct row sets that upserts cycle through, so that making the rows
/// is no part of what is timed.
const POOL: usize = 256;

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1e3
}

struct Args {
    dir: PathBuf,
    afc: Option<PathBuf>,
    refs: usize,
    per_ref: usize,
    hashes: u64,
    rate: u64,
    pending: u64,
    freeze_only: bool,
}

impl Args {
    fn parse() -> Self {
        let mut args = Self {
            dir: PathBuf::new(),
            afc: None,
            refs: 20_000,
            per_ref: 3_000,
            hashes: 3_600_000,
            rate: 200,
            pending: 13_000,
            freeze_only: false,
        };
        let mut it = std::env::args().skip(1);
        while let Some(name) = it.next() {
            let mut value = || it.next().unwrap_or_else(|| panic!("{name} needs a value"));
            match name.as_str() {
                "--dir" => args.dir = value().into(),
                "--afc" => args.afc = Some(value().into()),
                "--refs" => args.refs = value().parse().expect("an integer"),
                "--per-ref" => args.per_ref = value().parse().expect("an integer"),
                "--hashes" => args.hashes = value().parse().expect("an integer"),
                "--rate" => args.rate = value().parse().expect("an integer"),
                "--pending" => args.pending = value().parse().expect("an integer"),
                "--freeze-only" => args.freeze_only = true,
                other => panic!("unknown option {other}"),
            }
        }
        assert!(
            !args.dir.as_os_str().is_empty(),
            "--dir <directory> is required"
        );
        args
    }
}

fn main() {
    let args = Args::parse();
    let base = load(&args);
    println!(
        "catalog: {} postings, {} references, {} segments, {:.2} GiB on the heap",
        base.posting_count(),
        base.reference_count(),
        base.segment_count(),
        base.heap_bytes() as f64 / (1u64 << 30) as f64
    );
    if args.freeze_only {
        freeze_only(&args, &base);
        return;
    }
    let mut rng = Rng::seeded(7);
    let pool: Vec<Vec<(u32, u32)>> = (0..POOL as u32)
        .map(|i| rows_of(i, ROWS, 1 + rng.below(1 << 30)))
        .collect();

    let two = run(&args, &base, &pool, Mode::TwoPhase);
    // The idle run's window is as long as the two-phase save took.
    let window = two
        .window
        .map_or(Duration::from_secs(1), |(a, b)| b.saturating_sub(a));
    run(&args, &base, &pool, Mode::Idle { window });
    run(&args, &base, &pool, Mode::Blocking);
}

fn load(args: &Args) -> Catalog {
    let t = Instant::now();
    let catalog = if let Some(afc) = &args.afc {
        let file = File::open(afc).expect("the snapshot opens");
        Catalog::read_from(BufReader::with_capacity(1 << 24, file)).expect("the snapshot reads")
    } else {
        let rows: Vec<_> = (0..args.refs as u32)
            .flat_map(|r| {
                rows_of(r, args.per_ref, args.hashes)
                    .into_iter()
                    .map(move |(h, t)| hashtally::Posting::new(h, r, t))
            })
            .collect();
        Catalog::from_segment(Segment::from_postings(rows))
    };
    println!("loaded in {:.1} s", t.elapsed().as_secs_f64());
    catalog
}

/// A store of `base`, written to a directory of its own.
fn fresh(args: &Args, base: &Catalog, name: &str) -> (CatalogStore, PathBuf) {
    let dir = args.dir.join(name);
    if dir.exists() {
        fs::remove_dir_all(&dir).expect("the old directory goes");
    }
    // The clone shares the heap segments; the store gives them no file.
    let store = CatalogStore::create_from(&dir, base.clone()).expect("a store");
    (store, dir)
}

fn key(i: u64) -> Key {
    (u128::from(i) | 1 << 100).to_le_bytes()
}

/// What each run does at its moment of interest.
#[derive(Clone, Copy)]
enum Mode {
    /// Nothing: the upserts of a store that does not save.
    Idle { window: Duration },
    /// `save`, on the thread that upserts.
    Blocking,
    /// `checkpoint`, a write on a thread of its own, `finish`.
    TwoPhase,
}

/// An open-loop source of upserts against one store.
struct Load<'a> {
    pool: &'a [Vec<(u32, u32)>],
    started: Instant,
    rate: u64,
    /// Upserts offered since the start: the schedule.
    sent: u64,
    /// Keys used so far, across restarts of the schedule.
    keys: u64,
    /// For each upsert: when it was due, from the start, and how long it
    /// took from then.
    served: Vec<(Duration, Duration)>,
}

impl<'a> Load<'a> {
    fn new(pool: &'a [Vec<(u32, u32)>], rate: u64) -> Self {
        Self {
            pool,
            started: Instant::now(),
            rate,
            sent: 0,
            keys: 0,
            served: Vec::new(),
        }
    }

    /// Apply one upsert of a key not used before, without a schedule.
    fn upsert(&mut self, store: &mut CatalogStore) {
        let rows = &self.pool[self.keys as usize % self.pool.len()];
        store
            .upsert(key(self.keys), 1, rows.iter().copied())
            .expect("an upsert");
        self.keys += 1;
    }

    /// Start the schedule and the record over.
    fn restart(&mut self) {
        self.started = Instant::now();
        self.sent = 0;
        self.served.clear();
    }

    fn due(&self) -> Duration {
        Duration::from_secs_f64(self.sent as f64 / self.rate as f64)
    }

    /// Apply upserts as they fall due until `stop` says so.
    fn pump(&mut self, store: &mut CatalogStore, mut stop: impl FnMut() -> bool) {
        while !stop() {
            let due = self.due();
            let at = self.started + due;
            while Instant::now() < at {
                if at - Instant::now() > Duration::from_micros(300) {
                    thread::sleep(Duration::from_micros(100));
                } else {
                    std::hint::spin_loop();
                }
            }
            self.upsert(store);
            self.served
                .push((due, self.started.elapsed().saturating_sub(due)));
            self.sent += 1;
        }
    }

    /// Apply upserts as they fall due for `for_`.
    fn pump_for(&mut self, store: &mut CatalogStore, for_: Duration) {
        let end = Instant::now() + for_;
        self.pump(store, || Instant::now() >= end);
    }
}

struct Outcome {
    /// When the interesting part began and ended, from the start.
    window: Option<(Duration, Duration)>,
}

fn run(args: &Args, base: &Catalog, pool: &[Vec<(u32, u32)>], mode: Mode) -> Outcome {
    let name = match mode {
        Mode::Idle { .. } => "idle",
        Mode::Blocking => "blocking",
        Mode::TwoPhase => "two-phase",
    };
    println!("\n== {name} save, {} upserts a second ==", args.rate);
    let (mut store, dir) = fresh(args, base, name);
    let mut load = Load::new(pool, args.rate);
    let warmup = Duration::from_secs(2);
    load.pump_for(&mut store, warmup);
    let window = match mode {
        Mode::Idle { window: w } => {
            load.pump_for(&mut store, w);
            Some((warmup, warmup + w))
        }
        Mode::Blocking => {
            let t = Instant::now();
            let saved = store.save().expect("a save");
            let took = t.elapsed();
            println!(
                "save: {:.1} ms ({} files, {:.2} GiB written)",
                ms(took),
                saved.files_written,
                saved.bytes_written as f64 / (1u64 << 30) as f64
            );
            Some((warmup, warmup + took))
        }
        Mode::TwoPhase => {
            let t = Instant::now();
            let checkpoint = store.checkpoint().expect("a freeze");
            let freeze = t.elapsed();
            let writer = thread::spawn(move || {
                let t = Instant::now();
                let written = checkpoint.write().expect("a write");
                (written, t.elapsed())
            });
            load.pump(&mut store, || writer.is_finished());
            let (written, write) = writer.join().expect("the writer");
            let t = Instant::now();
            let (saved, leftovers) = store.finish_deferred(written).expect("a finish");
            let finish = t.elapsed();
            let t = Instant::now();
            let removed = leftovers.clear();
            println!(
                "freeze {:.3} ms, write {:.1} ms (on another thread), finish {:.3} ms, then clearing {:.3} ms ({removed} files) ({} files, {:.2} GiB written)",
                ms(freeze),
                ms(write),
                ms(finish),
                ms(t.elapsed()),
                saved.files_written,
                saved.bytes_written as f64 / (1u64 << 30) as f64
            );
            Some((warmup, load.started.elapsed()))
        }
    };
    load.pump_for(&mut store, Duration::from_secs(1));
    let total = load.served.len();
    let secs = load.started.elapsed().as_secs_f64();
    println!("{total} upserts in {secs:.1} s");
    report("whole run", load.served.iter().map(|&(_, took)| took));
    if let Some((from, to)) = window {
        report(
            &format!("window {:.1} s", to.saturating_sub(from).as_secs_f64()),
            load.served
                .iter()
                .filter(|(due, _)| (from..to).contains(due))
                .map(|&(_, took)| took),
        );
    }
    if matches!(mode, Mode::TwoPhase) {
        delta(args, &mut store, &mut load);
    }
    drop(store);
    fs::remove_dir_all(&dir).expect("the directory goes");
    Outcome { window }
}

/// The saves of a store whose base catalog is already in files: a few
/// thousand upserts waiting, as a server that saves now and then has.
fn delta(args: &Args, store: &mut CatalogStore, load: &mut Load<'_>) {
    println!(
        "\n-- after the base is mapped: {} upserts, then a save --",
        args.pending
    );
    for kind in ["two-phase", "blocking"] {
        for _ in 0..args.pending {
            load.upsert(store);
        }
        load.restart();
        if kind == "two-phase" {
            let t = Instant::now();
            let checkpoint = store.checkpoint().expect("a freeze");
            let freeze = t.elapsed();
            let writer = thread::spawn(move || {
                let t = Instant::now();
                (checkpoint.write().expect("a write"), t.elapsed())
            });
            load.pump(store, || writer.is_finished());
            let (written, write) = writer.join().expect("the writer");
            let t = Instant::now();
            let (saved, leftovers) = store.finish_deferred(written).expect("a finish");
            let finish = t.elapsed();
            let t = Instant::now();
            let removed = leftovers.clear();
            println!(
                "two-phase: freeze {:.3} ms, write {:.1} ms, finish {:.3} ms, then clearing {:.3} ms ({removed} files) ({} files, {:.1} MiB written)",
                ms(freeze),
                ms(write),
                ms(finish),
                ms(t.elapsed()),
                saved.files_written,
                saved.bytes_written as f64 / (1u64 << 20) as f64
            );
            report(
                "  upserts meanwhile",
                load.served.iter().map(|&(_, took)| took),
            );
        } else {
            let t = Instant::now();
            let saved = store.save().expect("a save");
            println!(
                "blocking: save {:.1} ms ({} files, {:.1} MiB written)",
                ms(t.elapsed()),
                saved.files_written,
                saved.bytes_written as f64 / (1u64 << 20) as f64
            );
        }
    }
}

fn report(what: &str, took: impl Iterator<Item = Duration>) {
    let mut v: Vec<f64> = took.map(ms).collect();
    if v.is_empty() {
        println!("{what}: no upserts");
        return;
    }
    v.sort_by(f64::total_cmp);
    let at = |q: f64| v[((v.len() - 1) as f64 * q).round() as usize];
    println!(
        "{what}: {} upserts, p50 {:.3} ms, p99 {:.3} ms, max {:.3} ms",
        v.len(),
        at(0.5),
        at(0.99),
        v[v.len() - 1]
    );
}

/// `checkpoint` alone, many times, on the catalog as it is: what the
/// store thread pays to freeze it.
fn freeze_only(args: &Args, base: &Catalog) {
    let (mut store, dir) = fresh(args, base, "freeze");
    let mut times = Vec::new();
    for _ in 0..2_000 {
        let t = Instant::now();
        let checkpoint = store.checkpoint().expect("a freeze");
        times.push(t.elapsed());
        drop(checkpoint);
    }
    report("freeze", times.into_iter());
    drop(store);
    fs::remove_dir_all(&dir).expect("the directory goes");
}
