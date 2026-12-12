//! Measures the write-ahead log on the disk it is pointed at.
//!
//! ```text
//! cargo run --release --example wal_bench -- DIR [SECONDS] [RECOVERY_MIB]
//! ```
//!
//! `DIR` must be on the disk the log will live on: `/tmp` is often a RAM disk,
//! where a sync costs nothing. It is made, filled, and removed again. Each
//! phase takes about `SECONDS` (default 5) or less, and the recovery phase
//! writes `RECOVERY_MIB` (default 256) to time reading a log back.
//!
//! - one 33 KiB record per call, and a 1 MiB batch of 31 in one call: the
//!   time until the records are durable, the `fdatasync` alone, what the call
//!   took beyond its own `fdatasync`, and a plain `write` + `fdatasync` of the
//!   same bytes taking turns with the log, so that a disk that changes its
//!   mood changes both;
//! - 8 threads appending one 33 KiB record each, so that their syncs are
//!   shared: records and bytes a second, and records per sync;
//! - reading a record and a 1 MiB range back (page cache), and opening the
//!   log (every record read and checked).

#[cfg(unix)]
mod bench {
    use std::fs::{self, OpenOptions};
    use std::io::Write;
    use std::path::PathBuf;
    use std::process::ExitCode;
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::{Duration, Instant};

    use hashtally_server::wal::{Options, Record, Wal};

    /// The rows of a typical upsert: 4,150 rows of 8 bytes.
    const RECORD: usize = 33_261;

    fn percentile(sorted: &[Duration], p: usize) -> Duration {
        sorted[(sorted.len() * p / 100).min(sorted.len() - 1)]
    }

    fn summary(name: &str, mut v: Vec<Duration>) {
        v.sort_unstable();
        let ms = |d: Duration| d.as_secs_f64() * 1e3;
        println!(
            "  {name:<28} n={:<6} p50 {:>7.3} ms  p99 {:>7.3} ms  max {:>7.3} ms",
            v.len(),
            ms(percentile(&v, 50)),
            ms(percentile(&v, 99)),
            ms(*v.last().expect("a sample"))
        );
    }

    fn payload() -> Vec<u8> {
        (0..RECORD).map(|i| (i % 251) as u8 | 1).collect()
    }

    /// What a sync covered, as the log reports it: how long, how many batches,
    /// how many bytes.
    type Syncs = Arc<Mutex<Vec<(Duration, usize, u64)>>>;

    fn open(dir: &PathBuf, syncs: &Syncs) -> Wal {
        let syncs = syncs.clone();
        let options = Options {
            observer: Some(Arc::new(move |r| {
                syncs
                    .lock()
                    .expect("lock")
                    .push((r.took, r.batches, r.bytes));
            })),
            ..Options::default()
        };
        Wal::open(dir, options).expect("a log")
    }

    fn fresh(dir: &PathBuf) {
        let _ = fs::remove_dir_all(dir);
    }

    /// Median of the middle of a set of per-round figures, and their spread.
    fn across(name: &str, rounds: &[Duration]) {
        let mut ms: Vec<f64> = rounds.iter().map(|d| d.as_secs_f64() * 1e3).collect();
        ms.sort_by(f64::total_cmp);
        println!(
            "  {name:<44} median of rounds {:>8.3} ms  (rounds {:.3} to {:.3})",
            ms[ms.len() / 2],
            ms[0],
            ms[ms.len() - 1]
        );
    }

    fn p50(v: &mut [Duration]) -> Duration {
        v.sort_unstable();
        v[v.len() / 2]
    }

    /// The calls of one round: time until `append` returns (the write on the
    /// calling thread), and until the records are durable.
    fn log_round(wal: &Wal, batch: &[Record<'_>], calls: usize) -> (Vec<Duration>, Vec<Duration>) {
        let (mut written, mut durable) = (Vec::new(), Vec::new());
        for _ in 0..calls {
            let started = Instant::now();
            let pending = wal.append(batch).expect("an append");
            written.push(started.elapsed());
            pending.wait().expect("durable");
            durable.push(started.elapsed());
        }
        (written, durable)
    }

    /// The same bytes written and synced the plainest way: one `write`, one
    /// `fdatasync`, on a file already open.
    fn raw_round(file: &fs::File, bytes: &[u8], calls: usize) -> Vec<Duration> {
        (0..calls)
            .map(|_| {
                let started = Instant::now();
                (&*file).write_all(bytes).expect("a write");
                file.sync_data().expect("a sync");
                started.elapsed()
            })
            .collect()
    }

    /// One caller, a record or a batch at a time, the log and a plain
    /// `write` + `fdatasync` of the same bytes taking turns so that the disk's
    /// moods fall on both.
    fn one_caller(dir: &PathBuf, syncs: &Syncs, body: &[u8]) {
        const ROUNDS: usize = 7;
        let record = Record {
            term: 1,
            node: 1,
            kind: 1,
            payload: body,
        };
        for (name, per_call, calls) in [
            ("one 33 KiB record", 1, 300),
            ("1 MiB batch (31 records)", 31, 40),
        ] {
            println!(
                "{name} a call, {ROUNDS} rounds of {calls}, plain write+fdatasync and the log interleaved:"
            );
            fresh(dir);
            fs::create_dir_all(dir).expect("a directory");
            syncs.lock().expect("lock").clear();
            let wal = open(dir, syncs);
            let raw = OpenOptions::new()
                .create(true)
                .append(true)
                .open(dir.join("raw.bin"))
                .expect("a file");
            let batch = vec![record; per_call];
            let bytes = vec![7u8; per_call * (RECORD + 33)];
            let (
                mut raw_p50,
                mut call_p50,
                mut sync_p50,
                mut over_p50,
                mut over_p99,
                mut written_p50,
            ) = (vec![], vec![], vec![], vec![], vec![], vec![]);
            let mut all_over = Vec::new();
            for round in 0..ROUNDS {
                syncs.lock().expect("lock").clear();
                let (mut raw_took, mut written, mut durable);
                if round % 2 == 0 {
                    raw_took = raw_round(&raw, &bytes, calls);
                    (written, durable) = log_round(&wal, &batch, calls);
                } else {
                    (written, durable) = log_round(&wal, &batch, calls);
                    raw_took = raw_round(&raw, &bytes, calls);
                }
                let mut sync: Vec<Duration> =
                    syncs.lock().expect("lock").iter().map(|s| s.0).collect();
                assert_eq!(sync.len(), calls, "one sync a call when one caller waits");
                // What the call took beyond its own sync: the write, the checksums, the
                // hand-off to the sync thread and the wake-up back.
                let mut over: Vec<Duration> = durable
                    .iter()
                    .zip(&sync)
                    .map(|(d, s)| d.saturating_sub(*s))
                    .collect();
                all_over.extend(over.iter().copied());
                raw_p50.push(p50(&mut raw_took));
                call_p50.push(p50(&mut durable));
                sync_p50.push(p50(&mut sync));
                over_p50.push(p50(&mut over));
                over.sort_unstable();
                over_p99.push(over[over.len() * 99 / 100]);
                written_p50.push(p50(&mut written));
            }
            across("plain write + fdatasync, p50", &raw_p50);
            across("log: append returns (write), p50", &written_p50);
            across("log: call until durable, p50", &call_p50);
            across("log: fdatasync alone, p50", &sync_p50);
            across("log: call minus its own fdatasync, p50", &over_p50);
            across("log: call minus its own fdatasync, p99", &over_p99);
            summary("log: call minus its own fdatasync, all", all_over);
            drop(wal);
            fresh(dir);
        }
    }

    /// Eight threads whose syncs are shared.
    fn eight_writers(dir: &PathBuf, syncs: &Syncs, body: &[u8], seconds: u64) {
        println!("8 threads, one 33 KiB record a call, {seconds} s:");
        fresh(dir);
        syncs.lock().expect("lock").clear();
        let wal = open(dir, syncs);
        let deadline = Instant::now() + Duration::from_secs(seconds);
        let started = Instant::now();
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let (wal, body) = (wal.clone(), body.to_vec());
                thread::spawn(move || {
                    let record = Record {
                        term: 1,
                        node: 1,
                        kind: 1,
                        payload: &body,
                    };
                    let mut latency = Vec::new();
                    while Instant::now() < deadline {
                        let at = Instant::now();
                        wal.append(&[record])
                            .expect("an append")
                            .wait()
                            .expect("durable");
                        latency.push(at.elapsed());
                    }
                    latency
                })
            })
            .collect();
        let latency: Vec<Duration> = threads
            .into_iter()
            .flat_map(|t| t.join().expect("a writer"))
            .collect();
        let elapsed = started.elapsed().as_secs_f64();
        let records = latency.len();
        println!(
            "  {:.0} records/s, {:.0} MB/s",
            records as f64 / elapsed,
            (records * RECORD) as f64 / elapsed / 1e6
        );
        summary("call", latency);
        {
            let syncs = syncs.lock().expect("lock");
            let batches: usize = syncs.iter().map(|s| s.1).sum();
            println!(
                "  {} syncs, {:.2} records per sync",
                syncs.len(),
                batches as f64 / syncs.len() as f64
            );
            summary("fdatasync", syncs.iter().map(|s| s.0).collect());
        }
        drop(wal);
        fresh(dir);
    }

    /// Reads from the page cache, and the time to open a log of `mib` MiB.
    fn reading(dir: &PathBuf, syncs: &Syncs, body: &[u8], mib: usize) {
        println!("reading, {mib} MiB log:");
        fresh(dir);
        let wal = open(dir, syncs);
        let record = Record {
            term: 1,
            node: 1,
            kind: 1,
            payload: body,
        };
        let batch = vec![record; 31];
        for _ in 0..=mib {
            wal.append(&batch)
                .expect("an append")
                .wait()
                .expect("durable");
        }
        let last = wal.last_index().expect("records");
        let mut one = Vec::new();
        let mut range = Vec::new();
        for n in 0..500u64 {
            let at = 1 + n * 7 % (last - 40);
            let started = Instant::now();
            let got = wal.read(at..at + 1, usize::MAX).expect("a read");
            one.push(started.elapsed());
            assert_eq!(got.len(), 1);
            let started = Instant::now();
            let got = wal.read(at..at + 31, usize::MAX).expect("a read");
            range.push(started.elapsed());
            assert_eq!(got.len(), 31);
        }
        summary("read one record", one);
        summary("read 31 records (1 MiB)", range);
        let files = fs::read_dir(dir).expect("a directory").count();
        drop(wal);
        let started = Instant::now();
        let wal = Wal::open(dir, Options::default()).expect("a log");
        let took = started.elapsed();
        let r = wal.recovery();
        println!(
            "  open: {} segments ({files} files), {} records, {:.0} MiB checked in {:.0} ms = {:.0} MB/s",
            r.segments,
            r.records,
            r.bytes as f64 / 1_048_576.0,
            took.as_secs_f64() * 1e3,
            r.bytes as f64 / took.as_secs_f64() / 1e6
        );
        drop(wal);
        fresh(dir);
    }

    pub fn main() -> ExitCode {
        let mut args = std::env::args().skip(1);
        let Some(dir) = args.next().map(PathBuf::from) else {
            eprintln!("usage: wal_bench DIR [SECONDS] [RECOVERY_MIB]");
            return ExitCode::FAILURE;
        };
        let seconds: u64 = args.next().and_then(|s| s.parse().ok()).unwrap_or(5);
        let recovery_mib: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or(256);
        let body = payload();
        let syncs = Syncs::default();
        one_caller(&dir, &syncs, &body);
        eight_writers(&dir, &syncs, &body, seconds);
        reading(&dir, &syncs, &body, recovery_mib);
        ExitCode::SUCCESS
    }
}

#[cfg(unix)]
fn main() -> std::process::ExitCode {
    bench::main()
}

#[cfg(not(unix))]
fn main() {
    eprintln!("the write-ahead log is Unix only");
}
