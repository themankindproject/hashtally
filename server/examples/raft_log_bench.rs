//! Measures the raft log store on the disk it is pointed at, against the
//! write-ahead log underneath it.
//!
//! ```text
//! cargo run --release --example raft_log_bench -- DIR [ROUNDS]
//! ```
//!
//! `DIR` must be on the disk the log will live on: `/tmp` is often a RAM disk,
//! where a sync costs nothing and what is left is the software's share. It is
//! made, filled, and removed again. For one 33 KiB entry a call and for a 1 MiB
//! batch of 31 in one call, three ways to append and wait for the entries to be
//! durable take turns round by round, so that a disk that changes its mood
//! changes all of them:
//!
//! - `wal`: `Wal::append` and `.await` the [`Pending`](hashtally_server::wal::Pending);
//! - `store`: `LogStore::append` with openraft's `IOFlushed` callback, which
//!   the log's sync thread calls itself (what the server runs);
//! - `spawn`: the same append as `wal`, with a task spawned to await the
//!   `Pending` and pass the news on (what the store did before it used the
//!   sync thread's callback).
//!
//! The time printed is from the call to the wake-up of the task that waited,
//! less the `fdatasync` inside it. Then reads: a record and 31 of them through
//! the store (on the blocking pool) and from the log directly.

#[cfg(unix)]
mod bench {
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::process::ExitCode;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use hashtally_server::raft::{Entry, LogId, LogStore, Operation, TypeConfig};
    use hashtally_server::wal::{Options, Record, Wal};
    use openraft::entry::RaftEntry;
    use openraft::impls::EntryPayload;
    use openraft::impls::leader_id_adv::LeaderId;
    use openraft::storage::{IOFlushed, RaftLogReader, RaftLogStorage};
    use openraft::type_config::TypeConfigExt;

    /// The rows of a typical upsert: 4,150 rows of 8 bytes.
    const RECORD: usize = 33_261;

    /// What each sync took, as the log reports it.
    type Syncs = Arc<Mutex<Vec<Duration>>>;

    fn options(syncs: &Syncs) -> Options {
        let syncs = syncs.clone();
        Options {
            observer: Some(Arc::new(move |r| syncs.lock().expect("lock").push(r.took))),
            ..Options::default()
        }
    }

    fn log_id(index: u64) -> LogId {
        LogId::new(
            LeaderId {
                term: 1,
                node_id: 1,
            },
            index,
        )
    }

    fn p50(v: &mut [Duration]) -> Duration {
        v.sort_unstable();
        v[v.len() / 2]
    }

    fn ms(d: Duration) -> f64 {
        d.as_secs_f64() * 1e3
    }

    fn us(d: Duration) -> f64 {
        d.as_secs_f64() * 1e6
    }

    /// One way to append: a log of its own, and what it measured.
    struct Way {
        name: &'static str,
        dir: PathBuf,
        syncs: Syncs,
        wal: Wal,
        store: LogStore,
        next: u64,
        /// Per round: the call until its wake-up, p50.
        call: Vec<Duration>,
        /// Per round: the call less its own sync, p50.
        over: Vec<Duration>,
        /// Every call's time beyond its sync.
        all_over: Vec<Duration>,
    }

    impl Way {
        fn new(name: &'static str, root: &Path) -> Self {
            let dir = root.join(name);
            let _ = fs::remove_dir_all(&dir);
            let syncs = Syncs::default();
            let store = LogStore::open(&dir, options(&syncs)).expect("a store");
            let wal = store.wal().clone();
            Self {
                name,
                dir,
                syncs,
                wal,
                store,
                next: 1,
                call: Vec::new(),
                over: Vec::new(),
                all_over: Vec::new(),
            }
        }

        /// One round: `calls` appends of `per_call` entries, one after the other.
        async fn round(&mut self, body: &Bytes, per_call: usize, calls: usize) {
            self.syncs.lock().expect("lock").clear();
            let mut took = Vec::with_capacity(calls);
            for _ in 0..calls {
                let first = self.next;
                self.next += per_call as u64;
                let started = Instant::now();
                match self.name {
                    "wal" => {
                        let records = vec![
                            Record {
                                term: 1,
                                node: 1,
                                kind: 1,
                                payload: body,
                            };
                            per_call
                        ];
                        self.wal
                            .append_at(first, &records)
                            .expect("an append")
                            .await
                            .expect("durable");
                    }
                    "spawn" => {
                        let records = vec![
                            Record {
                                term: 1,
                                node: 1,
                                kind: 1,
                                payload: body,
                            };
                            per_call
                        ];
                        let pending = self.wal.append_at(first, &records).expect("an append");
                        let (tx, rx) = tokio::sync::oneshot::channel();
                        tokio::spawn(async move {
                            let durable = pending.await.map(drop);
                            tx.send(durable).ok();
                        });
                        rx.await.expect("told").expect("durable");
                    }
                    _ => {
                        let entries: Vec<Entry> = (0..per_call as u64)
                            .map(|n| {
                                Entry::new(
                                    log_id(first + n),
                                    EntryPayload::Normal(Operation::new(1, body.clone())),
                                )
                            })
                            .collect();
                        let (tx, rx) = TypeConfig::oneshot();
                        self.store
                            .append(entries, IOFlushed::signal(tx))
                            .await
                            .expect("an append");
                        rx.await.expect("told").expect("durable");
                    }
                }
                took.push(started.elapsed());
            }
            let mut sync = self.syncs.lock().expect("lock").clone();
            assert_eq!(sync.len(), calls, "one sync a call when one caller waits");
            let mut over: Vec<Duration> = took
                .iter()
                .zip(&sync)
                .map(|(t, s)| t.saturating_sub(*s))
                .collect();
            self.all_over.extend(over.iter().copied());
            self.call.push(p50(&mut took));
            self.over.push(p50(&mut over));
            sync.clear();
        }

        fn clear(&mut self) {
            self.call.clear();
            self.over.clear();
            self.all_over.clear();
        }
    }

    fn across(name: &str, what: &str, rounds: &[Duration], unit: fn(Duration) -> f64, u: &str) {
        let mut v: Vec<f64> = rounds.iter().copied().map(unit).collect();
        v.sort_by(f64::total_cmp);
        println!(
            "  {name:<7} {what:<28} median of rounds {:>9.3} {u}  (rounds {:.3} to {:.3})",
            v[v.len() / 2],
            v[0],
            v[v.len() - 1]
        );
    }

    async fn appends(root: &Path, rounds: usize) {
        let body = Bytes::from(
            (0..RECORD)
                .map(|i| (i % 251) as u8 | 1)
                .collect::<Vec<u8>>(),
        );
        for (what, per_call, calls) in [("one 33 KiB entry", 1, 300), ("1 MiB batch of 31", 31, 40)]
        {
            println!("{what} a call, {rounds} rounds of {calls}, the three taking turns:");
            let mut paths: Vec<Way> = ["wal", "store", "spawn"]
                .iter()
                .map(|name| Way::new(name, root))
                .collect();
            for round in 0..rounds {
                // The order rotates, so that none always follows the same one.
                for n in 0..paths.len() {
                    let at = (n + round) % paths.len();
                    paths[at].round(&body, per_call, calls).await;
                }
            }
            for path in &mut paths {
                across(path.name, "call until woken, p50", &path.call, ms, "ms");
                across(path.name, "less its fdatasync, p50", &path.over, us, "us");
                let mut all = std::mem::take(&mut path.all_over);
                all.sort_unstable();
                println!(
                    "  {:<7} {:<28} p50 {:>9.1} us  p99 {:>9.1} us  (all {} calls)",
                    path.name,
                    "less its fdatasync, all",
                    us(all[all.len() / 2]),
                    us(all[all.len() * 99 / 100]),
                    all.len()
                );
                path.clear();
            }
            for path in paths {
                drop(path.store);
                drop(path.wal);
                let _ = fs::remove_dir_all(&path.dir);
            }
        }
    }

    async fn reads(root: &Path) {
        println!("reads from the page cache, 200 entries of 33 KiB:");
        let dir = root.join("reads");
        let _ = fs::remove_dir_all(&dir);
        let mut store = LogStore::open(&dir, Options::default()).expect("a store");
        let body = Bytes::from(vec![7u8; RECORD]);
        let entries: Vec<Entry> = (1..=200)
            .map(|i| {
                Entry::new(
                    log_id(i),
                    EntryPayload::Normal(Operation::new(1, body.clone())),
                )
            })
            .collect();
        let (tx, rx) = TypeConfig::oneshot();
        store
            .append(entries, IOFlushed::signal(tx))
            .await
            .expect("an append");
        rx.await.expect("told").expect("durable");
        let wal = store.wal().clone();
        let mut reader = store.get_log_reader().await;
        let mut one = (Vec::new(), Vec::new());
        let mut many = (Vec::new(), Vec::new());
        for n in 0..500u64 {
            let at = 1 + n * 7 % 160;
            let started = Instant::now();
            let got = reader.try_get_log_entries(at..=at).await.expect("a read");
            one.0.push(started.elapsed());
            assert_eq!(got.len(), 1);
            let started = Instant::now();
            let got = wal.read(at..at + 1, usize::MAX).expect("a read");
            one.1.push(started.elapsed());
            assert_eq!(got.len(), 1);
            let started = Instant::now();
            let got = reader
                .limited_get_log_entries(at, at + 40)
                .await
                .expect("a read");
            many.0.push(started.elapsed());
            assert_eq!(got.len(), 31);
            let started = Instant::now();
            let got = wal.read(at..at + 40, 1 << 20).expect("a read");
            many.1.push(started.elapsed());
            assert_eq!(got.len(), 31);
        }
        for (name, (store_took, wal_took)) in
            [("one entry", &mut one), ("31 entries (1 MiB)", &mut many)]
        {
            println!(
                "  {name:<20} store {:>8.1} us   log directly {:>8.1} us",
                us(p50(store_took)),
                us(p50(wal_took))
            );
        }
        drop(reader);
        drop(store);
        let _ = fs::remove_dir_all(&dir);
    }

    pub fn main() -> ExitCode {
        let mut args = std::env::args().skip(1);
        let Some(root) = args.next().map(PathBuf::from) else {
            eprintln!("usage: raft_log_bench DIR [ROUNDS]");
            return ExitCode::FAILURE;
        };
        let rounds: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or(7);
        fs::create_dir_all(&root).expect("a directory");
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .expect("a runtime");
        runtime.block_on(async {
            appends(&root, rounds).await;
            reads(&root).await;
        });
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
