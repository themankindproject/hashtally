//! The rounds: a node is started over a directory, checked against the
//! model, written to by several writers and killed at a moment the round
//! chose, and then, for a power cut, its files are put back as a disk that
//! kept only what was synced would hold them.
//!
//! # What a node may hold after a kill
//!
//! Every write is in the log, synced, before it is applied and answered. So
//! a node that is killed (or loses power) and starts again must hold:
//!
//! - every operation that was answered, at the log position it was answered
//!   with, and so the state they make;
//! - of the operations of the requests that were sent and not answered, at
//!   most one request a writer, and of each request none, a part from its
//!   start, or all of it: a request's operations are appended together, and
//!   a crash that keeps a prefix of the bytes keeps a prefix of them;
//! - nothing else: the log has no position that was neither answered nor
//!   sent.
//!
//! The writers' keys do not overlap, so the order in which their writes
//! reached the log does not change any key's state. A key's state after a
//! restart must be that of its writer's acknowledged writes followed by a
//! prefix of its unanswered request, and the positions must add up: the log
//! position the node recovered to is the one before the round's, plus the
//! operations answered in the round, plus the operations of the unanswered
//! requests that were kept. Whatever is kept becomes part of the model for
//! the rounds that follow, since the node has then decided it.
//!
//! What the check cannot see: which of two writers' unanswered requests came
//! first in the log (the keys cannot tell), and a write that was kept and
//! changes nothing (an `ignored` one) beyond its log position, which the
//! count of positions covers.

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::client::Client;
use crate::model::{Known, Model, Op, digest_line, distinct, key_of, rows_of, uuid};
use crate::node::{Launch, Node, Opened, Pressure, has_temporary};
use crate::power::{Class, Cut, Durable, Shim};
use crate::rng::Rng;
use crate::workload::{Outcome, Pace, Worker};

/// How long a verification waits for an answer.
const ANSWER_LIMIT: Duration = Duration::from_secs(60);

/// How much longer than a round's delay a node may take to answer its first
/// write: the delay runs from that answer, so that a machine that is busy
/// with other work does not turn a round of 5 ms into a round of nothing, and
/// this is only for a node that never answers.
const SLOW_START: Duration = Duration::from_secs(30);

/// How a run ends its nodes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// SIGKILL alone: the page cache survives, so everything a node wrote
    /// to a file is still there. Catches what a restart cannot recover
    /// from, not what it was never made durable for.
    Kill,
    /// SIGKILL, then every file is put back as a disk that kept only what
    /// was synced would hold it (see [`crate::power`]).
    Power,
}

/// What a run does.
#[derive(Debug)]
pub struct Settings {
    /// The server binary.
    pub binary: PathBuf,
    /// The shim that journals syncs, where there is one.
    pub shim: Option<Shim>,
    /// How nodes end.
    pub mode: Mode,
    /// The seed of every choice: the writes, and the faults.
    pub seed: u64,
    /// Rounds in all: kills, each followed by a restart that is checked.
    pub rounds: u64,
    /// Rounds that share one store before it is started afresh.
    pub rounds_per_store: u64,
    /// Where the stores are made; each is removed when its rounds pass.
    pub dir: PathBuf,
    /// Writers a round runs.
    pub workers: usize,
    /// Keys each owns.
    pub keys: usize,
    /// How a power cut loses the unsynced tail of a file: one way, or by
    /// a draw for each round.
    pub cut: Option<Cut>,
    /// Print a line every this many rounds; 0 for none.
    pub progress: u64,
}

/// What a run did, for the line it ends with.
#[derive(Debug, Default)]
pub struct Summary {
    /// Rounds run.
    pub rounds: u64,
    /// Stores made.
    pub stores: u64,
    /// Operations answered.
    pub acked: u64,
    /// Operations of requests that were cut off.
    pub unanswered: u64,
    /// Of those, operations the node was found to have kept.
    pub kept: u64,
    /// Rounds ended by the timer, by a crash point of the shim (a sync, a
    /// rename or an unlink of a file), and while the node was starting.
    pub by_timer: u64,
    /// See [`Summary::by_timer`].
    pub by_crash_point: u64,
    /// See [`Summary::by_timer`].
    pub by_startup: u64,
    /// Kills that left a file being written (a name ending in `.tmp`) in
    /// the store or the log: a checkpoint or a purge cut off.
    pub mid_write: u64,
    /// Checkpoints that finished, as the nodes logged them.
    pub checkpoints: u64,
    /// Starts that opened a checkpoint, and replayed a log after it.
    pub from_checkpoint: u64,
    /// See [`Summary::from_checkpoint`].
    pub replays: u64,
    /// Operations replayed in all.
    pub replayed: u64,
    /// Power cuts that took files back, and what they took.
    pub files_cut: u64,
    /// See [`Summary::files_cut`].
    pub files_removed: u64,
    /// See [`Summary::files_cut`].
    pub bytes_lost: u64,
    /// Syncs the shim saw.
    pub syncs: u64,
    /// How long it took.
    pub elapsed: Duration,
}

/// Why a run failed.
#[derive(Debug)]
pub struct Failure {
    /// The round whose start found it: that start checks the kill of the
    /// round before.
    pub round: u64,
    /// Whether the node held or did what it must not (a lost write, a state
    /// no kill explains, a node that will not start), as against the
    /// harness not being able to do what it set out to.
    pub finding: bool,
    /// What was wrong, with what is needed to look at it.
    pub message: String,
}

/// Why a round stopped.
#[derive(Debug)]
enum Stop {
    /// The node held, or did, what it must not.
    Wrong(String),
    /// The harness could not do what it set out to: a file it could not
    /// read, a shim that left no journal.
    Harness(String),
}

impl From<String> for Stop {
    fn from(message: String) -> Self {
        Self::Harness(message)
    }
}

impl From<Fault> for Stop {
    fn from(fault: Fault) -> Self {
        Self::Wrong(fault.into_message())
    }
}

impl Stop {
    /// Make a `Failure` of it, for `round` of the store described by
    /// `kept`.
    fn failure(self, round: u64, kept: &str) -> Failure {
        let (finding, message) = match self {
            Self::Wrong(message) => (true, message),
            Self::Harness(message) => (false, message),
        };
        Failure {
            round,
            finding,
            message: format!("round {round} ({kept}): {message}"),
        }
    }
}

/// What a round does.
#[derive(Debug)]
struct Plan {
    /// How long the writers run before the timer kills the node.
    delay: Duration,
    /// Kill the node this long after it is started, before it takes any
    /// write, instead: a crash during recovery.
    startup_kill: Option<Duration>,
    /// The shim kills the node at this crash point, if the timer has not.
    crash: Option<(u64, Class)>,
    /// How the node is made to checkpoint, merge and roll its log.
    pressure: Pressure,
    /// How a power cut loses a file's unsynced tail.
    cut: Cut,
    /// How the writers pace themselves.
    pace: Pace,
}

/// Run `settings.rounds` rounds over stores of `settings.rounds_per_store`
/// rounds each.
pub fn run(settings: &Settings) -> Result<Summary, Failure> {
    let started = Instant::now();
    let mut summary = Summary::default();
    let mut round = 0;
    let mut store = 0;
    while round < settings.rounds {
        let dir = settings.dir.join(format!("store-{store}"));
        let here = settings.rounds_per_store.min(settings.rounds - round);
        let mut lineage = Lineage::new(settings, dir.clone(), store);
        let kept = format!(
            "seed {}, store {store}, kept in {}",
            settings.seed,
            dir.display()
        );
        for _ in 0..here {
            lineage
                .round(&mut summary)
                .map_err(|stop| stop.failure(round, &kept))?;
            round += 1;
            summary.rounds = round;
            if settings.progress > 0 && round % settings.progress == 0 {
                eprintln!(
                    "crash loop: {round}/{} rounds, {:.0} s, {} operations answered, {} checkpoints",
                    settings.rounds,
                    started.elapsed().as_secs_f64(),
                    summary.acked,
                    summary.checkpoints,
                );
            }
        }
        lineage
            .finish(&mut summary)
            .map_err(|stop| stop.failure(round - 1, &format!("the check after it, {kept}")))?;
        std::fs::remove_dir_all(&dir).map_err(|e| Failure {
            round,
            finding: false,
            message: format!("removing {}: {e}", dir.display()),
        })?;
        summary.stores += 1;
        store += 1;
    }
    summary.elapsed = started.elapsed();
    Ok(summary)
}

/// The rounds over one store.
struct Lineage<'a> {
    /// What the run does.
    settings: &'a Settings,
    /// Where the store, the log and the journal are.
    dir: PathBuf,
    /// The writers, whose models are what the node is held to.
    workers: Vec<Worker>,
    /// What each writer had sent and not had answered when the node was
    /// last killed.
    in_flight: Vec<Vec<Op>>,
    /// The log position the node stood at when it was last checked.
    base: u64,
    /// Operations answered since.
    answered: u64,
    /// The highest log position among them.
    highest: u64,
    /// The stream the rounds' choices come from.
    rng: Rng,
}

impl<'a> Lineage<'a> {
    /// The rounds over store number `store` of the run, in `dir`.
    fn new(settings: &'a Settings, dir: PathBuf, store: u64) -> Self {
        let seed = settings.seed ^ store.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        // The shim opens its journal when the node loads, before the node
        // has made any directory.
        std::fs::create_dir_all(&dir).expect("a directory for the store");
        Self {
            settings,
            dir,
            workers: (0..settings.workers)
                .map(|id| Worker::new(id, settings.keys, seed))
                .collect(),
            in_flight: vec![Vec::new(); settings.workers],
            base: 0,
            answered: 0,
            highest: 0,
            rng: Rng::stream(seed, 7),
        }
    }

    /// The node's `--store`.
    fn store(&self) -> PathBuf {
        self.dir.join("store")
    }

    /// The node's `--wal`.
    fn wal(&self) -> PathBuf {
        self.dir.join("wal")
    }

    /// What the next round does, drawn from the lineage's stream.
    fn plan(&mut self) -> Plan {
        let r = &mut self.rng;
        let startup_kill = r.chance(6).then(|| Duration::from_millis(r.below(30)));
        let delay = Duration::from_millis(if r.chance(20) {
            r.between(5, 40)
        } else {
            r.between(40, 400)
        });
        let class = if r.chance(50) {
            Class::Meta
        } else {
            Class::All
        };
        // A power cut matters most where the node has written and not synced:
        // a crash point before an fdatasync is that moment exactly.
        let crash_chance = if self.settings.mode == Mode::Power {
            75
        } else {
            40
        };
        let crash = r.chance(crash_chance).then(|| {
            (
                r.between(1, if class == Class::All { 300 } else { 100 }),
                class,
            )
        });
        let pressure = Pressure {
            checkpoint_entries: *r.pick(&[3, 8, 25, 80]),
            checkpoint_ms: *r.pick(&[0, 20, 100, 400]),
            buffer_postings: *r.pick(&[40, 300, 2000]),
            merge_limit: *r.pick(&[60, 500, 20_000]),
            wal_segment_bytes: *r.pick(&[1 << 10, 4 << 10, 32 << 10, 64 << 20]),
        };
        let cut = self.settings.cut.unwrap_or_else(|| Cut::pick(r));
        let pace = Pace {
            think_us: *r.pick(&[0, 0, 500, 3000]),
        };
        Plan {
            delay,
            startup_kill,
            crash,
            pressure,
            cut,
            pace,
        }
    }

    /// One round: start the node, check it, write to it, kill it.
    fn round(&mut self, summary: &mut Summary) -> Result<(), Stop> {
        let plan = self.plan();
        let (store, wal) = (self.store(), self.wal());
        let power = self.settings.mode == Mode::Power;
        let journal = self.dir.join("journal.bin");
        // The last round's is kept, for a failure that this round finds.
        let _ = std::fs::rename(&journal, self.dir.join("journal.prev"));
        // The files as they are now are what the disk holds: the last
        // round's power cut left them so, and a first round has none.
        let durable = if power {
            Some(
                Durable::baseline(&[&store, &wal])
                    .map_err(|e| format!("reading the files: {e}"))?,
            )
        } else {
            None
        };
        let mut node = self.start(&plan, &journal, power)?;

        if let Some(wait) = plan.startup_kill {
            // A node that is cut off while it opens: nothing was asked of
            // it, so there is nothing to check, and the next start has to
            // cope with whatever was left.
            thread::sleep(wait);
            summary.by_startup += 1;
            node.kill();
        } else if !self.open(&mut node, &plan, summary)? {
            // The shim killed the node before it was checked: it is as if
            // it was cut off while it opened.
            summary.by_crash_point += 1;
            node.kill();
        } else {
            self.write(&mut node, &plan, summary)?;
        }
        summary.checkpoints += node.count("checkpoint") as u64;
        if has_temporary(&store) || has_temporary(&wal) {
            summary.mid_write += 1;
        }
        if let Some(mut durable) = durable {
            // A node killed at once may not have loaded the shim, which makes
            // the journal when it does: then it did nothing to any file.
            let bytes = match std::fs::read(&journal) {
                Err(e)
                    if e.kind() == std::io::ErrorKind::NotFound && plan.startup_kill.is_some() =>
                {
                    Vec::new()
                }
                other => other.map_err(|e| {
                    format!("the shim left no journal, so nothing would be reverted: {e}")
                })?,
            };
            self.keep_files(&[&store, &wal])?;
            let (records, _) = bytes.as_chunks::<32>();
            summary.syncs += records.iter().filter(|r| r[0] == b'S').count() as u64;
            durable.replay(&bytes)?;
            let mut rng = Rng::stream(self.settings.seed ^ 0x5EED_F00D, summary.rounds);
            let lost = durable
                .revert(&[&store, &wal], plan.cut, &mut rng)
                .map_err(|e| format!("putting the files back: {e}"))?;
            summary.files_cut += lost.files_cut as u64;
            summary.files_removed += lost.files_removed as u64;
            summary.bytes_lost += lost.bytes_lost;
            std::fs::write(
                self.dir.join("last-revert.txt"),
                format!("{:?}\n{}\n", plan.cut, lost.details.join("\n")),
            )
            .map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// Copy the files of `dirs` to `pre-revert`, replacing the last round's
    /// copy: what a power cut found, for whoever looks at a failure.
    fn keep_files(&self, dirs: &[&Path]) -> Result<(), String> {
        let kept = self.dir.join("pre-revert");
        let _ = std::fs::remove_dir_all(&kept);
        for dir in dirs {
            let Some(name) = dir.file_name() else {
                continue;
            };
            let to = kept.join(name);
            std::fs::create_dir_all(&to).map_err(|e| e.to_string())?;
            let Ok(entries) = std::fs::read_dir(dir) else {
                continue;
            };
            for entry in entries.filter_map(Result::ok) {
                std::fs::copy(entry.path(), to.join(entry.file_name()))
                    .map_err(|e| format!("keeping {}: {e}", entry.path().display()))?;
            }
        }
        Ok(())
    }

    /// Wait for the node to listen and check it. `false` when the shim's
    /// crash point killed it first, which a plan that has one allows: the
    /// node is dead, and nothing is checked until the next start.
    fn open(&mut self, node: &mut Node, plan: &Plan, summary: &mut Summary) -> Result<bool, Stop> {
        // A node that is being killed closes its connections before the
        // process can be reaped: give it a moment.
        let killed = |node: &mut Node| {
            plan.crash.is_some()
                && (0..300).any(|_| {
                    let ended = node.ended();
                    if ended.is_none() {
                        thread::sleep(Duration::from_millis(10));
                    }
                    ended.is_some_and(|status| status.signal() == Some(9))
                })
        };
        if let Err(e) = node.wait() {
            return if killed(node) {
                Ok(false)
            } else {
                Err(Stop::Wrong(e))
            };
        }
        match self.verify(node, summary) {
            Ok(()) => Ok(true),
            Err(Fault::Io(_)) if killed(node) => Ok(false),
            Err(fault) => Err(fault.into()),
        }
    }

    /// Start a node for `plan`.
    fn start(&self, plan: &Plan, journal: &Path, power: bool) -> Result<Node, String> {
        let settings = self.settings;
        let shim = settings
            .shim
            .as_ref()
            .filter(|_| power || plan.crash.is_some());
        let env = shim.map_or_else(Vec::new, |shim| {
            // A kill round has no use for the journal.
            let journal = if power {
                journal
            } else {
                Path::new("/dev/null")
            };
            shim.env(journal, plan.crash)
        });
        // The client port is TLS and takes tokens: the node is given the
        // certificate and tokens of this process's credentials, kept beside
        // the stores, which are the only things a power cut reverts.
        let mut flags = plan.pressure.flags();
        flags.extend(crate::credentials::credentials().flags(&self.dir.join("credentials")));
        Node::spawn(&Launch {
            binary: settings.binary.clone(),
            store: self.store(),
            wal: self.wal(),
            flags,
            env,
        })
    }

    /// Write to the node for the length of the plan's delay, and kill it.
    fn write(&mut self, node: &mut Node, plan: &Plan, summary: &mut Summary) -> Result<(), Stop> {
        let addr = node.addr.expect("the node listens");
        let stop = AtomicBool::new(false);
        let answered = AtomicU64::new(0);
        let mut crashed = false;
        let mut unexpected = None;
        let outcomes: Vec<Outcome> = thread::scope(|scope| {
            let writers: Vec<_> = self
                .workers
                .iter_mut()
                .map(|worker| scope.spawn(|| worker.run(addr, &stop, plan.pace, &answered)))
                .collect();
            let started = Instant::now();
            // The delay is counted from the first answer (see `SLOW_START`).
            let mut first: Option<Instant> = None;
            loop {
                if first.is_none() && answered.load(Relaxed) > 0 {
                    first = Some(Instant::now());
                }
                let over = match first {
                    Some(at) => at.elapsed() >= plan.delay,
                    None => started.elapsed() >= plan.delay + SLOW_START,
                };
                if over {
                    break;
                }
                if let Some(status) = node.ended() {
                    // Only the shim may end it before the timer does.
                    if plan.crash.is_some() && status.signal() == Some(9) {
                        crashed = true;
                    } else {
                        unexpected = Some(status);
                    }
                    break;
                }
                thread::sleep(Duration::from_millis(1));
            }
            node.kill();
            stop.store(true, Relaxed);
            writers
                .into_iter()
                .map(|writer| writer.join().expect("a writer does not panic"))
                .collect()
        });
        if let Some(status) = unexpected {
            return Err(Stop::Wrong(format!(
                "the node ended by itself ({status}) while it was written to; it logged:\n{}",
                node.tail(15)
            )));
        }
        if crashed {
            summary.by_crash_point += 1;
        } else {
            summary.by_timer += 1;
        }
        let mut positions = BTreeSet::new();
        for (id, outcome) in outcomes.into_iter().enumerate() {
            if let Some(violation) = outcome.violation {
                return Err(Stop::Wrong(format!("{violation}\n{}", node.tail(15))));
            }
            for &lsn in &outcome.acked {
                if lsn <= self.base || !positions.insert(lsn) {
                    return Err(Stop::Wrong(format!(
                        "log position {lsn} was answered to two operations, or is not above {}, the position of the start",
                        self.base
                    )));
                }
                self.highest = self.highest.max(lsn);
            }
            summary.acked += outcome.acked.len() as u64;
            summary.unanswered += outcome.in_flight.len() as u64;
            self.answered += outcome.acked.len() as u64;
            self.in_flight[id] = outcome.in_flight;
        }
        Ok(())
    }

    /// Check the node, which has just started, against the model: the
    /// writes answered before the kill are there, along with a prefix of
    /// each unanswered request (see the module's notes), and every digest is
    /// the model's. What the node kept of the unanswered requests becomes
    /// the model.
    fn verify(&mut self, node: &Node, summary: &mut Summary) -> Result<(), Fault> {
        let opened = node
            .opened
            .ok_or("the node listened without logging that it opened")?;
        let addr = node.addr.expect("the node listens");
        let keys = self.settings.workers * self.settings.keys;
        let observed = observe(addr, keys)?;
        summary.replayed += opened.replayed;
        summary.replays += u64::from(opened.replayed > 0);
        summary.from_checkpoint += u64::from(opened.checkpoint_lsn > 0);
        Ok(self.judge(opened, &observed, summary)?)
    }

    /// Decide whether what a node answered is what it may hold.
    fn judge(
        &mut self,
        opened: Opened,
        observed: &Observed,
        summary: &mut Summary,
    ) -> Result<(), String> {
        let lsn = opened.lsn;
        let seen = &observed.seen;
        if let Some(at) = observed.lsn.filter(|&at| at != lsn) {
            return Err(format!(
                "a lookup says lsn {at}, and the node opened at {lsn}"
            ));
        }

        // The state each writer's keys may be in: its acknowledged writes,
        // then 0 to all of the operations of the request it had in flight.
        let mut states: Vec<Vec<Model>> = Vec::new();
        let mut feasible: Vec<Vec<usize>> = Vec::new();
        for (id, worker) in self.workers.iter().enumerate() {
            let mut model = worker.model.clone();
            let mut candidates = vec![model.clone()];
            for &op in &self.in_flight[id] {
                model.apply(op);
                candidates.push(model.clone());
            }
            let mut fits = Vec::new();
            let mut first = None;
            for (kept, candidate) in candidates.iter().enumerate() {
                match mismatch(candidate, seen) {
                    None => fits.push(kept),
                    Some(why) if kept == 0 => first = Some(why),
                    Some(_) => {}
                }
            }
            if fits.is_empty() {
                return Err(format!(
                    "the keys of writer {id} are in a state that no prefix of its unanswered request explains (it sent {} operations: {:?}). Against its answered writes: {}\nThe node started at lsn {lsn}, from a checkpoint at {}, replaying {} operations.",
                    self.in_flight[id].len(),
                    self.in_flight[id],
                    first.unwrap_or_default(),
                    opened.checkpoint_lsn,
                    opened.replayed,
                ));
            }
            states.push(candidates);
            feasible.push(fits);
        }

        // The positions: the log the node recovered is the one it had, the
        // operations answered since, and the ones it kept of those in flight.
        if self.highest > lsn {
            return Err(format!(
                "an operation was answered at lsn {}, and the node recovered to lsn {lsn}: acknowledged writes are lost",
                self.highest
            ));
        }
        let kept = i128::from(lsn) - i128::from(self.base) - i128::from(self.answered);
        if kept < 0 {
            return Err(format!(
                "{} operations were answered since lsn {}, and the node recovered to lsn {lsn}: {} acknowledged writes are lost",
                self.answered, self.base, -kept
            ));
        }
        let lens: Vec<usize> = self.in_flight.iter().map(Vec::len).collect();
        let Some(choice) = assign(&feasible, &lens, kept as u64) else {
            let sent: usize = self.in_flight.iter().map(Vec::len).sum();
            return Err(format!(
                "the node recovered to lsn {lsn}, {kept} operations beyond the {} answered since lsn {} and what writers had in flight: {sent} operations in {} requests of {lens:?} operations, of which each writer's state allows {feasible:?} to have been kept",
                self.answered,
                self.base,
                self.in_flight.iter().filter(|f| !f.is_empty()).count()
            ));
        };
        for (id, kept) in choice.into_iter().enumerate() {
            summary.kept += kept as u64;
            self.workers[id].model = states[id][kept].clone();
            self.in_flight[id].clear();
        }
        self.base = lsn;
        self.answered = 0;
        self.highest = 0;

        // The catalog: every live reference's digest is the model's.
        let want: Vec<Value> = self
            .workers
            .iter()
            .flat_map(|w| {
                (w.model.base..w.model.base + w.model.keys.len()).filter_map(|key| {
                    w.model
                        .get(key)
                        .filter(|k| k.live)
                        .map(|known| digest_line(key, known))
                })
            })
            .collect();
        let have = &observed.digests;
        if *have != want {
            let at = have.iter().zip(&want).position(|(h, w)| h != w);
            return Err(format!(
                "the digests differ from the model's: {} lines against {} expected; the first that differs is {} against {}",
                have.len(),
                want.len(),
                at.map_or_else(
                    || have.get(want.len()).map_or("none".into(), Value::to_string),
                    |at| have[at].to_string()
                ),
                at.map_or_else(
                    || want.get(have.len()).map_or("none".into(), Value::to_string),
                    |at| want[at].to_string()
                ),
            ));
        }
        Ok(())
    }

    /// After the last round: start, check, and stop the node, so that the
    /// last kill is checked like the others.
    fn finish(&mut self, summary: &mut Summary) -> Result<(), Stop> {
        let plan = Plan {
            delay: Duration::ZERO,
            startup_kill: None,
            crash: None,
            pressure: Pressure {
                checkpoint_entries: 30_000,
                checkpoint_ms: 300_000,
                buffer_postings: 1 << 20,
                merge_limit: 1 << 20,
                wal_segment_bytes: 64 << 20,
            },
            cut: Cut::Drop,
            pace: Pace { think_us: 0 },
        };
        let mut node = self.start(&plan, &self.dir.join("journal.bin"), false)?;
        node.wait().map_err(Stop::Wrong)?;
        self.verify(&node, summary)?;
        node.kill();
        Ok(())
    }
}

/// Why a check of a node failed.
#[derive(Debug)]
enum Fault {
    /// The node did not answer: it may have been killed meanwhile.
    Io(String),
    /// The node answered, and what it holds is wrong.
    Wrong(String),
}

impl Fault {
    /// What went wrong, whichever kind it was.
    fn into_message(self) -> String {
        match self {
            Self::Io(message) | Self::Wrong(message) => message,
        }
    }
}

impl From<String> for Fault {
    fn from(message: String) -> Self {
        Self::Wrong(message)
    }
}

impl From<&str> for Fault {
    fn from(message: &str) -> Self {
        Self::Wrong(message.to_owned())
    }
}

/// What a node answered to the lookups of every key and to the digests.
struct Observed {
    /// The answer to the lookup of each key, `None` for a 404.
    seen: Vec<Option<Seen>>,
    /// The log position the lookups carried, if they did.
    lsn: Option<u64>,
    /// The lines of the digests, parsed.
    digests: Vec<Value>,
}

/// Look up every key of the node at `addr`, and ask for its digests.
fn observe(addr: SocketAddr, keys: usize) -> Result<Observed, Fault> {
    let io = |e: std::io::Error| Fault::Io(e.to_string());
    let mut client = Client::connect(addr, ANSWER_LIMIT).map_err(io)?;
    let mut seen = Vec::with_capacity(keys);
    let mut lsn = None;
    for index in 0..keys {
        let answer = client
            .get(&format!("/v1/refs/{}", uuid(&key_of(index))))
            .map_err(|e| Fault::Io(format!("looking up key {index}: {e}")))?;
        match answer.status {
            404 => seen.push(None),
            200 => {
                let v: Value = serde_json::from_slice(&answer.body).map_err(|e| e.to_string())?;
                let at = v["lsn"].as_u64();
                if lsn.is_some() && at.is_some() && at != lsn {
                    return Err(format!(
                        "lookups carry lsn {lsn:?} and {at:?}: no write ran between them"
                    )
                    .into());
                }
                lsn = at.or(lsn);
                seen.push(Some(Seen {
                    live: v["live"].as_bool().ok_or("a lookup without live")?,
                    version: v["version"].as_u64().ok_or("a lookup without a version")?,
                    rows: v["rows"].as_u64(),
                }));
            }
            other => return Err(format!("looking up key {index}: status {other}").into()),
        }
    }
    let digests = digests(&mut client)?;
    Ok(Observed { seen, lsn, digests })
}

/// What a lookup answered.
#[derive(Clone, Copy, Debug)]
struct Seen {
    /// Whether the key has a live reference.
    live: bool,
    /// The version of the key's last change.
    version: u64,
    /// The rows the reference holds; `None` for a removed key.
    rows: Option<u64>,
}

/// Where `state` and what the node answered to lookups differ, if they do.
fn mismatch(state: &Model, seen: &[Option<Seen>]) -> Option<String> {
    for (index, &got) in (state.base..).zip(&seen[state.base..state.base + state.keys.len()]) {
        let want = state.get(index);
        let same = match (want, got) {
            (None, None) => true,
            (Some(w), Some(g)) => same_key(index, w, g),
            _ => false,
        };
        if !same {
            return Some(format!(
                "key {index}: the model has {want:?}, the node has {got:?}"
            ));
        }
    }
    None
}

/// Whether a lookup of key `index` answered what the model holds of it.
fn same_key(index: usize, want: Known, got: Seen) -> bool {
    let rows = want
        .live
        .then(|| distinct(&rows_of(index, want.version, want.variant)).0);
    want.live == got.live && want.version == got.version && rows == got.rows
}

/// Some choice of one number from each list, which sum to `total`, and of
/// which at most one is neither 0 nor the length of the request it is of
/// (`lens`): the log is a prefix, so of the requests that were cut off the
/// ones before the cut are kept whole, the one it fell in a part, and the
/// ones after nothing.
fn assign(lists: &[Vec<usize>], lens: &[usize], total: u64) -> Option<Vec<usize>> {
    /// The search, with whether a request is already taken in part.
    fn go(lists: &[Vec<usize>], lens: &[usize], total: u64, split: bool) -> Option<Vec<usize>> {
        let Some(((first, rest), len)) = lists.split_first().zip(lens.first()) else {
            return (total == 0).then(Vec::new);
        };
        first.iter().find_map(|&n| {
            let part = n != 0 && n != *len;
            if part && split {
                return None;
            }
            let left = total.checked_sub(n as u64)?;
            let mut choice = go(rest, &lens[1..], left, split || part)?;
            choice.insert(0, n);
            Some(choice)
        })
    }
    go(lists, lens, total, false)
}

/// The lines of `GET /v1/admin/digests`, parsed. A node that is busy with
/// another pass says 503 for a moment.
fn digests(client: &mut Client) -> Result<Vec<Value>, Fault> {
    for _ in 0..50 {
        let answer = client
            .get("/v1/admin/digests")
            .map_err(|e| Fault::Io(e.to_string()))?;
        match answer.status {
            200 => {
                return String::from_utf8_lossy(&answer.body)
                    .lines()
                    .map(|line| {
                        serde_json::from_str(line)
                            .map_err(|e| Fault::Wrong(format!("{line:?}: {e}")))
                    })
                    .collect();
            }
            503 => thread::sleep(Duration::from_millis(100)),
            other => return Err(format!("the digests answered {other}").into()),
        }
    }
    Err("the digests answered 503 for five seconds".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_choice_sums_to_the_operations_kept() {
        let lists = vec![vec![0, 1, 2], vec![0], vec![0, 3]];
        let lens = [2, 1, 3];
        assert_eq!(assign(&lists, &lens, 0), Some(vec![0, 0, 0]));
        assert_eq!(assign(&lists, &lens, 2), Some(vec![2, 0, 0]));
        assert_eq!(assign(&lists, &lens, 5), Some(vec![2, 0, 3]));
        assert_eq!(
            assign(&lists, &lens, 7),
            None,
            "no writer can have kept that many"
        );
        assert_eq!(assign(&[], &[], 0), Some(vec![]));
        assert_eq!(assign(&[], &[], 1), None);
        // Two requests cut in the middle cannot both be prefixes of one log.
        let both = vec![vec![0, 1], vec![0, 1]];
        assert_eq!(assign(&both, &[3, 3], 1), Some(vec![0, 1]));
        assert_eq!(assign(&both, &[3, 3], 2), None);
        assert_eq!(assign(&both, &[1, 1], 2), Some(vec![1, 1]));
        // The first choice that fits the rest may be the one that breaks the
        // rule, with another that does not: the search goes back for it.
        let late = vec![vec![1], vec![1], vec![4, 5, 6], vec![0, 1]];
        assert_eq!(assign(&late, &[1, 2, 6, 1], 8), Some(vec![1, 1, 6, 0]));
        assert_eq!(assign(&late, &[1, 2, 6, 1], 9), Some(vec![1, 1, 6, 1]));
        assert_eq!(
            assign(&late, &[1, 2, 6, 1], 7),
            None,
            "two requests in part"
        );
    }

    #[test]
    fn a_state_that_differs_from_the_lookups_is_named() {
        let mut model = Model::new(2, 2);
        let up = Op::Upsert {
            key: 2,
            version: 4,
            variant: 1,
        };
        model.apply(up);
        let rows = distinct(&rows_of(2, 4, 1)).0;
        let seen = [
            None,
            None,
            Some(Seen {
                live: true,
                version: 4,
                rows: Some(rows),
            }),
            None,
        ];
        assert_eq!(mismatch(&model, &seen), None);
        let stale = [
            None,
            None,
            Some(Seen {
                live: true,
                version: 3,
                rows: Some(rows),
            }),
            None,
        ];
        assert!(mismatch(&model, &stale).is_some_and(|m| m.contains("key 2")));
        assert!(
            mismatch(&model, &[None; 4]).is_some(),
            "an answered write is gone"
        );
    }
}
