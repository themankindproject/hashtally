//! Crash loops: a node that is killed again and again, and one that loses
//! power, must lose no write it answered and must hold what a model of its
//! writes says (specification, "Phases and gates": standing tests).
//!
//! The real server binary runs as a child process over a store and a log
//! that are kept from round to round. Writers send it upserts at growing,
//! equal and old versions, removals and batches, from a seeded stream, each
//! on keys of its own, and write down what was answered. A round ends with
//! SIGKILL at a moment chosen at random: after a time, or (through a shim,
//! see below) at the n-th sync, rename or unlink of a file, which lands
//! kills in the middle of checkpoints and log purges where a timer almost
//! never would. The next start is checked before it takes any write
//! (see [`lineage`] for exactly what a node may hold): every lookup, the
//! digest of every live reference, and the log positions. The flags make
//! the node checkpoint every few operations and roll its log every few
//! records, so that most kills fall on a node that is doing one or the
//! other.
//!
//! **Power cuts.** SIGKILL keeps the page cache, so it cannot lose a byte a
//! node has written and not synced; only a log that answers before its sync
//! could fail the rounds that SIGKILL alone gives, and it would not. A power
//! cut round runs the node under an `LD_PRELOAD` shim (see [`power`]) that
//! journals each fsync, truncation and removal as it returns, and after the
//! kill every file of the store and the log is put back as a disk that kept
//! only what was synced would hold it: cut at its synced length, or left a
//! random part of its unsynced tail longer (a torn record), or left as long
//! with the tail zeroed (a file the crash extended and never wrote).
//! A shim and no code of the server's: the log and the library's store are
//! tested as they are built, and the only changes to the server are the
//! `mutant-ack-before-sync` feature below and the `--wal-segment-bytes` flag,
//! which lets the log roll and purge within a short round. What the two
//! already had for tests could not do this: the log's `sync_hook` (in unit
//! tests only) and the store's `Faults` make a sync slow or fail, neither
//! drops a byte, neither is in the binary that is run here, and neither
//! reaches the other's files. The shim sees what the server calls; what it
//! cannot model is listed in [`power`].
//!
//! **The mutation check.** `cargo build --features mutant-ack-before-sync`
//! makes the log answer an append before its sync. The power cut rounds must
//! fail on it, and the kill rounds, which cannot lose unsynced bytes, must
//! not.
//!
//! The rounds that run with `cargo test` are a few of each; the full runs
//! are ignored tests, started by the nightly job (see the README's "Crash
//! loops"):
//!
//! ```text
//! cargo test --release --test crash -- --ignored --nocapture kill_loop power_cut_loop
//! cargo test --release --test crash -- --ignored --nocapture mutant
//! ```
//!
//! Linux only: the shim needs glibc's dynamic loader.

#![cfg(target_os = "linux")]

#[path = "../group/certs.rs"]
mod certs;
mod client;
#[path = "../group/credentials.rs"]
mod credentials;
mod lineage;
mod model;
mod node;
mod power;
mod rng;
mod workload;

use std::path::PathBuf;
use std::process::Command;

use lineage::{Failure, Mode, Settings, Summary, run};
use power::{Cut, Shim};

/// Writers a round runs.
const WORKERS: usize = 4;

/// The keys each writer owns: few, so that each is written again and again.
const KEYS: usize = 24;

/// The server binary: the one cargo built for this test run, or the one in
/// `CRASH_SERVER`.
fn server() -> PathBuf {
    std::env::var_os("CRASH_SERVER").map_or_else(
        || PathBuf::from(env!("CARGO_BIN_EXE_hashtally-server")),
        PathBuf::from,
    )
}

/// A number from the environment.
fn number(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |v| {
        v.parse()
            .unwrap_or_else(|_| panic!("{name} is a number, not {v:?}"))
    })
}

/// Where the stores of a run are made: under `CRASH_DIR` if it is set (a
/// disk, not a RAM disk, if syncs are to cost something), else under cargo's
/// scratch directory for tests.
fn directory(name: &str) -> PathBuf {
    let base = std::env::var_os("CRASH_DIR")
        .map_or_else(|| PathBuf::from(env!("CARGO_TARGET_TMPDIR")), PathBuf::from);
    let dir = base.join(format!("crash-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a directory for the stores");
    dir
}

/// The settings of a run of `rounds` rounds in `mode`. Power cuts need the
/// shim, and so do the loops (a kill round without it has no crash points);
/// only the smoke test of kills goes without if there is no compiler.
fn settings(
    name: &str,
    mode: Mode,
    rounds: u64,
    binary: PathBuf,
    cut: Option<Cut>,
    shim_optional: bool,
) -> Settings {
    let dir = directory(name);
    let shim = match Shim::build(&dir) {
        Ok(shim) => Some(shim),
        Err(e) if shim_optional && mode == Mode::Kill => {
            eprintln!("no shim, so no crash points: {e}");
            None
        }
        Err(e) => panic!("the crash loops need the shim: {e}"),
    };
    Settings {
        binary,
        shim,
        mode,
        seed: number("CRASH_SEED", 0x00C0_FFEE),
        rounds,
        rounds_per_store: number("CRASH_ROUNDS_PER_STORE", 50),
        dir,
        workers: WORKERS,
        keys: KEYS,
        cut,
        progress: number("CRASH_PROGRESS", 0),
    }
}

/// Run, print what happened, and panic with the failure if there was one.
fn pass(label: &str, settings: &Settings) -> Summary {
    println!(
        "{label}: seed {}, {} rounds",
        settings.seed, settings.rounds
    );
    match run(settings) {
        Ok(summary) => {
            report(label, &summary);
            let _ = std::fs::remove_dir_all(&settings.dir);
            summary
        }
        Err(Failure { message, .. }) => panic!("{label} failed: {message}"),
    }
}

/// What a run covered, in a line.
fn report(label: &str, s: &Summary) {
    println!(
        "{label}: {} rounds over {} stores in {:.0} s. Operations: {} answered, {} sent and cut off, {} of those kept by the node. \
         Ended by: timer {}, crash point {}, while starting {}; {} with a file half written. \
         Starts: {} from a checkpoint, {} replaying a log ({} operations). {} checkpoints finished. \
         Power cuts: {} syncs seen, {} files cut, {} removed, {} bytes lost.",
        s.rounds,
        s.stores,
        s.elapsed.as_secs_f64(),
        s.acked,
        s.unanswered,
        s.kept,
        s.by_timer,
        s.by_crash_point,
        s.by_startup,
        s.mid_write,
        s.from_checkpoint,
        s.replays,
        s.replayed,
        s.checkpoints,
        s.syncs,
        s.files_cut,
        s.files_removed,
        s.bytes_lost,
    );
}

/// What a loop must have covered for its pass to mean something: writes were
/// answered, checkpoints were made and the nodes started from them and from a
/// log after them, some kills were the shim's, some cut off an operation that
/// the node kept, and some fell with a file half written.
fn assert_covered(s: &Summary) {
    assert!(
        s.acked > 0,
        "no write was answered: the writers did not run"
    );
    assert!(s.checkpoints > 0, "no checkpoint finished");
    assert!(s.from_checkpoint > 0, "no start opened a checkpoint");
    assert!(s.replays > 0, "no start replayed a log");
    assert!(s.by_crash_point > 0, "the shim killed no node");
    assert!(s.kept > 0, "no cut-off write was kept: the kills fall late");
    assert!(s.mid_write > 0, "no kill left a file half written");
}

/// A few kills, as part of every `cargo test`: the harness, the model and
/// the server's recovery hold together.
#[test]
fn kill_smoke() {
    let s = settings("kill-smoke", Mode::Kill, 8, server(), None, true);
    let summary = pass("kill smoke", &s);
    assert!(
        summary.acked > 0,
        "no write was answered: the writers did not run"
    );
}

/// A few power cuts, as part of every `cargo test`. Checks that the shim saw
/// syncs, since a shim that sees none turns every power cut into a kill.
#[test]
fn power_cut_smoke() {
    let s = settings("power-smoke", Mode::Power, 8, server(), None, false);
    let summary = pass("power cut smoke", &s);
    assert!(
        summary.acked > 0,
        "no write was answered: the writers did not run"
    );
    assert!(
        summary.syncs > 0,
        "the shim saw no sync: the power cut is a plain kill"
    );
}

/// 1,000 kills by default (`CRASH_KILL_ROUNDS`).
#[test]
#[ignore = "nightly: takes minutes"]
fn kill_loop() {
    let rounds = number("CRASH_KILL_ROUNDS", 1000);
    let s = settings("kill", Mode::Kill, rounds, server(), None, false);
    assert_covered(&pass("kill loop", &s));
}

/// 200 power cuts by default (`CRASH_POWER_ROUNDS`), each losing what a
/// round's draw of Drop, Torn and Zeros says.
#[test]
#[ignore = "nightly: takes minutes"]
fn power_cut_loop() {
    let rounds = number("CRASH_POWER_ROUNDS", 200);
    let s = settings("power", Mode::Power, rounds, server(), None, false);
    let summary = pass("power cut loop", &s);
    assert_covered(&summary);
    assert!(
        summary.syncs > 0,
        "the shim saw no sync: the power cut is a plain kill"
    );
    assert!(
        summary.bytes_lost > 0,
        "no power cut took a byte: the shim does nothing"
    );
}

/// The server built with `mutant-ack-before-sync`: the one in
/// `CRASH_MUTANT_SERVER`, or built here into a target directory of its own,
/// which is kept for the next run.
fn mutant() -> PathBuf {
    if let Some(path) = std::env::var_os("CRASH_MUTANT_SERVER") {
        return PathBuf::from(path);
    }
    let target = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("mutant-target");
    let status = Command::new(std::env::var("CARGO").unwrap_or_else(|_| "cargo".into()))
        .args([
            "build",
            "--release",
            "--locked",
            "--bin",
            "hashtally-server",
        ])
        .args(["--features", "mutant-ack-before-sync", "--target-dir"])
        .arg(&target)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .status()
        .expect("cargo runs");
    assert!(status.success(), "the mutant did not build");
    target.join("release/hashtally-server")
}

/// A log that answers before its sync must fail the power cuts, and cannot
/// fail the kills: both are asserted. The failure must be one of the node
/// (a write lost, a state no kill explains, a node that will not start), not
/// the harness's own.
#[test]
#[ignore = "nightly: builds the server a second time"]
fn mutant_fails_power_cuts_and_not_kills() {
    let binary = mutant();
    let kills = settings("mutant-kill", Mode::Kill, 20, binary.clone(), None, false);
    pass("mutant, kills only (must pass)", &kills);

    let rounds = number("CRASH_MUTANT_ROUNDS", 100);
    let power = settings(
        "mutant-power",
        Mode::Power,
        rounds,
        binary,
        Some(Cut::Drop),
        false,
    );
    match run(&power) {
        Ok(summary) => {
            report("mutant, power cuts", &summary);
            panic!("the mutant survived {rounds} power cuts");
        }
        Err(Failure {
            round,
            finding,
            message,
        }) => {
            let head: String = message.chars().take(900).collect();
            assert!(finding, "the harness failed, not the mutant: {message}");
            println!("mutant, power cuts: failed as it must, in round {round}: {head}");
            let _ = std::fs::remove_dir_all(&power.dir);
        }
    }
}
