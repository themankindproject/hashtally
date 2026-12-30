//! Network faults and history checking (specification, "Phases and gates":
//! the standing test of phase 2).
//!
//! Three `hashtally-server` processes in containers on a bridge network of
//! their own, a driver on the host, and a checker. The driver writes and
//! searches through every node while the network between the nodes is made to
//! misbehave (netem delays, losses, duplicates and reorderings; iptables cuts
//! that isolate the leader, a follower, a pair, or one direction; kill -9 and
//! pauses; a node replaced by a seeded learner), and writes down every request
//! and what came back. The history is then given to a checker (`checker/`, Go,
//! on Porcupine) that says whether a correct service could have produced it.
//! See the README's "Network faults" for the model and the faults, and
//! `workload.rs`, `schedule.rs`, `membership.rs` and `failover.rs` (the standing
//! test of phase 4) for the parts.
//!
//! ```text
//! cargo test --release --test faults -- --ignored --nocapture smoke      # about 2 minutes
//! cargo test --release --test faults -- --ignored --nocapture full       # FAULTS_SECONDS (600)
//! cargo test --release --test faults -- --ignored --nocapture mutant     # every mutant must be caught
//! cargo test --release --test faults -- --ignored --nocapture failover_rounds    # FAILOVER_ROUNDS (1000)
//! cargo test --release --test faults -- --ignored --nocapture rolling_upgrade rollback  # upgrades
//! ```
//!
//! Needs Linux, `docker` (`NET_ADMIN` for the containers) and `go`.

#![cfg(target_os = "linux")]

#[path = "../group/certs.rs"]
mod certs;
#[allow(
    dead_code,
    reason = "the parts of the crash tests' helper this test does not use"
)]
#[path = "../crash/client.rs"]
mod client;
#[path = "../group/credentials.rs"]
mod credentials;
#[allow(
    dead_code,
    reason = "the parts of the crash tests' helper this test does not use"
)]
#[path = "../crash/rng.rs"]
mod rng;

mod alerts;
mod cluster;
mod failover;
mod history;
mod membership;
#[allow(
    dead_code,
    reason = "the parts of the crash tests' helper this test does not use"
)]
#[path = "../crash/power.rs"]
mod power;
mod schedule;
mod upgrade;
mod workload;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::Ordering::SeqCst;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use cluster::{Cluster, Plan, Power};
use failover::How;
use history::History;
use schedule::{Scenario, Script, Weather};
use workload::{Nodes, ReadPool, Shared};

/// A number from the environment.
fn number(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |v| {
        v.parse()
            .unwrap_or_else(|_| panic!("{name} is a number, not {v:?}"))
    })
}

/// What one run is.
#[derive(Clone, Debug)]
pub struct Settings {
    pub name: String,
    pub seed: u64,
    pub script: Script,
    /// How long the faults go on (a smoke run ends with its script).
    pub seconds: u64,
    pub writers: usize,
    pub readers: usize,
    /// Versions a key is written at before its slot gets another key.
    pub vmax: u64,
    /// Replace a node during the run.
    pub replace: bool,
    pub binary: PathBuf,
    /// The server of the release before, for a run that upgrades from it.
    pub previous: Option<PathBuf>,
    /// More flags for every node of this run, before `FAULTS_NODE_FLAGS`.
    pub flags: Vec<String>,
    pub dir: PathBuf,
    /// How long the others may take to elect a leader after the old one is cut off.
    pub takeover_limit: Duration,
    /// Nodes that can lose their power, and their disks.
    pub power: Option<Power>,
}

fn base_dir() -> PathBuf {
    std::env::var_os("FAULTS_DIR")
        .map_or_else(|| PathBuf::from(env!("CARGO_TARGET_TMPDIR")), PathBuf::from)
}

fn server() -> PathBuf {
    std::env::var_os("FAULTS_SERVER").map_or_else(
        || PathBuf::from(env!("CARGO_BIN_EXE_hashtally-server")),
        PathBuf::from,
    )
}

fn settings(name: &str, script: Script, seconds: u64, replace: bool, binary: PathBuf) -> Settings {
    Settings {
        name: name.to_owned(),
        seed: number("FAULTS_SEED", 0x00FA_0175),
        script,
        seconds,
        writers: number("FAULTS_WRITERS", 6) as usize,
        readers: number("FAULTS_READERS", 5) as usize,
        vmax: number("FAULTS_VMAX", 100),
        replace,
        binary,
        previous: None,
        flags: Vec::new(),
        dir: base_dir().join(format!("faults-{name}-{}", std::process::id())),
        takeover_limit: Duration::from_secs(number("FAULTS_TAKEOVER_S", 25)),
        power: None,
    }
}

/// What a run found.
#[derive(Debug)]
pub struct Outcome {
    pub report: Value,
    pub anomalies: usize,
    pub coverage: Vec<String>,
    pub summary: String,
    pub history: PathBuf,
    /// The leaders lost in failover rounds.
    pub lost: Vec<failover::Lost>,
    /// How much slower than it should be the machine was (`Scenario::slow`).
    pub slow: f64,
}

impl Outcome {
    fn kinds(&self) -> Vec<String> {
        self.report["by_kind"]
            .as_object()
            .map(|m| m.keys().cloned().collect())
            .unwrap_or_default()
    }
}

/// The checker's binary: `FAULTS_CHECKER`, or built from `checker/` into the run's
/// directory.
fn checker(dir: &Path) -> Result<PathBuf, String> {
    if let Some(path) = std::env::var_os("FAULTS_CHECKER") {
        return Ok(PathBuf::from(path));
    }
    let out = dir.join("checker");
    let status = Command::new("go")
        .args(["build", "-o"])
        .arg(&out)
        .arg(".")
        .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/faults/checker"))
        .status()
        .map_err(|e| format!("running go: {e}"))?;
    if status.success() {
        Ok(out)
    } else {
        Err("the checker did not build".into())
    }
}

/// Run the checker over a history: its report.
fn check(dir: &Path, history: &Path) -> Result<Value, String> {
    let binary = checker(dir)?;
    let output = Command::new(&binary)
        .arg("-history")
        .arg(history)
        .arg("-viz")
        .arg(dir.join("viz"))
        .arg("-json")
        .arg("-timeout")
        .arg("3m")
        .output()
        .map_err(|e| format!("running the checker: {e}"))?;
    match output.status.code() {
        Some(0 | 1) => serde_json::from_slice(&output.stdout)
            .map_err(|e| format!("the checker's report is not JSON: {e}")),
        _ => Err(format!(
            "the checker failed: {}",
            String::from_utf8_lossy(&output.stderr)
        )),
    }
}

/// Wait for every node to apply what the others have, for good: the same leader
/// and the same positions on two looks a second apart. The position.
fn quiesce(scenario: &Scenario<'_>) -> Result<u64, String> {
    // Nodes whose disks lied may have come to differ for good, and one that finds
    // that out stops: they are not waited for as long.
    let limit = Duration::from_secs(if scenario.cluster.disk_lies() {
        30
    } else {
        180
    });
    let snapshot = |c: &Cluster| -> Option<(u64, u64)> {
        let ids = scenario.members.clone();
        let views = c.views(&ids);
        if views.len() != ids.len() {
            return None;
        }
        let leader = views[0].leader?;
        if views.iter().any(|v| v.leader != Some(leader)) {
            return None;
        }
        let applied = views[0].applied;
        let committed = views[0].committed;
        views
            .iter()
            .all(|v| v.applied == applied && v.committed == committed)
            .then_some((applied, committed))
    };
    let started = Instant::now();
    loop {
        let first = scenario
            .cluster
            .wait(limit.saturating_sub(started.elapsed()), snapshot);
        let Some(first) = first else {
            return Err(format!("the nodes did not come to rest within {limit:?}"));
        };
        thread::sleep(Duration::from_millis(1200));
        if snapshot(scenario.cluster) == Some(first) {
            return Ok(first.0);
        }
        if started.elapsed() > limit {
            return Err(format!("the nodes did not stay at rest within {limit:?}"));
        }
    }
}

/// Once the group is at rest, every node says what it has of every key: by search
/// and by lookup, with the position the group is at, and its digests.
fn final_state(scenario: &Scenario<'_>, shared: &Shared, lsn: u64) -> Result<(), String> {
    let keys = shared.next_key.load(SeqCst);
    let all: Vec<u32> = (0..keys).collect();
    for &node in &scenario.members {
        let addr = (node, scenario.cluster.client_addr(node));
        let mut pool = ReadPool::default();
        for chunk in all.chunks(40) {
            let inv = shared.history.now();
            if workload::search(shared, &mut pool, 9000, addr, "final", chunk, lsn, inv).is_none() {
                return Err(format!("a final search on node {node} was not answered"));
            }
        }
        for &key in &all {
            let inv = shared.history.now();
            if workload::lookup(shared, &mut pool, 9000, addr, "final", key, Some(lsn), inv)
                .is_none()
            {
                return Err(format!(
                    "a final lookup of key {key} on node {node} was not answered"
                ));
            }
        }
        let lines = digests(scenario.cluster, node)?;
        shared
            .history
            .push(&json!({"e": "digest", "node": node, "lsn": lsn, "lines": lines}));
    }
    Ok(())
}

/// The digests of a node as the history has them.
fn digests(cluster: &Cluster, node: u64) -> Result<Vec<Value>, String> {
    for _ in 0..30 {
        if let Some(answer) = cluster.request(
            node,
            "GET",
            "/v1/admin/digests",
            &[],
            Duration::from_secs(60),
        ) && answer.status == 200
        {
            let mut lines = Vec::new();
            for line in String::from_utf8_lossy(&answer.body).lines() {
                let v: Value =
                    serde_json::from_str(line).map_err(|e| format!("a digest line: {e}"))?;
                let key = workload::key_of(v["key"].as_str().unwrap_or(""))
                    .ok_or("a digest of a key that is not ours")?;
                lines.push(json!({
                    "key": key, "version": v["version"], "rows": v["rows"], "checksum": v["checksum"],
                }));
            }
            return Ok(lines);
        }
        thread::sleep(Duration::from_secs(1));
    }
    Err(format!("node {node} did not give its digests"))
}

#[allow(
    clippy::too_many_lines,
    reason = "a run is its steps in order, each reported as it ends"
)]
/// Make the cluster, run the workload and the faults, let the group rest, ask
/// every node what it has, and check the history.
pub fn run(s: &Settings) -> Result<Outcome, String> {
    let _ = std::fs::remove_dir_all(&s.dir);
    std::fs::create_dir_all(&s.dir).map_err(|e| e.to_string())?;
    eprintln!("{}: seed {}, directory {}", s.name, s.seed, s.dir.display());
    let started = Instant::now();
    let plan = Plan {
        binary: s.binary.clone(),
        previous: s.previous.clone(),
        dir: s.dir.clone(),
        run: format!("{}-{}", std::process::id(), s.name),
        // `FAULTS_NODE_FLAGS`: more options for every node, as one string (the
        // timers of an earlier build, to measure it as this one is).
        flags: s
            .flags
            .iter()
            .cloned()
            .chain(
                std::env::var("FAULTS_NODE_FLAGS")
                    .map(|v| v.split_whitespace().map(str::to_owned).collect::<Vec<_>>())
                    .unwrap_or_default(),
            )
            .collect(),
        memory: "512m".into(),
        power: s.power.clone(),
        mounts: Vec::new(),
        volume_size: None,
    };
    let members = [1u64, 2, 3];
    let cluster = Cluster::create(plan, &members)?;
    let history_path = s.dir.join("history.jsonl");
    let history = History::create(
        &history_path,
        &history::meta(s.seed, workload::HASH_BASE, s.vmax, &members, &s.name),
    )
    .map_err(|e| e.to_string())?;
    let shared = Shared::new(history, Nodes::default(), s.vmax, 4);

    let forming = Instant::now();
    for (i, &id) in members.iter().enumerate() {
        shared.history.node(id, "start");
        cluster.add_node(id, i == 0, false)?;
    }
    let mut scenario = Scenario {
        // An upgrade is told by what the nodes do to each other's files and
        // hellos, not by the weather between them.
        weather: if matches!(s.script, Script::Upgrade | Script::Rollback) {
            Weather::Clear
        } else {
            Weather::from_number(number("FAULTS_NETEM", 1))
        },
        cluster: &cluster,
        shared: &shared,
        members: members.to_vec(),
        rng: rng::Rng::stream(s.seed, 1),
        takeover_limit: s.takeover_limit,
        slow: 1.0,
        done: schedule::Done::default(),
    };
    // A group forms in a few seconds; what is allowed here is for a machine
    // that is made to wait for everything, and its time is the measure of
    // how long the rest of what depends on the clock is given.
    let formed = cluster.wait(Duration::from_secs(300), |c| {
        let views = c.views(&members);
        let leader = views.iter().find(|v| v.state == "leader")?;
        (views.len() == 3
            && views
                .iter()
                .all(|v| v.leader == Some(leader.id) && v.voters == members))
        .then_some(())
    });
    if formed.is_none() {
        return Err(failed(
            "the three nodes did not form a group in 300 s",
            &cluster,
            &members,
            &s.dir,
        ));
    }
    let formation = forming.elapsed().as_secs_f64();
    scenario.slow = (formation / 10.0).clamp(1.0, 12.0);
    eprintln!(
        "the group is formed after {formation:.1} s of the run's {:.1}{}",
        started.elapsed().as_secs_f64(),
        if scenario.slow > 1.5 {
            format!(
                "; the machine is slow: times of waits are {:.1} times as long",
                scenario.slow
            )
        } else {
            String::new()
        }
    );
    shared.nodes.set(
        members
            .iter()
            .map(|&id| (id, cluster.client_addr(id)))
            .collect(),
    );

    let pace_w = (
        number("FAULTS_WRITE_PACE_MIN_MS", 15),
        number("FAULTS_WRITE_PACE_MAX_MS", 60),
    );
    let pace_r = (
        number("FAULTS_READ_PACE_MIN_MS", 10),
        number("FAULTS_READ_PACE_MAX_MS", 40),
    );
    let result: Result<u64, String> = thread::scope(|scope| {
        let mut threads = Vec::new();
        for th in 0..s.writers as u64 {
            let (shared, seed) = (&shared, s.seed);
            threads.push(scope.spawn(move || {
                workload::writer(
                    shared,
                    th,
                    seed,
                    6,
                    pace_w,
                    Duration::from_secs(5),
                    Duration::from_secs(40),
                );
            }));
        }
        for th in 0..s.readers as u64 {
            let (shared, seed) = (&shared, s.seed);
            threads.push(scope.spawn(move || workload::reader(shared, 100 + th, seed, pace_r)));
        }
        let progress = scope.spawn(|| {
            let mut last = Instant::now();
            while !shared.stopping() {
                thread::sleep(Duration::from_millis(500));
                if last.elapsed() >= Duration::from_secs(15) {
                    last = Instant::now();
                    let c = &shared.counters;
                    eprintln!(
                        "[{:7.1}s] writes {} (answered {}, never {} requests), reads {} (answered {})",
                        shared.history.now() as f64 / 1e9,
                        c.writes.load(SeqCst),
                        c.answered.load(SeqCst),
                        c.indeterminate.load(SeqCst),
                        c.reads.load(SeqCst),
                        c.reads_answered.load(SeqCst),
                    );
                }
            }
        });
        // Some plain operation before anything is done to the group.
        thread::sleep(Duration::from_secs(4));
        scenario.run(s.script, s.seconds, s.replace);
        // Everything back, and the group at rest, before the writers end: what
        // they have in hand is then answered, and what is not is not.
        scenario.restore();
        scenario
            .cluster
            .clear_netem()
            .unwrap_or_else(|e| shared.history.problem(&format!("netem: {e}")));
        let limit = scenario.patience(Duration::from_secs(120));
        if !scenario.settle(limit) {
            shared.history.problem(&format!(
                "the group had not settled after the last fault: nothing moved for {:.0} s",
                limit.as_secs_f64()
            ));
        }
        thread::sleep(Duration::from_secs(3));
        shared.stop.store(true, SeqCst);
        for t in threads {
            let _ = t.join();
        }
        let _ = progress.join();
        eprintln!(
            "workload ended after {:.1} s; waiting for the group to rest",
            started.elapsed().as_secs_f64()
        );
        quiesce(&scenario)
    });
    let rest = result.and_then(|lsn| final_state(&scenario, &shared, lsn).map(|()| lsn));
    if let Err(e) = &rest {
        shared.history.problem(e);
        // What a lying disk has cost is in what the clients were told, and the
        // checker looks at that with the group at rest or not.
        if !cluster.disk_lies() {
            shared.history.flush();
            return Err(failed(e, &cluster, &scenario.members, &s.dir));
        }
    }
    let lsn = rest.unwrap_or_default();
    shared.history.flush();
    let c = &shared.counters;
    eprintln!(
        "run over after {:.1} s at log position {lsn}: {} writes ({} answered, {} requests that were not, {} given up on), {} reads ({} answered), {} keys; faults {:?}, takeovers {:?}, {} nodes replaced",
        started.elapsed().as_secs_f64(),
        c.writes.load(SeqCst),
        c.answered.load(SeqCst),
        c.indeterminate.load(SeqCst),
        c.abandoned.load(SeqCst),
        c.reads.load(SeqCst),
        c.reads_answered.load(SeqCst),
        shared.next_key.load(SeqCst),
        scenario.done.by_fault,
        scenario.done.takeovers_ms,
        scenario.done.replaced,
    );
    if matches!(s.script, Script::Upgrade | Script::Rollback) {
        for line in upgrade::stalls(&history_path) {
            eprintln!("{line}");
        }
    }
    // What the nodes logged, for whoever reads a failure.
    for &id in &scenario.members {
        let _ = std::fs::write(s.dir.join(format!("node{id}.log")), cluster.logs(id));
    }
    let done = std::mem::take(&mut scenario.done);
    let slow = scenario.slow;
    drop(scenario);
    cluster.cleanup(false);

    let report = check(&s.dir, &history_path)?;
    let anomalies = report["anomalies"].as_array().map_or(0, Vec::len);
    let coverage = coverage(s, &report, &done);
    Ok(Outcome {
        summary: summary(&report, &done),
        report,
        anomalies,
        coverage,
        history: history_path,
        lost: done.lost,
        slow,
    })
}

/// A failure that keeps what the nodes said.
fn failed(message: &str, cluster: &Cluster, members: &[u64], dir: &Path) -> String {
    for &id in members {
        let _ = std::fs::write(dir.join(format!("node{id}.log")), cluster.logs(id));
    }
    format!("{message} (logs and history in {})", dir.display())
}

/// How much of an isolation of the leader must be left after the takeover
/// before the others are asked to have answered a write in it: the new leader
/// takes none until a quorum has answered it, and a writer that was refused
/// sends again after a pause.
const WRITE_WINDOW_S: f64 = 3.0;

/// How long a takeover took, in milliseconds, from the detail of the
/// isolation it was made in (`... node 1 took over in 7952 ms (term 70) ...`).
fn takeover_ms(detail: &str) -> Option<f64> {
    detail
        .split("took over in ")
        .nth(1)?
        .split(' ')
        .next()?
        .parse()
        .ok()
}

/// What the long isolations of the leader say of the others: the ones that
/// answered no write although the takeover left them `WRITE_WINDOW_S` or more
/// (a finding: the group was not serving), and a note for each where it left
/// less (the run says so and asks nothing: nothing was found, and nothing
/// could have been). A run with no takeover is failed by the history's own
/// problem for it, and is asked nothing more.
fn isolation_progress(isolations: &[Value]) -> (Vec<String>, Vec<String>) {
    let (mut gaps, mut notes) = (Vec::new(), Vec::new());
    for i in isolations {
        let seconds = i["seconds"].as_f64().unwrap_or(0.0);
        let detail = i["detail"].as_str().unwrap_or("");
        let answered = i["answered_elsewhere"].as_u64().unwrap_or(0);
        if seconds < 8.0 || !detail.starts_with("isolate leader") || answered > 0 {
            continue;
        }
        let Some(took) = takeover_ms(detail) else {
            continue;
        };
        let left = seconds - took / 1000.0;
        if left >= WRITE_WINDOW_S {
            gaps.push(format!(
                "the others answered no write in the {left:.1} s that were left of a {seconds:.0} s isolation of the leader after a takeover of {took:.0} ms: {i}"
            ));
        } else {
            notes.push(format!(
                "note: a takeover of {took:.0} ms left {left:.1} s of a {seconds:.0} s isolation of the leader, too little to ask the others for a write (they answered none)"
            ));
        }
    }
    (gaps, notes)
}

/// What a run covered; what it did not is listed. A run that found nothing
/// because it did nothing is not a pass.
#[allow(
    clippy::too_many_lines,
    reason = "a list of what a run must have done, one line to a thing"
)]
fn coverage(s: &Settings, report: &Value, done: &schedule::Done) -> Vec<String> {
    let stats = &report["stats"];
    let mut missing = Vec::new();
    let n = |v: &Value| v.as_u64().unwrap_or(0);
    let want = |name: &str, got: u64, at_least: u64, missing: &mut Vec<String>| {
        if got < at_least {
            missing.push(format!("{name}: {got}, at least {at_least} wanted"));
        }
    };
    want(
        "writes answered",
        n(&stats["writes_answered"]),
        100,
        &mut missing,
    );
    want(
        "strong reads answered",
        n(&stats["reads_answered"]["strong"]),
        50,
        &mut missing,
    );
    want(
        "session reads answered",
        n(&stats["reads_answered"]["session"]),
        10,
        &mut missing,
    );
    want(
        "lookups answered",
        n(&stats["reads_answered"]["get"]),
        10,
        &mut missing,
    );
    want(
        "final reads answered",
        n(&stats["reads_answered"]["final"]),
        1,
        &mut missing,
    );
    want(
        "keys with digests",
        n(&stats["digest_keys"]),
        1,
        &mut missing,
    );
    let (isolated, killed) = (&stats["faults"]["isolate"], &stats["faults"]["kill"]);
    match s.script {
        Script::Smoke | Script::Random => want("faults", n(isolated), 1, &mut missing),
        Script::Failover(rounds) | Script::Losses(_, rounds) => want(
            "leaders lost",
            n(isolated) + n(killed),
            u64::from(rounds),
            &mut missing,
        ),
        Script::Upgrade | Script::Rollback => {
            // What an upgrade does is its own: every node changed to the new
            // build (and back), leadership handed over, and, for the upgrade,
            // the finalize.
            let nodes = if s.script == Script::Upgrade {
                "upgrade"
            } else {
                "rollback"
            };
            // A node put back by replacing it with one of the release before
            // is a rollback of that node too.
            let replaced = if s.script == Script::Rollback {
                n(&stats["faults"]["replace"])
            } else {
                0
            };
            want(
                &format!("{nodes}s of a node"),
                n(&stats["faults"][nodes]) + replaced,
                3,
                &mut missing,
            );
            want(
                "hand-offs of leadership",
                n(&stats["faults"]["transfer"]),
                1,
                &mut missing,
            );
            if s.script == Script::Upgrade {
                want(
                    "finalizes",
                    n(&stats["faults"]["finalize"]),
                    1,
                    &mut missing,
                );
            }
            return missing;
        }
    }
    if s.script == Script::Smoke {
        for kind in [
            "isolate", "kill", "bridge", "pause", "oneway", "quiet", "transfer",
        ] {
            want(
                &format!("{kind} faults"),
                n(&stats["faults"][kind]),
                1,
                &mut missing,
            );
        }
    }
    want(
        "requests that were not answered",
        n(&stats["attempts_by"]["indeterminate"]),
        1,
        &mut missing,
    );
    if let Some(isolations) = stats["isolations"].as_array() {
        let (gaps, notes) = isolation_progress(isolations);
        missing.extend(gaps);
        for note in notes {
            eprintln!("{note}");
        }
    }
    if s.replace {
        want("nodes replaced", u64::from(done.replaced), 1, &mut missing);
    }
    missing
}

fn summary(report: &Value, done: &schedule::Done) -> String {
    let s = &report["stats"];
    format!(
        "{} writes ({} answered, {} retried, {} never answered) in {} requests {}; reads answered {}, failed {}; {} keys; faults {}; takeovers {:?}; porcupine {} keys, {} operations, {} ms; {} bytes lost to power cuts; {} anomalies {}",
        s["writes"],
        s["writes_answered"],
        s["writes_retried"],
        s["writes_never"],
        s["attempts"],
        s["attempts_by"],
        s["reads_answered"],
        s["reads_failed"],
        s["keys"],
        s["faults"],
        done.takeovers_ms,
        s["partitions"],
        s["partition_ops"],
        s["linearize_ms"],
        done.bytes_lost,
        report["anomalies"].as_array().map_or(0, Vec::len),
        report["by_kind"],
    )
}

/// What a passing run must be: nothing found, and everything covered.
fn assert_clean(outcome: Result<Outcome, String>) {
    let outcome = outcome.unwrap_or_else(|e| panic!("the run failed: {e}"));
    println!("{}", outcome.summary);
    if outcome.anomalies > 0 {
        let shown: Vec<&Value> = outcome.report["anomalies"]
            .as_array()
            .into_iter()
            .flatten()
            .take(10)
            .collect();
        panic!(
            "{} anomalies: {}\nhistory: {}",
            outcome.anomalies,
            serde_json::to_string_pretty(&shown).unwrap_or_default(),
            outcome.history.display()
        );
    }
    assert!(
        outcome.coverage.is_empty(),
        "the run did not cover what it is for: {:?}",
        outcome.coverage
    );
    if let Some(dir) = outcome.history.parent()
        && std::env::var_os("FAULTS_KEEP").is_none()
    {
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// Every fault once, in a fixed order, with the checks of a full run.
#[test]
#[ignore = "needs docker and go: about two minutes"]
fn smoke() {
    let s = settings("smoke", Script::Smoke, 0, false, server());
    assert_clean(run(&s));
}

/// Faults drawn from the seed for `FAULTS_SECONDS` (600), a node replaced in the
/// middle (`FAULTS_REPLACE=0` to leave it out).
#[test]
#[ignore = "nightly: takes minutes"]
fn full() {
    let seconds = number("FAULTS_SECONDS", 600);
    let replace = number("FAULTS_REPLACE", 1) != 0;
    let s = settings("full", Script::Random, seconds, replace, server());
    assert_clean(run(&s));
}

/// The leader lost `FAILOVER_ROUNDS` (1,000) times under the clients' writes, in
/// groups of `FAILOVER_ROUNDS_PER_GROUP` (100), each with a history of its own to
/// check: another node leads within `FAILOVER_LIMIT_MS` (5,000) every time, and
/// no write that was answered is lost.
#[test]
#[ignore = "nightly: about six seconds a round"]
fn failover_rounds() {
    let rounds = number("FAILOVER_ROUNDS", 1_000) as u32;
    let each = number("FAILOVER_ROUNDS_PER_GROUP", 100).max(1) as u32;
    let limit = Duration::from_millis(number("FAILOVER_LIMIT_MS", 5_000));
    let seed = number("FAULTS_SEED", 0x00FA_0175);
    let only = std::env::var("FAILOVER_HOW").ok().map(|name| {
        How::named(&name)
            .unwrap_or_else(|| panic!("FAILOVER_HOW is no way to lose a leader: {name:?}"))
    });
    let (mut lost, mut late, mut group) = (Vec::new(), Vec::new(), 0);
    while group * each < rounds {
        let now = each.min(rounds - group * each);
        let mut s = settings(
            &format!("failover-{group}"),
            only.map_or(Script::Failover(now), |how| Script::Losses(how, now)),
            0,
            false,
            server(),
        );
        s.seed = seed + u64::from(group);
        s.power = Some(Power::default());
        let outcome = run(&s).unwrap_or_else(|e| panic!("group {group} failed: {e}"));
        // A machine that is late with everything is late with an election.
        let limit = limit.mul_f64(outcome.slow);
        if outcome.slow > 1.0 {
            println!("a slow machine: a leader is given {limit:?}");
        }
        late.extend(
            failover::late(&outcome.lost, limit)
                .into_iter()
                .map(|l| format!("group {group}, seed {}: {l:?}", s.seed)),
        );
        lost.extend(outcome.lost.iter().cloned());
        assert_clean(Ok(outcome));
        println!(
            "after {} of {rounds} rounds:\n{}",
            lost.len(),
            failover::report(&lost)
        );
        group += 1;
    }
    assert!(
        late.is_empty(),
        "{} of {rounds} rounds had no new leader within {limit:?}:\n{}",
        late.len(),
        late.join("\n")
    );
}

/// A log that is answered before it is on the disk must be found out by the power
/// cuts of a whole group: here by a disk that says it has synced the log and has
/// not, which is the same to the group as a node that does not wait for it.
#[test]
#[ignore = "nightly: about a minute"]
fn a_disk_that_lies_about_the_log_is_caught() {
    let blackouts = |name: &str, lie: Option<&str>| {
        let mut s = settings(name, Script::Losses(How::Blackout, 5), 0, false, server());
        s.power = Some(Power {
            lie: lie.map(str::to_owned),
        });
        run(&s)
    };
    // The same cuts and a disk that does not lie: nothing is lost.
    assert_clean(blackouts("true-log", None));
    assert_caught(
        "a disk that lies about the log",
        // The segments, not the vote or the purge record beside them: a node
        // that finds one of those torn rightly does not start.
        blackouts("lie-log", Some(".wal")),
        &[
            "not-linearizable",
            "read-misses-write",
            "duplicate-lsn",
            "lsn-order",
        ],
    );
}

/// A node that answers a vote it never writes must be found out by the first power
/// cut: it would be free to vote again in the same term. Only the leader's power
/// is cut, since a group whose nodes have all forgotten elects nobody again.
#[test]
#[ignore = "nightly: builds the server a second time"]
fn mutant_that_forgets_its_vote_is_caught() {
    let binary = feature_binary("FAULTS_MUTANT_VOTE_SERVER", "mutant-forget-vote");
    let mut s = settings(
        "mutant-vote",
        Script::Losses(How::PowerCut, 3),
        0,
        false,
        binary,
    );
    s.power = Some(Power::default());
    assert_caught("mutant-forget-vote", run(&s), &["forgotten-vote"]);
}

/// A server built with a feature: the one in `env`, or built here into a target
/// directory of its own, which is kept for the next run.
fn feature_binary(env: &str, feature: &str) -> PathBuf {
    if let Some(path) = std::env::var_os(env) {
        return PathBuf::from(path);
    }
    let target = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("feature-{feature}"));
    let status = Command::new(std::env::var("CARGO").unwrap_or_else(|_| "cargo".into()))
        .args([
            "build",
            "--release",
            "--locked",
            "--bin",
            "hashtally-server",
        ])
        .args(["--features", feature, "--target-dir"])
        .arg(&target)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .status()
        .expect("cargo runs");
    assert!(status.success(), "the server with {feature} did not build");
    target.join("release/hashtally-server")
}

/// The commit of the release before this one, which a rolling upgrade starts
/// from: the last of `main` before release numbers, the merge of the failover
/// rounds. Release 1 is the tree of this commit (nothing was deployed before it),
/// and the tree that follows is release 2. The whole hash, so that a checkout
/// that has not got it can fetch it. When a release is tagged, name its tag
/// here instead; `FAULTS_PREVIOUS_REV` names any other (a release built by hand
/// is `FAULTS_PREVIOUS_SERVER`).
const PREVIOUS_RELEASE: &str = "a5c7b2cce67e14154f862efd2df73d0f56383cdc";

/// The server of the release before: `FAULTS_PREVIOUS_SERVER`, or the commit
/// `PREVIOUS_RELEASE` (or `FAULTS_PREVIOUS_REV`), taken out of the repository
/// (fetched first, alone, if a shallow checkout lacks it) and built here into a
/// target directory of its own, which is kept for the next run.
fn previous_server() -> PathBuf {
    if let Some(path) = std::env::var_os("FAULTS_PREVIOUS_SERVER") {
        return PathBuf::from(path);
    }
    let rev = std::env::var("FAULTS_PREVIOUS_REV").unwrap_or_else(|_| PREVIOUS_RELEASE.into());
    let base = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("previous-{rev}"));
    let source = base.join("source");
    if !source.join("server/Cargo.toml").exists() {
        let _ = std::fs::remove_dir_all(&source);
        std::fs::create_dir_all(&source).expect("a directory");
        let status = Command::new("sh")
            .args([
                "-c",
                // The repository's root, where the library is: `server` is a directory of it.
                "git -C \"$1/..\" cat-file -e \"$2^{commit}\" 2>/dev/null \
                    || git -C \"$1/..\" fetch --quiet --depth=1 origin \"$2\"; \
                    git -C \"$1/..\" archive \"$2\" | tar -x -C \"$3\"",
                "sh",
                env!("CARGO_MANIFEST_DIR"),
                &rev,
            ])
            .arg(&source)
            .status()
            .expect("sh runs");
        assert!(
            status.success(),
            "the commit {rev} could not be taken out of the repository"
        );
    }
    let target = base.join("target");
    let status = Command::new(std::env::var("CARGO").unwrap_or_else(|_| "cargo".into()))
        .args([
            "build",
            "--release",
            "--locked",
            "--bin",
            "hashtally-server",
        ])
        .arg("--target-dir")
        .arg(&target)
        .current_dir(source.join("server"))
        .status()
        .expect("cargo runs");
    assert!(status.success(), "the release before ({rev}) did not build");
    target.join("release/hashtally-server")
}

/// What a run of an upgrade is: the release before first, this release built
/// with the stand-in for a second format, and a log that makes a new segment
/// every 256 KiB, so that what is written after the finalize is soon in one.
fn upgrade_settings(name: &str, script: Script) -> Settings {
    let next = feature_binary("FAULTS_NEXT_SERVER", "next-formats");
    let mut s = settings(name, script, 0, false, next);
    s.previous = Some(previous_server());
    s.flags = vec!["--wal-segment-bytes".into(), "262144".into()];
    s
}

/// The kinds of finding that are the service's, not the driver's.
const SERVICE: &[&str] = &[
    "not-linearizable",
    "stale-read",
    "read-misses-write",
    "duplicate-lsn",
    "lsn-order",
    "ack-while-isolated",
    "replica-divergence",
    "version-backwards",
    "phantom-value",
    "content-mismatch",
    "leader-order",
    "forgotten-vote",
    "format-before-finalize",
    "level-wrong",
    "upgrade-rule",
    "rollback-refused",
];

/// A mutant must be found out, by something about the service.
fn assert_caught(name: &str, outcome: Result<Outcome, String>, expect: &[&str]) {
    let outcome =
        outcome.unwrap_or_else(|e| panic!("the run of {name} failed, not the mutant: {e}"));
    println!("{name}: {}", outcome.summary);
    let kinds = outcome.kinds();
    assert!(
        kinds.iter().any(|k| SERVICE.contains(&k.as_str())),
        "{name} was not caught: {kinds:?}"
    );
    assert!(
        kinds.iter().any(|k| expect.contains(&k.as_str())),
        "{name} was caught by {kinds:?}, not by any of {expect:?}"
    );
    println!("{name}: caught, as {kinds:?}");
    if let Some(dir) = outcome.history.parent()
        && std::env::var_os("FAULTS_KEEP").is_none()
    {
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// A rolling upgrade from the release before, under load: the followers, then
/// leadership handed over and the old leader; a finalize that is refused while
/// a node is on the release before and made when none is; the new formats
/// written after it, and the release before refused by the files of a finalized
/// node. The history is checked as any other.
#[test]
#[ignore = "needs docker and go, and builds two servers: about four minutes"]
fn rolling_upgrade_and_finalize() {
    assert_clean(run(&upgrade_settings("upgrade", Script::Upgrade)));
}

/// An upgrade of every node and a rollback of every node to the release before,
/// with no finalize between: the release before reads what this release wrote.
#[test]
#[ignore = "needs docker and go, and builds two servers: about four minutes"]
fn rollback_before_finalize() {
    assert_clean(run(&upgrade_settings("rollback", Script::Rollback)));
}

/// A node that writes the formats of the new release before the group is
/// finalized must be found out: the release before cannot read what it writes,
/// and the rollback that an upgrade promises until the finalize is not one.
#[test]
#[ignore = "nightly: builds the server a second time, and about two minutes"]
fn mutant_that_writes_the_new_formats_early_is_caught() {
    let next = feature_binary("FAULTS_MUTANT_FORMAT_SERVER", "mutant-early-format");
    let mut s = settings("mutant-format", Script::Rollback, 0, false, next);
    s.previous = Some(previous_server());
    s.flags = vec!["--wal-segment-bytes".into(), "262144".into()];
    assert_caught("mutant-early-format", run(&s), &["format-before-finalize"]);
}

/// A leader that answers a write that has not been committed (after 100 ms it
/// stops waiting for the followers) must be found out: the isolated leader
/// answers writes it then loses.
#[test]
#[ignore = "nightly: builds the server a second time"]
fn mutant_that_acks_before_replication_is_caught() {
    let binary = feature_binary("FAULTS_MUTANT_ACK_SERVER", "mutant-ack-before-replication");
    let s = settings("mutant-ack", Script::Smoke, 0, false, binary);
    assert_caught(
        "mutant-ack-before-replication",
        run(&s),
        &[
            "ack-while-isolated",
            "not-linearizable",
            "read-misses-write",
            "duplicate-lsn",
            "lsn-order",
        ],
    );
}

/// A node that serves a search without waiting for `x-min-lsn` must be found out
/// by the reads that follow a write on a node that has not applied it.
#[test]
#[ignore = "nightly: builds the server a second time"]
fn mutant_that_ignores_min_lsn_is_caught() {
    let binary = feature_binary("FAULTS_MUTANT_MINLSN_SERVER", "mutant-ignore-min-lsn");
    let s = settings("mutant-minlsn", Script::Smoke, 0, false, binary);
    assert_caught(
        "mutant-ignore-min-lsn",
        run(&s),
        &["stale-read", "not-linearizable", "read-misses-write"],
    );
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn isolation(seconds: f64, detail: &str, answered: u64) -> Value {
        json!({"node": 1, "detail": detail, "seconds": seconds, "answered_elsewhere": answered})
    }

    #[test]
    fn the_others_are_asked_for_a_write_only_when_the_takeover_left_time() {
        let said = |ms: u64| {
            format!(
                "isolate leader; node 2 took over in {ms} ms (term 70); the old leader says leader (term 68)"
            )
        };
        // The nightly that failed: 7,952 ms of 9 s, and no write answered by the
        // others in the second left: a note, not a finding.
        let (gaps, notes) = isolation_progress(&[isolation(9.0, &said(7_952), 0)]);
        assert!(gaps.is_empty(), "{gaps:?}");
        assert_eq!(notes.len(), 1);
        assert!(
            notes[0].contains("7952 ms") && notes[0].contains("1.0 s"),
            "{notes:?}"
        );
        // A takeover that left a good deal of the time, and no write: a finding.
        let (gaps, notes) = isolation_progress(&[isolation(9.0, &said(2_800), 0)]);
        assert_eq!(gaps.len(), 1, "{gaps:?}");
        assert!(notes.is_empty(), "{notes:?}");
        // Writes answered, a short isolation, an isolation of a follower and a
        // run with no takeover ask nothing.
        let (gaps, notes) = isolation_progress(&[
            isolation(9.0, &said(2_800), 5),
            isolation(6.0, &said(2_800), 0),
            isolation(10.0, "isolate follower; ", 0),
            isolation(10.0, "isolate leader; no takeover", 0),
        ]);
        assert!(gaps.is_empty() && notes.is_empty(), "{gaps:?} {notes:?}");
        assert_eq!(takeover_ms(&said(2_800)), Some(2_800.0));
        assert_eq!(takeover_ms("isolate leader; no takeover"), None);
    }
}
