//! The alerts of `observability/alerts.rules.yml`, fired for real.
//!
//! Three nodes in containers with an archive they share (a directory on a small
//! volume), a Prometheus in a container on the same network that scrapes them
//! over TLS with the metrics token and loads the shipped rules, and a driver on
//! the host that writes all the while and does to the group what goes wrong:
//! kills nodes, cuts a node off, makes a disk and the archive full, corrupts the
//! record of the last drill, takes a file from the archive, drains a node,
//! starves one of CPU, breaks the tokens file, rotates in a certificate that
//! ends soon. For each alert it asks Prometheus whether it fired (`ALERTS` over
//! the run), and before the first fault it asks that none did: a calm group
//! that is written to is quiet.
//!
//! **What is shortened.** The shipped windows are minutes, hours and days, and
//! the run is minutes. The rules Prometheus loads are the shipped file with the
//! numbers of its durations and thresholds replaced by smaller ones (`SHORTER`):
//! each replacement is of text that must be in the rule exactly once (or as many
//! times as it says), so that a rule that changes cannot be left out of date
//! unseen; the expressions are otherwise the shipped ones, and the file is
//! checked with `promtool` before it is loaded. Prometheus scrapes and evaluates
//! every second. The alerts that have no staging here are listed (`PROMTOOL_ONLY`)
//! with why; the unit tests in `alerts.test.yml` and `alerts.days.test.yml` are what
//! they rest on. The run fails if a rule is in neither list.
//!
//! ```text
//! cargo build --release --locked --bin hashtally-server
//! cargo test --release --test faults -- --ignored --nocapture staged_alerts   # about ten minutes
//! ```
//!
//! Needs Linux and `docker` with `NET_ADMIN`; the Prometheus image is pulled by its
//! digest (the one CI's promtool uses).

use std::collections::BTreeSet;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::SeqCst;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use hashtally_server::Role;
use serde_json::Value;

use crate::certs::Authority;
use crate::client::Client;
use crate::cluster::{Cluster, Plan, docker, docker_for};
use crate::credentials::{self, credentials};

/// The image CI runs promtool from, by its digest: Prometheus 3.16.0.
const PROMETHEUS: &str = "prom/prometheus:v3.16.0@sha256:e04987641b57704f408e31f6373ba4138ecf27cb4a165d24aabb6c38fddd0f06";

/// The rules' numbers, each replaced by a smaller one for the run: the rule, and
/// the text that stands for it as the shipped file has it, what it is replaced
/// with, and how many times it is there.
/// A replacement: the text, what it becomes, and how often it is in the rule.
type Edit = (&'static str, &'static str, usize);

const SHORTER: &[(&str, &[Edit])] = &[
    (
        "HashtallyNodeBehind",
        &[("> 30", "> 8", 1), ("for: 1m", "for: 3s", 1)],
    ),
    ("HashtallyRaftFailed", &[("for: 1m", "for: 3s", 1)]),
    ("HashtallyNodeDown", &[("for: 1m", "for: 3s", 1)]),
    ("HashtallyNoNodes", &[("for: 5m", "for: 3s", 1)]),
    ("HashtallyNotReady", &[("for: 10m", "for: 5s", 1)]),
    ("HashtallyDiskFilling", &[("for: 5m", "for: 3s", 1)]),
    ("HashtallyDiskFull", &[("for: 1m", "for: 3s", 1)]),
    ("HashtallySentryFailing", &[("[15m]", "[60s]", 1)]),
    (
        "HashtallySearchOverTarget",
        &[("[5m]", "[30s]", 3), ("for: 1m", "for: 3s", 1)],
    ),
    (
        "HashtallyArchiveLag",
        &[("> 60", "> 10", 1), ("for: 1m", "for: 3s", 1)],
    ),
    (
        "HashtallyLeaderWithoutQuorum",
        &[("> 10", "> 4", 1), ("for: 5s", "for: 2s", 1)],
    ),
    (
        "HashtallyNoArchivedCheckpoint",
        &[("> 1200", "> 20", 1), ("for: 10m", "for: 5s", 1)],
    ),
    ("HashtallyDrillFailed", &[("for: 1m", "for: 3s", 1)]),
    (
        "HashtallyDrillMissing",
        &[("8 * 86400", "120", 1), ("for: 10m", "for: 3s", 1)],
    ),
    (
        "HashtallyDrillRecordUnreadable",
        &[("> 1800", "> 15", 1), ("for: 10m", "for: 3s", 1)],
    ),
    ("HashtallyCollectorDangling", &[("for: 1m", "for: 3s", 1)]),
    ("HashtallyCollectorInactive", &[("for: 1h", "for: 8s", 1)]),
    ("HashtallyCredentialsReloadFailed", &[("[15m]", "[60s]", 1)]),
    (
        "HashtallyCredentialsStale",
        &[("100 * 86400", "240", 1), ("for: 1h", "for: 3s", 1)],
    ),
    (
        "HashtallyAuthDeniedClimbing",
        &[("[5m]", "[15s]", 1), ("for: 5m", "for: 5s", 1)],
    ),
    (
        "HashtallyCertificateExpiresSoon",
        &[("14 * 86400", "7200", 1), ("for: 10m", "for: 3s", 1)],
    ),
    (
        "HashtallyCertificateExpiresVerySoon",
        &[("3 * 86400", "1800", 1), ("for: 10m", "for: 3s", 1)],
    ),
];

/// The alerts that fire in this run, by the fault that makes them.
const STAGED: &[&str] = &[
    "HashtallyAuthDeniedClimbing",
    "HashtallySearchOverTarget",
    "HashtallyNodeBehind",
    "HashtallyLeaderWithoutQuorum",
    "HashtallyNoLeader",
    "HashtallyNodeDown",
    "HashtallyCollectorInactive",
    "HashtallyNotReady",
    "HashtallyArchiveLag",
    "HashtallyNoArchivedCheckpoint",
    "HashtallySentryFailing",
    "HashtallyDrillRecordUnreadable",
    "HashtallyDrillFailed",
    "HashtallyCollectorDangling",
    "HashtallyDrillMissing",
    "HashtallyDiskFilling",
    "HashtallyDiskFull",
    "HashtallyRaftFailed",
    "HashtallyNoNodes",
    "HashtallyCredentialsStale",
    "HashtallyCredentialsReloadFailed",
    "HashtallyCertificateExpiresSoon",
    "HashtallyCertificateExpiresVerySoon",
];

/// The alerts that cannot fire here, and why. Each is proved by a case in the
/// promtool tests that makes it fire and cases that keep it quiet.
const PROMTOOL_ONLY: &[(&str, &str)] = &[
    (
        "HashtallyWalSyncSlow",
        "the volumes are memory: a sync takes no time to slow, and there is no disk to throttle",
    ),
    (
        "HashtallyLogLinesLost",
        "docker reads the log without falling behind; a reader that does needs a log driver that blocks",
    ),
    (
        "HashtallyArchiveBlocked",
        "it takes an archive that holds another group's log, or a log that was purged past the archive's end",
    ),
    (
        "HashtallyArchiveClockSkewed",
        "S3 refuses a request for the clock: the directory archive has none to refuse",
    ),
    (
        "HashtallyCollectorStale",
        "a leader whose passes fail while its archive answers: none of the faults here does that",
    ),
    (
        "HashtallyReferenceIdsRunningOut",
        "the line is 4.28 billion reference ids",
    ),
    (
        "HashtallyReferenceIdsNearlyGone",
        "the line is 4.28 billion reference ids",
    ),
    (
        "HashtallyReferenceIdsMostlyGarbage",
        "it takes ten million references given and gone",
    ),
    (
        "HashtallyWritesRefusedForIds",
        "the line is 4.28 billion reference ids",
    ),
];

/// The metrics token of Prometheus' scrapes and the tokens of the drill, in files.
const METRICS_TOKEN: &str = "metrics-token";

fn since(start: Instant) -> String {
    format!("[{:>6.1} s]", start.elapsed().as_secs_f64())
}

/// A name of a reference by its number: the UUID of it.
fn uuid(n: u64) -> String {
    format!(
        "{:08x}-{:04x}-4{:03x}-8{:03x}-{:012x}",
        n as u32,
        0xa11e,
        n & 0xfff,
        (n >> 12) & 0xfff,
        n
    )
}

/// The rows of a reference: sixteen (hash, time) pairs.
fn rows(n: u64) -> Vec<u8> {
    (0..16u64)
        .flat_map(|i| {
            let hash = (n.wrapping_mul(2_654_435_761).wrapping_add(i * 40_503) % 1_000_000) as u32;
            let time = (i * 1000) as u32;
            hash.to_le_bytes().into_iter().chain(time.to_le_bytes())
        })
        .collect()
}

/// What the driver does while the faults are made.
struct Load {
    stop: AtomicBool,
    /// Writes wait while this is set.
    paused: AtomicBool,
}

impl Load {
    /// Writes of new references, a dozen a second, to every node in turn: the
    /// ones to a node that is down or cut off fail, and are not retried.
    fn write(&self, cluster: &Cluster, nodes: &[u64]) {
        let mut n = 0u64;
        while !self.stop.load(SeqCst) {
            if self.paused.load(SeqCst) {
                thread::sleep(Duration::from_millis(50));
                continue;
            }
            n += 1;
            let id = nodes[(n as usize) % nodes.len()];
            if let Ok(mut client) = Client::connect_within(
                cluster.client_addr(id),
                Duration::from_millis(1000),
                Duration::from_millis(3000),
            ) {
                let _ = client.send(
                    "PUT",
                    &format!("/v1/refs/{}", uuid(n)),
                    &[("x-version", "1".into())],
                    &rows(n),
                );
            }
            thread::sleep(Duration::from_millis(80));
        }
    }
}

/// Requests to a node until `until` says to stop: each with the headers it is
/// given, over a connection kept.
fn hammer(
    cluster: &Cluster,
    id: u64,
    path: &str,
    headers: &[(&str, String)],
    body: &[u8],
    until: &(impl Fn() -> bool + Sync),
) {
    let mut client = None;
    while !until() {
        if client.is_none() {
            client = Client::connect_within(
                cluster.client_addr(id),
                Duration::from_millis(1000),
                Duration::from_millis(5000),
            )
            .ok();
        }
        let Some(open) = client.as_mut() else {
            thread::sleep(Duration::from_millis(100));
            continue;
        };
        if open.send("POST", path, headers, body).is_err() {
            client = None;
        }
    }
}

/// Start a node that was killed, and check that it has its data: the volumes
/// are held for the run, and a node that came back empty would make the faults
/// that follow mean something else (a log that holds another history).
fn restarted(cluster: &Cluster, id: u64) -> Result<(), String> {
    cluster.restart(id)?;
    let kept = cluster.exec(
        id,
        "test -n \"$(ls /data/wal 2>/dev/null)\" && test -n \"$(ls /data/store 2>/dev/null)\" && echo kept",
    );
    match kept.as_deref() {
        Ok("kept") => Ok(()),
        other => Err(format!(
            "node {id} came back without its data: {other:?}; its volume was emptied"
        )),
    }
}

/// The node that says it leads, by the address Prometheus scrapes it at.
fn leader_of(cluster: &Cluster, prom: &Prometheus, members: &[u64]) -> Result<u64, String> {
    let said: Vec<String> = prom
        .query("hashtally_raft_leader == 1")
        .iter()
        .filter_map(|s| s["metric"]["instance"].as_str().map(str::to_owned))
        .collect();
    members
        .iter()
        .copied()
        .find(|&id| said.contains(&cluster.client_addr(id).to_string()))
        .ok_or_else(|| format!("no node says it leads: {said:?}"))
}

/// A Prometheus in a container.
struct Prometheus {
    name: String,
    ip: Ipv4Addr,
}

impl Prometheus {
    /// Start one that scrapes `targets` as the job `job` and loads `rules`.
    fn start(
        cluster: &Cluster,
        dir: &Path,
        job: &str,
        host: u8,
        targets: &[SocketAddr],
        rules: &str,
    ) -> Result<Self, String> {
        let config = dir.join(format!("prom-{job}"));
        std::fs::create_dir_all(&config).map_err(|e| e.to_string())?;
        std::fs::write(config.join("rules.yml"), rules).map_err(|e| e.to_string())?;
        let quoted: Vec<String> = targets.iter().map(|t| format!("'{t}'")).collect();
        std::fs::write(
            config.join("prometheus.yml"),
            format!(
                "global:\n  scrape_interval: 1s\n  scrape_timeout: 900ms\n  evaluation_interval: 1s\nrule_files:\n  - /etc/prom/rules.yml\nscrape_configs:\n  - job_name: {job}\n    scheme: https\n    metrics_path: /metrics\n    authorization:\n      type: Bearer\n      credentials_file: /certs/{METRICS_TOKEN}\n    tls_config:\n      ca_file: /certs/client-ca.pem\n      server_name: localhost\n    static_configs:\n      - targets: [{}]\n        labels:\n          group: staged\n",
                quoted.join(", ")
            ),
        )
        .map_err(|e| e.to_string())?;
        let checked = docker_for(
            &[
                "run",
                "--rm",
                "-v",
                &format!("{}:/etc/prom:ro", config.display()),
                "--entrypoint",
                "promtool",
                PROMETHEUS,
                "check",
                "rules",
                "/etc/prom/rules.yml",
            ],
            Duration::from_secs(300),
        )?;
        eprintln!("promtool: {}", checked.lines().last().unwrap_or(""));
        let name = format!("hf-{}-prom-{job}", cluster.plan.run);
        let ip = cluster.host(host);
        docker_for(
            &[
                "run",
                "-d",
                "--name",
                &name,
                "--network",
                cluster.network(),
                "--ip",
                &ip.to_string(),
                "--label",
                &cluster.label(),
                "-v",
                &format!("{}:/etc/prom:ro", config.display()),
                "-v",
                &format!("{}:/certs:ro", cluster.plan.dir.join("certs").display()),
                PROMETHEUS,
                "--config.file=/etc/prom/prometheus.yml",
                "--storage.tsdb.path=/tmp/tsdb",
                "--storage.tsdb.retention.time=2h",
                "--web.listen-address=0.0.0.0:9090",
            ],
            Duration::from_secs(300),
        )?;
        let this = Self { name, ip };
        let ready = Instant::now();
        while this.get("/-/ready").is_none() {
            if ready.elapsed() > Duration::from_secs(60) {
                return Err(format!(
                    "Prometheus is not ready: {}",
                    docker(&["logs", "--tail", "20", &this.name]).unwrap_or_default()
                ));
            }
            thread::sleep(Duration::from_millis(500));
        }
        Ok(this)
    }

    fn get(&self, path: &str) -> Option<String> {
        let output = Command::new("curl")
            .args([
                "-s",
                "--fail",
                "--max-time",
                "10",
                &format!("http://{}:9090{path}", self.ip),
            ])
            .output()
            .ok()?;
        output
            .status
            .success()
            .then(|| String::from_utf8_lossy(&output.stdout).into_owned())
    }

    /// The result of an instant query: its series.
    fn query(&self, expression: &str) -> Vec<Value> {
        let output = Command::new("curl")
            .args([
                "-s",
                "-G",
                "--max-time",
                "10",
                &format!("http://{}:9090/api/v1/query", self.ip),
                "--data-urlencode",
                &format!("query={expression}"),
            ])
            .output();
        let Ok(output) = output else {
            return Vec::new();
        };
        let body: Value = serde_json::from_slice(&output.stdout).unwrap_or(Value::Null);
        body["data"]["result"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    }

    /// A number from a query, if it has one series.
    fn number(&self, expression: &str) -> Option<f64> {
        self.query(expression).first()?["value"][1]
            .as_str()?
            .parse()
            .ok()
    }

    /// What each of the queries says, one line each, for a failure to be read by.
    fn dump(&self, queries: &[&str]) -> String {
        queries
            .iter()
            .map(|q| {
                let rows: Vec<String> = self
                    .query(q)
                    .iter()
                    .map(|s| {
                        let labels: Vec<String> = s["metric"]
                            .as_object()
                            .map(|m| {
                                m.iter()
                                    .filter(|(k, _)| !matches!(k.as_str(), "job" | "group"))
                                    .map(|(k, v)| format!("{k}={}", v.as_str().unwrap_or("")))
                                    .collect()
                            })
                            .unwrap_or_default();
                        format!("{{{}}} {}", labels.join(","), s["value"][1])
                    })
                    .collect();
                format!("{q}:\n    {}", rows.join("\n    "))
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Whether `alert` was firing at any moment of the last `within` seconds.
    fn fired(&self, alert: &str, within: u64) -> bool {
        !self
            .query(&format!(
                "max_over_time(ALERTS{{alertname=\"{alert}\",alertstate=\"firing\"}}[{within}s])"
            ))
            .is_empty()
    }

    /// The labels of what fired of `alert` in the last `within` seconds.
    fn what_fired(&self, alert: &str, within: u64) -> Vec<String> {
        self.query(&format!(
            "max_over_time(ALERTS{{alertname=\"{alert}\",alertstate=\"firing\"}}[{within}s])"
        ))
        .iter()
        .map(|s| {
            let mut labels: Vec<String> = s["metric"]
                .as_object()
                .into_iter()
                .flatten()
                .filter(|(k, _)| {
                    !matches!(
                        k.as_str(),
                        "__name__" | "alertname" | "alertstate" | "severity" | "job" | "group"
                    )
                })
                .map(|(k, v)| format!("{k}={}", v.as_str().unwrap_or("")))
                .collect();
            labels.sort();
            labels.join(",")
        })
        .collect()
    }

    /// The alerts firing now.
    fn firing_now(&self) -> BTreeSet<String> {
        self.query("ALERTS{alertstate=\"firing\"}")
            .iter()
            .filter_map(|s| s["metric"]["alertname"].as_str().map(str::to_owned))
            .collect()
    }

    /// Wait until each alert of `alerts` has fired (since `since` seconds ago).
    fn await_fired(
        &self,
        start: Instant,
        what: &str,
        alerts: &[&str],
        limit: Duration,
    ) -> Result<(), String> {
        let began = Instant::now();
        let mut pending: Vec<&str> = alerts.to_vec();
        while !pending.is_empty() {
            let within = start.elapsed().as_secs() + 30;
            pending.retain(|alert| {
                let fired = self.fired(alert, within);
                if fired {
                    eprintln!(
                        "{} {what}: {alert} fired, {:.0} s after the fault ({})",
                        since(start),
                        began.elapsed().as_secs_f64(),
                        self.what_fired(alert, within).join("; ")
                    );
                }
                !fired
            });
            if pending.is_empty() {
                return Ok(());
            }
            if began.elapsed() > limit {
                return Err(format!(
                    "{what}: not fired in {} s: {pending:?}; firing now: {:?}",
                    limit.as_secs(),
                    self.firing_now()
                ));
            }
            thread::sleep(Duration::from_secs(1));
        }
        Ok(())
    }

    fn stop(&self) {
        let _ = docker(&["rm", "-f", &self.name]);
    }
}

/// The shipped rules with `SHORTER` applied, and every group evaluated each second.
fn shortened(shipped: &str) -> String {
    let mut lines: Vec<String> = shipped.lines().map(str::to_owned).collect();
    for line in &mut lines {
        if line.trim_start().starts_with("interval: ") {
            let indent = line.len() - line.trim_start().len();
            *line = format!("{}interval: 1s", " ".repeat(indent));
        }
    }
    for (alert, edits) in SHORTER {
        let begin = lines
            .iter()
            .position(|l| l.trim() == format!("- alert: {alert}"))
            .unwrap_or_else(|| panic!("the shipped rules have no {alert}"));
        let end = lines[begin + 1..]
            .iter()
            .position(|l| {
                l.trim_start().starts_with("- alert:") || l.trim_start().starts_with("- name:")
            })
            .map_or(lines.len(), |p| begin + 1 + p);
        let mut block = lines[begin..end].join("\n");
        for (from, to, times) in *edits {
            assert_eq!(
                block.matches(from).count(),
                *times,
                "{alert}: {from:?} is in the shipped rule {times} time(s), and is not: the rule changed, and so must SHORTER"
            );
            block = block.replace(from, to);
        }
        let replaced: Vec<String> = block.split('\n').map(str::to_owned).collect();
        lines.splice(begin..end, replaced);
    }
    lines.join("\n") + "\n"
}

/// Fill the filesystem under `path` in the node's container to `ratio` of its
/// size (1.0: to the last byte).
fn fill(cluster: &Cluster, id: u64, path: &str, ratio: f64) -> Result<(), String> {
    let df = cluster.exec(id, &format!("df -P -k {path} | tail -1"))?;
    let fields: Vec<&str> = df.split_whitespace().collect();
    let (total, used): (f64, f64) = (
        fields[1].parse().map_err(|_| df.clone())?,
        fields[2].parse().map_err(|_| df.clone())?,
    );
    if ratio >= 1.0 {
        let _ = cluster.exec(
            id,
            &format!("dd if=/dev/zero of={path}/filler-last bs=64k 2>/dev/null; true"),
        );
        return Ok(());
    }
    let more = ((total * ratio - used) / 1024.0).ceil().max(0.0) as u64;
    cluster
        .exec(
            id,
            &format!(
                "dd if=/dev/zero of={path}/filler-{ratio} bs=1M count={more} 2>/dev/null; true"
            ),
        )
        .map(|_| ())
}

fn formed(cluster: &Cluster, members: &[u64], limit: Duration) -> Result<(), String> {
    cluster
        .wait(limit, |c| {
            let views = c.views(members);
            let leader = views.iter().find(|v| v.state == "leader")?;
            (views.len() == members.len() && views.iter().all(|v| v.leader == Some(leader.id)))
                .then_some(())
        })
        .ok_or_else(|| "the group did not form".to_owned())
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// The drill, run in a node's container against the group's archive; its exit
/// code and verdict.
fn drill(cluster: &Cluster, id: u64) -> (Option<i32>, String) {
    let script = "rm -rf /tmp/drill; hashtally-server drill --archive-dir /archive --follower https://localhost:8080 --ca /certs/client-ca.pem --admin-token-file /certs/admin-token --search-token-file /certs/search-token --scratch /tmp/drill --config /conf/faults.toml --preset probe --searches 20 --threads 1 --max-restore-seconds 120 --patience-seconds 30 2>/tmp/drill.err; echo \"exit:$?\"";
    match cluster.exec_for(id, script, Duration::from_secs(300)) {
        Ok(out) => {
            let code = out
                .lines()
                .last()
                .and_then(|l| l.strip_prefix("exit:"))
                .and_then(|c| c.parse().ok());
            (code, out)
        }
        Err(e) => (None, e),
    }
}

#[test]
#[ignore = "nightly: about ten minutes; needs docker"]
fn staged_alerts() {
    run().unwrap_or_else(|e| panic!("{e}"));
}

#[allow(
    clippy::too_many_lines,
    reason = "one run: the setup, the faults, the teardown"
)]
fn run() -> Result<(), String> {
    // The rules: those shipped, and the ones the run loads.
    let shipped = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("observability/alerts.rules.yml"),
    )
    .map_err(|e| e.to_string())?;
    let all: BTreeSet<&str> = shipped
        .lines()
        .filter_map(|l| l.trim().strip_prefix("- alert: "))
        .collect();
    let listed: BTreeSet<&str> = STAGED
        .iter()
        .copied()
        .chain(PROMTOOL_ONLY.iter().map(|(a, _)| *a))
        .collect();
    if all != listed {
        return Err(format!(
            "the rules and the lists differ: only in the rules {:?}; only in the lists {:?}",
            all.difference(&listed).collect::<Vec<_>>(),
            listed.difference(&all).collect::<Vec<_>>()
        ));
    }
    let rules = shortened(&shipped);

    let name = format!("{}-alerts", std::process::id());
    let dir: PathBuf = std::env::var_os("FAULTS_DIR")
        .map_or_else(|| PathBuf::from(env!("CARGO_TARGET_TMPDIR")), PathBuf::from)
        .join(format!("faults-alerts-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    let binary = std::env::var_os("FAULTS_SERVER").map_or_else(
        || PathBuf::from(env!("CARGO_BIN_EXE_hashtally-server")),
        PathBuf::from,
    );
    let start = Instant::now();

    // The archive the nodes share: a volume that can be filled.
    let archive = format!("hf-{name}-archive");
    docker(&[
        "volume",
        "create",
        "--label",
        &format!("hashtally.faults={name}"),
        "--opt",
        "type=tmpfs",
        "--opt",
        "device=tmpfs",
        "--opt",
        "o=size=48m",
        &archive,
    ])?;
    let flags: Vec<String> = [
        "--archive-dir",
        "/archive",
        "--archive-log-ms",
        "500",
        "--archive-checkpoint-ms",
        "1000",
        "--archive-checkpoint-rate",
        "0",
        "--archive-collect-ms",
        "1000",
        "--archive-collect-grace-ms",
        "500",
        "--archive-drill-ms",
        "1000",
        "--checkpoint-ms",
        "4000",
        "--wal-segment-bytes",
        "1048576",
        "--drain-ms",
        "15000",
        "--credentials-poll-ms",
        "0",
        "--sentry-dsn-file",
        "/certs/sentry-dsn",
        "--sentry-environment",
        "staged",
    ]
    .iter()
    .map(ToString::to_string)
    .collect();
    let plan = Plan {
        binary,
        dir: dir.clone(),
        run: name.clone(),
        flags,
        memory: "512m".into(),
        power: None,
        previous: None,
        mounts: vec![format!("{archive}:/archive")],
        volume_size: Some("40m".into()),
    };
    let members = [1u64, 2, 3];
    let cluster = Cluster::create(plan, &members)?;
    // The archive is shared and small: it is kept mounted as the nodes' volumes are.
    cluster.hold(&archive)?;
    // What the nodes and Prometheus read: the authority of the client port (and
    // the one the certificate of the end of the run is from), the tokens the
    // drill and the scrapes carry, the presets, and where Sentry would be.
    let certs = dir.join("certs");
    let creds = credentials();
    let rotation = Authority::new("hashtally staged rotation authority");
    std::fs::write(
        certs.join("client-ca.pem"),
        format!("{}\n{}", creds.ca_pem(), rotation.pem()),
    )
    .map_err(|e| e.to_string())?;
    for (file, role) in [
        (METRICS_TOKEN, Role::Metrics),
        ("admin-token", Role::Admin),
        ("search-token", Role::Search),
    ] {
        std::fs::write(certs.join(file), creds.token(role, 0)).map_err(|e| e.to_string())?;
    }
    // A Sentry that nothing listens at: the connection is refused, as a dead one's is.
    std::fs::write(
        certs.join("sentry-dsn"),
        format!("https://stagedkey@{}:9/1\n", cluster.host(1)),
    )
    .map_err(|e| e.to_string())?;
    std::fs::write(
        dir.join("conf/faults.toml"),
        "min_floor = 1\ndefault_preset = \"probe\"\n\n[presets.probe]\nmin_total_votes = 1\nfanout = 0\ntarget_ms = 250\n\n[presets.slow]\nmin_total_votes = 1\nfanout = 0\ntarget_ms = 1\n",
    )
    .map_err(|e| e.to_string())?;

    for (i, &id) in members.iter().enumerate() {
        cluster.add_node(id, i == 0, false)?;
    }
    formed(&cluster, &members, Duration::from_secs(120))?;
    eprintln!("{} the group is formed", since(start));
    let targets: Vec<SocketAddr> = members.iter().map(|&id| cluster.client_addr(id)).collect();
    let prom = Prometheus::start(&cluster, &dir, "hashtally", 5, &targets, &rules)?;
    eprintln!("{} Prometheus loads the rules", since(start));

    let load = Load {
        stop: AtomicBool::new(false),
        paused: AtomicBool::new(false),
    };
    let result = thread::scope(|scope| {
        let writer = scope.spawn(|| load.write(&cluster, &members));
        let outcome = faults(
            &cluster, &prom, &load, &dir, &rules, start, &rotation, &targets,
        );
        load.stop.store(true, SeqCst);
        let _ = writer.join();
        outcome
    });
    if result.is_err() {
        // What each node said that is not routine, and its last lines.
        let tail = |lines: Vec<&str>, n: usize| -> String {
            lines[lines.len().saturating_sub(n)..].join("\n")
        };
        for id in members {
            let logs = cluster.logs(id);
            let lines: Vec<&str> = logs.lines().collect();
            let notable: Vec<&str> = lines
                .iter()
                .copied()
                .filter(|l| {
                    l.contains("archive_log_")
                        || l.contains("\"level\":\"error\"")
                        || l.contains("\"level\":\"warn\"")
                })
                .collect();
            eprintln!(
                "--- node {id}: notable\n{}\n--- node {id}: last\n{}",
                tail(notable, 60),
                tail(lines, 15)
            );
        }
    }
    // FAULTS_HOLD=seconds, or a file `hold` in FAULTS_DIR (the directory above
    // the run's): keep the nodes and Prometheus until the file `release` is
    // made there (or for that long, 10 minutes for the file), so that a person
    // or a script can look at what they hold (the dashboard, in Grafana). The
    // address of Prometheus and the network are in the file `held`.
    let above = dir.parent().unwrap_or(&dir).to_path_buf();
    let hold = std::env::var("FAULTS_HOLD")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .or_else(|| above.join("hold").exists().then_some(600))
        .filter(|_| result.is_ok());
    if let Some(seconds) = hold {
        let _ = std::fs::remove_file(above.join("release"));
        let _ = std::fs::write(
            above.join("held"),
            format!("{} {}\n", prom.ip, cluster.network()),
        );
        eprintln!(
            "held: Prometheus at {} on the network {}; make {} to end it",
            prom.ip,
            cluster.network(),
            above.join("release").display()
        );
        let began = Instant::now();
        while !above.join("release").exists() && began.elapsed() < Duration::from_secs(seconds) {
            thread::sleep(Duration::from_secs(1));
        }
        let _ = std::fs::remove_file(above.join("held"));
    }
    prom.stop();
    cluster.cleanup(false);
    let _ = std::fs::remove_dir_all(&dir);
    result
}

#[allow(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "one run, the faults in their order"
)]
fn faults(
    cluster: &Cluster,
    prom: &Prometheus,
    load: &Load,
    dir: &Path,
    rules: &str,
    start: Instant,
    rotation: &Authority,
    targets: &[SocketAddr],
) -> Result<(), String> {
    let members = [1u64, 2, 3];
    let step = |what: &str| eprintln!("{} {what}", since(start));

    // The archive holds a checkpoint, and the group a drill that passed.
    cluster
        .poll(Duration::from_secs(120), Duration::from_secs(1), |_| {
            prom.number("max(hashtally_archive_checkpoint_newest_lsn)")
                .filter(|n| *n > 0.0)
        })
        .ok_or("no checkpoint reached the archive in 120 s")?;
    step("a checkpoint is in the archive");
    load.paused.store(true, SeqCst);
    thread::sleep(Duration::from_secs(8));
    let (code, verdict) = drill(cluster, 1);
    if code != Some(0) {
        return Err(format!("the first drill did not pass: {verdict}"));
    }
    load.paused.store(false, SeqCst);
    cluster
        .poll(Duration::from_secs(30), Duration::from_secs(1), |_| {
            prom.number("min(hashtally_drill_last_success_timestamp_seconds)")
                .filter(|n| *n > 0.0)
        })
        .ok_or("the nodes do not report the drill that passed")?;
    step("a drill passed and the nodes report it");

    // Calm: written to, nothing wrong, nothing fires.
    let calm = 30;
    thread::sleep(Duration::from_secs(calm));
    let noisy = prom.query(&format!(
        "max_over_time(ALERTS{{alertstate=\"firing\"}}[{calm}s])"
    ));
    if !noisy.is_empty() {
        // What the nodes say now, for whoever looks at why.
        let seen = [
            "hashtally_archive_log_lag_seconds",
            "hashtally_archive_log_lag_entries",
            "hashtally_archive_log_active",
            "max_over_time(hashtally_archive_log_lag_seconds[30s])",
        ]
        .iter()
        .map(|q| {
            let rows: Vec<String> = prom
                .query(q)
                .iter()
                .map(|s| format!("{} {}", s["metric"]["instance"], s["value"][1]))
                .collect();
            format!("{q}: {}", rows.join(", "))
        })
        .collect::<Vec<_>>()
        .join("\n");
        return Err(format!(
            "alerts fired in the calm: {:?}\n{seen}",
            noisy
                .iter()
                .map(|s| s["metric"].to_string())
                .collect::<Vec<_>>()
        ));
    }
    step(&format!(
        "{calm} s of calm, written to all the while: nothing fired"
    ));

    // Tokens that are not the node's.
    let stop_at = Instant::now() + Duration::from_secs(60);
    let denied = AtomicBool::new(false);
    let wrong = [("authorization", format!("Bearer {}", "x".repeat(43)))];
    let body = rows(1);
    let until = || denied.load(SeqCst) || Instant::now() > stop_at;
    thread::scope(|scope| {
        let threads: Vec<_> = (0..2)
            .map(|_| scope.spawn(|| hammer(cluster, 1, "/v1/search", &wrong, &body, &until)))
            .collect();
        let fired = prom.await_fired(
            start,
            "wrong tokens",
            &["HashtallyAuthDeniedClimbing"],
            Duration::from_secs(60),
        );
        denied.store(true, SeqCst);
        for t in threads {
            let _ = t.join();
        }
        fired
    })?;

    // Searches that take longer than their preset's 1 ms target, on a node that gets a twentieth of a CPU.
    cluster.update(2, &["--cpus", "0.05"])?;
    let done = AtomicBool::new(false);
    let search = rows(7)[..32].to_vec();
    let until = || done.load(SeqCst);
    let fired = thread::scope(|scope| {
        let threads: Vec<_> = (0..6)
            .map(|_| {
                scope.spawn(|| hammer(cluster, 2, "/v1/search?preset=slow", &[], &search, &until))
            })
            .collect();
        let fired = prom.await_fired(
            start,
            "a node starved of CPU",
            &["HashtallySearchOverTarget"],
            Duration::from_secs(90),
        );
        done.store(true, SeqCst);
        for t in threads {
            let _ = t.join();
        }
        fired
    });
    cluster.update(2, &["--cpus", "2"])?;
    fired.map_err(|e| {
        format!(
            "{e}\n{}",
            prom.dump(&[
                "hashtally_search_over_target_total",
                "hashtally_request_seconds_count",
                "hashtally_search_target_seconds",
                "hashtally_searches_total",
            ])
        )
    })?;

    // A node cut off from the others while the group is written to.
    cluster.isolate(3, &[1, 2])?;
    let fired = prom.await_fired(
        start,
        "a node cut off",
        &["HashtallyNodeBehind"],
        Duration::from_secs(60),
    );
    cluster.heal()?;
    fired?;
    formed(cluster, &members, Duration::from_secs(60))?;

    // The leader's followers killed: it says it leads, and no majority answers
    // it. It does not step down by itself, so no alert says "no leader" here.
    let leader = leader_of(cluster, prom, &members)?;
    let others: Vec<u64> = members.iter().copied().filter(|&id| id != leader).collect();
    for &id in &others {
        cluster.kill(id)?;
    }
    let fired = prom.await_fired(
        start,
        "the followers killed",
        &["HashtallyLeaderWithoutQuorum", "HashtallyNodeDown"],
        Duration::from_secs(60),
    );
    for &id in &others {
        restarted(cluster, id)?;
    }
    fired?;
    formed(cluster, &members, Duration::from_secs(120))?;

    // The leader and a follower killed: the third cannot be elected.
    let leader = leader_of(cluster, prom, &members)?;
    let follower = members
        .iter()
        .copied()
        .find(|&id| id != leader)
        .ok_or("no follower")?;
    cluster.kill(leader)?;
    cluster.kill(follower)?;
    let fired = prom.await_fired(
        start,
        "the leader and a follower killed",
        &["HashtallyNoLeader", "HashtallyCollectorInactive"],
        Duration::from_secs(60),
    );
    restarted(cluster, leader)?;
    restarted(cluster, follower)?;
    fired?;
    formed(cluster, &members, Duration::from_secs(120))?;

    // A node told to stop drains: it answers and is not ready.
    cluster.signal(3, "TERM")?;
    let fired = prom.await_fired(
        start,
        "a node draining",
        &["HashtallyNotReady"],
        Duration::from_secs(40),
    );
    let stopped = cluster.poll(Duration::from_secs(60), Duration::from_secs(1), |c| {
        (!c.is_running(3)).then_some(())
    });
    restarted(cluster, 3)?;
    fired?;
    stopped.ok_or("the node did not stop after its drain")?;
    formed(cluster, &members, Duration::from_secs(120))?;

    // The archive full: nothing it is sent is kept.
    cluster.exec(
        1,
        "dd if=/dev/zero of=/archive/filler bs=1M 2>/dev/null; true",
    )?;
    let fired = prom.await_fired(
        start,
        "the archive full",
        &[
            "HashtallyArchiveLag",
            "HashtallyNoArchivedCheckpoint",
            "HashtallySentryFailing",
        ],
        Duration::from_secs(120),
    );
    let seen = prom.dump(&[
        "hashtally_raft_leader",
        "hashtally_archive_log_lag_seconds",
        "hashtally_archive_log_lag_entries",
        "hashtally_archive_log_active",
        "hashtally_archive_log_errors_total",
        "hashtally_archive_log_uploads_total",
        "hashtally_archive_log_blocked",
        "hashtally_applied_lsn",
    ]);
    cluster.exec(1, "rm -f /archive/filler")?;
    fired.map_err(|e| format!("{e}\n{seen}"))?;
    cluster
        .poll(Duration::from_secs(90), Duration::from_secs(1), |_| {
            (!prom.firing_now().contains("HashtallyArchiveLag")).then_some(())
        })
        .ok_or("the archive lag alert did not end when the archive had room")?;
    step("the archive has room again, and the lag alert is over");

    // The record of the last drill unreadable.
    let record = cluster.exec(1, "cat /archive/drills/last.json")?;
    cluster.exec(1, "echo 'not json' > /archive/drills/last.json")?;
    let fired = prom.await_fired(
        start,
        "the drill record garbled",
        &["HashtallyDrillRecordUnreadable"],
        Duration::from_secs(60),
    );
    cluster.exec(
        1,
        &format!(
            "printf '%s' '{}' > /archive/drills/last.json",
            record.replace('\'', "'\\''")
        ),
    )?;
    fired?;

    // A file of the newest checkpoint gone from the archive, and a drill of it.
    prom.await_fired(
        start,
        "no drill for two minutes",
        &["HashtallyDrillMissing"],
        Duration::from_secs(150),
    )?;
    load.paused.store(true, SeqCst);
    thread::sleep(Duration::from_secs(10));
    let key = cluster.exec(
        1,
        "newest=$(ls /archive/checkpoints/points | sort -V | tail -1); grep -o '\"key\": *\"checkpoints/files/[^\"]*\"' /archive/checkpoints/points/$newest | head -1 | sed 's/.*\"\\(checkpoints[^\"]*\\)\"/\\1/'",
    )?;
    if !key.starts_with("checkpoints/files/") {
        return Err(format!(
            "no file of the newest checkpoint was found: {key:?}"
        ));
    }
    cluster.exec(
        1,
        &format!("cp /archive/{key} /tmp/kept && rm /archive/{key}"),
    )?;
    let (code, verdict) = drill(cluster, 1);
    if code != Some(1) {
        return Err(format!(
            "the drill of an archive that lacks {key} did not fail (exit {code:?}): {verdict}"
        ));
    }
    let fired = prom.await_fired(
        start,
        "a file of a checkpoint gone",
        &["HashtallyDrillFailed", "HashtallyCollectorDangling"],
        Duration::from_secs(60),
    );
    cluster.exec(1, &format!("cp /tmp/kept /archive/{key}"))?;
    fired?;
    let (code, verdict) = drill(cluster, 1);
    load.paused.store(false, SeqCst);
    if code != Some(0) {
        return Err(format!(
            "the drill after the file was put back did not pass: {verdict}"
        ));
    }
    cluster
        .poll(Duration::from_secs(60), Duration::from_secs(1), |_| {
            let firing = prom.firing_now();
            (!firing.contains("HashtallyDrillFailed") && !firing.contains("HashtallyCollectorDangling")).then_some(())
        })
        .ok_or("the drill and the dangling alerts did not end when the file was back and a drill passed")?;
    step("the file is back, a drill passed, and both alerts are over");

    // A node's disk filling, and then full.
    fill(cluster, 3, "/data", 0.85)?;
    prom.await_fired(
        start,
        "a disk 85 % full",
        &["HashtallyDiskFilling"],
        Duration::from_secs(60),
    )?;
    fill(cluster, 3, "/data", 0.97)?;
    prom.await_fired(
        start,
        "a disk 97 % full",
        &["HashtallyDiskFull"],
        Duration::from_secs(60),
    )?;
    fill(cluster, 3, "/data", 1.0)?;
    let fired = prom.await_fired(
        start,
        "a disk full to the last byte",
        &["HashtallyRaftFailed"],
        Duration::from_secs(90),
    );
    cluster.exec(3, "rm -f /data/filler-*")?;
    cluster.kill(3)?;
    restarted(cluster, 3)?;
    fired?;
    formed(cluster, &members, Duration::from_secs(180))?;

    // A Prometheus whose job is not named as the rules say.
    let lost = Prometheus::start(cluster, dir, "renamed", 6, targets, rules)?;
    let fired = lost.await_fired(
        start,
        "a job that is not named hashtally",
        &["HashtallyNoNodes"],
        Duration::from_secs(30),
    );
    lost.stop();
    fired?;

    // The tokens file broken, and loaded.
    prom.await_fired(
        start,
        "no new credentials for four minutes",
        &["HashtallyCredentialsStale"],
        Duration::from_secs(300),
    )?;
    let tokens = dir.join("certs/tokens");
    let good = std::fs::read_to_string(&tokens).map_err(|e| e.to_string())?;
    std::fs::write(&tokens, "this is not a line of roles and tokens\n")
        .map_err(|e| e.to_string())?;
    for id in members {
        cluster.signal(id, "HUP")?;
    }
    let fired = prom.await_fired(
        start,
        "a tokens file that does not load",
        &["HashtallyCredentialsReloadFailed"],
        Duration::from_secs(60),
    );
    std::fs::write(&tokens, good).map_err(|e| e.to_string())?;
    for id in members {
        cluster.signal(id, "HUP")?;
    }
    fired?;

    // A certificate that ends in twenty minutes, taken in (the last: the driver trusts the first).
    load.stop.store(true, SeqCst);
    let (cert, key) = rotation.issue_until(
        &[
            credentials::CLIENT_NAME,
            "127.0.0.1",
            "::1",
            "hashtally-peer",
        ],
        Some(i64::try_from(now() + 1200).map_err(|e| e.to_string())?),
    );
    std::fs::write(dir.join("certs/client.pem"), cert).map_err(|e| e.to_string())?;
    std::fs::write(dir.join("certs/client-key.pem"), key).map_err(|e| e.to_string())?;
    for id in members {
        cluster.signal(id, "HUP")?;
    }
    prom.await_fired(
        start,
        "a certificate that ends in twenty minutes",
        &[
            "HashtallyCertificateExpiresSoon",
            "HashtallyCertificateExpiresVerySoon",
        ],
        Duration::from_secs(60),
    )?;

    // What fired, against what was to.
    let within = start.elapsed().as_secs() + 30;
    let missing: Vec<&str> = STAGED
        .iter()
        .copied()
        .filter(|a| !prom.fired(a, within))
        .collect();
    if !missing.is_empty() {
        return Err(format!("these alerts did not fire in the run: {missing:?}"));
    }
    eprintln!(
        "{} every staged alert fired: {} of {}; the other {} rest on the promtool tests:",
        since(start),
        STAGED.len(),
        STAGED.len() + PROMTOOL_ONLY.len(),
        PROMTOOL_ONLY.len()
    );
    for (alert, why) in PROMTOOL_ONLY {
        eprintln!("    {alert}: {why}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The shipped rules take the replacements, and nothing else changes.
    #[test]
    fn the_shortened_rules_are_the_shipped_ones_with_smaller_numbers() {
        let shipped = std::fs::read_to_string(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("observability/alerts.rules.yml"),
        )
        .unwrap();
        let short = shortened(&shipped);
        assert_eq!(shipped.lines().count(), short.lines().count());
        let changed = shipped
            .lines()
            .zip(short.lines())
            .filter(|(a, b)| a != b)
            .count();
        let edited: usize = SHORTER
            .iter()
            .map(|(_, edits)| edits.iter().map(|e| e.2).sum::<usize>())
            .sum();
        let intervals = shipped
            .lines()
            .filter(|l| l.trim_start().starts_with("interval: "))
            .count();
        // Each edit is a line, two edits of one rule may share a line.
        assert!(
            changed >= intervals && changed <= edited + intervals,
            "{changed} lines changed for {edited} edits and {intervals} intervals"
        );
        assert!(
            short.contains("for: 10s"),
            "the rule of the leader keeps its 10 s"
        );
        assert!(!short.contains("interval: 15s") && !short.contains("interval: 60s"));
    }

    #[test]
    fn a_reference_has_a_uuid_and_rows() {
        assert_eq!(uuid(1).len(), 36);
        assert_ne!(uuid(1), uuid(2));
        assert_eq!(rows(5).len(), 128);
    }
}
